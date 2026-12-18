using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Lightweight, strictly bounded and ref-counted in-process notification hub waking:
/// (1) <see cref="HostTaskWorkerService"/> immediately when tasks are submitted/replayed,
/// (2) synchronous <c>/invoke</c> callers immediately when their root task reaches a terminal state, and
/// (3) live SSE and gRPC <c>WatchRunEvents</c> streams immediately when a durable <c>events.run_event</c> is committed.
/// Ref-counts BOTH task waiter buckets and run event signals so dictionary entries are atomically removed as soon as
/// the last waiter/listener unregisters — zero unbounded memory growth on 202 timeouts, disconnects, or closed streams (WP09-08, P18).
/// </summary>
public sealed class ControlPlaneEventHub : IDisposable
{
    /// <summary>Hard safety cap on simultaneously tracked run-event signal slots.</summary>
    public const int MaxTrackedRunSignals = 16_384;

    private readonly SemaphoreSlim _workerWakeSignal = new(0, 1);
    private readonly Lock _taskWaitersGate = new();
    private readonly Dictionary<long, TaskCompletionWaiters> _taskWaiters = [];
    private readonly Lock _runSignalsGate = new();
    private readonly Dictionary<string, RunEventSignal> _runSignals = new(StringComparer.Ordinal);
    private int _disposed;

    /// <summary>Gets the current number of tracked task waiter entries (returns to 0 once waiters dispose).</summary>
    public int ActiveTaskWaiterCount
    {
        get
        {
            lock (_taskWaitersGate)
            {
                return _taskWaiters.Count;
            }
        }
    }

    /// <summary>Gets the current number of tracked run-event signal entries (returns to 0 once listeners dispose).</summary>
    public int ActiveRunSignalCount
    {
        get
        {
            lock (_runSignalsGate)
            {
                return _runSignals.Count;
            }
        }
    }

    /// <summary>Signals the local worker loop that new ready work is available.</summary>
    public void SignalWorkerWakeup()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        if (_workerWakeSignal.CurrentCount == 0)
        {
            try
            {
                _workerWakeSignal.Release();
            }
            catch (SemaphoreFullException)
            {
                // Already signalled.
            }
            catch (ObjectDisposedException)
            {
                // Shutting down.
            }
        }
    }

    /// <summary>Waits until either work is signalled or <paramref name="maxWait"/> elapses.</summary>
    public async ValueTask WaitForWorkAsync(TimeSpan maxWait, CancellationToken ct)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            await _workerWakeSignal.WaitAsync(maxWait, ct).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // Shutting down.
        }
    }

    /// <summary>
    /// Registers a ref-counted waiter for <paramref name="taskId"/> reaching a terminal <see cref="TaskState"/>.
    /// Disposing the returned handle atomically removes the map entry when no other waiters remain (WP09-08).
    /// </summary>
    public TaskCompletionWaiterRegistration RegisterTaskTerminalWaiter(GlobalTaskId taskId)
    {
        var tcs = new TaskCompletionSource<TaskState>(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_taskWaitersGate)
        {
            if (!_taskWaiters.TryGetValue(taskId.Value, out var bucket))
            {
                bucket = new TaskCompletionWaiters();
                _taskWaiters[taskId.Value] = bucket;
            }

            bucket.Add(tcs);
        }

        return new TaskCompletionWaiterRegistration(this, taskId.Value, tcs);
    }

    /// <summary>Notifies any waiting <c>/invoke</c> callers that <paramref name="taskId"/> reached terminal <paramref name="state"/>.</summary>
    public void NotifyTaskTerminal(GlobalTaskId taskId, TaskState state)
    {
        if (!TaskStateMachine.IsTerminal(state))
        {
            return;
        }

        TaskCompletionWaiters? bucket;
        lock (_taskWaitersGate)
        {
            if (!_taskWaiters.Remove(taskId.Value, out bucket))
            {
                return;
            }
        }

        bucket.CompleteAll(state);
    }

    /// <summary>
    /// Acquires a ref-counted live-event subscription for <paramref name="runId"/> before an SSE/gRPC stream
    /// performs its initial database read, eliminating lost-wakeup races AND guaranteeing automatic cleanup on disconnect (WP09-08).
    /// </summary>
    public RunEventSubscriptionRegistration SubscribeRunEvents(RunId runId)
    {
        RunEventSignal? signal;
        lock (_runSignalsGate)
        {
            if (!_runSignals.TryGetValue(runId.Value, out signal))
            {
                if (_runSignals.Count >= MaxTrackedRunSignals)
                {
                    // Bounded fallback: caller still polls durable DB on its 200ms slice without unbounded memory growth.
                    return new RunEventSubscriptionRegistration(this, runId.Value, signal: null);
                }

                signal = new RunEventSignal();
                _runSignals[runId.Value] = signal;
            }

            signal.RefCount++;
        }

        return new RunEventSubscriptionRegistration(this, runId.Value, signal);
    }

    /// <summary>Notifies all live SSE/gRPC listeners subscribed to <paramref name="runId"/> that a new durable event was appended.</summary>
    public void NotifyRunEvent(RunId runId, long eventSeq)
    {
        RunEventSignal? signal;
        lock (_runSignalsGate)
        {
            if (!_runSignals.TryGetValue(runId.Value, out signal))
            {
                return;
            }
        }

        signal.Pulse(eventSeq);
    }

    /// <summary>
    /// Waits for a new event signal on a subscribed <paramref name="subscription"/> or until <paramref name="timeout"/> elapses.
    /// </summary>
    public static async ValueTask<bool> WaitForRunEventAsync(
        RunEventSubscriptionRegistration subscription,
        long knownLatestSeq,
        TimeSpan timeout,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        var waitTask = subscription.Signal?.GetWaitTask(knownLatestSeq);
        if (waitTask is null)
        {
            await Task.Delay(timeout, ct).ConfigureAwait(false);
            return false;
        }

        if (waitTask.IsCompleted)
        {
            return true;
        }

        using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var delayTask = Task.Delay(timeout, delayCts.Token);
        var finished = await Task.WhenAny(waitTask, delayTask).ConfigureAwait(false);
        await delayCts.CancelAsync().ConfigureAwait(false);
        ct.ThrowIfCancellationRequested();
        return ReferenceEquals(finished, waitTask);
    }

    internal void UnregisterTaskWaiter(long taskIdValue, TaskCompletionSource<TaskState> tcs)
    {
        lock (_taskWaitersGate)
        {
            if (_taskWaiters.TryGetValue(taskIdValue, out var bucket))
            {
                bucket.Remove(tcs);
                if (bucket.Count == 0)
                {
                    _taskWaiters.Remove(taskIdValue);
                }
            }
        }
    }

    internal void ReleaseRunEventSubscription(string runIdValue, RunEventSignal? signal)
    {
        if (signal is null)
        {
            return;
        }

        lock (_runSignalsGate)
        {
            if (_runSignals.TryGetValue(runIdValue, out var current) && ReferenceEquals(current, signal))
            {
                current.RefCount--;
                if (current.RefCount <= 0)
                {
                    _runSignals.Remove(runIdValue);
                }
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _workerWakeSignal.Dispose();
        TaskCompletionWaiters[] buckets;
        lock (_taskWaitersGate)
        {
            buckets = [.. _taskWaiters.Values];
            _taskWaiters.Clear();
        }

        foreach (var b in buckets)
        {
            b.CancelAll();
        }

        lock (_runSignalsGate)
        {
            _runSignals.Clear();
        }
    }

    private sealed class TaskCompletionWaiters
    {
        private readonly List<TaskCompletionSource<TaskState>> _waiters = [];

        public int Count => _waiters.Count;

        public void Add(TaskCompletionSource<TaskState> tcs) => _waiters.Add(tcs);

        public void Remove(TaskCompletionSource<TaskState> tcs) => _waiters.Remove(tcs);

        public void CompleteAll(TaskState state)
        {
            foreach (var w in _waiters)
            {
                w.TrySetResult(state);
            }

            _waiters.Clear();
        }

        public void CancelAll()
        {
            foreach (var w in _waiters)
            {
                w.TrySetCanceled();
            }

            _waiters.Clear();
        }
    }

    internal sealed class RunEventSignal
    {
        private readonly Lock _gate = new();
        private long _latestSeq;
        private TaskCompletionSource<bool> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RefCount { get; set; }

        public Task GetWaitTask(long knownLatestSeq)
        {
            lock (_gate)
            {
                if (_latestSeq > knownLatestSeq)
                {
                    return Task.CompletedTask;
                }

                return _tcs.Task;
            }
        }

        public void Pulse(long eventSeq)
        {
            TaskCompletionSource<bool> toComplete;
            lock (_gate)
            {
                if (eventSeq > _latestSeq)
                {
                    _latestSeq = eventSeq;
                }

                toComplete = _tcs;
                _tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            toComplete.TrySetResult(true);
        }
    }
}

/// <summary>
/// Ref-counted disposable registration handle for a synchronous <c>/invoke</c> task completion waiter (WP09-08).
/// </summary>
public sealed class TaskCompletionWaiterRegistration : IDisposable
{
    private readonly ControlPlaneEventHub _hub;
    private readonly long _taskIdValue;
    private readonly TaskCompletionSource<TaskState> _tcs;
    private int _disposed;

    internal TaskCompletionWaiterRegistration(
        ControlPlaneEventHub hub,
        long taskIdValue,
        TaskCompletionSource<TaskState> tcs)
    {
        _hub = hub;
        _taskIdValue = taskIdValue;
        _tcs = tcs;
    }

    /// <summary>Gets the awaitable task completing when the target task reaches a terminal state.</summary>
    public Task<TaskState> Task => _tcs.Task;

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _hub.UnregisterTaskWaiter(_taskIdValue, _tcs);
        }
    }
}

/// <summary>
/// Ref-counted disposable registration handle for a live SSE or gRPC <c>WatchRunEvents</c> subscription (WP09-08).
/// </summary>
public sealed class RunEventSubscriptionRegistration : IDisposable
{
    private readonly ControlPlaneEventHub _hub;
    private readonly string _runIdValue;
    private int _disposed;

    internal RunEventSubscriptionRegistration(
        ControlPlaneEventHub hub,
        string runIdValue,
        ControlPlaneEventHub.RunEventSignal? signal)
    {
        _hub = hub;
        _runIdValue = runIdValue;
        Signal = signal;
    }

    internal ControlPlaneEventHub.RunEventSignal? Signal { get; }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _hub.ReleaseRunEventSubscription(_runIdValue, Signal);
        }
    }
}
