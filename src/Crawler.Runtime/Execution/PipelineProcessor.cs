using System.Threading.Channels;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Runtime.Execution;

/// <summary>
/// Bounded queue and concurrency configuration for <see cref="PipelineProcessor"/> (TECHNICAL-SPEC.md §4.3, Design 04).
/// </summary>
public sealed class PipelineOptions
{
    /// <summary>Gets the hard maximum number of queued effect batches before applying async backpressure (default 1024).</summary>
    public int QueueCapacity { get; init; } = 1024;

    /// <summary>Gets the hard maximum buffered bytes across queued effect batches before applying backpressure (default 32 MiB).</summary>
    public long MaxBufferedBytes { get; init; } = 32L * 1024 * 1024;

    /// <summary>Gets the bounded number of concurrent pipeline worker loops (default 2).</summary>
    public int WorkerConcurrency { get; init; } = 2;

        /// <summary>Gets the bounded shutdown drain timeout in milliseconds before cancelling stalled sink workers (default 5000 ms).</summary>
    public int ShutdownDrainTimeoutMs { get; init; } = 5000;

    /// <summary>Validates all pipeline bounds.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(QueueCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxBufferedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(WorkerConcurrency);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ShutdownDrainTimeoutMs);
    }
}

/// <summary>
/// Independent bounded-channel Pipeline results/effects processor branch (TECHNICAL-SPEC.md §4.3, Design 03 §3, Design 04 §3).
/// Enforces strict count and byte-budget backpressure, delivers typed results independently of child task execution,
/// tracks explicit terminal outcomes for empty-effect tasks, and drains cleanly on shutdown.
/// </summary>
public sealed class PipelineProcessor : IAsyncDisposable, IDisposable
{
    private readonly PipelineOptions _options;
    private readonly IResultSink? _resultSink;
    private readonly IChildTaskSink? _childTaskSink;
    private readonly IAssetEffectsSink? _assetSink;
    private readonly IEventPublisher? _eventPublisher;
    private readonly ICheckpointSink? _checkpointSink;
    private readonly Channel<PipelineWorkItem> _channel;
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly Task[] _workers;
    private readonly Lock _byteGateLock = new();
    private readonly Queue<ByteReservationWaiter> _byteWaiters = new();

    private long _currentQueuedItems;
    private long _currentBufferedBytes;
    private long _peakBufferedBytes;
    private long _totalProcessedBatches;
    private long _totalResultsDelivered;
    private long _totalChildTasksDispatched;
    private long _totalEmptyBatchesCommitted;
    private long _totalBackpressureWaits;
    private int _completedWriter;
    private int _disposed;

    /// <summary>
    /// Initializes a <see cref="PipelineProcessor"/> with bounded count/byte limits and explicit sink ports.
    /// </summary>
    public PipelineProcessor(
        PipelineOptions? options = null,
        IResultSink? resultSink = null,
        IChildTaskSink? childTaskSink = null,
        IAssetEffectsSink? assetSink = null,
        IEventPublisher? eventPublisher = null,
        ICheckpointSink? checkpointSink = null)
    {
        _options = options ?? new PipelineOptions();
        _options.Validate();

        _resultSink = resultSink;
        _childTaskSink = childTaskSink;
        _assetSink = assetSink;
        _eventPublisher = eventPublisher;
        _checkpointSink = checkpointSink;

        _channel = Channel.CreateBounded<PipelineWorkItem>(new BoundedChannelOptions(_options.QueueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = _options.WorkerConcurrency == 1,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });

        _workers = new Task[_options.WorkerConcurrency];
        for (var i = 0; i < _workers.Length; i++)
        {
            _workers[i] = Task.Run(() => WorkerLoopAsync(_shutdownCts.Token));
        }
    }

    /// <summary>Gets the active pipeline configuration.</summary>
    public PipelineOptions Options => _options;

    /// <summary>Gets the current number of queued/in-flight effect batches.</summary>
    public long CurrentQueuedItems => Volatile.Read(ref _currentQueuedItems);

    /// <summary>Gets the current buffered byte count accounted across queued/in-flight effect batches.</summary>
    public long CurrentBufferedBytes => Volatile.Read(ref _currentBufferedBytes);

    /// <summary>Gets the peak observed buffered byte count.</summary>
    public long PeakBufferedBytes => Volatile.Read(ref _peakBufferedBytes);

    /// <summary>Gets the total number of effect batches processed (including empty-effect terminal records).</summary>
    public long TotalProcessedBatches => Volatile.Read(ref _totalProcessedBatches);

    /// <summary>Gets the total number of business result records delivered to <see cref="IResultSink"/>.</summary>
    public long TotalResultsDelivered => Volatile.Read(ref _totalResultsDelivered);

    /// <summary>Gets the total number of dynamically spawned child tasks dispatched to <see cref="IChildTaskSink"/>.</summary>
    public long TotalChildTasksDispatched => Volatile.Read(ref _totalChildTasksDispatched);

    /// <summary>Gets the total number of tasks with empty effects that still recorded an explicit terminal outcome.</summary>
    public long TotalEmptyBatchesCommitted => Volatile.Read(ref _totalEmptyBatchesCommitted);

    /// <summary>Gets the number of times producers waited on byte-budget backpressure.</summary>
    public long TotalBackpressureWaits => Volatile.Read(ref _totalBackpressureWaits);

    /// <summary>
    /// Enqueues a task's <see cref="CrawlEffects"/> batch subject to count and byte-budget backpressure.
    /// When <paramref name="waitForDelivery"/> is <see langword="true"/>, awaits completion of downstream sink dispatch.
    /// Empty effects still commit an explicit terminal pipeline batch without failing (TECHNICAL-SPEC.md §4.3).
    /// </summary>
    public async ValueTask EnqueueAsync(
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch attempt,
        CrawlEffects effects,
        bool waitForDelivery = true,
        IChildTaskSink? runScopedChildSink = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(effects);
        ct.ThrowIfCancellationRequested();

        var estimatedBytes = EstimateEffectsBytes(effects);
        await ReserveByteBudgetAsync(estimatedBytes, ct).ConfigureAwait(false);

        var tcs = waitForDelivery
            ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
            : null;
        var item = new PipelineWorkItem(runId, taskId, attempt, effects, estimatedBytes, runScopedChildSink, tcs);

        var enqueued = false;
        try
        {
            Interlocked.Increment(ref _currentQueuedItems);
            await _channel.Writer.WriteAsync(item, ct).ConfigureAwait(false);
            enqueued = true;
        }
        finally
        {
            if (!enqueued)
            {
                Interlocked.Decrement(ref _currentQueuedItems);
                ReleaseByteBudget(estimatedBytes);
            }
        }

        if (tcs is not null)
        {
            await tcs.Task.WaitAsync(ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Marks the pipeline input complete and asynchronously drains all remaining queued batches before returning.
    /// </summary>
    public async ValueTask CompleteAndDrainAsync(CancellationToken ct = default)
    {
        if (Interlocked.Exchange(ref _completedWriter, 1) == 0)
        {
            _channel.Writer.TryComplete();
        }

        await Task.WhenAll(_workers).WaitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (Interlocked.Exchange(ref _completedWriter, 1) == 0)
        {
            _channel.Writer.TryComplete();
        }

        try
        {
            await Task.WhenAll(_workers).WaitAsync(TimeSpan.FromMilliseconds(_options.ShutdownDrainTimeoutMs)).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            await _shutdownCts.CancelAsync().ConfigureAwait(false);
            try
            {
                await Task.WhenAll(_workers).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when forced shutdown cancels stalled sink workers.
            }
        }
        finally
        {
            // Cancel waiting byte-budget producers BEFORE draining orphaned channel items so no waiter
            // can transiently wake onto a completed channel, then release queued/byte counters cleanly (WP04B-13).
            CancelRemainingByteWaiters();
            DrainOrphanedQueuedItems();
            _shutdownCts.Dispose();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        var vt = DisposeAsync();
        if (vt.IsCompleted)
        {
            vt.GetAwaiter().GetResult();
        }
        else
        {
            vt.AsTask().GetAwaiter().GetResult();
        }
    }

    /// <summary>Computes the conservative UTF-8 byte footprint accounted against <see cref="PipelineOptions.MaxBufferedBytes"/>.</summary>
    public static long EstimateEffectsBytes(CrawlEffects effects)
    {
        ArgumentNullException.ThrowIfNull(effects);
        if (effects.IsEmpty)
        {
            return 0;
        }

        long total = 0;

        for (var i = 0; i < effects.Results.Count; i++)
        {
            var r = effects.Results[i];
            total += r.PayloadUtf8.Length + (r.ResultKey.Length * 2) + (r.SchemaName.Length * 2) + 64;
        }

        for (var i = 0; i < effects.ChildTasks.Count; i++)
        {
            var t = effects.ChildTasks[i];
            total += t.InputPayloadUtf8.Length + (t.Request?.Body.KnownLength ?? 0) + 128;
        }

        for (var i = 0; i < effects.AssetRequests.Count; i++)
        {
            total += (effects.AssetRequests[i].Request.Body.KnownLength ?? 0) + 128;
        }

        for (var i = 0; i < effects.AssetContents.Count; i++)
        {
            total += effects.AssetContents[i].ContentBytes.Length + 64;
        }

        for (var i = 0; i < effects.Events.Count; i++)
        {
            total += effects.Events[i].PayloadUtf8.Length + 64;
        }

        for (var i = 0; i < effects.Checkpoints.Count; i++)
        {
            total += effects.Checkpoints[i].PayloadUtf8.Length + 64;
        }

        return Math.Max(total, 1);
    }

    private async Task WorkerLoopAsync(CancellationToken ct)
    {
        var reader = _channel.Reader;
        while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
        {
            while (reader.TryRead(out var item))
            {
                try
                {
                    await ProcessItemAsync(item, ct).ConfigureAwait(false);
                    item.Completion?.TrySetResult();
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    item.Completion?.TrySetCanceled(ct);
                    throw;
                }
                catch (Exception ex)
                {
                    item.Completion?.TrySetException(ex);
                }
                finally
                {
                    Interlocked.Decrement(ref _currentQueuedItems);
                    ReleaseByteBudget(item.EstimatedBytes);
                }
            }
        }
    }

    private async ValueTask ProcessItemAsync(PipelineWorkItem item, CancellationToken ct)
    {
        var effects = item.Effects;

        if (effects.IsEmpty)
        {
            Interlocked.Increment(ref _totalEmptyBatchesCommitted);
            Interlocked.Increment(ref _totalProcessedBatches);
            return;
        }

        // Deliver results immediately and independently of child task execution (D03 nonlinear requirement).
        if (effects.Results.Count > 0 && _resultSink is not null)
        {
            await _resultSink.WriteBatchAsync(item.RunId, effects.Results, ct).ConfigureAwait(false);
            Interlocked.Add(ref _totalResultsDelivered, effects.Results.Count);
        }

        if (effects.ChildTasks.Count > 0)
        {
            var effectiveChildSink = item.RunScopedChildSink ?? _childTaskSink;
            if (effectiveChildSink is not null)
            {
                await effectiveChildSink.EnqueueChildTasksAsync(item.RunId, item.TaskId, effects.ChildTasks, ct).ConfigureAwait(false);
                Interlocked.Add(ref _totalChildTasksDispatched, effects.ChildTasks.Count);
            }
        }

        if ((effects.AssetRequests.Count > 0 || effects.AssetContents.Count > 0) && _assetSink is not null)
        {
            await _assetSink.HandleAssetsAsync(
                item.RunId,
                item.TaskId,
                effects.AssetRequests,
                effects.AssetContents,
                ct).ConfigureAwait(false);
        }

        if (effects.Events.Count > 0 && _eventPublisher is not null)
        {
            var messages = new OutboxMessage[effects.Events.Count];
            for (var i = 0; i < effects.Events.Count; i++)
            {
                var ev = effects.Events[i];
                messages[i] = new OutboxMessage(
                    ev.EventId,
                    Topic: "crawler.events",
                    EventType: ev.EventType,
                    PayloadUtf8: ev.PayloadUtf8,
                    PartitionKey: ev.PartitionKey,
                    CreatedAtUtc: ev.OccurredAtUtc,
                    DeliveryAttempts: 0);
            }

            await _eventPublisher.PublishBatchAsync(messages, ct).ConfigureAwait(false);
        }

        if (effects.Checkpoints.Count > 0 && _checkpointSink is not null)
        {
            await _checkpointSink.SaveCheckpointsAsync(item.RunId, item.TaskId, effects.Checkpoints, ct).ConfigureAwait(false);
        }

        Interlocked.Increment(ref _totalProcessedBatches);
    }

    private ValueTask ReserveByteBudgetAsync(long bytes, CancellationToken ct)
    {
        if (bytes <= 0)
        {
            return ValueTask.CompletedTask;
        }

        ByteReservationWaiter waiter;
        lock (_byteGateLock)
        {
            if (_byteWaiters.Count == 0 && CanFitBytesLocked(bytes))
            {
                CommitReservedBytesLocked(bytes);
                return ValueTask.CompletedTask;
            }

            Interlocked.Increment(ref _totalBackpressureWaits);
            waiter = new ByteReservationWaiter(bytes);
            _byteWaiters.Enqueue(waiter);
        }

        return AwaitByteWaiterAsync(waiter, ct);
    }

    private async ValueTask AwaitByteWaiterAsync(ByteReservationWaiter waiter, CancellationToken ct)
    {
        using var reg = ct.Register(
            static state =>
            {
                var (self, w, token) = ((PipelineProcessor, ByteReservationWaiter, CancellationToken))state!;
                self.CancelByteWaiter(w, token);
            },
            (this, waiter, ct));

        await waiter.Tcs.Task.ConfigureAwait(false);
    }

    private void CancelByteWaiter(ByteReservationWaiter waiter, CancellationToken ct)
    {
        var shouldDrain = false;
        lock (_byteGateLock)
        {
            if (waiter.TryCancel(ct))
            {
                shouldDrain = true;
            }
        }

        if (shouldDrain)
        {
            DrainByteWaiters();
        }
    }

    private void ReleaseByteBudget(long bytes)
    {
        if (bytes <= 0)
        {
            return;
        }

        lock (_byteGateLock)
        {
            var next = _currentBufferedBytes - bytes;
            _currentBufferedBytes = next < 0 ? 0 : next;
            DrainByteWaitersLocked();
        }
    }

    private void DrainByteWaiters()
    {
        lock (_byteGateLock)
        {
            DrainByteWaitersLocked();
        }
    }

    private void DrainByteWaitersLocked()
    {
        while (_byteWaiters.Count > 0)
        {
            var head = _byteWaiters.Peek();
            if (head.IsCompleted)
            {
                _byteWaiters.Dequeue();
                continue;
            }

            if (!CanFitBytesLocked(head.Bytes))
            {
                break;
            }

            _byteWaiters.Dequeue();
            if (head.TryGrant())
            {
                CommitReservedBytesLocked(head.Bytes);
            }
        }
    }

    private bool CanFitBytesLocked(long bytes) =>
        _currentBufferedBytes == 0 || (_currentBufferedBytes + bytes) <= _options.MaxBufferedBytes;

    private void CommitReservedBytesLocked(long bytes)
    {
        _currentBufferedBytes += bytes;
        if (_currentBufferedBytes > _peakBufferedBytes)
        {
            _peakBufferedBytes = _currentBufferedBytes;
        }
    }

    private void DrainOrphanedQueuedItems()
    {
        var reader = _channel.Reader;
        while (reader.TryRead(out var orphaned))
        {
            orphaned.Completion?.TrySetCanceled();
            Interlocked.Decrement(ref _currentQueuedItems);
            ReleaseByteBudget(orphaned.EstimatedBytes);
        }
    }

    private void CancelRemainingByteWaiters()
    {
        lock (_byteGateLock)
        {
            while (_byteWaiters.Count > 0)
            {
                var waiter = _byteWaiters.Dequeue();
                waiter.TryCancel(CancellationToken.None);
            }
        }
    }

    private readonly record struct PipelineWorkItem(
        RunId RunId,
        GlobalTaskId TaskId,
        AttemptEpoch Attempt,
        CrawlEffects Effects,
        long EstimatedBytes,
        IChildTaskSink? RunScopedChildSink,
        TaskCompletionSource? Completion);

    private sealed class ByteReservationWaiter(long bytes)
    {
        private int _state;

        public long Bytes { get; } = bytes;

        public TaskCompletionSource Tcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool IsCompleted => Volatile.Read(ref _state) != 0;

        public bool TryGrant()
        {
            if (Interlocked.CompareExchange(ref _state, 1, 0) == 0)
            {
                Tcs.TrySetResult();
                return true;
            }

            return false;
        }

        public bool TryCancel(CancellationToken ct)
        {
            if (Interlocked.CompareExchange(ref _state, 2, 0) == 0)
            {
                if (ct.CanBeCanceled)
                {
                    Tcs.TrySetCanceled(ct);
                }
                else
                {
                    Tcs.TrySetCanceled();
                }

                return true;
            }

            return false;
        }
    }
}
