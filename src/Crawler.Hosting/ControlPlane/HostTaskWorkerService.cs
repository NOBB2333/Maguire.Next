using System.Collections.Concurrent;
using System.Globalization;
using System.Threading.Channels;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Production background worker executing durable Frontier tasks through the SINGLE unified
/// <see cref="TaskExecutionEngine"/> + <see cref="IRequestExecutor"/> + <see cref="PipelineProcessor"/> +
/// <see cref="IFrontierStore"/> commit path (Design 09 §1, TECHNICAL-SPEC.md §5.1–§5.2).
/// Active ONLY in <see cref="HostRole.Worker"/> and <see cref="HostRole.All"/> roles; uses a fixed-size worker pool
/// over a bounded channel (zero per-task <see cref="Task.Run(Action)"/> or per-task timers).
/// </summary>
public sealed class HostTaskWorkerService : BackgroundService
{
    private readonly IFrontierStore _frontierStore;
    private readonly IControlPlaneStore _controlStore;
    private readonly TaskExecutionEngine _executionEngine;
    private readonly ControlPlaneCoordinator _coordinator;
    private readonly ControlPlaneEventHub _eventHub;
    private readonly ControlPlaneOptions _options;
    private readonly ControlPlaneMetrics _metrics;
    private readonly PluginLifecycleManager? _pluginLifecycle;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<HostTaskWorkerService> _logger;
    private long _telemetrySequence;

    /// <summary>Initializes a <see cref="HostTaskWorkerService"/>.</summary>
    public HostTaskWorkerService(
        IFrontierStore frontierStore,
        IControlPlaneStore controlStore,
        TaskExecutionEngine executionEngine,
        ControlPlaneCoordinator coordinator,
        ControlPlaneEventHub eventHub,
        ControlPlaneOptions options,
        ControlPlaneMetrics metrics,
        ILogger<HostTaskWorkerService> logger,
        PluginLifecycleManager? pluginLifecycle = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentNullException.ThrowIfNull(controlStore);
        ArgumentNullException.ThrowIfNull(executionEngine);
        ArgumentNullException.ThrowIfNull(coordinator);
        ArgumentNullException.ThrowIfNull(eventHub);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(metrics);
        ArgumentNullException.ThrowIfNull(logger);

        _frontierStore = frontierStore;
        _controlStore = controlStore;
        _executionEngine = executionEngine;
        _coordinator = coordinator;
        _eventHub = eventHub;
        _options = options;
        _metrics = metrics;
        _logger = logger;
        _pluginLifecycle = pluginLifecycle;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var workerId = new WorkerId(_options.WorkerId);
        var shouldExecuteTasks = _options.Role is HostRole.All or HostRole.Worker;

        await RegisterNodeAndDefaultPartitionAsync(workerId, WorkerState.Active, stoppingToken).ConfigureAwait(false);

        if (!shouldExecuteTasks)
        {
            // Non-worker roles (api, coordinator) only refresh node registration heartbeat and never claim tasks.
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken).ConfigureAwait(false);
                    await RegisterNodeAndDefaultPartitionAsync(workerId, WorkerState.Active, stoppingToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Clean shutdown.
            }
            finally
            {
                await TryMarkOfflineAsync(workerId).ConfigureAwait(false);
            }

            return;
        }

        // Fixed bounded work channel + fixed worker pool (zero unbounded queues, zero per-task Task.Run).
        var maxConcurrency = Math.Max(1, _options.WorkerMaxConcurrentTasks);
        var workChannel = Channel.CreateBounded<ClaimedWorkItem>(new BoundedChannelOptions(maxConcurrency * 2)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = true,
            SingleReader = false,
        });

        var activeLeases = new ConcurrentDictionary<long, LeaseRenewalItem>();
        using var renewalCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var renewalLoop = RunLeaseRenewalLoopAsync(workerId, activeLeases, renewalCts.Token);

        var workerLoops = new Task[maxConcurrency];
        for (var i = 0; i < maxConcurrency; i++)
        {
            workerLoops[i] = RunWorkerSlotAsync(workerId, workChannel.Reader, activeLeases, stoppingToken);
        }

        var lastMaintenanceUtc = DateTimeOffset.MinValue;
        var lastHeartbeatUtc = _timeProvider.GetUtcNow();
        var defaultPartition = new PartitionId(0);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var now = _timeProvider.GetUtcNow();
                if (now - lastHeartbeatUtc >= TimeSpan.FromSeconds(5))
                {
                    await RefreshHeartbeatPreservingDrainAsync(workerId, stoppingToken).ConfigureAwait(false);
                    lastHeartbeatUtc = now;
                }

                // Respect external worker drain command (POST /v1/workers/{id}/drain).
                var selfNode = await _controlStore.GetWorkerNodeAsync(workerId, stoppingToken).ConfigureAwait(false);
                if (selfNode is { State: WorkerState.Draining or WorkerState.Offline or WorkerState.Expired })
                {
                    await _eventHub.WaitForWorkAsync(TimeSpan.FromMilliseconds(200), stoppingToken).ConfigureAwait(false);
                    continue;
                }

                // Periodic due-retry promotion & expired-lease recovery (partition 0).
                if (now - lastMaintenanceUtc >= TimeSpan.FromMilliseconds(250))
                {
                    try
                    {
                        var promoted = await _frontierStore.PromoteDueRetryTasksAsync(defaultPartition, 64, stoppingToken)
                            .ConfigureAwait(false);
                        var recovered = await _frontierStore.RecoverExpiredLeasesAsync(defaultPartition, 64, stoppingToken)
                            .ConfigureAwait(false);
                        if (promoted > 0 || recovered > 0)
                        {
                            _eventHub.SignalWorkerWakeup();
                        }
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
#pragma warning disable CA1031 // Maintenance loop isolates transient storage errors without crashing worker host.
                    catch (Exception ex)
                    {
                        _logger.LogWarning("Worker maintenance tick encountered transient error: {Error}", SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                    }
#pragma warning restore CA1031

                    lastMaintenanceUtc = now;
                }

                var claimedAny = false;
                try
                {
                    // Paginate across ALL active runs via keyset cursor so runs beyond #64 are NEVER starved (WP09-07).
                    const int pageSize = 64;
                    string? runCursor = null;
                    while (!stoppingToken.IsCancellationRequested)
                    {
                        var activeRuns = await _controlStore
                            .ListActiveRunsAsync(pageSize, afterRunId: runCursor, ct: stoppingToken)
                            .ConfigureAwait(false);
                        if (activeRuns.Count == 0)
                        {
                            break;
                        }

                        foreach (var run in activeRuns)
                        {
                            stoppingToken.ThrowIfCancellationRequested();

                            if (run.State == RunState.Pausing)
                            {
                                // Opportunistically trigger GracefulDrain convergence when zero active leases remain.
                                _ = await _frontierStore.GetRunAsync(run.RunId, stoppingToken).ConfigureAwait(false);
                                continue;
                            }

                            if (run.State != RunState.Running)
                            {
                                continue;
                            }

                            var batch = await _frontierStore.ClaimBatchAsync(
                                run.RunId,
                                defaultPartition,
                                workerId,
                                maxCount: Math.Min(maxConcurrency, 8),
                                leaseDuration: _options.TaskLeaseDuration,
                                ct: stoppingToken).ConfigureAwait(false);

                            if (batch.Count > 0)
                            {
                                claimedAny = true;
                                for (var i = 0; i < batch.Count; i++)
                                {
                                    var item = batch[i];
                                    activeLeases[item.TaskId.Value] = new LeaseRenewalItem(item.TaskId, item.LeaseEpoch);
                                    try
                                    {
                                        await workChannel.Writer.WriteAsync(new ClaimedWorkItem(run, item), stoppingToken)
                                            .ConfigureAwait(false);
                                    }
                                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                                    {
                                        // Release this unwritten item and any remaining items from the claimed batch immediately.
                                        var unwritten = new List<LeaseRenewalItem>(batch.Count - i);
                                        for (var j = i; j < batch.Count; j++)
                                        {
                                            var rem = batch[j];
                                            activeLeases.TryRemove(rem.TaskId.Value, out _);
                                            unwritten.Add(new LeaseRenewalItem(rem.TaskId, rem.LeaseEpoch));
                                        }

                                        await TryReleaseLeasesAsync(workerId, unwritten).ConfigureAwait(false);
                                        throw;
                                    }
                                }
                            }
                            else if (!run.IsContinuous)
                            {
                                await TryFinalizeAndNotifyRunAsync(run, stoppingToken).ConfigureAwait(false);
                            }
                        }

                        if (activeRuns.Count < pageSize)
                        {
                            break;
                        }

                        runCursor = activeRuns[^1].RunId.Value;
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
#pragma warning disable CA1031 // Claim loop isolates transient storage errors without killing the host process.
                catch (Exception ex)
                {
                    _logger.LogWarning("Worker claim loop error: {Error}", SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                    await Task.Delay(TimeSpan.FromMilliseconds(200), stoppingToken).ConfigureAwait(false);
                }
#pragma warning restore CA1031

                if (!claimedAny)
                {
                    await _eventHub.WaitForWorkAsync(_options.WorkerPollInterval, stoppingToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown.
        }
        finally
        {
            workChannel.Writer.TryComplete();

            // Drain ALL buffered unstarted tasks from workChannel and release their leases immediately on shutdown (WP09-07).
            await DrainAndReleaseBufferedItemsAsync(workerId, workChannel.Reader, activeLeases).ConfigureAwait(false);

            try
            {
                await Task.WhenAll(workerLoops).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Shutdown cancellation.
            }

            await renewalCts.CancelAsync().ConfigureAwait(false);
            try
            {
                await renewalLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Shutdown cancellation.
            }

            // Final defensive drain of any remaining buffered or tracked leases.
            await DrainAndReleaseBufferedItemsAsync(workerId, workChannel.Reader, activeLeases).ConfigureAwait(false);
            if (!activeLeases.IsEmpty)
            {
                var leftover = activeLeases.Values.ToArray();
                activeLeases.Clear();
                await TryReleaseLeasesAsync(workerId, leftover).ConfigureAwait(false);
            }

            await TryMarkOfflineAsync(workerId).ConfigureAwait(false);
        }
    }

    private async Task RunLeaseRenewalLoopAsync(
        WorkerId workerId,
        ConcurrentDictionary<long, LeaseRenewalItem> activeLeases,
        CancellationToken ct)
    {
        // Single shared periodic batch lease-renewal loop (interval = TaskLeaseDuration / 3; ZERO per-task timers; WP09-07).
        var intervalMs = Math.Max(150.0, _options.TaskLeaseDuration.TotalMilliseconds / 3.0);
        var interval = TimeSpan.FromMilliseconds(intervalMs);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                await Task.Delay(interval, ct).ConfigureAwait(false);
                if (activeLeases.IsEmpty)
                {
                    continue;
                }

                var snapshot = activeLeases.Values.ToArray();
                if (snapshot.Length == 0)
                {
                    continue;
                }

                try
                {
                    await _frontierStore
                        .RenewLeasesAsync(workerId, snapshot, _options.TaskLeaseDuration, ct)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
#pragma warning disable CA1031 // Renewal errors are logged sanitized; next tick retries cleanly.
                catch (Exception ex)
                {
                    _logger.LogWarning(
                        "Batch lease renewal failed for {Count} active task(s): {Error}",
                        snapshot.Length,
                        SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                }
#pragma warning restore CA1031
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Clean shutdown.
        }
    }

    private async Task DrainAndReleaseBufferedItemsAsync(
        WorkerId workerId,
        ChannelReader<ClaimedWorkItem> reader,
        ConcurrentDictionary<long, LeaseRenewalItem> activeLeases)
    {
        List<LeaseRenewalItem>? buffered = null;
        while (reader.TryRead(out var unstarted))
        {
            activeLeases.TryRemove(unstarted.Claimed.TaskId.Value, out _);
            buffered ??= [];
            buffered.Add(new LeaseRenewalItem(unstarted.Claimed.TaskId, unstarted.Claimed.LeaseEpoch));
        }

        if (buffered is { Count: > 0 })
        {
            await TryReleaseLeasesAsync(workerId, buffered).ConfigureAwait(false);
        }
    }

    private async Task TryReleaseLeasesAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items)
    {
        if (items.Count == 0)
        {
            return;
        }

        try
        {
            await _frontierStore.ReleaseAsync(workerId, items, CancellationToken.None).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // Best-effort shutdown release must not throw from finally.
        catch (Exception)
        {
            // Lease recovery will pick up any unreleased leases after lease expiry.
        }
#pragma warning restore CA1031
    }

    private async Task RunWorkerSlotAsync(
        WorkerId workerId,
        ChannelReader<ClaimedWorkItem> reader,
        ConcurrentDictionary<long, LeaseRenewalItem> activeLeases,
        CancellationToken stoppingToken)
    {
        try
        {
            await foreach (var work in reader.ReadAllAsync(stoppingToken).ConfigureAwait(false))
            {
                await ExecuteAndCommitClaimedTaskAsync(workerId, work.Run, work.Claimed, activeLeases, stoppingToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown.
        }
    }

    private async Task ExecuteAndCommitClaimedTaskAsync(
        WorkerId workerId,
        RunView run,
        ClaimedTask claimed,
        ConcurrentDictionary<long, LeaseRenewalItem> activeLeases,
        CancellationToken stoppingToken)
    {
        try
        {
            var dispatchCtx = new TaskDispatchContext(
                RunId: claimed.RunId,
                TaskId: claimed.TaskId,
                Attempt: claimed.LeaseEpoch,
                TenantId: run.TenantId,
                SolutionId: run.SolutionId,
                SpiderId: claimed.Spec.SpiderId ?? run.SpiderId,
                SpiderVersionHash: string.IsNullOrWhiteSpace(claimed.Spec.SpiderVersionHash)
                    ? run.PackageContentHash
                    : claimed.Spec.SpiderVersionHash,
                TaskSpec: claimed.Spec,
                PolicyRevision: claimed.RunRevision,
                TaskClass: claimed.Spec.TaskKind.ToString().ToLowerInvariant());

            TaskExecutionOutcome outcome;
            try
            {
                outcome = await _executionEngine
                    .ExecuteTaskAttemptAsync(
                        dispatchCtx,
                        waitForPipelineDelivery: true,
                        runScopedChildSink: null,
                        ct: stoppingToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Release lease cleanly on host shutdown so another worker can immediately resume.
                await TryReleaseLeasesAsync(workerId, [new LeaseRenewalItem(claimed.TaskId, claimed.LeaseEpoch)])
                    .ConfigureAwait(false);
                return;
            }
#pragma warning disable CA1031 // Unexpected execution engine faults convert into sanitized PermanentFailure commits.
            catch (Exception ex)
            {
                outcome = TaskExecutionOutcome.PermanentFailure(
                    ErrorCategory.PluginFault,
                    SensitiveDataRedactor.SanitizeExceptionSummary(ex));
            }
#pragma warning restore CA1031

            var commitIdemKey = string.Create(
                CultureInfo.InvariantCulture,
                $"commit:{claimed.TaskId.Value}:{claimed.LeaseEpoch.Value}");

            IReadOnlyList<CommitItemResult> commitResults;
            try
            {
                commitResults = await _frontierStore.CommitBatchAsync(
                    new CommitBatchRequest(
                        claimed.RunId,
                        claimed.PartitionId,
                        claimed.RunRevision,
                        [new CommitBatchItem(claimed.TaskId, claimed.LeaseEpoch, workerId, outcome, commitIdemKey)]),
                    CancellationToken.None).ConfigureAwait(false);
            }
#pragma warning disable CA1031 // Commit exceptions are logged sanitized without crashing worker slot.
            catch (Exception ex)
            {
                _logger.LogWarning(
                    "CommitBatchAsync failed for task {TaskId}: {Error}",
                    claimed.TaskId.Value,
                    SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                return;
            }
#pragma warning restore CA1031

            if (commitResults.Count == 0 || !commitResults[0].Accepted)
            {
                return;
            }

            var committed = commitResults[0];
            _metrics.RecordWorkerTaskProcessed(committed.ResultingState.ToString(), outcome.ErrorCategory.ToString());

            // Wake /invoke waiters IMMEDIATELY upon durable commit (NEVER blocked by event/outbox persistence; WP09-07).
            if (TaskStateMachine.IsTerminal(committed.ResultingState))
            {
                _eventHub.NotifyTaskTerminal(claimed.TaskId, committed.ResultingState);
            }

            if (committed.AcceptedChildTasks > 0)
            {
                _eventHub.SignalWorkerWakeup();
            }

            var eventType = committed.ResultingState switch
            {
                TaskState.Succeeded => "task.succeeded",
                TaskState.RetryWait => "task.retry_scheduled",
                TaskState.Dead => "task.failed",
                TaskState.Cancelled => "task.cancelled",
                _ => "task.updated",
            };

            await _coordinator.EmitRunEventInternalAsync(
                run.RunId,
                run.TenantId,
                eventType,
                new
                {
                    runId = run.RunId.Value,
                    taskId = claimed.TaskId.Value.ToString(CultureInfo.InvariantCulture),
                    leaseEpoch = claimed.LeaseEpoch.Value,
                    state = committed.ResultingState.ToString(),
                    acceptedChildTasks = committed.AcceptedChildTasks,
                    resultCount = outcome.Effects.Results.Count,
                    errorCategory = outcome.ErrorCategory == ErrorCategory.None ? null : outcome.ErrorCategory.ToString(),
                    errorSummary = outcome.ErrorMessage,
                },
                CancellationToken.None).ConfigureAwait(false);

            if (!run.IsContinuous)
            {
                await TryFinalizeAndNotifyRunAsync(run, CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            activeLeases.TryRemove(claimed.TaskId.Value, out _);
        }
    }

    private async Task TryFinalizeAndNotifyRunAsync(RunView run, CancellationToken ct)
    {
        var finalization = await _frontierStore.TryFinalizeRunAsync(run.RunId, ct).ConfigureAwait(false);
        if (!finalization.Finalized)
        {
            return;
        }

        var evtType = finalization.ResultingState switch
        {
            RunState.Succeeded => "run.succeeded",
            RunState.CompletedWithErrors => "run.completed_with_errors",
            RunState.Failed => "run.failed",
            RunState.Cancelled => "run.cancelled",
            _ => "run.completed",
        };

        await _coordinator.EmitRunEventInternalAsync(
            run.RunId,
            run.TenantId,
            evtType,
            new
            {
                runId = run.RunId.Value,
                state = finalization.ResultingState.ToString(),
                revision = finalization.ResultingRevision.Value,
            },
            ct).ConfigureAwait(false);

        if (_pluginLifecycle is not null)
        {
            try
            {
                await _pluginLifecycle.UnpinRunAsync(run.RunId, ct).ConfigureAwait(false);
            }
            catch
            {
                // Run may not have been pinned to a dynamic plugin package.
            }
        }
    }

    private async Task RegisterNodeAndDefaultPartitionAsync(WorkerId workerId, WorkerState state, CancellationToken ct)
    {
        try
        {
            var seq = Interlocked.Increment(ref _telemetrySequence);
            string[] pluginVersions = [];
            if (_pluginLifecycle is not null)
            {
                var versions = await _pluginLifecycle.ListVersionsAsync(ct: ct).ConfigureAwait(false);
                pluginVersions = versions.Select(static v => v.VersionKey.ToString()).ToArray();
            }

            await _controlStore.UpsertWorkerNodeAsync(
                new WorkerNodeView(
                    workerId,
                    _options.WorkerIncarnation,
                    state,
                    _options.Role.ToString().ToLowerInvariant(),
                    _options.Zone,
                    ["http", "parsing", "collectible-alc"],
                    pluginVersions,
                    _timeProvider.GetUtcNow(),
                    seq),
                ct).ConfigureAwait(false);

            var existingParts = await _controlStore.ListPartitionsAsync(ct).ConfigureAwait(false);
            if (existingParts.Count == 0)
            {
                await _controlStore.UpsertPartitionOwnershipAsync(
                    new PartitionOwnershipView(
                        new PartitionId(0),
                        new ShardId("shard-0"),
                        RouteVersion: 1,
                        OwnerId: workerId,
                        OwnerEpoch: 1,
                        LeaseUntilUtc: _timeProvider.GetUtcNow().AddMinutes(5),
                        Phase: RebalancePhase.Active),
                    ct).ConfigureAwait(false);
            }
        }
#pragma warning disable CA1031 // Startup heartbeat failure must not crash host; readiness probe reports DB health.
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            _logger.LogWarning("Worker node registration failed: {Error}", SensitiveDataRedactor.SanitizeExceptionSummary(ex));
        }
#pragma warning restore CA1031
    }

    private async Task RefreshHeartbeatPreservingDrainAsync(WorkerId workerId, CancellationToken ct)
    {
        try
        {
            var existing = await _controlStore.GetWorkerNodeAsync(workerId, ct).ConfigureAwait(false);
            var effectiveState = existing is { State: WorkerState.Draining } ? WorkerState.Draining : WorkerState.Active;
            await RegisterNodeAndDefaultPartitionAsync(workerId, effectiveState, ct).ConfigureAwait(false);
        }
#pragma warning disable CA1031
        catch (Exception)
        {
            // Transient heartbeat error ignored.
        }
#pragma warning restore CA1031
    }

    private async Task TryMarkOfflineAsync(WorkerId workerId)
    {
        try
        {
            await _controlStore.SetWorkerStateAsync(workerId, WorkerState.Offline, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch
        {
            // Best-effort offline transition during host shutdown.
        }
    }

    private readonly record struct ClaimedWorkItem(RunView Run, ClaimedTask Claimed);
}
