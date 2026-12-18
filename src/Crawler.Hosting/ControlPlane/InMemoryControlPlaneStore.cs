using System.Globalization;
using System.Text;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Thread-safe in-memory <see cref="IControlPlaneStore"/> intended for fast unit testing and ephemeral local embedding.
/// Production and durable acceptance runs use <c>SqliteControlPlaneStore</c> or <c>PostgresControlPlaneStore</c>.
/// </summary>
public sealed class InMemoryControlPlaneStore : IControlPlaneStore
{
    private readonly Lock _gate = new();
    private readonly TimeProvider _timeProvider;
    private readonly IFrontierStore? _frontierStore;

    private readonly Dictionary<(string TenantId, string ScopeKey, string IdempotencyKey), IdempotencyEntry> _idempotency = [];
    private readonly Dictionary<string, InvocationLink> _invocations = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ControlOperationRecord> _operations = new(StringComparer.Ordinal);
    private readonly Dictionary<string, RunView> _runs = new(StringComparer.Ordinal);
    private readonly Dictionary<long, TaskView> _tasks = [];
    private readonly Dictionary<long, List<TaskAttemptView>> _attempts = [];
    private readonly Dictionary<long, ControlResultRecord> _results = [];
    private readonly Dictionary<string, List<RunEventRecord>> _eventsByRun = new(StringComparer.Ordinal);
    private readonly Dictionary<string, (long MinRetainedSeq, long LatestSeq)> _eventHorizons = new(StringComparer.Ordinal);
    private readonly Dictionary<string, SubscriptionRecord> _subscriptions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, SubscriptionDeliveryRecord> _deliveries = new(StringComparer.Ordinal);
    private readonly Dictionary<string, WorkerNodeView> _workers = new(StringComparer.Ordinal);
    private readonly Dictionary<int, PartitionOwnershipView> _partitions = [];

    private long _eventSeqCounter;
    private bool _isHealthy = true;

    /// <summary>Initializes an <see cref="InMemoryControlPlaneStore"/>.</summary>
    public InMemoryControlPlaneStore(IFrontierStore? frontierStore = null, TimeProvider? timeProvider = null)
    {
        _frontierStore = frontierStore;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Sets simulated store health for readiness probe tests.</summary>
    public void SetHealthy(bool healthy)
    {
        lock (_gate)
        {
            _isHealthy = healthy;
        }
    }

    /// <summary>Seeds a synthetic <see cref="RunView"/> directly in unit tests when no <see cref="IFrontierStore"/> is attached.</summary>
    public void SeedRun(RunView run)
    {
        ArgumentNullException.ThrowIfNull(run);
        lock (_gate)
        {
            _runs[run.RunId.Value] = run;
        }
    }

    /// <summary>Seeds a synthetic <see cref="TaskView"/> directly in unit tests.</summary>
    public void SeedTask(TaskView task)
    {
        ArgumentNullException.ThrowIfNull(task);
        lock (_gate)
        {
            _tasks[task.TaskId.Value] = task;
        }
    }

    /// <summary>Seeds a synthetic <see cref="ControlResultRecord"/> directly in unit tests.</summary>
    public void SeedResult(ControlResultRecord result)
    {
        ArgumentNullException.ThrowIfNull(result);
        lock (_gate)
        {
            _results[result.ResultSequence] = result;
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> ProbeHealthAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_isHealthy);
        }
    }

    /// <inheritdoc />
    public ValueTask<IdempotencyClaimResult> TryClaimIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        string requestBodySha256,
        TimeSpan? inProgressClaimTtl = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = (tenantId, scopeKey, idempotencyKey);
        var now = _timeProvider.GetUtcNow();
        var staleCutoff = now.Subtract(inProgressClaimTtl ?? TimeSpan.FromSeconds(60));

        lock (_gate)
        {
            if (!_idempotency.TryGetValue(key, out var existing))
            {
                _idempotency[key] = new IdempotencyEntry(
                    tenantId,
                    scopeKey,
                    idempotencyKey,
                    requestBodySha256,
                    0,
                    null,
                    false,
                    now,
                    now);
                return ValueTask.FromResult(new IdempotencyClaimResult(IdempotencyClaimOutcome.Claimed));
            }

            if (!existing.Completed && existing.UpdatedAtUtc <= staleCutoff)
            {
                _idempotency[key] = new IdempotencyEntry(
                    tenantId,
                    scopeKey,
                    idempotencyKey,
                    requestBodySha256,
                    0,
                    null,
                    false,
                    now,
                    now);
                return ValueTask.FromResult(new IdempotencyClaimResult(IdempotencyClaimOutcome.Claimed));
            }

            if (!string.Equals(existing.RequestBodySha256, requestBodySha256, StringComparison.OrdinalIgnoreCase))
            {
                return ValueTask.FromResult(new IdempotencyClaimResult(IdempotencyClaimOutcome.Conflict, existing));
            }

            return ValueTask.FromResult(existing.Completed
                ? new IdempotencyClaimResult(IdempotencyClaimOutcome.Replay, existing)
                : new IdempotencyClaimResult(IdempotencyClaimOutcome.InProgress, existing));
        }
    }

    /// <inheritdoc />
    public ValueTask CompleteIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        int statusCode,
        string responseJson,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = (tenantId, scopeKey, idempotencyKey);
        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (_idempotency.TryGetValue(key, out var existing))
            {
                _idempotency[key] = existing with
                {
                    StatusCode = statusCode,
                    ResponseJson = responseJson,
                    Completed = true,
                    UpdatedAtUtc = now,
                };
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask ReleaseFailedIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = (tenantId, scopeKey, idempotencyKey);
        lock (_gate)
        {
            if (_idempotency.TryGetValue(key, out var existing) && !existing.Completed)
            {
                _idempotency.Remove(key);
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask SaveInvocationLinkAsync(InvocationLink link, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(link);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _invocations.TryAdd(link.InvocationId.Value, link);
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<InvocationLink?> GetInvocationLinkAsync(InvocationId invocationId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_invocations.TryGetValue(invocationId.Value, out var link) ? link : null);
        }
    }

    /// <inheritdoc />
    public ValueTask SaveControlOperationAsync(ControlOperationRecord operation, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _operations[operation.OperationId] = operation;
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask UpdateControlOperationAsync(
        string operationId,
        ControlOperationState state,
        long? appliedRevision,
        string? summary,
        DateTimeOffset? completedAtUtc,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (_operations.TryGetValue(operationId, out var existing))
            {
                _operations[operationId] = existing with
                {
                    State = state,
                    AppliedRevision = appliedRevision ?? existing.AppliedRevision,
                    Summary = summary ?? existing.Summary,
                    UpdatedAtUtc = now,
                    CompletedAtUtc = completedAtUtc ?? existing.CompletedAtUtc,
                };
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_operations.TryGetValue(operationId, out var op) ? op : null);
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunView?> GetRunViewAsync(RunId runId, CancellationToken ct = default)
    {
        if (_frontierStore is not null)
        {
            var r = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false);
            if (r is not null)
            {
                return ToRunView(r);
            }
        }

        lock (_gate)
        {
            return _runs.TryGetValue(runId.Value, out var run) ? run : null;
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<RunView>> ListActiveRunsAsync(
        int limit = 256,
        string? afterRunId = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            IReadOnlyList<RunView> list = _runs.Values
                .Where(r => r.State is RunState.Running or RunState.Pausing &&
                            (string.IsNullOrWhiteSpace(afterRunId) ||
                             string.CompareOrdinal(r.RunId.Value, afterRunId) > 0))
                .OrderBy(static r => r.RunId.Value, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();
            return ValueTask.FromResult(list);
        }
    }

    /// <inheritdoc />
    public async ValueTask<TaskView?> GetTaskViewAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        if (_frontierStore is not null)
        {
            var t = await _frontierStore.GetTaskAsync(taskId, ct).ConfigureAwait(false);
            if (t is not null)
            {
                var r = await _frontierStore.GetRunAsync(t.RunId, ct).ConfigureAwait(false);
                if (r is not null)
                {
                    return ToTaskView(t, r);
                }
            }
        }

        lock (_gate)
        {
            return _tasks.TryGetValue(taskId.Value, out var task) ? task : null;
        }
    }

    /// <inheritdoc />
    public async ValueTask<PagedResult<TaskView>> QueryTasksAsync(ControlTaskQueryFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var limit = Math.Clamp(filter.Limit, 1, 1000);

        if (_frontierStore is not null && filter.RunId is { IsValid: true } runId)
        {
            var run = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false);
            if (run is null)
            {
                return new PagedResult<TaskView>([], null, false);
            }

            if (filter.TenantId is { IsValid: true } tid && run.TenantId != tid)
            {
                return new PagedResult<TaskView>([], null, false);
            }

            var rawTasks = await _frontierStore.QueryTasksAsync(
                new TaskQueryFilter(runId, filter.State, filter.AfterTaskId, limit * 4),
                ct).ConfigureAwait(false);

            var filtered = rawTasks
                .Select(t => ToTaskView(t, run))
                .Where(t => MatchesTaskFilter(t, filter))
                .Take(limit + 1)
                .ToList();

            return BuildTaskPage(filtered, limit);
        }

        lock (_gate)
        {
            var filtered = _tasks.Values
                .Where(t => MatchesTaskFilter(t, filter))
                .OrderBy(static t => t.TaskId.Value)
                .Take(limit + 1)
                .ToList();
            return BuildTaskPage(filtered, limit);
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskAttemptView>> QueryTaskAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        if (_frontierStore is not null)
        {
            var t = await _frontierStore.GetTaskAsync(taskId, ct).ConfigureAwait(false);
            if (t is not null)
            {
                var attempts = await _frontierStore.QueryAttemptsAsync(taskId, ct).ConfigureAwait(false);
                return attempts.Select(a => new TaskAttemptView(
                    a.TaskId,
                    a.LeaseEpoch.Value,
                    t.RunId,
                    a.WorkerId,
                    a.ResultingState,
                    a.ErrorCategory,
                    a.ErrorSummary,
                    a.StartedAtUtc,
                    a.CompletedAtUtc,
                    a.CompletedAtUtc.HasValue ? Math.Max(0, (a.CompletedAtUtc.Value - a.StartedAtUtc).TotalMilliseconds) : null)).ToArray();
            }
        }

        lock (_gate)
        {
            return _attempts.TryGetValue(taskId.Value, out var list)
                ? list.OrderBy(static a => a.LeaseEpoch).ToArray()
                : [];
        }
    }

    /// <inheritdoc />
    public async ValueTask<PagedResult<ControlResultRecord>> QueryResultsAsync(ControlResultQueryFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var limit = Math.Clamp(filter.Limit, 1, 1000);

        if (_frontierStore is not null && filter.RunId is { IsValid: true } runId)
        {
            var run = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false);
            if (run is null || (filter.TenantId is { IsValid: true } tid && run.TenantId != tid))
            {
                return new PagedResult<ControlResultRecord>([], null, false);
            }

            var rawResults = await _frontierStore.QueryResultsAsync(
                new ResultQueryFilter(runId, filter.TaskId, filter.BusinessKey, filter.AfterSequence, limit + 1),
                ct).ConfigureAwait(false);

            var projected = new List<ControlResultRecord>(rawResults.Count);
            foreach (var r in rawResults)
            {
                var task = await _frontierStore.GetTaskAsync(r.TaskId, ct).ConfigureAwait(false);
                var rec = new ControlResultRecord(
                    r.ResultSequence.ToString(CultureInfo.InvariantCulture),
                    r.ResultSequence,
                    r.RunId,
                    r.TaskId,
                    run.TenantId,
                    task?.Spec.SourceId ?? "default",
                    task?.Spec.OperationId,
                    r.BusinessKey ?? task?.Spec.BusinessKey,
                    run.PackageVersion.Version,
                    string.Create(CultureInfo.InvariantCulture, $"{r.SchemaName}@v{r.SchemaVersion}"),
                    Encoding.UTF8.GetString(r.PayloadUtf8.Span),
                    r.ContentHash,
                    r.PayloadUtf8.Length,
                    r.CreatedAtUtc);

                if (MatchesResultFilter(rec, filter))
                {
                    projected.Add(rec);
                }
            }

            return BuildResultPage(projected, limit);
        }

        lock (_gate)
        {
            var filtered = _results.Values
                .Where(r => MatchesResultFilter(r, filter))
                .OrderBy(static r => r.ResultSequence)
                .Take(limit + 1)
                .ToList();
            return BuildResultPage(filtered, limit);
        }
    }

    /// <inheritdoc />
    public ValueTask<ControlResultRecord?> GetResultByIdAsync(long resultSequence, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_results.TryGetValue(resultSequence, out var r) ? r : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<RunEventRecord> AppendRunEventAsync(
        RunId runId,
        TenantId tenantId,
        string eventType,
        string payloadJson,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            var seq = ++_eventSeqCounter;
            var record = new RunEventRecord(seq, runId, tenantId, eventType, payloadJson, now);
            if (!_eventsByRun.TryGetValue(runId.Value, out var list))
            {
                list = [];
                _eventsByRun[runId.Value] = list;
            }

            list.Add(record);
            if (_eventHorizons.TryGetValue(runId.Value, out var horizon))
            {
                _eventHorizons[runId.Value] = (horizon.MinRetainedSeq, Math.Max(horizon.LatestSeq, seq));
            }
            else
            {
                _eventHorizons[runId.Value] = (seq, seq);
            }

            return ValueTask.FromResult(record);
        }
    }

    /// <inheritdoc />
    public ValueTask<RunEventPage> QueryRunEventsAsync(
        RunId runId,
        long afterEventSeq,
        int limit = 200,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var effectiveLimit = Math.Clamp(limit, 1, 1000);
        lock (_gate)
        {
            long? minRetained = null;
            long latest = 0;
            if (_eventHorizons.TryGetValue(runId.Value, out var horizon))
            {
                minRetained = horizon.MinRetainedSeq;
                latest = horizon.LatestSeq;
            }

            var resyncRequired = afterEventSeq > 0 &&
                                 ((minRetained.HasValue && afterEventSeq < minRetained.Value - 1) ||
                                  (latest > 0 && afterEventSeq > latest));

            if (resyncRequired || !_eventsByRun.TryGetValue(runId.Value, out var list))
            {
                return ValueTask.FromResult(new RunEventPage([], minRetained, latest, resyncRequired));
            }

            var events = list
                .Where(e => e.EventSeq > afterEventSeq)
                .OrderBy(static e => e.EventSeq)
                .Take(effectiveLimit)
                .ToArray();

            return ValueTask.FromResult(new RunEventPage(events, minRetained, latest, false));
        }
    }

    /// <inheritdoc />
    public ValueTask<int> PruneRunEventsBeforeAsync(RunId runId, long keepFromEventSeq, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var removed = 0;
            if (_eventsByRun.TryGetValue(runId.Value, out var list))
            {
                removed = list.RemoveAll(e => e.EventSeq < keepFromEventSeq);
            }

            if (_eventHorizons.TryGetValue(runId.Value, out var horizon))
            {
                _eventHorizons[runId.Value] = (Math.Max(horizon.MinRetainedSeq, keepFromEventSeq), horizon.LatestSeq);
            }
            else
            {
                _eventHorizons[runId.Value] = (keepFromEventSeq, keepFromEventSeq - 1);
            }

            return ValueTask.FromResult(removed);
        }
    }

    /// <inheritdoc />
    public ValueTask<SubscriptionRecord> CreateSubscriptionAsync(SubscriptionRecord subscription, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _subscriptions[subscription.SubscriptionId] = subscription;
            return ValueTask.FromResult(subscription);
        }
    }

    /// <inheritdoc />
    public ValueTask<SubscriptionRecord?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_subscriptions.TryGetValue(subscriptionId, out var sub) ? sub : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<SubscriptionRecord>> ListSubscriptionsAsync(
        TenantId? tenantId = null,
        bool enabledOnly = false,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            IReadOnlyList<SubscriptionRecord> result = _subscriptions.Values
                .Where(s => (tenantId is not { IsValid: true } tid || s.TenantId == tid) &&
                            (!enabledOnly || s.Enabled))
                .OrderBy(static s => s.CreatedAtUtc)
                .ThenBy(static s => s.SubscriptionId, StringComparer.Ordinal)
                .ToArray();
            return ValueTask.FromResult(result);
        }
    }

    /// <inheritdoc />
    public ValueTask<SubscriptionDeliveryRecord> RecordDeliveryAsync(
        SubscriptionDeliveryRecord delivery,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _deliveries[delivery.DeliveryId] = delivery;
            return ValueTask.FromResult(delivery);
        }
    }

    /// <inheritdoc />
    public ValueTask<PagedResult<SubscriptionDeliveryRecord>> QueryDeliveriesAsync(
        string subscriptionId,
        string? afterDeliveryId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var effectiveLimit = Math.Clamp(limit, 1, 1000);
        lock (_gate)
        {
            var items = _deliveries.Values
                .Where(d => string.Equals(d.SubscriptionId, subscriptionId, StringComparison.Ordinal) &&
                            (string.IsNullOrWhiteSpace(afterDeliveryId) ||
                             string.CompareOrdinal(d.DeliveryId, afterDeliveryId) > 0))
                .OrderBy(static d => d.DeliveryId, StringComparer.Ordinal)
                .Take(effectiveLimit + 1)
                .ToList();

            var hasMore = items.Count > effectiveLimit;
            if (hasMore)
            {
                items.RemoveAt(items.Count - 1);
            }

            var nextCursor = hasMore && items.Count > 0 ? items[^1].DeliveryId : null;
            return ValueTask.FromResult(new PagedResult<SubscriptionDeliveryRecord>(items, nextCursor, hasMore));
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<SubscriptionDeliveryRecord>> ClaimDueWebhookDeliveriesAsync(
        DateTimeOffset nowUtc,
        TimeSpan claimLease,
        int limit = 64,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var effectiveLimit = Math.Clamp(limit, 1, 500);
        var effectiveLease = claimLease > TimeSpan.Zero ? claimLease : TimeSpan.FromSeconds(30);
        var leaseUntil = nowUtc.Add(effectiveLease);

        lock (_gate)
        {
            var claimed = _deliveries.Values
                .Where(d => d.Status is SubscriptionDeliveryStatus.Pending or SubscriptionDeliveryStatus.Failed &&
                            (d.NextAttemptAtUtc ?? d.CreatedAtUtc) <= nowUtc &&
                            _subscriptions.TryGetValue(d.SubscriptionId, out var sub) &&
                            sub.TargetKind == SubscriptionTargetKind.Webhook &&
                            sub.Enabled)
                .OrderBy(static d => d.NextAttemptAtUtc ?? d.CreatedAtUtc)
                .ThenBy(static d => d.DeliveryId, StringComparer.Ordinal)
                .Take(effectiveLimit)
                .ToArray();

            for (var i = 0; i < claimed.Length; i++)
            {
                var leased = claimed[i] with { NextAttemptAtUtc = leaseUntil };
                _deliveries[leased.DeliveryId] = leased;
                claimed[i] = leased;
            }

            return ValueTask.FromResult<IReadOnlyList<SubscriptionDeliveryRecord>>(claimed);
        }
    }

    /// <inheritdoc />
    public ValueTask UpsertWorkerNodeAsync(WorkerNodeView worker, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(worker);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _workers[worker.WorkerId.Value] = worker;
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<WorkerNodeView?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_workers.TryGetValue(workerId.Value, out var w) ? w : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<WorkerNodeView>> ListWorkersAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            IReadOnlyList<WorkerNodeView> list = _workers.Values
                .OrderBy(static w => w.WorkerId.Value, StringComparer.Ordinal)
                .ToArray();
            return ValueTask.FromResult(list);
        }
    }

    /// <inheritdoc />
    public ValueTask<WorkerNodeView?> SetWorkerStateAsync(WorkerId workerId, WorkerState state, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_workers.TryGetValue(workerId.Value, out var existing))
            {
                return ValueTask.FromResult<WorkerNodeView?>(null);
            }

            var updated = existing with { State = state, LastSeenUtc = _timeProvider.GetUtcNow() };
            _workers[workerId.Value] = updated;
            return ValueTask.FromResult<WorkerNodeView?>(updated);
        }
    }

    /// <inheritdoc />
    public ValueTask UpsertPartitionOwnershipAsync(PartitionOwnershipView partition, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(partition);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _partitions[partition.PartitionId.Value] = partition;
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<PartitionOwnershipView>> ListPartitionsAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            IReadOnlyList<PartitionOwnershipView> list = _partitions.Values
                .OrderBy(static p => p.PartitionId.Value)
                .ToArray();
            return ValueTask.FromResult(list);
        }
    }

    private static RunView ToRunView(RunRecord r) => new(
        r.RunId,
        r.TenantId,
        r.SolutionId,
        r.SpiderId,
        r.PackageVersion.PackageId,
        r.PackageVersion.Version,
        r.PackageVersion.ContentHash,
        string.Empty,
        r.State,
        null,
        r.Revision,
        r.IsContinuous,
        r.CreatedAtUtc,
        r.StartedAtUtc,
        r.CompletedAtUtc,
        r.CompletedAtUtc ?? r.StartedAtUtc ?? r.CreatedAtUtc);

    private static TaskView ToTaskView(TaskRecord t, RunRecord r) => new(
        t.TaskId,
        t.RunId,
        r.TenantId,
        t.PartitionId,
        r.SpiderId,
        r.PackageVersion.Version,
        t.Spec.TaskKind,
        t.Spec.OperationId,
        t.Spec.HandlerId,
        string.IsNullOrWhiteSpace(t.Spec.SourceId) ? "default" : t.Spec.SourceId,
        t.Spec.BusinessKey,
        t.State,
        t.LeaseEpoch,
        t.LeaseOwner,
        t.LeaseUntilUtc,
        t.AvailableAtUtc,
        t.AttemptCount,
        t.MaxAttempts,
        t.Spec.ParentTaskId,
        t.CreatedAtUtc,
        t.UpdatedAtUtc);

    private static bool MatchesTaskFilter(TaskView t, ControlTaskQueryFilter filter) =>
        (filter.TenantId is not { IsValid: true } tid || t.TenantId == tid) &&
        (filter.RunId is not { IsValid: true } rid || t.RunId == rid) &&
        (string.IsNullOrWhiteSpace(filter.BusinessKey) || string.Equals(t.BusinessKey, filter.BusinessKey, StringComparison.Ordinal)) &&
        (string.IsNullOrWhiteSpace(filter.SourceId) || string.Equals(t.SourceId, filter.SourceId, StringComparison.Ordinal)) &&
        (string.IsNullOrWhiteSpace(filter.OperationName) || string.Equals(t.OperationName, filter.OperationName, StringComparison.Ordinal)) &&
        (!filter.State.HasValue || t.State == filter.State.Value) &&
        (filter.AfterTaskId is not { IsValid: true } aid || t.TaskId.Value > aid.Value);

    private static bool MatchesResultFilter(ControlResultRecord r, ControlResultQueryFilter filter) =>
        (filter.TenantId is not { IsValid: true } tid || r.TenantId == tid) &&
        (filter.RunId is not { IsValid: true } rid || r.RunId == rid) &&
        (filter.TaskId is not { IsValid: true } taskId || r.TaskId == taskId) &&
        (string.IsNullOrWhiteSpace(filter.BusinessKey) || string.Equals(r.BusinessKey, filter.BusinessKey, StringComparison.Ordinal)) &&
        (string.IsNullOrWhiteSpace(filter.SourceId) || string.Equals(r.SourceId, filter.SourceId, StringComparison.Ordinal)) &&
        (string.IsNullOrWhiteSpace(filter.OperationName) || string.Equals(r.OperationName, filter.OperationName, StringComparison.Ordinal)) &&
        (!filter.AfterSequence.HasValue || r.ResultSequence > filter.AfterSequence.Value);

    private static PagedResult<TaskView> BuildTaskPage(List<TaskView> items, int limit)
    {
        var hasMore = items.Count > limit;
        if (hasMore)
        {
            items.RemoveAt(items.Count - 1);
        }

        var nextCursor = hasMore && items.Count > 0
            ? items[^1].TaskId.Value.ToString(CultureInfo.InvariantCulture)
            : null;
        return new PagedResult<TaskView>(items, nextCursor, hasMore);
    }

    private static PagedResult<ControlResultRecord> BuildResultPage(List<ControlResultRecord> items, int limit)
    {
        var hasMore = items.Count > limit;
        if (hasMore)
        {
            items.RemoveAt(items.Count - 1);
        }

        var nextCursor = hasMore && items.Count > 0
            ? items[^1].ResultSequence.ToString(CultureInfo.InvariantCulture)
            : null;
        return new PagedResult<ControlResultRecord>(items, nextCursor, hasMore);
    }
}
