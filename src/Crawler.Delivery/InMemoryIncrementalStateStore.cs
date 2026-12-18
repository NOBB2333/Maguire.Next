using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;

namespace Crawler.Delivery;

/// <summary>
/// Thread-safe in-memory implementation of <see cref="IIncrementalStateStore"/> preserving exact four-layer
/// conditional upsert, history creation, and optional atomic outbox changed-event semantics.
/// </summary>
public sealed class InMemoryIncrementalStateStore : IIncrementalStateStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string TenantId, string GroupId, string EntityKey), RefreshScheduleRecord> _schedules = new();
    private readonly Dictionary<(string TenantId, string SourceId, string AuthScope, string VaryKey, string CanonicalUrl), RequestValidatorRecord> _validators = new();
    private readonly Dictionary<(string TenantId, string EntityType, string EntityKey), BusinessEntityRecord> _entities = new();
    private readonly Dictionary<(string TenantId, string EntityType, string EntityKey), List<BusinessEntityHistoryRecord>> _history = new();
    private readonly HashSet<string> _emittedEventIds = new(StringComparer.Ordinal);
    private readonly IOutboxStore? _outboxStore;

    /// <summary>Initializes a new <see cref="InMemoryIncrementalStateStore"/>.</summary>
    public InMemoryIncrementalStateStore(IOutboxStore? outboxStore = null)
    {
        _outboxStore = outboxStore;
    }

    /// <inheritdoc />
    public ValueTask<RefreshScheduleRecord?> GetRefreshScheduleAsync(
        TenantId tenantId,
        string groupId,
        string entityKey,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        lock (_gate)
        {
            var key = (tenantId.Value, groupId.Trim(), entityKey.Trim());
            return ValueTask.FromResult(_schedules.TryGetValue(key, out var record) ? record : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<RefreshScheduleRecord> UpsertRefreshScheduleAsync(
        RefreshScheduleRecord record,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(record);

        lock (_gate)
        {
            var key = (record.TenantId.Value, record.GroupId, record.EntityKey);
            if (_schedules.TryGetValue(key, out var existing))
            {
                var nextVer = Math.Max(existing.Version + 1L, record.Version);
                record = new RefreshScheduleRecord(
                    record.TenantId,
                    record.GroupId,
                    record.EntityKey,
                    record.LastCheckedAtUtc,
                    record.LastChangedAtUtc,
                    record.ConsecutiveUnchanged,
                    record.ObservedChangeRate,
                    record.CurrentInterval,
                    record.NextCheckAtUtc,
                    record.LastCursor,
                    nextVer,
                    record.LastFullRescanAtUtc);
            }

            _schedules[key] = record;
            return ValueTask.FromResult(record);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<RefreshScheduleRecord>> ListDueRefreshSchedulesAsync(
        TenantId tenantId,
        string groupId,
        DateTimeOffset asOfUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        var cutoff = asOfUtc.ToUniversalTime();
        var trimmedGroup = groupId.Trim();

        lock (_gate)
        {
            var due = _schedules.Values
                .Where(r => string.Equals(r.TenantId.Value, tenantId.Value, StringComparison.Ordinal) &&
                            string.Equals(r.GroupId, trimmedGroup, StringComparison.Ordinal) &&
                            r.NextCheckAtUtc <= cutoff)
                .OrderBy(static r => r.NextCheckAtUtc)
                .ThenBy(static r => r.EntityKey, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();

            return ValueTask.FromResult<IReadOnlyList<RefreshScheduleRecord>>(due);
        }
    }

    /// <inheritdoc />
    public ValueTask<RequestValidatorRecord?> GetRequestValidatorAsync(
        RequestValidatorKey key,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(key);

        lock (_gate)
        {
            var composite = (key.TenantId.Value, key.SourceId, key.AuthScope, key.VaryKey, key.CanonicalUrl);
            return ValueTask.FromResult(_validators.TryGetValue(composite, out var record) ? record : null);
        }
    }

    /// <inheritdoc />
    public ValueTask UpsertRequestValidatorAsync(RequestValidatorRecord record, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(record);

        lock (_gate)
        {
            var key = record.Key;
            var composite = (key.TenantId.Value, key.SourceId, key.AuthScope, key.VaryKey, key.CanonicalUrl);
            _validators[composite] = record;
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<BusinessEntityRecord?> GetBusinessEntityAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        lock (_gate)
        {
            var composite = (tenantId.Value, entityType.Trim(), entityKey.Trim());
            return ValueTask.FromResult(_entities.TryGetValue(composite, out var entity) ? entity : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<BusinessEntityHistoryRecord>> ListBusinessEntityHistoryAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        int limit = 100,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        lock (_gate)
        {
            var composite = (tenantId.Value, entityType.Trim(), entityKey.Trim());
            if (!_history.TryGetValue(composite, out var list))
            {
                return ValueTask.FromResult<IReadOnlyList<BusinessEntityHistoryRecord>>([]);
            }

            return ValueTask.FromResult<IReadOnlyList<BusinessEntityHistoryRecord>>(list.Take(limit).ToArray());
        }
    }

    /// <inheritdoc />
    public async ValueTask<BusinessUpsertOutcome> ConditionalUpsertBusinessEntityAsync(
        BusinessEntityUpsertRequest request,
        OutboxMessage? changedEventTemplate = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(request);
        if (changedEventTemplate is not null && !changedEventTemplate.EventId.IsValid)
        {
            throw new ArgumentException("ChangedEventTemplate.EventId must be initialized.", nameof(changedEventTemplate));
        }

        BusinessUpsertOutcome outcome;
        OutboxMessage? toEnqueue = null;
        var shouldEmit = false;

        lock (_gate)
        {
            var composite = (request.TenantId.Value, request.EntityType, request.EntityKey);
            if (_entities.TryGetValue(composite, out var existing) &&
                string.Equals(existing.BusinessHashSha256, request.BusinessHashSha256, StringComparison.Ordinal))
            {
                var touched = existing with
                {
                    LastCheckedAtUtc = request.CheckedAtUtc > existing.LastCheckedAtUtc ? request.CheckedAtUtc : existing.LastCheckedAtUtc,
                    LastRunId = request.RunId ?? existing.LastRunId,
                    LastTaskId = request.TaskId ?? existing.LastTaskId,
                };
                _entities[composite] = touched;
                return new BusinessUpsertOutcome(
                    BusinessUpsertStatus.UnchangedSkipped,
                    touched,
                    HistoryVersionCreated: null,
                    ChangedEventEmitted: false,
                    EmittedEventId: null);
            }

            var isInsert = existing is null;
            var newVersion = isInsert ? 1L : existing!.Version + 1L;
            var status = isInsert ? BusinessUpsertStatus.Inserted : BusinessUpsertStatus.Updated;

            var updated = new BusinessEntityRecord(
                request.TenantId,
                request.EntityType,
                request.EntityKey,
                request.BusinessHashSha256,
                newVersion,
                request.ParserVersion,
                request.SchemaVersion,
                request.CanonicalPayloadJson,
                request.SourceId,
                LastCheckedAtUtc: request.CheckedAtUtc,
                LastChangedAtUtc: request.CheckedAtUtc,
                LastRunId: request.RunId,
                LastTaskId: request.TaskId);

            _entities[composite] = updated;

            if (!_history.TryGetValue(composite, out var list))
            {
                list = [];
                _history[composite] = list;
            }

            list.Add(new BusinessEntityHistoryRecord(
                request.TenantId,
                request.EntityType,
                request.EntityKey,
                newVersion,
                request.BusinessHashSha256,
                request.ParserVersion,
                request.SchemaVersion,
                request.CanonicalPayloadJson,
                request.SourceId,
                request.RunId,
                request.TaskId,
                request.CheckedAtUtc));

            if (changedEventTemplate is not null && _outboxStore is not null && _emittedEventIds.Add(changedEventTemplate.EventId.Value))
            {
                toEnqueue = changedEventTemplate;
                shouldEmit = true;
            }

            outcome = new BusinessUpsertOutcome(
                status,
                updated,
                HistoryVersionCreated: newVersion,
                ChangedEventEmitted: shouldEmit,
                EmittedEventId: shouldEmit ? changedEventTemplate!.EventId : null);
        }

        if (toEnqueue is not null && _outboxStore is not null)
        {
            var alreadyInOutbox = _outboxStore is IOutboxClaimStore claimStore &&
                                  await claimStore.GetOutboxRecordAsync(toEnqueue.EventId, ct).ConfigureAwait(false) is not null;
            await _outboxStore.EnqueueAsync([toEnqueue], ct).ConfigureAwait(false);
            if (alreadyInOutbox)
            {
                return outcome with { ChangedEventEmitted = false, EmittedEventId = null };
            }
        }

        return outcome;
    }

    /// <inheritdoc />
    public ValueTask<BusinessEntityRecord?> TouchBusinessEntityCheckedAtAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        DateTimeOffset checkedAtUtc,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        var utc = checkedAtUtc.ToUniversalTime();
        var composite = (tenantId.Value, entityType.Trim(), entityKey.Trim());

        lock (_gate)
        {
            if (!_entities.TryGetValue(composite, out var existing))
            {
                return ValueTask.FromResult<BusinessEntityRecord?>(null);
            }

            var touched = existing with
            {
                LastCheckedAtUtc = utc > existing.LastCheckedAtUtc ? utc : existing.LastCheckedAtUtc,
                LastRunId = runId is { IsValid: true } ? runId : existing.LastRunId,
                LastTaskId = taskId is { IsValid: true } ? taskId : existing.LastTaskId,
            };
            _entities[composite] = touched;
            return ValueTask.FromResult<BusinessEntityRecord?>(touched);
        }
    }
}
