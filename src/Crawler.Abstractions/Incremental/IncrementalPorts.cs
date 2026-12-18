using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Abstractions.Incremental;

/// <summary>
/// Authoritative durable persistence port for the Four-Layer Incremental Engine
/// (Layer 1 refresh schedules, Layer 2 scoped HTTP conditional validators, and Layer 4 atomic conditional
/// business upserts with history and transactional Outbox changed-event emission; TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public interface IIncrementalStateStore
{
    /// <summary>Retrieves a Layer 1 refresh schedule for <c>(tenantId, groupId, entityKey)</c>, or <see langword="null"/> if absent.</summary>
    ValueTask<RefreshScheduleRecord?> GetRefreshScheduleAsync(
        TenantId tenantId,
        string groupId,
        string entityKey,
        CancellationToken ct = default);

    /// <summary>Atomically inserts or updates a Layer 1 refresh schedule record.</summary>
    ValueTask<RefreshScheduleRecord> UpsertRefreshScheduleAsync(
        RefreshScheduleRecord record,
        CancellationToken ct = default);

    /// <summary>
    /// Lists due Layer 1 refresh schedules for <c>(tenantId, groupId)</c> whose <see cref="RefreshScheduleRecord.NextCheckAtUtc"/>
    /// is at or before <paramref name="asOfUtc"/>, ordered by due time ascending.
    /// </summary>
    ValueTask<IReadOnlyList<RefreshScheduleRecord>> ListDueRefreshSchedulesAsync(
        TenantId tenantId,
        string groupId,
        DateTimeOffset asOfUtc,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>Retrieves a strictly scoped Layer 2 request validator record, or <see langword="null"/> if absent.</summary>
    ValueTask<RequestValidatorRecord?> GetRequestValidatorAsync(
        RequestValidatorKey key,
        CancellationToken ct = default);

    /// <summary>Atomically inserts or updates a strictly scoped Layer 2 request validator record.</summary>
    ValueTask UpsertRequestValidatorAsync(
        RequestValidatorRecord record,
        CancellationToken ct = default);

    /// <summary>Retrieves the current Layer 4 business entity snapshot, or <see langword="null"/> if absent.</summary>
    ValueTask<BusinessEntityRecord?> GetBusinessEntityAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        CancellationToken ct = default);

    /// <summary>Lists immutable historical versions created for a Layer 4 business entity ordered by version ascending.</summary>
    ValueTask<IReadOnlyList<BusinessEntityHistoryRecord>> ListBusinessEntityHistoryAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Executes an atomic Layer 4 conditional upsert inside a single ACID transaction:
    /// <list type="bullet">
    ///   <item>When <see cref="BusinessEntityUpsertRequest.BusinessHashSha256"/> matches the existing entity: updates ONLY <c>last_checked_at</c>, inserts <b>0</b> history rows, and emits <b>0</b> outbox events.</item>
    ///   <item>When the entity is new or its business hash changed: increments <c>version</c>, appends <b>1</b> history row, and (when <paramref name="changedEventTemplate"/> is supplied) enqueues <b>1</b> changed event into <c>events.outbox</c> in the exact same transaction.</item>
    /// </list>
    /// </summary>
    ValueTask<BusinessUpsertOutcome> ConditionalUpsertBusinessEntityAsync(
        BusinessEntityUpsertRequest request,
        OutboxMessage? changedEventTemplate = null,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically refreshes ONLY <c>last_checked_at</c> (monotonically via <c>GREATEST/MAX</c>) and optional run/task
    /// lineage on an existing business entity for HTTP <c>304 Not Modified</c> handling without EVER modifying
    /// <c>business_hash_sha256</c>, <c>version</c>, or <c>canonical_payload_json</c> and without inserting history or outbox rows.
    /// Returns <see langword="null"/> if the entity does not exist.
    /// </summary>
    ValueTask<BusinessEntityRecord?> TouchBusinessEntityCheckedAtAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        DateTimeOffset checkedAtUtc,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        CancellationToken ct = default);
}
