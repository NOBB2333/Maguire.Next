using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="IIncrementalStateStore"/> executing Layer 1 refresh schedules,
/// Layer 2 strictly scoped HTTP validators, and Layer 4 atomic conditional business upserts + history + optional
/// outbox changed events inside single <c>BEGIN IMMEDIATE</c> transactions (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public sealed class SqliteIncrementalStateStore : IIncrementalStateStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a standalone <see cref="SqliteIncrementalStateStore"/> owning its SQLite WAL connection gate.</summary>
    public SqliteIncrementalStateStore(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal SqliteIncrementalStateStore(SqliteConnectionContext context, bool ownsContext, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(context);
        _context = context;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider;
    }

    /// <summary>Applies SQLite WAL PRAGMAs and idempotent schema migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<RefreshScheduleRecord?> GetRefreshScheduleAsync(
        TenantId tenantId,
        string groupId,
        string entityKey,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        return await _context.ExecuteReadSnapshotAsync<RefreshScheduleRecord?>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT tenant_id, group_id, entity_key, last_checked_at_utc, last_changed_at_utc,
                           consecutive_unchanged, observed_change_rate, current_interval_ticks,
                           next_check_at_utc, last_cursor, version, last_full_rescan_at_utc
                    FROM runtime_incremental_refresh
                    WHERE tenant_id = @tenantId AND group_id = @groupId AND entity_key = @entityKey;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                cmd.Parameters.AddWithValue("@groupId", groupId.Trim());
                cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadRefreshSchedule(reader) : null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<RefreshScheduleRecord> UpsertRefreshScheduleAsync(
        RefreshScheduleRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO runtime_incremental_refresh (
                        tenant_id, group_id, entity_key, last_checked_at_utc, last_changed_at_utc,
                        consecutive_unchanged, observed_change_rate, current_interval_ticks,
                        next_check_at_utc, last_full_rescan_at_utc, last_cursor, version, updated_at_utc
                    ) VALUES (
                        @tenantId, @groupId, @entityKey, @lastCheckedAt, @lastChangedAt,
                        @consecutiveUnchanged, @observedChangeRate, @intervalTicks,
                        @nextCheckAt, @lastFullRescanAt, @lastCursor, @version, @now
                    )
                    ON CONFLICT(tenant_id, group_id, entity_key) DO UPDATE SET
                        last_checked_at_utc = excluded.last_checked_at_utc,
                        last_changed_at_utc = excluded.last_changed_at_utc,
                        consecutive_unchanged = excluded.consecutive_unchanged,
                        observed_change_rate = excluded.observed_change_rate,
                        current_interval_ticks = excluded.current_interval_ticks,
                        next_check_at_utc = excluded.next_check_at_utc,
                        last_full_rescan_at_utc = excluded.last_full_rescan_at_utc,
                        last_cursor = excluded.last_cursor,
                        version = MAX(runtime_incremental_refresh.version + 1, excluded.version),
                        updated_at_utc = excluded.updated_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", record.TenantId.Value);
                cmd.Parameters.AddWithValue("@groupId", record.GroupId);
                cmd.Parameters.AddWithValue("@entityKey", record.EntityKey);
                cmd.Parameters.AddWithValue("@lastCheckedAt", record.LastCheckedAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@lastChangedAt", record.LastChangedAtUtc.HasValue ? record.LastChangedAtUtc.Value.UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@consecutiveUnchanged", record.ConsecutiveUnchanged);
                cmd.Parameters.AddWithValue("@observedChangeRate", record.ObservedChangeRate);
                cmd.Parameters.AddWithValue("@intervalTicks", Math.Max(1L, record.CurrentInterval.Ticks));
                cmd.Parameters.AddWithValue("@nextCheckAt", record.NextCheckAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@lastFullRescanAt", record.LastFullRescanAtUtc.HasValue ? record.LastFullRescanAtUtc.Value.UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@lastCursor", record.LastCursor is not null ? record.LastCursor : DBNull.Value);
                cmd.Parameters.AddWithValue("@version", record.Version);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                await using var readCmd = conn.CreateCommand();
                readCmd.Transaction = tx;
                readCmd.CommandText =
                    """
                    SELECT tenant_id, group_id, entity_key, last_checked_at_utc, last_changed_at_utc,
                           consecutive_unchanged, observed_change_rate, current_interval_ticks,
                           next_check_at_utc, last_cursor, version, last_full_rescan_at_utc
                    FROM runtime_incremental_refresh
                    WHERE tenant_id = @tenantId AND group_id = @groupId AND entity_key = @entityKey;
                    """;
                readCmd.Parameters.AddWithValue("@tenantId", record.TenantId.Value);
                readCmd.Parameters.AddWithValue("@groupId", record.GroupId);
                readCmd.Parameters.AddWithValue("@entityKey", record.EntityKey);

                await using var reader = await readCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                await reader.ReadAsync(token).ConfigureAwait(false);
                return ReadRefreshSchedule(reader);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RefreshScheduleRecord>> ListDueRefreshSchedulesAsync(
        TenantId tenantId,
        string groupId,
        DateTimeOffset asOfUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        return await _context.ExecuteReadSnapshotAsync<IReadOnlyList<RefreshScheduleRecord>>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT tenant_id, group_id, entity_key, last_checked_at_utc, last_changed_at_utc,
                           consecutive_unchanged, observed_change_rate, current_interval_ticks,
                           next_check_at_utc, last_cursor, version, last_full_rescan_at_utc
                    FROM runtime_incremental_refresh
                    WHERE tenant_id = @tenantId
                      AND group_id = @groupId
                      AND next_check_at_utc <= @asOfTicks
                    ORDER BY next_check_at_utc ASC, entity_key ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                cmd.Parameters.AddWithValue("@groupId", groupId.Trim());
                cmd.Parameters.AddWithValue("@asOfTicks", asOfUtc.ToUniversalTime().UtcTicks);
                cmd.Parameters.AddWithValue("@limit", limit);

                var rows = new List<RefreshScheduleRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    rows.Add(ReadRefreshSchedule(reader));
                }

                return rows;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<RequestValidatorRecord?> GetRequestValidatorAsync(
        RequestValidatorKey key,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        return await _context.ExecuteReadSnapshotAsync<RequestValidatorRecord?>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT etag, last_modified_utc, api_version_or_cursor, parser_version, schema_version,
                           cached_content_sha256, cached_payload_ref, updated_at_utc
                    FROM runtime_incremental_validator
                    WHERE tenant_id = @tenantId
                      AND source_id = @sourceId
                      AND auth_scope = @authScope
                      AND vary_key = @varyKey
                      AND canonical_url = @canonicalUrl;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", key.TenantId.Value);
                cmd.Parameters.AddWithValue("@sourceId", key.SourceId);
                cmd.Parameters.AddWithValue("@authScope", key.AuthScope);
                cmd.Parameters.AddWithValue("@varyKey", key.VaryKey);
                cmd.Parameters.AddWithValue("@canonicalUrl", key.CanonicalUrl);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                if (!await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    return null;
                }

                return new RequestValidatorRecord(
                    key,
                    eTag: reader.IsDBNull(0) ? null : reader.GetString(0),
                    lastModified: reader.IsDBNull(1) ? null : new DateTimeOffset(reader.GetInt64(1), TimeSpan.Zero),
                    apiVersionOrCursor: reader.IsDBNull(2) ? null : reader.GetString(2),
                    parserVersion: reader.GetString(3),
                    schemaVersion: reader.GetInt32(4),
                    cachedContentSha256: reader.IsDBNull(5) ? null : reader.GetString(5),
                    cachedPayloadRef: reader.IsDBNull(6) ? null : reader.GetString(6),
                    updatedAtUtc: new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero));
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask UpsertRequestValidatorAsync(
        RequestValidatorRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO runtime_incremental_validator (
                        tenant_id, source_id, auth_scope, vary_key, canonical_url,
                        etag, last_modified_utc, api_version_or_cursor, parser_version, schema_version,
                        cached_content_sha256, cached_payload_ref, updated_at_utc
                    ) VALUES (
                        @tenantId, @sourceId, @authScope, @varyKey, @canonicalUrl,
                        @etag, @lastModified, @apiVer, @parserVer, @schemaVer,
                        @contentSha, @payloadRef, @updatedAt
                    )
                    ON CONFLICT(tenant_id, source_id, auth_scope, vary_key, canonical_url) DO UPDATE SET
                        etag = excluded.etag,
                        last_modified_utc = excluded.last_modified_utc,
                        api_version_or_cursor = excluded.api_version_or_cursor,
                        parser_version = excluded.parser_version,
                        schema_version = excluded.schema_version,
                        cached_content_sha256 = excluded.cached_content_sha256,
                        cached_payload_ref = excluded.cached_payload_ref,
                        updated_at_utc = excluded.updated_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", record.Key.TenantId.Value);
                cmd.Parameters.AddWithValue("@sourceId", record.Key.SourceId);
                cmd.Parameters.AddWithValue("@authScope", record.Key.AuthScope);
                cmd.Parameters.AddWithValue("@varyKey", record.Key.VaryKey);
                cmd.Parameters.AddWithValue("@canonicalUrl", record.Key.CanonicalUrl);
                cmd.Parameters.AddWithValue("@etag", record.ETag is not null ? record.ETag : DBNull.Value);
                cmd.Parameters.AddWithValue("@lastModified", record.LastModified.HasValue ? record.LastModified.Value.UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@apiVer", record.ApiVersionOrCursor is not null ? record.ApiVersionOrCursor : DBNull.Value);
                cmd.Parameters.AddWithValue("@parserVer", record.ParserVersion);
                cmd.Parameters.AddWithValue("@schemaVer", record.SchemaVersion);
                cmd.Parameters.AddWithValue("@contentSha", record.CachedContentSha256 is not null ? record.CachedContentSha256 : DBNull.Value);
                cmd.Parameters.AddWithValue("@payloadRef", record.CachedPayloadRef is not null ? record.CachedPayloadRef : DBNull.Value);
                cmd.Parameters.AddWithValue("@updatedAt", record.UpdatedAtUtc.UtcTicks);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<BusinessEntityRecord?> GetBusinessEntityAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        return await _context.ExecuteReadSnapshotAsync<BusinessEntityRecord?>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT tenant_id, entity_type, entity_key, business_hash_sha256, version,
                           parser_version, schema_version, canonical_payload_json, source_id,
                           last_checked_at_utc, last_changed_at_utc, last_run_id, last_task_id
                    FROM runtime_business_entity
                    WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                cmd.Parameters.AddWithValue("@entityType", entityType.Trim());
                cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadBusinessEntity(reader) : null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<BusinessEntityHistoryRecord>> ListBusinessEntityHistoryAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        int limit = 100,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        return await _context.ExecuteReadSnapshotAsync<IReadOnlyList<BusinessEntityHistoryRecord>>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT tenant_id, entity_type, entity_key, version, business_hash_sha256,
                           parser_version, schema_version, canonical_payload_json, source_id,
                           run_id, task_id, changed_at_utc
                    FROM runtime_business_entity_history
                    WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey
                    ORDER BY version ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                cmd.Parameters.AddWithValue("@entityType", entityType.Trim());
                cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());
                cmd.Parameters.AddWithValue("@limit", limit);

                var rows = new List<BusinessEntityHistoryRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    rows.Add(new BusinessEntityHistoryRecord(
                        new TenantId(reader.GetString(0)),
                        reader.GetString(1),
                        reader.GetString(2),
                        reader.GetInt64(3),
                        reader.GetString(4),
                        reader.GetString(5),
                        reader.GetInt32(6),
                        reader.GetString(7),
                        reader.GetString(8),
                        reader.IsDBNull(9) ? null : new RunId(reader.GetString(9)),
                        reader.IsDBNull(10) ? null : new GlobalTaskId(reader.GetInt64(10)),
                        new DateTimeOffset(reader.GetInt64(11), TimeSpan.Zero)));
                }

                return rows;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<BusinessUpsertOutcome> ConditionalUpsertBusinessEntityAsync(
        BusinessEntityUpsertRequest request,
        OutboxMessage? changedEventTemplate = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (changedEventTemplate is not null && !changedEventTemplate.EventId.IsValid)
        {
            throw new ArgumentException("ChangedEventTemplate.EventId must be initialized.", nameof(changedEventTemplate));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                BusinessEntityRecord? existing = null;
                await using (var selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText =
                        """
                        SELECT tenant_id, entity_type, entity_key, business_hash_sha256, version,
                               parser_version, schema_version, canonical_payload_json, source_id,
                               last_checked_at_utc, last_changed_at_utc, last_run_id, last_task_id
                        FROM runtime_business_entity
                        WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                        """;
                    selectCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                    selectCmd.Parameters.AddWithValue("@entityType", request.EntityType);
                    selectCmd.Parameters.AddWithValue("@entityKey", request.EntityKey);

                    await using var reader = await selectCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        existing = ReadBusinessEntity(reader);
                    }
                }

                if (existing is not null &&
                    string.Equals(existing.BusinessHashSha256, request.BusinessHashSha256, StringComparison.Ordinal))
                {
                    await using var touchCmd = conn.CreateCommand();
                    touchCmd.Transaction = tx;
                    touchCmd.CommandText =
                        """
                        UPDATE runtime_business_entity
                        SET last_checked_at_utc = @checkedAt,
                            last_run_id = COALESCE(@runId, last_run_id),
                            last_task_id = COALESCE(@taskId, last_task_id)
                        WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                        """;
                    touchCmd.Parameters.AddWithValue("@checkedAt", request.CheckedAtUtc.UtcTicks);
                    touchCmd.Parameters.AddWithValue("@runId", request.RunId is { IsValid: true } r ? r.Value : DBNull.Value);
                    touchCmd.Parameters.AddWithValue("@taskId", request.TaskId is { IsValid: true } t ? t.Value : DBNull.Value);
                    touchCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                    touchCmd.Parameters.AddWithValue("@entityType", request.EntityType);
                    touchCmd.Parameters.AddWithValue("@entityKey", request.EntityKey);
                    await touchCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    var touched = existing with
                    {
                        LastCheckedAtUtc = request.CheckedAtUtc,
                        LastRunId = request.RunId ?? existing.LastRunId,
                        LastTaskId = request.TaskId ?? existing.LastTaskId,
                    };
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

                if (isInsert)
                {
                    await using var insertCmd = conn.CreateCommand();
                    insertCmd.Transaction = tx;
                    insertCmd.CommandText =
                        """
                        INSERT INTO runtime_business_entity (
                            tenant_id, entity_type, entity_key, business_hash_sha256, version,
                            parser_version, schema_version, canonical_payload_json, source_id,
                            last_checked_at_utc, last_changed_at_utc, last_run_id, last_task_id
                        ) VALUES (
                            @tenantId, @entityType, @entityKey, @hash, @version,
                            @parserVer, @schemaVer, @payloadJson, @sourceId,
                            @checkedAt, @checkedAt, @runId, @taskId
                        );
                        """;
                    BindEntityParameters(insertCmd, request, newVersion);
                    await insertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }
                else
                {
                    await using var updateCmd = conn.CreateCommand();
                    updateCmd.Transaction = tx;
                    updateCmd.CommandText =
                        """
                        UPDATE runtime_business_entity
                        SET business_hash_sha256 = @hash,
                            version = @version,
                            parser_version = @parserVer,
                            schema_version = @schemaVer,
                            canonical_payload_json = @payloadJson,
                            source_id = @sourceId,
                            last_checked_at_utc = @checkedAt,
                            last_changed_at_utc = @checkedAt,
                            last_run_id = @runId,
                            last_task_id = @taskId
                        WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                        """;
                    BindEntityParameters(updateCmd, request, newVersion);
                    await updateCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using (var histCmd = conn.CreateCommand())
                {
                    histCmd.Transaction = tx;
                    histCmd.CommandText =
                        """
                        INSERT INTO runtime_business_entity_history (
                            tenant_id, entity_type, entity_key, version, business_hash_sha256,
                            parser_version, schema_version, canonical_payload_json, source_id,
                            run_id, task_id, changed_at_utc
                        ) VALUES (
                            @tenantId, @entityType, @entityKey, @version, @hash,
                            @parserVer, @schemaVer, @payloadJson, @sourceId,
                            @runId, @taskId, @checkedAt
                        );
                        """;
                    BindEntityParameters(histCmd, request, newVersion);
                    await histCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                var emitted = false;
                EventId? emittedEventId = null;
                if (changedEventTemplate is not null)
                {
                    await using var outboxCmd = conn.CreateCommand();
                    outboxCmd.Transaction = tx;
                    outboxCmd.CommandText =
                        """
                        INSERT INTO events_outbox (
                            event_id, run_id, tenant_id, task_id, topic, event_type, schema_version,
                            payload_utf8, partition_key, status, delivery_attempts, next_attempt_at_utc,
                            claimed_until_utc, created_at_utc
                        ) VALUES (
                            @eventId, @runId, @tenantId, @taskId, @topic, @eventType, @schemaVer,
                            @payload, @partKey, 0, 0, @now,
                            NULL, @createdAt
                        )
                        ON CONFLICT(event_id) DO NOTHING;
                        """;
                    outboxCmd.Parameters.AddWithValue("@eventId", changedEventTemplate.EventId.Value);
                    outboxCmd.Parameters.AddWithValue("@runId", request.RunId is { IsValid: true } r ? r.Value : DBNull.Value);
                    outboxCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                    outboxCmd.Parameters.AddWithValue("@taskId", request.TaskId is { IsValid: true } t ? t.Value : DBNull.Value);
                    outboxCmd.Parameters.AddWithValue("@topic", changedEventTemplate.Topic.Trim());
                    outboxCmd.Parameters.AddWithValue("@eventType", changedEventTemplate.EventType.Trim());
                    outboxCmd.Parameters.AddWithValue("@schemaVer", request.SchemaVersion);
                    outboxCmd.Parameters.AddWithValue("@payload", changedEventTemplate.PayloadUtf8.ToArray());
                    outboxCmd.Parameters.AddWithValue(
                        "@partKey",
                        string.IsNullOrWhiteSpace(changedEventTemplate.PartitionKey)
                            ? request.EntityKey
                            : changedEventTemplate.PartitionKey.Trim());
                    outboxCmd.Parameters.AddWithValue("@now", nowTicks);
                    outboxCmd.Parameters.AddWithValue("@createdAt", changedEventTemplate.CreatedAtUtc.ToUniversalTime().UtcTicks);

                    var rows = await outboxCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    emitted = rows > 0;
                    emittedEventId = emitted ? changedEventTemplate.EventId : null;
                }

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

                return new BusinessUpsertOutcome(
                    status,
                    updated,
                    HistoryVersionCreated: newVersion,
                    ChangedEventEmitted: emitted,
                    EmittedEventId: emittedEventId);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<BusinessEntityRecord?> TouchBusinessEntityCheckedAtAsync(
        TenantId tenantId,
        string entityType,
        string entityKey,
        DateTimeOffset checkedAtUtc,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        var trimmedType = entityType.Trim();
        var trimmedKey = entityKey.Trim();
        var checkedTicks = checkedAtUtc.ToUniversalTime().UtcTicks;

        return await _context.ExecuteWriteAsync<BusinessEntityRecord?>(
            async (conn, tx, token) =>
            {
                await using (var updateCmd = conn.CreateCommand())
                {
                    updateCmd.Transaction = tx;
                    updateCmd.CommandText =
                        """
                        UPDATE runtime_business_entity
                        SET last_checked_at_utc = MAX(last_checked_at_utc, @checkedAt),
                            last_run_id = COALESCE(@runId, last_run_id),
                            last_task_id = COALESCE(@taskId, last_task_id)
                        WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                        """;
                    updateCmd.Parameters.AddWithValue("@checkedAt", checkedTicks);
                    updateCmd.Parameters.AddWithValue("@runId", runId is { IsValid: true } r ? r.Value : DBNull.Value);
                    updateCmd.Parameters.AddWithValue("@taskId", taskId is { IsValid: true } t ? t.Value : DBNull.Value);
                    updateCmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                    updateCmd.Parameters.AddWithValue("@entityType", trimmedType);
                    updateCmd.Parameters.AddWithValue("@entityKey", trimmedKey);

                    var updated = await updateCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    if (updated == 0)
                    {
                        return null;
                    }
                }

                await using var readCmd = conn.CreateCommand();
                readCmd.Transaction = tx;
                readCmd.CommandText =
                    """
                    SELECT tenant_id, entity_type, entity_key, business_hash_sha256, version,
                           parser_version, schema_version, canonical_payload_json, source_id,
                           last_checked_at_utc, last_changed_at_utc, last_run_id, last_task_id
                    FROM runtime_business_entity
                    WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                    """;
                readCmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                readCmd.Parameters.AddWithValue("@entityType", trimmedType);
                readCmd.Parameters.AddWithValue("@entityKey", trimmedKey);

                await using var reader = await readCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadBusinessEntity(reader) : null;
            },
            ct).ConfigureAwait(false);
    }

    private static void BindEntityParameters(SqliteCommand cmd, BusinessEntityUpsertRequest request, long version)
    {
        cmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
        cmd.Parameters.AddWithValue("@entityType", request.EntityType);
        cmd.Parameters.AddWithValue("@entityKey", request.EntityKey);
        cmd.Parameters.AddWithValue("@hash", request.BusinessHashSha256);
        cmd.Parameters.AddWithValue("@version", version);
        cmd.Parameters.AddWithValue("@parserVer", request.ParserVersion);
        cmd.Parameters.AddWithValue("@schemaVer", request.SchemaVersion);
        cmd.Parameters.AddWithValue("@payloadJson", request.CanonicalPayloadJson);
        cmd.Parameters.AddWithValue("@sourceId", request.SourceId);
        cmd.Parameters.AddWithValue("@checkedAt", request.CheckedAtUtc.UtcTicks);
        cmd.Parameters.AddWithValue("@runId", request.RunId is { IsValid: true } r ? r.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@taskId", request.TaskId is { IsValid: true } t ? t.Value : DBNull.Value);
    }

    private static RefreshScheduleRecord ReadRefreshSchedule(SqliteDataReader reader) => new(
        tenantId: new TenantId(reader.GetString(0)),
        groupId: reader.GetString(1),
        entityKey: reader.GetString(2),
        lastCheckedAtUtc: new DateTimeOffset(reader.GetInt64(3), TimeSpan.Zero),
        lastChangedAtUtc: reader.IsDBNull(4) ? null : new DateTimeOffset(reader.GetInt64(4), TimeSpan.Zero),
        consecutiveUnchanged: reader.GetInt32(5),
        observedChangeRate: reader.GetDouble(6),
        currentInterval: TimeSpan.FromTicks(reader.GetInt64(7)),
        nextCheckAtUtc: new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
        lastCursor: reader.IsDBNull(9) ? null : reader.GetString(9),
        version: reader.GetInt64(10),
        lastFullRescanAtUtc: reader.IsDBNull(11) ? null : new DateTimeOffset(reader.GetInt64(11), TimeSpan.Zero));

    private static BusinessEntityRecord ReadBusinessEntity(SqliteDataReader reader) => new(
        TenantId: new TenantId(reader.GetString(0)),
        EntityType: reader.GetString(1),
        EntityKey: reader.GetString(2),
        BusinessHashSha256: reader.GetString(3),
        Version: reader.GetInt64(4),
        ParserVersion: reader.GetString(5),
        SchemaVersion: reader.GetInt32(6),
        CanonicalPayloadJson: reader.GetString(7),
        SourceId: reader.GetString(8),
        LastCheckedAtUtc: new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
        LastChangedAtUtc: new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero),
        LastRunId: reader.IsDBNull(11) ? null : new RunId(reader.GetString(11)),
        LastTaskId: reader.IsDBNull(12) ? null : new GlobalTaskId(reader.GetInt64(12)));

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }
}
