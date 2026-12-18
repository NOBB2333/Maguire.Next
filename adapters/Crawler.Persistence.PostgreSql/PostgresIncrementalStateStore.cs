using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="IIncrementalStateStore"/> persisting Layer 1 refresh schedules,
/// Layer 2 strictly scoped conditional request validators, and Layer 4 atomic conditional business upserts with history
/// and transactional Outbox changed-event emission in a single ACID transaction (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public sealed class PostgresIncrementalStateStore : IIncrementalStateStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>Initializes a standalone <see cref="PostgresIncrementalStateStore"/> owning its connection pool.</summary>
    public PostgresIncrementalStateStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresIncrementalStateStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Applies advisory-lock guarded PostgreSQL schema migrations using this store's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant_id, group_id, entity_key, last_checked_at, last_changed_at,
                   consecutive_unchanged, observed_change_rate, current_interval_ms,
                   next_check_at, last_cursor, version, last_full_rescan_at
            FROM runtime.incremental_refresh
            WHERE tenant_id = @tenantId AND group_id = @groupId AND entity_key = @entityKey;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
        cmd.Parameters.AddWithValue("@groupId", groupId.Trim());
        cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRefreshSchedule(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<RefreshScheduleRecord> UpsertRefreshScheduleAsync(
        RefreshScheduleRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        var intervalMs = Math.Max(1L, (long)Math.Round(record.CurrentInterval.TotalMilliseconds));

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.incremental_refresh (
                tenant_id, group_id, entity_key, last_checked_at, last_changed_at,
                consecutive_unchanged, observed_change_rate, current_interval_ms,
                next_check_at, last_full_rescan_at, last_cursor, version, updated_at
            ) VALUES (
                @tenantId, @groupId, @entityKey, @lastCheckedAt, @lastChangedAt,
                @consecutiveUnchanged, @observedChangeRate, @intervalMs,
                @nextCheckAt, @lastFullRescanAt, @lastCursor, @version, clock_timestamp()
            )
            ON CONFLICT (tenant_id, group_id, entity_key) DO UPDATE SET
                last_checked_at = EXCLUDED.last_checked_at,
                last_changed_at = EXCLUDED.last_changed_at,
                consecutive_unchanged = EXCLUDED.consecutive_unchanged,
                observed_change_rate = EXCLUDED.observed_change_rate,
                current_interval_ms = EXCLUDED.current_interval_ms,
                next_check_at = EXCLUDED.next_check_at,
                last_full_rescan_at = EXCLUDED.last_full_rescan_at,
                last_cursor = EXCLUDED.last_cursor,
                version = GREATEST(runtime.incremental_refresh.version + 1, EXCLUDED.version),
                updated_at = clock_timestamp()
            RETURNING tenant_id, group_id, entity_key, last_checked_at, last_changed_at,
                      consecutive_unchanged, observed_change_rate, current_interval_ms,
                      next_check_at, last_cursor, version, last_full_rescan_at;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", record.TenantId.Value);
        cmd.Parameters.AddWithValue("@groupId", record.GroupId);
        cmd.Parameters.AddWithValue("@entityKey", record.EntityKey);
        cmd.Parameters.AddWithValue("@lastCheckedAt", record.LastCheckedAtUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@lastChangedAt", NpgsqlDbType.TimestampTz)
        {
            Value = record.LastChangedAtUtc.HasValue ? record.LastChangedAtUtc.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@consecutiveUnchanged", record.ConsecutiveUnchanged);
        cmd.Parameters.AddWithValue("@observedChangeRate", record.ObservedChangeRate);
        cmd.Parameters.AddWithValue("@intervalMs", intervalMs);
        cmd.Parameters.AddWithValue("@nextCheckAt", record.NextCheckAtUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@lastFullRescanAt", NpgsqlDbType.TimestampTz)
        {
            Value = record.LastFullRescanAtUtc.HasValue ? record.LastFullRescanAtUtc.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@lastCursor", NpgsqlDbType.Text)
        {
            Value = record.LastCursor is not null ? record.LastCursor : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@version", record.Version);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        return ReadRefreshSchedule(reader);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant_id, group_id, entity_key, last_checked_at, last_changed_at,
                   consecutive_unchanged, observed_change_rate, current_interval_ms,
                   next_check_at, last_cursor, version, last_full_rescan_at
            FROM runtime.incremental_refresh
            WHERE tenant_id = @tenantId
              AND group_id = @groupId
              AND next_check_at <= @asOfUtc
            ORDER BY next_check_at ASC, entity_key ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
        cmd.Parameters.AddWithValue("@groupId", groupId.Trim());
        cmd.Parameters.AddWithValue("@asOfUtc", asOfUtc.ToUniversalTime());
        cmd.Parameters.AddWithValue("@limit", limit);

        var rows = new List<RefreshScheduleRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadRefreshSchedule(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<RequestValidatorRecord?> GetRequestValidatorAsync(
        RequestValidatorKey key,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT etag, last_modified, api_version_or_cursor, parser_version, schema_version,
                   cached_content_sha256, cached_payload_ref, updated_at
            FROM runtime.incremental_validator
            WHERE tenant_id = @tenantId
              AND source_id = @sourceId
              AND auth_scope = @authScope
              AND vary_key = @varyKey
              AND canonical_url = @canonicalUrl;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@sourceId", key.SourceId);
        cmd.Parameters.AddWithValue("@authScope", key.AuthScope);
        cmd.Parameters.AddWithValue("@varyKey", key.VaryKey);
        cmd.Parameters.AddWithValue("@canonicalUrl", key.CanonicalUrl);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new RequestValidatorRecord(
            key,
            eTag: reader.IsDBNull(0) ? null : reader.GetString(0),
            lastModified: reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTimeOffset>(1).ToUniversalTime(),
            apiVersionOrCursor: reader.IsDBNull(2) ? null : reader.GetString(2),
            parserVersion: reader.GetString(3),
            schemaVersion: reader.GetInt32(4),
            cachedContentSha256: reader.IsDBNull(5) ? null : reader.GetString(5),
            cachedPayloadRef: reader.IsDBNull(6) ? null : reader.GetString(6),
            updatedAtUtc: reader.GetFieldValue<DateTimeOffset>(7).ToUniversalTime());
    }

    /// <inheritdoc />
    public async ValueTask UpsertRequestValidatorAsync(
        RequestValidatorRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.incremental_validator (
                tenant_id, source_id, auth_scope, vary_key, canonical_url,
                etag, last_modified, api_version_or_cursor, parser_version, schema_version,
                cached_content_sha256, cached_payload_ref, updated_at
            ) VALUES (
                @tenantId, @sourceId, @authScope, @varyKey, @canonicalUrl,
                @etag, @lastModified, @apiVer, @parserVer, @schemaVer,
                @contentSha, @payloadRef, @updatedAt
            )
            ON CONFLICT (tenant_id, source_id, auth_scope, vary_key, canonical_url) DO UPDATE SET
                etag = EXCLUDED.etag,
                last_modified = EXCLUDED.last_modified,
                api_version_or_cursor = EXCLUDED.api_version_or_cursor,
                parser_version = EXCLUDED.parser_version,
                schema_version = EXCLUDED.schema_version,
                cached_content_sha256 = EXCLUDED.cached_content_sha256,
                cached_payload_ref = EXCLUDED.cached_payload_ref,
                updated_at = EXCLUDED.updated_at;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", record.Key.TenantId.Value);
        cmd.Parameters.AddWithValue("@sourceId", record.Key.SourceId);
        cmd.Parameters.AddWithValue("@authScope", record.Key.AuthScope);
        cmd.Parameters.AddWithValue("@varyKey", record.Key.VaryKey);
        cmd.Parameters.AddWithValue("@canonicalUrl", record.Key.CanonicalUrl);
        cmd.Parameters.Add(new NpgsqlParameter("@etag", NpgsqlDbType.Text) { Value = record.ETag is not null ? record.ETag : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@lastModified", NpgsqlDbType.TimestampTz)
        {
            Value = record.LastModified.HasValue ? record.LastModified.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@apiVer", NpgsqlDbType.Text)
        {
            Value = record.ApiVersionOrCursor is not null ? record.ApiVersionOrCursor : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@parserVer", record.ParserVersion);
        cmd.Parameters.AddWithValue("@schemaVer", record.SchemaVersion);
        cmd.Parameters.Add(new NpgsqlParameter("@contentSha", NpgsqlDbType.Text)
        {
            Value = record.CachedContentSha256 is not null ? record.CachedContentSha256 : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@payloadRef", NpgsqlDbType.Text)
        {
            Value = record.CachedPayloadRef is not null ? record.CachedPayloadRef : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@updatedAt", record.UpdatedAtUtc);

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant_id, entity_type, entity_key, business_hash_sha256, version,
                   parser_version, schema_version, canonical_payload_json, source_id,
                   last_checked_at, last_changed_at, last_run_id, last_task_id
            FROM runtime.business_entity
            WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
        cmd.Parameters.AddWithValue("@entityType", entityType.Trim());
        cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadBusinessEntity(reader) : null;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant_id, entity_type, entity_key, version, business_hash_sha256,
                   parser_version, schema_version, canonical_payload_json, source_id,
                   run_id, task_id, changed_at
            FROM runtime.business_entity_history
            WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey
            ORDER BY version ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
        cmd.Parameters.AddWithValue("@entityType", entityType.Trim());
        cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());
        cmd.Parameters.AddWithValue("@limit", limit);

        var rows = new List<BusinessEntityHistoryRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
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
                reader.GetFieldValue<DateTimeOffset>(11).ToUniversalTime()));
        }

        return rows;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Serialize concurrent upserts on the exact same (tenant, entity_type, entity_key), including first-time inserts.
            await using (var lockCmd = new NpgsqlCommand(
                "SELECT pg_advisory_xact_lock(hashtextextended('crawler:biz:' || @t || ':' || @et || ':' || @ek, 0));",
                conn,
                tx))
            {
                lockCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                lockCmd.Parameters.AddWithValue("@t", request.TenantId.Value);
                lockCmd.Parameters.AddWithValue("@et", request.EntityType);
                lockCmd.Parameters.AddWithValue("@ek", request.EntityKey);
                await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            BusinessEntityRecord? existing = null;
            await using (var selectCmd = new NpgsqlCommand(
                """
                SELECT tenant_id, entity_type, entity_key, business_hash_sha256, version,
                       parser_version, schema_version, canonical_payload_json, source_id,
                       last_checked_at, last_changed_at, last_run_id, last_task_id
                FROM runtime.business_entity
                WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey
                FOR UPDATE;
                """,
                conn,
                tx))
            {
                selectCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                selectCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                selectCmd.Parameters.AddWithValue("@entityType", request.EntityType);
                selectCmd.Parameters.AddWithValue("@entityKey", request.EntityKey);

                await using var reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existing = ReadBusinessEntity(reader);
                }
            }

            // Unchanged fast path (P16): update ONLY last_checked_at, insert 0 history rows, emit 0 outbox events!
            if (existing is not null &&
                string.Equals(existing.BusinessHashSha256, request.BusinessHashSha256, StringComparison.Ordinal))
            {
                await using var touchCmd = new NpgsqlCommand(
                    """
                    UPDATE runtime.business_entity
                    SET last_checked_at = @checkedAt,
                        last_run_id = COALESCE(@runId, last_run_id),
                        last_task_id = COALESCE(@taskId, last_task_id)
                    WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                    """,
                    conn,
                    tx);
                touchCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                touchCmd.Parameters.AddWithValue("@checkedAt", request.CheckedAtUtc);
                touchCmd.Parameters.Add(new NpgsqlParameter("@runId", NpgsqlDbType.Text)
                {
                    Value = request.RunId is { IsValid: true } r ? r.Value : DBNull.Value,
                });
                touchCmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint)
                {
                    Value = request.TaskId is { IsValid: true } t ? t.Value : DBNull.Value,
                });
                touchCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                touchCmd.Parameters.AddWithValue("@entityType", request.EntityType);
                touchCmd.Parameters.AddWithValue("@entityKey", request.EntityKey);
                await touchCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                await tx.CommitAsync(ct).ConfigureAwait(false);

                var touchedEntity = existing with
                {
                    LastCheckedAtUtc = request.CheckedAtUtc,
                    LastRunId = request.RunId ?? existing.LastRunId,
                    LastTaskId = request.TaskId ?? existing.LastTaskId,
                };
                return new BusinessUpsertOutcome(
                    BusinessUpsertStatus.UnchangedSkipped,
                    touchedEntity,
                    HistoryVersionCreated: null,
                    ChangedEventEmitted: false,
                    EmittedEventId: null);
            }

            var isInsert = existing is null;
            var newVersion = isInsert ? 1L : existing!.Version + 1L;
            var status = isInsert ? BusinessUpsertStatus.Inserted : BusinessUpsertStatus.Updated;

            if (isInsert)
            {
                await using var insertCmd = new NpgsqlCommand(
                    """
                    INSERT INTO runtime.business_entity (
                        tenant_id, entity_type, entity_key, business_hash_sha256, version,
                        parser_version, schema_version, canonical_payload_json, source_id,
                        last_checked_at, last_changed_at, last_run_id, last_task_id
                    ) VALUES (
                        @tenantId, @entityType, @entityKey, @hash, @version,
                        @parserVer, @schemaVer, @payloadJson, @sourceId,
                        @checkedAt, @checkedAt, @runId, @taskId
                    );
                    """,
                    conn,
                    tx);
                BindEntityParameters(insertCmd, request, newVersion);
                await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            else
            {
                await using var updateCmd = new NpgsqlCommand(
                    """
                    UPDATE runtime.business_entity
                    SET business_hash_sha256 = @hash,
                        version = @version,
                        parser_version = @parserVer,
                        schema_version = @schemaVer,
                        canonical_payload_json = @payloadJson,
                        source_id = @sourceId,
                        last_checked_at = @checkedAt,
                        last_changed_at = @checkedAt,
                        last_run_id = @runId,
                        last_task_id = @taskId
                    WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey;
                    """,
                    conn,
                    tx);
                BindEntityParameters(updateCmd, request, newVersion);
                await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (var historyCmd = new NpgsqlCommand(
                """
                INSERT INTO runtime.business_entity_history (
                    tenant_id, entity_type, entity_key, version, business_hash_sha256,
                    parser_version, schema_version, canonical_payload_json, source_id,
                    run_id, task_id, changed_at
                ) VALUES (
                    @tenantId, @entityType, @entityKey, @version, @hash,
                    @parserVer, @schemaVer, @payloadJson, @sourceId,
                    @runId, @taskId, @checkedAt
                );
                """,
                conn,
                tx))
            {
                BindEntityParameters(historyCmd, request, newVersion);
                await historyCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            var emitted = false;
            EventId? emittedEventId = null;
            if (changedEventTemplate is not null)
            {
                await using var outboxCmd = new NpgsqlCommand(
                    """
                    INSERT INTO events.outbox (
                        event_id, run_id, tenant_id, task_id, topic, event_type, schema_version,
                        payload_utf8, partition_key, status, delivery_attempts, next_attempt_at, claimed_until, created_at
                    ) VALUES (
                        @eventId, @runId, @tenantId, @taskId, @topic, @eventType, @schemaVer,
                        @payload, @partKey, 0, 0, clock_timestamp(), NULL, @createdAt
                    )
                    ON CONFLICT (event_id) DO NOTHING;
                    """,
                    conn,
                    tx);
                outboxCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                outboxCmd.Parameters.AddWithValue("@eventId", changedEventTemplate.EventId.Value);
                outboxCmd.Parameters.Add(new NpgsqlParameter("@runId", NpgsqlDbType.Text)
                {
                    Value = request.RunId is { IsValid: true } r ? r.Value : DBNull.Value,
                });
                outboxCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                outboxCmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint)
                {
                    Value = request.TaskId is { IsValid: true } t ? t.Value : DBNull.Value,
                });
                outboxCmd.Parameters.AddWithValue("@topic", changedEventTemplate.Topic.Trim());
                outboxCmd.Parameters.AddWithValue("@eventType", changedEventTemplate.EventType.Trim());
                outboxCmd.Parameters.AddWithValue("@schemaVer", request.SchemaVersion);
                outboxCmd.Parameters.AddWithValue("@payload", changedEventTemplate.PayloadUtf8.ToArray());
                outboxCmd.Parameters.Add(new NpgsqlParameter("@partKey", NpgsqlDbType.Text)
                {
                    Value = string.IsNullOrWhiteSpace(changedEventTemplate.PartitionKey)
                        ? request.EntityKey
                        : changedEventTemplate.PartitionKey.Trim(),
                });
                outboxCmd.Parameters.AddWithValue("@createdAt", changedEventTemplate.CreatedAtUtc.ToUniversalTime());

                var insertedRows = await outboxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                emitted = insertedRows > 0;
                emittedEventId = emitted ? changedEventTemplate.EventId : null;
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);

            var updatedEntity = new BusinessEntityRecord(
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
                updatedEntity,
                HistoryVersionCreated: newVersion,
                ChangedEventEmitted: emitted,
                EmittedEventId: emittedEventId);
        }
        catch
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Never mask original exception.
            }

            throw;
        }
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE runtime.business_entity
            SET last_checked_at = GREATEST(last_checked_at, @checkedAt),
                last_run_id = COALESCE(@runId, last_run_id),
                last_task_id = COALESCE(@taskId, last_task_id)
            WHERE tenant_id = @tenantId AND entity_type = @entityType AND entity_key = @entityKey
            RETURNING tenant_id, entity_type, entity_key, business_hash_sha256, version,
                      parser_version, schema_version, canonical_payload_json, source_id,
                      last_checked_at, last_changed_at, last_run_id, last_task_id;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@checkedAt", checkedAtUtc.ToUniversalTime());
        cmd.Parameters.Add(new NpgsqlParameter("@runId", NpgsqlDbType.Text)
        {
            Value = runId is { IsValid: true } r ? r.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint)
        {
            Value = taskId is { IsValid: true } t ? t.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
        cmd.Parameters.AddWithValue("@entityType", entityType.Trim());
        cmd.Parameters.AddWithValue("@entityKey", entityKey.Trim());

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadBusinessEntity(reader) : null;
    }

    private void BindEntityParameters(NpgsqlCommand cmd, BusinessEntityUpsertRequest request, long version)
    {
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
        cmd.Parameters.AddWithValue("@entityType", request.EntityType);
        cmd.Parameters.AddWithValue("@entityKey", request.EntityKey);
        cmd.Parameters.AddWithValue("@hash", request.BusinessHashSha256);
        cmd.Parameters.AddWithValue("@version", version);
        cmd.Parameters.AddWithValue("@parserVer", request.ParserVersion);
        cmd.Parameters.AddWithValue("@schemaVer", request.SchemaVersion);
        cmd.Parameters.AddWithValue("@payloadJson", request.CanonicalPayloadJson);
        cmd.Parameters.AddWithValue("@sourceId", request.SourceId);
        cmd.Parameters.AddWithValue("@checkedAt", request.CheckedAtUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@runId", NpgsqlDbType.Text)
        {
            Value = request.RunId is { IsValid: true } r ? r.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint)
        {
            Value = request.TaskId is { IsValid: true } t ? t.Value : DBNull.Value,
        });
    }

    private static RefreshScheduleRecord ReadRefreshSchedule(NpgsqlDataReader reader) => new(
        tenantId: new TenantId(reader.GetString(0)),
        groupId: reader.GetString(1),
        entityKey: reader.GetString(2),
        lastCheckedAtUtc: reader.GetFieldValue<DateTimeOffset>(3).ToUniversalTime(),
        lastChangedAtUtc: reader.IsDBNull(4) ? null : reader.GetFieldValue<DateTimeOffset>(4).ToUniversalTime(),
        consecutiveUnchanged: reader.GetInt32(5),
        observedChangeRate: reader.GetDouble(6),
        currentInterval: TimeSpan.FromMilliseconds(reader.GetInt64(7)),
        nextCheckAtUtc: reader.GetFieldValue<DateTimeOffset>(8).ToUniversalTime(),
        lastCursor: reader.IsDBNull(9) ? null : reader.GetString(9),
        version: reader.GetInt64(10),
        lastFullRescanAtUtc: reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11).ToUniversalTime());

    private static BusinessEntityRecord ReadBusinessEntity(NpgsqlDataReader reader) => new(
        TenantId: new TenantId(reader.GetString(0)),
        EntityType: reader.GetString(1),
        EntityKey: reader.GetString(2),
        BusinessHashSha256: reader.GetString(3),
        Version: reader.GetInt64(4),
        ParserVersion: reader.GetString(5),
        SchemaVersion: reader.GetInt32(6),
        CanonicalPayloadJson: reader.GetString(7),
        SourceId: reader.GetString(8),
        LastCheckedAtUtc: reader.GetFieldValue<DateTimeOffset>(9).ToUniversalTime(),
        LastChangedAtUtc: reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime(),
        LastRunId: reader.IsDBNull(11) ? null : new RunId(reader.GetString(11)),
        LastTaskId: reader.IsDBNull(12) ? null : new GlobalTaskId(reader.GetInt64(12)));

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsDataSource)
        {
            _dataSource.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }
}
