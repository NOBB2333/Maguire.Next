using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="IControlPlaneStore"/> using parameterized Npgsql SQL,
/// <c>clock_timestamp()</c>, <c>ON CONFLICT</c> atomic idempotency claims, keyset cursor pagination,
/// monotonic run-event horizon tracking, and strict tenant isolation (TECHNICAL-SPEC.md §13.1–§13.2).
/// </summary>
public sealed class PostgresControlPlaneStore : IControlPlaneStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>Initializes a standalone <see cref="PostgresControlPlaneStore"/>.</summary>
    public PostgresControlPlaneStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresControlPlaneStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Runs advisory-lock guarded PostgreSQL V001–V003 schema migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<bool> ProbeHealthAsync(CancellationToken ct = default)
    {
        try
        {
            await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
            await using var cmd = new NpgsqlCommand("SELECT 1;", conn)
            {
                CommandTimeout = Math.Min(_options.CommandTimeoutSeconds, 5),
            };
            var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return scalar is not null;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
#pragma warning disable CA1031 // Readiness probe converts any DB connectivity failure into healthy=false.
        catch (Exception)
        {
            return false;
        }
#pragma warning restore CA1031
    }

    /// <inheritdoc />
    public async ValueTask<IdempotencyClaimResult> TryClaimIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        string requestBodySha256,
        TimeSpan? inProgressClaimTtl = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(requestBodySha256);

        var ttlSeconds = Math.Max(0.001, (inProgressClaimTtl ?? TimeSpan.FromSeconds(60)).TotalSeconds);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await using (var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO runtime.idempotency_key (
                    tenant_id, scope_key, idempotency_key, request_body_sha256,
                    status_code, response_json, completed, created_at, updated_at
                ) VALUES (
                    @tenantId, @scopeKey, @idemKey, @bodyHash,
                    0, NULL, FALSE, clock_timestamp(), clock_timestamp()
                )
                ON CONFLICT (tenant_id, scope_key, idempotency_key) DO NOTHING;
                """,
                conn,
                tx))
            {
                insertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insertCmd.Parameters.AddWithValue("@tenantId", tenantId);
                insertCmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                insertCmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                insertCmd.Parameters.AddWithValue("@bodyHash", requestBodySha256);

                var inserted = await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                if (inserted == 1)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return new IdempotencyClaimResult(IdempotencyClaimOutcome.Claimed);
                }
            }

            IdempotencyEntry existing;
            bool isStaleIncomplete;
            await using (var readCmd = new NpgsqlCommand(
                """
                SELECT tenant_id, scope_key, idempotency_key, request_body_sha256,
                       status_code, response_json, completed, created_at, updated_at,
                       (NOT completed AND updated_at <= clock_timestamp() - make_interval(secs => @ttlSec)) AS is_stale
                FROM runtime.idempotency_key
                WHERE tenant_id = @tenantId
                  AND scope_key = @scopeKey
                  AND idempotency_key = @idemKey
                FOR UPDATE;
                """,
                conn,
                tx))
            {
                readCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                readCmd.Parameters.AddWithValue("@tenantId", tenantId);
                readCmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                readCmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                readCmd.Parameters.AddWithValue("@ttlSec", ttlSeconds);

                await using var reader = await readCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return new IdempotencyClaimResult(IdempotencyClaimOutcome.InProgress);
                }

                existing = new IdempotencyEntry(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetString(3),
                    reader.GetInt32(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    reader.GetBoolean(6),
                    reader.GetFieldValue<DateTimeOffset>(7),
                    reader.GetFieldValue<DateTimeOffset>(8));
                isStaleIncomplete = reader.GetBoolean(9);
            }

            if (isStaleIncomplete)
            {
                // Atomically reclaim an abandoned incomplete claim whose owning host crashed past TTL (WP09-06).
                await using var reclaimCmd = new NpgsqlCommand(
                    """
                    UPDATE runtime.idempotency_key
                    SET request_body_sha256 = @bodyHash,
                        status_code = 0,
                        response_json = NULL,
                        completed = FALSE,
                        created_at = clock_timestamp(),
                        updated_at = clock_timestamp()
                    WHERE tenant_id = @tenantId
                      AND scope_key = @scopeKey
                      AND idempotency_key = @idemKey
                      AND completed = FALSE;
                    """,
                    conn,
                    tx);
                reclaimCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                reclaimCmd.Parameters.AddWithValue("@bodyHash", requestBodySha256);
                reclaimCmd.Parameters.AddWithValue("@tenantId", tenantId);
                reclaimCmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                reclaimCmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                await reclaimCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new IdempotencyClaimResult(IdempotencyClaimOutcome.Claimed);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);

            if (!string.Equals(existing.RequestBodySha256, requestBodySha256, StringComparison.OrdinalIgnoreCase))
            {
                return new IdempotencyClaimResult(IdempotencyClaimOutcome.Conflict, existing);
            }

            return existing.Completed
                ? new IdempotencyClaimResult(IdempotencyClaimOutcome.Replay, existing)
                : new IdempotencyClaimResult(IdempotencyClaimOutcome.InProgress, existing);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask CompleteIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        int statusCode,
        string responseJson,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);
        ArgumentNullException.ThrowIfNull(responseJson);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE runtime.idempotency_key
            SET status_code = @statusCode,
                response_json = @responseJson,
                completed = TRUE,
                updated_at = clock_timestamp()
            WHERE tenant_id = @tenantId
              AND scope_key = @scopeKey
              AND idempotency_key = @idemKey;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@statusCode", statusCode);
        cmd.Parameters.AddWithValue("@responseJson", responseJson);
        cmd.Parameters.AddWithValue("@tenantId", tenantId);
        cmd.Parameters.AddWithValue("@scopeKey", scopeKey);
        cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask ReleaseFailedIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            DELETE FROM runtime.idempotency_key
            WHERE tenant_id = @tenantId
              AND scope_key = @scopeKey
              AND idempotency_key = @idemKey
              AND completed = FALSE;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenantId", tenantId);
        cmd.Parameters.AddWithValue("@scopeKey", scopeKey);
        cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask SaveInvocationLinkAsync(InvocationLink link, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(link);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.invocation (
                invocation_id, run_id, root_task_id, spider_id, operation_id,
                state, result_payload_utf8, error_summary, created_at, completed_at,
                tenant_id, spider_version, package_content_hash, business_key
            ) VALUES (
                @invId, @runId, @taskId, @spiderId, @opName,
                0, @emptyPayload, NULL, @createdAt, NULL,
                @tenantId, @spiderVer, @pkgHash, @bkey
            )
            ON CONFLICT (invocation_id) DO NOTHING;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@invId", link.InvocationId.Value);
        cmd.Parameters.AddWithValue("@runId", link.RunId.Value);
        cmd.Parameters.AddWithValue("@taskId", link.TaskId.Value);
        cmd.Parameters.AddWithValue("@spiderId", link.SpiderId.Value);
        cmd.Parameters.AddWithValue("@opName", link.OperationName);
        cmd.Parameters.AddWithValue("@emptyPayload", Array.Empty<byte>());
        cmd.Parameters.AddWithValue("@createdAt", link.CreatedAtUtc);
        cmd.Parameters.AddWithValue("@tenantId", link.TenantId.Value);
        cmd.Parameters.AddWithValue("@spiderVer", link.SpiderVersion);
        cmd.Parameters.AddWithValue("@pkgHash", link.PackageContentHash);
        cmd.Parameters.Add(new NpgsqlParameter("@bkey", NpgsqlDbType.Text)
        {
            Value = link.BusinessKey is not null ? link.BusinessKey : DBNull.Value,
        });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<InvocationLink?> GetInvocationLinkAsync(InvocationId invocationId, CancellationToken ct = default)
    {
        if (!invocationId.IsValid)
        {
            throw new ArgumentException("InvocationId must be initialized.", nameof(invocationId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT i.invocation_id,
                   COALESCE(NULLIF(i.tenant_id, ''), r.tenant_id) AS tenant_id,
                   i.spider_id,
                   COALESCE(NULLIF(i.spider_version, ''), r.package_version) AS spider_version,
                   COALESCE(NULLIF(i.package_content_hash, ''), r.package_content_hash) AS package_content_hash,
                   i.operation_id,
                   i.run_id,
                   i.root_task_id,
                   i.business_key,
                   i.created_at
            FROM runtime.invocation i
            INNER JOIN runtime.run r ON r.run_id = i.run_id
            WHERE i.invocation_id = @invId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@invId", invocationId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new InvocationLink(
            new InvocationId(reader.GetString(0)),
            new TenantId(reader.GetString(1)),
            new SpiderId(reader.GetString(2)),
            reader.GetString(3),
            reader.GetString(4),
            reader.GetString(5),
            new RunId(reader.GetString(6)),
            new GlobalTaskId(reader.GetInt64(7)),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.GetFieldValue<DateTimeOffset>(9));
    }

    /// <inheritdoc />
    public async ValueTask SaveControlOperationAsync(ControlOperationRecord operation, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(operation);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.control_operation (
                operation_id, tenant_id, kind, target_id, state,
                expected_revision, applied_revision, summary,
                created_at, updated_at, completed_at
            ) VALUES (
                @opId, @tenantId, @kind, @targetId, @state,
                @expRev, @appRev, @summary,
                @createdAt, @updatedAt, @completedAt
            );
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@opId", operation.OperationId);
        cmd.Parameters.AddWithValue("@tenantId", operation.TenantId.Value);
        cmd.Parameters.AddWithValue("@kind", operation.Kind);
        cmd.Parameters.AddWithValue("@targetId", operation.TargetId);
        cmd.Parameters.AddWithValue("@state", (short)operation.State);
        cmd.Parameters.Add(new NpgsqlParameter("@expRev", NpgsqlDbType.Bigint)
        {
            Value = operation.ExpectedRevision.HasValue ? operation.ExpectedRevision.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@appRev", NpgsqlDbType.Bigint)
        {
            Value = operation.AppliedRevision.HasValue ? operation.AppliedRevision.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@summary", NpgsqlDbType.Text)
        {
            Value = operation.Summary is not null ? operation.Summary : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@createdAt", operation.CreatedAtUtc);
        cmd.Parameters.AddWithValue("@updatedAt", operation.UpdatedAtUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@completedAt", NpgsqlDbType.TimestampTz)
        {
            Value = operation.CompletedAtUtc.HasValue ? operation.CompletedAtUtc.Value : DBNull.Value,
        });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask UpdateControlOperationAsync(
        string operationId,
        ControlOperationState state,
        long? appliedRevision,
        string? summary,
        DateTimeOffset? completedAtUtc,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE runtime.control_operation
            SET state = @state,
                applied_revision = COALESCE(@appRev, applied_revision),
                summary = COALESCE(@summary, summary),
                updated_at = clock_timestamp(),
                completed_at = COALESCE(@completedAt, completed_at)
            WHERE operation_id = @opId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@opId", operationId);
        cmd.Parameters.AddWithValue("@state", (short)state);
        cmd.Parameters.Add(new NpgsqlParameter("@appRev", NpgsqlDbType.Bigint)
        {
            Value = appliedRevision.HasValue ? appliedRevision.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@summary", NpgsqlDbType.Text)
        {
            Value = summary is not null ? summary : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@completedAt", NpgsqlDbType.TimestampTz)
        {
            Value = completedAtUtc.HasValue ? completedAtUtc.Value : DBNull.Value,
        });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT operation_id, tenant_id, kind, target_id, state,
                   expected_revision, applied_revision, summary,
                   created_at, updated_at, completed_at
            FROM runtime.control_operation
            WHERE operation_id = @opId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@opId", operationId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new ControlOperationRecord(
            reader.GetString(0),
            new TenantId(reader.GetString(1)),
            reader.GetString(2),
            reader.GetString(3),
            (ControlOperationState)reader.GetInt16(4),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetInt64(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.GetFieldValue<DateTimeOffset>(8),
            reader.GetFieldValue<DateTimeOffset>(9),
            reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10));
    }

    /// <inheritdoc />
    public async ValueTask<RunView?> GetRunViewAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id,
                   package_version, package_content_hash, package_schema_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at, started_at, completed_at, updated_at
            FROM runtime.run
            WHERE run_id = @runId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRunView(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunView>> ListActiveRunsAsync(
        int limit = 256,
        string? afterRunId = null,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id,
                   package_version, package_content_hash, package_schema_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at, started_at, completed_at, updated_at
            FROM runtime.run
            WHERE state IN (1, 2)
              AND (@afterRunId IS NULL OR run_id > @afterRunId)
            ORDER BY run_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@afterRunId", NpgsqlDbType.Text)
        {
            Value = string.IsNullOrWhiteSpace(afterRunId) ? DBNull.Value : afterRunId,
        });
        cmd.Parameters.AddWithValue("@limit", limit);

        var rows = new List<RunView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadRunView(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<TaskView?> GetTaskViewAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT t.task_id, t.run_id, r.tenant_id, t.partition_id, r.spider_id, r.package_version,
                   t.task_kind, t.operation_name, t.handler_name, t.source_id, t.business_key,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7::SMALLINT ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until, t.available_at,
                   t.attempt_count, t.max_attempts, t.parent_task_id, t.created_at, t.updated_at, t.spec_json
            FROM runtime.task t
            INNER JOIN runtime.run r ON r.run_id = t.run_id
            WHERE t.task_id = @taskId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadTaskView(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<PagedResult<TaskView>> QueryTasksAsync(ControlTaskQueryFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var limit = Math.Clamp(filter.Limit, 1, 1000);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT t.task_id, t.run_id, r.tenant_id, t.partition_id, r.spider_id, r.package_version,
                   t.task_kind, t.operation_name, t.handler_name, t.source_id, t.business_key,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7::SMALLINT ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until, t.available_at,
                   t.attempt_count, t.max_attempts, t.parent_task_id, t.created_at, t.updated_at, t.spec_json
            FROM runtime.task t
            INNER JOIN runtime.run r ON r.run_id = t.run_id
            WHERE (@tenantId IS NULL OR r.tenant_id = @tenantId)
              AND (@runId IS NULL OR t.run_id = @runId)
              AND (@bkey IS NULL OR t.business_key = @bkey)
              AND (@sourceId IS NULL OR t.source_id = @sourceId)
              AND (@opName IS NULL OR t.operation_name = @opName)
              AND (@state IS NULL OR (CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7::SMALLINT ELSE t.state END) = @state)
              AND (@afterId IS NULL OR t.task_id > @afterId)
            ORDER BY t.task_id ASC
            LIMIT @limitPlusOne;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@tenantId", NpgsqlDbType.Text) { Value = filter.TenantId is { IsValid: true } tid ? tid.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@runId", NpgsqlDbType.Text) { Value = filter.RunId is { IsValid: true } rid ? rid.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@bkey", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(filter.BusinessKey) ? DBNull.Value : filter.BusinessKey });
        cmd.Parameters.Add(new NpgsqlParameter("@sourceId", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(filter.SourceId) ? DBNull.Value : filter.SourceId });
        cmd.Parameters.Add(new NpgsqlParameter("@opName", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(filter.OperationName) ? DBNull.Value : filter.OperationName });
        cmd.Parameters.Add(new NpgsqlParameter("@state", NpgsqlDbType.Smallint) { Value = filter.State.HasValue ? (short)filter.State.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@afterId", NpgsqlDbType.Bigint) { Value = filter.AfterTaskId is { IsValid: true } aid ? aid.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limitPlusOne", limit + 1);

        var items = new List<TaskView>(Math.Min(limit, 64));
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            items.Add(ReadTaskView(reader));
        }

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

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskAttemptView>> QueryTaskAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT task_id, lease_epoch, run_id, worker_id, resulting_state,
                   error_category, error_summary, started_at, completed_at
            FROM runtime.attempt
            WHERE task_id = @taskId
            ORDER BY lease_epoch ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        var list = new List<TaskAttemptView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var started = reader.GetFieldValue<DateTimeOffset>(7);
            var completed = reader.IsDBNull(8) ? (DateTimeOffset?)null : reader.GetFieldValue<DateTimeOffset>(8);
            double? durationMs = completed.HasValue ? Math.Max(0, (completed.Value - started).TotalMilliseconds) : null;

            list.Add(new TaskAttemptView(
                new GlobalTaskId(reader.GetInt64(0)),
                reader.GetInt64(1),
                new RunId(reader.GetString(2)),
                new WorkerId(reader.GetString(3)),
                (TaskState)reader.GetInt16(4),
                (ErrorCategory)reader.GetInt16(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                started,
                completed,
                durationMs));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<PagedResult<ControlResultRecord>> QueryResultsAsync(ControlResultQueryFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var limit = Math.Clamp(filter.Limit, 1, 1000);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT res.result_seq, res.run_id, res.task_id, r.tenant_id, t.source_id, t.operation_name,
                   COALESCE(res.business_key, t.business_key) AS business_key, r.package_version,
                   res.schema_name, res.schema_version, res.payload_utf8, res.content_hash, res.created_at
            FROM runtime.result res
            INNER JOIN runtime.run r ON r.run_id = res.run_id
            INNER JOIN runtime.task t ON t.task_id = res.task_id
            WHERE (@tenantId IS NULL OR r.tenant_id = @tenantId)
              AND (@runId IS NULL OR res.run_id = @runId)
              AND (@taskId IS NULL OR res.task_id = @taskId)
              AND (@bkey IS NULL OR COALESCE(res.business_key, t.business_key) = @bkey)
              AND (@sourceId IS NULL OR t.source_id = @sourceId)
              AND (@opName IS NULL OR t.operation_name = @opName)
              AND (@afterSeq IS NULL OR res.result_seq > @afterSeq)
            ORDER BY res.result_seq ASC
            LIMIT @limitPlusOne;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@tenantId", NpgsqlDbType.Text) { Value = filter.TenantId is { IsValid: true } tid ? tid.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@runId", NpgsqlDbType.Text) { Value = filter.RunId is { IsValid: true } rid ? rid.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint) { Value = filter.TaskId is { IsValid: true } taskId ? taskId.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@bkey", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(filter.BusinessKey) ? DBNull.Value : filter.BusinessKey });
        cmd.Parameters.Add(new NpgsqlParameter("@sourceId", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(filter.SourceId) ? DBNull.Value : filter.SourceId });
        cmd.Parameters.Add(new NpgsqlParameter("@opName", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(filter.OperationName) ? DBNull.Value : filter.OperationName });
        cmd.Parameters.Add(new NpgsqlParameter("@afterSeq", NpgsqlDbType.Bigint) { Value = filter.AfterSequence.HasValue ? filter.AfterSequence.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limitPlusOne", limit + 1);

        var items = new List<ControlResultRecord>(Math.Min(limit, 64));
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            items.Add(ReadControlResult(reader));
        }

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

    /// <inheritdoc />
    public async ValueTask<ControlResultRecord?> GetResultByIdAsync(long resultSequence, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resultSequence);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT res.result_seq, res.run_id, res.task_id, r.tenant_id, t.source_id, t.operation_name,
                   COALESCE(res.business_key, t.business_key) AS business_key, r.package_version,
                   res.schema_name, res.schema_version, res.payload_utf8, res.content_hash, res.created_at
            FROM runtime.result res
            INNER JOIN runtime.run r ON r.run_id = res.run_id
            INNER JOIN runtime.task t ON t.task_id = res.task_id
            WHERE res.result_seq = @seq;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@seq", resultSequence);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadControlResult(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<RunEventRecord> AppendRunEventAsync(
        RunId runId,
        TenantId tenantId,
        string eventType,
        string payloadJson,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);
        ArgumentNullException.ThrowIfNull(payloadJson);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            long seq;
            DateTimeOffset occurredAt;
            await using (var cmd = new NpgsqlCommand(
                """
                INSERT INTO events.run_event (run_id, tenant_id, event_type, payload_json, occurred_at)
                VALUES (@runId, @tenantId, @eventType, @payloadJson, clock_timestamp())
                RETURNING event_seq, occurred_at;
                """,
                conn,
                tx))
            {
                cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                cmd.Parameters.AddWithValue("@runId", runId.Value);
                cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                cmd.Parameters.AddWithValue("@eventType", eventType);
                cmd.Parameters.AddWithValue("@payloadJson", payloadJson);

                await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                await reader.ReadAsync(ct).ConfigureAwait(false);
                seq = reader.GetInt64(0);
                occurredAt = reader.GetFieldValue<DateTimeOffset>(1);
            }

            await using (var horizonCmd = new NpgsqlCommand(
                """
                INSERT INTO events.run_event_horizon (run_id, min_retained_seq, latest_seq, updated_at)
                VALUES (@runId, @seq, @seq, clock_timestamp())
                ON CONFLICT (run_id) DO UPDATE
                SET latest_seq = GREATEST(events.run_event_horizon.latest_seq, EXCLUDED.latest_seq),
                    updated_at = clock_timestamp();
                """,
                conn,
                tx))
            {
                horizonCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                horizonCmd.Parameters.AddWithValue("@runId", runId.Value);
                horizonCmd.Parameters.AddWithValue("@seq", seq);
                await horizonCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new RunEventRecord(seq, runId, tenantId, eventType, payloadJson, occurredAt);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunEventPage> QueryRunEventsAsync(
        RunId runId,
        long afterEventSeq,
        int limit = 200,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(afterEventSeq);
        var effectiveLimit = Math.Clamp(limit, 1, 1000);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        long? minRetainedSeq = null;
        long latestSeq = 0;

        await using (var horizonCmd = new NpgsqlCommand(
            """
            SELECT min_retained_seq, latest_seq
            FROM events.run_event_horizon
            WHERE run_id = @runId;
            """,
            conn))
        {
            horizonCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            horizonCmd.Parameters.AddWithValue("@runId", runId.Value);

            await using var reader = await horizonCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                minRetainedSeq = reader.GetInt64(0);
                latestSeq = reader.GetInt64(1);
            }
        }

        var resyncRequired = afterEventSeq > 0 &&
                             ((minRetainedSeq.HasValue && afterEventSeq < minRetainedSeq.Value - 1) ||
                              (latestSeq > 0 && afterEventSeq > latestSeq));

        var events = new List<RunEventRecord>();
        if (!resyncRequired)
        {
            await using var queryCmd = new NpgsqlCommand(
                """
                SELECT event_seq, run_id, tenant_id, event_type, payload_json, occurred_at
                FROM events.run_event
                WHERE run_id = @runId
                  AND event_seq > @afterSeq
                ORDER BY event_seq ASC
                LIMIT @limit;
                """,
                conn);
            queryCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            queryCmd.Parameters.AddWithValue("@runId", runId.Value);
            queryCmd.Parameters.AddWithValue("@afterSeq", afterEventSeq);
            queryCmd.Parameters.AddWithValue("@limit", effectiveLimit);

            await using var reader = await queryCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                events.Add(new RunEventRecord(
                    reader.GetInt64(0),
                    new RunId(reader.GetString(1)),
                    new TenantId(reader.GetString(2)),
                    reader.GetString(3),
                    reader.GetString(4),
                    reader.GetFieldValue<DateTimeOffset>(5)));
            }
        }

        return new RunEventPage(events, minRetainedSeq, latestSeq, resyncRequired);
    }

    /// <inheritdoc />
    public async ValueTask<int> PruneRunEventsBeforeAsync(RunId runId, long keepFromEventSeq, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keepFromEventSeq);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            int deleted;
            await using (var delCmd = new NpgsqlCommand(
                """
                DELETE FROM events.run_event
                WHERE run_id = @runId
                  AND event_seq < @keepFrom;
                """,
                conn,
                tx))
            {
                delCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                delCmd.Parameters.AddWithValue("@runId", runId.Value);
                delCmd.Parameters.AddWithValue("@keepFrom", keepFromEventSeq);
                deleted = await delCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (var updCmd = new NpgsqlCommand(
                """
                INSERT INTO events.run_event_horizon (run_id, min_retained_seq, latest_seq, updated_at)
                VALUES (@runId, @keepFrom, @keepFrom - 1, clock_timestamp())
                ON CONFLICT (run_id) DO UPDATE
                SET min_retained_seq = GREATEST(events.run_event_horizon.min_retained_seq, EXCLUDED.min_retained_seq),
                    updated_at = clock_timestamp();
                """,
                conn,
                tx))
            {
                updCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                updCmd.Parameters.AddWithValue("@runId", runId.Value);
                updCmd.Parameters.AddWithValue("@keepFrom", keepFromEventSeq);
                await updCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return deleted;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<SubscriptionRecord> CreateSubscriptionAsync(SubscriptionRecord subscription, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);

        var filterJson = JsonSerializer.Serialize(subscription.EventTypes);
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO events.subscription (
                subscription_id, tenant_id, target_kind, endpoint_ref, filter_json,
                secret_ref, enabled, created_at, updated_at
            ) VALUES (
                @subId, @tenantId, @kind, @target, @filterJson,
                @secretRef, @enabled, @createdAt, clock_timestamp()
            );
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@subId", subscription.SubscriptionId);
        cmd.Parameters.AddWithValue("@tenantId", subscription.TenantId.Value);
        cmd.Parameters.AddWithValue("@kind", (short)subscription.TargetKind);
        cmd.Parameters.AddWithValue("@target", subscription.TargetAddress);
        cmd.Parameters.AddWithValue("@filterJson", filterJson);
        cmd.Parameters.Add(new NpgsqlParameter("@secretRef", NpgsqlDbType.Text)
        {
            Value = subscription.SecretRef is not null ? subscription.SecretRef : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@enabled", subscription.Enabled);
        cmd.Parameters.AddWithValue("@createdAt", subscription.CreatedAtUtc);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return subscription;
    }

    /// <inheritdoc />
    public async ValueTask<SubscriptionRecord?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT subscription_id, tenant_id, target_kind, endpoint_ref, filter_json,
                   secret_ref, enabled, created_at
            FROM events.subscription
            WHERE subscription_id = @subId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@subId", subscriptionId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadSubscription(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SubscriptionRecord>> ListSubscriptionsAsync(
        TenantId? tenantId = null,
        bool enabledOnly = false,
        CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT subscription_id, tenant_id, target_kind, endpoint_ref, filter_json,
                   secret_ref, enabled, created_at
            FROM events.subscription
            WHERE (@tenantId IS NULL OR tenant_id = @tenantId)
              AND (@enabledOnly = FALSE OR enabled = TRUE)
            ORDER BY created_at ASC, subscription_id ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@tenantId", NpgsqlDbType.Text)
        {
            Value = tenantId is { IsValid: true } tid ? tid.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@enabledOnly", enabledOnly);

        var rows = new List<SubscriptionRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadSubscription(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<SubscriptionDeliveryRecord> RecordDeliveryAsync(
        SubscriptionDeliveryRecord delivery,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(delivery);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO events.subscription_delivery (
                delivery_id, subscription_id, tenant_id, event_seq, event_type, payload_json,
                attempt_count, status, last_status_code, last_error, next_attempt_at, created_at, delivered_at
            ) VALUES (
                @delId, @subId, @tenantId, @eventSeq, @eventType, @payloadJson,
                @attempts, @status, @code, @lastErr, @nextAttemptAt, @createdAt, @deliveredAt
            )
            ON CONFLICT (delivery_id) DO UPDATE
            SET attempt_count = EXCLUDED.attempt_count,
                status = EXCLUDED.status,
                last_status_code = EXCLUDED.last_status_code,
                last_error = EXCLUDED.last_error,
                next_attempt_at = EXCLUDED.next_attempt_at,
                delivered_at = EXCLUDED.delivered_at;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@delId", delivery.DeliveryId);
        cmd.Parameters.AddWithValue("@subId", delivery.SubscriptionId);
        cmd.Parameters.AddWithValue("@tenantId", delivery.TenantId.Value);
        cmd.Parameters.AddWithValue("@eventSeq", delivery.EventSeq);
        cmd.Parameters.AddWithValue("@eventType", delivery.EventType ?? string.Empty);
        cmd.Parameters.AddWithValue("@payloadJson", delivery.PayloadJson ?? "{}");
        cmd.Parameters.AddWithValue("@attempts", delivery.AttemptCount);
        cmd.Parameters.AddWithValue("@status", (short)delivery.Status);
        cmd.Parameters.Add(new NpgsqlParameter("@code", NpgsqlDbType.Integer)
        {
            Value = delivery.LastStatusCode.HasValue ? delivery.LastStatusCode.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@lastErr", NpgsqlDbType.Text)
        {
            Value = delivery.LastError is not null ? delivery.LastError : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@nextAttemptAt", delivery.NextAttemptAtUtc ?? delivery.CreatedAtUtc);
        cmd.Parameters.AddWithValue("@createdAt", delivery.CreatedAtUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@deliveredAt", NpgsqlDbType.TimestampTz)
        {
            Value = delivery.DeliveredAtUtc.HasValue ? delivery.DeliveredAtUtc.Value : DBNull.Value,
        });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return delivery;
    }

    /// <inheritdoc />
    public async ValueTask<PagedResult<SubscriptionDeliveryRecord>> QueryDeliveriesAsync(
        string subscriptionId,
        string? afterDeliveryId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        var effectiveLimit = Math.Clamp(limit, 1, 1000);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT delivery_id, subscription_id, tenant_id, event_seq, attempt_count,
                   status, last_status_code, last_error, created_at, delivered_at,
                   event_type, payload_json, next_attempt_at
            FROM events.subscription_delivery
            WHERE subscription_id = @subId
              AND (@afterId IS NULL OR delivery_id > @afterId)
            ORDER BY delivery_id ASC
            LIMIT @limitPlusOne;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@subId", subscriptionId);
        cmd.Parameters.Add(new NpgsqlParameter("@afterId", NpgsqlDbType.Text)
        {
            Value = string.IsNullOrWhiteSpace(afterDeliveryId) ? DBNull.Value : afterDeliveryId,
        });
        cmd.Parameters.AddWithValue("@limitPlusOne", effectiveLimit + 1);

        var items = new List<SubscriptionDeliveryRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            items.Add(ReadDeliveryRow(reader));
        }

        var hasMore = items.Count > effectiveLimit;
        if (hasMore)
        {
            items.RemoveAt(items.Count - 1);
        }

        var nextCursor = hasMore && items.Count > 0 ? items[^1].DeliveryId : null;
        return new PagedResult<SubscriptionDeliveryRecord>(items, nextCursor, hasMore);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SubscriptionDeliveryRecord>> ClaimDueWebhookDeliveriesAsync(
        DateTimeOffset nowUtc,
        TimeSpan claimLease,
        int limit = 64,
        CancellationToken ct = default)
    {
        var effectiveLimit = Math.Clamp(limit, 1, 500);
        var effectiveLease = claimLease > TimeSpan.Zero ? claimLease : TimeSpan.FromSeconds(30);
        var leaseUntil = nowUtc.Add(effectiveLease);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            WITH due AS (
                SELECT d.delivery_id
                FROM events.subscription_delivery d
                INNER JOIN events.subscription s ON s.subscription_id = d.subscription_id
                WHERE s.target_kind = 0
                  AND s.enabled = TRUE
                  AND d.status IN (0, 2)
                  AND d.next_attempt_at <= @now
                ORDER BY d.next_attempt_at ASC, d.delivery_id ASC
                LIMIT @lim
                FOR UPDATE OF d SKIP LOCKED
            )
            UPDATE events.subscription_delivery d
            SET next_attempt_at = @leaseUntil
            FROM due
            WHERE d.delivery_id = due.delivery_id
            RETURNING d.delivery_id, d.subscription_id, d.tenant_id, d.event_seq, d.attempt_count,
                      d.status, d.last_status_code, d.last_error, d.created_at, d.delivered_at,
                      d.event_type, d.payload_json, d.next_attempt_at;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@now", nowUtc);
        cmd.Parameters.AddWithValue("@leaseUntil", leaseUntil);
        cmd.Parameters.AddWithValue("@lim", effectiveLimit);

        var items = new List<SubscriptionDeliveryRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            items.Add(ReadDeliveryRow(reader));
        }

        return items;
    }

    private static SubscriptionDeliveryRecord ReadDeliveryRow(NpgsqlDataReader reader) => new(
        reader.GetString(0),
        reader.GetString(1),
        new TenantId(reader.GetString(2)),
        reader.GetInt64(3),
        reader.GetInt32(4),
        (SubscriptionDeliveryStatus)reader.GetInt16(5),
        reader.IsDBNull(6) ? null : reader.GetInt32(6),
        reader.IsDBNull(7) ? null : reader.GetString(7),
        reader.GetFieldValue<DateTimeOffset>(8),
        reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9),
        reader.IsDBNull(10) ? null : reader.GetString(10),
        reader.IsDBNull(11) ? null : reader.GetString(11),
        reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12));

    /// <inheritdoc />
    public async ValueTask UpsertWorkerNodeAsync(WorkerNodeView worker, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(worker);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO cluster.worker (
                worker_id, incarnation, zone, capabilities_json, plugin_versions_json,
                capacity_json, state, last_seen, telemetry_seq, role
            ) VALUES (
                @workerId, @incarnation, @zone, @caps, @plugins,
                '{}', @state, @lastSeen, @seq, @role
            )
            ON CONFLICT (worker_id) DO UPDATE
            SET incarnation = GREATEST(cluster.worker.incarnation, EXCLUDED.incarnation),
                zone = EXCLUDED.zone,
                capabilities_json = EXCLUDED.capabilities_json,
                plugin_versions_json = EXCLUDED.plugin_versions_json,
                state = EXCLUDED.state,
                last_seen = EXCLUDED.last_seen,
                telemetry_seq = GREATEST(cluster.worker.telemetry_seq, EXCLUDED.telemetry_seq),
                role = EXCLUDED.role;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@workerId", worker.WorkerId.Value);
        cmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
        cmd.Parameters.AddWithValue("@zone", worker.Zone);
        cmd.Parameters.AddWithValue("@caps", JsonSerializer.Serialize(worker.Capabilities));
        cmd.Parameters.AddWithValue("@plugins", SerializePluginVersions(worker.PluginVersions));
        cmd.Parameters.AddWithValue("@state", (short)worker.State);
        cmd.Parameters.AddWithValue("@lastSeen", worker.LastSeenUtc);
        cmd.Parameters.AddWithValue("@seq", worker.TelemetrySequence);
        cmd.Parameters.AddWithValue("@role", worker.Role);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeView?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT worker_id, incarnation, state, role, zone, capabilities_json,
                   plugin_versions_json, last_seen, telemetry_seq
            FROM cluster.worker
            WHERE worker_id = @workerId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@workerId", workerId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadWorker(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkerNodeView>> ListWorkersAsync(CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT worker_id, incarnation, state, role, zone, capabilities_json,
                   plugin_versions_json, last_seen, telemetry_seq
            FROM cluster.worker
            ORDER BY worker_id ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;

        var rows = new List<WorkerNodeView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadWorker(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeView?> SetWorkerStateAsync(WorkerId workerId, WorkerState state, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE cluster.worker
            SET state = @state,
                last_seen = clock_timestamp()
            WHERE worker_id = @workerId
            RETURNING worker_id, incarnation, state, role, zone, capabilities_json,
                      plugin_versions_json, last_seen, telemetry_seq;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@state", (short)state);
        cmd.Parameters.AddWithValue("@workerId", workerId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadWorker(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask UpsertPartitionOwnershipAsync(PartitionOwnershipView partition, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(partition);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO cluster.partition (
                partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until, phase, status, updated_at
            ) VALUES (
                @partId, @routeVer, @shardId, @ownerId, @ownerEpoch, @leaseUntil, @phase, @status, clock_timestamp()
            )
            ON CONFLICT (partition_id) DO UPDATE
            SET route_version = EXCLUDED.route_version,
                shard_id = EXCLUDED.shard_id,
                owner_id = EXCLUDED.owner_id,
                owner_epoch = EXCLUDED.owner_epoch,
                lease_until = EXCLUDED.lease_until,
                phase = EXCLUDED.phase,
                status = EXCLUDED.status,
                updated_at = clock_timestamp();
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@partId", partition.PartitionId.Value);
        cmd.Parameters.AddWithValue("@routeVer", partition.RouteVersion);
        cmd.Parameters.AddWithValue("@shardId", partition.ShardId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@ownerId", NpgsqlDbType.Text)
        {
            Value = partition.OwnerId is { IsValid: true } oid ? oid.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@ownerEpoch", partition.OwnerEpoch);
        cmd.Parameters.Add(new NpgsqlParameter("@leaseUntil", NpgsqlDbType.TimestampTz)
        {
            Value = partition.LeaseUntilUtc.HasValue ? partition.LeaseUntilUtc.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@phase", (short)partition.Phase);
        cmd.Parameters.AddWithValue("@status", partition.Phase.ToString());
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PartitionOwnershipView>> ListPartitionsAsync(CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase, status
            FROM cluster.partition
            ORDER BY partition_id ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;

        var rows = new List<PartitionOwnershipView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var phaseCode = reader.GetInt16(6);
            var statusStr = reader.GetString(7);
            RebalancePhase phase;
            if (Enum.IsDefined((RebalancePhase)phaseCode))
            {
                phase = (RebalancePhase)phaseCode;
            }
            else if (Enum.TryParse<RebalancePhase>(statusStr, ignoreCase: true, out var parsed))
            {
                phase = parsed;
            }
            else
            {
                phase = RebalancePhase.Active;
            }

            rows.Add(new PartitionOwnershipView(
                new PartitionId(reader.GetInt32(0)),
                new ShardId(reader.GetString(1)),
                reader.GetInt64(2),
                reader.IsDBNull(3) ? null : new WorkerId(reader.GetString(3)),
                reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5),
                phase));
        }

        return rows;
    }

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

    private static RunView ReadRunView(NpgsqlDataReader reader) => new(
        RunId: new RunId(reader.GetString(0)),
        TenantId: new TenantId(reader.GetString(1)),
        SolutionId: new SolutionId(reader.GetString(2)),
        SpiderId: new SpiderId(reader.GetString(3)),
        PackageId: reader.GetString(4),
        SpiderVersion: reader.GetString(5),
        PackageContentHash: reader.GetString(6),
        PackageSchemaHash: reader.GetString(7),
        State: (RunState)reader.GetInt16(8),
        PauseMode: reader.IsDBNull(9) ? null : (PauseMode)reader.GetInt16(9),
        Revision: new PolicyRevision(reader.GetInt64(10)),
        IsContinuous: reader.GetBoolean(11),
        CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(12),
        StartedAtUtc: reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13),
        CompletedAtUtc: reader.IsDBNull(14) ? null : reader.GetFieldValue<DateTimeOffset>(14),
        UpdatedAtUtc: reader.GetFieldValue<DateTimeOffset>(15));

    private static TaskView ReadTaskView(NpgsqlDataReader reader)
    {
        var opName = reader.IsDBNull(7) ? null : reader.GetString(7);
        var handlerName = reader.IsDBNull(8) ? null : reader.GetString(8);

        if (opName is null && handlerName is null && !reader.IsDBNull(21))
        {
            var spec = PostgresTaskSerialization.DeserializeSpec(reader.GetFieldValue<byte[]>(21));
            opName = spec.OperationId;
            handlerName = spec.HandlerId;
        }

        return new TaskView(
            TaskId: new GlobalTaskId(reader.GetInt64(0)),
            RunId: new RunId(reader.GetString(1)),
            TenantId: new TenantId(reader.GetString(2)),
            PartitionId: new PartitionId(reader.GetInt32(3)),
            SpiderId: new SpiderId(reader.GetString(4)),
            SpiderVersion: reader.GetString(5),
            TaskKind: (TaskKind)reader.GetInt16(6),
            OperationName: opName,
            HandlerName: handlerName,
            SourceId: reader.GetString(9),
            BusinessKey: reader.IsDBNull(10) ? null : reader.GetString(10),
            State: (TaskState)reader.GetInt16(11),
            LeaseEpoch: reader.GetInt64(12),
            LeaseOwner: reader.IsDBNull(13) ? null : new WorkerId(reader.GetString(13)),
            LeaseUntilUtc: reader.IsDBNull(14) ? null : reader.GetFieldValue<DateTimeOffset>(14),
            AvailableAtUtc: reader.GetFieldValue<DateTimeOffset>(15),
            AttemptCount: reader.GetInt32(16),
            MaxAttempts: reader.GetInt32(17),
            ParentTaskId: reader.IsDBNull(18) ? null : new GlobalTaskId(reader.GetInt64(18)),
            CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(19),
            UpdatedAtUtc: reader.GetFieldValue<DateTimeOffset>(20));
    }

    private static ControlResultRecord ReadControlResult(NpgsqlDataReader reader)
    {
        var seq = reader.GetInt64(0);
        var schemaName = reader.GetString(8);
        var schemaVersion = reader.GetInt32(9);
        var payloadBytes = reader.GetFieldValue<byte[]>(10);
        var payloadJson = Encoding.UTF8.GetString(payloadBytes);

        return new ControlResultRecord(
            ResultId: seq.ToString(CultureInfo.InvariantCulture),
            ResultSequence: seq,
            RunId: new RunId(reader.GetString(1)),
            TaskId: new GlobalTaskId(reader.GetInt64(2)),
            TenantId: new TenantId(reader.GetString(3)),
            SourceId: reader.GetString(4),
            OperationName: reader.IsDBNull(5) ? null : reader.GetString(5),
            BusinessKey: reader.IsDBNull(6) ? null : reader.GetString(6),
            SpiderVersion: reader.GetString(7),
            SchemaRef: string.Create(CultureInfo.InvariantCulture, $"{schemaName}@v{schemaVersion}"),
            PayloadJson: payloadJson,
            ContentSha256: reader.IsDBNull(11) ? null : reader.GetString(11),
            PayloadBytes: payloadBytes.Length,
            CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(12));
    }

    private static SubscriptionRecord ReadSubscription(NpgsqlDataReader reader)
    {
        var filterJson = reader.GetString(4);
        var eventTypes = ParseStringList(filterJson);

        return new SubscriptionRecord(
            SubscriptionId: reader.GetString(0),
            TenantId: new TenantId(reader.GetString(1)),
            TargetKind: (SubscriptionTargetKind)reader.GetInt16(2),
            TargetAddress: reader.GetString(3),
            EventTypes: eventTypes,
            SecretRef: reader.IsDBNull(5) ? null : reader.GetString(5),
            Enabled: reader.GetBoolean(6),
            CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(7));
    }

    private static WorkerNodeView ReadWorker(NpgsqlDataReader reader) => new(
        WorkerId: new WorkerId(reader.GetString(0)),
        Incarnation: reader.GetInt64(1),
        State: (WorkerState)reader.GetInt16(2),
        Role: reader.GetString(3),
        Zone: reader.GetString(4),
        Capabilities: ParseStringList(reader.GetString(5)),
        PluginVersions: ParsePluginVersionList(reader.GetString(6)),
        LastSeenUtc: reader.GetFieldValue<DateTimeOffset>(7),
        TelemetrySequence: reader.GetInt64(8));

    private static string SerializePluginVersions(IReadOnlyList<string> plugins)
    {
        if (plugins is null || plugins.Count == 0)
        {
            return "[]";
        }

        var entries = new List<object>(plugins.Count);
        foreach (var raw in plugins)
        {
            if (string.IsNullOrWhiteSpace(raw))
            {
                continue;
            }

            var atIdx = raw.IndexOf('@', StringComparison.Ordinal);
            if (atIdx > 0 && atIdx < raw.Length - 1)
            {
                var pkgId = raw[..atIdx];
                var rest = raw[(atIdx + 1)..];
                var hashIdx = rest.IndexOf('#', StringComparison.Ordinal);
                if (hashIdx > 0 && hashIdx < rest.Length - 1)
                {
                    entries.Add(new
                    {
                        packageId = pkgId,
                        version = rest[..hashIdx],
                        contentHash = rest[(hashIdx + 1)..],
                    });
                }
                else
                {
                    entries.Add(new
                    {
                        packageId = pkgId,
                        version = rest,
                        contentHash = string.Empty,
                    });
                }
            }
            else
            {
                entries.Add(raw);
            }
        }

        return JsonSerializer.Serialize(entries);
    }

    private static string[] ParsePluginVersionList(string json)
    {
        if (string.IsNullOrWhiteSpace(json) || json == "[]")
        {
            return [];
        }

        try
        {
            using var doc = JsonDocument.Parse(json);
            if (doc.RootElement.ValueKind != JsonValueKind.Array)
            {
                return [];
            }

            var list = new List<string>();
            foreach (var elem in doc.RootElement.EnumerateArray())
            {
                if (elem.ValueKind == JsonValueKind.String)
                {
                    var s = elem.GetString();
                    if (!string.IsNullOrWhiteSpace(s))
                    {
                        list.Add(s);
                    }
                }
                else if (elem.ValueKind == JsonValueKind.Object)
                {
                    var pkg = TryGetStringProp(elem, "packageId", "PackageId");
                    var ver = TryGetStringProp(elem, "version", "Version");
                    var hash = TryGetStringProp(elem, "contentHash", "ContentHash");
                    if (!string.IsNullOrWhiteSpace(pkg) && !string.IsNullOrWhiteSpace(ver))
                    {
                        list.Add(!string.IsNullOrWhiteSpace(hash) ? $"{pkg}@{ver}#{hash}" : $"{pkg}@{ver}");
                    }
                }
            }

            return list.ToArray();
        }
        catch (JsonException)
        {
            return [];
        }
    }

    private static string? TryGetStringProp(JsonElement obj, string camelName, string pascalName)
    {
        if (obj.TryGetProperty(camelName, out var p) && p.ValueKind == JsonValueKind.String)
        {
            return p.GetString();
        }

        if (obj.TryGetProperty(pascalName, out p) && p.ValueKind == JsonValueKind.String)
        {
            return p.GetString();
        }

        return null;
    }

    private static string[] ParseStringList(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return [];
        }

        try
        {
            return JsonSerializer.Deserialize<string[]>(json) ?? [];
        }
        catch (JsonException)
        {
            return [];
        }
    }

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Preserve original failure exception.
        }
    }
}
