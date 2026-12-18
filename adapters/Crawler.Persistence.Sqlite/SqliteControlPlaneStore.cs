using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="IControlPlaneStore"/> using serialized <c>BEGIN IMMEDIATE</c>
/// writes, consistent WAL read snapshots, atomic idempotency claims, keyset cursor pagination,
/// monotonic run-event horizon tracking, and strict tenant isolation (TECHNICAL-SPEC.md §13.1–§13.2).
/// </summary>
public sealed class SqliteControlPlaneStore : IControlPlaneStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a standalone <see cref="SqliteControlPlaneStore"/>.</summary>
    public SqliteControlPlaneStore(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal SqliteControlPlaneStore(
        SqliteConnectionContext sharedContext,
        bool ownsContext,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(sharedContext);
        _context = sharedContext;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Runs SQLite WAL PRAGMAs and V001–V003 schema migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<bool> ProbeHealthAsync(CancellationToken ct = default)
    {
        try
        {
            await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT 1;";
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
    public ValueTask<IdempotencyClaimResult> TryClaimIdempotencyAsync(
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

        var now = _timeProvider.GetUtcNow();
        var nowTicks = now.UtcTicks;
        var staleCutoffTicks = now.Subtract(inProgressClaimTtl ?? TimeSpan.FromSeconds(60)).UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using (var insertCmd = conn.CreateCommand())
                {
                    insertCmd.Transaction = tx;
                    insertCmd.CommandText =
                        """
                        INSERT OR IGNORE INTO runtime_idempotency_key (
                            tenant_id, scope_key, idempotency_key, request_body_sha256,
                            status_code, response_json, completed, created_at_utc, updated_at_utc
                        ) VALUES (
                            @tenantId, @scopeKey, @idemKey, @bodyHash,
                            0, NULL, 0, @now, @now
                        );
                        """;
                    insertCmd.Parameters.AddWithValue("@tenantId", tenantId);
                    insertCmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                    insertCmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                    insertCmd.Parameters.AddWithValue("@bodyHash", requestBodySha256);
                    insertCmd.Parameters.AddWithValue("@now", nowTicks);

                    var inserted = await insertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    if (inserted == 1)
                    {
                        return new IdempotencyClaimResult(IdempotencyClaimOutcome.Claimed);
                    }
                }

                IdempotencyEntry existing;
                await using (var readCmd = conn.CreateCommand())
                {
                    readCmd.Transaction = tx;
                    readCmd.CommandText =
                        """
                        SELECT tenant_id, scope_key, idempotency_key, request_body_sha256,
                               status_code, response_json, completed, created_at_utc, updated_at_utc
                        FROM runtime_idempotency_key
                        WHERE tenant_id = @tenantId
                          AND scope_key = @scopeKey
                          AND idempotency_key = @idemKey;
                        """;
                    readCmd.Parameters.AddWithValue("@tenantId", tenantId);
                    readCmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                    readCmd.Parameters.AddWithValue("@idemKey", idempotencyKey);

                    await using var reader = await readCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (!await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        return new IdempotencyClaimResult(IdempotencyClaimOutcome.InProgress);
                    }

                    existing = new IdempotencyEntry(
                        reader.GetString(0),
                        reader.GetString(1),
                        reader.GetString(2),
                        reader.GetString(3),
                        reader.GetInt32(4),
                        reader.IsDBNull(5) ? null : reader.GetString(5),
                        reader.GetInt32(6) != 0,
                        new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero),
                        new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero));
                }

                // Atomically reclaim an abandoned incomplete claim past TTL under BEGIN IMMEDIATE (WP09-06).
                if (!existing.Completed && existing.UpdatedAtUtc.UtcTicks <= staleCutoffTicks)
                {
                    await using var reclaimCmd = conn.CreateCommand();
                    reclaimCmd.Transaction = tx;
                    reclaimCmd.CommandText =
                        """
                        UPDATE runtime_idempotency_key
                        SET request_body_sha256 = @bodyHash,
                            status_code = 0,
                            response_json = NULL,
                            completed = 0,
                            created_at_utc = @now,
                            updated_at_utc = @now
                        WHERE tenant_id = @tenantId
                          AND scope_key = @scopeKey
                          AND idempotency_key = @idemKey
                          AND completed = 0;
                        """;
                    reclaimCmd.Parameters.AddWithValue("@bodyHash", requestBodySha256);
                    reclaimCmd.Parameters.AddWithValue("@now", nowTicks);
                    reclaimCmd.Parameters.AddWithValue("@tenantId", tenantId);
                    reclaimCmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                    reclaimCmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                    await reclaimCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    return new IdempotencyClaimResult(IdempotencyClaimOutcome.Claimed);
                }

                if (!string.Equals(existing.RequestBodySha256, requestBodySha256, StringComparison.OrdinalIgnoreCase))
                {
                    return new IdempotencyClaimResult(IdempotencyClaimOutcome.Conflict, existing);
                }

                return existing.Completed
                    ? new IdempotencyClaimResult(IdempotencyClaimOutcome.Replay, existing)
                    : new IdempotencyClaimResult(IdempotencyClaimOutcome.InProgress, existing);
            },
            ct);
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
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);
        ArgumentNullException.ThrowIfNull(responseJson);

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE runtime_idempotency_key
                    SET status_code = @statusCode,
                        response_json = @responseJson,
                        completed = 1,
                        updated_at_utc = @now
                    WHERE tenant_id = @tenantId
                      AND scope_key = @scopeKey
                      AND idempotency_key = @idemKey;
                    """;
                cmd.Parameters.AddWithValue("@statusCode", statusCode);
                cmd.Parameters.AddWithValue("@responseJson", responseJson);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@tenantId", tenantId);
                cmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask ReleaseFailedIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    DELETE FROM runtime_idempotency_key
                    WHERE tenant_id = @tenantId
                      AND scope_key = @scopeKey
                      AND idempotency_key = @idemKey
                      AND completed = 0;
                    """;
                cmd.Parameters.AddWithValue("@tenantId", tenantId);
                cmd.Parameters.AddWithValue("@scopeKey", scopeKey);
                cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask SaveInvocationLinkAsync(InvocationLink link, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(link);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT OR IGNORE INTO runtime_invocation (
                        invocation_id, run_id, root_task_id, spider_id, operation_id,
                        state, result_payload_utf8, error_summary, created_at_utc, completed_at_utc,
                        tenant_id, spider_version, package_content_hash, business_key
                    ) VALUES (
                        @invId, @runId, @taskId, @spiderId, @opName,
                        0, @emptyPayload, NULL, @createdAt, NULL,
                        @tenantId, @spiderVer, @pkgHash, @bkey
                    );
                    """;
                cmd.Parameters.AddWithValue("@invId", link.InvocationId.Value);
                cmd.Parameters.AddWithValue("@runId", link.RunId.Value);
                cmd.Parameters.AddWithValue("@taskId", link.TaskId.Value);
                cmd.Parameters.AddWithValue("@spiderId", link.SpiderId.Value);
                cmd.Parameters.AddWithValue("@opName", link.OperationName);
                cmd.Parameters.AddWithValue("@emptyPayload", Array.Empty<byte>());
                cmd.Parameters.AddWithValue("@createdAt", link.CreatedAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@tenantId", link.TenantId.Value);
                cmd.Parameters.AddWithValue("@spiderVer", link.SpiderVersion);
                cmd.Parameters.AddWithValue("@pkgHash", link.PackageContentHash);
                cmd.Parameters.AddWithValue("@bkey", link.BusinessKey is not null ? link.BusinessKey : DBNull.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<InvocationLink?> GetInvocationLinkAsync(InvocationId invocationId, CancellationToken ct = default)
    {
        if (!invocationId.IsValid)
        {
            throw new ArgumentException("InvocationId must be initialized.", nameof(invocationId));
        }

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT i.invocation_id,
                   CASE WHEN i.tenant_id = '' THEN r.tenant_id ELSE i.tenant_id END AS tenant_id,
                   i.spider_id,
                   CASE WHEN i.spider_version = '' THEN r.package_version ELSE i.spider_version END AS spider_version,
                   CASE WHEN i.package_content_hash = '' THEN r.package_content_hash ELSE i.package_content_hash END AS package_content_hash,
                   i.operation_id,
                   i.run_id,
                   i.root_task_id,
                   i.business_key,
                   i.created_at_utc
            FROM runtime_invocation i
            INNER JOIN runtime_run r ON r.run_id = i.run_id
            WHERE i.invocation_id = @invId;
            """;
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
            new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero));
    }

    /// <inheritdoc />
    public ValueTask SaveControlOperationAsync(ControlOperationRecord operation, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(operation);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO runtime_control_operation (
                        operation_id, tenant_id, kind, target_id, state,
                        expected_revision, applied_revision, summary,
                        created_at_utc, updated_at_utc, completed_at_utc
                    ) VALUES (
                        @opId, @tenantId, @kind, @targetId, @state,
                        @expRev, @appRev, @summary,
                        @createdAt, @updatedAt, @completedAt
                    );
                    """;
                cmd.Parameters.AddWithValue("@opId", operation.OperationId);
                cmd.Parameters.AddWithValue("@tenantId", operation.TenantId.Value);
                cmd.Parameters.AddWithValue("@kind", operation.Kind);
                cmd.Parameters.AddWithValue("@targetId", operation.TargetId);
                cmd.Parameters.AddWithValue("@state", (int)operation.State);
                cmd.Parameters.AddWithValue("@expRev", operation.ExpectedRevision.HasValue ? operation.ExpectedRevision.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@appRev", operation.AppliedRevision.HasValue ? operation.AppliedRevision.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@summary", operation.Summary is not null ? operation.Summary : DBNull.Value);
                cmd.Parameters.AddWithValue("@createdAt", operation.CreatedAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@updatedAt", operation.UpdatedAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@completedAt", operation.CompletedAtUtc.HasValue ? operation.CompletedAtUtc.Value.UtcTicks : DBNull.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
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
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE runtime_control_operation
                    SET state = @state,
                        applied_revision = COALESCE(@appRev, applied_revision),
                        summary = COALESCE(@summary, summary),
                        updated_at_utc = @now,
                        completed_at_utc = COALESCE(@completedAt, completed_at_utc)
                    WHERE operation_id = @opId;
                    """;
                cmd.Parameters.AddWithValue("@opId", operationId);
                cmd.Parameters.AddWithValue("@state", (int)state);
                cmd.Parameters.AddWithValue("@appRev", appliedRevision.HasValue ? appliedRevision.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@summary", summary is not null ? summary : DBNull.Value);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@completedAt", completedAtUtc.HasValue ? completedAtUtc.Value.UtcTicks : DBNull.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT operation_id, tenant_id, kind, target_id, state,
                   expected_revision, applied_revision, summary,
                   created_at_utc, updated_at_utc, completed_at_utc
            FROM runtime_control_operation
            WHERE operation_id = @opId;
            """;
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
            (ControlOperationState)reader.GetInt32(4),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetInt64(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
            new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
            reader.IsDBNull(10) ? null : new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero));
    }

    /// <inheritdoc />
    public async ValueTask<RunView?> GetRunViewAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id,
                   package_version, package_content_hash, package_schema_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at_utc, started_at_utc, completed_at_utc, updated_at_utc
            FROM runtime_run
            WHERE run_id = @runId;
            """;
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id,
                   package_version, package_content_hash, package_schema_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at_utc, started_at_utc, completed_at_utc, updated_at_utc
            FROM runtime_run
            WHERE state IN (1, 2)
              AND (@afterRunId IS NULL OR run_id > @afterRunId)
            ORDER BY run_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@afterRunId", string.IsNullOrWhiteSpace(afterRunId) ? DBNull.Value : afterRunId);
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT t.task_id, t.run_id, r.tenant_id, t.partition_id, r.spider_id, r.package_version,
                   t.task_kind, t.operation_name, t.handler_name, t.source_id, t.business_key,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7 ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until_utc, t.available_at_utc,
                   t.attempt_count, t.max_attempts, t.parent_task_id, t.created_at_utc, t.updated_at_utc, t.spec_json
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE t.task_id = @taskId;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadTaskView(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<PagedResult<TaskView>> QueryTasksAsync(ControlTaskQueryFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var limit = Math.Clamp(filter.Limit, 1, 1000);

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT t.task_id, t.run_id, r.tenant_id, t.partition_id, r.spider_id, r.package_version,
                   t.task_kind, t.operation_name, t.handler_name, t.source_id, t.business_key,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7 ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until_utc, t.available_at_utc,
                   t.attempt_count, t.max_attempts, t.parent_task_id, t.created_at_utc, t.updated_at_utc, t.spec_json
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE (@tenantId IS NULL OR r.tenant_id = @tenantId)
              AND (@runId IS NULL OR t.run_id = @runId)
              AND (@bkey IS NULL OR t.business_key = @bkey)
              AND (@sourceId IS NULL OR t.source_id = @sourceId)
              AND (@opName IS NULL OR t.operation_name = @opName)
              AND (@state IS NULL OR (CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7 ELSE t.state END) = @state)
              AND (@afterId IS NULL OR t.task_id > @afterId)
            ORDER BY t.task_id ASC
            LIMIT @limitPlusOne;
            """;
        cmd.Parameters.AddWithValue("@tenantId", filter.TenantId is { IsValid: true } tid ? tid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@runId", filter.RunId is { IsValid: true } rid ? rid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@bkey", string.IsNullOrWhiteSpace(filter.BusinessKey) ? DBNull.Value : filter.BusinessKey);
        cmd.Parameters.AddWithValue("@sourceId", string.IsNullOrWhiteSpace(filter.SourceId) ? DBNull.Value : filter.SourceId);
        cmd.Parameters.AddWithValue("@opName", string.IsNullOrWhiteSpace(filter.OperationName) ? DBNull.Value : filter.OperationName);
        cmd.Parameters.AddWithValue("@state", filter.State.HasValue ? (int)filter.State.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@afterId", filter.AfterTaskId is { IsValid: true } aid ? aid.Value : DBNull.Value);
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT task_id, lease_epoch, run_id, worker_id, resulting_state,
                   error_category, error_summary, started_at_utc, completed_at_utc
            FROM runtime_attempt
            WHERE task_id = @taskId
            ORDER BY lease_epoch ASC;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        var list = new List<TaskAttemptView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var started = new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero);
            var completed = reader.IsDBNull(8) ? (DateTimeOffset?)null : new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero);
            double? durationMs = completed.HasValue ? Math.Max(0, (completed.Value - started).TotalMilliseconds) : null;

            list.Add(new TaskAttemptView(
                new GlobalTaskId(reader.GetInt64(0)),
                reader.GetInt64(1),
                new RunId(reader.GetString(2)),
                new WorkerId(reader.GetString(3)),
                (TaskState)reader.GetInt32(4),
                (ErrorCategory)reader.GetInt32(5),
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT res.result_seq, res.run_id, res.task_id, r.tenant_id, t.source_id, t.operation_name,
                   COALESCE(res.business_key, t.business_key) AS business_key, r.package_version,
                   res.schema_name, res.schema_version, res.payload_utf8, res.content_hash, res.created_at_utc
            FROM runtime_result res
            INNER JOIN runtime_run r ON r.run_id = res.run_id
            INNER JOIN runtime_task t ON t.task_id = res.task_id
            WHERE (@tenantId IS NULL OR r.tenant_id = @tenantId)
              AND (@runId IS NULL OR res.run_id = @runId)
              AND (@taskId IS NULL OR res.task_id = @taskId)
              AND (@bkey IS NULL OR COALESCE(res.business_key, t.business_key) = @bkey)
              AND (@sourceId IS NULL OR t.source_id = @sourceId)
              AND (@opName IS NULL OR t.operation_name = @opName)
              AND (@afterSeq IS NULL OR res.result_seq > @afterSeq)
            ORDER BY res.result_seq ASC
            LIMIT @limitPlusOne;
            """;
        cmd.Parameters.AddWithValue("@tenantId", filter.TenantId is { IsValid: true } tid ? tid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@runId", filter.RunId is { IsValid: true } rid ? rid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@taskId", filter.TaskId is { IsValid: true } taskId ? taskId.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@bkey", string.IsNullOrWhiteSpace(filter.BusinessKey) ? DBNull.Value : filter.BusinessKey);
        cmd.Parameters.AddWithValue("@sourceId", string.IsNullOrWhiteSpace(filter.SourceId) ? DBNull.Value : filter.SourceId);
        cmd.Parameters.AddWithValue("@opName", string.IsNullOrWhiteSpace(filter.OperationName) ? DBNull.Value : filter.OperationName);
        cmd.Parameters.AddWithValue("@afterSeq", filter.AfterSequence.HasValue ? filter.AfterSequence.Value : DBNull.Value);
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT res.result_seq, res.run_id, res.task_id, r.tenant_id, t.source_id, t.operation_name,
                   COALESCE(res.business_key, t.business_key) AS business_key, r.package_version,
                   res.schema_name, res.schema_version, res.payload_utf8, res.content_hash, res.created_at_utc
            FROM runtime_result res
            INNER JOIN runtime_run r ON r.run_id = res.run_id
            INNER JOIN runtime_task t ON t.task_id = res.task_id
            WHERE res.result_seq = @seq;
            """;
        cmd.Parameters.AddWithValue("@seq", resultSequence);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadControlResult(reader) : null;
    }

    /// <inheritdoc />
    public ValueTask<RunEventRecord> AppendRunEventAsync(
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

        var now = _timeProvider.GetUtcNow();
        var nowTicks = now.UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                long seq;
                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        INSERT INTO events_run_event (run_id, tenant_id, event_type, payload_json, occurred_at_utc)
                        VALUES (@runId, @tenantId, @eventType, @payloadJson, @now);
                        SELECT last_insert_rowid();
                        """;
                    cmd.Parameters.AddWithValue("@runId", runId.Value);
                    cmd.Parameters.AddWithValue("@tenantId", tenantId.Value);
                    cmd.Parameters.AddWithValue("@eventType", eventType);
                    cmd.Parameters.AddWithValue("@payloadJson", payloadJson);
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    seq = Convert.ToInt64(await cmd.ExecuteScalarAsync(token).ConfigureAwait(false), CultureInfo.InvariantCulture);
                }

                await using (var horizonCmd = conn.CreateCommand())
                {
                    horizonCmd.Transaction = tx;
                    horizonCmd.CommandText =
                        """
                        INSERT INTO events_run_event_horizon (run_id, min_retained_seq, latest_seq, updated_at_utc)
                        VALUES (@runId, @seq, @seq, @now)
                        ON CONFLICT (run_id) DO UPDATE
                        SET latest_seq = MAX(events_run_event_horizon.latest_seq, excluded.latest_seq),
                            updated_at_utc = @now;
                        """;
                    horizonCmd.Parameters.AddWithValue("@runId", runId.Value);
                    horizonCmd.Parameters.AddWithValue("@seq", seq);
                    horizonCmd.Parameters.AddWithValue("@now", nowTicks);
                    await horizonCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return new RunEventRecord(seq, runId, tenantId, eventType, payloadJson, now);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RunEventPage> QueryRunEventsAsync(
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

        return _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                long? minRetainedSeq = null;
                long latestSeq = 0;

                await using (var horizonCmd = conn.CreateCommand())
                {
                    horizonCmd.Transaction = tx;
                    horizonCmd.CommandText =
                        """
                        SELECT min_retained_seq, latest_seq
                        FROM events_run_event_horizon
                        WHERE run_id = @runId;
                        """;
                    horizonCmd.Parameters.AddWithValue("@runId", runId.Value);
                    await using var reader = await horizonCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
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
                    await using var queryCmd = conn.CreateCommand();
                    queryCmd.Transaction = tx;
                    queryCmd.CommandText =
                        """
                        SELECT event_seq, run_id, tenant_id, event_type, payload_json, occurred_at_utc
                        FROM events_run_event
                        WHERE run_id = @runId
                          AND event_seq > @afterSeq
                        ORDER BY event_seq ASC
                        LIMIT @limit;
                        """;
                    queryCmd.Parameters.AddWithValue("@runId", runId.Value);
                    queryCmd.Parameters.AddWithValue("@afterSeq", afterEventSeq);
                    queryCmd.Parameters.AddWithValue("@limit", effectiveLimit);

                    await using var reader = await queryCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        events.Add(new RunEventRecord(
                            reader.GetInt64(0),
                            new RunId(reader.GetString(1)),
                            new TenantId(reader.GetString(2)),
                            reader.GetString(3),
                            reader.GetString(4),
                            new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero)));
                    }
                }

                return new RunEventPage(events, minRetainedSeq, latestSeq, resyncRequired);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<int> PruneRunEventsBeforeAsync(RunId runId, long keepFromEventSeq, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keepFromEventSeq);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                int deleted;
                await using (var delCmd = conn.CreateCommand())
                {
                    delCmd.Transaction = tx;
                    delCmd.CommandText =
                        """
                        DELETE FROM events_run_event
                        WHERE run_id = @runId
                          AND event_seq < @keepFrom;
                        """;
                    delCmd.Parameters.AddWithValue("@runId", runId.Value);
                    delCmd.Parameters.AddWithValue("@keepFrom", keepFromEventSeq);
                    deleted = await delCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using (var updCmd = conn.CreateCommand())
                {
                    updCmd.Transaction = tx;
                    updCmd.CommandText =
                        """
                        INSERT INTO events_run_event_horizon (run_id, min_retained_seq, latest_seq, updated_at_utc)
                        VALUES (@runId, @keepFrom, @keepFrom - 1, @now)
                        ON CONFLICT (run_id) DO UPDATE
                        SET min_retained_seq = MAX(events_run_event_horizon.min_retained_seq, excluded.min_retained_seq),
                            updated_at_utc = @now;
                        """;
                    updCmd.Parameters.AddWithValue("@runId", runId.Value);
                    updCmd.Parameters.AddWithValue("@keepFrom", keepFromEventSeq);
                    updCmd.Parameters.AddWithValue("@now", nowTicks);
                    await updCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return deleted;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<SubscriptionRecord> CreateSubscriptionAsync(SubscriptionRecord subscription, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);

        var filterJson = JsonSerializer.Serialize(subscription.EventTypes);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO events_subscription (
                        subscription_id, tenant_id, target_kind, endpoint_ref, filter_json,
                        secret_ref, enabled, created_at_utc, updated_at_utc
                    ) VALUES (
                        @subId, @tenantId, @kind, @target, @filterJson,
                        @secretRef, @enabled, @createdAt, @now
                    );
                    """;
                cmd.Parameters.AddWithValue("@subId", subscription.SubscriptionId);
                cmd.Parameters.AddWithValue("@tenantId", subscription.TenantId.Value);
                cmd.Parameters.AddWithValue("@kind", (int)subscription.TargetKind);
                cmd.Parameters.AddWithValue("@target", subscription.TargetAddress);
                cmd.Parameters.AddWithValue("@filterJson", filterJson);
                cmd.Parameters.AddWithValue("@secretRef", subscription.SecretRef is not null ? subscription.SecretRef : DBNull.Value);
                cmd.Parameters.AddWithValue("@enabled", subscription.Enabled ? 1 : 0);
                cmd.Parameters.AddWithValue("@createdAt", subscription.CreatedAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return subscription;
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<SubscriptionRecord?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT subscription_id, tenant_id, target_kind, endpoint_ref, filter_json,
                   secret_ref, enabled, created_at_utc
            FROM events_subscription
            WHERE subscription_id = @subId;
            """;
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
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT subscription_id, tenant_id, target_kind, endpoint_ref, filter_json,
                   secret_ref, enabled, created_at_utc
            FROM events_subscription
            WHERE (@tenantId IS NULL OR tenant_id = @tenantId)
              AND (@enabledOnly = 0 OR enabled = 1)
            ORDER BY created_at_utc ASC, subscription_id ASC;
            """;
        cmd.Parameters.AddWithValue("@tenantId", tenantId is { IsValid: true } tid ? tid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@enabledOnly", enabledOnly ? 1 : 0);

        var rows = new List<SubscriptionRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadSubscription(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public ValueTask<SubscriptionDeliveryRecord> RecordDeliveryAsync(
        SubscriptionDeliveryRecord delivery,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(delivery);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO events_subscription_delivery (
                        delivery_id, subscription_id, tenant_id, event_seq, event_type, payload_json,
                        attempt_count, status, last_status_code, last_error, next_attempt_at_utc, created_at_utc, delivered_at_utc
                    ) VALUES (
                        @delId, @subId, @tenantId, @eventSeq, @eventType, @payloadJson,
                        @attempts, @status, @code, @lastErr, @nextAttemptAt, @createdAt, @deliveredAt
                    )
                    ON CONFLICT (delivery_id) DO UPDATE
                    SET attempt_count = excluded.attempt_count,
                        status = excluded.status,
                        last_status_code = excluded.last_status_code,
                        last_error = excluded.last_error,
                        next_attempt_at_utc = excluded.next_attempt_at_utc,
                        delivered_at_utc = excluded.delivered_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@delId", delivery.DeliveryId);
                cmd.Parameters.AddWithValue("@subId", delivery.SubscriptionId);
                cmd.Parameters.AddWithValue("@tenantId", delivery.TenantId.Value);
                cmd.Parameters.AddWithValue("@eventSeq", delivery.EventSeq);
                cmd.Parameters.AddWithValue("@eventType", delivery.EventType ?? string.Empty);
                cmd.Parameters.AddWithValue("@payloadJson", delivery.PayloadJson ?? "{}");
                cmd.Parameters.AddWithValue("@attempts", delivery.AttemptCount);
                cmd.Parameters.AddWithValue("@status", (int)delivery.Status);
                cmd.Parameters.AddWithValue("@code", delivery.LastStatusCode.HasValue ? delivery.LastStatusCode.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@lastErr", delivery.LastError is not null ? delivery.LastError : DBNull.Value);
                cmd.Parameters.AddWithValue("@nextAttemptAt", (delivery.NextAttemptAtUtc ?? delivery.CreatedAtUtc).UtcTicks);
                cmd.Parameters.AddWithValue("@createdAt", delivery.CreatedAtUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@deliveredAt", delivery.DeliveredAtUtc.HasValue ? delivery.DeliveredAtUtc.Value.UtcTicks : DBNull.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return delivery;
            },
            ct);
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT delivery_id, subscription_id, tenant_id, event_seq, attempt_count,
                   status, last_status_code, last_error, created_at_utc, delivered_at_utc,
                   event_type, payload_json, next_attempt_at_utc
            FROM events_subscription_delivery
            WHERE subscription_id = @subId
              AND (@afterId IS NULL OR delivery_id > @afterId)
            ORDER BY delivery_id ASC
            LIMIT @limitPlusOne;
            """;
        cmd.Parameters.AddWithValue("@subId", subscriptionId);
        cmd.Parameters.AddWithValue("@afterId", string.IsNullOrWhiteSpace(afterDeliveryId) ? DBNull.Value : afterDeliveryId);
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
    public ValueTask<IReadOnlyList<SubscriptionDeliveryRecord>> ClaimDueWebhookDeliveriesAsync(
        DateTimeOffset nowUtc,
        TimeSpan claimLease,
        int limit = 64,
        CancellationToken ct = default)
    {
        var effectiveLimit = Math.Clamp(limit, 1, 500);
        var effectiveLease = claimLease > TimeSpan.Zero ? claimLease : TimeSpan.FromSeconds(30);
        var leaseUntil = nowUtc.Add(effectiveLease);

        return _context.ExecuteWriteAsync<IReadOnlyList<SubscriptionDeliveryRecord>>(
            async (conn, tx, token) =>
            {
                var claimed = new List<SubscriptionDeliveryRecord>();
                await using (var selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText =
                        """
                        SELECT d.delivery_id, d.subscription_id, d.tenant_id, d.event_seq, d.attempt_count,
                               d.status, d.last_status_code, d.last_error, d.created_at_utc, d.delivered_at_utc,
                               d.event_type, d.payload_json, d.next_attempt_at_utc
                        FROM events_subscription_delivery d
                        INNER JOIN events_subscription s ON s.subscription_id = d.subscription_id
                        WHERE s.target_kind = 0
                          AND s.enabled = 1
                          AND d.status IN (0, 2)
                          AND d.next_attempt_at_utc <= @now
                        ORDER BY d.next_attempt_at_utc ASC, d.delivery_id ASC
                        LIMIT @lim;
                        """;
                    selectCmd.Parameters.AddWithValue("@now", nowUtc.UtcTicks);
                    selectCmd.Parameters.AddWithValue("@lim", effectiveLimit);

                    await using var reader = await selectCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        claimed.Add(ReadDeliveryRow(reader) with { NextAttemptAtUtc = leaseUntil });
                    }
                }

                if (claimed.Count > 0)
                {
                    await using var updCmd = conn.CreateCommand();
                    updCmd.Transaction = tx;
                    updCmd.CommandText =
                        """
                        UPDATE events_subscription_delivery
                        SET next_attempt_at_utc = @leaseUntil
                        WHERE delivery_id = @delId;
                        """;
                    var leaseParam = updCmd.Parameters.Add("@leaseUntil", SqliteType.Integer);
                    var idParam = updCmd.Parameters.Add("@delId", SqliteType.Text);
                    leaseParam.Value = leaseUntil.UtcTicks;

                    foreach (var row in claimed)
                    {
                        idParam.Value = row.DeliveryId;
                        await updCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }
                }

                return claimed;
            },
            ct);
    }

    private static SubscriptionDeliveryRecord ReadDeliveryRow(SqliteDataReader reader) => new(
        reader.GetString(0),
        reader.GetString(1),
        new TenantId(reader.GetString(2)),
        reader.GetInt64(3),
        reader.GetInt32(4),
        (SubscriptionDeliveryStatus)reader.GetInt32(5),
        reader.IsDBNull(6) ? null : reader.GetInt32(6),
        reader.IsDBNull(7) ? null : reader.GetString(7),
        new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
        reader.IsDBNull(9) ? null : new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
        reader.IsDBNull(10) ? null : reader.GetString(10),
        reader.IsDBNull(11) ? null : reader.GetString(11),
        reader.IsDBNull(12) ? null : new DateTimeOffset(reader.GetInt64(12), TimeSpan.Zero));

    /// <inheritdoc />
    public ValueTask UpsertWorkerNodeAsync(WorkerNodeView worker, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(worker);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO cluster_worker (
                        worker_id, incarnation, zone, capabilities_json, plugin_versions_json,
                        capacity_json, state, last_seen_utc, telemetry_seq, role
                    ) VALUES (
                        @workerId, @incarnation, @zone, @caps, @plugins,
                        '{}', @state, @lastSeen, @seq, @role
                    )
                    ON CONFLICT (worker_id) DO UPDATE
                    SET incarnation = MAX(cluster_worker.incarnation, excluded.incarnation),
                        zone = excluded.zone,
                        capabilities_json = excluded.capabilities_json,
                        plugin_versions_json = excluded.plugin_versions_json,
                        state = excluded.state,
                        last_seen_utc = excluded.last_seen_utc,
                        telemetry_seq = MAX(cluster_worker.telemetry_seq, excluded.telemetry_seq),
                        role = excluded.role;
                    """;
                cmd.Parameters.AddWithValue("@workerId", worker.WorkerId.Value);
                cmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                cmd.Parameters.AddWithValue("@zone", worker.Zone);
                cmd.Parameters.AddWithValue("@caps", JsonSerializer.Serialize(worker.Capabilities));
                cmd.Parameters.AddWithValue("@plugins", SerializePluginVersions(worker.PluginVersions));
                cmd.Parameters.AddWithValue("@state", (int)worker.State);
                cmd.Parameters.AddWithValue("@lastSeen", worker.LastSeenUtc.UtcTicks);
                cmd.Parameters.AddWithValue("@seq", worker.TelemetrySequence);
                cmd.Parameters.AddWithValue("@role", worker.Role);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeView?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT worker_id, incarnation, state, role, zone, capabilities_json,
                   plugin_versions_json, last_seen_utc, telemetry_seq
            FROM cluster_worker
            WHERE worker_id = @workerId;
            """;
        cmd.Parameters.AddWithValue("@workerId", workerId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadWorker(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkerNodeView>> ListWorkersAsync(CancellationToken ct = default)
    {
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT worker_id, incarnation, state, role, zone, capabilities_json,
                   plugin_versions_json, last_seen_utc, telemetry_seq
            FROM cluster_worker
            ORDER BY worker_id ASC;
            """;

        var rows = new List<WorkerNodeView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadWorker(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public ValueTask<WorkerNodeView?> SetWorkerStateAsync(WorkerId workerId, WorkerState state, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using (var updCmd = conn.CreateCommand())
                {
                    updCmd.Transaction = tx;
                    updCmd.CommandText =
                        """
                        UPDATE cluster_worker
                        SET state = @state,
                            last_seen_utc = @now
                        WHERE worker_id = @workerId;
                        """;
                    updCmd.Parameters.AddWithValue("@state", (int)state);
                    updCmd.Parameters.AddWithValue("@now", nowTicks);
                    updCmd.Parameters.AddWithValue("@workerId", workerId.Value);
                    var updated = await updCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    if (updated == 0)
                    {
                        return (WorkerNodeView?)null;
                    }
                }

                await using var readCmd = conn.CreateCommand();
                readCmd.Transaction = tx;
                readCmd.CommandText =
                    """
                    SELECT worker_id, incarnation, state, role, zone, capabilities_json,
                           plugin_versions_json, last_seen_utc, telemetry_seq
                    FROM cluster_worker
                    WHERE worker_id = @workerId;
                    """;
                readCmd.Parameters.AddWithValue("@workerId", workerId.Value);

                await using var reader = await readCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadWorker(reader) : null;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask UpsertPartitionOwnershipAsync(PartitionOwnershipView partition, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(partition);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO cluster_partition (
                        partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until_utc, phase, status, updated_at_utc
                    ) VALUES (
                        @partId, @routeVer, @shardId, @ownerId, @ownerEpoch, @leaseUntil, @phase, @status, @now
                    )
                    ON CONFLICT (partition_id) DO UPDATE
                    SET route_version = excluded.route_version,
                        shard_id = excluded.shard_id,
                        owner_id = excluded.owner_id,
                        owner_epoch = excluded.owner_epoch,
                        lease_until_utc = excluded.lease_until_utc,
                        phase = excluded.phase,
                        status = excluded.status,
                        updated_at_utc = excluded.updated_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@partId", partition.PartitionId.Value);
                cmd.Parameters.AddWithValue("@routeVer", partition.RouteVersion);
                cmd.Parameters.AddWithValue("@shardId", partition.ShardId.Value);
                cmd.Parameters.AddWithValue("@ownerId", partition.OwnerId is { IsValid: true } oid ? oid.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@ownerEpoch", partition.OwnerEpoch);
                cmd.Parameters.AddWithValue("@leaseUntil", partition.LeaseUntilUtc.HasValue ? partition.LeaseUntilUtc.Value.UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@phase", (int)partition.Phase);
                cmd.Parameters.AddWithValue("@status", partition.Phase.ToString());
                cmd.Parameters.AddWithValue("@now", nowTicks);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PartitionOwnershipView>> ListPartitionsAsync(CancellationToken ct = default)
    {
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until_utc, phase
            FROM cluster_partition
            ORDER BY partition_id ASC;
            """;

        var rows = new List<PartitionOwnershipView>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new PartitionOwnershipView(
                new PartitionId(reader.GetInt32(0)),
                new ShardId(reader.GetString(1)),
                reader.GetInt64(2),
                reader.IsDBNull(3) ? null : new WorkerId(reader.GetString(3)),
                reader.GetInt64(4),
                reader.IsDBNull(5) ? null : new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
                (RebalancePhase)reader.GetInt32(6)));
        }

        return rows;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }

    private static RunView ReadRunView(SqliteDataReader reader) => new(
        RunId: new RunId(reader.GetString(0)),
        TenantId: new TenantId(reader.GetString(1)),
        SolutionId: new SolutionId(reader.GetString(2)),
        SpiderId: new SpiderId(reader.GetString(3)),
        PackageId: reader.GetString(4),
        SpiderVersion: reader.GetString(5),
        PackageContentHash: reader.GetString(6),
        PackageSchemaHash: reader.GetString(7),
        State: (RunState)reader.GetInt32(8),
        PauseMode: reader.IsDBNull(9) ? null : (PauseMode)reader.GetInt32(9),
        Revision: new PolicyRevision(reader.GetInt64(10)),
        IsContinuous: reader.GetInt32(11) != 0,
        CreatedAtUtc: new DateTimeOffset(reader.GetInt64(12), TimeSpan.Zero),
        StartedAtUtc: reader.IsDBNull(13) ? null : new DateTimeOffset(reader.GetInt64(13), TimeSpan.Zero),
        CompletedAtUtc: reader.IsDBNull(14) ? null : new DateTimeOffset(reader.GetInt64(14), TimeSpan.Zero),
        UpdatedAtUtc: new DateTimeOffset(reader.GetInt64(15), TimeSpan.Zero));

    private static TaskView ReadTaskView(SqliteDataReader reader)
    {
        var opName = reader.IsDBNull(7) ? null : reader.GetString(7);
        var handlerName = reader.IsDBNull(8) ? null : reader.GetString(8);

        if (opName is null && handlerName is null && !reader.IsDBNull(21))
        {
            var spec = SqliteTaskSerialization.DeserializeSpec((byte[])reader.GetValue(21));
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
            TaskKind: (TaskKind)reader.GetInt32(6),
            OperationName: opName,
            HandlerName: handlerName,
            SourceId: reader.GetString(9),
            BusinessKey: reader.IsDBNull(10) ? null : reader.GetString(10),
            State: (TaskState)reader.GetInt32(11),
            LeaseEpoch: reader.GetInt64(12),
            LeaseOwner: reader.IsDBNull(13) ? null : new WorkerId(reader.GetString(13)),
            LeaseUntilUtc: reader.IsDBNull(14) ? null : new DateTimeOffset(reader.GetInt64(14), TimeSpan.Zero),
            AvailableAtUtc: new DateTimeOffset(reader.GetInt64(15), TimeSpan.Zero),
            AttemptCount: reader.GetInt32(16),
            MaxAttempts: reader.GetInt32(17),
            ParentTaskId: reader.IsDBNull(18) ? null : new GlobalTaskId(reader.GetInt64(18)),
            CreatedAtUtc: new DateTimeOffset(reader.GetInt64(19), TimeSpan.Zero),
            UpdatedAtUtc: new DateTimeOffset(reader.GetInt64(20), TimeSpan.Zero));
    }

    private static ControlResultRecord ReadControlResult(SqliteDataReader reader)
    {
        var seq = reader.GetInt64(0);
        var schemaName = reader.GetString(8);
        var schemaVersion = reader.GetInt32(9);
        var payloadBytes = (byte[])reader.GetValue(10);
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
            CreatedAtUtc: new DateTimeOffset(reader.GetInt64(12), TimeSpan.Zero));
    }

    private static SubscriptionRecord ReadSubscription(SqliteDataReader reader)
    {
        var filterJson = reader.GetString(4);
        var eventTypes = ParseStringList(filterJson);

        return new SubscriptionRecord(
            SubscriptionId: reader.GetString(0),
            TenantId: new TenantId(reader.GetString(1)),
            TargetKind: (SubscriptionTargetKind)reader.GetInt32(2),
            TargetAddress: reader.GetString(3),
            EventTypes: eventTypes,
            SecretRef: reader.IsDBNull(5) ? null : reader.GetString(5),
            Enabled: reader.GetInt32(6) != 0,
            CreatedAtUtc: new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero));
    }

    private static WorkerNodeView ReadWorker(SqliteDataReader reader) => new(
        WorkerId: new WorkerId(reader.GetString(0)),
        Incarnation: reader.GetInt64(1),
        State: (WorkerState)reader.GetInt32(2),
        Role: reader.GetString(3),
        Zone: reader.GetString(4),
        Capabilities: ParseStringList(reader.GetString(5)),
        PluginVersions: ParsePluginVersionList(reader.GetString(6)),
        LastSeenUtc: new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero),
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
}
