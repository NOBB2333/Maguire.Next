using System.Data;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL L2 implementation of <see cref="IFrontierStore"/> using parameterized Npgsql SQL,
/// set-based <c>unnest</c> advisory locking and bucket probing, <see cref="NpgsqlBatch"/> pipelining,
/// real binary <c>COPY ... FROM STDIN (FORMAT BINARY)</c> bulk staging,
/// <c>FOR SHARE</c>/<c>FOR UPDATE SKIP LOCKED</c> linearization, PostgreSQL <c>clock_timestamp()</c> lease authority,
/// and deadlock-free exact collision-safe deduplication
/// (TECHNICAL-SPEC.md §5.1–§5.2, §6.3, §8.1, §11.3, §13.2).
/// </summary>
public sealed class PostgresFrontierStore : IFrontierStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly IIdAllocator? _externalIdAllocator;
    private readonly InternalIdPool? _internalIdPool;
    private readonly Func<string, CancellationToken, ValueTask>? _faultInjectionHook;
    private long _bulkCopyBatchCount;

    /// <summary>
    /// Initializes a new <see cref="PostgresFrontierStore"/>.
    /// </summary>
    /// <param name="options">PostgreSQL persistence options.</param>
    /// <param name="idAllocator">Optional external <see cref="IIdAllocator"/> (e.g., Hi/Lo allocator); defaults to internal pooled Hi/Lo PG range allocation.</param>
    public PostgresFrontierStore(
        PostgresPersistenceOptions options,
        IIdAllocator? idAllocator = null)
        : this(options, idAllocator, faultInjectionHook: null)
    {
    }

    internal PostgresFrontierStore(
        PostgresPersistenceOptions options,
        IIdAllocator? idAllocator,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _externalIdAllocator = idAllocator;
        if (idAllocator is null)
        {
            _internalIdPool = new InternalIdPool(
                new PostgresIdRangeAuthority(_dataSource, _options.CommandTimeoutSeconds),
                _options.IdNamespace,
                _options.IdAllocatorBlockSize);
        }

        _faultInjectionHook = faultInjectionHook;
    }

    /// <summary>Gets the configured PostgreSQL persistence options.</summary>
    public PostgresPersistenceOptions Options => _options;

    /// <summary>Gets the number of submit batches executed through the Npgsql binary COPY staging path.</summary>
    public long BulkCopyBatchCount => Volatile.Read(ref _bulkCopyBatchCount);

    /// <summary>Creates a shared-pool <see cref="PostgresIdRangeAuthority"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public IIdRangeAuthority CreateIdRangeAuthority() =>
        new PostgresIdRangeAuthority(_dataSource, _options.CommandTimeoutSeconds);

    /// <summary>Creates a shared-pool <see cref="PostgresQuotaGrantAuthority"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresQuotaGrantAuthority CreateQuotaGrantAuthority() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresSchedulePlanStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresSchedulePlanStore CreateSchedulePlanStore() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresControlPlaneStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresControlPlaneStore CreateControlPlaneStore() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresAssetCatalogStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresAssetCatalogStore CreateAssetCatalogStore() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresTaskBlockStore"/> backed by this store's <see cref="NpgsqlDataSource"/> and Hi/Lo ID allocator.</summary>
    public PostgresTaskBlockStore CreateTaskBlockStore() =>
        new(_options, _dataSource, _externalIdAllocator, AllocateTaskIdsOutsideTxAsync);

    /// <summary>Creates a shared-pool <see cref="PostgresOutboxStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresOutboxStore CreateOutboxStore() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresInboxStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresInboxStore CreateInboxStore() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresIncrementalStateStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresIncrementalStateStore CreateIncrementalStateStore() =>
        new(_options, _dataSource);

    /// <summary>Creates a shared-pool <see cref="PostgresClusterStateStore"/> backed by this store's <see cref="NpgsqlDataSource"/>.</summary>
    public PostgresClusterStateStore CreateClusterStateStore() =>
        new(_options, _dataSource);

    internal PostgresTaskBlockStore CreateTaskBlockStore(Func<string, CancellationToken, ValueTask>? faultInjectionHook) =>
        new(_options, _dataSource, _externalIdAllocator, AllocateTaskIdsOutsideTxAsync, faultInjectionHook);

    /// <summary>Runs advisory-lock guarded PostgreSQL schema migrations using this store's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<RunRecord> CreateRunAsync(
        CreateRunRequest request,
        RunId? explicitRunId = null,
        bool startImmediately = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (!request.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(request));
        }

        if (!request.SolutionId.IsValid)
        {
            throw new ArgumentException("SolutionId must be initialized.", nameof(request));
        }

        if (!request.SpiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be initialized.", nameof(request));
        }

        ArgumentNullException.ThrowIfNull(request.PackageVersion);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.IdempotencyKey);

        // Pre-allocate task IDs outside the write transaction so runtime.id_allocator is never locked during Run creation (WP02-F18).
        IReadOnlyList<GlobalTaskId>? preallocatedInitialIds = null;
        if (request.InitialTasks is { Count: > 0 })
        {
            preallocatedInitialIds = await AllocateTaskIdsOutsideTxAsync(request.InitialTasks.Count, ct)
                .ConfigureAwait(false);
        }

        var runId = explicitRunId is { IsValid: true } explicitId
            ? explicitId
            : new RunId($"run-{Guid.NewGuid():N}");

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await AcquireAdvisoryXactLockAsync(conn, tx, $"create-run:{request.IdempotencyKey}", ct).ConfigureAwait(false);

            var existing = await ReadRunByIdempotencyKeyAsync(conn, tx, request.IdempotencyKey, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                ValidateIdempotentRunMatch(existing, request);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing.ToRecord();
            }

            var initialState = startImmediately
                ? RunStateMachine.Transition(RunState.Created, RunState.Running)
                : RunState.Created;

            RunRow createdRow;
            await using (var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO runtime.run (
                    run_id, tenant_id, solution_id, spider_id,
                    package_id, package_version, package_content_hash,
                    idempotency_key, state, pause_mode, revision, is_continuous,
                    created_at, started_at, completed_at, updated_at
                ) VALUES (
                    @runId, @tenantId, @solutionId, @spiderId,
                    @pkgId, @pkgVer, @pkgHash,
                    @idemKey, @state, NULL, 0, @isCont,
                    clock_timestamp(),
                    CASE WHEN @startNow THEN clock_timestamp() ELSE NULL END,
                    NULL,
                    clock_timestamp()
                )
                RETURNING created_at, started_at;
                """,
                conn,
                tx))
            {
                insertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insertCmd.Parameters.AddWithValue("@runId", runId.Value);
                insertCmd.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                insertCmd.Parameters.AddWithValue("@solutionId", request.SolutionId.Value);
                insertCmd.Parameters.AddWithValue("@spiderId", request.SpiderId.Value);
                insertCmd.Parameters.AddWithValue("@pkgId", request.PackageVersion.PackageId);
                insertCmd.Parameters.AddWithValue("@pkgVer", request.PackageVersion.Version);
                insertCmd.Parameters.AddWithValue("@pkgHash", request.PackageVersion.ContentHash);
                insertCmd.Parameters.AddWithValue("@idemKey", request.IdempotencyKey);
                insertCmd.Parameters.AddWithValue("@state", (short)initialState);
                insertCmd.Parameters.AddWithValue("@isCont", request.IsContinuous);
                insertCmd.Parameters.AddWithValue("@startNow", startImmediately);

                await using var reader = await insertCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                await reader.ReadAsync(ct).ConfigureAwait(false);
                var createdAt = reader.GetFieldValue<DateTimeOffset>(0);
                var startedAt = reader.IsDBNull(1) ? (DateTimeOffset?)null : reader.GetFieldValue<DateTimeOffset>(1);

                createdRow = new RunRow(
                    runId,
                    request.TenantId,
                    request.SolutionId,
                    request.SpiderId,
                    request.PackageVersion,
                    initialState,
                    null,
                    PolicyRevision.Zero,
                    createdAt,
                    startedAt,
                    null,
                    request.IsContinuous);
            }

            if (request.InitialTasks is { Count: > 0 })
            {
                var items = new TaskSubmissionItem[request.InitialTasks.Count];
                for (var i = 0; i < request.InitialTasks.Count; i++)
                {
                    items[i] = new TaskSubmissionItem(request.InitialTasks[i]);
                }

                await SubmitItemsInTransactionAsync(
                    conn,
                    tx,
                    createdRow,
                    new PartitionId(0),
                    items,
                    preallocatedInitialIds!,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return createdRow.ToRecord();
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        RunRow? row;
        await using (var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        {
            row = await ReadRunByIdAsync(conn, tx: null, runId, lockClause: string.Empty, ct).ConfigureAwait(false);
        }

        // Opportunistically converge GracefulDrain Pausing -> Paused if active leases already reached 0 (WP02-F11).
        if (row is { State: RunState.Pausing, PauseMode: PauseMode.GracefulDrain })
        {
            var converged = await TryConvergeGracefulPauseSeparateTxAsync(runId).ConfigureAwait(false);
            if (converged is not null)
            {
                row = converged;
            }
        }

        return row?.ToRecord();
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> PauseRunAsync(
        RunId runId,
        PauseMode mode,
        PolicyRevision expectedRevision,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // FOR UPDATE strictly linearizes PauseRunAsync against ClaimBatchAsync/CommitBatchAsync FOR SHARE locks (§8.1).
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR UPDATE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            if (run.Revision != expectedRevision)
            {
                throw new PolicyRevisionMismatchException(runId, expectedRevision, run.Revision);
            }

            // Idempotently converge an already-Pausing GracefulDrain Run if active leases hit 0 (WP02-F11).
            if (run.State == RunState.Pausing && run.PauseMode == PauseMode.GracefulDrain && mode == PauseMode.GracefulDrain)
            {
                var remaining = await CountActiveLeasesAsync(conn, tx, runId, ct).ConfigureAwait(false);
                if (remaining == 0)
                {
                    var convergedState = RunStateMachine.Transition(RunState.Pausing, RunState.Paused);
                    await using var convergeCmd = new NpgsqlCommand(
                        "UPDATE runtime.run SET state = 3, updated_at = clock_timestamp() WHERE run_id = @runId;",
                        conn,
                        tx);
                    convergeCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    convergeCmd.Parameters.AddWithValue("@runId", runId.Value);
                    await convergeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return run.WithState(convergedState, mode, run.Revision, run.StartedAtUtc, run.CompletedAtUtc).ToRecord();
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return run.ToRecord();
            }

            var pausingState = RunStateMachine.Transition(run.State, RunState.Pausing);
            var nextRevision = run.Revision.Next();
            RunState targetState;

            if (mode == PauseMode.HardPause)
            {
                await using (var releaseCmd = new NpgsqlCommand(
                    """
                    WITH released AS (
                        SELECT task_id, lease_epoch
                        FROM runtime.task
                        WHERE run_id = @runId
                          AND state IN (2, 3)
                        ORDER BY task_id ASC
                        FOR UPDATE
                    ),
                    updated_tasks AS (
                        UPDATE runtime.task t
                        SET state = 1,
                            lease_owner = NULL,
                            lease_until = NULL,
                            lease_epoch = t.lease_epoch + 1,
                            updated_at = clock_timestamp()
                        FROM released r
                        WHERE t.task_id = r.task_id
                        RETURNING r.task_id, r.lease_epoch
                    )
                    UPDATE runtime.attempt a
                    SET resulting_state = 1,
                        error_category = @errCat,
                        error_summary = 'HardPause released lease',
                        completed_at = clock_timestamp()
                    FROM updated_tasks u
                    WHERE a.task_id = u.task_id
                      AND a.lease_epoch = u.lease_epoch
                      AND a.completed_at IS NULL;
                    """,
                    conn,
                    tx))
                {
                    releaseCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    releaseCmd.Parameters.AddWithValue("@runId", runId.Value);
                    releaseCmd.Parameters.AddWithValue("@errCat", (short)ErrorCategory.LeaseLost);
                    await releaseCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                targetState = RunStateMachine.Transition(pausingState, RunState.Paused);
            }
            else
            {
                var activeLeases = await CountActiveLeasesAsync(conn, tx, runId, ct).ConfigureAwait(false);
                targetState = activeLeases == 0
                    ? RunStateMachine.Transition(pausingState, RunState.Paused)
                    : pausingState;
            }

            await using (var updateRun = new NpgsqlCommand(
                """
                UPDATE runtime.run
                SET state = @state,
                    pause_mode = @mode,
                    revision = @rev,
                    updated_at = clock_timestamp()
                WHERE run_id = @runId;
                """,
                conn,
                tx))
            {
                updateRun.CommandTimeout = _options.CommandTimeoutSeconds;
                updateRun.Parameters.AddWithValue("@state", (short)targetState);
                updateRun.Parameters.AddWithValue("@mode", (short)mode);
                updateRun.Parameters.AddWithValue("@rev", nextRevision.Value);
                updateRun.Parameters.AddWithValue("@runId", runId.Value);
                await updateRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return run.WithState(targetState, mode, nextRevision, run.StartedAtUtc, run.CompletedAtUtc).ToRecord();
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR UPDATE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            if (run.Revision != expectedRevision)
            {
                throw new PolicyRevisionMismatchException(runId, expectedRevision, run.Revision);
            }

            var targetState = RunStateMachine.Transition(run.State, RunState.Running);
            var nextRevision = run.Revision.Next();

            DateTimeOffset startedAt;
            await using (var updateRun = new NpgsqlCommand(
                """
                UPDATE runtime.run
                SET state = @state,
                    pause_mode = NULL,
                    revision = @rev,
                    started_at = COALESCE(started_at, clock_timestamp()),
                    updated_at = clock_timestamp()
                WHERE run_id = @runId
                RETURNING started_at;
                """,
                conn,
                tx))
            {
                updateRun.CommandTimeout = _options.CommandTimeoutSeconds;
                updateRun.Parameters.AddWithValue("@state", (short)targetState);
                updateRun.Parameters.AddWithValue("@rev", nextRevision.Value);
                updateRun.Parameters.AddWithValue("@runId", runId.Value);
                var scalar = await updateRun.ExecuteScalarAsync(ct).ConfigureAwait(false);
                startedAt = ToUtcDateTimeOffset(scalar!);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return run.WithState(targetState, null, nextRevision, startedAt, run.CompletedAtUtc).ToRecord();
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR UPDATE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            if (run.Revision != expectedRevision)
            {
                throw new PolicyRevisionMismatchException(runId, expectedRevision, run.Revision);
            }

            var cancellingState = RunStateMachine.Transition(run.State, RunState.Cancelling);
            var cancelledState = RunStateMachine.Transition(cancellingState, RunState.Cancelled);
            var nextRevision = run.Revision.Next();

            // WP06-04: Transition non-terminal cold blocks for this run to Cancelled in the same transaction
            // respecting total lock order: runtime.run -> frontier.block -> runtime.task!
            await using (var cancelBlocks = new NpgsqlCommand(
                """
                UPDATE frontier.block
                SET status = 4,
                    updated_at = clock_timestamp()
                WHERE run_id = @runId
                  AND status IN (0, 1, 2);
                """,
                conn,
                tx))
            {
                cancelBlocks.CommandTimeout = _options.CommandTimeoutSeconds;
                cancelBlocks.Parameters.AddWithValue("@runId", runId.Value);
                await cancelBlocks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            // O(active) synchronous cancellation fence: cancel ONLY currently Leased/Running tasks
            // (bounded by active worker concurrency — zero synchronous million-row table rewrite per §7.4, R05, WP02-F12).
            // Remaining Ready/Blocked/RetryWait rows are fenced immediately by runtime.run.state = Cancelled
            // and can be swept lazily via SweepCancelledTasksAsync.
            await using (var cancelTasks = new NpgsqlCommand(
                """
                WITH target AS (
                    SELECT task_id, lease_epoch
                    FROM runtime.task
                    WHERE run_id = @runId
                      AND state IN (2, 3)
                    ORDER BY task_id ASC
                    FOR UPDATE
                ),
                cancelled AS (
                    UPDATE runtime.task t
                    SET state = 7,
                        lease_owner = NULL,
                        lease_until = NULL,
                        lease_epoch = t.lease_epoch + 1,
                        updated_at = clock_timestamp()
                    FROM target tg
                    WHERE t.task_id = tg.task_id
                    RETURNING tg.task_id, tg.lease_epoch
                )
                UPDATE runtime.attempt a
                SET resulting_state = 7,
                    error_category = @errCat,
                    error_summary = 'Run cancelled',
                    completed_at = clock_timestamp()
                FROM cancelled c
                WHERE a.task_id = c.task_id
                  AND a.lease_epoch = c.lease_epoch
                  AND a.completed_at IS NULL;
                """,
                conn,
                tx))
            {
                cancelTasks.CommandTimeout = _options.CommandTimeoutSeconds;
                cancelTasks.Parameters.AddWithValue("@runId", runId.Value);
                cancelTasks.Parameters.AddWithValue("@errCat", (short)ErrorCategory.Cancelled);
                await cancelTasks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            DateTimeOffset completedAt;
            await using (var updateRun = new NpgsqlCommand(
                """
                UPDATE runtime.run
                SET state = @state,
                    pause_mode = NULL,
                    revision = @rev,
                    completed_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE run_id = @runId
                RETURNING completed_at;
                """,
                conn,
                tx))
            {
                updateRun.CommandTimeout = _options.CommandTimeoutSeconds;
                updateRun.Parameters.AddWithValue("@state", (short)cancelledState);
                updateRun.Parameters.AddWithValue("@rev", nextRevision.Value);
                updateRun.Parameters.AddWithValue("@runId", runId.Value);
                var scalar = await updateRun.ExecuteScalarAsync(ct).ConfigureAwait(false);
                completedAt = ToUtcDateTimeOffset(scalar!);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return run.WithState(cancelledState, null, nextRevision, run.StartedAtUtc, completedAt).ToRecord();
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Lazily sweeps up to <paramref name="maxCount"/> unswept queued/blocked/retry rows belonging to a cancelled Run
    /// into persisted <see cref="TaskState.Cancelled"/> state in bounded chunks (WP02-F12).
    /// </summary>
    public async ValueTask<int> SweepCancelledTasksAsync(RunId runId, int maxCount, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR SHARE", ct).ConfigureAwait(false);
            if (run is null || run.State is not (RunState.Cancelled or RunState.Cancelling))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return 0;
            }

            await using var cmd = new NpgsqlCommand(
                """
                WITH target AS (
                    SELECT task_id
                    FROM runtime.task
                    WHERE run_id = @runId
                      AND state IN (0, 1, 5)
                    ORDER BY task_id ASC
                    LIMIT @maxCount
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE runtime.task t
                SET state = 7,
                    lease_owner = NULL,
                    lease_until = NULL,
                    updated_at = clock_timestamp()
                FROM target tg
                WHERE t.task_id = tg.task_id;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@maxCount", maxCount);

            var swept = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return swept;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ProducerRecord> RegisterProducerAsync(
        RunId runId,
        string producerId,
        long generation = 1,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(producerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR SHARE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
            {
                throw new InvalidOperationException($"Cannot register producer on Run '{runId}' in state '{run.State}'.");
            }

            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO frontier.producer (run_id, producer_id, generation, is_sealed, sealed_at, updated_at)
                VALUES (@runId, @producerId, @gen, FALSE, NULL, clock_timestamp())
                ON CONFLICT (run_id, producer_id) DO UPDATE SET
                    generation = CASE WHEN EXCLUDED.generation > frontier.producer.generation THEN EXCLUDED.generation ELSE frontier.producer.generation END,
                    is_sealed = CASE WHEN EXCLUDED.generation > frontier.producer.generation THEN FALSE ELSE frontier.producer.is_sealed END,
                    sealed_at = CASE WHEN EXCLUDED.generation > frontier.producer.generation THEN NULL ELSE frontier.producer.sealed_at END,
                    updated_at = clock_timestamp()
                RETURNING generation, is_sealed, sealed_at, updated_at;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@producerId", producerId);
            cmd.Parameters.AddWithValue("@gen", generation);

            ProducerRecord record;
            await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                record = new ProducerRecord(
                    runId,
                    producerId,
                    reader.GetInt64(0),
                    reader.GetBoolean(1),
                    reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2),
                    reader.GetFieldValue<DateTimeOffset>(3));
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return record;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ProducerRecord> SealProducerAsync(
        RunId runId,
        string producerId,
        long generation = 1,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(producerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            _ = await ReadRunByIdAsync(conn, tx, runId, "FOR SHARE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO frontier.producer (run_id, producer_id, generation, is_sealed, sealed_at, updated_at)
                VALUES (@runId, @producerId, @gen, TRUE, clock_timestamp(), clock_timestamp())
                ON CONFLICT (run_id, producer_id) DO UPDATE SET
                    generation = CASE WHEN EXCLUDED.generation >= frontier.producer.generation THEN EXCLUDED.generation ELSE frontier.producer.generation END,
                    is_sealed = CASE WHEN EXCLUDED.generation >= frontier.producer.generation THEN TRUE ELSE frontier.producer.is_sealed END,
                    sealed_at = CASE WHEN EXCLUDED.generation >= frontier.producer.generation THEN COALESCE(frontier.producer.sealed_at, clock_timestamp()) ELSE frontier.producer.sealed_at END,
                    updated_at = clock_timestamp()
                RETURNING generation, is_sealed, sealed_at, updated_at;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@producerId", producerId);
            cmd.Parameters.AddWithValue("@gen", generation);

            ProducerRecord record;
            await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                record = new ProducerRecord(
                    runId,
                    producerId,
                    reader.GetInt64(0),
                    reader.GetBoolean(1),
                    reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2),
                    reader.GetFieldValue<DateTimeOffset>(3));
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return record;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR UPDATE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            if (RunStateMachine.IsTerminal(run.State))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new RunFinalizationResult(true, run.State, run.Revision);
            }

            if (run.IsContinuous)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new RunFinalizationResult(false, run.State, run.Revision, "Continuous runs never auto-finalize.");
            }

            if (run.State is not (RunState.Running or RunState.Pausing))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new RunFinalizationResult(false, run.State, run.Revision, $"Run is in state '{run.State}'.");
            }

            var progress = await ReadProgressAsync(conn, tx, runId, run.State, run.IsContinuous, ct).ConfigureAwait(false);

            if (!progress.AllProducersSealed)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new RunFinalizationResult(false, run.State, run.Revision, "Unsealed ingress producers remain.");
            }

            if (progress.Blocked > 0 ||
                progress.Ready > 0 ||
                progress.Leased > 0 ||
                progress.Active > 0 ||
                progress.RetryWait > 0 ||
                progress.Unexpanded > 0 ||
                progress.TransferPending > 0)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new RunFinalizationResult(false, run.State, run.Revision, "Non-terminal or unexpanded work remains.");
            }

            var terminalState = progress.Dead > 0 || progress.Cancelled > 0
                ? RunStateMachine.Transition(run.State, RunState.CompletedWithErrors)
                : RunStateMachine.Transition(run.State, RunState.Succeeded);
            var nextRevision = run.Revision.Next();

            await using (var updateCmd = new NpgsqlCommand(
                """
                UPDATE runtime.run
                SET state = @state,
                    pause_mode = NULL,
                    revision = @rev,
                    completed_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE run_id = @runId;
                """,
                conn,
                tx))
            {
                updateCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                updateCmd.Parameters.AddWithValue("@state", (short)terminalState);
                updateCmd.Parameters.AddWithValue("@rev", nextRevision.Value);
                updateCmd.Parameters.AddWithValue("@runId", runId.Value);
                await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new RunFinalizationResult(true, terminalState, nextRevision);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitAsync(
        RunId runId,
        PartitionId partitionId,
        IReadOnlyList<TaskSubmissionItem> items,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return [];
        }

        var missingIdCount = 0;
        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            ArgumentNullException.ThrowIfNull(item, nameof(items));
            if (item.ExplicitTaskId is { IsValid: false })
            {
                throw new ArgumentException(
                    $"Submission item at index {i} has an uninitialized default ExplicitTaskId (must be > 0).",
                    nameof(items));
            }

            if (item.ExplicitTaskId is null)
            {
                missingIdCount++;
            }
        }

        // Allocate IDs outside the write transaction so runtime.id_allocator is NEVER locked across Binary COPY / merge (WP02-F18).
        IReadOnlyList<GlobalTaskId>? preallocated = missingIdCount > 0
            ? await AllocateTaskIdsOutsideTxAsync(missingIdCount, ct).ConfigureAwait(false)
            : null;

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var run = await ReadRunByIdAsync(conn, tx, runId, "FOR SHARE", ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
            {
                var rejected = new TaskSubmissionResult[items.Count];
                for (var i = 0; i < items.Count; i++)
                {
                    rejected[i] = new TaskSubmissionResult(null, false, false, $"Run '{runId}' is in state '{run.State}'.");
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return rejected;
            }

            var results = await SubmitItemsInTransactionAsync(
                conn,
                tx,
                run,
                partitionId,
                items,
                preallocated,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return results;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
        RunId runId,
        PartitionId partitionId,
        WorkerId workerId,
        int maxCount,
        TimeSpan leaseDuration,
        CancellationToken ct = default) =>
        ClaimBatchAsync(runId, partitionId, workerId, maxCount, leaseDuration, expectedPartitionOwnerEpoch: null, ct);

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
        RunId runId,
        PartitionId partitionId,
        WorkerId workerId,
        int maxCount,
        TimeSpan leaseDuration,
        long? expectedPartitionOwnerEpoch,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "LeaseDuration must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Lock order 1: runtime.run FOR SHARE linearizes against PauseRunAsync/CancelRunAsync FOR UPDATE (§8.1).
            RunState runState;
            PolicyRevision runRevision;
            await using (var runCmd = new NpgsqlCommand(
                "SELECT state, revision FROM runtime.run WHERE run_id = @runId FOR SHARE;",
                conn,
                tx))
            {
                runCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                runCmd.Parameters.AddWithValue("@runId", runId.Value);
                await using var reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return [];
                }

                runState = (RunState)reader.GetInt16(0);
                runRevision = new PolicyRevision(reader.GetInt64(1));
            }

            if (runState != RunState.Running)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return [];
            }

            // Lock order 2: cluster.partition FOR SHARE strictly after runtime.run and before runtime.task (WP08, R15).
            if (expectedPartitionOwnerEpoch.HasValue)
            {
                var partitionFenceError = await CheckPartitionOwnerEpochAsync(
                    conn,
                    tx,
                    partitionId,
                    expectedPartitionOwnerEpoch.Value,
                    requireActiveForClaim: true,
                    ct).ConfigureAwait(false);
                if (partitionFenceError is not null)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return [];
                }
            }

            var claimed = new List<ClaimedTask>(Math.Min(maxCount, 64));
            await using (var claimCmd = new NpgsqlCommand(
                """
                WITH picked AS (
                    SELECT task_id
                    FROM runtime.task
                    WHERE run_id = @runId
                      AND partition_id = @partId
                      AND state = 1
                      AND available_at <= clock_timestamp()
                    ORDER BY priority_bucket DESC, available_at, task_id
                    LIMIT @maxCount
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE runtime.task t
                SET state = 2,
                    lease_owner = @workerId,
                    lease_epoch = t.lease_epoch + 1,
                    lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                    attempt_count = t.attempt_count + 1,
                    updated_at = clock_timestamp()
                FROM picked
                WHERE t.task_id = picked.task_id
                RETURNING t.task_id, t.run_id, t.partition_id, t.lease_epoch, t.lease_until, t.spec_json, t.attempt_count;
                """,
                conn,
                tx))
            {
                claimCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                claimCmd.Parameters.AddWithValue("@runId", runId.Value);
                claimCmd.Parameters.AddWithValue("@partId", partitionId.Value);
                claimCmd.Parameters.AddWithValue("@maxCount", maxCount);
                claimCmd.Parameters.AddWithValue("@workerId", workerId.Value);
                claimCmd.Parameters.AddWithValue("@leaseSecs", leaseDuration.TotalSeconds);

                await using var reader = await claimCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    var taskId = new GlobalTaskId(reader.GetInt64(0));
                    var claimedRunId = new RunId(reader.GetString(1));
                    var claimedPartId = new PartitionId(reader.GetInt32(2));
                    var leaseEpoch = new AttemptEpoch(reader.GetInt64(3));
                    var leaseUntil = reader.GetFieldValue<DateTimeOffset>(4);
                    var specBytes = reader.GetFieldValue<byte[]>(5);
                    var attemptCount = reader.GetInt32(6);

                    claimed.Add(new ClaimedTask(
                        taskId,
                        claimedRunId,
                        claimedPartId,
                        leaseEpoch,
                        leaseUntil,
                        PostgresTaskSerialization.DeserializeSpec(specBytes),
                        attemptCount,
                        runRevision));
                }
            }

            if (claimed.Count > 0)
            {
                await using var batch = new NpgsqlBatch(conn, tx)
                {
                    Timeout = _options.CommandTimeoutSeconds,
                };

                foreach (var task in claimed)
                {
                    var cmd = new NpgsqlBatchCommand(
                        """
                        INSERT INTO runtime.attempt (
                            task_id, lease_epoch, run_id, worker_id,
                            resulting_state, error_category, started_at
                        ) VALUES (
                            @taskId, @epoch, @runId, @workerId,
                            2, 0, clock_timestamp()
                        );
                        """);
                    cmd.Parameters.AddWithValue("@taskId", task.TaskId.Value);
                    cmd.Parameters.AddWithValue("@epoch", task.LeaseEpoch.Value);
                    cmd.Parameters.AddWithValue("@runId", runId.Value);
                    cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                    batch.BatchCommands.Add(cmd);
                }

                await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return claimed;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(
        WorkerId workerId,
        IReadOnlyList<LeaseRenewalItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentNullException.ThrowIfNull(items);
        if (leaseExtension <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseExtension), leaseExtension, "LeaseExtension must be positive.");
        }

        if (items.Count == 0)
        {
            return [];
        }

        // Process in ascending task_id order via a single pipelined NpgsqlBatch (zero per-row round-trips, WP02-F09).
        var indexed = new (int OriginalIndex, LeaseRenewalItem Item)[items.Count];
        for (var i = 0; i < items.Count; i++)
        {
            indexed[i] = (i, items[i]);
        }

        Array.Sort(indexed, static (a, b) => a.Item.TaskId.CompareTo(b.Item.TaskId));

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var results = new LeaseRenewalResult[items.Count];
            await using var batch = new NpgsqlBatch(conn, tx)
            {
                Timeout = _options.CommandTimeoutSeconds,
            };

            foreach (var (_, item) in indexed)
            {
                var cmd = new NpgsqlBatchCommand(
                    """
                    UPDATE runtime.task
                    SET lease_until = clock_timestamp() + make_interval(secs => @extSecs),
                        updated_at = clock_timestamp()
                    WHERE task_id = @taskId
                      AND state IN (2, 3)
                      AND lease_owner = @workerId
                      AND lease_epoch = @epoch
                      AND lease_until > clock_timestamp()
                    RETURNING lease_until;
                    """);
                cmd.Parameters.AddWithValue("@extSecs", leaseExtension.TotalSeconds);
                cmd.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                cmd.Parameters.AddWithValue("@epoch", item.LeaseEpoch.Value);
                batch.BatchCommands.Add(cmd);
            }

            await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                for (var k = 0; k < indexed.Length; k++)
                {
                    var (origIdx, item) = indexed[k];
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        var renewedUntil = reader.GetFieldValue<DateTimeOffset>(0);
                        results[origIdx] = new LeaseRenewalResult(item.TaskId, true, renewedUntil);
                    }
                    else
                    {
                        results[origIdx] = new LeaseRenewalResult(
                            item.TaskId,
                            false,
                            null,
                            "Lease expired, released, or fenced by newer epoch/owner.");
                    }

                    if (k + 1 < indexed.Length)
                    {
                        await reader.NextResultAsync(ct).ConfigureAwait(false);
                    }
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return results;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(
        CommitBatchRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (!request.RunId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(request));
        }

        ArgumentNullException.ThrowIfNull(request.Items);
        if (request.Items.Count == 0)
        {
            return [];
        }

        // Up-front validation & intra-batch duplicate TaskId rejection (WP02-F03).
        var seenTaskIds = new HashSet<long>(request.Items.Count);
        var totalChildCount = 0;
        for (var i = 0; i < request.Items.Count; i++)
        {
            var item = request.Items[i];
            ArgumentNullException.ThrowIfNull(item, nameof(request));
            if (!item.TaskId.IsValid)
            {
                throw new ArgumentException($"CommitBatchItem at index {i} has an invalid TaskId.", nameof(request));
            }

            if (!item.LeaseEpoch.IsValid)
            {
                throw new ArgumentException($"CommitBatchItem at index {i} has an invalid LeaseEpoch.", nameof(request));
            }

            if (!item.WorkerId.IsValid)
            {
                throw new ArgumentException($"CommitBatchItem at index {i} has an invalid WorkerId.", nameof(request));
            }

            if (string.IsNullOrWhiteSpace(item.IdempotencyKey))
            {
                throw new ArgumentException($"CommitBatchItem at index {i} requires a non-empty IdempotencyKey.", nameof(request));
            }

            ArgumentNullException.ThrowIfNull(item.Outcome, nameof(request));
            if (!seenTaskIds.Add(item.TaskId.Value))
            {
                throw new ArgumentException(
                    $"CommitBatchRequest contains duplicate TaskId '{item.TaskId}' at index {i}.",
                    nameof(request));
            }

            totalChildCount += item.Outcome.Effects.ChildTasks.Count;
        }

        // Allocate child task IDs outside the commit transaction to avoid locking runtime.id_allocator (WP02-F18).
        IReadOnlyList<GlobalTaskId>? preallocatedChildIds = totalChildCount > 0
            ? await AllocateTaskIdsOutsideTxAsync(totalChildCount, ct).ConfigureAwait(false)
            : null;

        var needsGracefulPauseCheck = false;
        CommitItemResult[] results;

        await using (var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        await using (var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false))
        {
            try
            {
                // Lock order 1: runtime.run FOR SHARE (NEVER upgraded in this transaction -> deadlock-free).
                var run = await ReadRunByIdAsync(conn, tx, request.RunId, "FOR SHARE", ct).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{request.RunId}' was not found.");

                // Lock order 2: cluster.partition FOR SHARE strictly after runtime.run and before runtime.task (WP02-F20, WP08, R15).
                string? partitionFenceError = null;
                if (request.PartitionOwnerEpoch.HasValue)
                {
                    partitionFenceError = await CheckPartitionOwnerEpochAsync(
                        conn,
                        tx,
                        request.PartitionId,
                        request.PartitionOwnerEpoch.Value,
                        requireActiveForClaim: false,
                        ct).ConfigureAwait(false);
                }

                var dbNowUtc = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);

                // Lock order 2: Lock ALL parent runtime.task rows in ONE ascending-task_id query (WP02-F09).
                var sortedIndices = new int[request.Items.Count];
                var sortedTaskIds = new long[request.Items.Count];
                for (var i = 0; i < request.Items.Count; i++)
                {
                    sortedIndices[i] = i;
                }

                Array.Sort(sortedIndices, (a, b) => request.Items[a].TaskId.CompareTo(request.Items[b].TaskId));
                for (var k = 0; k < sortedIndices.Length; k++)
                {
                    sortedTaskIds[k] = request.Items[sortedIndices[k]].TaskId.Value;
                }

                var lockedTasks = await LockTasksForCommitBatchAsync(conn, tx, request.RunId, sortedTaskIds, ct)
                    .ConfigureAwait(false);
                var completedAttempts = await LoadCompletedAttemptsBatchAsync(conn, tx, sortedTaskIds, ct)
                    .ConfigureAwait(false);

                results = new CommitItemResult[request.Items.Count];
                var validatedPlans = new List<ValidatedCommitPlan>(request.Items.Count);

                foreach (var idx in sortedIndices)
                {
                    var item = request.Items[idx];
                    if (!lockedTasks.TryGetValue(item.TaskId.Value, out var taskRow))
                    {
                        results[idx] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            TaskState.Dead,
                            0,
                            0,
                            "Task not found in Run.",
                            CommitItemStatus.NotFound);
                        continue;
                    }

                    var replayKey = (item.TaskId.Value, item.LeaseEpoch.Value, item.WorkerId.Value, item.IdempotencyKey);
                    if (completedAttempts.TryGetValue(replayKey, out var replayState))
                    {
                        results[idx] = new CommitItemResult(
                            item.TaskId,
                            Accepted: true,
                            replayState,
                            0,
                            0,
                            null,
                            CommitItemStatus.IdempotentReplay);
                        continue;
                    }

                    if (partitionFenceError is not null)
                    {
                        results[idx] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskRow.State,
                            0,
                            0,
                            partitionFenceError,
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    var runFenceError = CheckRunCommitFence(run, request.ExpectedRunRevision);
                    if (runFenceError is not null)
                    {
                        results[idx] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskRow.State,
                            0,
                            0,
                            runFenceError,
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    var taskFenceError = CheckTaskLeaseFence(taskRow, item);
                    if (taskFenceError is not null)
                    {
                        results[idx] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskRow.State,
                            0,
                            0,
                            taskFenceError,
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    if (item.Outcome.OutcomeKind == TaskOutcomeKind.LeaseLost)
                    {
                        results[idx] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskRow.State,
                            0,
                            0,
                            "Worker reported LeaseLost.",
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    var (targetState, nextAvailableAt) = ComputeNextTaskState(taskRow, item.Outcome, dbNowUtc);
                    if (taskRow.State == TaskState.Leased)
                    {
                        var runningState = TaskStateMachine.Transition(TaskState.Leased, TaskState.Running);
                        TaskStateMachine.Transition(runningState, targetState);
                    }
                    else
                    {
                        TaskStateMachine.Transition(taskRow.State, targetState);
                    }

                    var preparedChildren = new List<PreparedChildTask>();
                    if (targetState == TaskState.Succeeded && item.Outcome.Effects.ChildTasks.Count > 0)
                    {
                        for (var ordinal = 0; ordinal < item.Outcome.Effects.ChildTasks.Count; ordinal++)
                        {
                            var childSpec = item.Outcome.Effects.ChildTasks[ordinal];
                            var effectiveOrdinal = childSpec.ChildOrdinal ?? ordinal;
                            var boundChild = childSpec.WithBinding(
                                run.SpiderId,
                                run.PackageVersion.ContentHash,
                                parentTaskId: item.TaskId,
                                childOrdinal: effectiveOrdinal);
                            var dedupKey = boundChild.DedupPolicy == DedupPolicy.None
                                ? null
                                : PostgresTaskSerialization.DeriveCanonicalDedupKey(run.TenantId, run.RunId, boundChild);

                            preparedChildren.Add(new PreparedChildTask(effectiveOrdinal, boundChild, dedupKey));
                        }
                    }

                    validatedPlans.Add(new ValidatedCommitPlan(idx, item, targetState, nextAvailableAt, preparedChildren));
                }

                // Lock order 3: Set-based batch advisory locks + batch bucket load + batch existing child ordinals (WP02-F09).
                var distinctChildBuckets = new SortedDictionary<string, DedupKey>(StringComparer.Ordinal);
                var parentsWithChildren = new List<long>();

                foreach (var plan in validatedPlans)
                {
                    if (plan.Children.Count > 0)
                    {
                        parentsWithChildren.Add(plan.Item.TaskId.Value);
                        foreach (var child in plan.Children)
                        {
                            if (child.DedupKey is not null)
                            {
                                var lockKey = PostgresTaskSerialization.BuildDedupBucketLockKey(child.DedupKey);
                                distinctChildBuckets.TryAdd(lockKey, child.DedupKey);
                            }
                        }
                    }
                }

                Dictionary<string, DedupBucketState> childBucketStates;
                if (distinctChildBuckets.Count > 0)
                {
                    await AcquireAdvisoryXactLocksBatchAsync(conn, tx, [.. distinctChildBuckets.Keys], ct)
                        .ConfigureAwait(false);
                    childBucketStates = await LoadDedupBucketsBatchAsync(conn, tx, distinctChildBuckets, ct)
                        .ConfigureAwait(false);
                }
                else
                {
                    childBucketStates = new Dictionary<string, DedupBucketState>(StringComparer.Ordinal);
                }

                var existingOrdinalsByParent = parentsWithChildren.Count > 0
                    ? await LoadExistingChildOrdinalsBatchAsync(conn, tx, [.. parentsWithChildren], ct).ConfigureAwait(false)
                    : new Dictionary<long, HashSet<long>>();

                var preallocCursor = 0;
                long totalChildDiscovered = 0;
                long totalChildAdmitted = 0;
                long totalChildDuplicates = 0;

                if (validatedPlans.Count > 0)
                {
                    await InvokeFaultHookAsync("commit.before_results", ct).ConfigureAwait(false);

                    // 1. Batched idempotent runtime.result writes.
                    var allResults = new List<(GlobalTaskId TaskId, ResultEmission Result)>();
                    foreach (var plan in validatedPlans)
                    {
                        if (plan.TargetState == TaskState.Succeeded)
                        {
                            foreach (var r in plan.Item.Outcome.Effects.Results)
                            {
                                allResults.Add((plan.Item.TaskId, r));
                            }
                        }
                    }

                    if (allResults.Count > 0)
                    {
                        await InsertResultsIdempotentBatchAsync(conn, tx, request.RunId, allResults, ct)
                            .ConfigureAwait(false);
                    }

                    await InvokeFaultHookAsync("commit.after_results_before_children", ct).ConfigureAwait(false);

                    // 2. Batched collision-safe child runtime.task + frontier.key_index writes.
                    var acceptedChildTasks = new List<AcceptedTaskRow>();
                    var acceptedChildKeys = new List<AcceptedKeyRow>();
                    var childStats = new (int Accepted, int Duplicates)[validatedPlans.Count];

                    for (var p = 0; p < validatedPlans.Count; p++)
                    {
                        var plan = validatedPlans[p];
                        var acceptedChildren = 0;
                        var duplicateChildren = 0;

                        if (plan.Children.Count > 0)
                        {
                            if (!existingOrdinalsByParent.TryGetValue(plan.Item.TaskId.Value, out var existingOrdinals))
                            {
                                existingOrdinals = [];
                                existingOrdinalsByParent[plan.Item.TaskId.Value] = existingOrdinals;
                            }

                            foreach (var child in plan.Children)
                            {
                                if (!existingOrdinals.Add(child.ChildOrdinal))
                                {
                                    duplicateChildren++;
                                    continue;
                                }

                                var candidateId = preallocatedChildIds![preallocCursor++];
                                if (child.DedupKey is not null)
                                {
                                    var lockKey = PostgresTaskSerialization.BuildDedupBucketLockKey(child.DedupKey);
                                    var bucketState = childBucketStates[lockKey];
                                    if (bucketState.ContainsExactKey(child.DedupKey.CanonicalKey.Span, out _))
                                    {
                                        duplicateChildren++;
                                        continue;
                                    }

                                    var collisionOrdinal = bucketState.ReserveNextOrdinal(
                                        child.DedupKey.CanonicalKey.ToArray(),
                                        candidateId);
                                    acceptedChildKeys.Add(new AcceptedKeyRow(child.DedupKey, collisionOrdinal, candidateId));
                                }

                                var maxAttempts = child.Spec.Request?.RetryPolicy.MaxAttempts ?? 3;
                                acceptedChildTasks.Add(new AcceptedTaskRow(
                                    candidateId,
                                    child.Spec,
                                    TaskState.Ready,
                                    Math.Max(1, maxAttempts),
                                    plan.Item.TaskId,
                                    child.ChildOrdinal));
                                acceptedChildren++;
                            }

                            totalChildDiscovered += plan.Children.Count;
                            totalChildAdmitted += acceptedChildren;
                            totalChildDuplicates += duplicateChildren;
                        }

                        childStats[p] = (acceptedChildren, duplicateChildren);
                    }

                    if (acceptedChildTasks.Count >= _options.BulkCopyThreshold)
                    {
                        await InsertTasksAndKeysViaBinaryCopyAsync(
                            conn,
                            tx,
                            run.RunId,
                            request.PartitionId,
                            acceptedChildTasks,
                            acceptedChildKeys,
                            dbNowUtc,
                            ct).ConfigureAwait(false);
                        Interlocked.Increment(ref _bulkCopyBatchCount);
                    }
                    else if (acceptedChildTasks.Count > 0)
                    {
                        await InsertTasksAndKeysViaBatchAsync(
                            conn,
                            tx,
                            run.RunId,
                            request.PartitionId,
                            acceptedChildTasks,
                            acceptedChildKeys,
                            dbNowUtc,
                            ct).ConfigureAwait(false);
                    }

                    await InvokeFaultHookAsync("commit.after_children_before_parent_update", ct).ConfigureAwait(false);

                    // 3-5. Single NpgsqlBatch for checkpoints, outbox events, parent task updates, and attempt updates (WP02-F09).
                    await using (var finalBatch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds })
                    {
                        for (var p = 0; p < validatedPlans.Count; p++)
                        {
                            var plan = validatedPlans[p];

                            foreach (var cp in plan.Item.Outcome.Effects.Checkpoints)
                            {
                                finalBatch.BatchCommands.Add(BuildUpsertCheckpointCommand(plan.Item.TaskId, cp));
                            }

                            if (plan.Item.Outcome.NewCheckpoint is { } terminalCp)
                            {
                                finalBatch.BatchCommands.Add(BuildUpsertCheckpointCommand(plan.Item.TaskId, terminalCp));
                            }

                            foreach (var evt in plan.Item.Outcome.Effects.Events)
                            {
                                finalBatch.BatchCommands.Add(BuildInsertOutboxCommand(request.RunId, plan.Item.TaskId, evt));
                            }

                            var updateTask = new NpgsqlBatchCommand(
                                """
                                UPDATE runtime.task
                                SET state = @state,
                                    lease_owner = NULL,
                                    lease_until = NULL,
                                    available_at = @avail,
                                    updated_at = clock_timestamp()
                                WHERE task_id = @taskId;
                                """);
                            updateTask.Parameters.AddWithValue("@state", (short)plan.TargetState);
                            updateTask.Parameters.AddWithValue("@avail", plan.NextAvailableAtUtc);
                            updateTask.Parameters.AddWithValue("@taskId", plan.Item.TaskId.Value);
                            finalBatch.BatchCommands.Add(updateTask);

                            var updateAttempt = new NpgsqlBatchCommand(
                                """
                                UPDATE runtime.attempt
                                SET resulting_state = @state,
                                    error_category = @errCat,
                                    error_summary = @errMsg,
                                    commit_idempotency_key = @idemKey,
                                    completed_at = clock_timestamp()
                                WHERE task_id = @taskId
                                  AND lease_epoch = @epoch;
                                """);
                            updateAttempt.Parameters.AddWithValue("@state", (short)plan.TargetState);
                            updateAttempt.Parameters.AddWithValue("@errCat", (short)plan.Item.Outcome.ErrorCategory);
                            updateAttempt.Parameters.AddWithValue(
                                "@errMsg",
                                plan.Item.Outcome.ErrorMessage is not null ? plan.Item.Outcome.ErrorMessage : DBNull.Value);
                            updateAttempt.Parameters.AddWithValue("@idemKey", plan.Item.IdempotencyKey);
                            updateAttempt.Parameters.AddWithValue("@taskId", plan.Item.TaskId.Value);
                            updateAttempt.Parameters.AddWithValue("@epoch", plan.Item.LeaseEpoch.Value);
                            finalBatch.BatchCommands.Add(updateAttempt);

                            var (accChildren, dupChildren) = childStats[p];
                            results[plan.OriginalIndex] = new CommitItemResult(
                                plan.Item.TaskId,
                                Accepted: true,
                                plan.TargetState,
                                accChildren,
                                dupChildren,
                                null,
                                CommitItemStatus.Accepted);
                        }

                        await finalBatch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }

                // Lock order 4: Update partition counters without touching runtime.run row lock.
                if (totalChildDiscovered > 0)
                {
                    await UpsertPartitionCountersAsync(
                        conn,
                        tx,
                        request.RunId,
                        request.PartitionId,
                        totalChildDiscovered,
                        totalChildAdmitted,
                        totalChildDuplicates,
                        ct).ConfigureAwait(false);
                }

                if (validatedPlans.Count > 0 && run.State == RunState.Pausing && run.PauseMode == PauseMode.GracefulDrain)
                {
                    needsGracefulPauseCheck = true;
                }

                // Final transaction boundary fault-injection hook right before COMMIT (R04).
                await InvokeFaultHookAsync("commit.before_tx_commit", ct).ConfigureAwait(false);

                await tx.CommitAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                await SafeRollbackAsync(tx).ConfigureAwait(false);
                throw;
            }
        }

        if (needsGracefulPauseCheck)
        {
            // Best-effort post-commit convergence with CancellationToken.None so an already-committed batch NEVER throws (WP02-F11).
            _ = await TryConvergeGracefulPauseSeparateTxAsync(request.RunId).ConfigureAwait(false);
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<int> ReleaseAsync(
        WorkerId workerId,
        IReadOnlyList<LeaseRenewalItem> items,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return 0;
        }

        var sorted = items.OrderBy(static i => i.TaskId.Value).ToArray();
        var touchedRuns = new HashSet<string>(StringComparer.Ordinal);
        var released = 0;

        await using (var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        await using (var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false))
        {
            try
            {
                // Single pipelined NpgsqlBatch restoring attempt_count = GREATEST(0, attempt_count - 1) on voluntary release (WP02-F07, WP02-F09).
                await using var batch = new NpgsqlBatch(conn, tx)
                {
                    Timeout = _options.CommandTimeoutSeconds,
                };

                foreach (var item in sorted)
                {
                    var cmd = new NpgsqlBatchCommand(
                        """
                        WITH rel AS (
                            UPDATE runtime.task
                            SET state = 1,
                                lease_owner = NULL,
                                lease_until = NULL,
                                attempt_count = GREATEST(0, attempt_count - 1),
                                updated_at = clock_timestamp()
                            WHERE task_id = @taskId
                              AND state IN (2, 3)
                              AND lease_owner = @workerId
                              AND lease_epoch = @epoch
                            RETURNING task_id, run_id
                        ),
                        upd_attempt AS (
                            UPDATE runtime.attempt a
                            SET resulting_state = 1,
                                error_category = @errCat,
                                error_summary = 'Released by worker drain',
                                completed_at = clock_timestamp()
                            FROM rel r
                            WHERE a.task_id = r.task_id
                              AND a.lease_epoch = @epoch
                              AND a.completed_at IS NULL
                        )
                        SELECT run_id FROM rel;
                        """);
                    cmd.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                    cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                    cmd.Parameters.AddWithValue("@epoch", item.LeaseEpoch.Value);
                    cmd.Parameters.AddWithValue("@errCat", (short)ErrorCategory.Cancelled);
                    batch.BatchCommands.Add(cmd);
                }

                await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
                {
                    for (var k = 0; k < sorted.Length; k++)
                    {
                        if (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            released++;
                            touchedRuns.Add(reader.GetString(0));
                        }

                        if (k + 1 < sorted.Length)
                        {
                            await reader.NextResultAsync(ct).ConfigureAwait(false);
                        }
                    }
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                await SafeRollbackAsync(tx).ConfigureAwait(false);
                throw;
            }
        }

        foreach (var affectedRun in touchedRuns)
        {
            _ = await TryConvergeGracefulPauseSeparateTxAsync(new RunId(affectedRun)).ConfigureAwait(false);
        }

        return released;
    }

    /// <inheritdoc />
    public async ValueTask<int> RecoverExpiredLeasesAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        var touchedRuns = new HashSet<string>(StringComparer.Ordinal);
        var recovered = 0;

        await using (var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        await using (var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false))
        {
            try
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    WITH expired AS (
                        SELECT task_id, run_id, lease_epoch, attempt_count, max_attempts
                        FROM runtime.task
                        WHERE partition_id = @partId
                          AND state IN (2, 3)
                          AND lease_until IS NOT NULL
                          AND lease_until <= clock_timestamp()
                        ORDER BY lease_until ASC, task_id ASC
                        LIMIT @maxCount
                        FOR UPDATE SKIP LOCKED
                    ),
                    updated_tasks AS (
                        UPDATE runtime.task t
                        SET state = CASE WHEN e.attempt_count < e.max_attempts THEN 1 ELSE 6 END,
                            lease_owner = NULL,
                            lease_until = NULL,
                            available_at = clock_timestamp(),
                            updated_at = clock_timestamp()
                        FROM expired e
                        WHERE t.task_id = e.task_id
                        RETURNING e.task_id, e.run_id, e.lease_epoch,
                                  CASE WHEN e.attempt_count < e.max_attempts THEN 1::smallint ELSE 6::smallint END AS next_state
                    ),
                    updated_attempts AS (
                        UPDATE runtime.attempt a
                        SET resulting_state = u.next_state,
                            error_category = @errCat,
                            error_summary = 'Lease expired and recovered',
                            completed_at = clock_timestamp()
                        FROM updated_tasks u
                        WHERE a.task_id = u.task_id
                          AND a.lease_epoch = u.lease_epoch
                          AND a.completed_at IS NULL
                    )
                    SELECT run_id FROM updated_tasks;
                    """,
                    conn,
                    tx);
                cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                cmd.Parameters.AddWithValue("@partId", partitionId.Value);
                cmd.Parameters.AddWithValue("@maxCount", maxCount);
                cmd.Parameters.AddWithValue("@errCat", (short)ErrorCategory.LeaseLost);

                await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        recovered++;
                        touchedRuns.Add(reader.GetString(0));
                    }
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                await SafeRollbackAsync(tx).ConfigureAwait(false);
                throw;
            }
        }

        foreach (var affectedRun in touchedRuns)
        {
            _ = await TryConvergeGracefulPauseSeparateTxAsync(new RunId(affectedRun)).ConfigureAwait(false);
        }

        return recovered;
    }

    /// <inheritdoc />
    public async ValueTask<int> PromoteDueRetryTasksAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await using var cmd = new NpgsqlCommand(
                """
                WITH due AS (
                    SELECT t.task_id
                    FROM runtime.task t
                    INNER JOIN runtime.run r ON r.run_id = t.run_id
                    WHERE t.partition_id = @partId
                      AND t.state = 5
                      AND t.available_at <= clock_timestamp()
                      AND r.state NOT IN (4, 5, 6, 7, 8)
                    ORDER BY t.available_at ASC, t.task_id ASC
                    LIMIT @maxCount
                    FOR UPDATE OF t SKIP LOCKED
                )
                UPDATE runtime.task t
                SET state = 1,
                    updated_at = clock_timestamp()
                FROM due d
                WHERE t.task_id = d.task_id;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@partId", partitionId.Value);
            cmd.Parameters.AddWithValue("@maxCount", maxCount);

            var promoted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return promoted;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        // Single consistent RepeatableRead read-only MVCC snapshot transaction (WP02-F15).
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct).ConfigureAwait(false);
        try
        {
            await using (var roCmd = new NpgsqlCommand("SET TRANSACTION READ ONLY;", conn, tx))
            {
                roCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                await roCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            var run = await ReadRunByIdAsync(conn, tx, runId, string.Empty, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

            var snapshot = await ReadProgressAsync(conn, tx, runId, run.State, run.IsContinuous, ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return snapshot;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT t.task_id, t.run_id, t.partition_id,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7::smallint ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until,
                   t.available_at, t.attempt_count, t.max_attempts, t.spec_json, t.created_at, t.updated_at
            FROM runtime.task t
            INNER JOIN runtime.run r ON r.run_id = t.run_id
            WHERE t.task_id = @taskId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadTaskRecord(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskRecord>> QueryTasksAsync(TaskQueryFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        if (!filter.RunId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(filter));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(filter.Limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT t.task_id, t.run_id, t.partition_id,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7::smallint ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until,
                   t.available_at, t.attempt_count, t.max_attempts, t.spec_json, t.created_at, t.updated_at
            FROM runtime.task t
            INNER JOIN runtime.run r ON r.run_id = t.run_id
            WHERE t.run_id = @runId
              AND (@state IS NULL OR (CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7::smallint ELSE t.state END) = @state)
              AND (@afterId IS NULL OR t.task_id > @afterId)
            ORDER BY t.task_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", filter.RunId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@state", NpgsqlDbType.Smallint)
        {
            Value = filter.State.HasValue ? (short)filter.State.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@afterId", NpgsqlDbType.Bigint)
        {
            Value = filter.AfterTaskId is { IsValid: true } aid ? aid.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@limit", filter.Limit);

        var rows = new List<TaskRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadTaskRecord(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<StoredResultRecord>> QueryResultsAsync(
        ResultQueryFilter filter,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        if (!filter.RunId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(filter));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(filter.Limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT result_seq, run_id, task_id, result_key, schema_name, schema_version,
                   payload_utf8, business_key, content_hash, created_at
            FROM runtime.result
            WHERE run_id = @runId
              AND (@taskId IS NULL OR task_id = @taskId)
              AND (@bkey IS NULL OR business_key = @bkey)
              AND (@afterSeq IS NULL OR result_seq > @afterSeq)
            ORDER BY result_seq ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", filter.RunId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint)
        {
            Value = filter.TaskId is { IsValid: true } tid ? tid.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@bkey", NpgsqlDbType.Text)
        {
            Value = filter.BusinessKey is not null ? filter.BusinessKey : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@afterSeq", NpgsqlDbType.Bigint)
        {
            Value = filter.AfterSequence.HasValue ? filter.AfterSequence.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@limit", filter.Limit);

        var rows = new List<StoredResultRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new StoredResultRecord(
                reader.GetInt64(0),
                new RunId(reader.GetString(1)),
                new GlobalTaskId(reader.GetInt64(2)),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt32(5),
                reader.GetFieldValue<byte[]>(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.IsDBNull(8) ? null : reader.GetString(8),
                reader.GetFieldValue<DateTimeOffset>(9)));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AttemptRecord>> QueryAttemptsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT task_id, lease_epoch, worker_id, resulting_state, error_category,
                   error_summary, started_at, completed_at
            FROM runtime.attempt
            WHERE task_id = @taskId
            ORDER BY lease_epoch ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        var rows = new List<AttemptRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new AttemptRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                new AttemptEpoch(reader.GetInt64(1)),
                new WorkerId(reader.GetString(2)),
                (TaskState)reader.GetInt16(3),
                (ErrorCategory)reader.GetInt16(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.GetFieldValue<DateTimeOffset>(6),
                reader.IsDBNull(7) ? null : reader.GetFieldValue<DateTimeOffset>(7)));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<StoredCheckpointRecord>> QueryCheckpointsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT task_id, checkpoint_kind, version, payload_utf8, cursor_value, updated_at
            FROM runtime.checkpoint
            WHERE task_id = @taskId
            ORDER BY checkpoint_kind ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        var rows = new List<StoredCheckpointRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new StoredCheckpointRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                reader.GetString(1),
                reader.GetInt64(2),
                reader.GetFieldValue<byte[]>(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetFieldValue<DateTimeOffset>(5)));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<OutboxMessage>> QueryOutboxAsync(
        RunId runId,
        int limit = 100,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT event_id, topic, event_type, payload_utf8, partition_key, created_at, delivery_attempts
            FROM events.outbox
            WHERE run_id = @runId
            ORDER BY created_at ASC, event_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@limit", limit);

        var rows = new List<OutboxMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new OutboxMessage(
                new EventId(reader.GetString(0)),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetFieldValue<byte[]>(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetFieldValue<DateTimeOffset>(5),
                reader.GetInt32(6)));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<ReplayTaskResult> ReplayTaskAsync(
        GlobalTaskId taskId,
        int additionalAttempts = 1,
        string? auditReason = null,
        CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(additionalAttempts);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Step 1: Unlocked lookup of immutable run_id so we NEVER lock runtime.task before runtime.run (WP02-F02).
            string? runIdStr;
            await using (var lookupCmd = new NpgsqlCommand(
                "SELECT run_id FROM runtime.task WHERE task_id = @taskId;",
                conn,
                tx))
            {
                lookupCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                lookupCmd.Parameters.AddWithValue("@taskId", taskId.Value);
                runIdStr = await lookupCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
            }

            if (runIdStr is null)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new ReplayTaskResult(taskId, false, TaskState.Dead, 0, "Task not found.");
            }

            // Lock order 1: runtime.run FOR SHARE (prevents AB-BA deadlock 40P01 against CancelRunAsync/PauseRunAsync FOR UPDATE!).
            RunState runState;
            await using (var runCmd = new NpgsqlCommand(
                "SELECT state FROM runtime.run WHERE run_id = @runId FOR SHARE;",
                conn,
                tx))
            {
                runCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                runCmd.Parameters.AddWithValue("@runId", runIdStr);
                var scalar = await runCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is null || scalar is DBNull)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return new ReplayTaskResult(taskId, false, TaskState.Dead, 0, "Owning Run not found.");
                }

                runState = (RunState)Convert.ToInt16(scalar, System.Globalization.CultureInfo.InvariantCulture);
            }

            // Lock order 2: runtime.task FOR UPDATE.
            TaskState currentState;
            int attemptCount;
            int maxAttempts;
            await using (var readCmd = new NpgsqlCommand(
                "SELECT state, attempt_count, max_attempts FROM runtime.task WHERE task_id = @taskId AND run_id = @runId FOR UPDATE;",
                conn,
                tx))
            {
                readCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                readCmd.Parameters.AddWithValue("@taskId", taskId.Value);
                readCmd.Parameters.AddWithValue("@runId", runIdStr);
                await using var reader = await readCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return new ReplayTaskResult(taskId, false, TaskState.Dead, 0, "Task not found.");
                }

                currentState = (TaskState)reader.GetInt16(0);
                attemptCount = reader.GetInt32(1);
                maxAttempts = reader.GetInt32(2);
            }

            if (RunStateMachine.IsTerminal(runState) || runState == RunState.Cancelling)
            {
                var effectiveState = runState is RunState.Cancelled or RunState.Cancelling &&
                                     currentState is TaskState.Blocked or TaskState.Ready or TaskState.RetryWait
                    ? TaskState.Cancelled
                    : currentState;
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new ReplayTaskResult(
                    taskId,
                    false,
                    effectiveState,
                    maxAttempts,
                    $"Cannot replay task on Run '{runIdStr}' in terminal/cancelling state '{runState}'.");
            }

            if (currentState is not (TaskState.Dead or TaskState.Cancelled))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new ReplayTaskResult(
                    taskId,
                    false,
                    currentState,
                    maxAttempts,
                    $"Only Dead or Cancelled tasks can be replayed (current state: {currentState}).");
            }

            var newMaxAttempts = Math.Max(maxAttempts, attemptCount) + additionalAttempts;
            var dbNow = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);
            var replayEventId = new EventId($"replay-{taskId.Value}-{Guid.NewGuid():N}");
            var payload = PostgresTaskSerialization.SerializeReplayAuditPayload(
                taskId,
                currentState,
                newMaxAttempts,
                auditReason);

            await using (var batch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds })
            {
                var updateCmd = new NpgsqlBatchCommand(
                    """
                    UPDATE runtime.task
                    SET state = 1,
                        lease_owner = NULL,
                        lease_until = NULL,
                        available_at = clock_timestamp(),
                        max_attempts = @newMax,
                        updated_at = clock_timestamp()
                    WHERE task_id = @taskId;
                    """);
                updateCmd.Parameters.AddWithValue("@newMax", newMaxAttempts);
                updateCmd.Parameters.AddWithValue("@taskId", taskId.Value);
                batch.BatchCommands.Add(updateCmd);

                batch.BatchCommands.Add(BuildInsertOutboxCommand(
                    new RunId(runIdStr),
                    taskId,
                    new EventEmission(replayEventId, "task.replayed", 1, payload, dbNow, runIdStr)));

                await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new ReplayTaskResult(taskId, true, TaskState.Ready, newMaxAttempts);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _internalIdPool?.Dispose();
        _dataSource.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        _internalIdPool?.Dispose();
        await _dataSource.DisposeAsync().ConfigureAwait(false);
    }

    private ValueTask<IReadOnlyList<GlobalTaskId>> AllocateTaskIdsOutsideTxAsync(int count, CancellationToken ct) =>
        _externalIdAllocator is not null
            ? _externalIdAllocator.AllocateTaskIdsAsync(_options.IdNamespace, count, ct)
            : _internalIdPool!.AllocateBatchAsync(count, ct);

    private async ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitItemsInTransactionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunRow run,
        PartitionId partitionId,
        IReadOnlyList<TaskSubmissionItem> items,
        IReadOnlyList<GlobalTaskId>? preallocatedIds,
        CancellationToken ct)
    {
        var dbNowUtc = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);

        var prepared = new PreparedSubmission[items.Count];
        var distinctBuckets = new SortedDictionary<string, DedupKey>(StringComparer.Ordinal);

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            if (item.InitialState is not (TaskState.Ready or TaskState.Blocked))
            {
                prepared[i] = PreparedSubmission.Invalid($"Invalid initial TaskState '{item.InitialState}'.");
                continue;
            }

            var boundSpec = item.Spec.SpiderId is { IsValid: true } && !string.IsNullOrWhiteSpace(item.Spec.SpiderVersionHash)
                ? item.Spec
                : item.Spec.WithBinding(run.SpiderId, run.PackageVersion.ContentHash);

            DedupKey? dedupKey = boundSpec.DedupPolicy == DedupPolicy.None
                ? null
                : (item.DedupKey ?? PostgresTaskSerialization.DeriveCanonicalDedupKey(run.TenantId, run.RunId, boundSpec));

            string? lockKey = null;
            if (dedupKey is not null)
            {
                lockKey = PostgresTaskSerialization.BuildDedupBucketLockKey(dedupKey);
                distinctBuckets.TryAdd(lockKey, dedupKey);
            }

            prepared[i] = new PreparedSubmission(
                Valid: true,
                RejectionReason: null,
                Spec: boundSpec,
                DedupKey: dedupKey,
                BucketLockKey: lockKey,
                ExplicitTaskId: item.ExplicitTaskId,
                InitialState: item.InitialState,
                MaxAttempts: Math.Max(1, item.MaxAttempts));
        }

        // Acquire ALL per-bucket pg_advisory_xact_locks in ONE sorted set-based query and load ALL buckets in ONE query (WP02-F09).
        Dictionary<string, DedupBucketState> bucketStates;
        if (distinctBuckets.Count > 0)
        {
            await AcquireAdvisoryXactLocksBatchAsync(conn, tx, [.. distinctBuckets.Keys], ct).ConfigureAwait(false);
            bucketStates = await LoadDedupBucketsBatchAsync(conn, tx, distinctBuckets, ct).ConfigureAwait(false);
        }
        else
        {
            bucketStates = new Dictionary<string, DedupBucketState>(StringComparer.Ordinal);
        }

        var preallocIdx = 0;
        var results = new TaskSubmissionResult[items.Count];
        var acceptedTasks = new List<AcceptedTaskRow>(items.Count);
        var acceptedKeys = new List<AcceptedKeyRow>(items.Count);
        long duplicates = 0;

        for (var i = 0; i < prepared.Length; i++)
        {
            var entry = prepared[i];
            if (!entry.Valid)
            {
                results[i] = new TaskSubmissionResult(null, false, false, entry.RejectionReason);
                continue;
            }

            var taskId = entry.ExplicitTaskId ?? preallocatedIds![preallocIdx++];

            if (entry.DedupKey is not null)
            {
                var bucket = bucketStates[entry.BucketLockKey!];
                if (bucket.ContainsExactKey(entry.DedupKey.CanonicalKey.Span, out var existingTaskId))
                {
                    duplicates++;
                    results[i] = new TaskSubmissionResult(existingTaskId, false, true);
                    continue;
                }

                var collisionOrdinal = bucket.ReserveNextOrdinal(entry.DedupKey.CanonicalKey.ToArray(), taskId);
                acceptedKeys.Add(new AcceptedKeyRow(entry.DedupKey, collisionOrdinal, taskId));
            }

            acceptedTasks.Add(new AcceptedTaskRow(
                taskId,
                entry.Spec!,
                entry.InitialState,
                entry.MaxAttempts,
                entry.Spec!.ParentTaskId,
                entry.Spec.ChildOrdinal));

            results[i] = new TaskSubmissionResult(taskId, true, false);
        }

        if (acceptedTasks.Count >= _options.BulkCopyThreshold)
        {
            await InsertTasksAndKeysViaBinaryCopyAsync(
                conn,
                tx,
                run.RunId,
                partitionId,
                acceptedTasks,
                acceptedKeys,
                dbNowUtc,
                ct).ConfigureAwait(false);
            Interlocked.Increment(ref _bulkCopyBatchCount);
        }
        else if (acceptedTasks.Count > 0)
        {
            await InsertTasksAndKeysViaBatchAsync(
                conn,
                tx,
                run.RunId,
                partitionId,
                acceptedTasks,
                acceptedKeys,
                dbNowUtc,
                ct).ConfigureAwait(false);
        }

        await UpsertPartitionCountersAsync(
            conn,
            tx,
            run.RunId,
            partitionId,
            items.Count,
            acceptedTasks.Count,
            duplicates,
            ct).ConfigureAwait(false);

        return results;
    }

    private async ValueTask InsertTasksAndKeysViaBinaryCopyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        PartitionId partitionId,
        List<AcceptedTaskRow> tasks,
        List<AcceptedKeyRow> keys,
        DateTimeOffset dbNowUtc,
        CancellationToken ct)
    {
        await using (var createTempCmd = new NpgsqlCommand(
            """
            DROP TABLE IF EXISTS pg_temp.staging_submit_tasks;
            CREATE TEMP TABLE pg_temp.staging_submit_tasks (
                task_id BIGINT NOT NULL,
                run_id TEXT NOT NULL,
                partition_id INTEGER NOT NULL,
                source_id TEXT NOT NULL,
                task_kind SMALLINT NOT NULL,
                state SMALLINT NOT NULL,
                priority_bucket SMALLINT NOT NULL,
                available_at TIMESTAMPTZ NOT NULL,
                deadline_at TIMESTAMPTZ NULL,
                max_attempts INTEGER NOT NULL,
                parent_task_id BIGINT NULL,
                child_ordinal BIGINT NULL,
                business_key TEXT NULL,
                operation_name TEXT NULL,
                handler_name TEXT NULL,
                spec_json BYTEA NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            ) ON COMMIT DROP;

            DROP TABLE IF EXISTS pg_temp.staging_submit_keys;
            CREATE TEMP TABLE pg_temp.staging_submit_keys (
                tenant_id TEXT NOT NULL,
                dedup_scope TEXT NOT NULL,
                source_id TEXT NOT NULL,
                auth_scope TEXT NOT NULL,
                task_kind SMALLINT NOT NULL,
                normalizer_version INTEGER NOT NULL,
                fingerprint_hi BIGINT NOT NULL,
                fingerprint_lo BIGINT NOT NULL,
                collision_ordinal INTEGER NOT NULL,
                canonical_key_bytes BYTEA NOT NULL,
                task_id BIGINT NOT NULL,
                run_id TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            ) ON COMMIT DROP;
            """,
            conn,
            tx))
        {
            createTempCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            await createTempCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        var nowUtcDateTime = dbNowUtc.UtcDateTime;

        await using (var taskWriter = await conn.BeginBinaryImportAsync(
            """
            COPY pg_temp.staging_submit_tasks (
                task_id, run_id, partition_id, source_id, task_kind, state,
                priority_bucket, available_at, deadline_at, max_attempts,
                parent_task_id, child_ordinal, business_key, operation_name, handler_name, spec_json, created_at
            ) FROM STDIN (FORMAT BINARY)
            """,
            ct).ConfigureAwait(false))
        {
            foreach (var row in tasks)
            {
                var specBytes = PostgresTaskSerialization.SerializeSpec(row.Spec);
                var availUtc = (row.Spec.DueAtUtc ?? dbNowUtc).UtcDateTime;
                var sourceId = string.IsNullOrWhiteSpace(row.Spec.SourceId) ? "default" : row.Spec.SourceId;

                await taskWriter.StartRowAsync(ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(row.TaskId.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(runId.Value, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(partitionId.Value, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(sourceId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync((short)row.Spec.TaskKind, NpgsqlDbType.Smallint, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync((short)row.InitialState, NpgsqlDbType.Smallint, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync((short)row.Spec.Priority, NpgsqlDbType.Smallint, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(availUtc, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);

                if (row.Spec.DeadlineUtc.HasValue)
                {
                    await taskWriter.WriteAsync(row.Spec.DeadlineUtc.Value.UtcDateTime, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);
                }
                else
                {
                    await taskWriter.WriteNullAsync(ct).ConfigureAwait(false);
                }

                await taskWriter.WriteAsync(row.MaxAttempts, NpgsqlDbType.Integer, ct).ConfigureAwait(false);

                if (row.ParentTaskId is { IsValid: true } pid)
                {
                    await taskWriter.WriteAsync(pid.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                }
                else
                {
                    await taskWriter.WriteNullAsync(ct).ConfigureAwait(false);
                }

                if (row.ChildOrdinal.HasValue)
                {
                    await taskWriter.WriteAsync(row.ChildOrdinal.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                }
                else
                {
                    await taskWriter.WriteNullAsync(ct).ConfigureAwait(false);
                }

                if (row.Spec.BusinessKey is not null)
                {
                    await taskWriter.WriteAsync(row.Spec.BusinessKey, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                }
                else
                {
                    await taskWriter.WriteNullAsync(ct).ConfigureAwait(false);
                }

                if (row.Spec.OperationId is not null)
                {
                    await taskWriter.WriteAsync(row.Spec.OperationId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                }
                else
                {
                    await taskWriter.WriteNullAsync(ct).ConfigureAwait(false);
                }

                if (row.Spec.HandlerId is not null)
                {
                    await taskWriter.WriteAsync(row.Spec.HandlerId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                }
                else
                {
                    await taskWriter.WriteNullAsync(ct).ConfigureAwait(false);
                }

                await taskWriter.WriteAsync(specBytes, NpgsqlDbType.Bytea, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(nowUtcDateTime, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);
            }

            await taskWriter.CompleteAsync(ct).ConfigureAwait(false);
        }

        if (keys.Count > 0)
        {
            await using var keyWriter = await conn.BeginBinaryImportAsync(
                """
                COPY pg_temp.staging_submit_keys (
                    tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                    normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                    canonical_key_bytes, task_id, run_id, created_at
                ) FROM STDIN (FORMAT BINARY)
                """,
                ct).ConfigureAwait(false);

            foreach (var keyRow in keys)
            {
                var (fpHi, fpLo) = PostgresTaskSerialization.SplitFingerprint(keyRow.Key.Fingerprint128);
                await keyWriter.StartRowAsync(ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.Key.TenantId.Value, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.Key.Scope, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.Key.SourceId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.Key.AuthorizationScope, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync((short)keyRow.Key.TaskKind, NpgsqlDbType.Smallint, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.Key.NormalizerVersion, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(fpHi, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(fpLo, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.CollisionOrdinal, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.Key.CanonicalKey.ToArray(), NpgsqlDbType.Bytea, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(keyRow.TaskId.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(runId.Value, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await keyWriter.WriteAsync(nowUtcDateTime, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);
            }

            await keyWriter.CompleteAsync(ct).ConfigureAwait(false);
        }

        await using var mergeCmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.task (
                task_id, run_id, partition_id, source_id, task_kind, state,
                priority_bucket, available_at, deadline_at,
                lease_owner, lease_epoch, lease_until,
                attempt_count, max_attempts, parent_task_id, child_ordinal,
                business_key, operation_name, handler_name, spec_json, created_at, updated_at
            )
            SELECT
                task_id, run_id, partition_id, source_id, task_kind, state,
                priority_bucket, available_at, deadline_at,
                NULL, 0, NULL,
                0, max_attempts, parent_task_id, child_ordinal,
                business_key, operation_name, handler_name, spec_json, created_at, created_at
            FROM pg_temp.staging_submit_tasks;

            INSERT INTO frontier.key_index (
                tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                canonical_key_bytes, task_id, run_id, created_at
            )
            SELECT
                tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                canonical_key_bytes, task_id, run_id, created_at
            FROM pg_temp.staging_submit_keys;
            """,
            conn,
            tx);
        mergeCmd.CommandTimeout = _options.CommandTimeoutSeconds;
        await mergeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask InsertTasksAndKeysViaBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        PartitionId partitionId,
        List<AcceptedTaskRow> tasks,
        List<AcceptedKeyRow> keys,
        DateTimeOffset dbNowUtc,
        CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(conn, tx)
        {
            Timeout = _options.CommandTimeoutSeconds,
        };

        foreach (var row in tasks)
        {
            var specBytes = PostgresTaskSerialization.SerializeSpec(row.Spec);
            var availAt = row.Spec.DueAtUtc ?? dbNowUtc;
            var sourceId = string.IsNullOrWhiteSpace(row.Spec.SourceId) ? "default" : row.Spec.SourceId;

            var cmd = new NpgsqlBatchCommand(
                """
                INSERT INTO runtime.task (
                    task_id, run_id, partition_id, source_id, task_kind, state,
                    priority_bucket, available_at, deadline_at,
                    lease_owner, lease_epoch, lease_until,
                    attempt_count, max_attempts, parent_task_id, child_ordinal,
                    business_key, operation_name, handler_name, spec_json, created_at, updated_at
                ) VALUES (
                    @taskId, @runId, @partId, @sourceId, @kind, @state,
                    @priority, @avail, @deadline,
                    NULL, 0, NULL,
                    0, @maxAttempts, @parentId, @childOrd,
                    @bkey, @opName, @handlerName, @specJson, @now, @now
                );
                """);
            cmd.Parameters.AddWithValue("@taskId", row.TaskId.Value);
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@partId", partitionId.Value);
            cmd.Parameters.AddWithValue("@sourceId", sourceId);
            cmd.Parameters.AddWithValue("@kind", (short)row.Spec.TaskKind);
            cmd.Parameters.AddWithValue("@state", (short)row.InitialState);
            cmd.Parameters.AddWithValue("@priority", (short)row.Spec.Priority);
            cmd.Parameters.AddWithValue("@avail", availAt);
            cmd.Parameters.Add(new NpgsqlParameter("@deadline", NpgsqlDbType.TimestampTz)
            {
                Value = row.Spec.DeadlineUtc.HasValue ? row.Spec.DeadlineUtc.Value : DBNull.Value,
            });
            cmd.Parameters.AddWithValue("@maxAttempts", row.MaxAttempts);
            cmd.Parameters.Add(new NpgsqlParameter("@parentId", NpgsqlDbType.Bigint)
            {
                Value = row.ParentTaskId is { IsValid: true } pid ? pid.Value : DBNull.Value,
            });
            cmd.Parameters.Add(new NpgsqlParameter("@childOrd", NpgsqlDbType.Bigint)
            {
                Value = row.ChildOrdinal.HasValue ? row.ChildOrdinal.Value : DBNull.Value,
            });
            cmd.Parameters.Add(new NpgsqlParameter("@bkey", NpgsqlDbType.Text)
            {
                Value = row.Spec.BusinessKey is not null ? row.Spec.BusinessKey : DBNull.Value,
            });
            cmd.Parameters.Add(new NpgsqlParameter("@opName", NpgsqlDbType.Text)
            {
                Value = row.Spec.OperationId is not null ? row.Spec.OperationId : DBNull.Value,
            });
            cmd.Parameters.Add(new NpgsqlParameter("@handlerName", NpgsqlDbType.Text)
            {
                Value = row.Spec.HandlerId is not null ? row.Spec.HandlerId : DBNull.Value,
            });
            cmd.Parameters.AddWithValue("@specJson", specBytes);
            cmd.Parameters.AddWithValue("@now", dbNowUtc);
            batch.BatchCommands.Add(cmd);
        }

        foreach (var keyRow in keys)
        {
            var (fpHi, fpLo) = PostgresTaskSerialization.SplitFingerprint(keyRow.Key.Fingerprint128);
            var cmd = new NpgsqlBatchCommand(
                """
                INSERT INTO frontier.key_index (
                    tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                    normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                    canonical_key_bytes, task_id, run_id, created_at
                ) VALUES (
                    @tenant, @scope, @source, @auth, @kind,
                    @ver, @fpHi, @fpLo, @ord,
                    @bytes, @taskId, @runId, @now
                );
                """);
            cmd.Parameters.AddWithValue("@tenant", keyRow.Key.TenantId.Value);
            cmd.Parameters.AddWithValue("@scope", keyRow.Key.Scope);
            cmd.Parameters.AddWithValue("@source", keyRow.Key.SourceId);
            cmd.Parameters.AddWithValue("@auth", keyRow.Key.AuthorizationScope);
            cmd.Parameters.AddWithValue("@kind", (short)keyRow.Key.TaskKind);
            cmd.Parameters.AddWithValue("@ver", keyRow.Key.NormalizerVersion);
            cmd.Parameters.AddWithValue("@fpHi", fpHi);
            cmd.Parameters.AddWithValue("@fpLo", fpLo);
            cmd.Parameters.AddWithValue("@ord", keyRow.CollisionOrdinal);
            cmd.Parameters.AddWithValue("@bytes", keyRow.Key.CanonicalKey.ToArray());
            cmd.Parameters.AddWithValue("@taskId", keyRow.TaskId.Value);
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@now", dbNowUtc);
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask AcquireAdvisoryXactLockAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string lockKey,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended(@key, 0));", conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@key", lockKey);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask AcquireAdvisoryXactLocksBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string[] sortedLockKeys,
        CancellationToken ct)
    {
        if (sortedLockKeys.Length == 0)
        {
            return;
        }

        // Acquires all advisory transaction locks strictly in ascending ordinal order in ONE round-trip (WP02-F09).
        await using var cmd = new NpgsqlCommand(
            """
            SELECT pg_advisory_xact_lock(hashtextextended(s.k, 0))
            FROM (
                SELECT u.k
                FROM unnest(@keys) WITH ORDINALITY AS u(k, ord)
                ORDER BY u.ord
            ) s;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@keys", NpgsqlDbType.Array | NpgsqlDbType.Text)
        {
            Value = sortedLockKeys,
        });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<Dictionary<string, DedupBucketState>> LoadDedupBucketsBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SortedDictionary<string, DedupKey> distinctBuckets,
        CancellationToken ct)
    {
        var count = distinctBuckets.Count;
        var tenants = new string[count];
        var scopes = new string[count];
        var sources = new string[count];
        var auths = new string[count];
        var kinds = new short[count];
        var vers = new int[count];
        var fpHis = new long[count];
        var fpLos = new long[count];
        var states = new Dictionary<string, DedupBucketState>(count, StringComparer.Ordinal);

        var idx = 0;
        foreach (var (lockKey, key) in distinctBuckets)
        {
            var (hi, lo) = PostgresTaskSerialization.SplitFingerprint(key.Fingerprint128);
            tenants[idx] = key.TenantId.Value;
            scopes[idx] = key.Scope;
            sources[idx] = key.SourceId;
            auths[idx] = key.AuthorizationScope;
            kinds[idx] = (short)key.TaskKind;
            vers[idx] = key.NormalizerVersion;
            fpHis[idx] = hi;
            fpLos[idx] = lo;
            states[lockKey] = new DedupBucketState();
            idx++;
        }

        // Single set-based join fetching all existing bucket entries across the entire batch (WP02-F09).
        await using var cmd = new NpgsqlCommand(
            """
            WITH probes AS (
                SELECT *
                FROM unnest(
                    @tenants, @scopes, @sources, @auths,
                    @kinds, @vers, @fpHis, @fpLos
                ) AS p(tenant_id, dedup_scope, source_id, auth_scope, task_kind, normalizer_version, fingerprint_hi, fingerprint_lo)
            )
            SELECT k.tenant_id, k.dedup_scope, k.source_id, k.auth_scope, k.task_kind,
                   k.normalizer_version, k.fingerprint_hi, k.fingerprint_lo,
                   k.collision_ordinal, k.canonical_key_bytes, k.task_id
            FROM frontier.key_index k
            INNER JOIN probes p
                ON k.tenant_id = p.tenant_id
               AND k.dedup_scope = p.dedup_scope
               AND k.source_id = p.source_id
               AND k.auth_scope = p.auth_scope
               AND k.task_kind = p.task_kind
               AND k.normalizer_version = p.normalizer_version
               AND k.fingerprint_hi = p.fingerprint_hi
               AND k.fingerprint_lo = p.fingerprint_lo
            ORDER BY k.collision_ordinal ASC;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = tenants });
        cmd.Parameters.Add(new NpgsqlParameter("@scopes", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = scopes });
        cmd.Parameters.Add(new NpgsqlParameter("@sources", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = sources });
        cmd.Parameters.Add(new NpgsqlParameter("@auths", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = auths });
        cmd.Parameters.Add(new NpgsqlParameter("@kinds", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = kinds });
        cmd.Parameters.Add(new NpgsqlParameter("@vers", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = vers });
        cmd.Parameters.Add(new NpgsqlParameter("@fpHis", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = fpHis });
        cmd.Parameters.Add(new NpgsqlParameter("@fpLos", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = fpLos });

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var lockKey = PostgresTaskSerialization.BuildDedupBucketLockKey(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetInt16(4),
                reader.GetInt32(5),
                reader.GetInt64(6),
                reader.GetInt64(7));
            var ordinal = reader.GetInt32(8);
            var bytes = reader.GetFieldValue<byte[]>(9);
            var taskId = new GlobalTaskId(reader.GetInt64(10));

            if (states.TryGetValue(lockKey, out var bucket))
            {
                bucket.AddExisting(ordinal, bytes, taskId);
            }
        }

        return states;
    }

    private async ValueTask<Dictionary<long, TaskFenceRow>> LockTasksForCommitBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        long[] sortedTaskIds,
        CancellationToken ct)
    {
        var map = new Dictionary<long, TaskFenceRow>(sortedTaskIds.Length);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT task_id, state, lease_owner, lease_epoch,
                   (lease_until IS NOT NULL AND lease_until > clock_timestamp()) AS lease_valid,
                   attempt_count, max_attempts
            FROM runtime.task
            WHERE run_id = @runId
              AND task_id = ANY(@taskIds)
            ORDER BY task_id ASC
            FOR UPDATE;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@taskIds", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = sortedTaskIds });

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var id = reader.GetInt64(0);
            map[id] = new TaskFenceRow(
                (TaskState)reader.GetInt16(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3),
                reader.GetBoolean(4),
                reader.GetInt32(5),
                reader.GetInt32(6));
        }

        return map;
    }

    private async ValueTask<Dictionary<(long TaskId, long Epoch, string WorkerId, string IdempotencyKey), TaskState>> LoadCompletedAttemptsBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        long[] taskIds,
        CancellationToken ct)
    {
        var map = new Dictionary<(long, long, string, string), TaskState>();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT task_id, lease_epoch, worker_id, commit_idempotency_key, resulting_state
            FROM runtime.attempt
            WHERE task_id = ANY(@taskIds)
              AND commit_idempotency_key IS NOT NULL
              AND completed_at IS NOT NULL;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@taskIds", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = taskIds });

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var key = (reader.GetInt64(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3));
            map[key] = (TaskState)reader.GetInt16(4);
        }

        return map;
    }

    private async ValueTask<Dictionary<long, HashSet<long>>> LoadExistingChildOrdinalsBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        long[] parentIds,
        CancellationToken ct)
    {
        var map = new Dictionary<long, HashSet<long>>(parentIds.Length);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT parent_task_id, child_ordinal
            FROM runtime.task
            WHERE parent_task_id = ANY(@parentIds)
              AND child_ordinal IS NOT NULL;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@parentIds", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = parentIds });

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var parentId = reader.GetInt64(0);
            var ordinal = reader.GetInt64(1);
            if (!map.TryGetValue(parentId, out var set))
            {
                set = [];
                map[parentId] = set;
            }

            set.Add(ordinal);
        }

        return map;
    }

    private async ValueTask<string?> CheckPartitionOwnerEpochAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        long expectedOwnerEpoch,
        bool requireActiveForClaim,
        CancellationToken ct)
    {
        // Strictly locks cluster.partition FOR SHARE right after runtime.run FOR SHARE and before runtime.task FOR UPDATE
        // so concurrent partition ownership transfers (FOR UPDATE) linearize cleanly with claims and commits (R15).
        await using var cmd = new NpgsqlCommand(
            """
            SELECT owner_id,
                   owner_epoch,
                   (lease_until IS NULL OR lease_until <= clock_timestamp()) AS lease_expired,
                   phase
            FROM cluster.partition
            WHERE partition_id = @partId
            FOR SHARE;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return $"Partition {partitionId} is not registered in cluster.partition.";
        }

        var ownerId = reader.IsDBNull(0) ? null : reader.GetString(0);
        var actualEpoch = reader.GetInt64(1);
        var leaseExpired = reader.GetBoolean(2);
        var phase = (RebalancePhase)reader.GetInt16(3);

        if (string.IsNullOrEmpty(ownerId))
        {
            return $"Partition {partitionId} has no active owner.";
        }

        if (actualEpoch != expectedOwnerEpoch)
        {
            return $"Stale partition owner epoch for partition {partitionId}: expected {actualEpoch}, got {expectedOwnerEpoch}.";
        }

        if (leaseExpired)
        {
            return $"Partition {partitionId} lease is missing or expired at epoch {actualEpoch}.";
        }

        if (phase is RebalancePhase.Expired or RebalancePhase.Fenced)
        {
            return $"Partition {partitionId} is fenced in phase '{phase}'.";
        }

        if (requireActiveForClaim && phase != RebalancePhase.Active)
        {
            return $"Partition {partitionId} is in phase '{phase}' and cannot accept new task claims.";
        }

        if (!requireActiveForClaim &&
            phase is RebalancePhase.Checkpointed or RebalancePhase.OwnerTransferred or RebalancePhase.Recovering)
        {
            return $"Partition {partitionId} is in phase '{phase}' and cannot accept commits until Active.";
        }

        return null;
    }

    private async ValueTask InsertResultsIdempotentBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        List<(GlobalTaskId TaskId, ResultEmission Result)> entries,
        CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds };
        foreach (var (taskId, r) in entries)
        {
            var cmd = new NpgsqlBatchCommand(
                """
                INSERT INTO runtime.result (
                    run_id, task_id, result_key, schema_name, schema_version,
                    payload_utf8, business_key, content_hash, created_at
                ) VALUES (
                    @runId, @taskId, @resultKey, @schemaName, @schemaVer,
                    @payload, @bkey, @hash, clock_timestamp()
                )
                ON CONFLICT (task_id, result_key, schema_version) DO NOTHING;
                """);
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@taskId", taskId.Value);
            cmd.Parameters.AddWithValue("@resultKey", r.ResultKey);
            cmd.Parameters.AddWithValue("@schemaName", r.SchemaName);
            cmd.Parameters.AddWithValue("@schemaVer", r.SchemaVersion);
            cmd.Parameters.AddWithValue("@payload", r.PayloadUtf8.ToArray());
            cmd.Parameters.Add(new NpgsqlParameter("@bkey", NpgsqlDbType.Text)
            {
                Value = r.BusinessKey is not null ? r.BusinessKey : DBNull.Value,
            });
            cmd.Parameters.Add(new NpgsqlParameter("@hash", NpgsqlDbType.Text)
            {
                Value = r.ContentHash is not null ? r.ContentHash : DBNull.Value,
            });
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static NpgsqlBatchCommand BuildUpsertCheckpointCommand(GlobalTaskId taskId, CheckpointUpdate cp)
    {
        var cmd = new NpgsqlBatchCommand(
            """
            INSERT INTO runtime.checkpoint (
                task_id, checkpoint_kind, version, payload_utf8, cursor_value, updated_at
            ) VALUES (
                @taskId, @kind, @ver, @payload, @cursor, clock_timestamp()
            )
            ON CONFLICT (task_id, checkpoint_kind) DO UPDATE SET
                version = CASE WHEN EXCLUDED.version >= runtime.checkpoint.version THEN EXCLUDED.version ELSE runtime.checkpoint.version END,
                payload_utf8 = CASE WHEN EXCLUDED.version >= runtime.checkpoint.version THEN EXCLUDED.payload_utf8 ELSE runtime.checkpoint.payload_utf8 END,
                cursor_value = CASE WHEN EXCLUDED.version >= runtime.checkpoint.version THEN EXCLUDED.cursor_value ELSE runtime.checkpoint.cursor_value END,
                updated_at = clock_timestamp();
            """);
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@kind", cp.CheckpointKind);
        cmd.Parameters.AddWithValue("@ver", cp.Version);
        cmd.Parameters.AddWithValue("@payload", cp.PayloadUtf8.ToArray());
        cmd.Parameters.Add(new NpgsqlParameter("@cursor", NpgsqlDbType.Text)
        {
            Value = cp.Cursor is not null ? cp.Cursor : DBNull.Value,
        });
        return cmd;
    }

    private static NpgsqlBatchCommand BuildInsertOutboxCommand(RunId runId, GlobalTaskId? taskId, EventEmission evt)
    {
        var cmd = new NpgsqlBatchCommand(
            """
            INSERT INTO events.outbox (
                event_id, run_id, task_id, topic, event_type, schema_version,
                payload_utf8, partition_key, status, delivery_attempts, next_attempt_at, created_at
            ) VALUES (
                @eventId, @runId, @taskId, @topic, @eventType, @schemaVer,
                @payload, @partKey, 0, 0, clock_timestamp(), @createdAt
            )
            ON CONFLICT (event_id) DO NOTHING;
            """);
        cmd.Parameters.AddWithValue("@eventId", evt.EventId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@taskId", NpgsqlDbType.Bigint)
        {
            Value = taskId is { IsValid: true } tid ? tid.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@topic", evt.EventType);
        cmd.Parameters.AddWithValue("@eventType", evt.EventType);
        cmd.Parameters.AddWithValue("@schemaVer", evt.SchemaVersion);
        cmd.Parameters.AddWithValue("@payload", evt.PayloadUtf8.ToArray());
        cmd.Parameters.Add(new NpgsqlParameter("@partKey", NpgsqlDbType.Text)
        {
            Value = evt.PartitionKey is not null ? evt.PartitionKey : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@createdAt", evt.OccurredAtUtc);
        return cmd;
    }

    private async ValueTask UpsertPartitionCountersAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        PartitionId partitionId,
        long discoveredDelta,
        long admittedDelta,
        long duplicateDelta,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.run_partition_counters (
                run_id, partition_id, discovered_count, admitted_count, duplicate_count,
                unexpanded_count, transfer_pending_count, updated_at
            ) VALUES (
                @runId, @partId, @disc, @adm, @dup, 0, 0, clock_timestamp()
            )
            ON CONFLICT (run_id, partition_id) DO UPDATE SET
                discovered_count = runtime.run_partition_counters.discovered_count + EXCLUDED.discovered_count,
                admitted_count = runtime.run_partition_counters.admitted_count + EXCLUDED.admitted_count,
                duplicate_count = runtime.run_partition_counters.duplicate_count + EXCLUDED.duplicate_count,
                updated_at = clock_timestamp();
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        cmd.Parameters.AddWithValue("@disc", discoveredDelta);
        cmd.Parameters.AddWithValue("@adm", admittedDelta);
        cmd.Parameters.AddWithValue("@dup", duplicateDelta);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<RunRow?> TryConvergeGracefulPauseSeparateTxAsync(RunId runId)
    {
        try
        {
            await using var conn = await _dataSource.OpenConnectionAsync(CancellationToken.None).ConfigureAwait(false);
            await using var tx = await conn.BeginTransactionAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, "FOR UPDATE", CancellationToken.None)
                    .ConfigureAwait(false);
                if (run is not null && run.State == RunState.Pausing && run.PauseMode == PauseMode.GracefulDrain)
                {
                    var activeLeases = await CountActiveLeasesAsync(conn, tx, runId, CancellationToken.None)
                        .ConfigureAwait(false);
                    if (activeLeases == 0)
                    {
                        await using var updateCmd = new NpgsqlCommand(
                            """
                            UPDATE runtime.run
                            SET state = 3,
                                updated_at = clock_timestamp()
                            WHERE run_id = @runId
                              AND state = 2
                              AND pause_mode = 0;
                            """,
                            conn,
                            tx);
                        updateCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                        updateCmd.Parameters.AddWithValue("@runId", runId.Value);
                        await updateCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
                        run = run.WithState(RunState.Paused, PauseMode.GracefulDrain, run.Revision, run.StartedAtUtc, run.CompletedAtUtc);
                    }
                }

                await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                return run;
            }
            catch
            {
                await SafeRollbackAsync(tx).ConfigureAwait(false);
                return null;
            }
        }
        catch
        {
            // Never fail an already-committed operation on best-effort post-commit convergence (WP02-F11).
            return null;
        }
    }

    private async ValueTask<FrontierProgressSnapshot> ReadProgressAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        RunState runState,
        bool isContinuous,
        CancellationToken ct)
    {
        long discovered = 0;
        long admitted = 0;
        long duplicate = 0;
        long unexpanded = 0;
        long transferPending = 0;
        long skippedCancelled = 0;

        await using (var ctrCmd = new NpgsqlCommand(
            """
            SELECT COALESCE(SUM(discovered_count), 0),
                   COALESCE(SUM(admitted_count), 0),
                   COALESCE(SUM(duplicate_count), 0),
                   COALESCE(SUM(unexpanded_count), 0),
                   COALESCE(SUM(transfer_pending_count), 0),
                   COALESCE(SUM(skipped_cancelled_count), 0)
            FROM runtime.run_partition_counters
            WHERE run_id = @runId;
            """,
            conn,
            tx))
        {
            ctrCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            ctrCmd.Parameters.AddWithValue("@runId", runId.Value);
            await using var reader = await ctrCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                discovered = reader.GetInt64(0);
                admitted = reader.GetInt64(1);
                duplicate = reader.GetInt64(2);
                unexpanded = reader.GetInt64(3);
                transferPending = reader.GetInt64(4);
                skippedCancelled = reader.GetInt64(5);
            }
        }

        long blocked = 0;
        long ready = 0;
        long leased = 0;
        long active = 0;
        long succeeded = 0;
        long retryWait = 0;
        long dead = 0;
        long cancelled = 0;
        DateTimeOffset? oldestReadyAt = null;

        await using (var stateCmd = new NpgsqlCommand(
            """
            SELECT state, COUNT(*), MIN(CASE WHEN state = 1 THEN available_at END)
            FROM runtime.task
            WHERE run_id = @runId
            GROUP BY state;
            """,
            conn,
            tx))
        {
            stateCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            stateCmd.Parameters.AddWithValue("@runId", runId.Value);

            await using var reader = await stateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var state = (TaskState)reader.GetInt16(0);
                var count = reader.GetInt64(1);
                switch (state)
                {
                    case TaskState.Blocked:
                        blocked = count;
                        break;
                    case TaskState.Ready:
                        ready = count;
                        if (!reader.IsDBNull(2))
                        {
                            oldestReadyAt = reader.GetFieldValue<DateTimeOffset>(2);
                        }

                        break;
                    case TaskState.Leased:
                        leased = count;
                        break;
                    case TaskState.Running:
                        active = count;
                        break;
                    case TaskState.Succeeded:
                        succeeded = count;
                        break;
                    case TaskState.RetryWait:
                        retryWait = count;
                        break;
                    case TaskState.Dead:
                        dead = count;
                        break;
                    case TaskState.Cancelled:
                        cancelled = count;
                        break;
                }
            }
        }

        // WP06-04: Include pre-expansion Cancel overrides so progress.Cancelled and TryFinalizeRunAsync
        // (Succeeded vs CompletedWithErrors) are 100% deterministic regardless of R18 race order!
        cancelled += skippedCancelled;

        // Reconcile unswept non-terminal rows AND unexpanded cold block ordinals into Cancelled when Run is Cancelled/Cancelling (WP02-F12, WP06-04).
        if (runState is RunState.Cancelled or RunState.Cancelling)
        {
            cancelled += blocked + ready + retryWait + unexpanded;
            blocked = 0;
            ready = 0;
            retryWait = 0;
            unexpanded = 0;
            oldestReadyAt = null;
        }

        bool allProducersSealed;
        if (isContinuous)
        {
            allProducersSealed = false;
        }
        else
        {
            await using var prodCmd = new NpgsqlCommand(
                "SELECT COUNT(*) FROM frontier.producer WHERE run_id = @runId AND NOT is_sealed;",
                conn,
                tx);
            prodCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            prodCmd.Parameters.AddWithValue("@runId", runId.Value);
            var unsealed = (long)(await prodCmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
            allProducersSealed = unsealed == 0;
        }

        return new FrontierProgressSnapshot(
            runId,
            discovered,
            admitted,
            duplicate,
            blocked,
            ready,
            leased,
            active,
            retryWait,
            succeeded,
            dead,
            cancelled,
            unexpanded,
            transferPending,
            oldestReadyAt,
            allProducersSealed);
    }

    private async ValueTask<long> CountActiveLeasesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT COUNT(*) FROM runtime.task WHERE run_id = @runId AND state IN (2, 3);",
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        return (long)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    private async ValueTask<DateTimeOffset> ReadDbClockAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT clock_timestamp();", conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return ToUtcDateTimeOffset(scalar!);
    }

    private static DateTimeOffset ToUtcDateTimeOffset(object value) => value switch
    {
        DateTimeOffset dto => dto.ToUniversalTime(),
        DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
        _ => throw new InvalidCastException($"Expected TIMESTAMPTZ DateTime or DateTimeOffset, got '{value.GetType().FullName}'."),
    };

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask the original exception when rolling back on a broken connection (WP02-F18).
        }
    }

    private async ValueTask<RunRow?> ReadRunByIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        string lockClause,
        CancellationToken ct)
    {
        var sql =
            $"""
            SELECT run_id, tenant_id, solution_id, spider_id,
                   package_id, package_version, package_content_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at, started_at, completed_at
            FROM runtime.run
            WHERE run_id = @runId
            {lockClause};
            """;

        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRunRow(reader) : null;
    }

    private async ValueTask<RunRow?> ReadRunByIdempotencyKeyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, tenant_id, solution_id, spider_id,
                   package_id, package_version, package_content_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at, started_at, completed_at
            FROM runtime.run
            WHERE idempotency_key = @idemKey;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRunRow(reader) : null;
    }

    private static RunRow ReadRunRow(NpgsqlDataReader reader) => new(
        new RunId(reader.GetString(0)),
        new TenantId(reader.GetString(1)),
        new SolutionId(reader.GetString(2)),
        new SpiderId(reader.GetString(3)),
        new PackageVersionKey(reader.GetString(4), reader.GetString(5), reader.GetString(6)),
        (RunState)reader.GetInt16(7),
        reader.IsDBNull(8) ? null : (PauseMode)reader.GetInt16(8),
        new PolicyRevision(reader.GetInt64(9)),
        reader.GetFieldValue<DateTimeOffset>(11),
        reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12),
        reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13),
        reader.GetBoolean(10));

    private static TaskRecord ReadTaskRecord(NpgsqlDataReader reader) => new(
        new GlobalTaskId(reader.GetInt64(0)),
        new RunId(reader.GetString(1)),
        new PartitionId(reader.GetInt32(2)),
        (TaskState)reader.GetInt16(3),
        reader.GetInt64(4),
        reader.IsDBNull(5) ? null : new WorkerId(reader.GetString(5)),
        reader.IsDBNull(6) ? null : reader.GetFieldValue<DateTimeOffset>(6),
        reader.GetFieldValue<DateTimeOffset>(7),
        reader.GetInt32(8),
        reader.GetInt32(9),
        PostgresTaskSerialization.DeserializeSpec(reader.GetFieldValue<byte[]>(10)),
        reader.GetFieldValue<DateTimeOffset>(11),
        reader.GetFieldValue<DateTimeOffset>(12));

    private static string? CheckRunCommitFence(RunRow run, PolicyRevision expectedRunRevision)
    {
        if (run.State == RunState.Running)
        {
            return expectedRunRevision == run.Revision
                ? null
                : $"Run policy revision mismatch: expected {expectedRunRevision}, actual {run.Revision}.";
        }

        if (run.State == RunState.Pausing && run.PauseMode == PauseMode.GracefulDrain)
        {
            var isPrePauseOrCurrent = expectedRunRevision == run.Revision ||
                                      (run.Revision.Value > 0 && expectedRunRevision.Value == run.Revision.Value - 1);
            return isPrePauseOrCurrent
                ? null
                : $"Run policy revision '{expectedRunRevision}' is stale for GracefulDrain revision '{run.Revision}'.";
        }

        return $"Run '{run.RunId}' is fenced in state '{run.State}' (pauseMode={run.PauseMode?.ToString() ?? "none"}, revision={run.Revision}).";
    }

    private static string? CheckTaskLeaseFence(TaskFenceRow task, CommitBatchItem item)
    {
        if (task.State is not (TaskState.Leased or TaskState.Running))
        {
            return $"Task '{item.TaskId}' is not leased/running (current state: {task.State}).";
        }

        if (!string.Equals(task.LeaseOwner, item.WorkerId.Value, StringComparison.Ordinal))
        {
            return $"Lease owner mismatch for Task '{item.TaskId}': expected '{task.LeaseOwner ?? "<none>"}', got '{item.WorkerId}'.";
        }

        if (task.LeaseEpoch != item.LeaseEpoch.Value)
        {
            return $"Stale lease epoch for Task '{item.TaskId}': expected {task.LeaseEpoch}, got {item.LeaseEpoch.Value}.";
        }

        if (!task.LeaseValid)
        {
            return $"Lease expired for Task '{item.TaskId}' at epoch {item.LeaseEpoch.Value}.";
        }

        return null;
    }

    private static (TaskState TargetState, DateTimeOffset NextAvailableAtUtc) ComputeNextTaskState(
        TaskFenceRow task,
        TaskExecutionOutcome outcome,
        DateTimeOffset dbNowUtc)
    {
        return outcome.OutcomeKind switch
        {
            TaskOutcomeKind.Succeeded => (TaskState.Succeeded, dbNowUtc),
            TaskOutcomeKind.RetryableFailure => task.AttemptCount < task.MaxAttempts
                ? (TaskState.RetryWait, dbNowUtc + (outcome.RetryAfter ?? TimeSpan.FromMilliseconds(500)))
                : (TaskState.Dead, dbNowUtc),
            TaskOutcomeKind.PermanentFailure => (TaskState.Dead, dbNowUtc),
            TaskOutcomeKind.Cancelled => (TaskState.Cancelled, dbNowUtc),
            TaskOutcomeKind.Deferred => (TaskState.Ready, dbNowUtc + (outcome.RetryAfter ?? TimeSpan.Zero)),
            _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome.OutcomeKind, "Unsupported TaskOutcomeKind."),
        };
    }

    private static void ValidateIdempotentRunMatch(RunRow existing, CreateRunRequest request)
    {
        if (existing.TenantId != request.TenantId ||
            existing.SolutionId != request.SolutionId ||
            existing.SpiderId != request.SpiderId ||
            existing.PackageVersion != request.PackageVersion ||
            existing.IsContinuous != request.IsContinuous)
        {
            throw new InvalidOperationException(
                $"IdempotencyKey '{request.IdempotencyKey}' was already used with different Run parameters.");
        }
    }

    private ValueTask InvokeFaultHookAsync(string stage, CancellationToken ct) =>
        _faultInjectionHook is not null ? _faultInjectionHook(stage, ct) : ValueTask.CompletedTask;

    private sealed class InternalIdPool(
        PostgresIdRangeAuthority authority,
        string idNamespace,
        long blockSize) : IDisposable
    {
        private readonly SemaphoreSlim _gate = new(1, 1);
        private long _next;
        private long _endExclusive;

        public async ValueTask<IReadOnlyList<GlobalTaskId>> AllocateBatchAsync(int count, CancellationToken ct)
        {
            var result = new GlobalTaskId[count];
            var filled = 0;

            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                while (filled < count)
                {
                    if (_next >= _endExclusive)
                    {
                        var requestSize = Math.Max(blockSize, count - filled);
                        var range = await authority.AllocateRangeAsync(idNamespace, requestSize, ct)
                            .ConfigureAwait(false);
                        _next = range.StartId;
                        _endExclusive = range.EndExclusive;
                    }

                    var available = (int)Math.Min(count - filled, _endExclusive - _next);
                    for (var i = 0; i < available; i++)
                    {
                        result[filled++] = new GlobalTaskId(_next++);
                    }
                }
            }
            finally
            {
                _gate.Release();
            }

            return result;
        }

        public void Dispose() => _gate.Dispose();
    }

    private sealed record RunRow(
        RunId RunId,
        TenantId TenantId,
        SolutionId SolutionId,
        SpiderId SpiderId,
        PackageVersionKey PackageVersion,
        RunState State,
        PauseMode? PauseMode,
        PolicyRevision Revision,
        DateTimeOffset CreatedAtUtc,
        DateTimeOffset? StartedAtUtc,
        DateTimeOffset? CompletedAtUtc,
        bool IsContinuous)
    {
        public RunRow WithState(
            RunState state,
            PauseMode? pauseMode,
            PolicyRevision revision,
            DateTimeOffset? startedAtUtc,
            DateTimeOffset? completedAtUtc) =>
            this with
            {
                State = state,
                PauseMode = pauseMode,
                Revision = revision,
                StartedAtUtc = startedAtUtc,
                CompletedAtUtc = completedAtUtc,
            };

        public RunRecord ToRecord() => new(
            RunId,
            TenantId,
            SolutionId,
            SpiderId,
            PackageVersion,
            State,
            Revision,
            CreatedAtUtc,
            StartedAtUtc,
            CompletedAtUtc,
            IsContinuous);
    }

    private sealed record TaskFenceRow(
        TaskState State,
        string? LeaseOwner,
        long LeaseEpoch,
        bool LeaseValid,
        int AttemptCount,
        int MaxAttempts);

    private readonly record struct PreparedSubmission(
        bool Valid,
        string? RejectionReason,
        TaskSpec? Spec,
        DedupKey? DedupKey,
        string? BucketLockKey,
        GlobalTaskId? ExplicitTaskId,
        TaskState InitialState,
        int MaxAttempts)
    {
        public static PreparedSubmission Invalid(string reason) =>
            new(false, reason, null, null, null, null, TaskState.Ready, 1);
    }

    private readonly record struct AcceptedTaskRow(
        GlobalTaskId TaskId,
        TaskSpec Spec,
        TaskState InitialState,
        int MaxAttempts,
        GlobalTaskId? ParentTaskId,
        long? ChildOrdinal);

    private readonly record struct AcceptedKeyRow(
        DedupKey Key,
        int CollisionOrdinal,
        GlobalTaskId TaskId);

    private sealed record PreparedChildTask(
        long ChildOrdinal,
        TaskSpec Spec,
        DedupKey? DedupKey);

    private sealed record ValidatedCommitPlan(
        int OriginalIndex,
        CommitBatchItem Item,
        TaskState TargetState,
        DateTimeOffset NextAvailableAtUtc,
        List<PreparedChildTask> Children);

    private sealed class DedupBucketState
    {
        private readonly List<(int Ordinal, byte[] CanonicalBytes, GlobalTaskId TaskId)> _entries = [];
        private int _maxOrdinal = -1;

        public void AddExisting(int ordinal, byte[] canonicalBytes, GlobalTaskId taskId)
        {
            _entries.Add((ordinal, canonicalBytes, taskId));
            if (ordinal > _maxOrdinal)
            {
                _maxOrdinal = ordinal;
            }
        }

        public bool ContainsExactKey(ReadOnlySpan<byte> targetBytes, out GlobalTaskId existingTaskId)
        {
            for (var i = 0; i < _entries.Count; i++)
            {
                if (_entries[i].CanonicalBytes.AsSpan().SequenceEqual(targetBytes))
                {
                    existingTaskId = _entries[i].TaskId;
                    return true;
                }
            }

            existingTaskId = default;
            return false;
        }

        public int ReserveNextOrdinal(byte[] canonicalBytes, GlobalTaskId taskId)
        {
            var next = ++_maxOrdinal;
            _entries.Add((next, canonicalBytes, taskId));
            return next;
        }
    }
}
