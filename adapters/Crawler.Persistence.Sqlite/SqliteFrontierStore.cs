using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="IFrontierStore"/> using serialized single-writer transactions,
/// exact collision-safe deduplication, monotonic lease epoch fencing, and single-transaction atomic fan-out
/// (TECHNICAL-SPEC.md §5.1–§5.2, §6.3, §8.1, §11.3, §13.2).
/// </summary>
public sealed class SqliteFrontierStore : IFrontierStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly TimeProvider _timeProvider;
    private readonly IIdAllocator? _externalIdAllocator;
    private readonly Func<string, CancellationToken, ValueTask>? _faultInjectionHook;

    /// <summary>
    /// Initializes a new <see cref="SqliteFrontierStore"/>.
    /// </summary>
    /// <param name="options">SQLite WAL persistence options.</param>
    /// <param name="timeProvider">Optional time source (defaults to <see cref="TimeProvider.System"/>).</param>
    /// <param name="idAllocator">Optional external <see cref="IIdAllocator"/> (e.g., Hi/Lo allocator); defaults to internal SQLite allocator.</param>
    public SqliteFrontierStore(
        SqlitePersistenceOptions options,
        TimeProvider? timeProvider = null,
        IIdAllocator? idAllocator = null)
        : this(options, timeProvider, idAllocator, faultInjectionHook: null)
    {
    }

    internal SqliteFrontierStore(
        SqlitePersistenceOptions options,
        TimeProvider? timeProvider,
        IIdAllocator? idAllocator,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook)
    {
        _context = new SqliteConnectionContext(options);
        _timeProvider = timeProvider ?? TimeProvider.System;
        _externalIdAllocator = idAllocator;
        _faultInjectionHook = faultInjectionHook;
    }

    /// <summary>Gets the configured persistence options.</summary>
    public SqlitePersistenceOptions Options => _context.Options;

    /// <summary>Creates a shared-gate <see cref="SqliteIdRangeAuthority"/> bound to this store's single-writer WAL gate.</summary>
    public IIdRangeAuthority CreateIdRangeAuthority() =>
        new SqliteIdRangeAuthority(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteQuotaGrantAuthority"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteQuotaGrantAuthority CreateQuotaGrantAuthority() =>
        new(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteSchedulePlanStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteSchedulePlanStore CreateSchedulePlanStore() =>
        new(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteControlPlaneStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteControlPlaneStore CreateControlPlaneStore() =>
        new(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteAssetCatalogStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteAssetCatalogStore CreateAssetCatalogStore() =>
        new(_context, ownsContext: false);

    /// <summary>Creates a shared-gate <see cref="SqliteTaskBlockStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteTaskBlockStore CreateTaskBlockStore() =>
        new(_context, ownsContext: false, _timeProvider, _externalIdAllocator);

    /// <summary>Creates a shared-gate <see cref="SqliteOutboxStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteOutboxStore CreateOutboxStore() =>
        new(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteInboxStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteInboxStore CreateInboxStore() =>
        new(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteIncrementalStateStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteIncrementalStateStore CreateIncrementalStateStore() =>
        new(_context, ownsContext: false, _timeProvider);

    /// <summary>Creates a shared-gate <see cref="SqliteClusterStateStore"/> bound to this store's single-writer WAL gate.</summary>
    public SqliteClusterStateStore CreateClusterStateStore() =>
        new(_context, ownsContext: false, _timeProvider);

    internal SqliteTaskBlockStore CreateTaskBlockStore(Func<string, CancellationToken, ValueTask>? faultInjectionHook) =>
        new(_context, ownsContext: false, _timeProvider, _externalIdAllocator, faultInjectionHook);

    /// <summary>Applies SQLite WAL PRAGMAs and idempotent schema migrations using this store's serialized write gate.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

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

        IReadOnlyList<GlobalTaskId>? preallocatedInitialIds = null;
        if (request.InitialTasks is { Count: > 0 } && _externalIdAllocator is not null)
        {
            preallocatedInitialIds = await _externalIdAllocator
                .AllocateTaskIdsAsync(_context.Options.IdNamespace, request.InitialTasks.Count, ct)
                .ConfigureAwait(false);
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        var runId = explicitRunId is { IsValid: true } explicitId
            ? explicitId
            : new RunId($"run-{Guid.NewGuid():N}");

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var existing = await ReadRunByIdempotencyKeyAsync(conn, tx, request.IdempotencyKey, token)
                    .ConfigureAwait(false);
                if (existing is not null)
                {
                    ValidateIdempotentRunMatch(existing, request);
                    return existing.ToRecord();
                }

                var initialState = startImmediately
                    ? RunStateMachine.Transition(RunState.Created, RunState.Running)
                    : RunState.Created;
                long? startedTicks = startImmediately ? nowTicks : null;

                await using (var insertRun = conn.CreateCommand())
                {
                    insertRun.Transaction = tx;
                    insertRun.CommandText =
                        """
                        INSERT INTO runtime_run (
                            run_id, tenant_id, solution_id, spider_id,
                            package_id, package_version, package_content_hash,
                            idempotency_key, state, pause_mode, revision, is_continuous,
                            discovered_count, admitted_count, duplicate_count,
                            unexpanded_count, transfer_pending_count,
                            created_at_utc, started_at_utc, completed_at_utc, updated_at_utc
                        ) VALUES (
                            @runId, @tenantId, @solutionId, @spiderId,
                            @pkgId, @pkgVer, @pkgHash,
                            @idemKey, @state, NULL, 0, @isCont,
                            0, 0, 0,
                            0, 0,
                            @now, @started, NULL, @now
                        );
                        """;
                    insertRun.Parameters.AddWithValue("@runId", runId.Value);
                    insertRun.Parameters.AddWithValue("@tenantId", request.TenantId.Value);
                    insertRun.Parameters.AddWithValue("@solutionId", request.SolutionId.Value);
                    insertRun.Parameters.AddWithValue("@spiderId", request.SpiderId.Value);
                    insertRun.Parameters.AddWithValue("@pkgId", request.PackageVersion.PackageId);
                    insertRun.Parameters.AddWithValue("@pkgVer", request.PackageVersion.Version);
                    insertRun.Parameters.AddWithValue("@pkgHash", request.PackageVersion.ContentHash);
                    insertRun.Parameters.AddWithValue("@idemKey", request.IdempotencyKey);
                    insertRun.Parameters.AddWithValue("@state", (int)initialState);
                    insertRun.Parameters.AddWithValue("@isCont", request.IsContinuous ? 1 : 0);
                    insertRun.Parameters.AddWithValue("@now", nowTicks);
                    insertRun.Parameters.AddWithValue("@started", startedTicks.HasValue ? startedTicks.Value : DBNull.Value);
                    await insertRun.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                if (request.InitialTasks is { Count: > 0 })
                {
                    var items = new TaskSubmissionItem[request.InitialTasks.Count];
                    for (var i = 0; i < request.InitialTasks.Count; i++)
                    {
                        items[i] = new TaskSubmissionItem(request.InitialTasks[i]);
                    }

                    var runRow = new RunRow(
                        runId,
                        request.TenantId,
                        request.SolutionId,
                        request.SpiderId,
                        request.PackageVersion,
                        initialState,
                        PauseMode: null,
                        PolicyRevision.Zero,
                        nowTicks,
                        startedTicks,
                        CompletedAtTicks: null,
                        request.IsContinuous);

                    await SubmitItemsInTransactionAsync(
                        conn,
                        tx,
                        runRow,
                        new PartitionId(0),
                        items,
                        preallocatedInitialIds,
                        nowTicks,
                        token).ConfigureAwait(false);
                }

                return new RunRecord(
                    runId,
                    request.TenantId,
                    request.SolutionId,
                    request.SpiderId,
                    request.PackageVersion,
                    initialState,
                    PolicyRevision.Zero,
                    new DateTimeOffset(nowTicks, TimeSpan.Zero),
                    startedTicks.HasValue ? new DateTimeOffset(startedTicks.Value, TimeSpan.Zero) : null,
                    null,
                    request.IsContinuous);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        RunRow? row;
        await using (var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false))
        {
            row = await ReadRunByIdAsync(conn, tx: null, runId, ct).ConfigureAwait(false);
        }

        // Opportunistically converge GracefulDrain Pausing -> Paused if active leases have already drained (WP02-F11).
        if (row is { State: RunState.Pausing, PauseMode: PauseMode.GracefulDrain })
        {
            row = await TryConvergeGracefulPauseIfIdleAsync(runId, ct).ConfigureAwait(false) ?? row;
        }

        return row?.ToRecord();
    }

    /// <inheritdoc />
    public ValueTask<RunRecord> PauseRunAsync(
        RunId runId,
        PauseMode mode,
        PolicyRevision expectedRevision,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (run.Revision != expectedRevision)
                {
                    throw new PolicyRevisionMismatchException(runId, expectedRevision, run.Revision);
                }

                // Idempotently converge an already-Pausing GracefulDrain Run if active leases hit 0 (WP02-F11).
                if (run.State == RunState.Pausing && run.PauseMode == PauseMode.GracefulDrain && mode == PauseMode.GracefulDrain)
                {
                    var remaining = await CountActiveLeasesAsync(conn, tx, runId, token).ConfigureAwait(false);
                    if (remaining == 0)
                    {
                        var convergedState = RunStateMachine.Transition(RunState.Pausing, RunState.Paused);
                        await using var convergeCmd = conn.CreateCommand();
                        convergeCmd.Transaction = tx;
                        convergeCmd.CommandText = "UPDATE runtime_run SET state = 3, updated_at_utc = @now WHERE run_id = @runId;";
                        convergeCmd.Parameters.AddWithValue("@now", nowTicks);
                        convergeCmd.Parameters.AddWithValue("@runId", runId.Value);
                        await convergeCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                        return run.WithState(convergedState, mode, run.Revision, run.StartedAtTicks, run.CompletedAtTicks).ToRecord();
                    }

                    return run.ToRecord();
                }

                var pausingState = RunStateMachine.Transition(run.State, RunState.Pausing);
                var nextRevision = run.Revision.Next();
                RunState targetState;

                if (mode == PauseMode.HardPause)
                {
                    // Release all active leases back to Ready and bump lease_epoch so stale workers are hard-fenced (R03).
                    await using var releaseActive = conn.CreateCommand();
                    releaseActive.Transaction = tx;
                    releaseActive.CommandText =
                        """
                        UPDATE runtime_attempt
                        SET resulting_state = 1,
                            error_category = @errCat,
                            error_summary = 'HardPause released lease',
                            completed_at_utc = @now
                        WHERE run_id = @runId
                          AND completed_at_utc IS NULL;

                        UPDATE runtime_task
                        SET state = 1,
                            lease_owner = NULL,
                            lease_until_utc = NULL,
                            lease_epoch = lease_epoch + 1,
                            updated_at_utc = @now
                        WHERE run_id = @runId
                          AND state IN (2, 3);
                        """;
                    releaseActive.Parameters.AddWithValue("@runId", runId.Value);
                    releaseActive.Parameters.AddWithValue("@errCat", (int)ErrorCategory.LeaseLost);
                    releaseActive.Parameters.AddWithValue("@now", nowTicks);
                    await releaseActive.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    targetState = RunStateMachine.Transition(pausingState, RunState.Paused);
                }
                else
                {
                    var activeLeases = await CountActiveLeasesAsync(conn, tx, runId, token).ConfigureAwait(false);
                    targetState = activeLeases == 0
                        ? RunStateMachine.Transition(pausingState, RunState.Paused)
                        : pausingState;
                }

                await using (var updateRun = conn.CreateCommand())
                {
                    updateRun.Transaction = tx;
                    updateRun.CommandText =
                        """
                        UPDATE runtime_run
                        SET state = @state,
                            pause_mode = @mode,
                            revision = @rev,
                            updated_at_utc = @now
                        WHERE run_id = @runId;
                        """;
                    updateRun.Parameters.AddWithValue("@state", (int)targetState);
                    updateRun.Parameters.AddWithValue("@mode", (int)mode);
                    updateRun.Parameters.AddWithValue("@rev", nextRevision.Value);
                    updateRun.Parameters.AddWithValue("@now", nowTicks);
                    updateRun.Parameters.AddWithValue("@runId", runId.Value);
                    await updateRun.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return run.WithState(targetState, mode, nextRevision, run.StartedAtTicks, run.CompletedAtTicks).ToRecord();
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (run.Revision != expectedRevision)
                {
                    throw new PolicyRevisionMismatchException(runId, expectedRevision, run.Revision);
                }

                var targetState = RunStateMachine.Transition(run.State, RunState.Running);
                var nextRevision = run.Revision.Next();
                var startedTicks = run.StartedAtTicks ?? nowTicks;

                await using (var updateRun = conn.CreateCommand())
                {
                    updateRun.Transaction = tx;
                    updateRun.CommandText =
                        """
                        UPDATE runtime_run
                        SET state = @state,
                            pause_mode = NULL,
                            revision = @rev,
                            started_at_utc = COALESCE(started_at_utc, @started),
                            updated_at_utc = @now
                        WHERE run_id = @runId;
                        """;
                    updateRun.Parameters.AddWithValue("@state", (int)targetState);
                    updateRun.Parameters.AddWithValue("@rev", nextRevision.Value);
                    updateRun.Parameters.AddWithValue("@started", startedTicks);
                    updateRun.Parameters.AddWithValue("@now", nowTicks);
                    updateRun.Parameters.AddWithValue("@runId", runId.Value);
                    await updateRun.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return run.WithState(targetState, null, nextRevision, startedTicks, run.CompletedAtTicks).ToRecord();
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (run.Revision != expectedRevision)
                {
                    throw new PolicyRevisionMismatchException(runId, expectedRevision, run.Revision);
                }

                var cancellingState = RunStateMachine.Transition(run.State, RunState.Cancelling);
                var cancelledState = RunStateMachine.Transition(cancellingState, RunState.Cancelled);
                var nextRevision = run.Revision.Next();

                // WP06-04: Transition non-terminal cold blocks for this run to Cancelled inside the same transaction!
                await using (var cancelBlocks = conn.CreateCommand())
                {
                    cancelBlocks.Transaction = tx;
                    cancelBlocks.CommandText =
                        """
                        UPDATE frontier_block
                        SET status = 4,
                            updated_at_utc = @now
                        WHERE run_id = @runId
                          AND status IN (0, 1, 2);
                        """;
                    cancelBlocks.Parameters.AddWithValue("@now", nowTicks);
                    cancelBlocks.Parameters.AddWithValue("@runId", runId.Value);
                    await cancelBlocks.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                // O(active) synchronous cancellation fence: cancel ONLY currently Leased/Running tasks
                // (bounded by active worker concurrency — never a synchronous million-row full-table rewrite per §7.4, R05, WP02-F12).
                // Remaining Ready/Blocked/RetryWait rows are immediately fenced by runtime_run.state = Cancelled and may be
                // swept lazily via SweepCancelledTasksAsync.
                await using (var cancelTasks = conn.CreateCommand())
                {
                    cancelTasks.Transaction = tx;
                    cancelTasks.CommandText =
                        """
                        UPDATE runtime_attempt
                        SET resulting_state = 7,
                            error_category = @errCat,
                            error_summary = 'Run cancelled',
                            completed_at_utc = @now
                        WHERE run_id = @runId
                          AND completed_at_utc IS NULL;

                        UPDATE runtime_task
                        SET state = 7,
                            lease_owner = NULL,
                            lease_until_utc = NULL,
                            lease_epoch = lease_epoch + 1,
                            updated_at_utc = @now
                        WHERE run_id = @runId
                          AND state IN (2, 3);
                        """;
                    cancelTasks.Parameters.AddWithValue("@runId", runId.Value);
                    cancelTasks.Parameters.AddWithValue("@errCat", (int)ErrorCategory.Cancelled);
                    cancelTasks.Parameters.AddWithValue("@now", nowTicks);
                    await cancelTasks.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using (var updateRun = conn.CreateCommand())
                {
                    updateRun.Transaction = tx;
                    updateRun.CommandText =
                        """
                        UPDATE runtime_run
                        SET state = @state,
                            pause_mode = NULL,
                            revision = @rev,
                            completed_at_utc = @now,
                            updated_at_utc = @now
                        WHERE run_id = @runId;
                        """;
                    updateRun.Parameters.AddWithValue("@state", (int)cancelledState);
                    updateRun.Parameters.AddWithValue("@rev", nextRevision.Value);
                    updateRun.Parameters.AddWithValue("@now", nowTicks);
                    updateRun.Parameters.AddWithValue("@runId", runId.Value);
                    await updateRun.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return run.WithState(cancelledState, null, nextRevision, run.StartedAtTicks, nowTicks).ToRecord();
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<ProducerRecord> RegisterProducerAsync(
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

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
                {
                    throw new InvalidOperationException($"Cannot register producer on Run '{runId}' in state '{run.State}'.");
                }

                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO frontier_producer (run_id, producer_id, generation, is_sealed, sealed_at_utc, updated_at_utc)
                    VALUES (@runId, @producerId, @gen, 0, NULL, @now)
                    ON CONFLICT(run_id, producer_id) DO UPDATE SET
                        generation = CASE WHEN excluded.generation > frontier_producer.generation THEN excluded.generation ELSE frontier_producer.generation END,
                        is_sealed = CASE WHEN excluded.generation > frontier_producer.generation THEN 0 ELSE frontier_producer.is_sealed END,
                        sealed_at_utc = CASE WHEN excluded.generation > frontier_producer.generation THEN NULL ELSE frontier_producer.sealed_at_utc END,
                        updated_at_utc = excluded.updated_at_utc
                    RETURNING generation, is_sealed, sealed_at_utc, updated_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@runId", runId.Value);
                cmd.Parameters.AddWithValue("@producerId", producerId);
                cmd.Parameters.AddWithValue("@gen", generation);
                cmd.Parameters.AddWithValue("@now", nowTicks);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                await reader.ReadAsync(token).ConfigureAwait(false);
                var storedGen = reader.GetInt64(0);
                var isSealed = reader.GetInt32(1) != 0;
                var sealedTicks = reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2);
                var updatedTicks = reader.GetInt64(3);

                return new ProducerRecord(
                    runId,
                    producerId,
                    storedGen,
                    isSealed,
                    sealedTicks.HasValue ? new DateTimeOffset(sealedTicks.Value, TimeSpan.Zero) : null,
                    new DateTimeOffset(updatedTicks, TimeSpan.Zero));
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<ProducerRecord> SealProducerAsync(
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

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                _ = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO frontier_producer (run_id, producer_id, generation, is_sealed, sealed_at_utc, updated_at_utc)
                    VALUES (@runId, @producerId, @gen, 1, @now, @now)
                    ON CONFLICT(run_id, producer_id) DO UPDATE SET
                        generation = CASE WHEN excluded.generation >= frontier_producer.generation THEN excluded.generation ELSE frontier_producer.generation END,
                        is_sealed = CASE WHEN excluded.generation >= frontier_producer.generation THEN 1 ELSE frontier_producer.is_sealed END,
                        sealed_at_utc = CASE WHEN excluded.generation >= frontier_producer.generation THEN COALESCE(frontier_producer.sealed_at_utc, excluded.sealed_at_utc) ELSE frontier_producer.sealed_at_utc END,
                        updated_at_utc = excluded.updated_at_utc
                    RETURNING generation, is_sealed, sealed_at_utc, updated_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@runId", runId.Value);
                cmd.Parameters.AddWithValue("@producerId", producerId);
                cmd.Parameters.AddWithValue("@gen", generation);
                cmd.Parameters.AddWithValue("@now", nowTicks);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                await reader.ReadAsync(token).ConfigureAwait(false);
                var storedGen = reader.GetInt64(0);
                var isSealed = reader.GetInt32(1) != 0;
                var sealedTicks = reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2);
                var updatedTicks = reader.GetInt64(3);

                return new ProducerRecord(
                    runId,
                    producerId,
                    storedGen,
                    isSealed,
                    sealedTicks.HasValue ? new DateTimeOffset(sealedTicks.Value, TimeSpan.Zero) : null,
                    new DateTimeOffset(updatedTicks, TimeSpan.Zero));
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (RunStateMachine.IsTerminal(run.State))
                {
                    return new RunFinalizationResult(true, run.State, run.Revision);
                }

                if (run.IsContinuous)
                {
                    return new RunFinalizationResult(false, run.State, run.Revision, "Continuous runs never auto-finalize.");
                }

                if (run.State is not (RunState.Running or RunState.Pausing))
                {
                    return new RunFinalizationResult(false, run.State, run.Revision, $"Run is in state '{run.State}'.");
                }

                var progress = await ReadProgressInTransactionAsync(conn, tx, runId, run.State, run.IsContinuous, token)
                    .ConfigureAwait(false);

                if (!progress.AllProducersSealed)
                {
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
                    return new RunFinalizationResult(false, run.State, run.Revision, "Non-terminal or unexpanded work remains.");
                }

                var terminalState = progress.Dead > 0 || progress.Cancelled > 0
                    ? RunStateMachine.Transition(run.State, RunState.CompletedWithErrors)
                    : RunStateMachine.Transition(run.State, RunState.Succeeded);
                var nextRevision = run.Revision.Next();

                await using var updateCmd = conn.CreateCommand();
                updateCmd.Transaction = tx;
                updateCmd.CommandText =
                    """
                    UPDATE runtime_run
                    SET state = @state,
                        pause_mode = NULL,
                        revision = @rev,
                        completed_at_utc = @now,
                        updated_at_utc = @now
                    WHERE run_id = @runId;
                    """;
                updateCmd.Parameters.AddWithValue("@state", (int)terminalState);
                updateCmd.Parameters.AddWithValue("@rev", nextRevision.Value);
                updateCmd.Parameters.AddWithValue("@now", nowTicks);
                updateCmd.Parameters.AddWithValue("@runId", runId.Value);
                await updateCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                return new RunFinalizationResult(true, terminalState, nextRevision);
            },
            ct);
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

        IReadOnlyList<GlobalTaskId>? preallocated = null;
        if (missingIdCount > 0 && _externalIdAllocator is not null)
        {
            preallocated = await _externalIdAllocator
                .AllocateTaskIdsAsync(_context.Options.IdNamespace, missingIdCount, ct)
                .ConfigureAwait(false);
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
                {
                    var rejected = new TaskSubmissionResult[items.Count];
                    for (var i = 0; i < items.Count; i++)
                    {
                        rejected[i] = new TaskSubmissionResult(null, false, false, $"Run '{runId}' is in state '{run.State}'.");
                    }

                    return (IReadOnlyList<TaskSubmissionResult>)rejected;
                }

                return await SubmitItemsInTransactionAsync(
                    conn,
                    tx,
                    run,
                    partitionId,
                    items,
                    preallocated,
                    nowTicks,
                    token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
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
    public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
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

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        var leaseUntilTicks = checked(nowTicks + leaseDuration.Ticks);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false);
                if (run is null || run.State != RunState.Running)
                {
                    return (IReadOnlyList<ClaimedTask>)[];
                }

                if (expectedPartitionOwnerEpoch.HasValue)
                {
                    var partitionFenceError = await CheckPartitionOwnerEpochAsync(
                        conn,
                        tx,
                        partitionId,
                        expectedPartitionOwnerEpoch.Value,
                        nowTicks,
                        requireActiveForClaim: true,
                        token).ConfigureAwait(false);
                    if (partitionFenceError is not null)
                    {
                        return (IReadOnlyList<ClaimedTask>)[];
                    }
                }

                var candidates = new List<(long TaskId, byte[] SpecBytes)>(Math.Min(maxCount, 64));
                await using (var selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText =
                        """
                        SELECT task_id, spec_json
                        FROM runtime_task
                        WHERE run_id = @runId
                          AND partition_id = @partId
                          AND state = 1
                          AND available_at_utc <= @now
                        ORDER BY priority_bucket DESC, available_at_utc ASC, task_id ASC
                        LIMIT @limit;
                        """;
                    selectCmd.Parameters.AddWithValue("@runId", runId.Value);
                    selectCmd.Parameters.AddWithValue("@partId", partitionId.Value);
                    selectCmd.Parameters.AddWithValue("@now", nowTicks);
                    selectCmd.Parameters.AddWithValue("@limit", maxCount);

                    await using var reader = await selectCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        candidates.Add((reader.GetInt64(0), (byte[])reader.GetValue(1)));
                    }
                }

                if (candidates.Count == 0)
                {
                    return (IReadOnlyList<ClaimedTask>)[];
                }

                var claimed = new List<ClaimedTask>(candidates.Count);
                var leaseUntilUtc = new DateTimeOffset(leaseUntilTicks, TimeSpan.Zero);

                foreach (var (taskId, specBytes) in candidates)
                {
                    long newEpoch;
                    int newAttemptCount;

                    await using (var claimCmd = conn.CreateCommand())
                    {
                        claimCmd.Transaction = tx;
                        claimCmd.CommandText =
                            """
                            UPDATE runtime_task
                            SET state = 2,
                                lease_owner = @worker,
                                lease_epoch = lease_epoch + 1,
                                lease_until_utc = @leaseUntil,
                                attempt_count = attempt_count + 1,
                                updated_at_utc = @now
                            WHERE task_id = @taskId
                              AND state = 1
                            RETURNING lease_epoch, attempt_count;
                            """;
                        claimCmd.Parameters.AddWithValue("@worker", workerId.Value);
                        claimCmd.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                        claimCmd.Parameters.AddWithValue("@now", nowTicks);
                        claimCmd.Parameters.AddWithValue("@taskId", taskId);

                        await using var reader = await claimCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                        if (!await reader.ReadAsync(token).ConfigureAwait(false))
                        {
                            continue;
                        }

                        newEpoch = reader.GetInt64(0);
                        newAttemptCount = reader.GetInt32(1);
                    }

                    await using (var attemptCmd = conn.CreateCommand())
                    {
                        attemptCmd.Transaction = tx;
                        attemptCmd.CommandText =
                            """
                            INSERT INTO runtime_attempt (
                                task_id, lease_epoch, run_id, worker_id,
                                resulting_state, error_category, started_at_utc
                            ) VALUES (
                                @taskId, @epoch, @runId, @worker,
                                2, 0, @now
                            );
                            """;
                        attemptCmd.Parameters.AddWithValue("@taskId", taskId);
                        attemptCmd.Parameters.AddWithValue("@epoch", newEpoch);
                        attemptCmd.Parameters.AddWithValue("@runId", runId.Value);
                        attemptCmd.Parameters.AddWithValue("@worker", workerId.Value);
                        attemptCmd.Parameters.AddWithValue("@now", nowTicks);
                        await attemptCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }

                    var spec = SqliteTaskSerialization.DeserializeSpec(specBytes);
                    claimed.Add(new ClaimedTask(
                        new GlobalTaskId(taskId),
                        runId,
                        partitionId,
                        new AttemptEpoch(newEpoch),
                        leaseUntilUtc,
                        spec,
                        newAttemptCount,
                        run.Revision));
                }

                return (IReadOnlyList<ClaimedTask>)claimed;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(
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
            return ValueTask.FromResult<IReadOnlyList<LeaseRenewalResult>>([]);
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        var newLeaseUntilTicks = checked(nowTicks + leaseExtension.Ticks);
        var newLeaseUntilUtc = new DateTimeOffset(newLeaseUntilTicks, TimeSpan.Zero);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var results = new LeaseRenewalResult[items.Count];
                for (var i = 0; i < items.Count; i++)
                {
                    var item = items[i];
                    await using var cmd = conn.CreateCommand();
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        UPDATE runtime_task
                        SET lease_until_utc = @newUntil,
                            updated_at_utc = @now
                        WHERE task_id = @taskId
                          AND state IN (2, 3)
                          AND lease_owner = @worker
                          AND lease_epoch = @epoch
                          AND lease_until_utc > @now;
                        """;
                    cmd.Parameters.AddWithValue("@newUntil", newLeaseUntilTicks);
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    cmd.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                    cmd.Parameters.AddWithValue("@worker", workerId.Value);
                    cmd.Parameters.AddWithValue("@epoch", item.LeaseEpoch.Value);

                    var updated = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    results[i] = updated == 1
                        ? new LeaseRenewalResult(item.TaskId, true, newLeaseUntilUtc)
                        : new LeaseRenewalResult(item.TaskId, false, null, "Lease expired, released, or fenced by newer epoch/owner.");
                }

                return (IReadOnlyList<LeaseRenewalResult>)results;
            },
            ct);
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

        IReadOnlyList<GlobalTaskId>? preallocatedChildIds = null;
        if (totalChildCount > 0 && _externalIdAllocator is not null)
        {
            preallocatedChildIds = await _externalIdAllocator
                .AllocateTaskIdsAsync(_context.Options.IdNamespace, totalChildCount, ct)
                .ConfigureAwait(false);
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, request.RunId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{request.RunId}' was not found.");

                // Enforce optional cluster partition owner epoch fence against cluster_partition (WP02-F20, WP08, R15).
                string? partitionFenceError = null;
                if (request.PartitionOwnerEpoch.HasValue)
                {
                    partitionFenceError = await CheckPartitionOwnerEpochAsync(
                        conn,
                        tx,
                        request.PartitionId,
                        request.PartitionOwnerEpoch.Value,
                        nowTicks,
                        requireActiveForClaim: false,
                        token).ConfigureAwait(false);
                }

                var results = new CommitItemResult[request.Items.Count];
                var childIdCursor = 0;
                long totalChildDiscovered = 0;
                long totalChildAdmitted = 0;
                long totalChildDuplicates = 0;
                var anyAccepted = false;

                for (var i = 0; i < request.Items.Count; i++)
                {
                    var item = request.Items[i];
                    var taskStateRow = await ReadTaskFenceRowAsync(conn, tx, request.RunId, item.TaskId, token)
                        .ConfigureAwait(false);

                    if (taskStateRow is null)
                    {
                        results[i] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            TaskState.Dead,
                            0,
                            0,
                            "Task not found in Run.",
                            CommitItemStatus.NotFound);
                        continue;
                    }

                    // Check idempotent replay first so network retry after commit does not falsely fail or duplicate effects.
                    var replayState = await TryCheckIdempotentReplayAsync(
                        conn,
                        tx,
                        item.TaskId,
                        item.LeaseEpoch,
                        item.WorkerId,
                        item.IdempotencyKey,
                        token).ConfigureAwait(false);

                    if (replayState.HasValue)
                    {
                        results[i] = new CommitItemResult(
                            item.TaskId,
                            Accepted: true,
                            replayState.Value,
                            0,
                            0,
                            null,
                            CommitItemStatus.IdempotentReplay);
                        continue;
                    }

                    if (partitionFenceError is not null)
                    {
                        results[i] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskStateRow.State,
                            0,
                            0,
                            partitionFenceError,
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    // Enforce Run policy & revision fence (R03, §5.1).
                    var runFenceError = CheckRunCommitFence(run, request.ExpectedRunRevision);
                    if (runFenceError is not null)
                    {
                        results[i] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskStateRow.State,
                            0,
                            0,
                            runFenceError,
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    // Enforce Task lease state, owner, monotonic epoch, and authoritative expiration fence (R03).
                    var taskFenceError = CheckTaskLeaseFence(taskStateRow, item, nowTicks);
                    if (taskFenceError is not null)
                    {
                        results[i] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskStateRow.State,
                            0,
                            0,
                            taskFenceError,
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    if (item.Outcome.OutcomeKind == TaskOutcomeKind.LeaseLost)
                    {
                        results[i] = new CommitItemResult(
                            item.TaskId,
                            Accepted: false,
                            taskStateRow.State,
                            0,
                            0,
                            "Worker reported LeaseLost.",
                            CommitItemStatus.FencedRejected);
                        continue;
                    }

                    var (targetState, nextAvailableTicks) = ComputeNextTaskState(
                        taskStateRow,
                        item.Outcome,
                        nowTicks);

                    // Validate via authoritative TaskStateMachine (Leased logically passes through Running on worker).
                    if (taskStateRow.State == TaskState.Leased)
                    {
                        var runningState = TaskStateMachine.Transition(TaskState.Leased, TaskState.Running);
                        TaskStateMachine.Transition(runningState, targetState);
                    }
                    else
                    {
                        TaskStateMachine.Transition(taskStateRow.State, targetState);
                    }

                    await InvokeFaultHookAsync("commit.before_results", token).ConfigureAwait(false);

                    // 1. Persist idempotent business results.
                    if (targetState == TaskState.Succeeded && item.Outcome.Effects.Results.Count > 0)
                    {
                        foreach (var result in item.Outcome.Effects.Results)
                        {
                            await InsertResultIdempotentAsync(conn, tx, request.RunId, item.TaskId, result, nowTicks, token)
                                .ConfigureAwait(false);
                        }
                    }

                    await InvokeFaultHookAsync("commit.after_results_before_children", token).ConfigureAwait(false);

                    // 2. Persist collision-safe atomic child tasks (R04, R10).
                    var acceptedChildren = 0;
                    var duplicateChildren = 0;
                    if (targetState == TaskState.Succeeded && item.Outcome.Effects.ChildTasks.Count > 0)
                    {
                        var children = item.Outcome.Effects.ChildTasks;
                        long localRangeCursor = 0;
                        if (preallocatedChildIds is null)
                        {
                            var range = await SqliteIdRangeAuthority
                                .AllocateRangeInTransactionAsync(conn, tx, _context.Options.IdNamespace, children.Count, nowTicks, token)
                                .ConfigureAwait(false);
                            localRangeCursor = range.StartId;
                        }

                        for (var ordinal = 0; ordinal < children.Count; ordinal++)
                        {
                            var childSpec = children[ordinal];
                            var effectiveOrdinal = childSpec.ChildOrdinal ?? ordinal;
                            var boundChild = childSpec.WithBinding(
                                run.SpiderId,
                                run.PackageVersion.ContentHash,
                                parentTaskId: item.TaskId,
                                childOrdinal: effectiveOrdinal);

                            var candidateId = preallocatedChildIds is not null
                                ? preallocatedChildIds[childIdCursor++]
                                : new GlobalTaskId(localRangeCursor++);

                            var childInserted = await InsertChildTaskAtomicAsync(
                                conn,
                                tx,
                                run,
                                request.PartitionId,
                                item.TaskId,
                                effectiveOrdinal,
                                boundChild,
                                candidateId,
                                nowTicks,
                                token).ConfigureAwait(false);

                            if (childInserted)
                            {
                                acceptedChildren++;
                            }
                            else
                            {
                                duplicateChildren++;
                            }
                        }

                        totalChildDiscovered += children.Count;
                        totalChildAdmitted += acceptedChildren;
                        totalChildDuplicates += duplicateChildren;
                    }

                    await InvokeFaultHookAsync("commit.after_children_before_parent_update", token).ConfigureAwait(false);

                    // 3. Persist durable checkpoints.
                    foreach (var cp in item.Outcome.Effects.Checkpoints)
                    {
                        await UpsertCheckpointAsync(conn, tx, item.TaskId, cp, nowTicks, token).ConfigureAwait(false);
                    }

                    if (item.Outcome.NewCheckpoint is { } terminalCp)
                    {
                        await UpsertCheckpointAsync(conn, tx, item.TaskId, terminalCp, nowTicks, token).ConfigureAwait(false);
                    }

                    // 4. Persist transactional outbox events.
                    foreach (var evt in item.Outcome.Effects.Events)
                    {
                        await InsertOutboxEventIdempotentAsync(conn, tx, request.RunId, item.TaskId, evt, nowTicks, token)
                            .ConfigureAwait(false);
                    }

                    // 5. Update parent task terminal/retry state and release lease.
                    await using (var updateTask = conn.CreateCommand())
                    {
                        updateTask.Transaction = tx;
                        updateTask.CommandText =
                            """
                            UPDATE runtime_task
                            SET state = @state,
                                lease_owner = NULL,
                                lease_until_utc = NULL,
                                available_at_utc = @avail,
                                updated_at_utc = @now
                            WHERE task_id = @taskId;
                            """;
                        updateTask.Parameters.AddWithValue("@state", (int)targetState);
                        updateTask.Parameters.AddWithValue("@avail", nextAvailableTicks);
                        updateTask.Parameters.AddWithValue("@now", nowTicks);
                        updateTask.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                        await updateTask.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }

                    // 6. Finalize immutable attempt audit row with commit idempotency key.
                    await using (var updateAttempt = conn.CreateCommand())
                    {
                        updateAttempt.Transaction = tx;
                        updateAttempt.CommandText =
                            """
                            UPDATE runtime_attempt
                            SET resulting_state = @state,
                                error_category = @errCat,
                                error_summary = @errMsg,
                                commit_idempotency_key = @idemKey,
                                completed_at_utc = @now
                            WHERE task_id = @taskId
                              AND lease_epoch = @epoch;
                            """;
                        updateAttempt.Parameters.AddWithValue("@state", (int)targetState);
                        updateAttempt.Parameters.AddWithValue("@errCat", (int)item.Outcome.ErrorCategory);
                        updateAttempt.Parameters.AddWithValue(
                            "@errMsg",
                            item.Outcome.ErrorMessage is not null ? item.Outcome.ErrorMessage : DBNull.Value);
                        updateAttempt.Parameters.AddWithValue("@idemKey", item.IdempotencyKey);
                        updateAttempt.Parameters.AddWithValue("@now", nowTicks);
                        updateAttempt.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                        updateAttempt.Parameters.AddWithValue("@epoch", item.LeaseEpoch.Value);
                        await updateAttempt.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }

                    anyAccepted = true;
                    results[i] = new CommitItemResult(
                        item.TaskId,
                        Accepted: true,
                        targetState,
                        acceptedChildren,
                        duplicateChildren,
                        null,
                        CommitItemStatus.Accepted);
                }

                if (totalChildDiscovered > 0)
                {
                    await IncrementRunCountersAsync(
                        conn,
                        tx,
                        request.RunId,
                        totalChildDiscovered,
                        totalChildAdmitted,
                        totalChildDuplicates,
                        nowTicks,
                        token).ConfigureAwait(false);
                }

                if (anyAccepted && run.State == RunState.Pausing && run.PauseMode == PauseMode.GracefulDrain)
                {
                    await TryConvergeGracefulPauseAsync(conn, tx, request.RunId, nowTicks, token).ConfigureAwait(false);
                }

                // Final transaction boundary hook right before COMMIT to prove complete ACID rollback (R04).
                await InvokeFaultHookAsync("commit.before_tx_commit", token).ConfigureAwait(false);

                return (IReadOnlyList<CommitItemResult>)results;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask<int> ReleaseAsync(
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
            return ValueTask.FromResult(0);
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var released = 0;
                var touchedRuns = new HashSet<string>(StringComparer.Ordinal);

                foreach (var item in items)
                {
                    await using var cmd = conn.CreateCommand();
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        UPDATE runtime_task
                        SET state = 1,
                            lease_owner = NULL,
                            lease_until_utc = NULL,
                            attempt_count = MAX(0, attempt_count - 1),
                            updated_at_utc = @now
                        WHERE task_id = @taskId
                          AND state IN (2, 3)
                          AND lease_owner = @worker
                          AND lease_epoch = @epoch
                        RETURNING run_id;
                        """;
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    cmd.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                    cmd.Parameters.AddWithValue("@worker", workerId.Value);
                    cmd.Parameters.AddWithValue("@epoch", item.LeaseEpoch.Value);

                    var runIdObj = await cmd.ExecuteScalarAsync(token).ConfigureAwait(false);
                    if (runIdObj is string affectedRunId)
                    {
                        released++;
                        touchedRuns.Add(affectedRunId);

                        await using var attemptCmd = conn.CreateCommand();
                        attemptCmd.Transaction = tx;
                        attemptCmd.CommandText =
                            """
                            UPDATE runtime_attempt
                            SET resulting_state = 1,
                                error_category = @errCat,
                                error_summary = 'Released by worker drain',
                                completed_at_utc = @now
                            WHERE task_id = @taskId
                              AND lease_epoch = @epoch
                              AND completed_at_utc IS NULL;
                            """;
                        attemptCmd.Parameters.AddWithValue("@errCat", (int)ErrorCategory.Cancelled);
                        attemptCmd.Parameters.AddWithValue("@now", nowTicks);
                        attemptCmd.Parameters.AddWithValue("@taskId", item.TaskId.Value);
                        attemptCmd.Parameters.AddWithValue("@epoch", item.LeaseEpoch.Value);
                        await attemptCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }
                }

                foreach (var affectedRun in touchedRuns)
                {
                    await TryConvergeGracefulPauseAsync(conn, tx, new RunId(affectedRun), nowTicks, token)
                        .ConfigureAwait(false);
                }

                return released;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<int> RecoverExpiredLeasesAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var expired = new List<(long TaskId, string RunId, long LeaseEpoch, int AttemptCount, int MaxAttempts)>();
                await using (var selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText =
                        """
                        SELECT task_id, run_id, lease_epoch, attempt_count, max_attempts
                        FROM runtime_task
                        WHERE partition_id = @partId
                          AND state IN (2, 3)
                          AND lease_until_utc IS NOT NULL
                          AND lease_until_utc <= @now
                        ORDER BY lease_until_utc ASC, task_id ASC
                        LIMIT @limit;
                        """;
                    selectCmd.Parameters.AddWithValue("@partId", partitionId.Value);
                    selectCmd.Parameters.AddWithValue("@now", nowTicks);
                    selectCmd.Parameters.AddWithValue("@limit", maxCount);

                    await using var reader = await selectCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        expired.Add((
                            reader.GetInt64(0),
                            reader.GetString(1),
                            reader.GetInt64(2),
                            reader.GetInt32(3),
                            reader.GetInt32(4)));
                    }
                }

                if (expired.Count == 0)
                {
                    return 0;
                }

                var touchedRuns = new HashSet<string>(StringComparer.Ordinal);
                foreach (var (taskId, runIdStr, epoch, attempts, maxAttempts) in expired)
                {
                    var nextState = attempts < maxAttempts ? TaskState.Ready : TaskState.Dead;
                    touchedRuns.Add(runIdStr);

                    await using (var updateTask = conn.CreateCommand())
                    {
                        updateTask.Transaction = tx;
                        updateTask.CommandText =
                            """
                            UPDATE runtime_task
                            SET state = @nextState,
                                lease_owner = NULL,
                                lease_until_utc = NULL,
                                available_at_utc = @now,
                                updated_at_utc = @now
                            WHERE task_id = @taskId
                              AND state IN (2, 3)
                              AND lease_epoch = @epoch;
                            """;
                        updateTask.Parameters.AddWithValue("@nextState", (int)nextState);
                        updateTask.Parameters.AddWithValue("@now", nowTicks);
                        updateTask.Parameters.AddWithValue("@taskId", taskId);
                        updateTask.Parameters.AddWithValue("@epoch", epoch);
                        await updateTask.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }

                    await using (var updateAttempt = conn.CreateCommand())
                    {
                        updateAttempt.Transaction = tx;
                        updateAttempt.CommandText =
                            """
                            UPDATE runtime_attempt
                            SET resulting_state = @nextState,
                                error_category = @errCat,
                                error_summary = 'Lease expired and recovered',
                                completed_at_utc = @now
                            WHERE task_id = @taskId
                              AND lease_epoch = @epoch
                              AND completed_at_utc IS NULL;
                            """;
                        updateAttempt.Parameters.AddWithValue("@nextState", (int)nextState);
                        updateAttempt.Parameters.AddWithValue("@errCat", (int)ErrorCategory.LeaseLost);
                        updateAttempt.Parameters.AddWithValue("@now", nowTicks);
                        updateAttempt.Parameters.AddWithValue("@taskId", taskId);
                        updateAttempt.Parameters.AddWithValue("@epoch", epoch);
                        await updateAttempt.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }
                }

                foreach (var affectedRun in touchedRuns)
                {
                    await TryConvergeGracefulPauseAsync(conn, tx, new RunId(affectedRun), nowTicks, token)
                        .ConfigureAwait(false);
                }

                return expired.Count;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<int> PromoteDueRetryTasksAsync(
        PartitionId partitionId,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE runtime_task
                    SET state = 1,
                        updated_at_utc = @now
                    WHERE task_id IN (
                        SELECT t.task_id
                        FROM runtime_task t
                        INNER JOIN runtime_run r ON r.run_id = t.run_id
                        WHERE t.partition_id = @partId
                          AND t.state = 5
                          AND t.available_at_utc <= @now
                          AND r.state NOT IN (4, 5, 6, 7, 8)
                        ORDER BY t.available_at_utc ASC, t.task_id ASC
                        LIMIT @limit
                    );
                    """;
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@partId", partitionId.Value);
                cmd.Parameters.AddWithValue("@limit", maxCount);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <summary>
    /// Lazily sweeps up to <paramref name="maxCount"/> unswept non-terminal task rows belonging to a cancelled Run
    /// into persisted <see cref="TaskState.Cancelled"/> state in bounded chunks (WP02-F12).
    /// </summary>
    public ValueTask<int> SweepCancelledTasksAsync(RunId runId, int maxCount, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false);
                if (run is null || run.State is not (RunState.Cancelled or RunState.Cancelling))
                {
                    return 0;
                }

                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE runtime_task
                    SET state = 7,
                        lease_owner = NULL,
                        lease_until_utc = NULL,
                        updated_at_utc = @now
                    WHERE task_id IN (
                        SELECT task_id
                        FROM runtime_task
                        WHERE run_id = @runId
                          AND state IN (0, 1, 5)
                        ORDER BY task_id ASC
                        LIMIT @limit
                    );
                    """;
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@runId", runId.Value);
                cmd.Parameters.AddWithValue("@limit", maxCount);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        // Single consistent read-only snapshot transaction across counters, states, and producer seals (WP02-F15).
        return _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");

                return await ReadProgressInTransactionAsync(conn, tx, runId, run.State, run.IsContinuous, token)
                    .ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT t.task_id, t.run_id, t.partition_id,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7 ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until_utc,
                   t.available_at_utc, t.attempt_count, t.max_attempts, t.spec_json, t.created_at_utc, t.updated_at_utc
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE t.task_id = @taskId;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false)
            ? ReadTaskRecord(reader)
            : null;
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT t.task_id, t.run_id, t.partition_id,
                   CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7 ELSE t.state END AS effective_state,
                   t.lease_epoch, t.lease_owner, t.lease_until_utc,
                   t.available_at_utc, t.attempt_count, t.max_attempts, t.spec_json, t.created_at_utc, t.updated_at_utc
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE t.run_id = @runId
              AND (@state IS NULL OR (CASE WHEN r.state IN (4, 5) AND t.state IN (0, 1, 5) THEN 7 ELSE t.state END) = @state)
              AND (@afterId IS NULL OR t.task_id > @afterId)
            ORDER BY t.task_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@runId", filter.RunId.Value);
        cmd.Parameters.AddWithValue("@state", filter.State.HasValue ? (int)filter.State.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@afterId", filter.AfterTaskId is { IsValid: true } aid ? aid.Value : DBNull.Value);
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT result_seq, run_id, task_id, result_key, schema_name, schema_version,
                   payload_utf8, business_key, content_hash, created_at_utc
            FROM runtime_result
            WHERE run_id = @runId
              AND (@taskId IS NULL OR task_id = @taskId)
              AND (@bkey IS NULL OR business_key = @bkey)
              AND (@afterSeq IS NULL OR result_seq > @afterSeq)
            ORDER BY result_seq ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@runId", filter.RunId.Value);
        cmd.Parameters.AddWithValue("@taskId", filter.TaskId is { IsValid: true } tid ? tid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@bkey", filter.BusinessKey is not null ? filter.BusinessKey : DBNull.Value);
        cmd.Parameters.AddWithValue("@afterSeq", filter.AfterSequence.HasValue ? filter.AfterSequence.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@limit", filter.Limit);

        var results = new List<StoredResultRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            results.Add(new StoredResultRecord(
                ResultSequence: reader.GetInt64(0),
                RunId: new RunId(reader.GetString(1)),
                TaskId: new GlobalTaskId(reader.GetInt64(2)),
                ResultKey: reader.GetString(3),
                SchemaName: reader.GetString(4),
                SchemaVersion: reader.GetInt32(5),
                PayloadUtf8: (byte[])reader.GetValue(6),
                BusinessKey: reader.IsDBNull(7) ? null : reader.GetString(7),
                ContentHash: reader.IsDBNull(8) ? null : reader.GetString(8),
                CreatedAtUtc: new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero)));
        }

        return results;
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT task_id, lease_epoch, worker_id, resulting_state, error_category,
                   error_summary, started_at_utc, completed_at_utc
            FROM runtime_attempt
            WHERE task_id = @taskId
            ORDER BY lease_epoch ASC;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        var attempts = new List<AttemptRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            attempts.Add(new AttemptRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                new AttemptEpoch(reader.GetInt64(1)),
                new WorkerId(reader.GetString(2)),
                (TaskState)reader.GetInt32(3),
                (ErrorCategory)reader.GetInt32(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                new DateTimeOffset(reader.GetInt64(6), TimeSpan.Zero),
                reader.IsDBNull(7) ? null : new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero)));
        }

        return attempts;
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT task_id, checkpoint_kind, version, payload_utf8, cursor_value, updated_at_utc
            FROM runtime_checkpoint
            WHERE task_id = @taskId
            ORDER BY checkpoint_kind ASC;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);

        var checkpoints = new List<StoredCheckpointRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            checkpoints.Add(new StoredCheckpointRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                reader.GetString(1),
                reader.GetInt64(2),
                (byte[])reader.GetValue(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero)));
        }

        return checkpoints;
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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT event_id, topic, event_type, payload_utf8, partition_key, created_at_utc, delivery_attempts
            FROM events_outbox
            WHERE run_id = @runId
            ORDER BY created_at_utc ASC, event_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@limit", limit);

        var messages = new List<OutboxMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            messages.Add(new OutboxMessage(
                new EventId(reader.GetString(0)),
                reader.GetString(1),
                reader.GetString(2),
                (byte[])reader.GetValue(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
                reader.GetInt32(6)));
        }

        return messages;
    }

    /// <inheritdoc />
    public ValueTask<ReplayTaskResult> ReplayTaskAsync(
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
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var readCmd = conn.CreateCommand();
                readCmd.Transaction = tx;
                readCmd.CommandText =
                    """
                    SELECT t.run_id, r.state, t.state, t.attempt_count, t.max_attempts
                    FROM runtime_task t
                    INNER JOIN runtime_run r ON r.run_id = t.run_id
                    WHERE t.task_id = @taskId;
                    """;
                readCmd.Parameters.AddWithValue("@taskId", taskId.Value);

                string runIdStr;
                RunState runState;
                TaskState currentState;
                int attemptCount;
                int maxAttempts;
                await using (var reader = await readCmd.ExecuteReaderAsync(token).ConfigureAwait(false))
                {
                    if (!await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        return new ReplayTaskResult(taskId, false, TaskState.Dead, 0, "Task not found.");
                    }

                    runIdStr = reader.GetString(0);
                    runState = (RunState)reader.GetInt32(1);
                    currentState = (TaskState)reader.GetInt32(2);
                    attemptCount = reader.GetInt32(3);
                    maxAttempts = reader.GetInt32(4);
                }

                // Reject replay when the owning Run is already terminal or cancelling (WP02-F02).
                if (RunStateMachine.IsTerminal(runState) || runState == RunState.Cancelling)
                {
                    var effectiveState = runState is RunState.Cancelled or RunState.Cancelling &&
                                         currentState is TaskState.Blocked or TaskState.Ready or TaskState.RetryWait
                        ? TaskState.Cancelled
                        : currentState;
                    return new ReplayTaskResult(
                        taskId,
                        false,
                        effectiveState,
                        maxAttempts,
                        $"Cannot replay task on Run '{runIdStr}' in terminal/cancelling state '{runState}'.");
                }

                if (currentState is not (TaskState.Dead or TaskState.Cancelled))
                {
                    return new ReplayTaskResult(
                        taskId,
                        false,
                        currentState,
                        maxAttempts,
                        $"Only Dead or Cancelled tasks can be replayed (current state: {currentState}).");
                }

                var newMaxAttempts = Math.Max(maxAttempts, attemptCount) + additionalAttempts;

                await using (var updateCmd = conn.CreateCommand())
                {
                    updateCmd.Transaction = tx;
                    updateCmd.CommandText =
                        """
                        UPDATE runtime_task
                        SET state = 1,
                            lease_owner = NULL,
                            lease_until_utc = NULL,
                            available_at_utc = @now,
                            max_attempts = @newMax,
                            updated_at_utc = @now
                        WHERE task_id = @taskId;
                        """;
                    updateCmd.Parameters.AddWithValue("@now", nowTicks);
                    updateCmd.Parameters.AddWithValue("@newMax", newMaxAttempts);
                    updateCmd.Parameters.AddWithValue("@taskId", taskId.Value);
                    await updateCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                // Serialize replay audit event cleanly via System.Text.Json so quotes/backslashes/newlines are safe (WP02-F17).
                var replayEventId = new EventId($"replay-{taskId.Value}-{Guid.NewGuid():N}");
                var payload = SqliteTaskSerialization.SerializeReplayAuditPayload(
                    taskId,
                    currentState,
                    newMaxAttempts,
                    auditReason);

                await InsertOutboxEventIdempotentAsync(
                    conn,
                    tx,
                    new RunId(runIdStr),
                    taskId,
                    new EventEmission(replayEventId, "task.replayed", 1, payload, new DateTimeOffset(nowTicks, TimeSpan.Zero), runIdStr),
                    nowTicks,
                    token).ConfigureAwait(false);

                return new ReplayTaskResult(taskId, true, TaskState.Ready, newMaxAttempts);
            },
            ct);
    }

    /// <inheritdoc />
    public void Dispose() => _context.Dispose();

    private async ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitItemsInTransactionAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunRow run,
        PartitionId partitionId,
        IReadOnlyList<TaskSubmissionItem> items,
        IReadOnlyList<GlobalTaskId>? preallocatedIds,
        long nowTicks,
        CancellationToken ct)
    {
        var results = new TaskSubmissionResult[items.Count];
        long localRangeCursor = 0;
        var preallocIndex = 0;

        if (preallocatedIds is null)
        {
            var needed = 0;
            for (var i = 0; i < items.Count; i++)
            {
                if (items[i].ExplicitTaskId is null)
                {
                    needed++;
                }
            }

            if (needed > 0)
            {
                var range = await SqliteIdRangeAuthority
                    .AllocateRangeInTransactionAsync(conn, tx, _context.Options.IdNamespace, needed, nowTicks, ct)
                    .ConfigureAwait(false);
                localRangeCursor = range.StartId;
            }
        }

        long admitted = 0;
        long duplicates = 0;

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            if (item.InitialState is not (TaskState.Ready or TaskState.Blocked))
            {
                results[i] = new TaskSubmissionResult(null, false, false, $"Invalid initial TaskState '{item.InitialState}'.");
                continue;
            }

            var boundSpec = item.Spec.SpiderId is { IsValid: true } && !string.IsNullOrWhiteSpace(item.Spec.SpiderVersionHash)
                ? item.Spec
                : item.Spec.WithBinding(run.SpiderId, run.PackageVersion.ContentHash);

            var taskId = item.ExplicitTaskId ?? (preallocatedIds is not null
                ? preallocatedIds[preallocIndex++]
                : new GlobalTaskId(localRangeCursor++));

            DedupKey? dedupKey = boundSpec.DedupPolicy == DedupPolicy.None
                ? null
                : (item.DedupKey ?? SqliteTaskSerialization.DeriveCanonicalDedupKey(run.TenantId, run.RunId, boundSpec));

            int? collisionOrdinal = null;
            if (dedupKey is not null)
            {
                var (isDup, existingTaskId, nextOrdinal) = await ProbeDedupBucketAsync(conn, tx, dedupKey, ct)
                    .ConfigureAwait(false);

                if (isDup)
                {
                    duplicates++;
                    results[i] = new TaskSubmissionResult(existingTaskId, false, true);
                    continue;
                }

                collisionOrdinal = nextOrdinal;
            }

            await InsertTaskRowAsync(
                conn,
                tx,
                run.RunId,
                partitionId,
                taskId,
                boundSpec,
                item.InitialState,
                Math.Max(1, item.MaxAttempts),
                boundSpec.ParentTaskId,
                boundSpec.ChildOrdinal,
                nowTicks,
                ct).ConfigureAwait(false);

            if (dedupKey is not null)
            {
                await InsertDedupKeyRowAsync(conn, tx, run.RunId, taskId, dedupKey, collisionOrdinal!.Value, nowTicks, ct)
                    .ConfigureAwait(false);
            }

            admitted++;
            results[i] = new TaskSubmissionResult(taskId, true, false);
        }

        await IncrementRunCountersAsync(conn, tx, run.RunId, items.Count, admitted, duplicates, nowTicks, ct)
            .ConfigureAwait(false);

        return results;
    }

    private static async ValueTask<bool> InsertChildTaskAtomicAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunRow run,
        PartitionId partitionId,
        GlobalTaskId parentTaskId,
        long childOrdinal,
        TaskSpec childSpec,
        GlobalTaskId candidateTaskId,
        long nowTicks,
        CancellationToken ct)
    {
        // First enforce deterministic (parent_task_id, child_ordinal) idempotency.
        await using (var existingChildCmd = conn.CreateCommand())
        {
            existingChildCmd.Transaction = tx;
            existingChildCmd.CommandText =
                "SELECT task_id FROM runtime_task WHERE parent_task_id = @parentId AND child_ordinal = @ord LIMIT 1;";
            existingChildCmd.Parameters.AddWithValue("@parentId", parentTaskId.Value);
            existingChildCmd.Parameters.AddWithValue("@ord", childOrdinal);
            var existingObj = await existingChildCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (existingObj is not null)
            {
                return false;
            }
        }

        DedupKey? dedupKey = childSpec.DedupPolicy == DedupPolicy.None
            ? null
            : SqliteTaskSerialization.DeriveCanonicalDedupKey(run.TenantId, run.RunId, childSpec);

        int? collisionOrdinal = null;
        if (dedupKey is not null)
        {
            var (isDup, _, nextOrdinal) = await ProbeDedupBucketAsync(conn, tx, dedupKey, ct).ConfigureAwait(false);
            if (isDup)
            {
                return false;
            }

            collisionOrdinal = nextOrdinal;
        }

        var maxAttempts = childSpec.Request?.RetryPolicy.MaxAttempts ?? 3;
        await InsertTaskRowAsync(
            conn,
            tx,
            run.RunId,
            partitionId,
            candidateTaskId,
            childSpec,
            TaskState.Ready,
            Math.Max(1, maxAttempts),
            parentTaskId,
            childOrdinal,
            nowTicks,
            ct).ConfigureAwait(false);

        if (dedupKey is not null)
        {
            await InsertDedupKeyRowAsync(conn, tx, run.RunId, candidateTaskId, dedupKey, collisionOrdinal!.Value, nowTicks, ct)
                .ConfigureAwait(false);
        }

        return true;
    }

    private static async ValueTask<(bool IsDuplicate, GlobalTaskId? ExistingTaskId, int NextCollisionOrdinal)> ProbeDedupBucketAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        DedupKey key,
        CancellationToken ct)
    {
        var (fpHi, fpLo) = SqliteTaskSerialization.SplitFingerprint(key.Fingerprint128);
        var maxOrdinal = -1;

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT collision_ordinal, canonical_key_bytes, task_id
            FROM frontier_key_index
            WHERE tenant_id = @tenant
              AND dedup_scope = @scope
              AND source_id = @source
              AND auth_scope = @auth
              AND task_kind = @kind
              AND normalizer_version = @ver
              AND fingerprint_hi = @fpHi
              AND fingerprint_lo = @fpLo
            ORDER BY collision_ordinal ASC;
            """;
        cmd.Parameters.AddWithValue("@tenant", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@scope", key.Scope);
        cmd.Parameters.AddWithValue("@source", key.SourceId);
        cmd.Parameters.AddWithValue("@auth", key.AuthorizationScope);
        cmd.Parameters.AddWithValue("@kind", (int)key.TaskKind);
        cmd.Parameters.AddWithValue("@ver", key.NormalizerVersion);
        cmd.Parameters.AddWithValue("@fpHi", fpHi);
        cmd.Parameters.AddWithValue("@fpLo", fpLo);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var ordinal = reader.GetInt32(0);
            var existingBytes = (byte[])reader.GetValue(1);
            var existingTaskId = reader.GetInt64(2);

            if (existingBytes.AsSpan().SequenceEqual(key.CanonicalKey.Span))
            {
                return (true, new GlobalTaskId(existingTaskId), ordinal);
            }

            if (ordinal > maxOrdinal)
            {
                maxOrdinal = ordinal;
            }
        }

        return (false, null, maxOrdinal + 1);
    }

    private static async ValueTask InsertTaskRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        PartitionId partitionId,
        GlobalTaskId taskId,
        TaskSpec spec,
        TaskState initialState,
        int maxAttempts,
        GlobalTaskId? parentTaskId,
        long? childOrdinal,
        long nowTicks,
        CancellationToken ct)
    {
        var specBytes = SqliteTaskSerialization.SerializeSpec(spec);
        var availableTicks = spec.DueAtUtc?.UtcTicks ?? nowTicks;
        var sourceId = string.IsNullOrWhiteSpace(spec.SourceId) ? "default" : spec.SourceId;

        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT INTO runtime_task (
                task_id, run_id, partition_id, source_id, task_kind, state,
                priority_bucket, available_at_utc, deadline_utc,
                lease_owner, lease_epoch, lease_until_utc,
                attempt_count, max_attempts, parent_task_id, child_ordinal,
                business_key, operation_name, handler_name, spec_json, created_at_utc, updated_at_utc
            ) VALUES (
                @taskId, @runId, @partId, @sourceId, @kind, @state,
                @priority, @avail, @deadline,
                NULL, 0, NULL,
                0, @maxAttempts, @parentId, @childOrd,
                @bkey, @opName, @handlerName, @specJson, @now, @now
            );
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        cmd.Parameters.AddWithValue("@sourceId", sourceId);
        cmd.Parameters.AddWithValue("@kind", (int)spec.TaskKind);
        cmd.Parameters.AddWithValue("@state", (int)initialState);
        cmd.Parameters.AddWithValue("@priority", (int)spec.Priority);
        cmd.Parameters.AddWithValue("@avail", availableTicks);
        cmd.Parameters.AddWithValue("@deadline", spec.DeadlineUtc.HasValue ? spec.DeadlineUtc.Value.UtcTicks : DBNull.Value);
        cmd.Parameters.AddWithValue("@maxAttempts", maxAttempts);
        cmd.Parameters.AddWithValue("@parentId", parentTaskId is { IsValid: true } pid ? pid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@childOrd", childOrdinal.HasValue ? childOrdinal.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@bkey", spec.BusinessKey is not null ? spec.BusinessKey : DBNull.Value);
        cmd.Parameters.AddWithValue("@opName", spec.OperationId is not null ? spec.OperationId : DBNull.Value);
        cmd.Parameters.AddWithValue("@handlerName", spec.HandlerId is not null ? spec.HandlerId : DBNull.Value);
        cmd.Parameters.AddWithValue("@specJson", specBytes);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertDedupKeyRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        GlobalTaskId taskId,
        DedupKey key,
        int collisionOrdinal,
        long nowTicks,
        CancellationToken ct)
    {
        var (fpHi, fpLo) = SqliteTaskSerialization.SplitFingerprint(key.Fingerprint128);
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT INTO frontier_key_index (
                tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                canonical_key_bytes, task_id, run_id, created_at_utc
            ) VALUES (
                @tenant, @scope, @source, @auth, @kind,
                @ver, @fpHi, @fpLo, @ord,
                @bytes, @taskId, @runId, @now
            );
            """;
        cmd.Parameters.AddWithValue("@tenant", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@scope", key.Scope);
        cmd.Parameters.AddWithValue("@source", key.SourceId);
        cmd.Parameters.AddWithValue("@auth", key.AuthorizationScope);
        cmd.Parameters.AddWithValue("@kind", (int)key.TaskKind);
        cmd.Parameters.AddWithValue("@ver", key.NormalizerVersion);
        cmd.Parameters.AddWithValue("@fpHi", fpHi);
        cmd.Parameters.AddWithValue("@fpLo", fpLo);
        cmd.Parameters.AddWithValue("@ord", collisionOrdinal);
        cmd.Parameters.AddWithValue("@bytes", key.CanonicalKey.ToArray());
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertResultIdempotentAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        GlobalTaskId taskId,
        ResultEmission result,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT INTO runtime_result (
                run_id, task_id, result_key, schema_name, schema_version,
                payload_utf8, business_key, content_hash, created_at_utc
            ) VALUES (
                @runId, @taskId, @resultKey, @schemaName, @schemaVer,
                @payload, @bkey, @hash, @now
            )
            ON CONFLICT(task_id, result_key, schema_version) DO NOTHING;
            """;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@resultKey", result.ResultKey);
        cmd.Parameters.AddWithValue("@schemaName", result.SchemaName);
        cmd.Parameters.AddWithValue("@schemaVer", result.SchemaVersion);
        cmd.Parameters.AddWithValue("@payload", result.PayloadUtf8.ToArray());
        cmd.Parameters.AddWithValue("@bkey", result.BusinessKey is not null ? result.BusinessKey : DBNull.Value);
        cmd.Parameters.AddWithValue("@hash", result.ContentHash is not null ? result.ContentHash : DBNull.Value);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpsertCheckpointAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        CheckpointUpdate checkpoint,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT INTO runtime_checkpoint (
                task_id, checkpoint_kind, version, payload_utf8, cursor_value, updated_at_utc
            ) VALUES (
                @taskId, @kind, @ver, @payload, @cursor, @now
            )
            ON CONFLICT(task_id, checkpoint_kind) DO UPDATE SET
                version = CASE WHEN excluded.version >= runtime_checkpoint.version THEN excluded.version ELSE runtime_checkpoint.version END,
                payload_utf8 = CASE WHEN excluded.version >= runtime_checkpoint.version THEN excluded.payload_utf8 ELSE runtime_checkpoint.payload_utf8 END,
                cursor_value = CASE WHEN excluded.version >= runtime_checkpoint.version THEN excluded.cursor_value ELSE runtime_checkpoint.cursor_value END,
                updated_at_utc = excluded.updated_at_utc;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@kind", checkpoint.CheckpointKind);
        cmd.Parameters.AddWithValue("@ver", checkpoint.Version);
        cmd.Parameters.AddWithValue("@payload", checkpoint.PayloadUtf8.ToArray());
        cmd.Parameters.AddWithValue("@cursor", checkpoint.Cursor is not null ? checkpoint.Cursor : DBNull.Value);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertOutboxEventIdempotentAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        GlobalTaskId? taskId,
        EventEmission evt,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT INTO events_outbox (
                event_id, run_id, task_id, topic, event_type, schema_version,
                payload_utf8, partition_key, status, delivery_attempts, next_attempt_at_utc, created_at_utc
            ) VALUES (
                @eventId, @runId, @taskId, @topic, @eventType, @schemaVer,
                @payload, @partKey, 0, 0, @now, @createdAt
            )
            ON CONFLICT(event_id) DO NOTHING;
            """;
        cmd.Parameters.AddWithValue("@eventId", evt.EventId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@taskId", taskId is { IsValid: true } tid ? tid.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@topic", evt.EventType);
        cmd.Parameters.AddWithValue("@eventType", evt.EventType);
        cmd.Parameters.AddWithValue("@schemaVer", evt.SchemaVersion);
        cmd.Parameters.AddWithValue("@payload", evt.PayloadUtf8.ToArray());
        cmd.Parameters.AddWithValue("@partKey", evt.PartitionKey is not null ? evt.PartitionKey : DBNull.Value);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@createdAt", evt.OccurredAtUtc.UtcTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask IncrementRunCountersAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        long discoveredDelta,
        long admittedDelta,
        long duplicateDelta,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            UPDATE runtime_run
            SET discovered_count = discovered_count + @disc,
                admitted_count = admitted_count + @adm,
                duplicate_count = duplicate_count + @dup,
                updated_at_utc = @now
            WHERE run_id = @runId;
            """;
        cmd.Parameters.AddWithValue("@disc", discoveredDelta);
        cmd.Parameters.AddWithValue("@adm", admittedDelta);
        cmd.Parameters.AddWithValue("@dup", duplicateDelta);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask TryConvergeGracefulPauseAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            UPDATE runtime_run
            SET state = 3,
                updated_at_utc = @now
            WHERE run_id = @runId
              AND state = 2
              AND pause_mode = 0
              AND NOT EXISTS (
                  SELECT 1 FROM runtime_task WHERE run_id = @runId AND state IN (2, 3)
              );
            """;
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<RunRow?> TryConvergeGracefulPauseIfIdleAsync(RunId runId, CancellationToken ct)
    {
        try
        {
            var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
            return await _context.ExecuteWriteAsync(
                async (conn, tx, token) =>
                {
                    await TryConvergeGracefulPauseAsync(conn, tx, runId, nowTicks, token).ConfigureAwait(false);
                    return await ReadRunByIdAsync(conn, tx, runId, token).ConfigureAwait(false);
                },
                ct).ConfigureAwait(false);
        }
        catch
        {
            return null;
        }
    }

    private static async ValueTask<string?> CheckPartitionOwnerEpochAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PartitionId partitionId,
        long expectedOwnerEpoch,
        long nowTicks,
        bool requireActiveForClaim,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT owner_id, owner_epoch, lease_until_utc, phase
            FROM cluster_partition
            WHERE partition_id = @partId;
            """;
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return $"Partition {partitionId} is not registered in cluster_partition.";
        }

        var ownerId = reader.IsDBNull(0) ? null : reader.GetString(0);
        var actualEpoch = reader.GetInt64(1);
        long? leaseUntilTicks = reader.IsDBNull(2) ? null : reader.GetInt64(2);
        var phase = (RebalancePhase)reader.GetInt32(3);

        if (string.IsNullOrEmpty(ownerId))
        {
            return $"Partition {partitionId} has no active owner.";
        }

        if (actualEpoch != expectedOwnerEpoch)
        {
            return $"Stale partition owner epoch for partition {partitionId}: expected {actualEpoch}, got {expectedOwnerEpoch}.";
        }

        if (!leaseUntilTicks.HasValue || leaseUntilTicks.Value <= nowTicks)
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

    private static async ValueTask<FrontierProgressSnapshot> ReadProgressInTransactionAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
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

        await using (var runCmd = conn.CreateCommand())
        {
            runCmd.Transaction = tx;
            runCmd.CommandText =
                """
                SELECT discovered_count, admitted_count, duplicate_count, unexpanded_count, transfer_pending_count, skipped_cancelled_count
                FROM runtime_run
                WHERE run_id = @runId;
                """;
            runCmd.Parameters.AddWithValue("@runId", runId.Value);
            await using var reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        long? oldestReadyTicks = null;

        await using (var taskCmd = conn.CreateCommand())
        {
            taskCmd.Transaction = tx;
            taskCmd.CommandText =
                """
                SELECT state, COUNT(*), MIN(CASE WHEN state = 1 THEN available_at_utc END)
                FROM runtime_task
                WHERE run_id = @runId
                GROUP BY state;
                """;
            taskCmd.Parameters.AddWithValue("@runId", runId.Value);

            await using var reader = await taskCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var state = (TaskState)reader.GetInt32(0);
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
                            oldestReadyTicks = reader.GetInt64(2);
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

        bool allProducersSealed;
        if (isContinuous)
        {
            allProducersSealed = false;
        }
        else
        {
            await using var prodCmd = conn.CreateCommand();
            prodCmd.Transaction = tx;
            prodCmd.CommandText =
                "SELECT COUNT(*) FROM frontier_producer WHERE run_id = @runId AND is_sealed = 0;";
            prodCmd.Parameters.AddWithValue("@runId", runId.Value);
            var unsealedCount = Convert.ToInt64(await prodCmd.ExecuteScalarAsync(ct).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture);
            allProducersSealed = unsealedCount == 0;
        }

        // WP06-04: Include pre-expansion Cancel overrides so progress.Cancelled and TryFinalizeRunAsync
        // (Succeeded vs CompletedWithErrors) are 100% deterministic regardless of R18 race order!
        cancelled += skippedCancelled;

        // Reconcile unswept non-terminal queued tasks AND unexpanded cold block ordinals into Cancelled when Run is Cancelled/Cancelling (WP02-F12, WP06-04).
        if (runState is RunState.Cancelled or RunState.Cancelling)
        {
            cancelled += blocked + ready + retryWait + unexpanded;
            blocked = 0;
            ready = 0;
            retryWait = 0;
            unexpanded = 0;
            oldestReadyTicks = null;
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
            oldestReadyTicks.HasValue ? new DateTimeOffset(oldestReadyTicks.Value, TimeSpan.Zero) : null,
            allProducersSealed);
    }

    private static async ValueTask<long> CountActiveLeasesAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT COUNT(*) FROM runtime_task WHERE run_id = @runId AND state IN (2, 3);";
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async ValueTask<RunRow?> ReadRunByIdAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT run_id, tenant_id, solution_id, spider_id,
                   package_id, package_version, package_content_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at_utc, started_at_utc, completed_at_utc
            FROM runtime_run
            WHERE run_id = @runId;
            """;
        cmd.Parameters.AddWithValue("@runId", runId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRunRow(reader) : null;
    }

    private static async ValueTask<RunRow?> ReadRunByIdempotencyKeyAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT run_id, tenant_id, solution_id, spider_id,
                   package_id, package_version, package_content_hash,
                   state, pause_mode, revision, is_continuous,
                   created_at_utc, started_at_utc, completed_at_utc
            FROM runtime_run
            WHERE idempotency_key = @idemKey;
            """;
        cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRunRow(reader) : null;
    }

    private static RunRow ReadRunRow(SqliteDataReader reader) => new(
        new RunId(reader.GetString(0)),
        new TenantId(reader.GetString(1)),
        new SolutionId(reader.GetString(2)),
        new SpiderId(reader.GetString(3)),
        new PackageVersionKey(reader.GetString(4), reader.GetString(5), reader.GetString(6)),
        (RunState)reader.GetInt32(7),
        reader.IsDBNull(8) ? null : (PauseMode)reader.GetInt32(8),
        new PolicyRevision(reader.GetInt64(9)),
        reader.GetInt64(11),
        reader.IsDBNull(12) ? null : reader.GetInt64(12),
        reader.IsDBNull(13) ? null : reader.GetInt64(13),
        reader.GetInt32(10) != 0);

    private static TaskRecord ReadTaskRecord(SqliteDataReader reader) => new(
        new GlobalTaskId(reader.GetInt64(0)),
        new RunId(reader.GetString(1)),
        new PartitionId(reader.GetInt32(2)),
        (TaskState)reader.GetInt32(3),
        reader.GetInt64(4),
        reader.IsDBNull(5) ? null : new WorkerId(reader.GetString(5)),
        reader.IsDBNull(6) ? null : new DateTimeOffset(reader.GetInt64(6), TimeSpan.Zero),
        new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero),
        reader.GetInt32(8),
        reader.GetInt32(9),
        SqliteTaskSerialization.DeserializeSpec((byte[])reader.GetValue(10)),
        new DateTimeOffset(reader.GetInt64(11), TimeSpan.Zero),
        new DateTimeOffset(reader.GetInt64(12), TimeSpan.Zero));

    private static async ValueTask<TaskFenceRow?> ReadTaskFenceRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        GlobalTaskId taskId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT state, lease_owner, lease_epoch, lease_until_utc, attempt_count, max_attempts
            FROM runtime_task
            WHERE task_id = @taskId
              AND run_id = @runId;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new TaskFenceRow(
            (TaskState)reader.GetInt32(0),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.GetInt64(2),
            reader.IsDBNull(3) ? null : reader.GetInt64(3),
            reader.GetInt32(4),
            reader.GetInt32(5));
    }

    private static async ValueTask<TaskState?> TryCheckIdempotentReplayAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        AttemptEpoch leaseEpoch,
        WorkerId workerId,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT resulting_state
            FROM runtime_attempt
            WHERE task_id = @taskId
              AND lease_epoch = @epoch
              AND worker_id = @worker
              AND commit_idempotency_key = @idemKey
              AND completed_at_utc IS NOT NULL;
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@epoch", leaseEpoch.Value);
        cmd.Parameters.AddWithValue("@worker", workerId.Value);
        cmd.Parameters.AddWithValue("@idemKey", idempotencyKey);

        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is not null ? (TaskState)Convert.ToInt32(scalar, System.Globalization.CultureInfo.InvariantCulture) : null;
    }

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

    private static string? CheckTaskLeaseFence(TaskFenceRow task, CommitBatchItem item, long nowTicks)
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

        if (!task.LeaseUntilTicks.HasValue || task.LeaseUntilTicks.Value <= nowTicks)
        {
            return $"Lease expired for Task '{item.TaskId}' at epoch {item.LeaseEpoch.Value}.";
        }

        return null;
    }

    private static (TaskState TargetState, long NextAvailableTicks) ComputeNextTaskState(
        TaskFenceRow task,
        TaskExecutionOutcome outcome,
        long nowTicks)
    {
        return outcome.OutcomeKind switch
        {
            TaskOutcomeKind.Succeeded => (TaskState.Succeeded, nowTicks),
            TaskOutcomeKind.RetryableFailure => task.AttemptCount < task.MaxAttempts
                ? (TaskState.RetryWait, checked(nowTicks + (outcome.RetryAfter ?? TimeSpan.FromMilliseconds(500)).Ticks))
                : (TaskState.Dead, nowTicks),
            TaskOutcomeKind.PermanentFailure => (TaskState.Dead, nowTicks),
            TaskOutcomeKind.Cancelled => (TaskState.Cancelled, nowTicks),
            TaskOutcomeKind.Deferred => (TaskState.Ready, checked(nowTicks + (outcome.RetryAfter ?? TimeSpan.Zero).Ticks)),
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

    private sealed record RunRow(
        RunId RunId,
        TenantId TenantId,
        SolutionId SolutionId,
        SpiderId SpiderId,
        PackageVersionKey PackageVersion,
        RunState State,
        PauseMode? PauseMode,
        PolicyRevision Revision,
        long CreatedAtTicks,
        long? StartedAtTicks,
        long? CompletedAtTicks,
        bool IsContinuous)
    {
        public RunRow WithState(
            RunState state,
            PauseMode? pauseMode,
            PolicyRevision revision,
            long? startedAtTicks,
            long? completedAtTicks) =>
            this with
            {
                State = state,
                PauseMode = pauseMode,
                Revision = revision,
                StartedAtTicks = startedAtTicks,
                CompletedAtTicks = completedAtTicks,
            };

        public RunRecord ToRecord() => new(
            RunId,
            TenantId,
            SolutionId,
            SpiderId,
            PackageVersion,
            State,
            Revision,
            new DateTimeOffset(CreatedAtTicks, TimeSpan.Zero),
            StartedAtTicks.HasValue ? new DateTimeOffset(StartedAtTicks.Value, TimeSpan.Zero) : null,
            CompletedAtTicks.HasValue ? new DateTimeOffset(CompletedAtTicks.Value, TimeSpan.Zero) : null,
            IsContinuous);
    }

    private sealed record TaskFenceRow(
        TaskState State,
        string? LeaseOwner,
        long LeaseEpoch,
        long? LeaseUntilTicks,
        int AttemptCount,
        int MaxAttempts);
}
