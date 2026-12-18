using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative single-node SQLite WAL implementation of <see cref="ITaskBlockStore"/> executing cold task block
/// registration, concurrent ordinal overrides reconciled against materialized <c>runtime_task</c> rows, atomic
/// cursor-fenced batch expansion with exact <c>frontier_key_index</c> collision-safe deduplication and
/// <c>UNIQUE(block_id, block_ordinal)</c>, and compare-and-swap cold segment manifest generation switching
/// inside serialized <c>BEGIN IMMEDIATE</c> WAL transactions (TECHNICAL-SPEC.md §7.2–§7.4, R11, R16, R18).
/// </summary>
public sealed class SqliteTaskBlockStore : ITaskBlockStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;
    private readonly IIdAllocator? _externalIdAllocator;
    private readonly Func<string, CancellationToken, ValueTask>? _faultInjectionHook;

    /// <summary>Initializes a standalone <see cref="SqliteTaskBlockStore"/> owning its SQLite WAL write gate.</summary>
    public SqliteTaskBlockStore(
        SqlitePersistenceOptions options,
        TimeProvider? timeProvider = null,
        IIdAllocator? idAllocator = null)
        : this(new SqliteConnectionContext(options), ownsContext: true, timeProvider, idAllocator, faultInjectionHook: null)
    {
    }

    internal SqliteTaskBlockStore(
        SqliteConnectionContext sharedContext,
        bool ownsContext,
        TimeProvider? timeProvider = null,
        IIdAllocator? idAllocator = null,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook = null)
    {
        ArgumentNullException.ThrowIfNull(sharedContext);
        _context = sharedContext;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _externalIdAllocator = idAllocator;
        _faultInjectionHook = faultInjectionHook;
    }

    /// <summary>Applies SQLite WAL PRAGMAs and idempotent V001–V005 migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

    /// <inheritdoc />
    public ValueTask<TaskBlockManifest> RegisterSealedBlockAsync(
        TaskBlockManifest manifest,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ValidateBlockManifest(manifest);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var run = await ReadRunAsync(conn, tx, manifest.RunId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{manifest.RunId}' was not found.");

                if (run.TenantId != manifest.TenantId)
                {
                    throw new InvalidOperationException(
                        $"TaskBlock '{manifest.BlockId}' TenantId '{manifest.TenantId}' does not match Run '{manifest.RunId}' TenantId '{run.TenantId}'.");
                }

                if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
                {
                    throw new InvalidOperationException(
                        $"Cannot register sealed task block on Run '{manifest.RunId}' in state '{run.State}'.");
                }

                var inserted = false;
                await using (var insertCmd = conn.CreateCommand())
                {
                    insertCmd.Transaction = tx;
                    insertCmd.CommandText =
                        """
                        INSERT INTO frontier_block (
                            block_id, run_id, tenant_id, partition_id, source_id, layout,
                            segment_id, store_id, generation, total_ordinals, cursor_ordinal,
                            priority_class, default_due_at_utc, sha256_hex, schema_hash, status,
                            created_at_utc, updated_at_utc
                        ) VALUES (
                            @blockId, @runId, @tenantId, @partId, @sourceId, @layout,
                            @segmentId, @storeId, @generation, @totalOrdinals, @cursorOrdinal,
                            @priorityClass, @defaultDueAt, @sha256, @schemaHash, @status,
                            @createdAt, @updatedAt
                        )
                        ON CONFLICT(block_id) DO NOTHING;
                        """;
                    insertCmd.Parameters.AddWithValue("@blockId", manifest.BlockId);
                    insertCmd.Parameters.AddWithValue("@runId", manifest.RunId.Value);
                    insertCmd.Parameters.AddWithValue("@tenantId", manifest.TenantId.Value);
                    insertCmd.Parameters.AddWithValue("@partId", manifest.PartitionId.Value);
                    insertCmd.Parameters.AddWithValue("@sourceId", manifest.SourceId);
                    insertCmd.Parameters.AddWithValue("@layout", (int)manifest.Layout);
                    insertCmd.Parameters.AddWithValue("@segmentId", manifest.SegmentId ?? string.Empty);
                    insertCmd.Parameters.AddWithValue("@storeId", manifest.StoreId);
                    insertCmd.Parameters.AddWithValue("@generation", manifest.Generation);
                    insertCmd.Parameters.AddWithValue("@totalOrdinals", manifest.TotalOrdinals);
                    insertCmd.Parameters.AddWithValue("@cursorOrdinal", manifest.CursorOrdinal);
                    insertCmd.Parameters.AddWithValue("@priorityClass", (int)manifest.PriorityClass);
                    insertCmd.Parameters.AddWithValue(
                        "@defaultDueAt",
                        manifest.DefaultDueAtUtc.HasValue ? manifest.DefaultDueAtUtc.Value.ToUniversalTime().UtcTicks : DBNull.Value);
                    insertCmd.Parameters.AddWithValue("@sha256", manifest.Sha256Hex);
                    insertCmd.Parameters.AddWithValue("@schemaHash", manifest.SchemaHash);
                    insertCmd.Parameters.AddWithValue("@status", (int)manifest.Status);
                    insertCmd.Parameters.AddWithValue("@createdAt", manifest.CreatedAtUtc.ToUniversalTime().UtcTicks);
                    insertCmd.Parameters.AddWithValue("@updatedAt", manifest.UpdatedAtUtc.ToUniversalTime().UtcTicks);

                    inserted = await insertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
                }

                if (!inserted)
                {
                    var existing = await ReadBlockByIdAsync(conn, tx, manifest.BlockId, token).ConfigureAwait(false)
                        ?? throw new InvalidOperationException($"TaskBlock '{manifest.BlockId}' vanished during idempotent lookup.");

                    if (existing.TenantId == manifest.TenantId &&
                        existing.RunId == manifest.RunId &&
                        existing.PartitionId == manifest.PartitionId &&
                        string.Equals(existing.SourceId, manifest.SourceId, StringComparison.Ordinal) &&
                        existing.Layout == manifest.Layout &&
                        string.Equals(existing.SegmentId, manifest.SegmentId, StringComparison.Ordinal) &&
                        string.Equals(existing.StoreId, manifest.StoreId, StringComparison.Ordinal) &&
                        existing.TotalOrdinals == manifest.TotalOrdinals &&
                        string.Equals(existing.Sha256Hex, manifest.Sha256Hex, StringComparison.OrdinalIgnoreCase) &&
                        string.Equals(existing.SchemaHash, manifest.SchemaHash, StringComparison.Ordinal))
                    {
                        return existing;
                    }

                    throw new InvalidOperationException(
                        $"TaskBlock '{manifest.BlockId}' is already registered with conflicting attributes.");
                }

                var remaining = manifest.TotalOrdinals - manifest.CursorOrdinal;
                if (remaining > 0)
                {
                    await UpdateRunCountersAsync(
                        conn,
                        tx,
                        manifest.RunId,
                        discoveredDelta: 0,
                        admittedDelta: 0,
                        duplicateDelta: 0,
                        unexpandedDelta: remaining,
                        skippedCancelledDelta: 0,
                        _timeProvider.GetUtcNow().UtcTicks,
                        token).ConfigureAwait(false);
                }

                return manifest;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<TaskBlockManifest?> GetBlockAsync(
        TenantId tenantId,
        string blockId,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(blockId);

        return _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                var block = await ReadBlockByIdAsync(conn, tx, blockId, token).ConfigureAwait(false);
                return block is not null && block.TenantId == tenantId ? block : null;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<TaskBlockManifest>> ListExpandableBlocksAsync(
        RunId runId,
        int limit = 100,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        return _context.ExecuteReadSnapshotAsync<IReadOnlyList<TaskBlockManifest>>(
            async (conn, tx, token) =>
            {
                var results = new List<TaskBlockManifest>(Math.Min(limit, 64));
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT b.block_id, b.run_id, b.tenant_id, b.partition_id, b.source_id, b.layout,
                           b.segment_id, b.store_id, b.generation, b.total_ordinals, b.cursor_ordinal,
                           b.priority_class, b.default_due_at_utc, b.sha256_hex, b.schema_hash, b.status,
                           b.created_at_utc, b.updated_at_utc
                    FROM frontier_block b
                    INNER JOIN runtime_run r ON r.run_id = b.run_id
                    WHERE b.run_id = @runId
                      AND b.status IN (1, 2)
                      AND b.cursor_ordinal < b.total_ordinals
                      AND r.state NOT IN (4, 5, 6, 7, 8)
                    ORDER BY b.priority_class DESC,
                             CASE WHEN b.default_due_at_utc IS NULL THEN 0 ELSE 1 END ASC,
                             b.default_due_at_utc ASC,
                             b.created_at_utc ASC,
                             b.block_id ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@runId", runId.Value);
                cmd.Parameters.AddWithValue("@limit", limit);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    results.Add(ReadBlockManifest(reader));
                }

                return results;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<BlockOrdinalOverride> ApplyOrdinalOverrideAsync(
        BlockOrdinalOverride @override,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(@override);
        ValidateOverride(@override);

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var block = await ReadBlockByIdAsync(conn, tx, @override.BlockId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"TaskBlock '{@override.BlockId}' was not found.");

                if (block.TenantId != @override.TenantId)
                {
                    throw new KeyNotFoundException(
                        $"TaskBlock '{@override.BlockId}' was not found for tenant '{@override.TenantId}'.");
                }

                // WP06-10: Reject overrides on terminal/cancelling Runs or Cancelled/Compacted blocks!
                var run = await ReadRunAsync(conn, tx, block.RunId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{block.RunId}' was not found.");

                if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
                {
                    throw new InvalidOperationException(
                        $"Cannot apply ordinal override to TaskBlock '{@override.BlockId}' while Run '{run.RunId}' is in state '{run.State}'.");
                }

                if (block.Status is TaskBlockStatus.Cancelled or TaskBlockStatus.Compacted)
                {
                    throw new InvalidOperationException(
                        $"Cannot apply ordinal override to TaskBlock '{@override.BlockId}' while in status '{block.Status}'.");
                }

                if (@override.Ordinal < 0 || @override.Ordinal >= block.TotalOrdinals)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(@override),
                        $"Override ordinal {@override.Ordinal} is outside [0, {block.TotalOrdinals}).");
                }

                BlockOrdinalOverride merged;
                await using (var upsertCmd = conn.CreateCommand())
                {
                    upsertCmd.Transaction = tx;
                    upsertCmd.CommandText =
                        """
                        INSERT INTO frontier_block_override (
                            block_id, tenant_id, ordinal, override_kind,
                            new_priority, new_due_at_utc, revision, created_at_utc
                        ) VALUES (
                            @blockId, @tenantId, @ordinal, @kind,
                            @newPriority, @newDueAt, @rev, @createdAt
                        )
                        ON CONFLICT(block_id, ordinal) DO UPDATE SET
                            override_kind = CASE
                                WHEN frontier_block_override.override_kind = 0 THEN 0
                                WHEN excluded.override_kind = 0 THEN 0
                                ELSE excluded.override_kind
                            END,
                            new_priority = CASE
                                WHEN frontier_block_override.override_kind = 0 THEN frontier_block_override.new_priority
                                ELSE COALESCE(excluded.new_priority, frontier_block_override.new_priority)
                            END,
                            new_due_at_utc = CASE
                                WHEN frontier_block_override.override_kind = 0 THEN frontier_block_override.new_due_at_utc
                                ELSE COALESCE(excluded.new_due_at_utc, frontier_block_override.new_due_at_utc)
                            END,
                            revision = CASE
                                WHEN frontier_block_override.override_kind = 0 THEN frontier_block_override.revision
                                ELSE MAX(frontier_block_override.revision + 1, excluded.revision)
                            END
                        RETURNING override_kind, new_priority, new_due_at_utc, revision, created_at_utc;
                        """;
                    upsertCmd.Parameters.AddWithValue("@blockId", @override.BlockId);
                    upsertCmd.Parameters.AddWithValue("@tenantId", @override.TenantId.Value);
                    upsertCmd.Parameters.AddWithValue("@ordinal", @override.Ordinal);
                    upsertCmd.Parameters.AddWithValue("@kind", (int)@override.Kind);
                    upsertCmd.Parameters.AddWithValue(
                        "@newPriority",
                        @override.NewPriority.HasValue ? (int)@override.NewPriority.Value : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue(
                        "@newDueAt",
                        @override.NewDueAtUtc.HasValue ? @override.NewDueAtUtc.Value.ToUniversalTime().UtcTicks : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@rev", Math.Max(1L, @override.Revision));
                    upsertCmd.Parameters.AddWithValue("@createdAt", @override.CreatedAtUtc.ToUniversalTime().UtcTicks);

                    await using var reader = await upsertCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    await reader.ReadAsync(token).ConfigureAwait(false);
                    merged = new BlockOrdinalOverride(
                        @override.BlockId,
                        @override.TenantId,
                        @override.Ordinal,
                        (BlockOrdinalOverrideKind)reader.GetInt32(0),
                        reader.IsDBNull(1) ? null : (PriorityClass)(ushort)reader.GetInt32(1),
                        reader.IsDBNull(2) ? null : new DateTimeOffset(reader.GetInt64(2), TimeSpan.Zero),
                        reader.GetInt64(3),
                        new DateTimeOffset(reader.GetInt64(4), TimeSpan.Zero));
                }

                // WP06-13: Sticky Cancel — if existing Cancel won over an incoming non-Cancel override,
                // do NOT silently re-cancel a task that may have been replayed since the original Cancel!
                var stickyCancelIgnoredIncoming = merged.Kind == BlockOrdinalOverrideKind.Cancel &&
                                                  @override.Kind != BlockOrdinalOverrideKind.Cancel;

                if (!stickyCancelIgnoredIncoming && @override.Ordinal < block.CursorOrdinal)
                {
                    await ReconcileMaterializedTaskAsync(conn, tx, block.BlockId, @override.Ordinal, merged, nowTicks, token)
                        .ConfigureAwait(false);
                }

                return merged;
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<BlockExpansionResult> ExpandBlockBatchAsync(
        TenantId tenantId,
        string blockId,
        long expectedGeneration,
        long fromOrdinal,
        IReadOnlyList<DecodedBlockTask> decodedBatch,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(blockId);
        ArgumentNullException.ThrowIfNull(decodedBatch);
        ArgumentOutOfRangeException.ThrowIfNegative(fromOrdinal);

        for (var i = 0; i < decodedBatch.Count; i++)
        {
            var item = decodedBatch[i] ?? throw new ArgumentException($"DecodedBlockTask at index {i} is null.", nameof(decodedBatch));
            if (item.Ordinal != fromOrdinal + i)
            {
                throw new ArgumentException(
                    $"DecodedBlockTask at index {i} has non-contiguous ordinal {item.Ordinal} (expected {fromOrdinal + i}).",
                    nameof(decodedBatch));
            }
        }

        IReadOnlyList<GlobalTaskId>? preallocatedIds = null;
        if (decodedBatch.Count > 0 && _externalIdAllocator is not null)
        {
            preallocatedIds = await _externalIdAllocator
                .AllocateTaskIdsAsync(_context.Options.IdNamespace, decodedBatch.Count, ct)
                .ConfigureAwait(false);
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var block = await ReadBlockByIdAsync(conn, tx, blockId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found.");

                if (block.TenantId != tenantId)
                {
                    throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found for tenant '{tenantId}'.");
                }

                var run = await ReadRunAsync(conn, tx, block.RunId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Run '{block.RunId}' was not found.");

                if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
                {
                    throw new InvalidOperationException(
                        $"Cannot expand TaskBlock '{blockId}' while Run '{run.RunId}' is in state '{run.State}'.");
                }

                if (block.Status is TaskBlockStatus.Cancelled or TaskBlockStatus.Staging or TaskBlockStatus.Compacted)
                {
                    throw new InvalidOperationException($"TaskBlock '{blockId}' is in non-expandable status '{block.Status}'.");
                }

                if (block.Generation != expectedGeneration)
                {
                    throw new InvalidOperationException(
                        $"TaskBlock '{blockId}' generation mismatch: expected {expectedGeneration}, actual {block.Generation}.");
                }

                if (block.Status is not (TaskBlockStatus.Sealed or TaskBlockStatus.Expanding))
                {
                    throw new InvalidOperationException($"TaskBlock '{blockId}' is in non-expandable status '{block.Status}'.");
                }

                if (block.CursorOrdinal != fromOrdinal)
                {
                    throw new InvalidOperationException(
                        $"TaskBlock '{blockId}' cursor mismatch: expected {fromOrdinal}, actual {block.CursorOrdinal}.");
                }

                var toExclusive = checked(fromOrdinal + decodedBatch.Count);
                if (toExclusive > block.TotalOrdinals)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(decodedBatch),
                        $"Expansion range [{fromOrdinal}, {toExclusive}) exceeds TotalOrdinals ({block.TotalOrdinals}).");
                }

                if (decodedBatch.Count == 0)
                {
                    return new BlockExpansionResult(
                        blockId,
                        fromOrdinal,
                        fromOrdinal,
                        block.CursorOrdinal,
                        block.Generation,
                        [],
                        0,
                        0,
                        block.CursorOrdinal >= block.TotalOrdinals);
                }

                var overrides = await LoadOverridesForRangeAsync(conn, tx, blockId, fromOrdinal, toExclusive, token)
                    .ConfigureAwait(false);
                var existingOrdinals = await LoadExistingBlockOrdinalsAsync(conn, tx, blockId, fromOrdinal, toExclusive, token)
                    .ConfigureAwait(false);

                long internalNextId = 0;
                if (preallocatedIds is null)
                {
                    var range = await SqliteIdRangeAuthority
                        .AllocateRangeInTransactionAsync(conn, tx, _context.Options.IdNamespace, decodedBatch.Count, nowTicks, token)
                        .ConfigureAwait(false);
                    internalNextId = range.StartId;
                }

                var preallocCursor = 0;
                var materializedIds = new List<GlobalTaskId>(decodedBatch.Count);
                var skippedCancelled = 0;
                var skippedDuplicate = 0;

                foreach (var item in decodedBatch)
                {
                    if (existingOrdinals.Contains(item.Ordinal))
                    {
                        skippedDuplicate++;
                        continue;
                    }

                    var spec = item.Spec;
                    if (overrides.TryGetValue(item.Ordinal, out var ov))
                    {
                        if (ov.Kind == BlockOrdinalOverrideKind.Cancel)
                        {
                            skippedCancelled++;
                            continue;
                        }

                        spec = ApplyOverrideToSpec(spec, ov.NewPriority, ov.NewDueAtUtc);
                    }

                    var boundSpec = spec.SpiderId is { IsValid: true } && !string.IsNullOrWhiteSpace(spec.SpiderVersionHash)
                        ? spec
                        : spec.WithBinding(run.SpiderId, run.PackageVersion.ContentHash);

                    DedupKey? dedupKey = null;
                    if (boundSpec.DedupPolicy != DedupPolicy.None)
                    {
                        dedupKey = item.CanonicalKey
                            ?? throw new ArgumentException(
                                $"DecodedBlockTask ordinal {item.Ordinal} requires a non-null CanonicalKey when DedupPolicy != None.",
                                nameof(decodedBatch));
                    }
                    int collisionOrdinal = 0;
                    if (dedupKey is not null)
                    {
                        if (dedupKey.TenantId != tenantId)
                        {
                            throw new InvalidOperationException(
                                $"DecodedBlockTask ordinal {item.Ordinal} DedupKey tenant '{dedupKey.TenantId}' does not match '{tenantId}'.");
                        }

                        var (isDup, nextCollisionOrd) = await CheckExactDedupBucketAsync(conn, tx, dedupKey, token)
                            .ConfigureAwait(false);
                        if (isDup)
                        {
                            skippedDuplicate++;
                            continue;
                        }

                        collisionOrdinal = nextCollisionOrd;
                    }

                    var taskId = preallocatedIds is not null
                        ? preallocatedIds[preallocCursor++]
                        : new GlobalTaskId(internalNextId++);

                    var maxAttempts = Math.Max(1, boundSpec.Request?.RetryPolicy.MaxAttempts ?? 3);
                    await InsertExpandedTaskRowAsync(
                        conn,
                        tx,
                        taskId,
                        run.RunId,
                        block.PartitionId,
                        blockId,
                        item.Ordinal,
                        boundSpec,
                        maxAttempts,
                        nowTicks,
                        token).ConfigureAwait(false);

                    if (dedupKey is not null)
                    {
                        await InsertDedupKeyRowAsync(conn, tx, dedupKey, collisionOrdinal, taskId, run.RunId, nowTicks, token)
                            .ConfigureAwait(false);
                    }

                    materializedIds.Add(taskId);
                }

                await InvokeFaultHookAsync("expand.after_insert_before_cursor", token).ConfigureAwait(false);

                var completed = toExclusive >= block.TotalOrdinals;
                var nextGen = block.Generation + 1;
                var nextStatus = completed ? TaskBlockStatus.Completed : TaskBlockStatus.Expanding;

                await using (var advanceCmd = conn.CreateCommand())
                {
                    advanceCmd.Transaction = tx;
                    advanceCmd.CommandText =
                        """
                        UPDATE frontier_block
                        SET cursor_ordinal = @cursor,
                            generation = @gen,
                            status = @status,
                            updated_at_utc = @now
                        WHERE block_id = @blockId
                          AND generation = @expectedGen;
                        """;
                    advanceCmd.Parameters.AddWithValue("@cursor", toExclusive);
                    advanceCmd.Parameters.AddWithValue("@gen", nextGen);
                    advanceCmd.Parameters.AddWithValue("@status", (int)nextStatus);
                    advanceCmd.Parameters.AddWithValue("@now", nowTicks);
                    advanceCmd.Parameters.AddWithValue("@blockId", blockId);
                    advanceCmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
                    if (await advanceCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) != 1)
                    {
                        throw new InvalidOperationException($"Concurrent modification advancing TaskBlock '{blockId}'.");
                    }
                }

                await UpdateRunCountersAsync(
                    conn,
                    tx,
                    run.RunId,
                    discoveredDelta: decodedBatch.Count,
                    admittedDelta: materializedIds.Count,
                    duplicateDelta: skippedDuplicate,
                    unexpandedDelta: -decodedBatch.Count,
                    skippedCancelledDelta: skippedCancelled,
                    nowTicks,
                    token).ConfigureAwait(false);

                await InvokeFaultHookAsync("expand.before_tx_commit", token).ConfigureAwait(false);

                return new BlockExpansionResult(
                    blockId,
                    fromOrdinal,
                    toExclusive,
                    toExclusive,
                    nextGen,
                    materializedIds,
                    skippedCancelled,
                    skippedDuplicate,
                    completed);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask<bool> TrySwitchSegmentManifestAsync(
        string segmentId,
        long expectedGeneration,
        ColdSegmentManifestRecord nextManifest,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentNullException.ThrowIfNull(nextManifest);
        ArgumentOutOfRangeException.ThrowIfNegative(expectedGeneration);
        if (!string.Equals(segmentId, nextManifest.SegmentId, StringComparison.Ordinal))
        {
            throw new ArgumentException("NextManifest.SegmentId must match segmentId.", nameof(nextManifest));
        }

        if (nextManifest.Generation <= expectedGeneration)
        {
            throw new ArgumentOutOfRangeException(
                nameof(nextManifest),
                "NextManifest.Generation must be strictly greater than expectedGeneration.");
        }

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;

                if (expectedGeneration == 0)
                {
                    cmd.CommandText =
                        """
                        INSERT INTO frontier_segment_manifest (
                            segment_id, tenant_id, partition_id, store_id, object_key, format_version,
                            record_count, total_bytes, sha256_hex, generation, status,
                            sealed_at_utc, updated_at_utc
                        ) VALUES (
                            @segmentId, @tenantId, @partId, @storeId, @objectKey, @formatVer,
                            @recordCount, @totalBytes, @sha256, @generation, @status,
                            @sealedAt, @updatedAt
                        )
                        ON CONFLICT(segment_id) DO NOTHING;
                        """;
                }
                else
                {
                    cmd.CommandText =
                        """
                        UPDATE frontier_segment_manifest
                        SET tenant_id = @tenantId,
                            partition_id = @partId,
                            store_id = @storeId,
                            object_key = @objectKey,
                            format_version = @formatVer,
                            record_count = @recordCount,
                            total_bytes = @totalBytes,
                            sha256_hex = @sha256,
                            generation = @generation,
                            status = @status,
                            sealed_at_utc = @sealedAt,
                            updated_at_utc = @updatedAt
                        WHERE segment_id = @segmentId
                          AND generation = @expectedGen;
                        """;
                    cmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
                }

                cmd.Parameters.AddWithValue("@segmentId", nextManifest.SegmentId);
                cmd.Parameters.AddWithValue("@tenantId", nextManifest.TenantId is { IsValid: true } tid ? tid.Value : string.Empty);
                cmd.Parameters.AddWithValue("@partId", nextManifest.PartitionId.Value);
                cmd.Parameters.AddWithValue("@storeId", nextManifest.StoreId);
                cmd.Parameters.AddWithValue("@objectKey", nextManifest.ObjectKey);
                cmd.Parameters.AddWithValue("@formatVer", nextManifest.FormatVersion);
                cmd.Parameters.AddWithValue("@recordCount", nextManifest.RecordCount);
                cmd.Parameters.AddWithValue("@totalBytes", nextManifest.TotalBytes);
                cmd.Parameters.AddWithValue("@sha256", nextManifest.Sha256Hex);
                cmd.Parameters.AddWithValue("@generation", nextManifest.Generation);
                cmd.Parameters.AddWithValue("@status", (int)nextManifest.Status);
                cmd.Parameters.AddWithValue("@sealedAt", nextManifest.SealedAtUtc.ToUniversalTime().UtcTicks);
                cmd.Parameters.AddWithValue("@updatedAt", nextManifest.UpdatedAtUtc.ToUniversalTime().UtcTicks);

                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<ColdSegmentManifestRecord?> GetSegmentManifestAsync(
        string segmentId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);

        return _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT segment_id, partition_id, store_id, object_key, format_version,
                           record_count, total_bytes, sha256_hex, generation, status,
                           sealed_at_utc, updated_at_utc, tenant_id
                    FROM frontier_segment_manifest
                    WHERE segment_id = @segmentId
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("@segmentId", segmentId);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadSegmentManifest(reader) : null;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ColdSegmentManifestRecord>> ListSegmentManifestsAsync(
        PartitionId? partitionId = null,
        ColdSegmentStatus? status = null,
        int limit = 100,
        TenantId? tenantId = null,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        if (tenantId is { IsValid: false })
        {
            throw new ArgumentException("TenantId must be initialized when specified.", nameof(tenantId));
        }

        return _context.ExecuteReadSnapshotAsync<IReadOnlyList<ColdSegmentManifestRecord>>(
            async (conn, tx, token) =>
            {
                var results = new List<ColdSegmentManifestRecord>(Math.Min(limit, 64));
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT segment_id, partition_id, store_id, object_key, format_version,
                           record_count, total_bytes, sha256_hex, generation, status,
                           sealed_at_utc, updated_at_utc, tenant_id
                    FROM frontier_segment_manifest
                    WHERE (@partId IS NULL OR partition_id = @partId)
                      AND (@status IS NULL OR status = @status)
                      AND (@tenantId IS NULL OR tenant_id = @tenantId)
                    ORDER BY segment_id ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@partId", partitionId.HasValue ? partitionId.Value.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@status", status.HasValue ? (int)status.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@tenantId", tenantId is { IsValid: true } filterTenant ? filterTenant.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@limit", limit);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    results.Add(ReadSegmentManifest(reader));
                }

                return results;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<bool> MarkSegmentPendingDeleteAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE frontier_segment_manifest
                    SET status = @status,
                        updated_at_utc = @now
                    WHERE segment_id = @segmentId
                      AND generation = @expectedGen;
                    """;
                cmd.Parameters.AddWithValue("@status", (int)ColdSegmentStatus.PendingDelete);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@segmentId", segmentId);
                cmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<bool> DeletePendingSegmentManifestAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    DELETE FROM frontier_segment_manifest
                    WHERE segment_id = @segmentId
                      AND generation = @expectedGen
                      AND status = @pendingStatus;
                    """;
                cmd.Parameters.AddWithValue("@segmentId", segmentId);
                cmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
                cmd.Parameters.AddWithValue("@pendingStatus", (int)ColdSegmentStatus.PendingDelete);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }

    private ValueTask InvokeFaultHookAsync(string stage, CancellationToken ct) =>
        _faultInjectionHook is not null ? _faultInjectionHook(stage, ct) : ValueTask.CompletedTask;

    private static async ValueTask<RunControlRow?> ReadRunAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT run_id, tenant_id, spider_id, package_id, package_version, package_content_hash, state
            FROM runtime_run
            WHERE run_id = @runId
            LIMIT 1;
            """;
        cmd.Parameters.AddWithValue("@runId", runId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new RunControlRow(
            new RunId(reader.GetString(0)),
            new TenantId(reader.GetString(1)),
            new SpiderId(reader.GetString(2)),
            new PackageVersionKey(reader.GetString(3), reader.GetString(4), reader.GetString(5)),
            (RunState)reader.GetInt32(6));
    }

    private static async ValueTask<TaskBlockManifest?> ReadBlockByIdAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string blockId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT block_id, run_id, tenant_id, partition_id, source_id, layout,
                   segment_id, store_id, generation, total_ordinals, cursor_ordinal,
                   priority_class, default_due_at_utc, sha256_hex, schema_hash, status,
                   created_at_utc, updated_at_utc
            FROM frontier_block
            WHERE block_id = @blockId
            LIMIT 1;
            """;
        cmd.Parameters.AddWithValue("@blockId", blockId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadBlockManifest(reader) : null;
    }

    private static async ValueTask ReconcileMaterializedTaskAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string blockId,
        long ordinal,
        BlockOrdinalOverride merged,
        long nowTicks,
        CancellationToken ct)
    {
        long taskId;
        TaskState state;
        long leaseEpoch;
        byte[] specBytes;

        await using (var selectCmd = conn.CreateCommand())
        {
            selectCmd.Transaction = tx;
            selectCmd.CommandText =
                """
                SELECT task_id, state, lease_epoch, spec_json
                FROM runtime_task
                WHERE block_id = @blockId
                  AND block_ordinal = @ordinal
                LIMIT 1;
                """;
            selectCmd.Parameters.AddWithValue("@blockId", blockId);
            selectCmd.Parameters.AddWithValue("@ordinal", ordinal);

            await using var reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                return;
            }

            taskId = reader.GetInt64(0);
            state = (TaskState)reader.GetInt32(1);
            leaseEpoch = reader.GetInt64(2);
            specBytes = (byte[])reader.GetValue(3);
        }

        if (state is TaskState.Succeeded or TaskState.Dead or TaskState.Cancelled)
        {
            return;
        }

        if (merged.Kind == BlockOrdinalOverrideKind.Cancel)
        {
            await using (var cancelCmd = conn.CreateCommand())
            {
                cancelCmd.Transaction = tx;
                cancelCmd.CommandText =
                    """
                    UPDATE runtime_task
                    SET state = 7,
                        lease_owner = NULL,
                        lease_until_utc = NULL,
                        lease_epoch = lease_epoch + 1,
                        updated_at_utc = @now
                    WHERE task_id = @taskId;
                    """;
                cancelCmd.Parameters.AddWithValue("@now", nowTicks);
                cancelCmd.Parameters.AddWithValue("@taskId", taskId);
                await cancelCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (state is TaskState.Leased or TaskState.Running)
            {
                await using var closeAttempt = conn.CreateCommand();
                closeAttempt.Transaction = tx;
                closeAttempt.CommandText =
                    """
                    UPDATE runtime_attempt
                    SET resulting_state = 7,
                        error_category = @errCat,
                        error_summary = 'Cancelled by block ordinal override',
                        completed_at_utc = @now
                    WHERE task_id = @taskId
                      AND lease_epoch = @epoch
                      AND completed_at_utc IS NULL;
                    """;
                closeAttempt.Parameters.AddWithValue("@errCat", (int)ErrorCategory.Cancelled);
                closeAttempt.Parameters.AddWithValue("@now", nowTicks);
                closeAttempt.Parameters.AddWithValue("@taskId", taskId);
                closeAttempt.Parameters.AddWithValue("@epoch", leaseEpoch);
                await closeAttempt.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            return;
        }

        var existingSpec = SqliteTaskSerialization.DeserializeSpec(specBytes);
        var updatedSpec = ApplyOverrideToSpec(existingSpec, merged.NewPriority, merged.NewDueAtUtc);
        var updatedBytes = SqliteTaskSerialization.SerializeSpec(updatedSpec);
        // WP06-03: Persist clamped DueAtUtc identically in both spec_json and available_at_utc!
        DateTimeOffset? effectiveDueAt = merged.NewDueAtUtc.HasValue ? updatedSpec.DueAtUtc : null;

        await using var updateCmd = conn.CreateCommand();
        updateCmd.Transaction = tx;
        updateCmd.CommandText =
            """
            UPDATE runtime_task
            SET priority_bucket = COALESCE(@newPriority, priority_bucket),
                available_at_utc = CASE
                    WHEN state IN (0, 1, 5) AND @newDueAt IS NOT NULL THEN @newDueAt
                    ELSE available_at_utc
                END,
                spec_json = @specJson,
                updated_at_utc = @now
            WHERE task_id = @taskId;
            """;
        updateCmd.Parameters.AddWithValue("@newPriority", merged.NewPriority.HasValue ? (int)merged.NewPriority.Value : DBNull.Value);
        updateCmd.Parameters.AddWithValue(
            "@newDueAt",
            effectiveDueAt.HasValue ? effectiveDueAt.Value.ToUniversalTime().UtcTicks : DBNull.Value);
        updateCmd.Parameters.AddWithValue("@specJson", updatedBytes);
        updateCmd.Parameters.AddWithValue("@now", nowTicks);
        updateCmd.Parameters.AddWithValue("@taskId", taskId);
        await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<Dictionary<long, BlockOrdinalOverride>> LoadOverridesForRangeAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string blockId,
        long fromOrdinal,
        long toExclusive,
        CancellationToken ct)
    {
        var map = new Dictionary<long, BlockOrdinalOverride>();
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT block_id, tenant_id, ordinal, override_kind, new_priority, new_due_at_utc, revision, created_at_utc
            FROM frontier_block_override
            WHERE block_id = @blockId
              AND ordinal >= @fromOrd
              AND ordinal < @toOrd;
            """;
        cmd.Parameters.AddWithValue("@blockId", blockId);
        cmd.Parameters.AddWithValue("@fromOrd", fromOrdinal);
        cmd.Parameters.AddWithValue("@toOrd", toExclusive);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var ov = new BlockOrdinalOverride(
                reader.GetString(0),
                new TenantId(reader.GetString(1)),
                reader.GetInt64(2),
                (BlockOrdinalOverrideKind)reader.GetInt32(3),
                reader.IsDBNull(4) ? null : (PriorityClass)(ushort)reader.GetInt32(4),
                reader.IsDBNull(5) ? null : new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
                reader.GetInt64(6),
                new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero));
            map[ov.Ordinal] = ov;
        }

        return map;
    }

    private static async ValueTask<HashSet<long>> LoadExistingBlockOrdinalsAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string blockId,
        long fromOrdinal,
        long toExclusive,
        CancellationToken ct)
    {
        var set = new HashSet<long>();
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT block_ordinal
            FROM runtime_task
            WHERE block_id = @blockId
              AND block_ordinal >= @fromOrd
              AND block_ordinal < @toOrd;
            """;
        cmd.Parameters.AddWithValue("@blockId", blockId);
        cmd.Parameters.AddWithValue("@fromOrd", fromOrdinal);
        cmd.Parameters.AddWithValue("@toOrd", toExclusive);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            set.Add(reader.GetInt64(0));
        }

        return set;
    }

    private static async ValueTask<(bool IsDuplicate, int NextCollisionOrdinal)> CheckExactDedupBucketAsync(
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
            SELECT collision_ordinal, canonical_key_bytes
            FROM frontier_key_index
            WHERE tenant_id = @tenant
              AND dedup_scope = @scope
              AND source_id = @source
              AND auth_scope = @auth
              AND task_kind = @kind
              AND normalizer_version = @normVer
              AND fingerprint_hi = @fpHi
              AND fingerprint_lo = @fpLo
            ORDER BY collision_ordinal ASC;
            """;
        cmd.Parameters.AddWithValue("@tenant", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@scope", key.Scope);
        cmd.Parameters.AddWithValue("@source", key.SourceId);
        cmd.Parameters.AddWithValue("@auth", key.AuthorizationScope);
        cmd.Parameters.AddWithValue("@kind", (int)key.TaskKind);
        cmd.Parameters.AddWithValue("@normVer", key.NormalizerVersion);
        cmd.Parameters.AddWithValue("@fpHi", fpHi);
        cmd.Parameters.AddWithValue("@fpLo", fpLo);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var ord = reader.GetInt32(0);
            var existingBytes = (byte[])reader.GetValue(1);
            if (existingBytes.AsSpan().SequenceEqual(key.CanonicalKey.Span))
            {
                return (true, ord);
            }

            if (ord > maxOrdinal)
            {
                maxOrdinal = ord;
            }
        }

        return (false, maxOrdinal + 1);
    }

    private static async ValueTask InsertExpandedTaskRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        RunId runId,
        PartitionId partitionId,
        string blockId,
        long blockOrdinal,
        TaskSpec spec,
        int maxAttempts,
        long nowTicks,
        CancellationToken ct)
    {
        var specBytes = SqliteTaskSerialization.SerializeSpec(spec);
        var availTicks = spec.DueAtUtc.HasValue ? spec.DueAtUtc.Value.ToUniversalTime().UtcTicks : nowTicks;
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
                business_key, operation_name, handler_name, block_id, block_ordinal,
                spec_json, created_at_utc, updated_at_utc
            ) VALUES (
                @taskId, @runId, @partId, @sourceId, @kind, 1,
                @priority, @avail, @deadline,
                NULL, 0, NULL,
                0, @maxAttempts, NULL, NULL,
                @bkey, @opName, @handlerName, @blockId, @blockOrd,
                @specJson, @now, @now
            );
            """;
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        cmd.Parameters.AddWithValue("@sourceId", sourceId);
        cmd.Parameters.AddWithValue("@kind", (int)spec.TaskKind);
        cmd.Parameters.AddWithValue("@priority", (int)spec.Priority);
        cmd.Parameters.AddWithValue("@avail", availTicks);
        cmd.Parameters.AddWithValue("@deadline", spec.DeadlineUtc.HasValue ? spec.DeadlineUtc.Value.ToUniversalTime().UtcTicks : DBNull.Value);
        cmd.Parameters.AddWithValue("@maxAttempts", maxAttempts);
        cmd.Parameters.AddWithValue("@bkey", spec.BusinessKey is not null ? spec.BusinessKey : DBNull.Value);
        cmd.Parameters.AddWithValue("@opName", spec.OperationId is not null ? spec.OperationId : DBNull.Value);
        cmd.Parameters.AddWithValue("@handlerName", spec.HandlerId is not null ? spec.HandlerId : DBNull.Value);
        cmd.Parameters.AddWithValue("@blockId", blockId);
        cmd.Parameters.AddWithValue("@blockOrd", blockOrdinal);
        cmd.Parameters.AddWithValue("@specJson", specBytes);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertDedupKeyRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        DedupKey key,
        int collisionOrdinal,
        GlobalTaskId taskId,
        RunId runId,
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
                @normVer, @fpHi, @fpLo, @collOrd,
                @keyBytes, @taskId, @runId, @now
            );
            """;
        cmd.Parameters.AddWithValue("@tenant", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@scope", key.Scope);
        cmd.Parameters.AddWithValue("@source", key.SourceId);
        cmd.Parameters.AddWithValue("@auth", key.AuthorizationScope);
        cmd.Parameters.AddWithValue("@kind", (int)key.TaskKind);
        cmd.Parameters.AddWithValue("@normVer", key.NormalizerVersion);
        cmd.Parameters.AddWithValue("@fpHi", fpHi);
        cmd.Parameters.AddWithValue("@fpLo", fpLo);
        cmd.Parameters.AddWithValue("@collOrd", collisionOrdinal);
        cmd.Parameters.AddWithValue("@keyBytes", key.CanonicalKey.ToArray());
        cmd.Parameters.AddWithValue("@taskId", taskId.Value);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdateRunCountersAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        long discoveredDelta,
        long admittedDelta,
        long duplicateDelta,
        long unexpandedDelta,
        long skippedCancelledDelta,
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
                unexpanded_count = MAX(0, unexpanded_count + @unexp),
                skipped_cancelled_count = skipped_cancelled_count + @skipCancel,
                updated_at_utc = @now
            WHERE run_id = @runId;
            """;
        cmd.Parameters.AddWithValue("@disc", discoveredDelta);
        cmd.Parameters.AddWithValue("@adm", admittedDelta);
        cmd.Parameters.AddWithValue("@dup", duplicateDelta);
        cmd.Parameters.AddWithValue("@unexp", unexpandedDelta);
        cmd.Parameters.AddWithValue("@skipCancel", skippedCancelledDelta);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static TaskBlockManifest ReadBlockManifest(SqliteDataReader reader) =>
        new(
            reader.GetString(0),
            new RunId(reader.GetString(1)),
            new TenantId(reader.GetString(2)),
            new PartitionId(reader.GetInt32(3)),
            reader.GetString(4),
            (TaskStorageLayout)reader.GetInt32(5),
            reader.GetString(6),
            reader.GetString(7),
            reader.GetInt64(8),
            reader.GetInt64(9),
            reader.GetInt64(10),
            (PriorityClass)(ushort)reader.GetInt32(11),
            reader.IsDBNull(12) ? null : new DateTimeOffset(reader.GetInt64(12), TimeSpan.Zero),
            reader.GetString(13),
            reader.GetString(14),
            (TaskBlockStatus)reader.GetInt32(15),
            new DateTimeOffset(reader.GetInt64(16), TimeSpan.Zero),
            new DateTimeOffset(reader.GetInt64(17), TimeSpan.Zero));

    private static ColdSegmentManifestRecord ReadSegmentManifest(SqliteDataReader reader)
    {
        var tenantStr = reader.IsDBNull(12) ? string.Empty : reader.GetString(12);
        return new ColdSegmentManifestRecord(
            reader.GetString(0),
            new PartitionId(reader.GetInt32(1)),
            reader.GetString(2),
            reader.GetString(3),
            reader.GetInt32(4),
            reader.GetInt64(5),
            reader.GetInt64(6),
            reader.GetString(7),
            reader.GetInt64(8),
            (ColdSegmentStatus)reader.GetInt32(9),
            new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero),
            new DateTimeOffset(reader.GetInt64(11), TimeSpan.Zero),
            string.IsNullOrWhiteSpace(tenantStr) ? null : new TenantId(tenantStr));
    }

    private static TaskSpec ApplyOverrideToSpec(TaskSpec spec, PriorityClass? newPriority, DateTimeOffset? newDueAt)
    {
        if (!newPriority.HasValue && !newDueAt.HasValue)
        {
            return spec;
        }

        // WP06-03: Deterministically clamp DeferDue to spec.DeadlineUtc so overrides past deadline NEVER brick expansion!
        var effectiveDueAt = newDueAt ?? spec.DueAtUtc;
        if (effectiveDueAt.HasValue && spec.DeadlineUtc.HasValue && effectiveDueAt.Value > spec.DeadlineUtc.Value)
        {
            effectiveDueAt = spec.DeadlineUtc.Value;
        }

        return new TaskSpec(
            spec.TaskKind,
            spec.SpiderId,
            spec.SpiderVersionHash,
            spec.OperationId,
            spec.HandlerId,
            spec.InputSchemaVersion,
            spec.InputPayloadUtf8,
            spec.Request,
            spec.BusinessKey,
            spec.SourceId,
            spec.SessionId,
            newPriority ?? spec.Priority,
            effectiveDueAt,
            spec.DeadlineUtc,
            spec.DedupPolicy,
            spec.AffinityKey,
            spec.ParentTaskId,
            spec.ChildOrdinal);
    }

    private static void ValidateBlockManifest(TaskBlockManifest manifest)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(manifest.BlockId);
        if (!manifest.RunId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(manifest));
        }

        if (!manifest.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(manifest));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(manifest.SourceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(manifest.SegmentId);
        ArgumentException.ThrowIfNullOrWhiteSpace(manifest.StoreId);
        ArgumentException.ThrowIfNullOrWhiteSpace(manifest.Sha256Hex);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.Generation);
        ArgumentOutOfRangeException.ThrowIfNegative(manifest.TotalOrdinals);
        if (manifest.CursorOrdinal < 0 || manifest.CursorOrdinal > manifest.TotalOrdinals)
        {
            throw new ArgumentOutOfRangeException(nameof(manifest), "CursorOrdinal must be in [0, TotalOrdinals].");
        }
    }

    private static void ValidateOverride(BlockOrdinalOverride ov)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ov.BlockId);
        if (!ov.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(ov));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(ov.Ordinal);
        if (ov.Kind == BlockOrdinalOverrideKind.Reprioritize && !ov.NewPriority.HasValue)
        {
            throw new ArgumentException("Reprioritize override requires NewPriority.", nameof(ov));
        }

        if (ov.Kind == BlockOrdinalOverrideKind.DeferDue && !ov.NewDueAtUtc.HasValue)
        {
            throw new ArgumentException("DeferDue override requires NewDueAtUtc.", nameof(ov));
        }
    }

    private sealed record RunControlRow(
        RunId RunId,
        TenantId TenantId,
        SpiderId SpiderId,
        PackageVersionKey PackageVersion,
        RunState State);
}
