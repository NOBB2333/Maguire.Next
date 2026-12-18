using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL L2 implementation of <see cref="ITaskBlockStore"/> providing ACID cold task block
/// registration, concurrent ordinal overrides reconciled against materialized <c>runtime.task</c> rows, atomic
/// cursor-fenced batch expansion with exact <c>frontier.key_index</c> collision-safe deduplication and
/// <c>UNIQUE(block_id, block_ordinal)</c>, and compare-and-swap cold segment manifest generation switching
/// (TECHNICAL-SPEC.md §7.2–§7.4, R11, R16, R18).
/// Enforces strict deadlock-free lock order:
/// <c>runtime.run (FOR SHARE) -&gt; frontier.block (FOR UPDATE) -&gt; frontier.block_override -&gt; runtime.task (ORDER BY task_id ASC FOR UPDATE) -&gt; key_index advisory locks -&gt; run_partition_counters</c>.
/// </summary>
public sealed class PostgresTaskBlockStore : ITaskBlockStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly IIdAllocator? _externalIdAllocator;
    private readonly Func<int, CancellationToken, ValueTask<IReadOnlyList<GlobalTaskId>>>? _sharedIdAllocator;
    private readonly LocalIdPool? _localIdPool;
    private readonly Func<string, CancellationToken, ValueTask>? _faultInjectionHook;

    /// <summary>Initializes a standalone <see cref="PostgresTaskBlockStore"/> owning its connection pool.</summary>
    public PostgresTaskBlockStore(PostgresPersistenceOptions options, IIdAllocator? idAllocator = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
        _externalIdAllocator = idAllocator;
        if (idAllocator is null)
        {
            _localIdPool = new LocalIdPool(
                new PostgresIdRangeAuthority(_dataSource, _options.CommandTimeoutSeconds),
                _options.IdNamespace,
                _options.IdAllocatorBlockSize);
        }
    }

    internal PostgresTaskBlockStore(
        PostgresPersistenceOptions options,
        NpgsqlDataSource sharedDataSource,
        IIdAllocator? externalIdAllocator,
        Func<int, CancellationToken, ValueTask<IReadOnlyList<GlobalTaskId>>>? sharedIdAllocator,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
        _externalIdAllocator = externalIdAllocator;
        _sharedIdAllocator = sharedIdAllocator;
        if (externalIdAllocator is null && sharedIdAllocator is null)
        {
            _localIdPool = new LocalIdPool(
                new PostgresIdRangeAuthority(_dataSource, _options.CommandTimeoutSeconds),
                _options.IdNamespace,
                _options.IdAllocatorBlockSize);
        }

        _faultInjectionHook = faultInjectionHook;
    }

    /// <summary>Runs advisory-lock guarded PostgreSQL V001–V005 migrations using this store's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<TaskBlockManifest> RegisterSealedBlockAsync(
        TaskBlockManifest manifest,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ValidateBlockManifest(manifest);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Lock order 1: runtime.run FOR SHARE.
            var run = await ReadRunForShareAsync(conn, tx, manifest.RunId, ct).ConfigureAwait(false)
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
            await using (var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO frontier.block (
                    block_id, run_id, tenant_id, partition_id, source_id,
                    layout, layout_kind, segment_id, store_id, generation,
                    start_ordinal, end_ordinal, expanded_cursor, expected_count,
                    total_ordinals, cursor_ordinal, priority_class, default_due_at,
                    sha256_hex, digest_sha256, schema_hash, status,
                    created_at, updated_at
                ) VALUES (
                    @blockId, @runId, @tenantId, @partId, @sourceId,
                    @layout, @layout, @segmentId, @storeId, @generation,
                    0, @totalOrdinals, @cursorOrdinal, @totalOrdinals,
                    @totalOrdinals, @cursorOrdinal, @priorityClass, @defaultDueAt,
                    @sha256, @sha256, @schemaHash, @status,
                    @createdAt, @updatedAt
                )
                ON CONFLICT (block_id) DO NOTHING;
                """,
                conn,
                tx))
            {
                insertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insertCmd.Parameters.AddWithValue("@blockId", manifest.BlockId);
                insertCmd.Parameters.AddWithValue("@runId", manifest.RunId.Value);
                insertCmd.Parameters.AddWithValue("@tenantId", manifest.TenantId.Value);
                insertCmd.Parameters.AddWithValue("@partId", manifest.PartitionId.Value);
                insertCmd.Parameters.AddWithValue("@sourceId", manifest.SourceId);
                insertCmd.Parameters.AddWithValue("@layout", (short)manifest.Layout);
                insertCmd.Parameters.Add(new NpgsqlParameter("@segmentId", NpgsqlDbType.Text)
                {
                    Value = string.IsNullOrWhiteSpace(manifest.SegmentId) ? DBNull.Value : manifest.SegmentId,
                });
                insertCmd.Parameters.AddWithValue("@storeId", manifest.StoreId);
                insertCmd.Parameters.AddWithValue("@generation", manifest.Generation);
                insertCmd.Parameters.AddWithValue("@totalOrdinals", manifest.TotalOrdinals);
                insertCmd.Parameters.AddWithValue("@cursorOrdinal", manifest.CursorOrdinal);
                insertCmd.Parameters.AddWithValue("@priorityClass", (short)manifest.PriorityClass);
                insertCmd.Parameters.Add(new NpgsqlParameter("@defaultDueAt", NpgsqlDbType.TimestampTz)
                {
                    Value = manifest.DefaultDueAtUtc.HasValue ? manifest.DefaultDueAtUtc.Value : DBNull.Value,
                });
                insertCmd.Parameters.AddWithValue("@sha256", manifest.Sha256Hex);
                insertCmd.Parameters.AddWithValue("@schemaHash", manifest.SchemaHash);
                insertCmd.Parameters.AddWithValue("@status", (short)manifest.Status);
                insertCmd.Parameters.AddWithValue("@createdAt", manifest.CreatedAtUtc);
                insertCmd.Parameters.AddWithValue("@updatedAt", manifest.UpdatedAtUtc);

                inserted = await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
            }

            if (!inserted)
            {
                var existing = await ReadBlockByIdAsync(conn, tx, manifest.BlockId, lockForUpdate: false, ct)
                    .ConfigureAwait(false)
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
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return existing;
                }

                throw new InvalidOperationException(
                    $"TaskBlock '{manifest.BlockId}' is already registered with conflicting attributes.");
            }

            var remainingUnexpanded = manifest.TotalOrdinals - manifest.CursorOrdinal;
            if (remainingUnexpanded > 0)
            {
                await UpsertPartitionCountersDeltaAsync(
                    conn,
                    tx,
                    manifest.RunId,
                    manifest.PartitionId,
                    discoveredDelta: 0,
                    admittedDelta: 0,
                    duplicateDelta: 0,
                    unexpandedDelta: remainingUnexpanded,
                    skippedCancelledDelta: 0,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return manifest;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<TaskBlockManifest?> GetBlockAsync(
        TenantId tenantId,
        string blockId,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(blockId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        var block = await ReadBlockByIdAsync(conn, tx: null, blockId, lockForUpdate: false, ct).ConfigureAwait(false);
        return block is not null && block.TenantId == tenantId ? block : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskBlockManifest>> ListExpandableBlocksAsync(
        RunId runId,
        int limit = 100,
        CancellationToken ct = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        var results = new List<TaskBlockManifest>(Math.Min(limit, 64));
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT b.block_id, b.run_id, b.tenant_id, b.partition_id, b.source_id, b.layout,
                   COALESCE(b.segment_id, ''), b.store_id, b.generation, b.total_ordinals, b.cursor_ordinal,
                   b.priority_class, b.default_due_at, b.sha256_hex, b.schema_hash, b.status,
                   b.created_at, b.updated_at
            FROM frontier.block b
            INNER JOIN runtime.run r ON r.run_id = b.run_id
            WHERE b.run_id = @runId
              AND b.status IN (1, 2)
              AND b.cursor_ordinal < b.total_ordinals
              AND r.state NOT IN (4, 5, 6, 7, 8)
            ORDER BY b.priority_class DESC, b.default_due_at ASC NULLS FIRST, b.created_at ASC, b.block_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@runId", runId.Value);
        cmd.Parameters.AddWithValue("@limit", limit);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            results.Add(ReadBlockManifest(reader));
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<BlockOrdinalOverride> ApplyOrdinalOverrideAsync(
        BlockOrdinalOverride @override,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(@override);
        ValidateOverride(@override);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Lookup immutable run_id first so lock acquisition follows the strict deadlock-free order:
            // runtime.run (FOR SHARE) -> frontier.block (FOR UPDATE) -> frontier.block_override -> runtime.task (FOR UPDATE).
            var runIdStr = await LookupBlockRunIdAsync(conn, tx, @override.BlockId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"TaskBlock '{@override.BlockId}' was not found.");

            var run = await ReadRunForShareAsync(conn, tx, new RunId(runIdStr), ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runIdStr}' was not found.");

            if (run.TenantId != @override.TenantId)
            {
                throw new KeyNotFoundException($"TaskBlock '{@override.BlockId}' was not found for tenant '{@override.TenantId}'.");
            }

            // WP06-10: Reject overrides on terminal or cancelling Runs!
            if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
            {
                throw new InvalidOperationException(
                    $"Cannot apply ordinal override to TaskBlock '{@override.BlockId}' while Run '{run.RunId}' is in state '{run.State}'.");
            }

            var block = await ReadBlockByIdAsync(conn, tx, @override.BlockId, lockForUpdate: true, ct)
                .ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"TaskBlock '{@override.BlockId}' was not found.");

            if (block.TenantId != @override.TenantId)
            {
                throw new KeyNotFoundException($"TaskBlock '{@override.BlockId}' was not found for tenant '{@override.TenantId}'.");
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
            await using (var upsertCmd = new NpgsqlCommand(
                """
                INSERT INTO frontier.block_override (
                    block_id, tenant_id, ordinal, override_kind,
                    new_priority, new_due_at, revision, created_at
                ) VALUES (
                    @blockId, @tenantId, @ordinal, @kind,
                    @newPriority, @newDueAt, @rev, @createdAt
                )
                ON CONFLICT (block_id, ordinal) DO UPDATE SET
                    override_kind = CASE
                        WHEN frontier.block_override.override_kind = 0 THEN 0
                        WHEN EXCLUDED.override_kind = 0 THEN 0
                        ELSE EXCLUDED.override_kind
                    END,
                    new_priority = CASE
                        WHEN frontier.block_override.override_kind = 0 THEN frontier.block_override.new_priority
                        ELSE COALESCE(EXCLUDED.new_priority, frontier.block_override.new_priority)
                    END,
                    new_due_at = CASE
                        WHEN frontier.block_override.override_kind = 0 THEN frontier.block_override.new_due_at
                        ELSE COALESCE(EXCLUDED.new_due_at, frontier.block_override.new_due_at)
                    END,
                    revision = CASE
                        WHEN frontier.block_override.override_kind = 0 THEN frontier.block_override.revision
                        ELSE GREATEST(frontier.block_override.revision + 1, EXCLUDED.revision)
                    END
                RETURNING override_kind, new_priority, new_due_at, revision, created_at;
                """,
                conn,
                tx))
            {
                upsertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                upsertCmd.Parameters.AddWithValue("@blockId", @override.BlockId);
                upsertCmd.Parameters.AddWithValue("@tenantId", @override.TenantId.Value);
                upsertCmd.Parameters.AddWithValue("@ordinal", @override.Ordinal);
                upsertCmd.Parameters.AddWithValue("@kind", (short)@override.Kind);
                upsertCmd.Parameters.Add(new NpgsqlParameter("@newPriority", NpgsqlDbType.Smallint)
                {
                    Value = @override.NewPriority.HasValue ? (short)@override.NewPriority.Value : DBNull.Value,
                });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@newDueAt", NpgsqlDbType.TimestampTz)
                {
                    Value = @override.NewDueAtUtc.HasValue ? @override.NewDueAtUtc.Value : DBNull.Value,
                });
                upsertCmd.Parameters.AddWithValue("@rev", Math.Max(1L, @override.Revision));
                upsertCmd.Parameters.AddWithValue("@createdAt", @override.CreatedAtUtc);

                await using var reader = await upsertCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                await reader.ReadAsync(ct).ConfigureAwait(false);
                merged = new BlockOrdinalOverride(
                    @override.BlockId,
                    @override.TenantId,
                    @override.Ordinal,
                    (BlockOrdinalOverrideKind)reader.GetInt16(0),
                    reader.IsDBNull(1) ? null : (PriorityClass)(ushort)reader.GetInt16(1),
                    reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2),
                    reader.GetInt64(3),
                    reader.GetFieldValue<DateTimeOffset>(4));
            }

            // WP06-13: Sticky Cancel — if an existing Cancel won over an incoming non-Cancel override,
            // do NOT re-apply Cancel to a task that may have been replayed since the original Cancel!
            var stickyCancelIgnoredIncoming = merged.Kind == BlockOrdinalOverrideKind.Cancel &&
                                              @override.Kind != BlockOrdinalOverrideKind.Cancel;

            // If this ordinal was ALREADY expanded (ordinal < cursor_ordinal), atomically reconcile the materialized runtime.task row!
            if (!stickyCancelIgnoredIncoming && @override.Ordinal < block.CursorOrdinal)
            {
                await ReconcileMaterializedTaskAsync(conn, tx, block.BlockId, @override.Ordinal, merged, ct)
                    .ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return merged;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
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

        // Pre-allocate task IDs OUTSIDE the write transaction so runtime.id_allocator is NEVER locked during expansion!
        IReadOnlyList<GlobalTaskId>? preallocatedIds = decodedBatch.Count > 0
            ? await AllocateTaskIdsOutsideTxAsync(decodedBatch.Count, ct).ConfigureAwait(false)
            : null;

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Lock order 1: runtime.run FOR SHARE.
            var runIdStr = await LookupBlockRunIdAsync(conn, tx, blockId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found.");

            var run = await ReadRunForShareAsync(conn, tx, new RunId(runIdStr), ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Run '{runIdStr}' was not found.");

            if (run.TenantId != tenantId)
            {
                throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found for tenant '{tenantId}'.");
            }

            if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
            {
                throw new InvalidOperationException(
                    $"Cannot expand TaskBlock '{blockId}' while Run '{run.RunId}' is in state '{run.State}'.");
            }

            // Lock order 2: frontier.block FOR UPDATE.
            var block = await ReadBlockByIdAsync(conn, tx, blockId, lockForUpdate: true, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found.");

            if (block.TenantId != tenantId)
            {
                throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found for tenant '{tenantId}'.");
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
                await tx.CommitAsync(ct).ConfigureAwait(false);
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

            var dbNowUtc = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);

            // Lock order 3: Read frontier.block_override for [fromOrdinal, toExclusive).
            var overrides = await LoadOverridesForRangeAsync(conn, tx, blockId, fromOrdinal, toExclusive, ct)
                .ConfigureAwait(false);

            // Check any already-materialized (block_id, block_ordinal) defensively.
            var existingOrdinals = await LoadExistingBlockOrdinalsAsync(conn, tx, blockId, fromOrdinal, toExclusive, ct)
                .ConfigureAwait(false);

            var candidates = new List<PreparedExpansionCandidate>(decodedBatch.Count);
            var distinctBuckets = new SortedDictionary<string, DedupKey>(StringComparer.Ordinal);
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

                string? lockKey = null;
                if (dedupKey is not null)
                {
                    if (dedupKey.TenantId != tenantId)
                    {
                        throw new InvalidOperationException(
                            $"DecodedBlockTask ordinal {item.Ordinal} DedupKey tenant '{dedupKey.TenantId}' does not match '{tenantId}'.");
                    }

                    lockKey = PostgresTaskSerialization.BuildDedupBucketLockKey(dedupKey);
                    distinctBuckets.TryAdd(lockKey, dedupKey);
                }

                candidates.Add(new PreparedExpansionCandidate(item.Ordinal, boundSpec, dedupKey, lockKey));
            }

            // Lock order 4: Acquire sorted advisory locks and load exact dedup buckets in ONE round-trip!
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

            var acceptedTasks = new List<AcceptedBlockTaskRow>(candidates.Count);
            var acceptedKeys = new List<AcceptedBlockKeyRow>(candidates.Count);
            var materializedIds = new List<GlobalTaskId>(candidates.Count);
            var idCursor = 0;

            foreach (var cand in candidates)
            {
                var taskId = preallocatedIds![idCursor++];
                if (cand.DedupKey is not null)
                {
                    var bucket = bucketStates[cand.BucketLockKey!];
                    if (bucket.ContainsExactKey(cand.DedupKey.CanonicalKey.Span, out _))
                    {
                        skippedDuplicate++;
                        continue;
                    }

                    var collisionOrdinal = bucket.ReserveNextOrdinal(cand.DedupKey.CanonicalKey.ToArray(), taskId);
                    acceptedKeys.Add(new AcceptedBlockKeyRow(cand.DedupKey, collisionOrdinal, taskId));
                }

                var maxAttempts = Math.Max(1, cand.Spec.Request?.RetryPolicy.MaxAttempts ?? 3);
                acceptedTasks.Add(new AcceptedBlockTaskRow(taskId, cand.Ordinal, cand.Spec, maxAttempts));
                materializedIds.Add(taskId);
            }

            if (acceptedTasks.Count >= _options.BulkCopyThreshold)
            {
                await InsertExpandedTasksViaBinaryCopyAsync(
                    conn,
                    tx,
                    run.RunId,
                    block.PartitionId,
                    blockId,
                    acceptedTasks,
                    acceptedKeys,
                    dbNowUtc,
                    ct).ConfigureAwait(false);
            }
            else if (acceptedTasks.Count > 0)
            {
                await InsertExpandedTasksViaBatchAsync(
                    conn,
                    tx,
                    run.RunId,
                    block.PartitionId,
                    blockId,
                    acceptedTasks,
                    acceptedKeys,
                    dbNowUtc,
                    ct).ConfigureAwait(false);
            }

            await InvokeFaultHookAsync("expand.after_insert_before_cursor", ct).ConfigureAwait(false);

            var blockCompleted = toExclusive >= block.TotalOrdinals;
            var nextGen = block.Generation + 1;
            var nextStatus = blockCompleted ? TaskBlockStatus.Completed : TaskBlockStatus.Expanding;

            await using (var advanceCmd = new NpgsqlCommand(
                """
                UPDATE frontier.block
                SET cursor_ordinal = @cursor,
                    expanded_cursor = @cursor,
                    generation = @gen,
                    status = @status,
                    updated_at = clock_timestamp()
                WHERE block_id = @blockId
                  AND generation = @expectedGen;
                """,
                conn,
                tx))
            {
                advanceCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                advanceCmd.Parameters.AddWithValue("@cursor", toExclusive);
                advanceCmd.Parameters.AddWithValue("@gen", nextGen);
                advanceCmd.Parameters.AddWithValue("@status", (short)nextStatus);
                advanceCmd.Parameters.AddWithValue("@blockId", blockId);
                advanceCmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);

                var updatedRows = await advanceCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                if (updatedRows != 1)
                {
                    throw new InvalidOperationException($"Concurrent modification detected advancing TaskBlock '{blockId}'.");
                }
            }

            // Lock order 5: Update runtime.run_partition_counters atomically (including skipped_cancelled_count per WP06-04)!
            await UpsertPartitionCountersDeltaAsync(
                conn,
                tx,
                run.RunId,
                block.PartitionId,
                discoveredDelta: decodedBatch.Count,
                admittedDelta: materializedIds.Count,
                duplicateDelta: skippedDuplicate,
                unexpandedDelta: -decodedBatch.Count,
                skippedCancelledDelta: skippedCancelled,
                ct).ConfigureAwait(false);

            await InvokeFaultHookAsync("expand.before_tx_commit", ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);

            return new BlockExpansionResult(
                blockId,
                fromOrdinal,
                toExclusive,
                toExclusive,
                nextGen,
                materializedIds,
                skippedCancelled,
                skippedDuplicate,
                blockCompleted);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> TrySwitchSegmentManifestAsync(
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        if (expectedGeneration == 0)
        {
            await using var insertCmd = new NpgsqlCommand(
                """
                INSERT INTO frontier.segment_manifest (
                    segment_id, tenant_id, partition_id, store_id, object_key, store_uri,
                    format_version, record_count, total_bytes, byte_length,
                    sha256_hex, digest_sha256, generation, status, state,
                    sealed_at, created_at, updated_at
                ) VALUES (
                    @segmentId, @tenantId, @partId, @storeId, @objectKey, @objectKey,
                    @formatVer, @recordCount, @totalBytes, @totalBytes,
                    @sha256, @sha256, @generation, @status, @status,
                    @sealedAt, @sealedAt, @updatedAt
                )
                ON CONFLICT (segment_id) DO NOTHING;
                """,
                conn);
            insertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            AddSegmentManifestParams(insertCmd, nextManifest);
            return await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
        }

        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE frontier.segment_manifest
            SET tenant_id = @tenantId,
                partition_id = @partId,
                store_id = @storeId,
                object_key = @objectKey,
                store_uri = @objectKey,
                format_version = @formatVer,
                record_count = @recordCount,
                total_bytes = @totalBytes,
                byte_length = @totalBytes,
                sha256_hex = @sha256,
                digest_sha256 = @sha256,
                generation = @generation,
                status = @status,
                state = @status,
                sealed_at = @sealedAt,
                updated_at = @updatedAt
            WHERE segment_id = @segmentId
              AND generation = @expectedGen;
            """,
            conn);
        updateCmd.CommandTimeout = _options.CommandTimeoutSeconds;
        AddSegmentManifestParams(updateCmd, nextManifest);
        updateCmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
        return await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }

    /// <inheritdoc />
    public async ValueTask<ColdSegmentManifestRecord?> GetSegmentManifestAsync(
        string segmentId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT segment_id, partition_id, store_id, object_key, format_version,
                   record_count, total_bytes, sha256_hex, generation, status,
                   sealed_at, updated_at, tenant_id
            FROM frontier.segment_manifest
            WHERE segment_id = @segmentId
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@segmentId", segmentId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadSegmentManifest(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ColdSegmentManifestRecord>> ListSegmentManifestsAsync(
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

        var results = new List<ColdSegmentManifestRecord>(Math.Min(limit, 64));
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT segment_id, partition_id, store_id, object_key, format_version,
                   record_count, total_bytes, sha256_hex, generation, status,
                   sealed_at, updated_at, tenant_id
            FROM frontier.segment_manifest
            WHERE (@partId IS NULL OR partition_id = @partId)
              AND (@status IS NULL OR status = @status)
              AND (@tenantId IS NULL OR tenant_id = @tenantId)
            ORDER BY segment_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@partId", NpgsqlDbType.Integer)
        {
            Value = partitionId.HasValue ? partitionId.Value.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@status", NpgsqlDbType.Smallint)
        {
            Value = status.HasValue ? (short)status.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@tenantId", NpgsqlDbType.Text)
        {
            Value = tenantId is { IsValid: true } filterTenant ? filterTenant.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@limit", limit);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            results.Add(ReadSegmentManifest(reader));
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<bool> MarkSegmentPendingDeleteAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE frontier.segment_manifest
            SET status = @status,
                state = @status,
                updated_at = clock_timestamp()
            WHERE segment_id = @segmentId
              AND generation = @expectedGen;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@status", (short)ColdSegmentStatus.PendingDelete);
        cmd.Parameters.AddWithValue("@segmentId", segmentId);
        cmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeletePendingSegmentManifestAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            DELETE FROM frontier.segment_manifest
            WHERE segment_id = @segmentId
              AND generation = @expectedGen
              AND status = @pendingStatus;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@segmentId", segmentId);
        cmd.Parameters.AddWithValue("@expectedGen", expectedGeneration);
        cmd.Parameters.AddWithValue("@pendingStatus", (short)ColdSegmentStatus.PendingDelete);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _localIdPool?.Dispose();
        if (_ownsDataSource)
        {
            _dataSource.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        _localIdPool?.Dispose();
        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }

    private ValueTask<IReadOnlyList<GlobalTaskId>> AllocateTaskIdsOutsideTxAsync(int count, CancellationToken ct)
    {
        if (_externalIdAllocator is not null)
        {
            return _externalIdAllocator.AllocateTaskIdsAsync(_options.IdNamespace, count, ct);
        }

        if (_sharedIdAllocator is not null)
        {
            return _sharedIdAllocator(count, ct);
        }

        return _localIdPool!.AllocateBatchAsync(count, ct);
    }

    private async ValueTask<string?> LookupBlockRunIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string blockId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT run_id FROM frontier.block WHERE block_id = @blockId LIMIT 1;",
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@blockId", blockId);
        var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is string s ? s : null;
    }

    private async ValueTask<RunControlRow?> ReadRunForShareAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT run_id, tenant_id, spider_id, package_id, package_version, package_content_hash, state
            FROM runtime.run
            WHERE run_id = @runId
            FOR SHARE;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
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
            (RunState)reader.GetInt16(6));
    }

    private async ValueTask<TaskBlockManifest?> ReadBlockByIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string blockId,
        bool lockForUpdate,
        CancellationToken ct)
    {
        var suffix = lockForUpdate ? " FOR UPDATE" : string.Empty;
        await using var cmd = new NpgsqlCommand(
            $"""
            SELECT block_id, run_id, tenant_id, partition_id, source_id, layout,
                   COALESCE(segment_id, ''), store_id, generation, total_ordinals, cursor_ordinal,
                   priority_class, default_due_at, sha256_hex, schema_hash, status,
                   created_at, updated_at
            FROM frontier.block
            WHERE block_id = @blockId{suffix};
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@blockId", blockId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadBlockManifest(reader) : null;
    }

    private async ValueTask ReconcileMaterializedTaskAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string blockId,
        long ordinal,
        BlockOrdinalOverride merged,
        CancellationToken ct)
    {
        long taskId;
        TaskState state;
        long leaseEpoch;
        byte[] specBytes;

        await using (var selectCmd = new NpgsqlCommand(
            """
            SELECT task_id, state, lease_epoch, spec_json
            FROM runtime.task
            WHERE block_id = @blockId
              AND block_ordinal = @ordinal
            ORDER BY task_id ASC
            FOR UPDATE;
            """,
            conn,
            tx))
        {
            selectCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            selectCmd.Parameters.AddWithValue("@blockId", blockId);
            selectCmd.Parameters.AddWithValue("@ordinal", ordinal);

            await using var reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                return;
            }

            taskId = reader.GetInt64(0);
            state = (TaskState)reader.GetInt16(1);
            leaseEpoch = reader.GetInt64(2);
            specBytes = reader.GetFieldValue<byte[]>(3);
        }

        if (state is TaskState.Succeeded or TaskState.Dead or TaskState.Cancelled)
        {
            return;
        }

        if (merged.Kind == BlockOrdinalOverrideKind.Cancel)
        {
            await using var cancelCmd = new NpgsqlCommand(
                """
                UPDATE runtime.task
                SET state = 7,
                    lease_owner = NULL,
                    lease_until = NULL,
                    lease_epoch = lease_epoch + 1,
                    updated_at = clock_timestamp()
                WHERE task_id = @taskId;
                """,
                conn,
                tx);
            cancelCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cancelCmd.Parameters.AddWithValue("@taskId", taskId);
            await cancelCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            if (state is TaskState.Leased or TaskState.Running)
            {
                await using var closeAttempt = new NpgsqlCommand(
                    """
                    UPDATE runtime.attempt
                    SET resulting_state = 7,
                        error_category = @errCat,
                        error_summary = 'Cancelled by block ordinal override',
                        completed_at = clock_timestamp()
                    WHERE task_id = @taskId
                      AND lease_epoch = @epoch
                      AND completed_at IS NULL;
                    """,
                    conn,
                    tx);
                closeAttempt.CommandTimeout = _options.CommandTimeoutSeconds;
                closeAttempt.Parameters.AddWithValue("@errCat", (short)ErrorCategory.Cancelled);
                closeAttempt.Parameters.AddWithValue("@taskId", taskId);
                closeAttempt.Parameters.AddWithValue("@epoch", leaseEpoch);
                await closeAttempt.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            return;
        }

        var existingSpec = PostgresTaskSerialization.DeserializeSpec(specBytes);
        var updatedSpec = ApplyOverrideToSpec(existingSpec, merged.NewPriority, merged.NewDueAtUtc);
        var updatedSpecBytes = PostgresTaskSerialization.SerializeSpec(updatedSpec);
        // WP06-03: Persist clamped DueAtUtc identically in both spec_json and available_at!
        DateTimeOffset? effectiveDueAt = merged.NewDueAtUtc.HasValue ? updatedSpec.DueAtUtc : null;

        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE runtime.task
            SET priority_bucket = COALESCE(@newPriority, priority_bucket),
                available_at = CASE
                    WHEN state IN (0, 1, 5) AND @newDueAt IS NOT NULL THEN @newDueAt
                    ELSE available_at
                END,
                spec_json = @specJson,
                updated_at = clock_timestamp()
            WHERE task_id = @taskId;
            """,
            conn,
            tx);
        updateCmd.CommandTimeout = _options.CommandTimeoutSeconds;
        updateCmd.Parameters.Add(new NpgsqlParameter("@newPriority", NpgsqlDbType.Smallint)
        {
            Value = merged.NewPriority.HasValue ? (short)merged.NewPriority.Value : DBNull.Value,
        });
        updateCmd.Parameters.Add(new NpgsqlParameter("@newDueAt", NpgsqlDbType.TimestampTz)
        {
            Value = effectiveDueAt.HasValue ? effectiveDueAt.Value : DBNull.Value,
        });
        updateCmd.Parameters.AddWithValue("@specJson", updatedSpecBytes);
        updateCmd.Parameters.AddWithValue("@taskId", taskId);
        await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<Dictionary<long, BlockOrdinalOverride>> LoadOverridesForRangeAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string blockId,
        long fromOrdinal,
        long toExclusive,
        CancellationToken ct)
    {
        var map = new Dictionary<long, BlockOrdinalOverride>();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT block_id, tenant_id, ordinal, override_kind, new_priority, new_due_at, revision, created_at
            FROM frontier.block_override
            WHERE block_id = @blockId
              AND ordinal >= @fromOrd
              AND ordinal < @toOrd;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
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
                (BlockOrdinalOverrideKind)reader.GetInt16(3),
                reader.IsDBNull(4) ? null : (PriorityClass)(ushort)reader.GetInt16(4),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5),
                reader.GetInt64(6),
                reader.GetFieldValue<DateTimeOffset>(7));
            map[ov.Ordinal] = ov;
        }

        return map;
    }

    private async ValueTask<HashSet<long>> LoadExistingBlockOrdinalsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string blockId,
        long fromOrdinal,
        long toExclusive,
        CancellationToken ct)
    {
        var set = new HashSet<long>();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT block_ordinal
            FROM runtime.task
            WHERE block_id = @blockId
              AND block_ordinal >= @fromOrd
              AND block_ordinal < @toOrd;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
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

    private async ValueTask AcquireAdvisoryXactLocksBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string[] sortedLockKeys,
        CancellationToken ct)
    {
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
        cmd.Parameters.Add(new NpgsqlParameter("@keys", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = sortedLockKeys });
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

    private async ValueTask InsertExpandedTasksViaBinaryCopyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        PartitionId partitionId,
        string blockId,
        List<AcceptedBlockTaskRow> tasks,
        List<AcceptedBlockKeyRow> keys,
        DateTimeOffset dbNowUtc,
        CancellationToken ct)
    {
        await using (var createTempCmd = new NpgsqlCommand(
            """
            DROP TABLE IF EXISTS pg_temp.staging_expand_tasks;
            CREATE TEMP TABLE pg_temp.staging_expand_tasks (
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
                business_key TEXT NULL,
                operation_name TEXT NULL,
                handler_name TEXT NULL,
                block_id TEXT NOT NULL,
                block_ordinal BIGINT NOT NULL,
                spec_json BYTEA NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            ) ON COMMIT DROP;

            DROP TABLE IF EXISTS pg_temp.staging_expand_keys;
            CREATE TEMP TABLE pg_temp.staging_expand_keys (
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
            COPY pg_temp.staging_expand_tasks (
                task_id, run_id, partition_id, source_id, task_kind, state,
                priority_bucket, available_at, deadline_at, max_attempts,
                business_key, operation_name, handler_name, block_id, block_ordinal, spec_json, created_at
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
                await taskWriter.WriteAsync((short)TaskState.Ready, NpgsqlDbType.Smallint, ct).ConfigureAwait(false);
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

                await taskWriter.WriteAsync(blockId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(row.Ordinal, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(specBytes, NpgsqlDbType.Bytea, ct).ConfigureAwait(false);
                await taskWriter.WriteAsync(nowUtcDateTime, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);
            }

            await taskWriter.CompleteAsync(ct).ConfigureAwait(false);
        }

        if (keys.Count > 0)
        {
            await using var keyWriter = await conn.BeginBinaryImportAsync(
                """
                COPY pg_temp.staging_expand_keys (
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
                business_key, operation_name, handler_name, block_id, block_ordinal,
                spec_json, created_at, updated_at
            )
            SELECT
                task_id, run_id, partition_id, source_id, task_kind, state,
                priority_bucket, available_at, deadline_at,
                NULL, 0, NULL,
                0, max_attempts, NULL, NULL,
                business_key, operation_name, handler_name, block_id, block_ordinal,
                spec_json, created_at, created_at
            FROM pg_temp.staging_expand_tasks;

            INSERT INTO frontier.key_index (
                tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                canonical_key_bytes, task_id, run_id, created_at
            )
            SELECT
                tenant_id, dedup_scope, source_id, auth_scope, task_kind,
                normalizer_version, fingerprint_hi, fingerprint_lo, collision_ordinal,
                canonical_key_bytes, task_id, run_id, created_at
            FROM pg_temp.staging_expand_keys;
            """,
            conn,
            tx);
        mergeCmd.CommandTimeout = _options.CommandTimeoutSeconds;
        await mergeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask InsertExpandedTasksViaBatchAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        PartitionId partitionId,
        string blockId,
        List<AcceptedBlockTaskRow> tasks,
        List<AcceptedBlockKeyRow> keys,
        DateTimeOffset dbNowUtc,
        CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds };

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
                    business_key, operation_name, handler_name, block_id, block_ordinal,
                    spec_json, created_at, updated_at
                ) VALUES (
                    @taskId, @runId, @partId, @sourceId, @kind, 1,
                    @priority, @avail, @deadline,
                    NULL, 0, NULL,
                    0, @maxAttempts, NULL, NULL,
                    @bkey, @opName, @handlerName, @blockId, @blockOrd,
                    @specJson, @now, @now
                );
                """);
            cmd.Parameters.AddWithValue("@taskId", row.TaskId.Value);
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@partId", partitionId.Value);
            cmd.Parameters.AddWithValue("@sourceId", sourceId);
            cmd.Parameters.AddWithValue("@kind", (short)row.Spec.TaskKind);
            cmd.Parameters.AddWithValue("@priority", (short)row.Spec.Priority);
            cmd.Parameters.AddWithValue("@avail", availAt);
            cmd.Parameters.Add(new NpgsqlParameter("@deadline", NpgsqlDbType.TimestampTz)
            {
                Value = row.Spec.DeadlineUtc.HasValue ? row.Spec.DeadlineUtc.Value : DBNull.Value,
            });
            cmd.Parameters.AddWithValue("@maxAttempts", row.MaxAttempts);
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
            cmd.Parameters.AddWithValue("@blockId", blockId);
            cmd.Parameters.AddWithValue("@blockOrd", row.Ordinal);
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
                    @normVer, @fpHi, @fpLo, @collOrd,
                    @keyBytes, @taskId, @runId, @now
                );
                """);
            cmd.Parameters.AddWithValue("@tenant", keyRow.Key.TenantId.Value);
            cmd.Parameters.AddWithValue("@scope", keyRow.Key.Scope);
            cmd.Parameters.AddWithValue("@source", keyRow.Key.SourceId);
            cmd.Parameters.AddWithValue("@auth", keyRow.Key.AuthorizationScope);
            cmd.Parameters.AddWithValue("@kind", (short)keyRow.Key.TaskKind);
            cmd.Parameters.AddWithValue("@normVer", keyRow.Key.NormalizerVersion);
            cmd.Parameters.AddWithValue("@fpHi", fpHi);
            cmd.Parameters.AddWithValue("@fpLo", fpLo);
            cmd.Parameters.AddWithValue("@collOrd", keyRow.CollisionOrdinal);
            cmd.Parameters.AddWithValue("@keyBytes", keyRow.Key.CanonicalKey.ToArray());
            cmd.Parameters.AddWithValue("@taskId", keyRow.TaskId.Value);
            cmd.Parameters.AddWithValue("@runId", runId.Value);
            cmd.Parameters.AddWithValue("@now", dbNowUtc);
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask UpsertPartitionCountersDeltaAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        PartitionId partitionId,
        long discoveredDelta,
        long admittedDelta,
        long duplicateDelta,
        long unexpandedDelta,
        long skippedCancelledDelta,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.run_partition_counters (
                run_id, partition_id, discovered_count, admitted_count, duplicate_count,
                unexpanded_count, transfer_pending_count, skipped_cancelled_count, updated_at
            ) VALUES (
                @runId, @partId, @disc, @adm, @dup, GREATEST(0, @unexp), 0, GREATEST(0, @skipCancel), clock_timestamp()
            )
            ON CONFLICT (run_id, partition_id) DO UPDATE SET
                discovered_count = runtime.run_partition_counters.discovered_count + @disc,
                admitted_count = runtime.run_partition_counters.admitted_count + @adm,
                duplicate_count = runtime.run_partition_counters.duplicate_count + @dup,
                unexpanded_count = GREATEST(0, runtime.run_partition_counters.unexpanded_count + @unexp),
                skipped_cancelled_count = runtime.run_partition_counters.skipped_cancelled_count + @skipCancel,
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
        cmd.Parameters.AddWithValue("@unexp", unexpandedDelta);
        cmd.Parameters.AddWithValue("@skipCancel", skippedCancelledDelta);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<DateTimeOffset> ReadDbClockAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT clock_timestamp();", conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        var val = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return val switch
        {
            DateTimeOffset dto => dto.ToUniversalTime(),
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
            _ => DateTimeOffset.UtcNow,
        };
    }

    private ValueTask InvokeFaultHookAsync(string stage, CancellationToken ct) =>
        _faultInjectionHook is not null ? _faultInjectionHook(stage, ct) : ValueTask.CompletedTask;

    private static void AddSegmentManifestParams(NpgsqlCommand cmd, ColdSegmentManifestRecord m)
    {
        cmd.Parameters.AddWithValue("@segmentId", m.SegmentId);
        cmd.Parameters.AddWithValue("@tenantId", m.TenantId is { IsValid: true } tid ? tid.Value : string.Empty);
        cmd.Parameters.AddWithValue("@partId", m.PartitionId.Value);
        cmd.Parameters.AddWithValue("@storeId", m.StoreId);
        cmd.Parameters.AddWithValue("@objectKey", m.ObjectKey);
        cmd.Parameters.AddWithValue("@formatVer", m.FormatVersion);
        cmd.Parameters.AddWithValue("@recordCount", m.RecordCount);
        cmd.Parameters.AddWithValue("@totalBytes", m.TotalBytes);
        cmd.Parameters.AddWithValue("@sha256", m.Sha256Hex);
        cmd.Parameters.AddWithValue("@generation", m.Generation);
        cmd.Parameters.AddWithValue("@status", (short)m.Status);
        cmd.Parameters.AddWithValue("@sealedAt", m.SealedAtUtc);
        cmd.Parameters.AddWithValue("@updatedAt", m.UpdatedAtUtc);
    }

    private static TaskBlockManifest ReadBlockManifest(NpgsqlDataReader reader) =>
        new(
            reader.GetString(0),
            new RunId(reader.GetString(1)),
            new TenantId(reader.GetString(2)),
            new PartitionId(reader.GetInt32(3)),
            reader.GetString(4),
            (TaskStorageLayout)reader.GetInt16(5),
            reader.GetString(6),
            reader.GetString(7),
            reader.GetInt64(8),
            reader.GetInt64(9),
            reader.GetInt64(10),
            (PriorityClass)(ushort)reader.GetInt16(11),
            reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12),
            reader.GetString(13),
            reader.GetString(14),
            (TaskBlockStatus)reader.GetInt16(15),
            reader.GetFieldValue<DateTimeOffset>(16),
            reader.GetFieldValue<DateTimeOffset>(17));

    private static ColdSegmentManifestRecord ReadSegmentManifest(NpgsqlDataReader reader)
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
            (ColdSegmentStatus)reader.GetInt16(9),
            reader.GetFieldValue<DateTimeOffset>(10),
            reader.GetFieldValue<DateTimeOffset>(11),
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

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask original exception on broken connection.
        }
    }

    private sealed record RunControlRow(
        RunId RunId,
        TenantId TenantId,
        SpiderId SpiderId,
        PackageVersionKey PackageVersion,
        RunState State);

    private readonly record struct PreparedExpansionCandidate(
        long Ordinal,
        TaskSpec Spec,
        DedupKey? DedupKey,
        string? BucketLockKey);

    private readonly record struct AcceptedBlockTaskRow(
        GlobalTaskId TaskId,
        long Ordinal,
        TaskSpec Spec,
        int MaxAttempts);

    private readonly record struct AcceptedBlockKeyRow(
        DedupKey Key,
        int CollisionOrdinal,
        GlobalTaskId TaskId);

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

    private sealed class LocalIdPool(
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
}
