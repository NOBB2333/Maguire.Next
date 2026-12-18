using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Thread-safe in-memory reference implementation of <see cref="ITaskBlockStore"/> enforcing identical CAS manifest
/// switching, exact deduplication, run-state guards, deterministic <c>DeferDue</c> clamping, and atomic concurrent
/// override/expansion semantics for fast unit testing and deterministic reference verification.
/// </summary>
public sealed class InMemoryTaskBlockStore : ITaskBlockStore
{
    private readonly Lock _sync = new();
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<string, TaskBlockManifest> _blocks = new(StringComparer.Ordinal);
    private readonly Dictionary<string, RunState> _runStates = new(StringComparer.Ordinal);
    private readonly Dictionary<(string BlockId, long Ordinal), BlockOrdinalOverride> _overrides = [];
    private readonly Dictionary<string, ColdSegmentManifestRecord> _segments = new(StringComparer.Ordinal);
    private readonly Dictionary<long, MaterializedTaskEntry> _tasks = [];
    private readonly Dictionary<(string BlockId, long Ordinal), long> _blockOrdinalToTaskId = [];
    private readonly Dictionary<DedupKey, long> _exactKeyIndex = [];
    private long _nextTaskId = 1;
    private long _skippedCancelledTotal;

    /// <summary>Initializes a new <see cref="InMemoryTaskBlockStore"/>.</summary>
    public InMemoryTaskBlockStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the cumulative count of cold ordinals skipped at expansion time due to pre-expansion Cancel overrides.</summary>
    public long SkippedCancelledTotal
    {
        get
        {
            using (_sync.EnterScope())
            {
                return _skippedCancelledTotal;
            }
        }
    }

    /// <summary>
    /// Updates the tracked <see cref="RunState"/> for <paramref name="runId"/>; when transitioned to
    /// <see cref="RunState.Cancelled"/> or <see cref="RunState.Cancelling"/>, also transitions non-terminal blocks for
    /// that run to <see cref="TaskBlockStatus.Cancelled"/> (matching PostgreSQL/SQLite V005 parity, WP06-04).
    /// </summary>
    public void SetRunState(RunId runId, RunState state)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        using (_sync.EnterScope())
        {
            _runStates[runId.Value] = state;
            if (state is RunState.Cancelled or RunState.Cancelling)
            {
                var now = _timeProvider.GetUtcNow();
                foreach (var key in _blocks.Keys.ToArray())
                {
                    var blk = _blocks[key];
                    if (blk.RunId == runId && blk.Status is TaskBlockStatus.Staging or TaskBlockStatus.Sealed or TaskBlockStatus.Expanding)
                    {
                        _blocks[key] = blk with { Status = TaskBlockStatus.Cancelled, UpdatedAtUtc = now };
                    }
                }
            }
        }
    }

    /// <summary>Snapshot of all materialized tasks for unit-test reference assertions.</summary>
    public IReadOnlyList<(GlobalTaskId TaskId, string BlockId, long Ordinal, TaskState State, TaskSpec Spec)> SnapshotMaterializedTasks()
    {
        using (_sync.EnterScope())
        {
            return _tasks.Values
                .OrderBy(static t => t.TaskId.Value)
                .Select(static t => (t.TaskId, t.BlockId, t.Ordinal, t.State, t.Spec))
                .ToArray();
        }
    }

    /// <inheritdoc />
    public ValueTask<TaskBlockManifest> RegisterSealedBlockAsync(
        TaskBlockManifest manifest,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ValidateBlockManifest(manifest);
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (_blocks.TryGetValue(manifest.BlockId, out var existing))
            {
                // WP06-13: Full attribute equality check on idempotent re-registration.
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
                    return ValueTask.FromResult(existing);
                }

                throw new InvalidOperationException($"TaskBlock '{manifest.BlockId}' is already registered with conflicting attributes.");
            }

            _blocks[manifest.BlockId] = manifest;
            return ValueTask.FromResult(manifest);
        }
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
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (_blocks.TryGetValue(blockId, out var block) && block.TenantId == tenantId)
            {
                return ValueTask.FromResult<TaskBlockManifest?>(block);
            }

            return ValueTask.FromResult<TaskBlockManifest?>(null);
        }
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
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (_runStates.TryGetValue(runId.Value, out var runState) &&
                (RunStateMachine.IsTerminal(runState) || runState == RunState.Cancelling))
            {
                return ValueTask.FromResult<IReadOnlyList<TaskBlockManifest>>([]);
            }

            IReadOnlyList<TaskBlockManifest> list = _blocks.Values
                .Where(b => b.RunId == runId &&
                            b.Status is TaskBlockStatus.Sealed or TaskBlockStatus.Expanding &&
                            b.CursorOrdinal < b.TotalOrdinals)
                .OrderByDescending(static b => b.PriorityClass)
                .ThenBy(static b => b.DefaultDueAtUtc ?? DateTimeOffset.MinValue)
                .ThenBy(static b => b.CreatedAtUtc)
                .ThenBy(static b => b.BlockId, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();
            return ValueTask.FromResult(list);
        }
    }

    /// <inheritdoc />
    public ValueTask<BlockOrdinalOverride> ApplyOrdinalOverrideAsync(
        BlockOrdinalOverride @override,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(@override);
        ValidateOverride(@override);
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (!_blocks.TryGetValue(@override.BlockId, out var block) || block.TenantId != @override.TenantId)
            {
                throw new KeyNotFoundException($"TaskBlock '{@override.BlockId}' was not found for tenant '{@override.TenantId}'.");
            }

            // WP06-10: Guard against mutating blocks belonging to terminal/cancelling Runs or Cancelled/Compacted blocks!
            if (_runStates.TryGetValue(block.RunId.Value, out var runState) &&
                (RunStateMachine.IsTerminal(runState) || runState == RunState.Cancelling))
            {
                throw new InvalidOperationException(
                    $"Cannot apply ordinal override to TaskBlock '{@override.BlockId}' because Run '{block.RunId}' is in state '{runState}'.");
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

            var key = (@override.BlockId, @override.Ordinal);
            var existing = _overrides.GetValueOrDefault(key);

            // WP06-13: Sticky Cancel — if an existing override is already Cancel and the incoming override is NOT Cancel,
            // return existing without re-applying Cancel to a possibly replayed materialized task!
            if (existing is not null &&
                existing.Kind == BlockOrdinalOverrideKind.Cancel &&
                @override.Kind != BlockOrdinalOverrideKind.Cancel)
            {
                return ValueTask.FromResult(existing);
            }

            var merged = MergeOverride(existing, @override);
            _overrides[key] = merged;

            if (@override.Ordinal < block.CursorOrdinal &&
                _blockOrdinalToTaskId.TryGetValue(key, out var taskId) &&
                _tasks.TryGetValue(taskId, out var taskEntry))
            {
                ApplyOverrideToMaterializedTask(taskEntry, merged);
            }

            return ValueTask.FromResult(merged);
        }
    }

    /// <inheritdoc />
    public ValueTask<BlockExpansionResult> ExpandBlockBatchAsync(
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
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (!_blocks.TryGetValue(blockId, out var block) || block.TenantId != tenantId)
            {
                throw new KeyNotFoundException($"TaskBlock '{blockId}' was not found for tenant '{tenantId}'.");
            }

            if (_runStates.TryGetValue(block.RunId.Value, out var runState) &&
                (RunStateMachine.IsTerminal(runState) || runState == RunState.Cancelling))
            {
                throw new InvalidOperationException(
                    $"Cannot expand TaskBlock '{blockId}' because Run '{block.RunId}' is in state '{runState}'.");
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

            // WP06-13: Empty batch aligns generation behavior with PG/SQLite (no spurious generation increment).
            if (decodedBatch.Count == 0)
            {
                return ValueTask.FromResult(new BlockExpansionResult(
                    blockId,
                    fromOrdinal,
                    fromOrdinal,
                    fromOrdinal,
                    block.Generation,
                    [],
                    0,
                    0,
                    fromOrdinal >= block.TotalOrdinals));
            }

            var toExclusive = checked(fromOrdinal + decodedBatch.Count);
            if (toExclusive > block.TotalOrdinals)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(decodedBatch),
                    $"Expansion batch [{fromOrdinal}, {toExclusive}) exceeds TotalOrdinals ({block.TotalOrdinals}).");
            }

            for (var i = 0; i < decodedBatch.Count; i++)
            {
                var item = decodedBatch[i] ?? throw new ArgumentException($"DecodedBlockTask at index {i} must not be null.", nameof(decodedBatch));
                if (item.Ordinal != fromOrdinal + i)
                {
                    throw new ArgumentException(
                        $"DecodedBlockTask at index {i} has non-contiguous ordinal {item.Ordinal} (expected {fromOrdinal + i}).",
                        nameof(decodedBatch));
                }

                // WP06-13: Validate CanonicalKey presence and tenant parity across all stores!
                if (item.Spec.DedupPolicy != DedupPolicy.None)
                {
                    if (item.CanonicalKey is null)
                    {
                        throw new ArgumentException(
                            $"DecodedBlockTask at index {i} (ordinal {item.Ordinal}) requires a non-null CanonicalKey when DedupPolicy != None.",
                            nameof(decodedBatch));
                    }

                    if (item.CanonicalKey.TenantId != tenantId)
                    {
                        throw new InvalidOperationException(
                            $"DecodedBlockTask at index {i} (ordinal {item.Ordinal}) CanonicalKey tenant '{item.CanonicalKey.TenantId}' does not match '{tenantId}'.");
                    }
                }
            }

            var materializedIds = new List<GlobalTaskId>(decodedBatch.Count);
            var skippedCancelled = 0;
            var skippedDuplicate = 0;

            foreach (var item in decodedBatch)
            {
                var ordKey = (blockId, item.Ordinal);
                if (_blockOrdinalToTaskId.ContainsKey(ordKey))
                {
                    skippedDuplicate++;
                    continue;
                }

                var spec = item.Spec;
                if (_overrides.TryGetValue(ordKey, out var ov))
                {
                    if (ov.Kind == BlockOrdinalOverrideKind.Cancel)
                    {
                        skippedCancelled++;
                        continue;
                    }

                    spec = ApplyOverrideToSpec(spec, ov.NewPriority, ov.NewDueAtUtc);
                }

                if (spec.DedupPolicy != DedupPolicy.None)
                {
                    if (_exactKeyIndex.ContainsKey(item.CanonicalKey))
                    {
                        skippedDuplicate++;
                        continue;
                    }
                }

                var taskId = new GlobalTaskId(_nextTaskId++);
                if (spec.DedupPolicy != DedupPolicy.None)
                {
                    _exactKeyIndex[item.CanonicalKey] = taskId.Value;
                }

                _blockOrdinalToTaskId[ordKey] = taskId.Value;
                _tasks[taskId.Value] = new MaterializedTaskEntry(taskId, blockId, item.Ordinal, TaskState.Ready, spec);
                materializedIds.Add(taskId);
            }

            _skippedCancelledTotal += skippedCancelled;

            var completed = toExclusive >= block.TotalOrdinals;
            var nextGen = block.Generation + 1;
            var nextStatus = completed ? TaskBlockStatus.Completed : TaskBlockStatus.Expanding;
            _blocks[blockId] = block with
            {
                CursorOrdinal = toExclusive,
                Generation = nextGen,
                Status = nextStatus,
                UpdatedAtUtc = _timeProvider.GetUtcNow(),
            };

            return ValueTask.FromResult(new BlockExpansionResult(
                blockId,
                fromOrdinal,
                toExclusive,
                toExclusive,
                nextGen,
                materializedIds,
                skippedCancelled,
                skippedDuplicate,
                completed));
        }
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

        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (expectedGeneration == 0)
            {
                return ValueTask.FromResult(_segments.TryAdd(segmentId, nextManifest));
            }

            if (!_segments.TryGetValue(segmentId, out var current) || current.Generation != expectedGeneration)
            {
                return ValueTask.FromResult(false);
            }

            _segments[segmentId] = nextManifest;
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<ColdSegmentManifestRecord?> GetSegmentManifestAsync(string segmentId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            return ValueTask.FromResult(_segments.GetValueOrDefault(segmentId));
        }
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

        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            IEnumerable<ColdSegmentManifestRecord> query = _segments.Values;
            if (partitionId.HasValue)
            {
                query = query.Where(s => s.PartitionId == partitionId.Value);
            }

            if (status.HasValue)
            {
                query = query.Where(s => s.Status == status.Value);
            }

            if (tenantId is { IsValid: true } filterTenant)
            {
                query = query.Where(s => s.TenantId == filterTenant);
            }

            IReadOnlyList<ColdSegmentManifestRecord> results = query
                .OrderBy(static s => s.SegmentId, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();
            return ValueTask.FromResult(results);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> MarkSegmentPendingDeleteAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (!_segments.TryGetValue(segmentId, out var current) || current.Generation != expectedGeneration)
            {
                return ValueTask.FromResult(false);
            }

            _segments[segmentId] = current with
            {
                Status = ColdSegmentStatus.PendingDelete,
                UpdatedAtUtc = _timeProvider.GetUtcNow(),
            };
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> DeletePendingSegmentManifestAsync(
        string segmentId,
        long expectedGeneration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segmentId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);
        ct.ThrowIfCancellationRequested();

        using (_sync.EnterScope())
        {
            if (!_segments.TryGetValue(segmentId, out var current) ||
                current.Generation != expectedGeneration ||
                current.Status != ColdSegmentStatus.PendingDelete)
            {
                return ValueTask.FromResult(false);
            }

            return ValueTask.FromResult(_segments.Remove(segmentId));
        }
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

    private static BlockOrdinalOverride MergeOverride(BlockOrdinalOverride? existing, BlockOrdinalOverride incoming)
    {
        if (existing is null)
        {
            return incoming;
        }

        if (existing.Kind == BlockOrdinalOverrideKind.Cancel)
        {
            return existing;
        }

        var nextRev = Math.Max(existing.Revision + 1, incoming.Revision);
        if (incoming.Kind == BlockOrdinalOverrideKind.Cancel)
        {
            return existing with
            {
                Kind = BlockOrdinalOverrideKind.Cancel,
                Revision = nextRev,
            };
        }

        return existing with
        {
            Kind = incoming.Kind,
            NewPriority = incoming.NewPriority ?? existing.NewPriority,
            NewDueAtUtc = incoming.NewDueAtUtc ?? existing.NewDueAtUtc,
            Revision = nextRev,
        };
    }

    private static void ApplyOverrideToMaterializedTask(MaterializedTaskEntry entry, BlockOrdinalOverride ov)
    {
        if (entry.State is TaskState.Succeeded or TaskState.Dead or TaskState.Cancelled)
        {
            return;
        }

        if (ov.Kind == BlockOrdinalOverrideKind.Cancel)
        {
            entry.State = TaskState.Cancelled;
            return;
        }

        entry.Spec = ApplyOverrideToSpec(entry.Spec, ov.NewPriority, ov.NewDueAtUtc);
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

    private sealed class MaterializedTaskEntry(
        GlobalTaskId taskId,
        string blockId,
        long ordinal,
        TaskState state,
        TaskSpec spec)
    {
        public GlobalTaskId TaskId { get; } = taskId;
        public string BlockId { get; } = blockId;
        public long Ordinal { get; } = ordinal;
        public TaskState State { get; set; } = state;
        public TaskSpec Spec { get; set; } = spec;
    }
}
