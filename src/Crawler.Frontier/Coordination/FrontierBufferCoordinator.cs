using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Frontier.Queues;

namespace Crawler.Frontier.Coordination;

/// <summary>
/// Configuration for <see cref="FrontierBufferCoordinator"/> bounding the L1 hot execution window independently of L2 backlog
/// (TECHNICAL-SPEC.md §7.1, §7.5, P04).
/// </summary>
public sealed class FrontierBufferCoordinatorOptions
{
    /// <summary>Gets or sets the hard L1 descriptor capacity (default 256).</summary>
    public int MaxL1Descriptors { get; init; } = 256;

    /// <summary>Gets or sets the hard L1 accounted byte budget (default 2 MiB).</summary>
    public long MaxL1AccountedBytes { get; init; } = 2 * 1024 * 1024;

    /// <summary>Gets or sets the maximum number of tasks claimed per L2 round-trip (default 64).</summary>
    public int MaxClaimBatchSize { get; init; } = 64;

    /// <summary>Gets or sets the authoritative lease duration requested from L2 (default 60 seconds).</summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(60);

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxL1Descriptors);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxL1AccountedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxClaimBatchSize);
        if (LeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(LeaseDuration), LeaseDuration, "LeaseDuration must be strictly positive.");
        }
    }
}

/// <summary>
/// Bridges authoritative L2 <see cref="IFrontierStore"/> storage into a strictly bounded L1 hot window
/// (<see cref="BoundedL1TaskQueue"/> + generational <see cref="SlotHandleTable{T}"/> sidecar).
/// Keeps L1 memory strictly independent of L2 backlog growth (P04), enforces generation-checked slot reclamation (R17),
/// guarantees forward progress for single oversized tasks without leaking slots, and cleanly releases unstarted L1 leases
/// back to L2 on overflow, failure, or graceful shutdown while remaining disposable on crash (TECHNICAL-SPEC.md §7.5).
/// </summary>
public sealed class FrontierBufferCoordinator
{
    private readonly IFrontierStore _store;
    private readonly BoundedL1TaskQueue _readyQueue;
    private readonly SlotHandleTable<ClaimedTask> _sidecarSlots;
    private readonly FrontierBufferCoordinatorOptions _options;

    /// <summary>
    /// Initializes a new <see cref="FrontierBufferCoordinator"/> over <paramref name="store"/>.
    /// </summary>
    public FrontierBufferCoordinator(IFrontierStore store, FrontierBufferCoordinatorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _options = options ?? new FrontierBufferCoordinatorOptions();
        _options.Validate();

        _store = store;
        _readyQueue = new BoundedL1TaskQueue(_options.MaxL1Descriptors, _options.MaxL1AccountedBytes);
        _sidecarSlots = new SlotHandleTable<ClaimedTask>(_options.MaxL1Descriptors);
    }

    /// <summary>Gets the underlying bounded L1 ready queue.</summary>
    public BoundedL1TaskQueue ReadyQueue => _readyQueue;

    /// <summary>Gets the current number of buffered descriptors waiting in L1.</summary>
    public int BufferedCount => _readyQueue.Count;

    /// <summary>Gets the current accounted bytes buffered in L1.</summary>
    public long BufferedAccountedBytes => _readyQueue.AccountedBytes;

    /// <summary>Gets the hard L1 descriptor capacity.</summary>
    public int MaxL1Descriptors => _options.MaxL1Descriptors;

    /// <summary>
    /// Claims up to available L1 window capacity from L2 for (<paramref name="runId"/>, <paramref name="partitionId"/>)
    /// and buffers compact 48-byte <see cref="TaskDescriptor"/> values into L1 without exceeding descriptor or byte caps.
    /// </summary>
    /// <returns>The number of tasks buffered into L1 during this refill pass.</returns>
    public async ValueTask<int> RefillOnceAsync(
        RunId runId,
        PartitionId partitionId,
        WorkerId workerId,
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

        if (_readyQueue.IsCompleted)
        {
            return 0;
        }

        var availableSlots = Math.Min(_sidecarSlots.Available, _readyQueue.Capacity - _readyQueue.Count);
        var claimLimit = Math.Min(availableSlots, _options.MaxClaimBatchSize);
        if (claimLimit <= 0)
        {
            return 0;
        }

        var claimed = await _store
            .ClaimBatchAsync(runId, partitionId, workerId, claimLimit, _options.LeaseDuration, ct)
            .ConfigureAwait(false);

        if (claimed.Count == 0)
        {
            return 0;
        }

        var buffered = 0;
        List<LeaseRenewalItem>? overflowToRelease = null;
        var index = 0;

        try
        {
            for (; index < claimed.Count; index++)
            {
                var task = claimed[index];
                var estimatedBytes = EstimateAccountedBytes(task);
                if (!_sidecarSlots.TryAllocate(task, out var handle))
                {
                    overflowToRelease ??= [];
                    overflowToRelease.Add(new LeaseRenewalItem(task.TaskId, task.LeaseEpoch));
                    continue;
                }

                var enqueued = false;
                try
                {
                    var descriptor = BuildDescriptor(task, handle);
                    enqueued = _readyQueue.TryEnqueue(in descriptor, estimatedBytes);
                }
                catch
                {
                    _sidecarSlots.TryRelease(handle, out _);
                    throw;
                }

                if (enqueued)
                {
                    buffered++;
                    continue;
                }

                // Byte budget or queue cap reached; reclaim slot and return unbuffered lease cleanly to L2.
                _sidecarSlots.TryRelease(handle, out _);
                overflowToRelease ??= [];
                overflowToRelease.Add(new LeaseRenewalItem(task.TaskId, task.LeaseEpoch));
            }
        }
        catch
        {
            // Release all remaining unbuffered claimed tasks using CancellationToken.None so leases are never stranded (WP02-F06).
            overflowToRelease ??= [];
            for (var r = index; r < claimed.Count; r++)
            {
                overflowToRelease.Add(new LeaseRenewalItem(claimed[r].TaskId, claimed[r].LeaseEpoch));
            }

            if (overflowToRelease.Count > 0)
            {
                try
                {
                    await _store.ReleaseAsync(workerId, overflowToRelease, CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort compensating release must not mask the original exception.
                }
            }

            throw;
        }

        if (overflowToRelease is { Count: > 0 })
        {
            // Use CancellationToken.None for compensating lease release so caller cancellation never strands L2 leases (WP02-F06).
            await _store.ReleaseAsync(workerId, overflowToRelease, CancellationToken.None).ConfigureAwait(false);
        }

        return buffered;
    }

    /// <summary>
    /// Dequeues the next buffered task from L1, immediately releasing both its queue slot, byte budget, and generational sidecar slot.
    /// </summary>
    public async ValueTask<ClaimedTask> DequeueAsync(CancellationToken ct = default)
    {
        while (true)
        {
            var descriptor = await _readyQueue.DequeueAsync(ct).ConfigureAwait(false);
            if (TryResolveAndReleaseSidecar(descriptor, out var task))
            {
                return task!;
            }
        }
    }

    /// <summary>
    /// Attempts to dequeue the next buffered task without blocking, immediately releasing queue and sidecar resources.
    /// </summary>
    public bool TryDequeue(out ClaimedTask? task)
    {
        while (_readyQueue.TryDequeue(out var descriptor))
        {
            if (TryResolveAndReleaseSidecar(descriptor, out task))
            {
                return true;
            }
        }

        task = null;
        return false;
    }

    /// <summary>
    /// Completes the L1 intake queue, drains all unstarted buffered descriptors, clears generational sidecar slots,
    /// and explicitly releases their leases back to L2 so other workers can claim them immediately on graceful shutdown.
    /// </summary>
    public async ValueTask<int> DrainAndReleaseAsync(WorkerId workerId, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        _readyQueue.TryComplete();

        var toRelease = new List<LeaseRenewalItem>();
        while (_readyQueue.TryDequeue(out var descriptor))
        {
            if (TryResolveAndReleaseSidecar(descriptor, out var claimed) && claimed is not null)
            {
                toRelease.Add(new LeaseRenewalItem(claimed.TaskId, claimed.LeaseEpoch));
            }
        }

        _sidecarSlots.Clear();

        if (toRelease.Count == 0)
        {
            return 0;
        }

        return await _store.ReleaseAsync(workerId, toRelease, ct).ConfigureAwait(false);
    }

    private bool TryResolveAndReleaseSidecar(TaskDescriptor descriptor, out ClaimedTask? task)
    {
        if (SlotHandleTable<ClaimedTask>.TryUnpackHandle(descriptor.BodyRefOrOrdinal, out var handle) &&
            _sidecarSlots.TryRelease(handle, out var claimed))
        {
            task = claimed;
            return true;
        }

        task = null;
        return false;
    }

    private static TaskDescriptor BuildDescriptor(ClaimedTask claimed, SlotHandle handle)
    {
        var flags = TaskDescriptorFlags.None;
        if (claimed.AttemptCount > 1)
        {
            flags |= TaskDescriptorFlags.IsRetry;
        }

        if (claimed.Spec.TaskKind == TaskKind.AssetDownload)
        {
            flags |= TaskDescriptorFlags.IsAssetDownload;
        }
        else if (claimed.Spec.TaskKind == TaskKind.OfflineCompute)
        {
            flags |= TaskDescriptorFlags.IsOfflineCompute;
        }

        if (claimed.Spec.SessionId is { IsValid: true } || !string.IsNullOrEmpty(claimed.Spec.AffinityKey))
        {
            flags |= TaskDescriptorFlags.RequiresSessionAffinity;
        }

        if (claimed.Spec.Request?.Body is StoredAssetBodySpec)
        {
            flags |= TaskDescriptorFlags.HasStoredBody;
        }

        var routeKey = string.IsNullOrEmpty(claimed.Spec.SourceId)
            ? 0
            : StringComparer.Ordinal.GetHashCode(claimed.Spec.SourceId);

        var dueTicks = (claimed.Spec.DueAtUtc ?? claimed.LeaseUntilUtc).UtcTicks;
        var packedHandle = SlotHandleTable<ClaimedTask>.PackHandle(handle);

        return new TaskDescriptor(
            claimed.TaskId,
            claimed.LeaseEpoch,
            packedHandle,
            dueTicks,
            routeKey,
            flags,
            claimed.Spec.Priority,
            claimed.PartitionId);
    }

    private int EstimateAccountedBytes(ClaimedTask claimed)
    {
        long total = BoundedL1TaskQueue.DescriptorByteSize + 128;
        total += claimed.Spec.InputPayloadUtf8.Length;

        if (claimed.Spec.Request is { } req)
        {
            total += req.Uri.OriginalString.Length * 2L;
            if (req.Body.KnownLength is > 0 and <= 1024 * 1024)
            {
                total += req.Body.KnownLength.Value;
            }
        }

        // Clamp single-task accounting to MaxL1AccountedBytes so an oversized payload still makes forward progress
        // when L1 is empty instead of failing with ArgumentOutOfRangeException or leaking its slot (WP02-F06).
        var upperBound = (int)Math.Min(_options.MaxL1AccountedBytes, int.MaxValue);
        return (int)Math.Clamp(total, BoundedL1TaskQueue.DescriptorByteSize, upperBound);
    }
}
