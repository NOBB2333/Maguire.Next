using System.Collections.Concurrent;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.Identity;

/// <summary>
/// Configuration options for <see cref="HiLoIdAllocator"/> (TECHNICAL-SPEC.md §6.1.2).
/// </summary>
public sealed class HiLoIdAllocatorOptions
{
    /// <summary>Gets or sets the block size requested per authority allocation (default 16,384; supports 1K, 16K, 64K, 1M).</summary>
    public long BlockSize { get; init; } = 16_384;

    /// <summary>
    /// Gets or sets the remaining fraction of the active block at which an asynchronous prefetch of the next block begins
    /// (0 disables prefetch; default 0.25).
    /// </summary>
    public double PrefetchThresholdFraction { get; init; } = 0.25;

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(BlockSize);
        if (double.IsNaN(PrefetchThresholdFraction) || PrefetchThresholdFraction < 0 || PrefetchThresholdFraction >= 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(PrefetchThresholdFraction),
                PrefetchThresholdFraction,
                "PrefetchThresholdFraction must be in [0, 1).");
        }
    }
}

/// <summary>
/// High-throughput Hi/Lo <see cref="GlobalTaskId"/> allocator backed by a durable <see cref="IIdRangeAuthority"/>.
/// Serves IDs locally via lock-free <see cref="Interlocked"/> increments, asynchronously prefetches the next block before exhaustion,
/// strictly verifies monotonic high-water progression (including on prefetched blocks), and never reuses historical ranges
/// on allocation failure (TECHNICAL-SPEC.md §6.1.2).
/// </summary>
public sealed class HiLoIdAllocator : IIdAllocator, IAsyncDisposable, IDisposable
{
    private readonly IIdRangeAuthority _authority;
    private readonly long _blockSize;
    private readonly long _prefetchTriggerRemaining;
    private readonly ConcurrentDictionary<string, NamespaceAllocator> _namespaces = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _disposeCts = new();
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="HiLoIdAllocator"/> backed by <paramref name="authority"/>.
    /// </summary>
    public HiLoIdAllocator(IIdRangeAuthority authority, HiLoIdAllocatorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(authority);
        var resolved = options ?? new HiLoIdAllocatorOptions();
        resolved.Validate();

        _authority = authority;
        _blockSize = resolved.BlockSize;
        _prefetchTriggerRemaining = resolved.PrefetchThresholdFraction > 0
            ? Math.Max(1L, (long)Math.Ceiling(_blockSize * resolved.PrefetchThresholdFraction))
            : 0L;
    }

    /// <inheritdoc />
    public ValueTask<GlobalTaskId> NextTaskIdAsync(string idNamespace, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(idNamespace);

        var ns = _namespaces.GetOrAdd(idNamespace, static (key, self) => new NamespaceAllocator(key, self), this);
        return ns.NextAsync(ct);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<GlobalTaskId>> AllocateTaskIdsAsync(
        string idNamespace,
        int count,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(idNamespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        var ns = _namespaces.GetOrAdd(idNamespace, static (key, self) => new NamespaceAllocator(key, self), this);
        return ns.AllocateBatchAsync(count, ct);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _disposeCts.Cancel();
        foreach (var ns in _namespaces.Values)
        {
            ns.Dispose();
        }

        _disposeCts.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _disposeCts.CancelAsync().ConfigureAwait(false);
        foreach (var ns in _namespaces.Values)
        {
            await ns.DisposeAsync().ConfigureAwait(false);
        }

        _disposeCts.Dispose();
    }

    private sealed class NamespaceAllocator(string idNamespace, HiLoIdAllocator owner) : IAsyncDisposable, IDisposable
    {
        private readonly string _idNamespace = idNamespace;
        private readonly HiLoIdAllocator _owner = owner;
        private readonly SemaphoreSlim _refillGate = new(1, 1);
        private volatile BlockState? _current;
        private PrefetchSlot? _prefetchSlot;
        private long _refillEpoch;
        private long _highWaterEnd;

        public ValueTask<GlobalTaskId> NextAsync(CancellationToken ct)
        {
            var block = _current;
            if (block is not null)
            {
                var id = Interlocked.Increment(ref block.Cursor);
                if (id < block.EndExclusive)
                {
                    MaybeStartPrefetch(block, id);
                    return ValueTask.FromResult(new GlobalTaskId(id));
                }
            }

            return NextSlowAsync(ct);
        }

        public ValueTask<IReadOnlyList<GlobalTaskId>> AllocateBatchAsync(int count, CancellationToken ct)
        {
            var block = _current;
            if (block is not null)
            {
                var endInclusive = Interlocked.Add(ref block.Cursor, count);
                var startInclusive = endInclusive - count + 1;
                if (endInclusive < block.EndExclusive && startInclusive >= block.StartId)
                {
                    MaybeStartPrefetch(block, endInclusive);
                    return ValueTask.FromResult<IReadOnlyList<GlobalTaskId>>(BuildIds(startInclusive, count));
                }

                if (startInclusive < block.EndExclusive && startInclusive >= block.StartId)
                {
                    var partialCount = (int)(block.EndExclusive - startInclusive);
                    return AllocateBatchSlowAsync(count, startInclusive, partialCount, ct);
                }
            }

            return AllocateBatchSlowAsync(count, 0, 0, ct);
        }

        private async ValueTask<GlobalTaskId> NextSlowAsync(CancellationToken ct)
        {
            while (true)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _owner._disposed) != 0, _owner);
                ct.ThrowIfCancellationRequested();

                await _refillGate.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    ObjectDisposedException.ThrowIf(Volatile.Read(ref _owner._disposed) != 0, _owner);

                    var block = _current;
                    if (block is not null)
                    {
                        var retryId = Interlocked.Increment(ref block.Cursor);
                        if (retryId < block.EndExclusive)
                        {
                            MaybeStartPrefetch(block, retryId);
                            return new GlobalTaskId(retryId);
                        }
                    }

                    var nextRange = await AcquireNextRangeLockedAsync(_owner._blockSize, ct).ConfigureAwait(false);
                    var nextEpoch = Interlocked.Increment(ref _refillEpoch);
                    var nextBlock = new BlockState(nextRange, nextEpoch);
                    var id = Interlocked.Increment(ref nextBlock.Cursor);
                    _current = nextBlock;
                    MaybeStartPrefetch(nextBlock, id);
                    return new GlobalTaskId(id);
                }
                finally
                {
                    _refillGate.Release();
                }
            }
        }

        private async ValueTask<IReadOnlyList<GlobalTaskId>> AllocateBatchSlowAsync(
            int count,
            long partialStart,
            int partialCount,
            CancellationToken ct)
        {
            var results = new GlobalTaskId[count];
            var filled = 0;

            for (var i = 0; i < partialCount; i++)
            {
                results[filled++] = new GlobalTaskId(partialStart + i);
            }

            while (filled < count)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _owner._disposed) != 0, _owner);
                ct.ThrowIfCancellationRequested();

                var block = _current;
                if (block is not null)
                {
                    var remainingNeeded = count - filled;
                    var endInclusive = Interlocked.Add(ref block.Cursor, remainingNeeded);
                    var startInclusive = endInclusive - remainingNeeded + 1;

                    if (startInclusive < block.EndExclusive)
                    {
                        var availableEnd = Math.Min(endInclusive, block.EndExclusive - 1);
                        var take = (int)(availableEnd - startInclusive + 1);
                        for (var i = 0; i < take; i++)
                        {
                            results[filled++] = new GlobalTaskId(startInclusive + i);
                        }

                        MaybeStartPrefetch(block, availableEnd);
                        if (filled == count)
                        {
                            return results;
                        }
                    }
                }

                await _refillGate.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    ObjectDisposedException.ThrowIf(Volatile.Read(ref _owner._disposed) != 0, _owner);

                    var recheck = _current;
                    if (recheck is not null && Volatile.Read(ref recheck.Cursor) + 1 < recheck.EndExclusive)
                    {
                        continue;
                    }

                    var needed = count - filled;
                    var requestSize = Math.Max(_owner._blockSize, needed);
                    var nextRange = await AcquireNextRangeLockedAsync(requestSize, ct).ConfigureAwait(false);
                    var nextEpoch = Interlocked.Increment(ref _refillEpoch);
                    _current = new BlockState(nextRange, nextEpoch);
                }
                finally
                {
                    _refillGate.Release();
                }
            }

            return results;
        }

        private async ValueTask<IdRange> AcquireNextRangeLockedAsync(long minSize, CancellationToken ct)
        {
            var currentEpoch = Volatile.Read(ref _refillEpoch);
            var pending = Interlocked.Exchange(ref _prefetchSlot, null);

            if (pending is not null && pending.Epoch == currentEpoch)
            {
                IdRange? prefetchedRange = null;
                try
                {
                    prefetchedRange = await pending.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested && !pending.Task.IsCanceled)
                {
                    // Only the caller's token cancelled while prefetch is still healthy; restore it before rethrowing (WP02-F08).
                    Interlocked.CompareExchange(ref _prefetchSlot, pending, null);
                    throw;
                }
                catch
                {
                    // Transient authority failure during background prefetch; never reuse historical ranges —
                    // fall through to a fresh synchronous authoritative allocation below.
                    prefetchedRange = null;
                }

                if (prefetchedRange.HasValue)
                {
                    // Validate monotonic high-water OUTSIDE the catch block so authority regressions are NEVER swallowed (WP02-F08)!
                    ValidateAndAdvanceHighWater(prefetchedRange.Value);
                    return prefetchedRange.Value;
                }
            }

            var range = await _owner._authority.AllocateRangeAsync(_idNamespace, minSize, ct).ConfigureAwait(false);
            ValidateAndAdvanceHighWater(range);
            return range;
        }

        private void ValidateAndAdvanceHighWater(IdRange range)
        {
            if (range.StartId < _highWaterEnd)
            {
                throw new InvalidOperationException(
                    $"ID authority regression detected for namespace '{_idNamespace}': " +
                    $"returned range [{range.StartId}, {range.EndExclusive}) overlaps prior high-water mark {_highWaterEnd}.");
            }

            _highWaterEnd = range.EndExclusive;
        }

        private void MaybeStartPrefetch(BlockState block, long allocatedId)
        {
            if (_owner._prefetchTriggerRemaining <= 0)
            {
                return;
            }

            var remaining = block.EndExclusive - 1 - allocatedId;
            if (remaining > _owner._prefetchTriggerRemaining)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref block.PrefetchStarted, 1, 0) != 0)
            {
                return;
            }

            if (Volatile.Read(ref _owner._disposed) != 0)
            {
                return;
            }

            var currentEpoch = Volatile.Read(ref _refillEpoch);
            if (block.Epoch != currentEpoch || Volatile.Read(ref _prefetchSlot) is not null)
            {
                return;
            }

            var token = _owner._disposeCts.Token;
            var task = PrefetchSafeAsync(token);
            ObserveAbandonedFaults(task);

            var slot = new PrefetchSlot(block.Epoch, task);
            if (Interlocked.CompareExchange(ref _prefetchSlot, slot, null) is not null)
            {
                return;
            }

            // Re-check epoch after publication to prevent stale slot from outliving a concurrent refill (WP02-F08).
            if (Volatile.Read(ref _refillEpoch) != block.Epoch)
            {
                Interlocked.CompareExchange(ref _prefetchSlot, null, slot);
            }
        }

        private async Task<IdRange> PrefetchSafeAsync(CancellationToken ct)
        {
            return await _owner._authority.AllocateRangeAsync(_idNamespace, _owner._blockSize, ct).ConfigureAwait(false);
        }

        private static void ObserveAbandonedFaults(Task<IdRange> task)
        {
            _ = task.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        private static GlobalTaskId[] BuildIds(long startInclusive, int count)
        {
            var ids = new GlobalTaskId[count];
            for (var i = 0; i < count; i++)
            {
                ids[i] = new GlobalTaskId(startInclusive + i);
            }

            return ids;
        }

        public void Dispose()
        {
            var pending = Interlocked.Exchange(ref _prefetchSlot, null);
            if (pending is not null)
            {
                ObserveAbandonedFaults(pending.Task);
            }

            _refillGate.Wait();
            try
            {
                _current = null;
            }
            finally
            {
                _refillGate.Release();
                _refillGate.Dispose();
            }
        }

        public async ValueTask DisposeAsync()
        {
            var pending = Interlocked.Exchange(ref _prefetchSlot, null);
            if (pending is not null)
            {
                try
                {
                    await pending.Task.ConfigureAwait(false);
                }
                catch
                {
                    // Shutdown ignores faulted or cancelled background prefetch.
                }
            }

            await _refillGate.WaitAsync().ConfigureAwait(false);
            try
            {
                _current = null;
            }
            finally
            {
                _refillGate.Release();
                _refillGate.Dispose();
            }
        }
    }

    private sealed class BlockState(IdRange range, long epoch)
    {
        public readonly long StartId = range.StartId;
        public readonly long EndExclusive = range.EndExclusive;
        public readonly long Epoch = epoch;
        public long Cursor = range.StartId - 1;
        public int PrefetchStarted;
    }

    private sealed class PrefetchSlot(long epoch, Task<IdRange> task)
    {
        public long Epoch { get; } = epoch;

        public Task<IdRange> Task { get; } = task;
    }
}
