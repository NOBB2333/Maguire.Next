using System.Numerics;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.Indexing;

/// <summary>
/// Sharded in-memory exact deduplication key index keyed by 128-bit fingerprint bucket with exact collision lists.
/// Serves as the reference exact-semantics baseline for unit and collision testing (TECHNICAL-SPEC.md §6.2–§6.3, R10).
/// Distinct <see cref="DedupKey"/> instances sharing an identical <see cref="DedupKey.Fingerprint128"/> are preserved in
/// collision chains and compared via exact scope fields + <c>SequenceEqual</c> on canonical bytes.
/// </summary>
public sealed class InMemoryExactKeyIndex : IExactKeyIndex
{
    private readonly IndexShard[] _shards;
    private readonly int _shardMask;

    /// <summary>
    /// Initializes a new <see cref="InMemoryExactKeyIndex"/>.
    /// </summary>
    /// <param name="shardCount">Number of lock shards (rounded up to power of two; default 16).</param>
    public InMemoryExactKeyIndex(int shardCount = 16)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(shardCount);
        var resolved = (int)BitOperations.RoundUpToPowerOf2((uint)shardCount);
        _shardMask = resolved - 1;
        _shards = new IndexShard[resolved];
        for (var i = 0; i < resolved; i++)
        {
            _shards[i] = new IndexShard();
        }
    }

    /// <summary>Gets the total number of exact keys currently indexed across all shards.</summary>
    public long Count
    {
        get
        {
            long total = 0;
            for (var i = 0; i < _shards.Length; i++)
            {
                total += _shards[i].Count;
            }

            return total;
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> ContainsAsync(DedupKey key, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(GetShard(key.Fingerprint128).Contains(key));
    }

    /// <inheritdoc />
    public ValueTask<bool> TryAddAsync(DedupKey key, GlobalTaskId taskId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(GetShard(key.Fingerprint128).TryAdd(key, taskId));
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<bool>> TryAddBatchAsync(
        IReadOnlyList<(DedupKey Key, GlobalTaskId TaskId)> entries,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entries);
        ct.ThrowIfCancellationRequested();

        if (entries.Count == 0)
        {
            return ValueTask.FromResult<IReadOnlyList<bool>>([]);
        }

        // Validate all entries up front before mutating any shard so malformed batches leave zero partial state (WP02-F20).
        for (var i = 0; i < entries.Count; i++)
        {
            var (key, taskId) = entries[i];
            ArgumentNullException.ThrowIfNull(key, nameof(entries));
            if (!taskId.IsValid)
            {
                throw new ArgumentException($"Entry at index {i} has an invalid TaskId.", nameof(entries));
            }
        }

        var results = new bool[entries.Count];
        for (var i = 0; i < entries.Count; i++)
        {
            var (key, taskId) = entries[i];
            results[i] = GetShard(key.Fingerprint128).TryAdd(key, taskId);
        }

        return ValueTask.FromResult<IReadOnlyList<bool>>(results);
    }

    /// <summary>
    /// Attempts to look up the associated <see cref="GlobalTaskId"/> for an exact <paramref name="key"/>.
    /// </summary>
    public bool TryGetTaskId(DedupKey key, out GlobalTaskId taskId)
    {
        ArgumentNullException.ThrowIfNull(key);
        return GetShard(key.Fingerprint128).TryGetTaskId(key, out taskId);
    }

    private IndexShard GetShard(UInt128 fingerprint128)
    {
        var lower = (ulong)fingerprint128;
        var index = (int)((lower ^ (lower >> 32)) & (ulong)_shardMask);
        return _shards[index];
    }

    private sealed class IndexShard
    {
        private readonly Lock _sync = new();
        private readonly Dictionary<UInt128, List<BucketEntry>> _buckets = new();
        private long _count;

        public long Count
        {
            get
            {
                using (_sync.EnterScope())
                {
                    return _count;
                }
            }
        }

        public bool Contains(DedupKey key)
        {
            using (_sync.EnterScope())
            {
                if (!_buckets.TryGetValue(key.Fingerprint128, out var bucket))
                {
                    return false;
                }

                for (var i = 0; i < bucket.Count; i++)
                {
                    if (bucket[i].Key.Equals(key))
                    {
                        return true;
                    }
                }

                return false;
            }
        }

        public bool TryGetTaskId(DedupKey key, out GlobalTaskId taskId)
        {
            using (_sync.EnterScope())
            {
                if (_buckets.TryGetValue(key.Fingerprint128, out var bucket))
                {
                    for (var i = 0; i < bucket.Count; i++)
                    {
                        if (bucket[i].Key.Equals(key))
                        {
                            taskId = bucket[i].TaskId;
                            return true;
                        }
                    }
                }

                taskId = default;
                return false;
            }
        }

        public bool TryAdd(DedupKey key, GlobalTaskId taskId)
        {
            using (_sync.EnterScope())
            {
                if (!_buckets.TryGetValue(key.Fingerprint128, out var bucket))
                {
                    bucket = new List<BucketEntry>(1);
                    _buckets[key.Fingerprint128] = bucket;
                }
                else
                {
                    for (var i = 0; i < bucket.Count; i++)
                    {
                        if (bucket[i].Key.Equals(key))
                        {
                            return false;
                        }
                    }
                }

                bucket.Add(new BucketEntry(key, taskId));
                _count++;
                return true;
            }
        }
    }

    private readonly record struct BucketEntry(DedupKey Key, GlobalTaskId TaskId);
}
