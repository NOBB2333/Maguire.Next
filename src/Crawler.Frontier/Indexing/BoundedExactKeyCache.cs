using System.Numerics;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.Indexing;

/// <summary>
/// Partitioned/sharded bounded LRU exact deduplication key cache implementing <see cref="IMutableKeyCache"/>.
/// Strictly enforces hard total entry capacity (never an unbounded <c>HashSet</c>) and compares complete
/// <see cref="DedupKey"/> scope fields + exact <see cref="DedupKey.CanonicalKey"/> bytes via <c>SequenceEqual</c>
/// (TECHNICAL-SPEC.md §6.2.1, §6.3, R10).
/// <para>
/// A cache miss NEVER proves global non-existence and MUST fall through to the authoritative L2 exact index.
/// </para>
/// </summary>
public sealed class BoundedExactKeyCache : IMutableKeyCache
{
    private readonly CacheShard[] _shards;
    private readonly int _shardMask;

    /// <summary>
    /// Initializes a new sharded <see cref="BoundedExactKeyCache"/>.
    /// </summary>
    /// <param name="capacity">Total maximum cached entries across all shards (&gt; 0).</param>
    /// <param name="shardCount">Number of independent lock shards (rounded up to power of two, capped by <paramref name="capacity"/>).</param>
    public BoundedExactKeyCache(int capacity, int shardCount = 16)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(shardCount);

        Capacity = capacity;
        var resolvedShards = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Min(shardCount, capacity));
        if (resolvedShards > capacity)
        {
            resolvedShards >>= 1;
        }

        resolvedShards = Math.Max(1, resolvedShards);
        _shardMask = resolvedShards - 1;
        _shards = new CacheShard[resolvedShards];

        var baseCap = capacity / resolvedShards;
        var remainder = capacity % resolvedShards;
        for (var i = 0; i < resolvedShards; i++)
        {
            var shardCap = baseCap + (i < remainder ? 1 : 0);
            _shards[i] = new CacheShard(shardCap);
        }
    }

    /// <inheritdoc />
    public int Capacity { get; }

    /// <summary>Gets the number of internal lock shards.</summary>
    public int ShardCount => _shards.Length;

    /// <inheritdoc />
    public int Count
    {
        get
        {
            var total = 0;
            for (var i = 0; i < _shards.Length; i++)
            {
                total += _shards[i].Count;
            }

            return total;
        }
    }

    /// <inheritdoc />
    public bool TryGet(DedupKey key, out GlobalTaskId taskId)
    {
        ArgumentNullException.ThrowIfNull(key);
        return GetShard(key).TryGet(key, out taskId);
    }

    /// <inheritdoc />
    public void Put(DedupKey key, GlobalTaskId taskId)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        GetShard(key).Put(key, taskId);
    }

    /// <inheritdoc />
    public void Clear()
    {
        for (var i = 0; i < _shards.Length; i++)
        {
            _shards[i].Clear();
        }
    }

    private CacheShard GetShard(DedupKey key)
    {
        // Shard strictly by DedupKey.GetHashCode() (pure equality fields, independent of custom/colliding fingerprints)
        // so equal keys always hit the exact same shard regardless of how Fingerprint128 was populated (WP02-F01).
        var h = (uint)key.GetHashCode();
        var mixed = (int)((h ^ (h >> 16)) & (uint)_shardMask);
        return _shards[mixed];
    }

    private sealed class CacheShard(int capacity)
    {
        private readonly Lock _sync = new();
        private readonly int _capacity = capacity;
        private readonly Dictionary<DedupKey, LinkedListNode<CacheEntry>> _map = new(Math.Min(capacity, 256));
        private readonly LinkedList<CacheEntry> _lru = new();

        public int Count
        {
            get
            {
                using (_sync.EnterScope())
                {
                    return _map.Count;
                }
            }
        }

        public bool TryGet(DedupKey key, out GlobalTaskId taskId)
        {
            using (_sync.EnterScope())
            {
                if (_map.TryGetValue(key, out var node))
                {
                    if (!ReferenceEquals(_lru.First, node))
                    {
                        _lru.Remove(node);
                        _lru.AddFirst(node);
                    }

                    taskId = node.Value.TaskId;
                    return true;
                }

                taskId = default;
                return false;
            }
        }

        public void Put(DedupKey key, GlobalTaskId taskId)
        {
            using (_sync.EnterScope())
            {
                if (_map.TryGetValue(key, out var existing))
                {
                    existing.Value = new CacheEntry(key, taskId);
                    if (!ReferenceEquals(_lru.First, existing))
                    {
                        _lru.Remove(existing);
                        _lru.AddFirst(existing);
                    }

                    return;
                }

                if (_map.Count >= _capacity && _lru.Last is { } victim)
                {
                    _lru.RemoveLast();
                    _map.Remove(victim.Value.Key);
                    victim.Value = new CacheEntry(key, taskId);
                    _lru.AddFirst(victim);
                    _map[key] = victim;
                    return;
                }

                var node = new LinkedListNode<CacheEntry>(new CacheEntry(key, taskId));
                _lru.AddFirst(node);
                _map[key] = node;
            }
        }

        public void Clear()
        {
            using (_sync.EnterScope())
            {
                _map.Clear();
                _lru.Clear();
            }
        }
    }

    private readonly record struct CacheEntry(DedupKey Key, GlobalTaskId TaskId);
}
