using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Cluster.Routing;

/// <summary>
/// Deterministic versioned virtual-partition to physical-shard router implementing weighted Rendezvous Hashing (HRW),
/// hot-source bucket splitting, explicit session/cursor affinity routing, and migration-safe dual-shard lookup
/// (TECHNICAL-SPEC.md §12.3.1, §12.6).
/// </summary>
public sealed class VersionedShardRouter : IShardRouter
{
    private RoutingManifest _manifest;

    /// <summary>Initializes a <see cref="VersionedShardRouter"/> pinned to <paramref name="manifest"/>.</summary>
    public VersionedShardRouter(RoutingManifest manifest)
    {
        ValidateManifest(manifest);
        _manifest = manifest;
    }

    /// <inheritdoc />
    public long RouteVersion => Volatile.Read(ref _manifest).RouteVersion;

    /// <summary>Gets the active immutable <see cref="RoutingManifest"/> snapshot.</summary>
    public RoutingManifest CurrentManifest => Volatile.Read(ref _manifest);

    /// <summary>
    /// Atomically updates the active routing manifest via lock-free CAS loop enforcing strictly monotonic
    /// <see cref="RoutingManifest.RouteVersion"/> even under concurrent callers (WP08-11).
    /// </summary>
    public void UpdateManifest(RoutingManifest nextManifest)
    {
        ValidateManifest(nextManifest);

        while (true)
        {
            var current = Volatile.Read(ref _manifest);
            if (nextManifest.RouteVersion <= current.RouteVersion)
            {
                throw new InvalidOperationException(
                    $"Routing manifest version must increase monotonically (current={current.RouteVersion}, attempted={nextManifest.RouteVersion}).");
            }

            if (ReferenceEquals(Interlocked.CompareExchange(ref _manifest, nextManifest, current), current))
            {
                return;
            }
        }
    }

    /// <inheritdoc />
    public PartitionId ResolvePartition(TenantId tenantId, string sourceId, ReadOnlySpan<byte> canonicalKey) =>
        ResolvePartition(tenantId, sourceId, canonicalKey, affinityKey: null);

    /// <summary>
    /// Deterministically maps a task into a virtual <see cref="PartitionId"/> using SHA-256 stable hashing,
    /// honoring explicit <paramref name="affinityKey"/> overrides and <see cref="RoutingManifest.HotSourceSplitMap"/>.
    /// </summary>
    public PartitionId ResolvePartition(
        TenantId tenantId,
        string sourceId,
        ReadOnlySpan<byte> canonicalKey,
        string? affinityKey)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);

        var manifest = Volatile.Read(ref _manifest);

        // Explicit session/cursor/file-part affinity overrides individual canonical key hashing (§12.3.1).
        if (!string.IsNullOrWhiteSpace(affinityKey))
        {
            var affinityHash = ComputeStableHash64(tenantId.Value, sourceId, Encoding.UTF8.GetBytes($"affinity:{affinityKey}"));
            var affinityBucket = (int)(affinityHash % (ulong)manifest.VirtualPartitionCount);
            return new PartitionId(affinityBucket);
        }

        var hash = ComputeStableHash64(tenantId.Value, sourceId, canonicalKey);

        // Hot-source split distributes heavy sources deterministically across configured sub-buckets
        // while preserving global source quota scope and deterministic dedup key ownership (§12.3.1).
        var tenantScopedSource = $"{tenantId.Value}:{sourceId}";
        if (manifest.HotSourceSplitMap.TryGetValue(tenantScopedSource, out var scopedBuckets) && scopedBuckets.Count > 0)
        {
            var idx = (int)(hash % (ulong)scopedBuckets.Count);
            return new PartitionId(scopedBuckets[idx]);
        }

        if (manifest.HotSourceSplitMap.TryGetValue(sourceId, out var sourceBuckets) && sourceBuckets.Count > 0)
        {
            var idx = (int)(hash % (ulong)sourceBuckets.Count);
            return new PartitionId(sourceBuckets[idx]);
        }

        var bucket = (int)(hash % (ulong)manifest.VirtualPartitionCount);
        return new PartitionId(bucket);
    }

    /// <inheritdoc />
    public ShardId ResolveShard(PartitionId partitionId)
    {
        var manifest = Volatile.Read(ref _manifest);
        if (!manifest.BucketToShardMap.TryGetValue(partitionId.Value, out var shardId))
        {
            throw new KeyNotFoundException(
                $"Virtual partition '{partitionId}' is not mapped in RoutingManifest v{manifest.RouteVersion}.");
        }

        return shardId;
    }

    /// <summary>
    /// Returns the ordered list of physical shards that must be consulted during a versioned route migration
    /// (<paramref name="currentManifest"/> primary shard first, followed by <paramref name="previousManifest"/> shard
    /// if ownership moved) to guarantee migration-safe dual-read lookup (§12.3.1).
    /// </summary>
    public static IReadOnlyList<ShardId> ResolveShardsForMigration(
        RoutingManifest? previousManifest,
        RoutingManifest currentManifest,
        PartitionId partitionId)
    {
        ArgumentNullException.ThrowIfNull(currentManifest);
        if (!currentManifest.BucketToShardMap.TryGetValue(partitionId.Value, out var currentShard))
        {
            throw new KeyNotFoundException(
                $"Virtual partition '{partitionId}' is not present in current RoutingManifest v{currentManifest.RouteVersion}.");
        }

        if (previousManifest is not null &&
            previousManifest.BucketToShardMap.TryGetValue(partitionId.Value, out var previousShard) &&
            previousShard != currentShard)
        {
            return [currentShard, previousShard];
        }

        return [currentShard];
    }

    /// <summary>
    /// Builds a deterministic versioned <see cref="RoutingManifest"/> assigning every virtual bucket
    /// <c>[0, virtualPartitionCount)</c> to an <see cref="ShardStatus.Active"/> physical shard via
    /// weighted Rendezvous Hashing (HRW) so adding/removing a shard remaps minimal buckets without changing task IDs.
    /// </summary>
    public static RoutingManifest BuildManifest(
        long routeVersion,
        int virtualPartitionCount,
        IReadOnlyList<ShardDescriptor> shards,
        IReadOnlyDictionary<string, int>? hotSourceSplitCounts = null,
        DateTimeOffset? createdAtUtc = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(routeVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(virtualPartitionCount);
        ArgumentNullException.ThrowIfNull(shards);

        var activeShards = new List<ShardDescriptor>();
        var seenShardIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var shard in shards)
        {
            ArgumentNullException.ThrowIfNull(shard, nameof(shards));
            if (!shard.ShardId.IsValid)
            {
                throw new ArgumentException("Every ShardDescriptor must have a valid ShardId.", nameof(shards));
            }

            if (!seenShardIds.Add(shard.ShardId.Value))
            {
                throw new ArgumentException($"Duplicate ShardId '{shard.ShardId}' in manifest.", nameof(shards));
            }

            if (double.IsNaN(shard.Weight) || double.IsInfinity(shard.Weight) || shard.Weight <= 0.0)
            {
                throw new ArgumentOutOfRangeException(nameof(shards), $"Shard '{shard.ShardId}' weight must be finite and positive.");
            }

            if (shard.Status == ShardStatus.Active)
            {
                activeShards.Add(shard);
            }
        }

        if (activeShards.Count == 0)
        {
            throw new InvalidOperationException("RoutingManifest requires at least one Active physical shard.");
        }

        // Sort shards canonically for deterministic tie-breaking across all cluster nodes.
        activeShards.Sort(static (a, b) => string.CompareOrdinal(a.ShardId.Value, b.ShardId.Value));

        var bucketToShard = new Dictionary<int, ShardId>(virtualPartitionCount);
        var bucketsByShard = new Dictionary<string, List<int>>(activeShards.Count, StringComparer.Ordinal);
        foreach (var s in activeShards)
        {
            bucketsByShard[s.ShardId.Value] = [];
        }

        for (var bucket = 0; bucket < virtualPartitionCount; bucket++)
        {
            var winner = SelectWeightedRendezvousShard(bucket, activeShards);
            bucketToShard[bucket] = winner;
            bucketsByShard[winner.Value].Add(bucket);
        }

        var hotSourceSplits = new Dictionary<string, IReadOnlyList<int>>(StringComparer.Ordinal);
        if (hotSourceSplitCounts is not null)
        {
            foreach (var (sourceKey, requestedSplitCount) in hotSourceSplitCounts)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(sourceKey);
                var splitCount = Math.Clamp(requestedSplitCount, 1, virtualPartitionCount);
                hotSourceSplits[sourceKey] = SelectSpreadHotBuckets(sourceKey, splitCount, activeShards, bucketsByShard, virtualPartitionCount);
            }
        }

        return new RoutingManifest(
            routeVersion,
            virtualPartitionCount,
            [.. shards],
            bucketToShard,
            hotSourceSplits,
            createdAtUtc ?? DateTimeOffset.UtcNow);
    }

    /// <summary>Computes a deterministic 64-bit SHA-256-derived hash (never process-randomized <c>string.GetHashCode()</c>).</summary>
    public static ulong ComputeStableHash64(string tenantId, string sourceId, ReadOnlySpan<byte> canonicalKey)
    {
        var tenantBytes = Encoding.UTF8.GetBytes(tenantId);
        var sourceBytes = Encoding.UTF8.GetBytes(sourceId);
        var totalLen = tenantBytes.Length + 1 + sourceBytes.Length + 1 + canonicalKey.Length;

        byte[]? rented = null;
        Span<byte> buffer = totalLen <= 512
            ? stackalloc byte[totalLen]
            : (rented = new byte[totalLen]);

        var pos = 0;
        tenantBytes.CopyTo(buffer[pos..]);
        pos += tenantBytes.Length;
        buffer[pos++] = 0x1F;
        sourceBytes.CopyTo(buffer[pos..]);
        pos += sourceBytes.Length;
        buffer[pos++] = 0x1F;
        canonicalKey.CopyTo(buffer[pos..]);

        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(buffer, digest);
        _ = rented;
        return BinaryPrimitives.ReadUInt64BigEndian(digest[..8]);
    }

    /// <summary>
    /// Maps an arbitrary 64-bit unsigned integer deterministically onto the open IEEE-754 unit interval <c>(0, 1)</c>
    /// using 52 top bits plus exact half-ULP (<c>53</c> exact significand bits, range <c>[2^-53, 1 - 2^-53]</c>)
    /// so <c>u</c> can NEVER round to <c>0.0</c> or <c>1.0</c> under IEEE-754 round-to-even (WP08-11).
    /// </summary>
    public static double MapUInt64ToOpenUnitInterval(ulong u64) =>
        ((u64 >> 12) + 0.5) / (1UL << 52);

    private static ShardId SelectWeightedRendezvousShard(int bucket, List<ShardDescriptor> activeShards)
    {
        var bestShard = activeShards[0].ShardId;
        var bestScore = double.NegativeInfinity;

        Span<byte> digest = stackalloc byte[32];
        foreach (var shard in activeShards)
        {
            var input = string.Create(CultureInfo.InvariantCulture, $"vbucket:{bucket}\u001fshard:{shard.ShardId.Value}");
            var inputBytes = Encoding.UTF8.GetBytes(input);
            SHA256.HashData(inputBytes, digest);
            var u64 = BinaryPrimitives.ReadUInt64BigEndian(digest[..8]);

            // Strictly open-interval 53-bit uniform u in (0, 1): Weighted Rendezvous score = -weight / ln(u),
            // maximizing ArgMax_i w_i / Exp(1)_i with zero possibility of u == 1.0 -> -Infinity (WP08-11).
            var u = MapUInt64ToOpenUnitInterval(u64);
            var score = -shard.Weight / Math.Log(u);
            if (score > bestScore)
            {
                bestScore = score;
                bestShard = shard.ShardId;
            }
        }

        return bestShard;
    }

    private static IReadOnlyList<int> SelectSpreadHotBuckets(
        string sourceKey,
        int splitCount,
        List<ShardDescriptor> activeShards,
        Dictionary<string, List<int>> bucketsByShard,
        int virtualPartitionCount)
    {
        var chosen = new List<int>(splitCount);
        var used = new HashSet<int>();
        var startHash = ComputeStableHash64("hot-split", sourceKey, ReadOnlySpan<byte>.Empty);

        // Spread hot-source buckets evenly across active shards so a 90% hot source never pins to a single shard or bucket.
        for (var i = 0; i < splitCount; i++)
        {
            var shard = activeShards[(int)((startHash + (ulong)i) % (ulong)activeShards.Count)];
            var candidates = bucketsByShard[shard.ShardId.Value];
            if (candidates.Count > 0)
            {
                var baseIdx = (int)((startHash + (ulong)(i * 31)) % (ulong)candidates.Count);
                var picked = -1;
                for (var probe = 0; probe < candidates.Count; probe++)
                {
                    var candidate = candidates[(baseIdx + probe) % candidates.Count];
                    if (used.Add(candidate))
                    {
                        picked = candidate;
                        break;
                    }
                }

                if (picked >= 0)
                {
                    chosen.Add(picked);
                    continue;
                }
            }

            // Fallback across all virtual buckets if a shard had fewer buckets than requested splits.
            var fallbackBase = (int)((startHash + (ulong)(i * 37)) % (ulong)virtualPartitionCount);
            for (var probe = 0; probe < virtualPartitionCount; probe++)
            {
                var candidate = (fallbackBase + probe) % virtualPartitionCount;
                if (used.Add(candidate))
                {
                    chosen.Add(candidate);
                    break;
                }
            }
        }

        chosen.Sort();
        return chosen;
    }

    private static void ValidateManifest(RoutingManifest manifest)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.RouteVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.VirtualPartitionCount);
        ArgumentNullException.ThrowIfNull(manifest.Shards);
        ArgumentNullException.ThrowIfNull(manifest.BucketToShardMap);
        ArgumentNullException.ThrowIfNull(manifest.HotSourceSplitMap);

        if (manifest.BucketToShardMap.Count < manifest.VirtualPartitionCount)
        {
            throw new ArgumentException(
                $"RoutingManifest v{manifest.RouteVersion} maps only {manifest.BucketToShardMap.Count} buckets, expected {manifest.VirtualPartitionCount}.",
                nameof(manifest));
        }

        // Verify contiguous coverage of every bucket [0, VirtualPartitionCount) with a valid ShardId (WP08-11).
        for (var bucket = 0; bucket < manifest.VirtualPartitionCount; bucket++)
        {
            if (!manifest.BucketToShardMap.TryGetValue(bucket, out var shard) || !shard.IsValid)
            {
                throw new ArgumentException(
                    $"RoutingManifest v{manifest.RouteVersion} is missing a valid shard mapping for virtual bucket {bucket}.",
                    nameof(manifest));
            }
        }

        // Verify every hot-source split bucket index lies strictly within [0, VirtualPartitionCount) (WP08-11).
        foreach (var (sourceKey, splitBuckets) in manifest.HotSourceSplitMap)
        {
            if (splitBuckets is null)
            {
                throw new ArgumentException(
                    $"RoutingManifest v{manifest.RouteVersion} has a null bucket list for hot source '{sourceKey}'.",
                    nameof(manifest));
            }

            foreach (var bucket in splitBuckets)
            {
                if (bucket < 0 || bucket >= manifest.VirtualPartitionCount)
                {
                    throw new ArgumentException(
                        $"RoutingManifest v{manifest.RouteVersion} hot source '{sourceKey}' references out-of-range bucket {bucket} (VirtualPartitionCount={manifest.VirtualPartitionCount}).",
                        nameof(manifest));
                }
            }
        }
    }
}
