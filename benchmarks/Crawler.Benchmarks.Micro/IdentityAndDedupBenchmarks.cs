using System.Globalization;
using BenchmarkDotNet.Attributes;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Frontier.ColdStorage;
using Crawler.Frontier.Identity;
using Crawler.Frontier.Indexing;

namespace Crawler.Benchmarks.Micro;

/// <summary>
/// Microbenchmarks for P06 (<see cref="DenseOrdinalBitmap"/> 100M bitset sizing &amp; lookup),
/// P07 (<see cref="CanonicalTaskKeyBuilder"/> &amp; steady-state <see cref="BoundedExactKeyCache"/> lookup allocation),
/// P08 (16-bit <see cref="BinaryFuseFilter"/> lookup &amp; build), and <see cref="HiLoIdAllocator"/>.
/// </summary>
[MemoryDiagnoser]
public class IdentityAndDedupBenchmarks : IDisposable
{
    public const long DenseOrdinalCount = 100_000_000L;
    private const int CacheCapacity = 65_536;
    private const int FilterKeyCount = 100_000;
    private const int BuildKeyCount = 10_000;
    private const int LookupBatch = 1024;

    private HiLoIdAllocator _idAllocator = null!;
    private TaskSpec[] _taskSpecs = null!;
    private DedupKey[] _hitKeys = null!;
    private DedupKey[] _missKeys = null!;
    private BoundedExactKeyCache _exactKeyCache = null!;
    private DenseOrdinalBitmap _denseBitmap = null!;
    private long[] _ordinalProbes = null!;
    private BinaryFuseFilter _fuseFilter16 = null!;
    private ulong[] _filterHitKeys = null!;
    private ulong[] _filterMissKeys = null!;
    private ulong[] _filterBuildKeys = null!;
    private TenantId _tenantId;
    private int _probeCursor;

    /// <summary>Gets the exact backing bitset byte length for 100,000,000 dense ordinals (P06: 12,500,000 B &lt;= 16 MiB).</summary>
    public long DenseBitmap100MByteLength => _denseBitmap.ByteLength;

    /// <summary>Gets the raw fingerprint bytes of the 100,000-key 16-bit <see cref="BinaryFuseFilter"/>.</summary>
    public long BinaryFuse100KFingerprintBytes => _fuseFilter16.FingerprintBytes;

    /// <summary>Measures empirical false-negative and false-positive counts on the 16-bit filter (P08 invariant check).</summary>
    public (int FalseNegatives, int FalsePositives, int DisjointProbeCount) VerifyBinaryFuseFilterInvariants()
    {
        var fn = 0;
        for (var i = 0; i < _filterHitKeys.Length; i++)
        {
            if (!_fuseFilter16.MightContain(_filterHitKeys[i]))
            {
                fn++;
            }
        }

        var fp = 0;
        for (var i = 0; i < _filterMissKeys.Length; i++)
        {
            if (_fuseFilter16.MightContain(_filterMissKeys[i]))
            {
                fp++;
            }
        }

        return (fn, fp, _filterMissKeys.Length);
    }

    [GlobalSetup]
    public void Setup()
    {
        _tenantId = new TenantId("bench-tenant");
        var spiderId = new SpiderId("bench.catalog");

        _idAllocator = new HiLoIdAllocator(
            new InMemoryBenchmarkIdRangeAuthority(),
            new HiLoIdAllocatorOptions
            {
                BlockSize = 65_536,
                PrefetchThresholdFraction = 0.25,
            });
        // Warm initial Hi/Lo block so steady-state allocation benchmarks measure the local lock-free fast path.
        _ = _idAllocator.NextTaskIdAsync("bench-ns").AsTask().GetAwaiter().GetResult();

        _exactKeyCache = new BoundedExactKeyCache(capacity: CacheCapacity, shardCount: 32);
        _taskSpecs = new TaskSpec[LookupBatch];
        _hitKeys = new DedupKey[LookupBatch];
        _missKeys = new DedupKey[LookupBatch];

        for (var i = 0; i < LookupBatch; i++)
        {
            var sku = string.Create(CultureInfo.InvariantCulture, $"SKU-{100000 + i:D6}");
            var req = new RequestSpec(
                method: "GET",
                uri: new Uri(string.Create(CultureInfo.InvariantCulture, $"https://catalog.example.test/api/product/{sku}?v=1&lang=en"), UriKind.Absolute),
                sourceId: "catalog-src");
            var spec = new TaskSpec(
                taskKind: TaskKind.HandlerRequest,
                spiderId: spiderId,
                spiderVersionHash: "v1-sha256-bench",
                handlerId: "ParseProductAsync",
                request: req,
                businessKey: sku,
                sourceId: "catalog-src");

            _taskSpecs[i] = spec;
            var hitKey = CanonicalTaskKeyBuilder.Default.BuildKey(_tenantId, "run-bench", spec, "scope-a");
            _hitKeys[i] = hitKey;
            _exactKeyCache.Put(hitKey, new GlobalTaskId(i + 1L));

            var missReq = new RequestSpec(
                method: "GET",
                uri: new Uri(string.Create(CultureInfo.InvariantCulture, $"https://catalog.example.test/api/product/MISS-{i:D6}?v=1"), UriKind.Absolute),
                sourceId: "catalog-src");
            var missSpec = new TaskSpec(
                taskKind: TaskKind.HandlerRequest,
                spiderId: spiderId,
                spiderVersionHash: "v1-sha256-bench",
                handlerId: "ParseProductAsync",
                request: missReq,
                businessKey: string.Create(CultureInfo.InvariantCulture, $"MISS-{i:D6}"),
                sourceId: "catalog-src");
            _missKeys[i] = CanonicalTaskKeyBuilder.Default.BuildKey(_tenantId, "run-bench", missSpec, "scope-a");
        }

        // P06: 100,000,000 dense ordinals bitmap (exact 12,500,000 B = 11.92 MiB <= 16 MiB).
        _denseBitmap = new DenseOrdinalBitmap(DenseOrdinalCount);
        _ordinalProbes = new long[LookupBatch];
        var rng = new Random(42_007);
        for (var i = 0; i < LookupBatch; i++)
        {
            var ord = rng.NextInt64(0, DenseOrdinalCount);
            _ordinalProbes[i] = ord;
            if ((i & 1) == 0)
            {
                _denseBitmap.Set(ord);
            }
        }

        // P08: 16-bit BinaryFuseFilter over 100,000 deterministic keys + 100,000 disjoint negative probes.
        _filterHitKeys = new ulong[FilterKeyCount];
        _filterMissKeys = new ulong[FilterKeyCount];
        ulong state = 0x1234_5678_9ABC_DEF0UL;
        for (var i = 0; i < FilterKeyCount; i++)
        {
            state = SplitMix64(state);
            _filterHitKeys[i] = state;
        }

        for (var i = 0; i < FilterKeyCount; i++)
        {
            state = SplitMix64(state);
            _filterMissKeys[i] = state ^ 0xA5A5_5A5A_F0F0_0F0FUL;
        }

        _fuseFilter16 = BinaryFuseFilter.Build(_filterHitKeys, bitsPerFingerprint: 16);
        _filterBuildKeys = _filterHitKeys.AsSpan(0, BuildKeyCount).ToArray();
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    [Benchmark(OperationsPerInvoke = LookupBatch)]
    public long HiLoIdAllocator_NextTaskId_1024()
    {
        long sum = 0;
        for (var i = 0; i < LookupBatch; i++)
        {
            var vt = _idAllocator.NextTaskIdAsync("bench-ns");
            var id = vt.IsCompletedSuccessfully ? vt.Result : vt.AsTask().GetAwaiter().GetResult();
            sum += id.Value;
        }

        return sum;
    }

    [Benchmark]
    public DedupKey CanonicalTaskKeyBuilder_BuildKey()
    {
        var idx = _probeCursor++ & (LookupBatch - 1);
        return CanonicalTaskKeyBuilder.Default.BuildKey(_tenantId, "run-bench", _taskSpecs[idx], "scope-a");
    }

    [Benchmark(OperationsPerInvoke = LookupBatch)]
    public long BoundedExactKeyCache_SteadyStateHit()
    {
        long sum = 0;
        var cache = _exactKeyCache;
        var keys = _hitKeys;
        for (var i = 0; i < LookupBatch; i++)
        {
            if (cache.TryGet(keys[i], out var id))
            {
                sum += id.Value;
            }
        }

        return sum;
    }

    [Benchmark(OperationsPerInvoke = LookupBatch)]
    public int BoundedExactKeyCache_SteadyStateMiss()
    {
        var hits = 0;
        var cache = _exactKeyCache;
        var keys = _missKeys;
        for (var i = 0; i < LookupBatch; i++)
        {
            if (cache.TryGet(keys[i], out _))
            {
                hits++;
            }
        }

        return hits;
    }

    [Benchmark(OperationsPerInvoke = LookupBatch)]
    public int DenseOrdinalBitmap_100M_Contains()
    {
        var found = 0;
        var bitmap = _denseBitmap;
        var probes = _ordinalProbes;
        for (var i = 0; i < LookupBatch; i++)
        {
            if (bitmap.Contains(probes[i]))
            {
                found++;
            }
        }

        return found;
    }

    [Benchmark(OperationsPerInvoke = LookupBatch)]
    public int BinaryFuseFilter16_MightContain_Hit()
    {
        var hits = 0;
        var filter = _fuseFilter16;
        var keys = _filterHitKeys;
        for (var i = 0; i < LookupBatch; i++)
        {
            if (filter.MightContain(keys[i]))
            {
                hits++;
            }
        }

        return hits;
    }

    [Benchmark(OperationsPerInvoke = LookupBatch)]
    public int BinaryFuseFilter16_MightContain_Miss()
    {
        var hits = 0;
        var filter = _fuseFilter16;
        var keys = _filterMissKeys;
        for (var i = 0; i < LookupBatch; i++)
        {
            if (filter.MightContain(keys[i]))
            {
                hits++;
            }
        }

        return hits;
    }

    [Benchmark]
    public BinaryFuseFilter BinaryFuseFilter16_Build_10K() =>
        BinaryFuseFilter.Build(_filterBuildKeys, bitsPerFingerprint: 16);

    public void Dispose()
    {
        _idAllocator?.Dispose();
        GC.SuppressFinalize(this);
    }

    private static ulong SplitMix64(ulong x)
    {
        x += 0x9E3779B97F4A7C15UL;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
        return x ^ (x >> 31);
    }

    private sealed class InMemoryBenchmarkIdRangeAuthority : IIdRangeAuthority
    {
        private long _nextId = 1;

        public ValueTask<IdRange> AllocateRangeAsync(string idNamespace, long blockSize, CancellationToken ct = default)
        {
            var end = Interlocked.Add(ref _nextId, blockSize);
            return ValueTask.FromResult(new IdRange(end - blockSize, end));
        }
    }
}
