using System.Text;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Drain;
using Crawler.Cluster.Grpc;
using Crawler.Cluster.Grpc.V1;
using Crawler.Cluster.Placement;
using Crawler.Cluster.Routing;
using Crawler.Cluster.Scaling;
using Crawler.Cluster.Storage;
using Crawler.Hosting.Composition;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class ClusterAndRoutingTests
{
    [Theory]
    [InlineData(1024)]
    [InlineData(4096)]
    public void VersionedShardRouter_DeterministicRouting_AndAffinityOverride(int virtualPartitionCount)
    {
        var shards = new[]
        {
            new ShardDescriptor(new ShardId("shard-a"), 1.0, ShardStatus.Active, "cg-a"),
            new ShardDescriptor(new ShardId("shard-b"), 1.0, ShardStatus.Active, "cg-b"),
            new ShardDescriptor(new ShardId("shard-c"), 1.0, ShardStatus.Active, "cg-c"),
        };

        var manifest1 = VersionedShardRouter.BuildManifest(1, virtualPartitionCount, shards);
        var manifest2 = VersionedShardRouter.BuildManifest(1, virtualPartitionCount, shards);
        var router1 = new VersionedShardRouter(manifest1);
        var router2 = new VersionedShardRouter(manifest2);

        var tenant = new TenantId("tenant-router");
        var seenPartitions = new HashSet<int>();
        for (var i = 0; i < 500; i++)
        {
            var key = Encoding.UTF8.GetBytes($"https://shop.example/sku/{i}");
            var p1 = router1.ResolvePartition(tenant, "shop", key);
            var p2 = router2.ResolvePartition(tenant, "shop", key);
            Assert.Equal(p1, p2);
            Assert.InRange(p1.Value, 0, virtualPartitionCount - 1);
            Assert.Equal(router1.ResolveShard(p1), router2.ResolveShard(p2));
            seenPartitions.Add(p1.Value);
        }

        Assert.True(seenPartitions.Count > 250, $"Expected broad distribution across {virtualPartitionCount} buckets, got {seenPartitions.Count}.");

        // Explicit session/cursor affinity override pins distinct keys to the exact same virtual partition (§12.3.1).
        var aff1 = router1.ResolvePartition(tenant, "shop", "page-1"u8, affinityKey: "session:user-42");
        var aff2 = router1.ResolvePartition(tenant, "shop", "page-999"u8, affinityKey: "session:user-42");
        var aff3 = router1.ResolvePartition(tenant, "shop", "cursor-xyz"u8, affinityKey: "session:user-42");
        Assert.Equal(aff1, aff2);
        Assert.Equal(aff2, aff3);
    }

    [Fact]
    public void VersionedShardRouter_WeightedRendezvous_ProportionalWeights_MinimalRemapping_AndDualReadMigration()
    {
        var shardsV1 = new[]
        {
            new ShardDescriptor(new ShardId("shard-1"), 1.0, ShardStatus.Active, "cg-1"),
            new ShardDescriptor(new ShardId("shard-2"), 3.0, ShardStatus.Active, "cg-2"),
            new ShardDescriptor(new ShardId("shard-3"), 1.0, ShardStatus.Active, "cg-3"),
        };
        var manifestV1 = VersionedShardRouter.BuildManifest(1, 1024, shardsV1);

        // Weighted distribution: weights 1:3:1 -> shard-2 should hold ~60% of 1024 buckets (~614).
        var shard2Count = manifestV1.BucketToShardMap.Values.Count(static s => s.Value == "shard-2");
        Assert.InRange(shard2Count, 540, 690);

        // Add shard-4 (weight 1.0, total weight 6.0): Rendezvous Hashing moves ONLY buckets into shard-4 (~1/6 = ~171 buckets).
        var shardsV2 = new[]
        {
            new ShardDescriptor(new ShardId("shard-1"), 1.0, ShardStatus.Active, "cg-1"),
            new ShardDescriptor(new ShardId("shard-2"), 3.0, ShardStatus.Active, "cg-2"),
            new ShardDescriptor(new ShardId("shard-3"), 1.0, ShardStatus.Active, "cg-3"),
            new ShardDescriptor(new ShardId("shard-4"), 1.0, ShardStatus.Active, "cg-4"),
        };
        var manifestV2 = VersionedShardRouter.BuildManifest(2, 1024, shardsV2);

        var movedCount = 0;
        var movedToNonNewShard = 0;
        PartitionId? movedSample = null;
        PartitionId? unchangedSample = null;

        for (var b = 0; b < 1024; b++)
        {
            var oldShard = manifestV1.BucketToShardMap[b];
            var newShard = manifestV2.BucketToShardMap[b];
            if (oldShard != newShard)
            {
                movedCount++;
                movedSample ??= new PartitionId(b);
                if (newShard.Value != "shard-4")
                {
                    movedToNonNewShard++;
                }
            }
            else
            {
                unchangedSample ??= new PartitionId(b);
            }
        }

        // Exact Rendezvous invariant: ZERO buckets swap between pre-existing shards when adding a new shard!
        Assert.Equal(0, movedToNonNewShard);
        Assert.InRange(movedCount, 100, 260);

        // Dual-read migration resolution: moved bucket returns [newShard, oldShard]; unchanged returns [currentShard].
        var movedShards = VersionedShardRouter.ResolveShardsForMigration(manifestV1, manifestV2, movedSample!.Value);
        Assert.Equal(2, movedShards.Count);
        Assert.Equal("shard-4", movedShards[0].Value);
        Assert.Equal(manifestV1.BucketToShardMap[movedSample.Value.Value], movedShards[1]);

        var unchangedShards = VersionedShardRouter.ResolveShardsForMigration(manifestV1, manifestV2, unchangedSample!.Value);
        Assert.Single(unchangedShards);
        Assert.Equal(manifestV2.BucketToShardMap[unchangedSample.Value.Value], unchangedShards[0]);

        // Draining shard-4 moves ONLY shard-4's buckets back!
        var shardsV3 = new[]
        {
            new ShardDescriptor(new ShardId("shard-1"), 1.0, ShardStatus.Active, "cg-1"),
            new ShardDescriptor(new ShardId("shard-2"), 3.0, ShardStatus.Active, "cg-2"),
            new ShardDescriptor(new ShardId("shard-3"), 1.0, ShardStatus.Active, "cg-3"),
            new ShardDescriptor(new ShardId("shard-4"), 1.0, ShardStatus.Draining, "cg-4"),
        };
        var manifestV3 = VersionedShardRouter.BuildManifest(3, 1024, shardsV3);
        Assert.DoesNotContain(manifestV3.BucketToShardMap.Values, static s => s.Value == "shard-4");
        for (var b = 0; b < 1024; b++)
        {
            Assert.Equal(manifestV1.BucketToShardMap[b], manifestV3.BucketToShardMap[b]);
        }
    }

    [Fact]
    public void VersionedShardRouter_90PercentHotSourceSplit_SpreadsAcrossBucketsAndShards_PreservingExactDedupOwnership()
    {
        var shards = new[]
        {
            new ShardDescriptor(new ShardId("shard-0"), 1.0, ShardStatus.Active, "cg-0"),
            new ShardDescriptor(new ShardId("shard-1"), 1.0, ShardStatus.Active, "cg-1"),
            new ShardDescriptor(new ShardId("shard-2"), 1.0, ShardStatus.Active, "cg-2"),
            new ShardDescriptor(new ShardId("shard-3"), 1.0, ShardStatus.Active, "cg-3"),
        };

        var manifest = VersionedShardRouter.BuildManifest(
            routeVersion: 1,
            virtualPartitionCount: 1024,
            shards: shards,
            hotSourceSplitCounts: new Dictionary<string, int>(StringComparer.Ordinal)
            {
                ["hot-mall"] = 16,
            });
        var router = new VersionedShardRouter(manifest);
        var tenant = new TenantId("tenant-hot");

        var hotBucketCounts = new Dictionary<int, int>();
        var hotShardCounts = new Dictionary<string, int>(StringComparer.Ordinal);

        // 900 hot-source tasks (90%) + 100 cold-source tasks (10%).
        for (var i = 0; i < 900; i++)
        {
            var key = Encoding.UTF8.GetBytes($"hot-item-{i}");
            var part = router.ResolvePartition(tenant, "hot-mall", key);
            // Same canonical key MUST deterministically map to the exact same bucket every time.
            Assert.Equal(part, router.ResolvePartition(tenant, "hot-mall", key));
            Assert.Contains(part.Value, manifest.HotSourceSplitMap["hot-mall"]);

            hotBucketCounts[part.Value] = hotBucketCounts.GetValueOrDefault(part.Value) + 1;
            var shard = router.ResolveShard(part);
            hotShardCounts[shard.Value] = hotShardCounts.GetValueOrDefault(shard.Value) + 1;
        }

        // All 16 split buckets and all 4 shards receive hot traffic without hot-spotting onto 1 bucket.
        Assert.Equal(16, hotBucketCounts.Count);
        Assert.Equal(4, hotShardCounts.Count);
        Assert.All(hotBucketCounts.Values, count => Assert.InRange(count, 25, 95));
        Assert.All(hotShardCounts.Values, count => Assert.InRange(count, 160, 290));
    }

    [Fact]
    public async Task NodePlacementEngine_FilterRejectsInvalid_ScorePrefersZoneAndLowFailure_AndConcurrentReservePreventsOverAllocation()
    {
        var clock = new FakeClock(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var store = new InMemoryClusterStateStore(clock);
        var requiredPkg = new PackageVersionKey("pkg-shop", "2.1.0", "sha256:shop-v210");
        var wrongPkg = new PackageVersionKey("pkg-shop", "2.0.0", "sha256:shop-v200");

        var now = clock.GetUtcNow();
        var healthyCap = new WorkerCapacitySnapshot(8, 16, 4, 2, 4L * 1024 * 1024 * 1024, 20L * 1024 * 1024 * 1024, 200_000_000, 1, 0.01, now);
        var highFailCap = healthyCap with { FailureRate = 0.45 };
        var lowMemCap = healthyCap with { MemoryAvailableBytes = 64 * 1024 * 1024 };
        var staleCap = healthyCap with { TelemetryObservedAtUtc = now - TimeSpan.FromMinutes(2) };

        // Register diverse workers testing EVERY Filter and Score dimension.
        await store.RegisterWorkerNodeAsync(MakeWorker("w-zone-a-best", 1, WorkerState.Active, "zone-a", "api", ["http", "json"], [requiredPkg], healthyCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-zone-b-good", 1, WorkerState.Active, "zone-b", "api", ["http", "json"], [requiredPkg], healthyCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-zone-a-flaky", 1, WorkerState.Active, "zone-a", "api", ["http", "json"], [requiredPkg], highFailCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-draining", 1, WorkerState.Draining, "zone-a", "api", ["http", "json"], [requiredPkg], healthyCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-expired", 1, WorkerState.Expired, "zone-a", "api", ["http", "json"], [requiredPkg], healthyCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-wrong-plugin", 1, WorkerState.Active, "zone-a", "api", ["http", "json"], [wrongPkg], healthyCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-low-mem", 1, WorkerState.Active, "zone-a", "api", ["http", "json"], [requiredPkg], lowMemCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-stale-telemetry", 1, WorkerState.Active, "zone-a", "api", ["http", "json"], [requiredPkg], staleCap, now - TimeSpan.FromMinutes(2)));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-wrong-pool", 1, WorkerState.Active, "zone-a", "asset", ["http", "json"], [requiredPkg], healthyCap, now));
        await store.RegisterWorkerNodeAsync(MakeWorker("w-missing-cap", 1, WorkerState.Active, "zone-a", "api", ["http"], [requiredPkg], healthyCap, now));

        var engine = new NodePlacementEngine(store, new NodePlacementOptions { StaleTelemetryThreshold = TimeSpan.FromSeconds(30) }, clock);

        var request = new PlacementRequest(
            RequestId: "req-filter-score-1",
            PoolId: "api",
            RequiredCapabilities: ["http", "json"],
            RequiredPluginVersion: requiredPkg,
            PreferredZone: "zone-a",
            PreferredAffinityKey: null,
            MinMemoryBytes: 512L * 1024 * 1024,
            MinDiskBytes: 1024L * 1024 * 1024,
            MinBandwidthBytesPerSec: 10_000_000,
            RequiredCpuSlots: 1,
            RequiredHttpSlots: 2,
            RequiredAssetSlots: 0,
            RequiredBrowserSlots: 0,
            ReservationTtl: TimeSpan.FromSeconds(30),
            RequiredProtocolVersion: "v1");

        var allWorkers = await store.ListWorkerNodesAsync();
        var eligible = engine.FilterCandidates(allWorkers, request, now);
        Assert.Equal(3, eligible.Count);
        Assert.Contains(eligible, static w => w.Registration.WorkerId.Value == "w-zone-a-best");
        Assert.Contains(eligible, static w => w.Registration.WorkerId.Value == "w-zone-b-good");
        Assert.Contains(eligible, static w => w.Registration.WorkerId.Value == "w-zone-a-flaky");

        // Score MUST rank preferred-zone healthy worker #1, ahead of non-preferred zone and high-failure worker!
        var scored = engine.ScoreCandidates(eligible, request);
        Assert.Equal("w-zone-a-best", scored[0].Worker.Registration.WorkerId.Value);
        Assert.True(scored[0].Score > scored[1].Score);

        // Concurrent Reserve -> Bind over-allocation protection:
        // Dedicated pool with 1 worker holding EXACTLY 2 GiB memory / 2 HTTP slots; 10 concurrent Coordinators ask for 1 GiB / 1 HTTP slot each!
        var tightCap = new WorkerCapacitySnapshot(4, 2, 0, 0, 2L * 1024 * 1024 * 1024, 10L * 1024 * 1024 * 1024, 100_000_000, 0, 0.0, now);
        await store.RegisterWorkerNodeAsync(MakeWorker("w-tight-1", 1, WorkerState.Active, "zone-c", "tight-pool", ["http"], [requiredPkg], tightCap, now));

        var concurrentTasks = Enumerable.Range(1, 10)
            .Select(i => Task.Run(async () =>
            {
                var req = request with
                {
                    RequestId = $"tight-req-{i}",
                    PoolId = "tight-pool",
                    RequiredCapabilities = ["http"],
                    MinMemoryBytes = 1024L * 1024 * 1024,
                    MinDiskBytes = 0,
                    MinBandwidthBytesPerSec = 0,
                    RequiredCpuSlots = 1,
                    RequiredHttpSlots = 1,
                };
                return await engine.PlaceAndBindAsync(req, new PolicyRevision(1));
            }))
            .ToArray();

        var results = await Task.WhenAll(concurrentTasks);
        var placed = results.Where(static r => r.Placed).ToArray();
        Assert.Equal(2, placed.Length);
        Assert.All(placed, static p =>
        {
            Assert.NotNull(p.Reservation);
            Assert.True(p.Reservation!.Bound);
            Assert.Equal("w-tight-1", p.Reservation.WorkerId.Value);
        });
        Assert.Equal(8, results.Count(static r => !r.Placed));

        // Add a second tight worker -> next placement cleanly falls through from exhausted w-tight-1 to w-tight-2!
        await store.RegisterWorkerNodeAsync(MakeWorker("w-tight-2", 1, WorkerState.Active, "zone-c", "tight-pool", ["http"], [requiredPkg], tightCap, now));
        var spillover = await engine.PlaceAndBindAsync(
            request with
            {
                RequestId = "tight-req-spillover",
                PoolId = "tight-pool",
                RequiredCapabilities = ["http"],
                MinMemoryBytes = 1024L * 1024 * 1024,
                MinDiskBytes = 0,
                MinBandwidthBytesPerSec = 0,
                RequiredCpuSlots = 1,
                RequiredHttpSlots = 1,
            },
            new PolicyRevision(1));
        Assert.True(spillover.Placed);
        Assert.Equal("w-tight-2", spillover.Reservation!.WorkerId.Value);
    }

    [Fact]
    public void ElasticScalingCalculator_ExactSpecFormula_BottleneckAttribution_Hysteresis_AndCooldown()
    {
        var calc = new ElasticScalingCalculator();
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);

        // 1. Exact §12.4 formula: ceil((6000 / 60 + 50) / 25) = ceil(150 / 25) = 6; ceil((6060 / 60 + 50) / 25) = ceil(151 / 25) = 7.
        var baseInput = new ElasticScaleInput(
            PoolId: "api-pool",
            CurrentWorkers: 2,
            ReadyCost: 6060,
            TargetClearSeconds: 60,
            ArrivalCostPerSec: 50,
            SustainableCostPerWorkerSec: 25,
            SourceQuotaCeiling: 20,
            DbCommitCeiling: 20,
            ObjectStoreCeiling: 20,
            GlobalMaxWorkers: 20,
            MinWorkers: 1,
            MaxScaleStep: 3,
            ScaleUpHysteresisRatio: 0.20,
            ScaleDownHysteresisRatio: 0.25,
            CooldownWindow: TimeSpan.FromSeconds(60),
            LastScaleActionAtUtc: now - TimeSpan.FromMinutes(5),
            NowUtc: now);

        var scaleUp = calc.Evaluate(baseInput);
        Assert.Equal(7, scaleUp.UnconstrainedNeeded);
        Assert.Equal(5, scaleUp.DesiredWorkers); // 2 + MaxScaleStep(3) = 5
        Assert.Equal("worker_capacity", scaleUp.LimitingBottleneck);
        Assert.Equal(ElasticScaleAction.ScaleUp, scaleUp.Action);

        // 2. Bottleneck ceiling attribution: source_quota, db_commit, object_store, global_max_workers.
        var srcCap = calc.Evaluate(baseInput with { SourceQuotaCeiling = 4 });
        Assert.Equal(4, srcCap.DesiredWorkers);
        Assert.Equal("source_quota", srcCap.LimitingBottleneck);

        var dbCap = calc.Evaluate(baseInput with { DbCommitCeiling = 3 });
        Assert.Equal(3, dbCap.DesiredWorkers);
        Assert.Equal("db_commit", dbCap.LimitingBottleneck);

        var s3Cap = calc.Evaluate(baseInput with { ObjectStoreCeiling = 4, SourceQuotaCeiling = 10, DbCommitCeiling = 10 });
        Assert.Equal(4, s3Cap.DesiredWorkers);
        Assert.Equal("object_store", s3Cap.LimitingBottleneck);

        var globalCap = calc.Evaluate(baseInput with { GlobalMaxWorkers = 4, SourceQuotaCeiling = 10, DbCommitCeiling = 10, ObjectStoreCeiling = 10 });
        Assert.Equal(4, globalCap.DesiredWorkers);
        Assert.Equal("global_max_workers", globalCap.LimitingBottleneck);

        // 3. Hysteresis deadband holds minor jitter (current=10, needed=11 -> +10% < 20% deadband -> Hold; needed=9 -> -10% < 25% -> Hold).
        var holdUpNoise = calc.Evaluate(baseInput with
        {
            CurrentWorkers = 10,
            ReadyCost = 0,
            ArrivalCostPerSec = 275, // ceil(275/25) = 11
        });
        Assert.Equal(ElasticScaleAction.Hold, holdUpNoise.Action);
        Assert.Equal(10, holdUpNoise.DesiredWorkers);
        Assert.Equal("within_scale_up_hysteresis", holdUpNoise.Reason);

        var holdDownNoise = calc.Evaluate(baseInput with
        {
            CurrentWorkers = 10,
            ReadyCost = 0,
            ArrivalCostPerSec = 225, // ceil(225/25) = 9
        });
        Assert.Equal(ElasticScaleAction.Hold, holdDownNoise.Action);
        Assert.Equal(10, holdDownNoise.DesiredWorkers);
        Assert.Equal("within_scale_down_hysteresis", holdDownNoise.Reason);

        // 4. Cooldown guard holds even large demand spike until CooldownWindow expires!
        var cooldownHold = calc.Evaluate(baseInput with
        {
            LastScaleActionAtUtc = now - TimeSpan.FromSeconds(15),
        });
        Assert.Equal(ElasticScaleAction.Hold, cooldownHold.Action);
        Assert.Equal(2, cooldownHold.DesiredWorkers);
        Assert.Equal("cooldown_active", cooldownHold.Reason);

        // 5. ScaleDown beyond hysteresis clamped by MaxScaleStep and MinWorkers.
        var scaleDown = calc.Evaluate(baseInput with
        {
            CurrentWorkers = 10,
            ReadyCost = 0,
            ArrivalCostPerSec = 25, // needed=1
            MinWorkers = 2,
            MaxScaleStep = 3,
        });
        Assert.Equal(ElasticScaleAction.ScaleDown, scaleDown.Action);
        Assert.Equal(7, scaleDown.DesiredWorkers); // 10 - 3 = 7
    }

    [Fact]
    public void ElasticScalingCalculator_OverflowInfinityAndStepClampingSafety_WP08_10()
    {
        var calc = new ElasticScalingCalculator();
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);

        var extreme = new ElasticScaleInput(
            PoolId: "extreme-pool",
            CurrentWorkers: 5,
            ReadyCost: 1e12,
            TargetClearSeconds: 1.0,
            ArrivalCostPerSec: 1e10,
            SustainableCostPerWorkerSec: 0.001,
            SourceQuotaCeiling: 500,
            DbCommitCeiling: 500,
            ObjectStoreCeiling: 500,
            GlobalMaxWorkers: 100,
            MinWorkers: 1,
            MaxScaleStep: 20,
            ScaleUpHysteresisRatio: 0.1,
            ScaleDownHysteresisRatio: 0.1,
            CooldownWindow: TimeSpan.Zero,
            LastScaleActionAtUtc: null,
            NowUtc: now);

        // Extreme load MUST clamp to int.MaxValue and scale UP (never signed-overflow to int.MinValue -> MinWorkers!).
        var decision = calc.Evaluate(extreme);
        Assert.Equal(int.MaxValue, decision.UnconstrainedNeeded);
        Assert.Equal(ElasticScaleAction.ScaleUp, decision.Action);
        Assert.Equal(25, decision.DesiredWorkers); // 5 + MaxScaleStep(20)
        Assert.Equal("global_max_workers", decision.LimitingBottleneck);

        // Large step near int.MaxValue must NOT overflow CurrentWorkers + MaxScaleStep!
        var nearMaxStep = calc.Evaluate(extreme with
        {
            CurrentWorkers = int.MaxValue - 2,
            SourceQuotaCeiling = int.MaxValue,
            DbCommitCeiling = int.MaxValue,
            ObjectStoreCeiling = int.MaxValue,
            GlobalMaxWorkers = int.MaxValue,
            MaxScaleStep = 10,
            ScaleUpHysteresisRatio = 0.0,
        });
        Assert.Equal(ElasticScaleAction.ScaleUp, nearMaxStep.Action);
        Assert.Equal(int.MaxValue, nearMaxStep.DesiredWorkers);

        // Infinite hysteresis ratios MUST be rejected!
        Assert.Throws<ArgumentOutOfRangeException>(() => calc.Evaluate(extreme with { ScaleUpHysteresisRatio = double.PositiveInfinity }));
        Assert.Throws<ArgumentOutOfRangeException>(() => calc.Evaluate(extreme with { ScaleDownHysteresisRatio = double.PositiveInfinity }));
    }

    [Fact]
    public async Task VersionedShardRouter_OpenInterval53BitRendezvous_ConcurrentCasUpdate_AndStrictValidation_WP08_11()
    {
        // 1. Exact 53-bit open-interval mapping strictly in (0, 1) for ALL ulong boundary values (never 0.0 or 1.0!).
        foreach (var edge in new[] { 0UL, 1UL, (1UL << 11) - 1, ulong.MaxValue - 1, ulong.MaxValue })
        {
            var u = VersionedShardRouter.MapUInt64ToOpenUnitInterval(edge);
            Assert.True(u > 0.0 && u < 1.0, $"Expected 0 < u < 1 for u64={edge}, got {u:R}.");
            var score = -1.0 / Math.Log(u);
            Assert.True(double.IsFinite(score) && score > 0.0, $"Expected finite positive score for u64={edge}, got {score:R}.");
        }

        // 2. Concurrent UpdateManifest CAS loop never regresses RouteVersion!
        var shards = new[] { new ShardDescriptor(new ShardId("shard-0"), 1.0, ShardStatus.Active, "cg-0") };
        var router = new VersionedShardRouter(VersionedShardRouter.BuildManifest(1, 16, shards));
        var manifests = Enumerable.Range(2, 64)
            .Select(v => VersionedShardRouter.BuildManifest(v, 16, shards))
            .ToArray();

        var updateTasks = manifests
            .OrderByDescending(static m => m.RouteVersion)
            .Select(m => Task.Run(() =>
            {
                try
                {
                    router.UpdateManifest(m);
                }
                catch (InvalidOperationException)
                {
                    // Expected when a higher version won the CAS first.
                }
            }))
            .ToArray();
        await Task.WhenAll(updateTasks);
        Assert.Equal(65L, router.RouteVersion);

        // 3. ValidateManifest rejects missing contiguous bucket, invalid ShardId, and out-of-range hot-source bucket!
        var missingBucket = new RoutingManifest(
            1,
            4,
            shards,
            new Dictionary<int, ShardId> { [0] = new("shard-0"), [1] = new("shard-0"), [2] = new("shard-0"), [99] = new("shard-0") },
            new Dictionary<string, IReadOnlyList<int>>(),
            DateTimeOffset.UtcNow);
        Assert.Throws<ArgumentException>(() => new VersionedShardRouter(missingBucket));

        var invalidShard = new RoutingManifest(
            1,
            2,
            shards,
            new Dictionary<int, ShardId> { [0] = new("shard-0"), [1] = default },
            new Dictionary<string, IReadOnlyList<int>>(),
            DateTimeOffset.UtcNow);
        Assert.Throws<ArgumentException>(() => new VersionedShardRouter(invalidShard));

        var badHotSplit = new RoutingManifest(
            1,
            4,
            shards,
            new Dictionary<int, ShardId> { [0] = new("shard-0"), [1] = new("shard-0"), [2] = new("shard-0"), [3] = new("shard-0") },
            new Dictionary<string, IReadOnlyList<int>> { ["hot"] = [0, 4] },
            DateTimeOffset.UtcNow);
        Assert.Throws<ArgumentException>(() => new VersionedShardRouter(badHotSplit));
    }

    [Fact]
    public async Task ClusterNodeRpcHandler_DrainingPreservation_ZeroCreditBackpressure_JoiningDrain_AndCommitBatchValidation_WP08_03_07_13()
    {
        var clock = new FakeClock(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var cluster = new InMemoryClusterStateStore(clock);
        var frontier = new UnitFakeFrontierStore(clock);
        var handler = new ClusterNodeRpcHandler(cluster, frontier, timeProvider: clock);

        var wJoin = new WorkerId("w-join-1");
        var wActive = new WorkerId("w-active-1");
        var wOther = new WorkerId("w-other-1");
        var now = clock.GetUtcNow();
        var cap = new WorkerCapacitySnapshot(4, 4, 0, 0, 1024, 1024, 1024, 0, 0.0, now);

        await cluster.RegisterWorkerNodeAsync(MakeWorker(wJoin.Value, 1, WorkerState.Joining, "az-1", "default", ["http"], [], cap, now));
        await cluster.RegisterWorkerNodeAsync(MakeWorker(wActive.Value, 1, WorkerState.Active, "az-1", "default", ["http"], [], cap, now));
        await cluster.RegisterWorkerNodeAsync(MakeWorker(wOther.Value, 1, WorkerState.Active, "az-1", "default", ["http"], [], cap, now));

        // WP08-13: ReleaseOrDrain allows Joining -> Draining and persists valid CheckpointJson!
        var joinDrain = await handler.ReleaseOrDrainAsync(new ReleaseOrDrainRequest
        {
            WorkerId = wJoin.Value,
            WorkerIncarnation = 1,
            InitiateDrain = true,
            CheckpointJson = """{"offset":42}""",
        });
        Assert.True(joinDrain.Accepted);
        Assert.Equal((int)WorkerState.Draining, joinDrain.WorkerState);
        Assert.Equal("""{"offset":42}""", joinDrain.CheckpointJson);
        var persistedJoin = await cluster.GetWorkerNodeAsync(wJoin);
        Assert.Equal(WorkerState.Draining, persistedJoin!.Registration.State);
        Assert.Equal("""{"offset":42}""", persistedJoin.Labels["drain_checkpoint"]);

        // Invalid checkpoint JSON rejected with InvalidArgument!
        var badCpEx = await Assert.ThrowsAsync<RpcException>(() => handler.ReleaseOrDrainAsync(new ReleaseOrDrainRequest
        {
            WorkerId = wActive.Value,
            WorkerIncarnation = 1,
            InitiateDrain = false,
            CheckpointJson = "{not-valid-json",
        }).AsTask());
        Assert.Equal(StatusCode.InvalidArgument, badCpEx.StatusCode);

        // WP08-03: Routine Active heartbeat against a Draining worker atomically preserves Draining & sets DrainRequested=true!
        await cluster.TransitionWorkerStateAsync(wActive, 1, WorkerState.Draining);
        var hb = await handler.HeartbeatAsync(new HeartbeatRequest
        {
            WorkerId = wActive.Value,
            Incarnation = 1,
            TelemetrySequence = 2,
            State = (int)WorkerState.Active,
        });
        Assert.True(hb.Accepted);
        Assert.True(hb.DrainRequested);
        Assert.Equal(WorkerState.Draining, (await cluster.GetWorkerNodeAsync(wActive))!.Registration.State);

        // Restore wActive to Active to test WP08-13 credits=0 vs omitted credits and WP08-07 CommitBatch fences!
        await cluster.TransitionWorkerStateAsync(wActive, 1, WorkerState.Active);
        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            new TenantId("t-rpc"),
            new SolutionId("s-rpc"),
            new SpiderId("sp-rpc"),
            new PackageVersionKey("pkg", "1.0.0", "sha256:p"),
            "idem-rpc-unit"));
        await frontier.SubmitAsync(run.RunId, new PartitionId(0),
        [
            new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.1", inputPayloadUtf8: "a"u8.ToArray())),
            new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.2", inputPayloadUtf8: "b"u8.ToArray())),
        ]);

        // WP08-13: Explicit credits=0 MUST return 0 tasks even though 2 ready tasks exist!
        var zeroCreditPull = await handler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = 0,
            WorkerId = wActive.Value,
            WorkerIncarnation = 1,
            Credits = 0,
            MaxBatch = 10,
            LeaseDurationMs = 30_000,
        });
        Assert.Empty(zeroCreditPull.Tasks);

        // Omitted credits defers to MaxBatch and returns both tasks!
        var omittedCreditPull = await handler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = 0,
            WorkerId = wActive.Value,
            WorkerIncarnation = 1,
            MaxBatch = 10,
            LeaseDurationMs = 30_000,
        });
        Assert.Equal(2, omittedCreditPull.Tasks.Count);
        var t0 = omittedCreditPull.Tasks[0];

        // WP08-07: Missing worker_id / incarnation=0 -> InvalidArgument!
        var missingWorkerEx = await Assert.ThrowsAsync<RpcException>(() => handler.CommitBatchAsync(new CommitBatchGrpcRequest
        {
            RunId = run.RunId.Value,
            PartitionId = 0,
            ExpectedRunRevision = run.Revision.Value,
            WorkerId = "",
            WorkerIncarnation = 0,
        }).AsTask());
        Assert.Equal(StatusCode.InvalidArgument, missingWorkerEx.StatusCode);

        // WP08-07: Unregistered worker -> FencedRejected!
        var unregReq = new CommitBatchGrpcRequest
        {
            RunId = run.RunId.Value,
            PartitionId = 0,
            ExpectedRunRevision = run.Revision.Value,
            WorkerId = "w-ghost",
            WorkerIncarnation = 1,
        };
        unregReq.Items.Add(new CommitBatchItemProto
        {
            TaskId = t0.TaskId,
            LeaseEpoch = t0.LeaseEpoch,
            IdempotencyKey = "idem-ghost",
            OutcomeKind = (int)TaskOutcomeKind.Succeeded,
        });
        var unregResp = await handler.CommitBatchAsync(unregReq);
        Assert.Single(unregResp.Results);
        Assert.Equal((int)CommitItemStatus.FencedRejected, unregResp.Results[0].Status);

        // WP08-07: Impersonated protoItem.WorkerId != callerWorkerId -> PermissionDenied!
        var impersonateReq = new CommitBatchGrpcRequest
        {
            RunId = run.RunId.Value,
            PartitionId = 0,
            ExpectedRunRevision = run.Revision.Value,
            WorkerId = wOther.Value,
            WorkerIncarnation = 1,
        };
        impersonateReq.Items.Add(new CommitBatchItemProto
        {
            TaskId = t0.TaskId,
            LeaseEpoch = t0.LeaseEpoch,
            WorkerId = wActive.Value, // impersonating wActive!
            IdempotencyKey = "idem-impersonate",
            OutcomeKind = (int)TaskOutcomeKind.Succeeded,
        });
        var impersonateEx = await Assert.ThrowsAsync<RpcException>(() => handler.CommitBatchAsync(impersonateReq).AsTask());
        Assert.Equal(StatusCode.PermissionDenied, impersonateEx.StatusCode);

        // WP08-07: Invalid schema_version=0 -> InvalidArgument (never unhandled ArgumentException)!
        var badSchemaReq = new CommitBatchGrpcRequest
        {
            RunId = run.RunId.Value,
            PartitionId = 0,
            ExpectedRunRevision = run.Revision.Value,
            WorkerId = wActive.Value,
            WorkerIncarnation = 1,
        };
        var badItem = new CommitBatchItemProto
        {
            TaskId = t0.TaskId,
            LeaseEpoch = t0.LeaseEpoch,
            IdempotencyKey = "idem-bad-schema",
            OutcomeKind = (int)TaskOutcomeKind.Succeeded,
        };
        badItem.Results.Add(new ResultEmissionProto { ResultKey = "k", SchemaName = "S", SchemaVersion = 0 });
        badSchemaReq.Items.Add(badItem);
        var badSchemaEx = await Assert.ThrowsAsync<RpcException>(() => handler.CommitBatchAsync(badSchemaReq).AsTask());
        Assert.Equal(StatusCode.InvalidArgument, badSchemaEx.StatusCode);
    }

    [Fact]
    public async Task WorkerDrainCoordinator_NeverFabricatesOfflineWhenTransitionReturnsNull_WP08_14()
    {
        var clock = new FakeClock(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var cluster = new InMemoryClusterStateStore(clock);
        var frontier = new UnitFakeFrontierStore(clock);
        var drain = new WorkerDrainCoordinator(cluster, clock);

        var workerId = new WorkerId("w-drain-race");
        var now = clock.GetUtcNow();
        var cap = new WorkerCapacitySnapshot(2, 2, 0, 0, 1024, 1024, 1024, 0, 0.0, now);
        await cluster.RegisterWorkerNodeAsync(MakeWorker(workerId.Value, 1, WorkerState.Active, "az-1", "default", ["http"], [], cap, now));

        // Mid-drain, simulate worker restarting as incarnation 2 BEFORE DrainWorkerAsync reaches Step 4 (Offline)!
        var result = await drain.DrainWorkerAsync(
            workerId,
            incarnation: 1,
            maxDrainTimeout: TimeSpan.FromSeconds(1),
            getActiveLeasesAsync: async ct =>
            {
                await cluster.RegisterWorkerNodeAsync(
                    MakeWorker(workerId.Value, 2, WorkerState.Active, "az-1", "default", ["http"], [], cap, now),
                    ct);
                return [];
            },
            frontierStore: frontier);

        // MUST NOT fabricate WorkerState.Offline when TransitionWorkerStateAsync returned null!
        Assert.False(result.CompletedGracefully);
        Assert.Equal(WorkerState.Active, result.FinalState);
    }

    [Fact]
    public void CrossShardTransferCoordinator_ErrorSanitizerRedactsCredentialsAndBoundsLength_WP08_05()
    {
        var raw = "Failed calling https://alice:SuperSecret99@db.internal:5432/path?api_key=ak_live_12345 Authorization: Bearer eyJhbGciOi\n" +
                  new string('x', 400);
        var sanitized = CrossShardTransferCoordinator.SanitizeError(raw);

        Assert.DoesNotContain("SuperSecret99", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("ak_live_12345", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("eyJhbGciOi", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain('\n', sanitized);
        Assert.True(sanitized.Length <= 256);
    }

    [Fact]
    public async Task ReleaseOrDrainAsync_StaleExpiredRebalance_DoesNotAbortTaskLeaseRelease_WP08_R2_02()
    {
        var clock = new FakeClock(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var cluster = new InMemoryClusterStateStore(clock);
        var frontier = new UnitFakeFrontierStore(clock);
        var handler = new ClusterNodeRpcHandler(cluster, frontier, timeProvider: clock);

        var w1 = new WorkerId("w-stale-rebal-1");
        var w2 = new WorkerId("w-stale-rebal-2");
        var now = clock.GetUtcNow();
        var cap = new WorkerCapacitySnapshot(2, 2, 0, 0, 1024, 1024, 1024, 0, 0.0, now);
        await cluster.RegisterWorkerNodeAsync(MakeWorker(w1.Value, 1, WorkerState.Active, "az-1", "default", ["http"], [], cap, now));
        await cluster.RegisterWorkerNodeAsync(MakeWorker(w2.Value, 1, WorkerState.Active, "az-1", "default", ["http"], [], cap, now));

        // Acquire partition with short lease and start Draining rebalance, then advance clock past partition lease expiry!
        var p0 = new PartitionId(0);
        var lease = await cluster.TryAcquirePartitionAsync(p0, w1, TimeSpan.FromSeconds(5));
        Assert.NotNull(lease);
        await cluster.BeginGracefulRebalanceAsync("op-stale-cp", p0, w1, lease!.OwnerEpoch, w2);
        clock.Advance(TimeSpan.FromSeconds(10)); // Partition lease expired -> CheckpointRebalanceAsync will throw InvalidOperationException!

        // ReleaseOrDrainAsync with checkpoint + held task leases MUST still succeed, save worker checkpoint, and release task leases!
        var req = new ReleaseOrDrainRequest
        {
            WorkerId = w1.Value,
            WorkerIncarnation = 1,
            InitiateDrain = true,
            CheckpointJson = """{"cursor":"safe-after-expiry"}""",
        };
        req.Items.Add(new LeaseRenewalItemProto { TaskId = 101, LeaseEpoch = 1 });
        req.Items.Add(new LeaseRenewalItemProto { TaskId = 102, LeaseEpoch = 1 });

        var resp = await handler.ReleaseOrDrainAsync(req);
        Assert.True(resp.Accepted);
        Assert.Equal(2, resp.ReleasedCount);
        Assert.Equal((int)WorkerState.Draining, resp.WorkerState);
        Assert.Equal("""{"cursor":"safe-after-expiry"}""", resp.CheckpointJson);
        Assert.Equal("""{"cursor":"safe-after-expiry"}""", (await cluster.GetWorkerNodeAsync(w1))!.Labels["drain_checkpoint"]);
    }

    [Fact]
    public async Task DiWiredCheckPlugin_VerifiesRequiredCapabilitiesAgainstActiveWorkerPool_WP08_R2_03()
    {
        var clock = new FakeClock(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var cluster = new InMemoryClusterStateStore(clock);
        var frontier = new UnitFakeFrontierStore(clock);
        var pkg = new PackageVersionKey("pkg-cap-check", "1.0.0", "sha256:cap100");
        var now = clock.GetUtcNow();
        var cap = new WorkerCapacitySnapshot(2, 2, 0, 0, 1024, 1024, 1024, 0, 0.0, now);

        // Register an active worker that has "http" capability, NOT "browser".
        await cluster.RegisterWorkerNodeAsync(MakeWorker("w-http-only", 1, WorkerState.Active, "az-1", "default", ["http"], [pkg], cap, now));

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddSingleton<IClusterStateStore>(cluster);
        services.AddSingleton<IFrontierStore>(frontier);
        services.AddSingleton<IPluginRegistry>(new StubPluginRegistry(pkg, PluginVersionState.Active, now));
        services.AddCrawlerOpenControlPlane(opts => opts.EnableAuthentication = false, startBackgroundServices: false);

        await using var sp = services.BuildServiceProvider();
        var handler = sp.GetRequiredService<ClusterNodeRpcHandler>();

        // Required capability "browser" is NOT present on any active worker -> Verified=true, Compatible=false, missing_required_capabilities!
        var missingCapReq = new CheckPluginRequest
        {
            PackageId = pkg.PackageId,
            Version = pkg.Version,
            ContentHash = pkg.ContentHash,
        };
        missingCapReq.RequiredCapabilities.Add("browser");
        var missingResp = await handler.CheckPluginAsync(missingCapReq);
        Assert.True(missingResp.Verified);
        Assert.False(missingResp.Compatible);
        Assert.Equal("missing_required_capabilities", missingResp.Reason);

        // Required capability "http" IS present on active worker -> Verified=true, Compatible=true!
        var okReq = new CheckPluginRequest
        {
            PackageId = pkg.PackageId,
            Version = pkg.Version,
            ContentHash = pkg.ContentHash,
        };
        okReq.RequiredCapabilities.Add("http");
        var okResp = await handler.CheckPluginAsync(okReq);
        Assert.True(okResp.Verified);
        Assert.True(okResp.Compatible);
    }

    private static WorkerNodeDescriptor MakeWorker(
        string id,
        long incarnation,
        WorkerState state,
        string zone,
        string poolId,
        string[] capabilities,
        PackageVersionKey[] plugins,
        WorkerCapacitySnapshot cap,
        DateTimeOffset lastSeenUtc) => new(
        new WorkerRegistration(new WorkerId(id), incarnation, state, zone, capabilities, plugins, lastSeenUtc, 1),
        poolId,
        cap,
        new Dictionary<string, string>(StringComparer.Ordinal) { ["rack"] = $"rack-{zone}" },
        ["v1"]);

    private sealed class FakeClock(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class UnitFakeFrontierStore(TimeProvider clock) : IFrontierStore
    {
        private readonly List<(RunId RunId, PartitionId PartId, GlobalTaskId Id, TaskSpec Spec)> _ready = [];
        private long _nextId = 1;

        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, RunId? explicitRunId = null, bool startImmediately = true, CancellationToken ct = default)
        {
            var id = explicitRunId ?? new RunId($"run-unit-{Guid.NewGuid():N}");
            var now = clock.GetUtcNow();
            return ValueTask.FromResult(new RunRecord(
                id, request.TenantId, request.SolutionId, request.SpiderId, request.PackageVersion,
                startImmediately ? RunState.Running : RunState.Created,
                new PolicyRevision(1), now, startImmediately ? now : null, null, request.IsContinuous));
        }

        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);

        public ValueTask<RunRecord> PauseRunAsync(RunId runId, PauseMode mode, PolicyRevision expectedRevision, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<RunRecord> CancelRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<ProducerRecord> RegisterProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<ProducerRecord> SealProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitAsync(
            RunId runId, PartitionId partitionId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default)
        {
            var results = new List<TaskSubmissionResult>(items.Count);
            foreach (var item in items)
            {
                var id = new GlobalTaskId(_nextId++);
                _ready.Add((runId, partitionId, id, item.Spec));
                results.Add(new TaskSubmissionResult(id, Accepted: true, IsDuplicate: false));
            }

            return ValueTask.FromResult<IReadOnlyList<TaskSubmissionResult>>(results);
        }

        public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
            RunId runId, PartitionId partitionId, WorkerId workerId, int maxCount, TimeSpan leaseDuration, CancellationToken ct = default) =>
            ClaimBatchAsync(runId, partitionId, workerId, maxCount, leaseDuration, expectedPartitionOwnerEpoch: null, ct);

        public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(
            RunId runId, PartitionId partitionId, WorkerId workerId, int maxCount, TimeSpan leaseDuration, long? expectedPartitionOwnerEpoch, CancellationToken ct = default)
        {
            var claimed = new List<ClaimedTask>();
            for (var i = 0; i < _ready.Count && claimed.Count < maxCount;)
            {
                if (_ready[i].RunId == runId && _ready[i].PartId == partitionId)
                {
                    var item = _ready[i];
                    _ready.RemoveAt(i);
                    claimed.Add(new ClaimedTask(
                        item.Id, item.RunId, item.PartId, new AttemptEpoch(1),
                        clock.GetUtcNow() + leaseDuration, item.Spec, 1, new PolicyRevision(1)));
                }
                else
                {
                    i++;
                }
            }

            return ValueTask.FromResult<IReadOnlyList<ClaimedTask>>(claimed);
        }

        public ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(
            WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, TimeSpan leaseExtension, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<LeaseRenewalResult>>([]);

        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(CommitBatchRequest request, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<CommitItemResult>>(
                request.Items.Select(static i => new CommitItemResult(i.TaskId, true, TaskState.Succeeded, 0, 0, null, CommitItemStatus.Accepted)).ToArray());

        public ValueTask<int> ReleaseAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, CancellationToken ct = default) =>
            ValueTask.FromResult(items.Count);

        public ValueTask<int> RecoverExpiredLeasesAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) =>
            ValueTask.FromResult(0);

        public ValueTask<int> PromoteDueRetryTasksAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) =>
            ValueTask.FromResult(0);

        public ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<TaskRecord?>(null);

        public ValueTask<IReadOnlyList<TaskRecord>> QueryTasksAsync(TaskQueryFilter filter, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<TaskRecord>>([]);

        public ValueTask<IReadOnlyList<StoredResultRecord>> QueryResultsAsync(ResultQueryFilter filter, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<StoredResultRecord>>([]);

        public ValueTask<IReadOnlyList<AttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<AttemptRecord>>([]);

        public ValueTask<IReadOnlyList<StoredCheckpointRecord>> QueryCheckpointsAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<StoredCheckpointRecord>>([]);

        public ValueTask<IReadOnlyList<OutboxMessage>> QueryOutboxAsync(RunId runId, int limit = 100, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]);

        public ValueTask<ReplayTaskResult> ReplayTaskAsync(GlobalTaskId taskId, int additionalAttempts = 1, string? auditReason = null, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }

    private sealed class StubPluginRegistry(PackageVersionKey key, PluginVersionState state, DateTimeOffset now) : IPluginRegistry
    {
        private readonly PluginVersionRecord _record = new(
            key,
            state,
            new SpiderPackageManifest(
                ManifestVersion: 1,
                PackageId: key.PackageId,
                Version: key.Version,
                SdkVersion: "1.0.0",
                Runtime: "net11.0",
                EntryAssembly: "Entry.dll",
                EntryType: "Pkg.Entry",
                Spiders: [],
                Capabilities: ["http"]),
            "/tmp/pkg",
            now,
            now);

        public ValueTask<PluginVersionRecord?> GetVersionAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
            ValueTask.FromResult(versionKey == key ? _record : null);

        public ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(string? packageId = null, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<PluginVersionRecord>>(
                packageId is null || string.Equals(packageId, key.PackageId, StringComparison.Ordinal) ? [_record] : []);

        public ValueTask<PluginVersionRecord?> GetActiveVersionAsync(SpiderId spiderId, CancellationToken ct = default) =>
            ValueTask.FromResult<PluginVersionRecord?>(_record);

        public ValueTask<PluginVersionRecord> ActivateAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
            ValueTask.FromResult(_record);

        public ValueTask<PluginVersionRecord> DrainAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
            ValueTask.FromResult(_record);

        public ValueTask<PluginVersionRecord> FreezeAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
            ValueTask.FromResult(_record);

        public ValueTask<PluginUnloadResult> UnloadAsync(PackageVersionKey versionKey, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }
}
