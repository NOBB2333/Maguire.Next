using System.Collections.Concurrent;
using System.Net;
using System.Text;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Grpc;
using Crawler.Cluster.Grpc.V1;
using Crawler.Cluster.Placement;
using Crawler.Cluster.Rebalance;
using Crawler.Cluster.Routing;
using Crawler.Hosting.Api;
using Crawler.Hosting.ControlPlane;
using Crawler.Persistence.PostgreSql;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Crawler.Tests.Integration;

[Collection(PostgresIntegrationCollection.Name)]
public sealed class ClusterCoordinationIntegrationTests(PostgresContainerFixture fixture)
{
    private readonly PostgresContainerFixture _fixture = fixture;

    [Fact]
    public async Task ThreeCoordinators_16PartitionsContention_RealPostgres16_SingleOwnerMonotonicEpochAndZeroStaleRenewals()
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();

        const int basePartition = 1700;
        const int partitionCount = 16;
        var runTag = Guid.NewGuid().ToString("N")[..8];
        var coordinators = new[] { new WorkerId($"coord-1-{runTag}"), new WorkerId($"coord-2-{runTag}"), new WorkerId($"coord-3-{runTag}") };
        var leaseDuration = TimeSpan.FromMilliseconds(350);

        // Pre-seed all 16 dedicated partitions cleanly as unowned (epoch 0).
        for (var i = 0; i < partitionCount; i++)
        {
            await cluster.UpsertPartitionAsync(new PartitionLease(
                new PartitionId(basePartition + i),
                new ShardId("shard-0"),
                RouteVersion: 1,
                OwnerId: null,
                OwnerEpoch: 0,
                LeaseUntilUtc: DateTimeOffset.UnixEpoch,
                Phase: RebalancePhase.Active));
        }

        // Track observed (partition, epoch) -> owner to assert strictly 1 unique owner per (partition, epoch) and strictly monotonic epochs!
        var epochOwners = new ConcurrentDictionary<(int Partition, long Epoch), string>();
        var staleRenewalsAccepted = 0;
        var dualOwnerViolations = 0;
        var coord1Paused = 0;

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var held = new ConcurrentDictionary<string, ConcurrentDictionary<int, long>>(StringComparer.Ordinal);
        foreach (var c in coordinators)
        {
            held[c.Value] = new ConcurrentDictionary<int, long>();
        }

        var coordinatorTasks = coordinators.Select((coordId, idx) => Task.Run(async () =>
        {
            var myHeld = held[coordId.Value];
            var staleEpochSamples = new List<(int Partition, long StaleEpoch)>();

            for (var round = 0; round < 14; round++)
            {
                // Pause coord-1 mid-run so real PG clock_timestamp() expires its leases and triggers live failover!
                if (idx == 0 && round == 4)
                {
                    Interlocked.Exchange(ref coord1Paused, 1);
                    await Task.Delay(550, cts.Token);
                    Interlocked.Exchange(ref coord1Paused, 0);
                }

                for (var i = 0; i < partitionCount; i++)
                {
                    var p = basePartition + i;
                    var partId = new PartitionId(p);
                    if (myHeld.TryGetValue(p, out var myEpoch))
                    {
                        var renewed = await cluster.RenewPartitionAsync(partId, coordId, myEpoch, leaseDuration, cts.Token);
                        if (!renewed)
                        {
                            myHeld.TryRemove(p, out _);
                            staleEpochSamples.Add((p, myEpoch));
                        }
                    }
                    else
                    {
                        var acquired = await cluster.TryAcquirePartitionAsync(partId, coordId, leaseDuration, cts.Token);
                        if (acquired is not null)
                        {
                            var previousOwner = epochOwners.GetOrAdd((p, acquired.OwnerEpoch), coordId.Value);
                            if (!string.Equals(previousOwner, coordId.Value, StringComparison.Ordinal))
                            {
                                Interlocked.Increment(ref dualOwnerViolations);
                            }

                            myHeld[p] = acquired.OwnerEpoch;
                        }
                    }
                }

                // Actively verify every previously lost stale epoch is REJECTED on renewal!
                foreach (var (sp, se) in staleEpochSamples.Take(8))
                {
                    if (await cluster.RenewPartitionAsync(new PartitionId(sp), coordId, se, leaseDuration, cts.Token))
                    {
                        Interlocked.Increment(ref staleRenewalsAccepted);
                    }
                }

                await Task.Delay(80, cts.Token);
            }
        }, cts.Token)).ToArray();

        await Task.WhenAll(coordinatorTasks);

        Assert.Equal(0, dualOwnerViolations);
        Assert.Equal(0, staleRenewalsAccepted);

        var finalPartitions = (await cluster.ListPartitionsAsync())
            .Where(static p => p.PartitionId.Value is >= basePartition and < basePartition + partitionCount)
            .ToArray();
        Assert.Equal(partitionCount, finalPartitions.Length);

        // Verify all 16 partitions were acquired, epochs incremented monotonically, and failovers occurred!
        var totalTransitions = 0L;
        foreach (var p in finalPartitions)
        {
            Assert.NotNull(p.OwnerId);
            Assert.True(p.OwnerEpoch >= 1, $"Partition {p.PartitionId} expected OwnerEpoch >= 1, got {p.OwnerEpoch}.");
            totalTransitions += p.OwnerEpoch;

            // Every epoch recorded for this partition must map to exactly one owner and <= final epoch.
            var recordedEpochs = epochOwners.Keys
                .Where(k => k.Partition == p.PartitionId.Value)
                .Select(static k => k.Epoch)
                .OrderBy(static e => e)
                .ToArray();
            Assert.NotEmpty(recordedEpochs);
            Assert.True(recordedEpochs[^1] <= p.OwnerEpoch);
        }

        Assert.True(totalTransitions > partitionCount, $"Expected lease handoffs across paused coord-1 (total epochs={totalTransitions} > {partitionCount}).");
    }

    [Fact]
    public async Task FourWorkersHeterogeneousPools_90PercentHotSource_LiveGrpcNodeProtocol_AndMidRunTransfer_W15()
    {
        await using var isoDb = await IsolatedPostgresDatabase.CreateAsync(_fixture.ConnectionString, "w15grpc");
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = isoDb.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();

        const int virtualPartitions = 16;
        const string hotSource = "hot-mall";
        var shards = new[] { new ShardDescriptor(new ShardId("shard-pg-main"), 1.0, ShardStatus.Active, "pg-main") };
        var manifest = VersionedShardRouter.BuildManifest(
            routeVersion: 1,
            virtualPartitionCount: virtualPartitions,
            shards: shards,
            hotSourceSplitCounts: new Dictionary<string, int>(StringComparer.Ordinal)
            {
                [hotSource] = 8,
            });
        Assert.True(await cluster.SaveRoutingManifestAsync(manifest));
        var router = new VersionedShardRouter(manifest);

        // Boot a REAL Kestrel HTTP/2 (h2c) ASP.NET Core server hosting ClusterNodeGrpcService over PG 16!
        var cpStore = frontier.CreateControlPlaneStore();
        var cpOptions = new ControlPlaneOptions { EnableAuthentication = false };
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(k =>
        {
            k.Listen(IPAddress.Loopback, 0, lo => lo.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddGrpc();
        builder.Services.AddSingleton(cpOptions);
        builder.Services.AddSingleton<ITenantAuthenticator>(new ApiKeyTenantAuthenticator(cpOptions));
        builder.Services.AddSingleton<IControlPlaneStore>(cpStore);
        builder.Services.AddSingleton<IClusterStateStore>(cluster);
        builder.Services.AddSingleton<IFrontierStore>(frontier);
        builder.Services.AddSingleton<IShardRouter>(router);
        builder.Services.AddSingleton<ClusterNodeRpcHandler>();

        // Configure shared global single-source concurrency limit (= 3) across ALL 4 Workers via real PG 16 QuotaGrantAuthority (W15, WP08-12)!
        await using var quotaAuthority = new PostgresQuotaGrantAuthority(
            new PostgresPersistenceOptions { ConnectionString = isoDb.ConnectionString });
        await quotaAuthority.UpdatePolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source,
            hotSource,
            ResourceKind.RequestConcurrency,
            limit: 3,
            revision: new PolicyRevision(1)));

        await using var app = builder.Build();
        app.MapGrpcService<ClusterNodeGrpcService>();
        await app.StartAsync();

        var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();

        using var httpHandler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
        using var channel = GrpcChannel.ForAddress(address, new GrpcChannelOptions { HttpHandler = httpHandler });
        using var grpcClient = new ClusterNodeGrpcClient(channel, ownsChannel: false);

        var pkg = new PackageVersionKey("pkg-w15", "1.2.0", "sha256:w15-v120");
        var now = DateTimeOffset.UtcNow;

        // Register 4 Workers across 2 heterogeneous pools ("api-pool": 3 workers, "asset-pool": 1 worker) via live gRPC!
        var workerDefs = new[]
        {
            (Id: new WorkerId("w-api-1"), Pool: "api-pool", Zone: "az-a", Caps: new[] { "http", "json" }),
            (Id: new WorkerId("w-api-2"), Pool: "api-pool", Zone: "az-b", Caps: new[] { "http", "json" }),
            (Id: new WorkerId("w-api-3"), Pool: "api-pool", Zone: "az-c", Caps: new[] { "http", "json" }),
            (Id: new WorkerId("w-asset-1"), Pool: "asset-pool", Zone: "az-a", Caps: new[] { "asset", "range" }),
        };

        foreach (var w in workerDefs)
        {
            var cap = new WorkerCapacitySnapshot(
                CpuSlotsAvailable: 8,
                HttpSlotsAvailable: w.Pool == "api-pool" ? 16 : 2,
                AssetSlotsAvailable: w.Pool == "asset-pool" ? 8 : 0,
                BrowserSlotsAvailable: 0,
                MemoryAvailableBytes: 2L * 1024 * 1024 * 1024,
                DiskAvailableBytes: 20L * 1024 * 1024 * 1024,
                BandwidthAvailableBytesPerSec: 100_000_000,
                ActiveLeases: 0,
                FailureRate: 0.0,
                TelemetryObservedAtUtc: now);

            var regResp = await grpcClient.RegisterWorkerAsync(new WorkerNodeDescriptor(
                new WorkerRegistration(w.Id, 1, WorkerState.Active, w.Zone, w.Caps, [pkg], now, 1),
                w.Pool,
                cap,
                new Dictionary<string, string>(StringComparer.Ordinal) { ["pool"] = w.Pool },
                ["v1"]));
            Assert.True(regResp.Accepted, regResp.RejectionReason);
            Assert.Equal(1L, regResp.RouteVersion);

            var hbResp = await grpcClient.HeartbeatAsync(w.Id, 1, 2, WorkerState.Active, cap, progressCompleted: 0);
            Assert.True(hbResp.Accepted);
            Assert.False(hbResp.DrainRequested);
        }

        // Verify CheckPlugin RPC over live gRPC (both verified & missing plugin cases)!
        var pluginOk = await grpcClient.CheckPluginAsync(pkg, ["http"]);
        Assert.True(pluginOk.Compatible);
        Assert.True(pluginOk.Verified);
        var pluginMissing = await grpcClient.CheckPluginAsync(new PackageVersionKey("pkg-missing", "9.0.0", "sha256:none"));
        Assert.False(pluginMissing.Compatible);

        // Verify NodePlacementEngine places api vs asset requests cleanly onto their heterogeneous pools!
        var placementEngine = new NodePlacementEngine(cluster);
        var apiPlace = await placementEngine.PlaceAndBindAsync(
            new PlacementRequest("place-api", "api-pool", ["http"], pkg, "az-b", null, 1024, 0, 0, 1, 2, 0, 0, TimeSpan.FromSeconds(30)),
            new PolicyRevision(1));
        Assert.True(apiPlace.Placed);
        Assert.Equal("w-api-2", apiPlace.Reservation!.WorkerId.Value);

        var assetPlace = await placementEngine.PlaceAndBindAsync(
            new PlacementRequest("place-asset", "asset-pool", ["asset"], pkg, "az-a", null, 1024, 1024, 0, 1, 0, 2, 0, TimeSpan.FromSeconds(30)),
            new PolicyRevision(1));
        Assert.True(assetPlace.Placed);
        Assert.Equal("w-asset-1", assetPlace.Reservation!.WorkerId.Value);

        // Assign all 16 partitions across the 4 workers via TryAcquirePartitionAsync.
        var partOwners = new ConcurrentDictionary<int, (WorkerId Owner, long Epoch)>();
        for (var p = 0; p < virtualPartitions; p++)
        {
            var owner = workerDefs[p % workerDefs.Length].Id;
            var lease = await cluster.TryAcquirePartitionAsync(new PartitionId(p), owner, TimeSpan.FromSeconds(60));
            Assert.NotNull(lease);
            partOwners[p] = (owner, lease!.OwnerEpoch);
        }

        // Create Run & submit 200 tasks: 180 (90%) from hotSource + 20 (10%) across 5 cold sources, routed via VersionedShardRouter!
        var tenant = new TenantId("tenant-w15");
        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenant,
            new SolutionId("sol-w15"),
            new SpiderId("spider-w15"),
            pkg,
            $"idem-w15-{Guid.NewGuid():N}"));

        var hotBucketDistribution = new Dictionary<int, int>();
        var byPartition = new Dictionary<int, List<TaskSubmissionItem>>();
        for (var i = 1; i <= 200; i++)
        {
            var isHot = i <= 180;
            var sourceId = isHot ? hotSource : $"cold-{(i % 5) + 1}";
            var kind = (!isHot && i % 2 == 0) ? TaskKind.AssetDownload : TaskKind.Operation;
            var keyStr = $"{sourceId}:sku-{i:D4}";
            var spec = new TaskSpec(
                kind,
                operationId: kind == TaskKind.Operation ? "op.w15" : null,
                handlerId: kind == TaskKind.AssetDownload ? "HandleAssetAsync" : null,
                request: kind == TaskKind.AssetDownload
                    ? new RequestSpec("GET", new Uri($"https://cdn.example.test/{i:D4}"), sourceId)
                    : null,
                sourceId: sourceId,
                businessKey: keyStr,
                inputPayloadUtf8: Encoding.UTF8.GetBytes(keyStr));
            var dedup = CanonicalTaskKeyBuilder.Default.BuildKey(tenant, run.RunId.Value, spec);
            var part = router.ResolvePartition(tenant, sourceId, dedup.CanonicalKey.Span);

            if (isHot)
            {
                hotBucketDistribution[part.Value] = hotBucketDistribution.GetValueOrDefault(part.Value) + 1;
            }

            if (!byPartition.TryGetValue(part.Value, out var list))
            {
                list = [];
                byPartition[part.Value] = list;
            }

            list.Add(new TaskSubmissionItem(spec, dedup));
        }

        foreach (var (partIdx, items) in byPartition)
        {
            var acks = await frontier.SubmitAsync(run.RunId, new PartitionId(partIdx), items);
            Assert.All(acks, static a => Assert.True(a.Accepted));
        }

        // Verify hot-source skew across its 8 split buckets (NO single-partition bottleneck!).
        Assert.Equal(8, hotBucketDistribution.Count);
        var avgHotPerBucket = hotBucketDistribution.Values.Average();
        var maxHotBucket = hotBucketDistribution.Values.Max();
        var skewRatio = maxHotBucket / avgHotPerBucket;
        Assert.True(skewRatio < 2.2, $"Hot-source 90% partition skew ratio too high: {skewRatio:F2} (max={maxHotBucket}, avg={avgHotPerBucket:F1}).");

        // Start WatchRun server-streaming RPC concurrently to capture snapshot + progress deltas!
        var watchedEvents = new ConcurrentQueue<WatchRunEvent>();
        using var watchCts = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var watchTask = Task.Run(async () =>
        {
            try
            {
                await foreach (var evt in grpcClient.WatchRunAsync(run.RunId, cursor: 0, stopWhenTerminal: true, maxUpdates: 0, pollIntervalMs: 30, ct: watchCts.Token))
                {
                    watchedEvents.Enqueue(evt);
                }
            }
            catch (OperationCanceledException)
            {
                // Expected if cancelled on shutdown.
            }
        });

        // Pick one hot partition for mid-run LIVE graceful partition transfer + stale epoch attack!
        var transferPartId = new PartitionId(hotBucketDistribution.Keys.OrderBy(static k => k).First());
        var (origOwner, origEpoch) = partOwners[transferPartId.Value];
        var newOwner = origOwner.Value == "w-api-1" ? new WorkerId("w-api-2") : new WorkerId("w-api-1");
        var rebalanceCoordinator = new PartitionRebalanceCoordinator(cluster);

        // Claim 1 task on transferPartId BEFORE transfer so we can test RenewLeases & stale-epoch CommitBatch rejection!
        var (preTransferClaim, preErr) = await grpcClient.PullTasksAsync(
            run.RunId, transferPartId, origOwner, 1, credits: 1, maxBatch: 1, TimeSpan.FromSeconds(30), ownerEpoch: origEpoch);
        Assert.Null(preErr);
        Assert.Single(preTransferClaim);

        // Exercise RenewLeases RPC over live gRPC!
        var renewResults = await grpcClient.RenewLeasesAsync(
            origOwner,
            1,
            [new LeaseRenewalItem(preTransferClaim[0].TaskId, preTransferClaim[0].LeaseEpoch)],
            TimeSpan.FromSeconds(30));
        Assert.Single(renewResults);
        Assert.True(renewResults[0].Renewed);

        // Release that task cleanly via ReleaseOrDrain RPC so after transfer it completes cleanly without blocking,
        // AND keep a second claimed task to test stale-epoch CommitBatch rejection after transfer!
        var (staleTargetClaim, _) = await grpcClient.PullTasksAsync(
            run.RunId, transferPartId, origOwner, 1, credits: 1, maxBatch: 1, TimeSpan.FromSeconds(30), ownerEpoch: origEpoch);
        Assert.Single(staleTargetClaim);

        var relResp = await grpcClient.ReleaseOrDrainAsync(
            origOwner,
            1,
            initiateDrain: false,
            [new LeaseRenewalItem(preTransferClaim[0].TaskId, preTransferClaim[0].LeaseEpoch)]);
        Assert.True(relResp.Accepted);
        Assert.Equal(1, relResp.ReleasedCount);

        // Execute LIVE graceful partition transfer: origOwner(epoch 1) -> newOwner(epoch 2)!
        var rebalDone = await rebalanceCoordinator.ExecuteGracefulTransferAsync(
            "op-w15-live-xfer",
            transferPartId,
            origOwner,
            origEpoch,
            newOwner,
            TimeSpan.FromSeconds(60));
        Assert.Equal(RebalancePhase.Active, rebalDone.Phase);
        Assert.Equal(origEpoch + 1, rebalDone.NewEpoch);
        partOwners[transferPartId.Value] = (newOwner, rebalDone.NewEpoch);

        // Stale-epoch PullTasks AND CommitBatch from old owner over LIVE gRPC MUST BE REJECTED!
        var (stalePull, _) = await grpcClient.PullTasksAsync(
            run.RunId, transferPartId, origOwner, 1, credits: 5, maxBatch: 5, TimeSpan.FromSeconds(30), ownerEpoch: origEpoch);
        Assert.Empty(stalePull);

        var staleCommit = await grpcClient.CommitBatchAsync(
            new CommitBatchRequest(
                run.RunId,
                transferPartId,
                run.Revision,
                [new CommitBatchItem(
                    staleTargetClaim[0].TaskId,
                    staleTargetClaim[0].LeaseEpoch,
                    origOwner,
                    TaskExecutionOutcome.Succeeded(new CrawlEffects(
                        results: [new ResultEmission("stale-should-never-commit", "Bad", 1, "{}"u8.ToArray())])),
                    "idem-w15-stale")],
                PartitionOwnerEpoch: origEpoch),
            origOwner,
            1);
        Assert.Single(staleCommit);
        Assert.False(staleCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, staleCommit[0].Status);

        // Release staleTargetClaim back to Ready cleanly so newOwner executes it cleanly!
        var relStale = await grpcClient.ReleaseOrDrainAsync(
            origOwner,
            1,
            initiateDrain: false,
            [new LeaseRenewalItem(staleTargetClaim[0].TaskId, staleTargetClaim[0].LeaseEpoch)]);
        Assert.Equal(1, relStale.ReleasedCount);

        // Run all 4 Workers concurrently over live gRPC pulling & committing across their assigned partitions
        // while enforcing the shared global single-source concurrency quota (limit=3) across all 8 hot-source buckets!
        var hotInFlightNow = 0;
        var maxHotInFlight = 0;
        var hotQuotaAcquiredTotal = 0;
        var hotScopeVector = new ResourceScopeVector(tenantId: tenant, runId: run.RunId, sourceId: hotSource);

        var workerLoops = workerDefs.Select(w => Task.Run(async () =>
        {
            using var wClient = new ClusterNodeGrpcClient(channel, ownsChannel: false);
            var myPartitions = partOwners
                .Where(kv => kv.Value.Owner == w.Id)
                .Select(kv => (PartId: new PartitionId(kv.Key), Epoch: kv.Value.Epoch))
                .ToArray();

            var active = true;
            while (active)
            {
                active = false;
                foreach (var (partId, epoch) in myPartitions)
                {
                    var (batch, _) = await wClient.PullTasksAsync(
                        run.RunId, partId, w.Id, 1, credits: 16, maxBatch: 16, TimeSpan.FromSeconds(30), ownerEpoch: epoch);
                    if (batch.Count == 0)
                    {
                        continue;
                    }

                    active = true;
                    var commits = new List<CommitBatchItem>(batch.Count);
                    foreach (var task in batch)
                    {
                        QuotaGrantRecord? hotGrant = null;
                        if (string.Equals(task.Spec.SourceId, hotSource, StringComparison.Ordinal))
                        {
                            while (hotGrant is null)
                            {
                                var grant = await quotaAuthority.TryAcquireGrantAsync(
                                    new QuotaGrantRequest(
                                        w.Id,
                                        workerIncarnation: 1,
                                        ResourceKind.RequestConcurrency,
                                        scopeVector: hotScopeVector,
                                        requestedQuantity: 1,
                                        leaseDuration: TimeSpan.FromSeconds(15)));
                                if (grant.IsGranted)
                                {
                                    hotGrant = grant;
                                }
                                else
                                {
                                    await Task.Delay(5);
                                }
                            }

                            Interlocked.Increment(ref hotQuotaAcquiredTotal);
                            var cur = Interlocked.Increment(ref hotInFlightNow);
                            while (true)
                            {
                                var prev = Volatile.Read(ref maxHotInFlight);
                                if (cur <= prev || Interlocked.CompareExchange(ref maxHotInFlight, cur, prev) == prev)
                                {
                                    break;
                                }
                            }
                        }

                        try
                        {
                            if (hotGrant is not null)
                            {
                                await Task.Delay(2);
                            }

                            var key = Encoding.UTF8.GetString(task.Spec.InputPayloadUtf8.Span);
                            var res = new ResultEmission($"res:{key}", "GoldenW15", 1, Encoding.UTF8.GetBytes(key), key);
                            commits.Add(new CommitBatchItem(
                                task.TaskId,
                                task.LeaseEpoch,
                                w.Id,
                                TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [res])),
                                $"idem-{task.TaskId}-{task.LeaseEpoch}"));
                        }
                        finally
                        {
                            if (hotGrant is not null)
                            {
                                Interlocked.Decrement(ref hotInFlightNow);
                                await quotaAuthority.ReleaseConcurrencyGrantAsync(hotGrant.GrantId, quantity: 1);
                            }
                        }
                    }

                    var acks = await wClient.CommitBatchAsync(
                        new CommitBatchRequest(run.RunId, partId, run.Revision, commits, PartitionOwnerEpoch: epoch),
                        w.Id,
                        1);
                    Assert.All(acks, static a => Assert.True(a.Accepted));
                }
            }
        })).ToArray();

        await Task.WhenAll(workerLoops);
        Assert.Equal(180, hotQuotaAcquiredTotal);
        Assert.InRange(maxHotInFlight, 1, 3);

        // Finalize Run -> WatchRun stream observes terminal state and exits cleanly!
        var finalization = await frontier.TryFinalizeRunAsync(run.RunId);
        Assert.True(finalization.Finalized);
        Assert.Equal(RunState.Succeeded, finalization.ResultingState);

        await watchTask;
        var streamItems = watchedEvents.ToArray();
        Assert.NotEmpty(streamItems);
        Assert.True(streamItems[0].IsSnapshot);
        Assert.Equal((int)RunState.Succeeded, streamItems[^1].RunState);
        Assert.Equal(200L, streamItems[^1].Succeeded);

        // Golden result verification: 200/200 results, 0 duplicates, 0 stale commits!
        var allResults = await frontier.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: 300));
        Assert.Equal(200, allResults.Count);
        Assert.Equal(200, allResults.Select(static r => r.ResultKey).Distinct(StringComparer.Ordinal).Count());
        Assert.DoesNotContain(allResults, static r => r.ResultKey == "stale-should-never-commit");

        await app.StopAsync();
    }

    [Fact]
    public async Task DualPhysicalPostgresShards_CrossShardOutboxToInboxTransfer_ZeroDistributed2PC_100PercentCompletion()
    {
        // Provision TWO completely separate physical PostgreSQL databases on the PG 16 container (§12.6)!
        await using var dbShardA = await IsolatedPostgresDatabase.CreateAsync(_fixture.ConnectionString, "sharda");
        await using var dbShardB = await IsolatedPostgresDatabase.CreateAsync(_fixture.ConnectionString, "shardb");

        await using var frontierA = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = dbShardA.ConnectionString });
        await using var frontierB = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = dbShardB.ConnectionString });
        await frontierA.MigrateAsync();
        await frontierB.MigrateAsync();

        var outboxA = frontierA.CreateOutboxStore();
        var inboxA = frontierA.CreateInboxStore();
        var outboxB = frontierB.CreateOutboxStore();
        var inboxB = frontierB.CreateInboxStore();

        var shardA = new ShardId("pg-shard-a");
        var shardB = new ShardId("pg-shard-b");
        var manifest = VersionedShardRouter.BuildManifest(
            routeVersion: 1,
            virtualPartitionCount: 64,
            shards:
            [
                new ShardDescriptor(shardA, 1.0, ShardStatus.Active, "db-a"),
                new ShardDescriptor(shardB, 1.0, ShardStatus.Active, "db-b"),
            ]);
        var router = new VersionedShardRouter(manifest);
        var transferCoordinator = new CrossShardTransferCoordinator(router);

        var tenant = new TenantId("tenant-dual-shard");
        var runId = new RunId($"run-dual-{Guid.NewGuid():N}");
        var pkg = new PackageVersionKey("pkg-dual", "1.0.0", "sha256:dual");
        var runReq = new CreateRunRequest(tenant, new SolutionId("sol-dual"), new SpiderId("sp-dual"), pkg, $"idem-{runId.Value}");

        // Create the logical Run record on BOTH independent physical shards (each shard owns its own partitions).
        var runA = await frontierA.CreateRunAsync(runReq, explicitRunId: runId);
        var runB = await frontierB.CreateRunAsync(runReq, explicitRunId: runId);

        // Submit 40 parent tasks routed deterministically to their owning physical shard!
        var parentPartitionsA = new HashSet<int>();
        var parentPartitionsB = new HashSet<int>();

        for (var i = 1; i <= 40; i++)
        {
            var spec = new TaskSpec(
                TaskKind.Operation,
                operationId: "op.parent",
                sourceId: "catalog",
                businessKey: $"parent-{i:D3}",
                inputPayloadUtf8: Encoding.UTF8.GetBytes($"parent-{i:D3}"));
            var dedup = CanonicalTaskKeyBuilder.Default.BuildKey(tenant, runId.Value, spec);
            var part = router.ResolvePartition(tenant, "catalog", dedup.CanonicalKey.Span);
            var targetShard = router.ResolveShard(part);

            if (targetShard == shardA)
            {
                parentPartitionsA.Add(part.Value);
                var ack = await frontierA.SubmitAsync(runId, part, [new TaskSubmissionItem(spec, dedup)]);
                Assert.True(ack[0].Accepted);
            }
            else
            {
                parentPartitionsB.Add(part.Value);
                var ack = await frontierB.SubmitAsync(runId, part, [new TaskSubmissionItem(spec, dedup)]);
                Assert.True(ack[0].Accepted);
            }
        }

        Assert.NotEmpty(parentPartitionsA);
        Assert.NotEmpty(parentPartitionsB);

        // Seed unrelated business outbox events on BOTH shards to prove topic-filtered CrossShardTransferCoordinator
        // NEVER claims, locks, or starves business outbox events (WP08-05)!
        var bizEventA = new EventId($"evt-biz-a-{Guid.NewGuid():N}");
        var bizEventB = new EventId($"evt-biz-b-{Guid.NewGuid():N}");
        await outboxA.EnqueueAsync([new OutboxMessage(bizEventA, "business.order.created", "OrderCreated", "{\"id\":1}"u8.ToArray(), "k1", DateTimeOffset.UtcNow, 0)]);
        await outboxB.EnqueueAsync([new OutboxMessage(bizEventB, "business.order.created", "OrderCreated", "{\"id\":2}"u8.ToArray(), "k2", DateTimeOffset.UtcNow, 0)]);

        // Execute parents on BOTH shards: each parent spawns 2 child tasks; local children commit locally,
        // cross-shard children emit atomically INSIDE the parent's CommitBatchAsync ACID transaction (§5.2, WP08-05)!
        var crossShardEnqueued = 0;
        var emittedEnvelopesA = new List<CrossShardTransferEnvelope>();
        var customDedupChildKeys = new HashSet<string>(StringComparer.Ordinal);
        var allChildPartitionsA = new HashSet<int>(parentPartitionsA);
        var allChildPartitionsB = new HashSet<int>(parentPartitionsB);

        async Task ProcessParentsOnShardAsync(
            ShardId currentShard,
            PostgresFrontierStore store,
            PolicyRevision rev,
            HashSet<int> partitions,
            WorkerId worker,
            List<CrossShardTransferEnvelope>? captureEnvelopes)
        {
            // Claim all parent tasks across partitions FIRST so same-shard children submitted to sibling partitions
            // are never mistaken for parent tasks during this phase!
            var claimedParents = new List<(PartitionId PartId, ClaimedTask Task)>();
            foreach (var pIdx in partitions.ToArray())
            {
                var partId = new PartitionId(pIdx);
                var claimed = await store.ClaimBatchAsync(runId, partId, worker, 50, TimeSpan.FromSeconds(30));
                foreach (var t in claimed)
                {
                    Assert.Equal("op.parent", t.Spec.OperationId);
                    claimedParents.Add((partId, t));
                }
            }

            var testedRejectedCommit = false;
            foreach (var (partId, task) in claimedParents)
            {
                var key = Encoding.UTF8.GetString(task.Spec.InputPayloadUtf8.Span);
                var localChildren = new List<TaskSpec>();
                var crossShardEvents = new List<EventEmission>();

                for (var c = 1; c <= 2; c++)
                {
                    var childKey = $"{key}:child-{c}";
                    var childSpec = new TaskSpec(
                        TaskKind.Operation,
                        operationId: "op.child",
                        sourceId: "catalog",
                        businessKey: childKey,
                        inputPayloadUtf8: Encoding.UTF8.GetBytes(childKey));

                    // Use explicit custom DedupKey with distinct AuthorizationScope & custom canonical key bytes
                    // to prove CrossShardTransferCoordinator preserves exact CanonicalKeyHex bit-for-bit (WP08-05)!
                    var childDedup = new DedupKey(
                        tenant,
                        scope: runId.Value,
                        sourceId: "catalog",
                        authorizationScope: "auth-custom-dual",
                        taskKind: childSpec.TaskKind,
                        normalizerVersion: CanonicalTaskKeyBuilder.CurrentVersion,
                        canonicalKey: Encoding.UTF8.GetBytes($"explicit-canonical:{childKey}"));

                    var childPart = router.ResolvePartition(tenant, "catalog", childDedup.CanonicalKey.Span);
                    var childShard = router.ResolveShard(childPart);

                    if (childShard == shardA)
                    {
                        allChildPartitionsA.Add(childPart.Value);
                    }
                    else
                    {
                        allChildPartitionsB.Add(childPart.Value);
                    }

                    if (childShard == currentShard)
                    {
                        if (childPart == partId)
                        {
                            localChildren.Add(childSpec);
                        }
                        else
                        {
                            _ = await store.SubmitAsync(runId, childPart, [new TaskSubmissionItem(childSpec, childDedup)]);
                        }
                    }
                    else
                    {
                        // Atomic §5.2 emission INSIDE parent CommitBatchAsync transaction!
                        var built = transferCoordinator.BuildTransferEventEmission(
                            currentShard,
                            runId,
                            tenant,
                            childSpec,
                            childDedup);
                        Assert.NotNull(built);
                        crossShardEvents.Add(built!.Value.Event);
                        captureEnvelopes?.Add(built.Value.Envelope);
                        customDedupChildKeys.Add(childKey);
                    }
                }

                // Prove a fenced/rejected parent commit with crossShardEvents leaks ZERO phantom outbox rows (WP08-05)!
                if (!testedRejectedCommit && crossShardEvents.Count > 0)
                {
                    testedRejectedCommit = true;
                    var rejected = await store.CommitBatchAsync(new CommitBatchRequest(
                        runId,
                        partId,
                        rev,
                        [new CommitBatchItem(
                            task.TaskId,
                            new AttemptEpoch(task.LeaseEpoch.Value + 99), // stale/wrong lease epoch -> FencedRejected!
                            worker,
                            TaskExecutionOutcome.Succeeded(new CrawlEffects(events: crossShardEvents)),
                            $"idem-rejected-{task.TaskId}")]));
                    Assert.False(rejected[0].Accepted);
                    Assert.Equal(CommitItemStatus.FencedRejected, rejected[0].Status);

                    var checkOutbox = store.CreateOutboxStore();
                    foreach (var ev in crossShardEvents)
                    {
                        Assert.Null(await checkOutbox.GetOutboxRecordAsync(ev.EventId));
                    }
                }

                var res = new ResultEmission($"res:{key}", "ParentRes", 1, Encoding.UTF8.GetBytes(key), key);
                var acks = await store.CommitBatchAsync(new CommitBatchRequest(
                    runId,
                    partId,
                    rev,
                    [new CommitBatchItem(
                        task.TaskId,
                        task.LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(
                            results: [res],
                            childTasks: localChildren,
                            events: crossShardEvents)),
                        $"idem-{task.TaskId}-{task.LeaseEpoch}")]));
                Assert.True(acks[0].Accepted);
                crossShardEnqueued += crossShardEvents.Count;
            }
        }

        await ProcessParentsOnShardAsync(shardA, frontierA, runA.Revision, parentPartitionsA, new WorkerId("w-shard-a"), emittedEnvelopesA);
        await ProcessParentsOnShardAsync(shardB, frontierB, runB.Revision, parentPartitionsB, new WorkerId("w-shard-b"), captureEnvelopes: null);

        Assert.True(crossShardEnqueued > 0, "Expected cross-shard child tasks across dual physical shards.");
        Assert.NotEmpty(emittedEnvelopesA);

        // Relay cross-shard outboxes -> target shard inboxes + target frontier stores!
        (IInboxStore Inbox, IFrontierStore Frontier)? ResolveTarget(ShardId id) =>
            id == shardA ? (inboxA, frontierA) :
            id == shardB ? (inboxB, frontierB) :
            null;

        var totalRelayed = 0;
        while (true)
        {
            var sA = await transferCoordinator.RelayPendingTransfersAsync(outboxA, ResolveTarget, maxBatch: 64);
            var sB = await transferCoordinator.RelayPendingTransfersAsync(outboxB, ResolveTarget, maxBatch: 64);
            Assert.Equal(0, sA.FailedCount);
            Assert.Equal(0, sB.FailedCount);
            var step = sA.DispatchedCount + sB.DispatchedCount;
            totalRelayed += step;
            if (step == 0)
            {
                break;
            }
        }

        Assert.Equal(crossShardEnqueued, totalRelayed);

        // Verify unrelated business outbox events were NEVER claimed or starved (WP08-05)!
        var bizRecA = await outboxA.GetOutboxRecordAsync(bizEventA);
        var bizRecB = await outboxB.GetOutboxRecordAsync(bizEventB);
        Assert.Equal(OutboxStatus.Pending, bizRecA!.Status);
        Assert.Null(bizRecA.ClaimedUntilUtc);
        Assert.Equal(OutboxStatus.Pending, bizRecB!.Status);
        Assert.Null(bizRecB.ClaimedUntilUtc);

        // Verify mid-relay duplicate redelivery (re-enqueuing an already-completed transfer envelope under a fresh outbox event id)
        // hits target Inbox deduplication and produces 0 duplicate target tasks (WP08-05)!
        var dupSample = emittedEnvelopesA[0];
        var redeliverEventId = new EventId($"evt-redeliv-{Guid.NewGuid():N}");
        await outboxA.EnqueueAsync([new OutboxMessage(
            redeliverEventId,
            CrossShardTransferCoordinator.TransferTopic,
            CrossShardTransferCoordinator.TransferEventType,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(dupSample, new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web)),
            dupSample.TargetShardId.Value,
            DateTimeOffset.UtcNow,
            0)]);
        var redelivSummary = await transferCoordinator.RelayPendingTransfersAsync(outboxA, ResolveTarget, maxBatch: 16);
        Assert.Equal(0, redelivSummary.DispatchedCount);
        Assert.Equal(1, redelivSummary.DuplicateSkippedCount);
        Assert.Equal(0, redelivSummary.FailedCount);

        // Verify exact explicit DedupKey (custom CanonicalKeyHex & AuthorizationScope) survived intact on target shard B!
        var dupSpec = System.Text.Json.JsonSerializer.Deserialize<TaskSpec>(
            dupSample.TaskSpecJson,
            new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web))!;
        var expectedExactDedup = new DedupKey(
            tenant,
            runId.Value,
            "catalog",
            "auth-custom-dual",
            dupSpec.TaskKind,
            CanonicalTaskKeyBuilder.CurrentVersion,
            Convert.FromHexString(dupSample.CanonicalKeyHex));
        var reSubmitOnB = await frontierB.SubmitAsync(runId, dupSample.PartitionId, [new TaskSubmissionItem(dupSpec, expectedExactDedup)]);
        Assert.True(reSubmitOnB[0].IsDuplicate, "Target shard MUST recognize exact preserved explicit DedupKey as duplicate!");

        // Execute ALL child tasks across BOTH physical PostgreSQL shards!
        async Task DrainChildrenAsync(PostgresFrontierStore store, PolicyRevision rev, HashSet<int> partitions, WorkerId worker)
        {
            foreach (var pIdx in partitions)
            {
                var partId = new PartitionId(pIdx);
                while (true)
                {
                    var batch = await store.ClaimBatchAsync(runId, partId, worker, 50, TimeSpan.FromSeconds(30));
                    if (batch.Count == 0)
                    {
                        break;
                    }

                    var commits = batch.Select(t =>
                    {
                        var key = Encoding.UTF8.GetString(t.Spec.InputPayloadUtf8.Span);
                        var res = new ResultEmission($"res:{key}", "ChildRes", 1, Encoding.UTF8.GetBytes(key), key);
                        return new CommitBatchItem(
                            t.TaskId,
                            t.LeaseEpoch,
                            worker,
                            TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [res])),
                            $"idem-{t.TaskId}-{t.LeaseEpoch}");
                    }).ToArray();

                    var acks = await store.CommitBatchAsync(new CommitBatchRequest(runId, partId, rev, commits));
                    Assert.All(acks, static a => Assert.True(a.Accepted));
                }
            }
        }

        await DrainChildrenAsync(frontierA, runA.Revision, allChildPartitionsA, new WorkerId("w-shard-a"));
        await DrainChildrenAsync(frontierB, runB.Revision, allChildPartitionsB, new WorkerId("w-shard-b"));

        // Verify deterministic dedup key ownership & 100% completion across BOTH physical databases!
        var tasksA = await frontierA.QueryTasksAsync(new TaskQueryFilter(runId, Limit: 500));
        var tasksB = await frontierB.QueryTasksAsync(new TaskQueryFilter(runId, Limit: 500));
        Assert.Equal(120, tasksA.Count + tasksB.Count); // 40 parents + 80 unique children
        Assert.All(tasksA, t => Assert.Equal(shardA, router.ResolveShard(t.PartitionId)));
        Assert.All(tasksB, t => Assert.Equal(shardB, router.ResolveShard(t.PartitionId)));
        Assert.All(tasksA, static t => Assert.Equal(TaskState.Succeeded, t.State));
        Assert.All(tasksB, static t => Assert.Equal(TaskState.Succeeded, t.State));

        var resultsA = await frontierA.QueryResultsAsync(new ResultQueryFilter(runId, Limit: 500));
        var resultsB = await frontierB.QueryResultsAsync(new ResultQueryFilter(runId, Limit: 500));
        var combinedKeys = resultsA.Concat(resultsB).Select(static r => r.ResultKey).ToArray();
        Assert.Equal(120, combinedKeys.Length);
        Assert.Equal(120, combinedKeys.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task ClusterNodeGrpcService_AuthenticationAuthorizationAndTenantIsolation_RealPostgres16_WP08_01()
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();
        var cpStore = frontier.CreateControlPlaneStore();

        var cpOptions = new ControlPlaneOptions
        {
            EnableAuthentication = true,
            AuthTokens =
            [
                new ConfiguredTenantToken("tok-tenant-a", "tenant-a", "user-a", Scopes: ["runs:read"], IsOperator: false),
                new ConfiguredTenantToken("tok-tenant-b", "tenant-b", "user-b", Scopes: ["runs:read"], IsOperator: false),
                new ConfiguredTenantToken("tok-node-1", "system", "node-agent-1", Scopes: ["cluster:node"], IsOperator: false),
                new ConfiguredTenantToken("tok-ops-1", "system", "ops-admin", Scopes: ["*"], IsOperator: true),
            ],
        };

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(k =>
        {
            k.Listen(IPAddress.Loopback, 0, lo => lo.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddGrpc();
        builder.Services.AddSingleton(cpOptions);
        builder.Services.AddSingleton<ITenantAuthenticator>(new ApiKeyTenantAuthenticator(cpOptions));
        builder.Services.AddSingleton<IControlPlaneStore>(cpStore);
        builder.Services.AddSingleton<IClusterStateStore>(cluster);
        builder.Services.AddSingleton<IFrontierStore>(frontier);
        builder.Services.AddSingleton<ClusterNodeRpcHandler>();

        await using var app = builder.Build();
        app.MapGrpcService<ClusterNodeGrpcService>();
        await app.StartAsync();

        var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
        using var httpHandler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
        using var channel = GrpcChannel.ForAddress(address, new GrpcChannelOptions { HttpHandler = httpHandler });

        var pkg = new PackageVersionKey("pkg-auth", "1.0.0", "sha256:auth1");
        var runA = await frontier.CreateRunAsync(new CreateRunRequest(
            new TenantId("tenant-a"), new SolutionId("sol"), new SpiderId("sp"), pkg, $"idem-a-{Guid.NewGuid():N}"));
        var runB = await frontier.CreateRunAsync(new CreateRunRequest(
            new TenantId("tenant-b"), new SolutionId("sol"), new SpiderId("sp"), pkg, $"idem-b-{Guid.NewGuid():N}"));

        // Append durable control-plane events on runA so WatchRun anchors on real durable cursor!
        await cpStore.AppendRunEventAsync(runA.RunId, new TenantId("tenant-a"), "run.started", "{}");
        await cpStore.AppendRunEventAsync(runA.RunId, new TenantId("tenant-a"), "run.progress", "{}");

        var now = DateTimeOffset.UtcNow;
        var cap = new WorkerCapacitySnapshot(4, 4, 0, 0, 1024, 1024, 1024, 0, 0.0, now);
        var wId = new WorkerId($"w-auth-{Guid.NewGuid():N}"[..20]);
        var workerDesc = new WorkerNodeDescriptor(
            new WorkerRegistration(wId, 1, WorkerState.Active, "az-1", ["http"], [pkg], now, 1),
            "default", cap, new Dictionary<string, string>(), ["v1"]);

        // 1. Unauthenticated client -> ALL 8 RPCs MUST fail with StatusCode.Unauthenticated!
        using var anonClient = new ClusterNodeGrpcClient(channel, ownsChannel: false, apiKeyOrBearerToken: null);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.RegisterWorkerAsync(workerDesc).AsTask())).StatusCode);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.HeartbeatAsync(wId, 1, 2, WorkerState.Active, cap).AsTask())).StatusCode);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.PullTasksAsync(runA.RunId, new PartitionId(0), wId, 1, 1, 1, TimeSpan.FromSeconds(10)).AsTask())).StatusCode);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.RenewLeasesAsync(wId, 1, [], TimeSpan.FromSeconds(10)).AsTask())).StatusCode);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.CommitBatchAsync(new CommitBatchRequest(runA.RunId, new PartitionId(0), runA.Revision, []), wId, 1).AsTask())).StatusCode);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.ReleaseOrDrainAsync(wId, 1, false, []).AsTask())).StatusCode);
        Assert.Equal(StatusCode.Unauthenticated, (await Assert.ThrowsAsync<RpcException>(() => anonClient.CheckPluginAsync(pkg).AsTask())).StatusCode);
        var anonWatchEx = await Assert.ThrowsAsync<RpcException>(async () =>
        {
            await foreach (var _ in anonClient.WatchRunAsync(runA.RunId, maxUpdates: 1))
            {
            }
        });
        Assert.Equal(StatusCode.Unauthenticated, anonWatchEx.StatusCode);

        // 2. Non-operator tenant-a client (only runs:read) -> cluster node RPCs fail PermissionDenied;
        //    WatchRun on tenant-a SUCCEEDS (with durable cursor >= 2); WatchRun on tenant-b fails PermissionDenied!
        using var tenantAClient = new ClusterNodeGrpcClient(channel, ownsChannel: false, apiKeyOrBearerToken: "Bearer tok-tenant-a");
        Assert.Equal(StatusCode.PermissionDenied, (await Assert.ThrowsAsync<RpcException>(() => tenantAClient.RegisterWorkerAsync(workerDesc).AsTask())).StatusCode);
        Assert.Equal(StatusCode.PermissionDenied, (await Assert.ThrowsAsync<RpcException>(() => tenantAClient.HeartbeatAsync(wId, 1, 2, WorkerState.Active, cap).AsTask())).StatusCode);
        Assert.Equal(StatusCode.PermissionDenied, (await Assert.ThrowsAsync<RpcException>(() => tenantAClient.PullTasksAsync(runA.RunId, new PartitionId(0), wId, 1, 1, 1, TimeSpan.FromSeconds(10)).AsTask())).StatusCode);
        Assert.Equal(StatusCode.PermissionDenied, (await Assert.ThrowsAsync<RpcException>(() => tenantAClient.CheckPluginAsync(pkg).AsTask())).StatusCode);

        var ownRunEvents = new List<WatchRunEvent>();
        await foreach (var evt in tenantAClient.WatchRunAsync(runA.RunId, cursor: 0, stopWhenTerminal: false, maxUpdates: 1))
        {
            ownRunEvents.Add(evt);
        }

        Assert.Single(ownRunEvents);
        Assert.True(ownRunEvents[0].IsSnapshot);
        Assert.True(ownRunEvents[0].Cursor >= 2L, $"Expected durable WatchRun cursor >= 2, got {ownRunEvents[0].Cursor}.");

        var crossTenantWatchEx = await Assert.ThrowsAsync<RpcException>(async () =>
        {
            await foreach (var _ in tenantAClient.WatchRunAsync(runB.RunId, maxUpdates: 1))
            {
            }
        });
        Assert.Equal(StatusCode.PermissionDenied, crossTenantWatchEx.StatusCode);

        // 3. Dedicated cluster:node client & operator client -> node RPCs succeed!
        using var nodeClient = new ClusterNodeGrpcClient(channel, ownsChannel: false, apiKeyOrBearerToken: "tok-node-1");
        var regOk = await nodeClient.RegisterWorkerAsync(workerDesc);
        Assert.True(regOk.Accepted);
        var hbOk = await nodeClient.HeartbeatAsync(wId, 1, 2, WorkerState.Active, cap);
        Assert.True(hbOk.Accepted);
        var checkOk = await nodeClient.CheckPluginAsync(pkg, ["http"]);
        Assert.True(checkOk.Compatible);

        using var opsClient = new ClusterNodeGrpcClient(channel, ownsChannel: false, apiKeyOrBearerToken: "Bearer tok-ops-1");
        var opsWatchEvents = new List<WatchRunEvent>();
        await foreach (var evt in opsClient.WatchRunAsync(runB.RunId, cursor: 0, stopWhenTerminal: false, maxUpdates: 1))
        {
            opsWatchEvents.Add(evt);
        }

        Assert.Single(opsWatchEvents);
        await app.StopAsync();
    }

    [Fact]
    public async Task Postgres16_ConcurrentReservationStorm_CrossWorkerSameRequestId_BoundHeadroom_BindLiveness_AndSchemaParity_WP08_06_09()
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();
        var cpStore = frontier.CreateControlPlaneStore();

        var tag = Guid.NewGuid().ToString("N")[..8];
        var now = DateTimeOffset.UtcNow;
        var cap4 = new WorkerCapacitySnapshot(4, 4, 0, 0, 4096, 4096, 4096, 0, 0.0, now);
        var workers = Enumerable.Range(1, 8).Select(i => new WorkerId($"w-storm-{tag}-{i}")).ToArray();
        foreach (var w in workers)
        {
            await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
                new WorkerRegistration(w, 1, WorkerState.Active, "az-1", ["http"], [], now, 1),
                $"storm-pool-{tag}", cap4, new Dictionary<string, string>(), ["v1"]));
        }

        // (a) 8 concurrent Coordinators competing for Worker 1's 4 slots -> strictly 4 granted, 4 rejected, zero over-allocation!
        var stormTasks = Enumerable.Range(1, 8)
            .Select(i => Task.Run(async () =>
            {
                var req = new PlacementRequest($"storm-{tag}-w1-{i}", $"storm-pool-{tag}", [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(30));
                return await cluster.TryReserveCapacityAsync(req, workers[0], 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
            }))
            .ToArray();
        var stormRes = await Task.WhenAll(stormTasks);
        Assert.Equal(4, stormRes.Count(static r => r is not null));
        Assert.Equal(4, stormRes.Count(static r => r is null));

        // (b) 8 concurrent Coordinators submitting the EXACT SAME RequestId across 8 DIFFERENT unsaturated Workers -> ZERO 23505 errors,
        //     all 8 return the exact same consistent winning reservation!
        var workersB = Enumerable.Range(1, 8).Select(i => new WorkerId($"w-storm-b-{tag}-{i}")).ToArray();
        foreach (var wb in workersB)
        {
            await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
                new WorkerRegistration(wb, 1, WorkerState.Active, "az-1", ["http"], [], now, 1),
                $"storm-pool-{tag}", cap4, new Dictionary<string, string>(), ["v1"]));
        }

        var sharedReqId = $"shared-req-{Guid.NewGuid():N}";
        var sameReqTasks = workersB.Select(w => Task.Run(async () =>
        {
            var req = new PlacementRequest(sharedReqId, $"storm-pool-{tag}", [], null, null, null, 512, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(30));
            return await cluster.TryReserveCapacityAsync(req, w, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        })).ToArray();
        var sameReqRes = await Task.WhenAll(sameReqTasks);
        Assert.All(sameReqRes, static r => Assert.NotNull(r));
        var winningId = sameReqRes[0]!.ReservationId;
        var winningWorker = sameReqRes[0]!.WorkerId;
        Assert.All(sameReqRes, r =>
        {
            Assert.Equal(winningId, r!.ReservationId);
            Assert.Equal(winningWorker, r.WorkerId);
        });

        // (c) BindReservationAsync fails when target worker is Draining OR bumped to incarnation 2!
        var wBindTest = workers[2];
        var reqDrain = new PlacementRequest($"bind-drain-{Guid.NewGuid():N}", $"storm-pool-{tag}", [], null, null, null, 512, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(30));
        var resDrain = await cluster.TryReserveCapacityAsync(reqDrain, wBindTest, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.NotNull(resDrain);
        await cluster.TransitionWorkerStateAsync(wBindTest, 1, WorkerState.Draining);
        Assert.Null(await cluster.BindReservationAsync(resDrain!.ReservationId));

        var wIncTest = workers[3];
        var reqInc = new PlacementRequest($"bind-inc-{Guid.NewGuid():N}", $"storm-pool-{tag}", [], null, null, null, 512, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(30));
        var resInc = await cluster.TryReserveCapacityAsync(reqInc, wIncTest, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.NotNull(resInc);
        await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
            new WorkerRegistration(wIncTest, 2, WorkerState.Active, "az-1", ["http"], [], DateTimeOffset.UtcNow, 1),
            $"storm-pool-{tag}", cap4 with { TelemetryObservedAtUtc = DateTimeOffset.UtcNow }, new Dictionary<string, string>(), ["v1"]));
        Assert.Null(await cluster.BindReservationAsync(resInc!.ReservationId));

        // (d) Bound reservation continues occupying headroom strictly AFTER its ReservationTtl elapses,
        //     and expired unbound reservations are pruned automatically!
        var wTtlTest = workers[4];
        var shortReq = new PlacementRequest($"bound-ttl-{Guid.NewGuid():N}", $"storm-pool-{tag}", [], null, null, null, 3000, 0, 0, 3, 3, 0, 0, TimeSpan.FromMilliseconds(250));
        var unboundShort = new PlacementRequest($"unbound-ttl-{Guid.NewGuid():N}", $"storm-pool-{tag}", [], null, null, null, 500, 0, 0, 1, 1, 0, 0, TimeSpan.FromMilliseconds(250));
        var boundRes = await cluster.TryReserveCapacityAsync(shortReq, wTtlTest, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.NotNull(boundRes);
        Assert.NotNull(await cluster.BindReservationAsync(boundRes!.ReservationId));
        var unboundRes = await cluster.TryReserveCapacityAsync(unboundShort, wTtlTest, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.NotNull(unboundRes);

        await Task.Delay(400);

        // Bound reservation (3000 bytes / 3 slots) STILL occupies headroom -> 2000-byte request MUST fail!
        var overReq = new PlacementRequest($"over-after-ttl-{Guid.NewGuid():N}", $"storm-pool-{tag}", [], null, null, null, 2000, 0, 0, 2, 2, 0, 0, TimeSpan.FromSeconds(30));
        Assert.Null(await cluster.TryReserveCapacityAsync(overReq, wTtlTest, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60)));

        // Expired unbound reservation WAS pruned -> 1000-byte / 1-slot request fits in remaining headroom!
        var fitReq = new PlacementRequest($"fit-after-prune-{Guid.NewGuid():N}", $"storm-pool-{tag}", [], null, null, null, 1000, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(30));
        Assert.NotNull(await cluster.TryReserveCapacityAsync(fitReq, wTtlTest, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60)));

        // (e) WP08-09: PostgresControlPlaneStore <-> PostgresClusterStateStore parity on plugin_versions_json & partition phase/status!
        var parityWorkerId = new WorkerId($"w-pg-parity-{tag}");
        await cpStore.UpsertWorkerNodeAsync(new WorkerNodeView(
            parityWorkerId, 1, WorkerState.Active, "worker", "az-1", ["http"],
            ["pkg.pg@3.1.0#sha256:pg310", "pkg.plain@1.0.0"], DateTimeOffset.UtcNow, 3));
        var pgClusterW = await cluster.GetWorkerNodeAsync(parityWorkerId);
        Assert.Contains(new PackageVersionKey("pkg.pg", "3.1.0", "sha256:pg310"), pgClusterW!.Registration.PluginVersions);
        var pgCpW = await cpStore.GetWorkerNodeAsync(parityWorkerId);
        Assert.Contains("pkg.pg@3.1.0#sha256:pg310", pgCpW!.PluginVersions);
        Assert.Contains("pkg.plain@1.0.0", pgCpW.PluginVersions);

        await cpStore.UpsertPartitionOwnershipAsync(new PartitionOwnershipView(
            new PartitionId(1777), new ShardId("shard-0"), 1, workers[0], 4, DateTimeOffset.UtcNow.AddMinutes(5), RebalancePhase.Checkpointed));
        var pgPart = await cluster.GetPartitionAsync(new PartitionId(1777));
        Assert.Equal(RebalancePhase.Checkpointed, pgPart!.Phase);
    }

    [Fact]
    public async Task Postgres16_ReservationDeadlockResistance_ConcurrentExpiredRetryNewReserveAndBindStorm_Zero40P01_WP08_R2_01()
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();

        var tag = Guid.NewGuid().ToString("N")[..8];
        var w1 = new WorkerId($"w-dl-{tag}-1");
        var w2 = new WorkerId($"w-dl-{tag}-2");
        var pool = $"dl-pool-{tag}";
        var now = DateTimeOffset.UtcNow;
        var cap4 = new WorkerCapacitySnapshot(4, 4, 0, 0, 4096, 4096, 4096, 0, 0.0, now);

        await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
            new WorkerRegistration(w1, 1, WorkerState.Active, "az-1", ["http"], [], now, 1),
            pool, cap4, new Dictionary<string, string>(), ["v1"]));
        await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
            new WorkerRegistration(w2, 1, WorkerState.Active, "az-1", ["http"], [], now, 1),
            pool, cap4, new Dictionary<string, string>(), ["v1"]));

        var deadlocks = 0;

        for (var round = 0; round < 15; round++)
        {
            // Seed 2 short-TTL unbound reservations on w1 and 1 on w2, then let them expire right before the concurrent storm!
            var expReqA = $"dl-{tag}-r{round}-exp-a";
            var expReqB = $"dl-{tag}-r{round}-exp-b";
            var expReqCross = $"dl-{tag}-r{round}-exp-cross";
            var seedA = await cluster.TryReserveCapacityAsync(
                new PlacementRequest(expReqA, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromMilliseconds(50)),
                w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
            var seedB = await cluster.TryReserveCapacityAsync(
                new PlacementRequest(expReqB, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromMilliseconds(50)),
                w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
            var seedCross = await cluster.TryReserveCapacityAsync(
                new PlacementRequest(expReqCross, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromMilliseconds(50)),
                w2, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
            Assert.NotNull(seedA);
            Assert.NotNull(seedB);
            Assert.NotNull(seedCross);

            await Task.Delay(75);

            // Seed 2 live unbound reservations on w1 specifically for concurrent BindReservationAsync racers!
            var live1 = await cluster.TryReserveCapacityAsync(
                new PlacementRequest($"dl-{tag}-r{round}-live-1", pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
            var live2 = await cluster.TryReserveCapacityAsync(
                new PlacementRequest($"dl-{tag}-r{round}-live-2", pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
            Assert.NotNull(live1);
            Assert.NotNull(live2);

            var grantedIds = new ConcurrentBag<string>();
            var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            async Task RunWorkerAsync(Func<Task> body)
            {
                await startGate.Task;
                try
                {
                    await body();
                }
                catch (PostgresException pgEx) when (pgEx.SqlState == "40P01")
                {
                    Interlocked.Increment(ref deadlocks);
                }
            }

            var storm = new List<Task>
            {
                // 4 expired-RequestId retries (same worker w1 AND cross-worker w2 -> w1 & w1 -> w2)!
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest(expReqA, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest(expReqB, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w2, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest(expReqCross, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest(expReqA, pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w2, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),

                // 4 concurrent new reservations on w1 (running pruneCmd + SUM + INSERT)!
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest($"dl-{tag}-r{round}-new-1", pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest($"dl-{tag}-r{round}-new-2", pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest($"dl-{tag}-r{round}-new-3", pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),
                RunWorkerAsync(async () =>
                {
                    var r = await cluster.TryReserveCapacityAsync(
                        new PlacementRequest($"dl-{tag}-r{round}-new-4", pool, [], null, null, null, 1024, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(10)),
                        w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
                    if (r is not null) grantedIds.Add(r.ReservationId);
                }),

                // 4 concurrent BindReservationAsync calls racing on live1 & live2!
                RunWorkerAsync(async () => _ = await cluster.BindReservationAsync(live1!.ReservationId)),
                RunWorkerAsync(async () => _ = await cluster.BindReservationAsync(live2!.ReservationId)),
                RunWorkerAsync(async () => _ = await cluster.BindReservationAsync(live1!.ReservationId)),
                RunWorkerAsync(async () => _ = await cluster.BindReservationAsync(live2!.ReservationId)),
            };

            startGate.SetResult();
            await Task.WhenAll(storm);

            // Verify zero over-allocation on w1: total active slots on w1 <= 4!
            await using (var checkConn = new NpgsqlConnection(_fixture.ConnectionString))
            {
                await checkConn.OpenAsync();
                await using var sumCmd = new NpgsqlCommand(
                    """
                    SELECT COALESCE(SUM(reserved_cpu_slots), 0)
                    FROM cluster.placement_reservation
                    WHERE worker_id = @wid
                      AND (bound = TRUE OR expires_at > clock_timestamp());
                    """,
                    checkConn);
                sumCmd.Parameters.AddWithValue("@wid", w1.Value);
                var usedSlots = Convert.ToInt64(await sumCmd.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
                Assert.True(usedSlots <= 4, $"Over-allocation on {w1} in round {round}: usedSlots={usedSlots} > 4.");
            }

            // Release all reservations from this round before next iteration.
            await cluster.ReleaseReservationAsync(live1!.ReservationId);
            await cluster.ReleaseReservationAsync(live2!.ReservationId);
            foreach (var id in grantedIds.Distinct(StringComparer.Ordinal))
            {
                await cluster.ReleaseReservationAsync(id);
            }
        }

        Assert.Equal(0, deadlocks);
    }

    private sealed class IsolatedPostgresDatabase : IAsyncDisposable
    {
        private readonly string _adminConnStr;
        private readonly string _dbName;

        private IsolatedPostgresDatabase(string adminConnStr, string dbName, string connStr)
        {
            _adminConnStr = adminConnStr;
            _dbName = dbName;
            ConnectionString = connStr;
        }

        public string ConnectionString { get; }

        public static async Task<IsolatedPostgresDatabase> CreateAsync(string baseConnectionString, string prefix)
        {
            var dbName = $"v7_{prefix}_{Guid.NewGuid():N}"[..32].ToLowerInvariant();
            var adminBuilder = new NpgsqlConnectionStringBuilder(baseConnectionString) { Pooling = false };

            await using (var conn = new NpgsqlConnection(adminBuilder.ConnectionString))
            {
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\";", conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var targetBuilder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = dbName,
                Pooling = true,
            };
            return new IsolatedPostgresDatabase(adminBuilder.ConnectionString, dbName, targetBuilder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            NpgsqlConnection.ClearAllPools();
            try
            {
                await using var conn = new NpgsqlConnection(_adminConnStr);
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{_dbName}\" WITH (FORCE);", conn);
                await cmd.ExecuteNonQueryAsync();
            }
            catch
            {
                // Best-effort isolated DB cleanup.
            }
        }
    }
}
