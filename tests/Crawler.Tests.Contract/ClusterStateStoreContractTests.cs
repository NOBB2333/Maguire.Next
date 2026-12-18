using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Rebalance;
using Crawler.Cluster.Routing;
using Crawler.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class ClusterStateStoreContractTests
{
    [Fact]
    public async Task SqliteWal_WorkerRegistration_StaleIncarnationAndSequenceRejection_ExpiryAndReopenPersistence()
    {
        using var env = new TempSqliteDb();
        var clock = new ControllableClock(new DateTimeOffset(2026, 12, 18, 8, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        var workerId = new WorkerId("sqlite-w-1");
        var pkg = new PackageVersionKey("pkg-a", "1.0.0", "sha256:a1");
        var cap1 = new WorkerCapacitySnapshot(4, 8, 2, 0, 1024 * 1024 * 1024, 10L * 1024 * 1024 * 1024, 100_000_000, 0, 0.0, clock.GetUtcNow());

        using (var frontier = new SqliteFrontierStore(opts, clock))
        {
            var applied = await frontier.MigrateAsync();
            Assert.Contains(SqliteMigrationRunner.ClusterCoordinationSchemaVersion, applied);
            Assert.Equal(7, applied.Count);
            Assert.Empty(await frontier.MigrateAsync());

            var cluster = frontier.CreateClusterStateStore();

            var desc1 = new WorkerNodeDescriptor(
                new WorkerRegistration(workerId, 1, WorkerState.Joining, "az-1", ["http"], [pkg], clock.GetUtcNow(), 1),
                "api-pool",
                cap1,
                new Dictionary<string, string>(StringComparer.Ordinal) { ["tier"] = "fast" },
                ["v1"]);

            var reg1 = await cluster.RegisterWorkerNodeAsync(desc1);
            Assert.Equal(1L, reg1.Registration.Incarnation);
            Assert.Equal(WorkerState.Joining, reg1.Registration.State);

            // Valid transition Joining -> Active via monotonic heartbeat seq=2.
            Assert.True(await cluster.HeartbeatNodeAsync(workerId, 1, 2, WorkerState.Active, cap1 with { ActiveLeases = 3 }));

            // Duplicate / decreasing telemetry sequence MUST be rejected!
            Assert.False(await cluster.HeartbeatNodeAsync(workerId, 1, 2, WorkerState.Active, cap1));
            Assert.False(await cluster.HeartbeatNodeAsync(workerId, 1, 1, WorkerState.Active, cap1));

            // Stale incarnation heartbeat rejected!
            Assert.False(await cluster.HeartbeatNodeAsync(workerId, 99, 5, WorkerState.Active, cap1));

            // Advance past timeout -> ExpireStaleWorkersAsync transitions Active -> Expired!
            clock.Advance(TimeSpan.FromSeconds(45));
            Assert.Equal(1, await cluster.ExpireStaleWorkersAsync(TimeSpan.FromSeconds(30)));
            var expired = await cluster.GetWorkerNodeAsync(workerId);
            Assert.Equal(WorkerState.Expired, expired!.Registration.State);

            // Expired incarnation cannot heartbeat or re-register with same incarnation!
            Assert.False(await cluster.HeartbeatNodeAsync(workerId, 1, 10, WorkerState.Active, cap1));
            await Assert.ThrowsAsync<StaleIncarnationException>(() => cluster.RegisterWorkerNodeAsync(desc1).AsTask());

            // Register incarnation 2 cleanly revives worker!
            var desc2 = desc1 with
            {
                Registration = desc1.Registration with
                {
                    Incarnation = 2,
                    State = WorkerState.Active,
                    TelemetrySequence = 1,
                    LastSeenUtc = clock.GetUtcNow(),
                },
                Capacity = cap1 with { TelemetryObservedAtUtc = clock.GetUtcNow() },
            };
            var reg2 = await cluster.RegisterWorkerNodeAsync(desc2);
            Assert.Equal(2L, reg2.Registration.Incarnation);
            Assert.Equal(WorkerState.Active, reg2.Registration.State);

            // Stale incarnation 1 registration rejected!
            await Assert.ThrowsAsync<StaleIncarnationException>(() => cluster.RegisterWorkerNodeAsync(desc1).AsTask());
        }

        // Reopen on-disk SQLite WAL database to prove durability across process restart.
        using (var reopened = new SqliteFrontierStore(opts, clock))
        {
            var cluster = reopened.CreateClusterStateStore();
            var persisted = await cluster.GetWorkerNodeAsync(workerId);
            Assert.NotNull(persisted);
            Assert.Equal(2L, persisted!.Registration.Incarnation);
            Assert.Equal("api-pool", persisted.PoolId);
            Assert.Equal("fast", persisted.Labels["tier"]);
        }
    }

    [Fact]
    public async Task SqliteWal_PartitionLease_RoutingManifestCas_Reservations_AndRebalanceTransitions()
    {
        using var env = new TempSqliteDb();
        var clock = new ControllableClock(new DateTimeOffset(2026, 12, 18, 9, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        using var frontier = new SqliteFrontierStore(opts, clock);
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();

        // 1. Versioned RoutingManifest monotonic CAS.
        var shards = new[]
        {
            new ShardDescriptor(new ShardId("shard-0"), 1.0, ShardStatus.Active, "cg-0"),
            new ShardDescriptor(new ShardId("shard-1"), 1.0, ShardStatus.Active, "cg-1"),
        };
        var m1 = VersionedShardRouter.BuildManifest(1, 32, shards, createdAtUtc: clock.GetUtcNow());
        var m2 = VersionedShardRouter.BuildManifest(2, 32, shards, createdAtUtc: clock.GetUtcNow());

        Assert.True(await cluster.SaveRoutingManifestAsync(m1));
        Assert.False(await cluster.SaveRoutingManifestAsync(m1)); // duplicate rejected
        Assert.True(await cluster.SaveRoutingManifestAsync(m2));
        Assert.False(await cluster.SaveRoutingManifestAsync(m1)); // older rejected
        Assert.Equal(2L, (await cluster.GetLatestRoutingManifestAsync())!.RouteVersion);

        // 2. Partition lease acquire, contention, renewal fencing, and expiry epoch bump.
        var p0 = new PartitionId(0);
        var ownerA = new WorkerId("coord-a");
        var ownerB = new WorkerId("coord-b");

        var lease1 = await cluster.TryAcquirePartitionAsync(p0, ownerA, TimeSpan.FromSeconds(10));
        Assert.NotNull(lease1);
        Assert.Equal(1L, lease1!.OwnerEpoch);
        Assert.Equal(ownerA, lease1.OwnerId);

        // Concurrent acquisition while active returns null.
        Assert.Null(await cluster.TryAcquirePartitionAsync(p0, ownerB, TimeSpan.FromSeconds(10)));

        // Valid renew succeeds; wrong owner or wrong epoch fails.
        Assert.True(await cluster.RenewPartitionAsync(p0, ownerA, 1, TimeSpan.FromSeconds(10)));
        Assert.False(await cluster.RenewPartitionAsync(p0, ownerB, 1, TimeSpan.FromSeconds(10)));
        Assert.False(await cluster.RenewPartitionAsync(p0, ownerA, 0, TimeSpan.FromSeconds(10)));

        // Advance past expiry -> ownerB acquires with owner_epoch = 2!
        clock.Advance(TimeSpan.FromSeconds(11));
        Assert.False(await cluster.RenewPartitionAsync(p0, ownerA, 1, TimeSpan.FromSeconds(10)));
        var lease2 = await cluster.TryAcquirePartitionAsync(p0, ownerB, TimeSpan.FromSeconds(30));
        Assert.NotNull(lease2);
        Assert.Equal(2L, lease2!.OwnerEpoch);
        Assert.Equal(ownerB, lease2.OwnerId);

        // 3. Atomic capacity reservation headroom + idempotency + bind + release.
        var workerCap = new WorkerCapacitySnapshot(2, 2, 0, 0, 1024, 1024, 1000, 0, 0.0, clock.GetUtcNow());
        await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
            new WorkerRegistration(ownerA, 1, WorkerState.Active, "z1", ["http"], [], clock.GetUtcNow(), 1),
            "pool-1",
            workerCap,
            new Dictionary<string, string>(),
            ["v1"]));

        var req1 = new PlacementRequest("r-1", "pool-1", [], null, null, null, 600, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(20));
        var req2 = req1 with { RequestId = "r-2" };

        var res1 = await cluster.TryReserveCapacityAsync(req1, ownerA, 1, new PolicyRevision(1), TimeSpan.FromSeconds(30));
        Assert.NotNull(res1);
        // Idempotent retry by RequestId returns same reservation without double-charging headroom!
        var res1Again = await cluster.TryReserveCapacityAsync(req1, ownerA, 1, new PolicyRevision(1), TimeSpan.FromSeconds(30));
        Assert.Equal(res1!.ReservationId, res1Again!.ReservationId);

        // Second request needs 600 bytes (only 424 left) -> rejected!
        Assert.Null(await cluster.TryReserveCapacityAsync(req2, ownerA, 1, new PolicyRevision(1), TimeSpan.FromSeconds(30)));

        var bound = await cluster.BindReservationAsync(res1.ReservationId);
        Assert.NotNull(bound);
        Assert.True(bound!.Bound);

        // Release frees headroom -> req2 now succeeds!
        Assert.True(await cluster.ReleaseReservationAsync(res1.ReservationId));
        Assert.NotNull(await cluster.TryReserveCapacityAsync(req2, ownerA, 1, new PolicyRevision(1), TimeSpan.FromSeconds(30)));

        // 4. Full graceful rebalance + partition-fenced ClaimBatchAsync/CommitBatchAsync + forced takeover.
        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            new TenantId("t-rebal"),
            new SolutionId("s-rebal"),
            new SpiderId("sp-rebal"),
            new PackageVersionKey("pkg", "1.0.0", "sha256:p1"),
            "idem-sqlite-rebal"));
        await frontier.SubmitAsync(run.RunId, p0, [new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.test", inputPayloadUtf8: "k1"u8.ToArray()))]);

        // Graceful: Active -> Draining -> Checkpointed -> OwnerTransferred -> Active (epoch 2 -> 3).
        var g1 = await cluster.BeginGracefulRebalanceAsync("op-g1", p0, ownerB, 2, ownerA);
        Assert.Equal(RebalancePhase.Draining, g1.Phase);

        // Claims rejected during Draining!
        Assert.Empty(await frontier.ClaimBatchAsync(run.RunId, p0, ownerB, 5, TimeSpan.FromSeconds(30), expectedPartitionOwnerEpoch: 2));

        var g2 = await cluster.CheckpointRebalanceAsync("op-g1", p0, 2, """{"cursor":1}""");
        Assert.Equal(RebalancePhase.Checkpointed, g2.Phase);
        var g3 = await cluster.TransferPartitionOwnerAsync("op-g1", p0, 2, ownerA, TimeSpan.FromSeconds(15));
        Assert.Equal(RebalancePhase.OwnerTransferred, g3.Phase);
        Assert.Equal(3L, g3.NewEpoch);
        var g4 = await cluster.CompleteRebalanceAsync("op-g1", p0, 3);
        Assert.Equal(RebalancePhase.Active, g4.Phase);
        Assert.NotNull(g4.CompletedAtUtc);

        // New owner claims with epoch 3; old epoch 2 rejected!
        Assert.Empty(await frontier.ClaimBatchAsync(run.RunId, p0, ownerB, 5, TimeSpan.FromSeconds(30), expectedPartitionOwnerEpoch: 2));
        var claimed = await frontier.ClaimBatchAsync(run.RunId, p0, ownerA, 5, TimeSpan.FromSeconds(30), expectedPartitionOwnerEpoch: 3);
        Assert.Single(claimed);

        // Forced takeover after lease expiry (epoch 3 -> 4).
        clock.Advance(TimeSpan.FromSeconds(20));
        var forced = await cluster.ForceFenceExpiredPartitionAsync("op-f1", p0, ownerB, TimeSpan.FromSeconds(30));
        Assert.Equal(RebalancePhase.Recovering, forced.Phase);
        Assert.Equal(4L, forced.NewEpoch);
        Assert.True(forced.IsForced);

        // Old owner commit with stale epoch 3 is FencedRejected!
        var staleCommit = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            p0,
            run.Revision,
            [new CommitBatchItem(claimed[0].TaskId, claimed[0].LeaseEpoch, ownerA, TaskExecutionOutcome.Succeeded(), "idem-stale")],
            PartitionOwnerEpoch: 3));
        Assert.False(staleCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, staleCommit[0].Status);

        var forcedDone = await cluster.CompleteRebalanceAsync("op-f1", p0, 4);
        Assert.Equal(RebalancePhase.Active, forcedDone.Phase);
    }

    [Fact]
    public async Task SqliteWal_NullLeaseAndRecoveringFence_MidRebalanceAcquireBlock_BoundHeadroomAndLiveness_SupersededResume_AndPluginParity_WP08_02_04_06_08_09()
    {
        using var env = new TempSqliteDb();
        var clock = new ControllableClock(new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        using var frontier = new SqliteFrontierStore(opts, clock);
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();
        var cpStore = frontier.CreateControlPlaneStore();
        var rebalancer = new PartitionRebalanceCoordinator(cluster, clock);

        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            new TenantId("t-reg"),
            new SolutionId("s-reg"),
            new SpiderId("sp-reg"),
            new PackageVersionKey("pkg-reg", "1.0.0", "sha256:reg"),
            "idem-sqlite-reg"));

        var pNull = new PartitionId(11);
        var pRec = new PartitionId(12);
        var w1 = new WorkerId("w-reg-1");
        var w2 = new WorkerId("w-reg-2");

        await frontier.SubmitAsync(run.RunId, pNull, [new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.n", inputPayloadUtf8: "n1"u8.ToArray()))]);
        await frontier.SubmitAsync(run.RunId, pRec, [new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.r", inputPayloadUtf8: "r1"u8.ToArray()))]);

        // WP08-02: Partition with NULL lease_until_utc MUST reject both ClaimBatchAsync and CommitBatchAsync!
        await using (var rawConn = new SqliteConnection(opts.ConnectionString))
        {
            await rawConn.OpenAsync();
            await using var cmd = rawConn.CreateCommand();
            cmd.CommandText =
                "INSERT INTO cluster_partition (partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until_utc, phase, status, updated_at_utc) VALUES (11, 1, 'shard-0', 'w-reg-1', 1, NULL, 0, 'Active', 0);";
            await cmd.ExecuteNonQueryAsync();
        }

        Assert.Empty(await frontier.ClaimBatchAsync(run.RunId, pNull, w1, 5, TimeSpan.FromSeconds(30), expectedPartitionOwnerEpoch: 1));
        var unfencedClaim = await frontier.ClaimBatchAsync(run.RunId, pNull, w1, 5, TimeSpan.FromSeconds(30));
        Assert.Single(unfencedClaim);
        var nullLeaseCommit = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId, pNull, run.Revision,
            [new CommitBatchItem(unfencedClaim[0].TaskId, unfencedClaim[0].LeaseEpoch, w1, TaskExecutionOutcome.Succeeded(), "idem-null-lease")],
            PartitionOwnerEpoch: 1));
        Assert.False(nullLeaseCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, nullLeaseCommit[0].Status);

        // WP08-02 & WP08-04 & WP08-08: Mid-rebalance TryAcquirePartitionAsync refused; Recovering commit rejected;
        // superseded Expired rebalance resume throws cleanly; expired Draining rebalance transitions to :forced!
        var pRecLease = await cluster.TryAcquirePartitionAsync(pRec, w1, TimeSpan.FromSeconds(10));
        Assert.NotNull(pRecLease);
        var claimedRec = await frontier.ClaimBatchAsync(run.RunId, pRec, w1, 5, TimeSpan.FromSeconds(30), expectedPartitionOwnerEpoch: 1);
        Assert.Single(claimedRec);

        var opDrain = await cluster.BeginGracefulRebalanceAsync("op-drain-exp", pRec, w1, 1, w2);
        Assert.Equal(RebalancePhase.Draining, opDrain.Phase);

        // WP08-04: TryAcquirePartitionAsync MUST refuse to steal a Draining partition (even after lease expires)!
        clock.Advance(TimeSpan.FromSeconds(15));
        Assert.Null(await cluster.TryAcquirePartitionAsync(pRec, w2, TimeSpan.FromSeconds(30)));

        // WP08-08: Resuming an expired graceful Draining rebalance transitions cleanly to forced takeover using ":forced"!
        var resumedForced = await rebalancer.ResumeIncompleteRebalanceAsync("op-drain-exp", TimeSpan.FromSeconds(30), frontier);
        Assert.Equal("op-drain-exp:forced", resumedForced.OperationId);
        Assert.Equal(RebalancePhase.Active, resumedForced.Phase);
        Assert.Equal(2L, resumedForced.NewEpoch);

        // Original op-drain-exp is now closed as superseded Expired -> resuming it again MUST throw InvalidOperationException (no 23505/PK crash)!
        var oldSuperseded = await cluster.GetRebalanceOperationAsync("op-drain-exp");
        Assert.Equal(RebalancePhase.Expired, oldSuperseded!.Phase);
        Assert.NotNull(oldSuperseded.CompletedAtUtc);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            rebalancer.ResumeIncompleteRebalanceAsync("op-drain-exp", TimeSpan.FromSeconds(30), frontier).AsTask());

        // WP08-02: Enter Recovering on pRec -> commit with matching NEW epoch MUST still be FencedRejected until Active!
        clock.Advance(TimeSpan.FromSeconds(35));
        var recOp = await cluster.ForceFenceExpiredPartitionAsync("op-rec-check", pRec, w2, TimeSpan.FromSeconds(30));
        Assert.Equal(RebalancePhase.Recovering, recOp.Phase);
        Assert.Equal(3L, recOp.NewEpoch);
        var recCommit = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId, pRec, run.Revision,
            [new CommitBatchItem(claimedRec[0].TaskId, claimedRec[0].LeaseEpoch, w1, TaskExecutionOutcome.Succeeded(), "idem-rec-reject")],
            PartitionOwnerEpoch: 3));
        Assert.False(recCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, recCommit[0].Status);
        await cluster.CompleteRebalanceAsync("op-rec-check", pRec, 3);

        // WP08-06: Bound reservation continues occupying headroom AFTER TTL elapses; BindReservation fails on Draining worker!
        var cap = new WorkerCapacitySnapshot(2, 2, 0, 0, 1024, 1024, 1024, 0, 0.0, clock.GetUtcNow());
        await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
            new WorkerRegistration(w1, 1, WorkerState.Active, "z1", ["http"], [], clock.GetUtcNow(), 1),
            "p-res", cap, new Dictionary<string, string>(), ["v1"]));

        var rBoundReq = new PlacementRequest("req-bound-ttl", "p-res", [], null, null, null, 700, 0, 0, 1, 1, 0, 0, TimeSpan.FromSeconds(5));
        var rBound = await cluster.TryReserveCapacityAsync(rBoundReq, w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.NotNull(rBound);
        var boundOk = await cluster.BindReservationAsync(rBound!.ReservationId);
        Assert.NotNull(boundOk);
        Assert.True(boundOk!.Bound);

        // Advance past reservation TTL (keeping worker telemetry fresh) -> bound reservation STILL occupies 700 bytes so 500-byte req fails!
        clock.Advance(TimeSpan.FromSeconds(10));
        await cluster.HeartbeatNodeAsync(w1, 1, 2, WorkerState.Active, cap with { TelemetryObservedAtUtc = clock.GetUtcNow() });
        var rOverflow = await cluster.TryReserveCapacityAsync(
            rBoundReq with { RequestId = "req-overflow-after-ttl", MinMemoryBytes = 500 },
            w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.Null(rOverflow);

        // Reserve 200 bytes (fits in remaining 324 bytes), transition w1 -> Draining -> BindReservationAsync MUST return null!
        var rDraining = await cluster.TryReserveCapacityAsync(
            rBoundReq with { RequestId = "req-bind-draining", MinMemoryBytes = 200 },
            w1, 1, new PolicyRevision(1), TimeSpan.FromSeconds(60));
        Assert.NotNull(rDraining);
        await cluster.TransitionWorkerStateAsync(w1, 1, WorkerState.Draining);
        Assert.Null(await cluster.BindReservationAsync(rDraining!.ReservationId));

        // WP08-09: ControlPlaneStore <-> ClusterStateStore schema parity for plugin_versions_json & partition phase/status!
        await cpStore.UpsertWorkerNodeAsync(new WorkerNodeView(
            new WorkerId("w-parity"),
            Incarnation: 1,
            WorkerState.Active,
            Role: "worker",
            Zone: "z1",
            Capabilities: ["http"],
            PluginVersions: ["pkg.parity@2.0.0#sha256:par200", "pkg.legacy@1.0.0"],
            LastSeenUtc: clock.GetUtcNow(),
            TelemetrySequence: 5));
        var fromCluster = await cluster.GetWorkerNodeAsync(new WorkerId("w-parity"));
        Assert.NotNull(fromCluster);
        Assert.Equal(2, fromCluster!.Registration.PluginVersions.Count);
        Assert.Contains(new PackageVersionKey("pkg.parity", "2.0.0", "sha256:par200"), fromCluster.Registration.PluginVersions);
        var fromCp = await cpStore.GetWorkerNodeAsync(new WorkerId("w-parity"));
        Assert.Contains("pkg.parity@2.0.0#sha256:par200", fromCp!.PluginVersions);
        Assert.Contains("pkg.legacy@1.0.0", fromCp.PluginVersions);

        await cpStore.UpsertPartitionOwnershipAsync(new PartitionOwnershipView(
            new PartitionId(99), new ShardId("shard-0"), 1, w1, 2, clock.GetUtcNow().AddMinutes(5), RebalancePhase.Draining));
        var partFromCluster = await cluster.GetPartitionAsync(new PartitionId(99));
        Assert.Equal(RebalancePhase.Draining, partFromCluster!.Phase);
    }

    private sealed class TempSqliteDb : IDisposable
    {
        private readonly string _dir;

        public TempSqliteDb()
        {
            _dir = Path.Combine(Path.GetTempPath(), $"crawler-v7-cluster-contract-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_dir);
            DbPath = Path.Combine(_dir, "cluster.db");
        }

        public string DbPath { get; }

        public void Dispose()
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            try
            {
                if (Directory.Exists(_dir))
                {
                    Directory.Delete(_dir, recursive: true);
                }
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }

    private sealed class ControllableClock(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }
}
