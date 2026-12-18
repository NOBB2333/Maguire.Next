using System.Collections.Concurrent;
using System.Text;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Drain;
using Crawler.Cluster.Grpc;
using Crawler.Cluster.Grpc.V1;
using Crawler.Cluster.Rebalance;
using Crawler.Persistence.PostgreSql;
using Xunit;

namespace Crawler.Tests.Fault;

public sealed class ClusterRebalanceFaultInjectionTests(FaultPostgresContainerFixture pgFixture)
    : IClassFixture<FaultPostgresContainerFixture>
{
    private readonly FaultPostgresContainerFixture _pgFixture = pgFixture;

    [Theory]
    [InlineData("after_draining", false, 1501)]
    [InlineData("after_checkpointed", false, 1502)]
    [InlineData("after_owner_transferred", false, 1503)]
    [InlineData("after_fenced", true, 1504)]
    [InlineData("after_recovering", true, 1505)]
    public async Task R15_EveryStepRebalanceFaultInjection_RealPostgres16_ZeroDualOwnersZeroStaleWritesZeroLostTasks(
        string crashStage,
        bool isForcedPath,
        int partitionNumber)
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();
        var rebalancer = new PartitionRebalanceCoordinator(cluster);

        var partition = new PartitionId(partitionNumber);
        var oldOwner = new WorkerId($"old-owner-{partitionNumber}");
        var newOwner = new WorkerId($"new-owner-{partitionNumber}");
        var tenant = new TenantId("tenant-r15");
        var pkg = new PackageVersionKey("pkg-r15", "1.0.0", "sha256:r15");

        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenant,
            new SolutionId("sol-r15"),
            new SpiderId("sp-r15"),
            pkg,
            $"idem-r15-{crashStage}-{Guid.NewGuid():N}"));

        // Submit 20 tasks onto dedicated partition.
        const int totalTasks = 20;
        var submissions = Enumerable.Range(1, totalTasks)
            .Select(i => new TaskSubmissionItem(new TaskSpec(
                TaskKind.Operation,
                operationId: "op.r15",
                sourceId: "src-r15",
                businessKey: $"r15-{partitionNumber}-{i:D3}",
                inputPayloadUtf8: Encoding.UTF8.GetBytes($"r15-{partitionNumber}-{i:D3}"))))
            .ToArray();
        var subAcks = await frontier.SubmitAsync(run.RunId, partition, submissions);
        Assert.Equal(totalTasks, subAcks.Count(static a => a.Accepted));

        // Acquire initial partition lease with a comfortable 30s TTL so setup never races parallel CI CPU load.
        var initialLease = await cluster.TryAcquirePartitionAsync(partition, oldOwner, TimeSpan.FromSeconds(30));
        Assert.NotNull(initialLease);
        var oldEpoch = initialLease!.OwnerEpoch;
        Assert.Equal(1L, oldEpoch);

        // Old owner claims 4 tasks BEFORE transfer/expiry (short task lease on forced path so they expire cleanly).
        var taskLeaseTtl = isForcedPath ? TimeSpan.FromMilliseconds(350) : TimeSpan.FromSeconds(30);
        var preClaimed = await frontier.ClaimBatchAsync(
            run.RunId,
            partition,
            oldOwner,
            4,
            taskLeaseTtl,
            expectedPartitionOwnerEpoch: oldEpoch);
        Assert.Equal(4, preClaimed.Count);

        if (isForcedPath)
        {
            // Deterministically shorten partition lease to 350ms AFTER pre-claims succeed, then wait past PG clock_timestamp() expiry!
            Assert.True(await cluster.RenewPartitionAsync(partition, oldOwner, oldEpoch, TimeSpan.FromMilliseconds(350)));
            await Task.Delay(550);
        }

        var opId = $"op-r15-{crashStage}-{Guid.NewGuid():N}";
        var staleClaimsAccepted = 0;
        var staleCommitsAccepted = 0;
        var dualActiveOwners = 0;

        // Launch concurrent attacker storm where oldOwner hammers ClaimBatchAsync and CommitBatchAsync using oldEpoch
        // during the live transition AND across the injected crash, directly stressing `cluster.partition FOR SHARE`!
        using var stormCts = new CancellationTokenSource();
        var stormReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Task<int> AttackLoopAsync() => Task.Run(async () =>
        {
            stormReady.TrySetResult();
            var attempts = 0;
            while (!stormCts.IsCancellationRequested)
            {
                attempts++;
                // Attempt stale-epoch ClaimBatchAsync (only allowed if partition is STILL Active at oldEpoch!).
                var claimed = await frontier.ClaimBatchAsync(
                    run.RunId,
                    partition,
                    oldOwner,
                    2,
                    TimeSpan.FromSeconds(10),
                    expectedPartitionOwnerEpoch: oldEpoch);

                if (claimed.Count > 0)
                {
                    var pState = await cluster.GetPartitionAsync(partition);
                    if (pState is null || pState.OwnerEpoch != oldEpoch || pState.Phase != RebalancePhase.Active)
                    {
                        Interlocked.Add(ref staleClaimsAccepted, claimed.Count);
                    }

                    // Release any legitimately pre-rebalance claimed tasks cleanly so they aren't leaked.
                    await frontier.ReleaseAsync(
                        oldOwner,
                        claimed.Select(static c => new LeaseRenewalItem(c.TaskId, c.LeaseEpoch)).ToArray());
                }

                // Check partition invariant: never 2 owners, and epoch never regresses.
                var snap = await cluster.GetPartitionAsync(partition);
                if (snap is not null && snap.OwnerEpoch < oldEpoch)
                {
                    Interlocked.Increment(ref dualActiveOwners);
                }

                await Task.Delay(10);
            }

            return attempts;
        });

        // Inject simulated process crash at the EXACT target phase!
        if (!isForcedPath)
        {
            await Assert.ThrowsAsync<IOException>(async () =>
                await rebalancer.ExecuteGracefulTransferAsync(
                    opId,
                    partition,
                    oldOwner,
                    oldEpoch,
                    newOwner,
                    TimeSpan.FromSeconds(30),
                    checkpointCallback: (_, _) => ValueTask.FromResult("""{"cursor":"cp-1"}"""),
                    faultHook: (stage, _) =>
                    {
                        if (stage == crashStage)
                        {
                            throw new IOException($"Simulated crash at '{stage}'.");
                        }

                        return ValueTask.CompletedTask;
                    }));
        }
        else
        {
            await Assert.ThrowsAsync<IOException>(async () =>
                await rebalancer.ExecuteForcedTakeoverAsync(
                    opId,
                    partition,
                    newOwner,
                    TimeSpan.FromSeconds(30),
                    frontier,
                    faultHook: (stage, _) =>
                    {
                        if (stage == crashStage)
                        {
                            throw new IOException($"Simulated crash at '{stage}'.");
                        }

                        return ValueTask.CompletedTask;
                    }));
        }

        // Verify exact crashed phase persisted in PostgreSQL!
        var crashedOp = await cluster.GetRebalanceOperationAsync(opId);
        Assert.NotNull(crashedOp);
        var expectedCrashedPhase = crashStage switch
        {
            "after_draining" => RebalancePhase.Draining,
            "after_checkpointed" => RebalancePhase.Checkpointed,
            "after_owner_transferred" => RebalancePhase.OwnerTransferred,
            "after_fenced" => RebalancePhase.Fenced,
            "after_recovering" => RebalancePhase.Recovering,
            _ => throw new ArgumentOutOfRangeException(nameof(crashStage)),
        };
        Assert.Equal(expectedCrashedPhase, crashedOp!.Phase);

        // While crashed at expectedCrashedPhase:
        // 0. WP08-04: TryAcquirePartitionAsync MUST refuse to steal a partition mid-rebalance in EVERY crashed phase!
        Assert.Null(await cluster.TryAcquirePartitionAsync(partition, newOwner, TimeSpan.FromSeconds(30)));

        // 1. Old owner ClaimBatchAsync with oldEpoch MUST be REJECTED in EVERY crashed phase!
        var claimWhileCrashed = await frontier.ClaimBatchAsync(
            run.RunId,
            partition,
            oldOwner,
            5,
            TimeSpan.FromSeconds(10),
            expectedPartitionOwnerEpoch: oldEpoch);
        Assert.Empty(claimWhileCrashed);

        // 2. Old owner CommitBatchAsync with oldEpoch:
        //    - During `after_draining`, graceful drain permits legitimate in-flight completion (oldEpoch still matches);
        //      we test a stale epoch (oldEpoch - 1) MUST be rejected, and release remaining preClaimed tasks before resuming.
        //    - During `after_checkpointed`, `after_owner_transferred`, `after_fenced`, `after_recovering`:
        //      oldEpoch commit MUST BE REJECTED (`FencedRejected`)!
        var commitProbeEpoch = crashStage == "after_draining" ? oldEpoch - 1 : oldEpoch;
        var staleProbeAcks = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            preClaimed.Select(t => new CommitBatchItem(
                t.TaskId,
                t.LeaseEpoch,
                oldOwner,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission($"stale-{t.TaskId}", "Stale", 1, "{}"u8.ToArray())])),
                $"idem-stale-{t.TaskId}")).ToArray(),
            PartitionOwnerEpoch: commitProbeEpoch));
        Assert.All(staleProbeAcks, static a =>
        {
            Assert.False(a.Accepted);
            Assert.Equal(CommitItemStatus.FencedRejected, a.Status);
        });

        // 3. WP08-02: During `after_owner_transferred` and `after_recovering`, even a commit using the NEW epoch (oldEpoch + 1)
        //    MUST be FencedRejected until CompleteRebalanceAsync transitions the partition to Active!
        if (crashStage is "after_owner_transferred" or "after_recovering")
        {
            var prematureNewEpochAcks = await frontier.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [new CommitBatchItem(
                    preClaimed[0].TaskId,
                    preClaimed[0].LeaseEpoch,
                    oldOwner,
                    TaskExecutionOutcome.Succeeded(),
                    $"idem-premature-{preClaimed[0].TaskId}")],
                PartitionOwnerEpoch: oldEpoch + 1));
            Assert.Single(prematureNewEpochAcks);
            Assert.False(prematureNewEpochAcks[0].Accepted);
            Assert.Equal(CommitItemStatus.FencedRejected, prematureNewEpochAcks[0].Status);
        }

        // For graceful path, release the 4 in-flight tasks that oldOwner voluntarily drained before transfer completes.
        if (!isForcedPath)
        {
            await frontier.ReleaseAsync(
                oldOwner,
                preClaimed.Select(static t => new LeaseRenewalItem(t.TaskId, t.LeaseEpoch)).ToArray());
        }

        // Start concurrent old-owner storm WHILE resuming the crashed rebalance journal!
        var attackTask = AttackLoopAsync();
        await stormReady.Task;

        var resumed = await rebalancer.ResumeIncompleteRebalanceAsync(
            opId,
            TimeSpan.FromSeconds(30),
            frontier);
        Assert.Equal(RebalancePhase.Active, resumed.Phase);
        Assert.Equal(oldEpoch + 1, resumed.NewEpoch);
        Assert.NotNull(resumed.CompletedAtUtc);

        // After recovery, old owner hammers CommitBatchAsync with oldEpoch -> ALL MUST BE REJECTED!
        var postRecoveryStaleCommits = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            preClaimed.Select(t => new CommitBatchItem(
                t.TaskId,
                t.LeaseEpoch,
                oldOwner,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission($"post-stale-{t.TaskId}", "Stale", 1, "{}"u8.ToArray())])),
                $"idem-post-stale-{t.TaskId}")).ToArray(),
            PartitionOwnerEpoch: oldEpoch));
        foreach (var ack in postRecoveryStaleCommits)
        {
            if (ack.Accepted)
            {
                Interlocked.Increment(ref staleCommitsAccepted);
            }
        }

        stormCts.Cancel();
        var stormIterations = await attackTask;
        Assert.True(stormIterations > 0);
        Assert.Equal(0, dualActiveOwners);
        Assert.Equal(0, staleClaimsAccepted);
        Assert.Equal(0, staleCommitsAccepted);

        // Verify partition is strictly owned by newOwner at newEpoch = oldEpoch + 1!
        var activePart = await cluster.GetPartitionAsync(partition);
        Assert.NotNull(activePart);
        Assert.Equal(newOwner, activePart!.OwnerId);
        Assert.Equal(oldEpoch + 1, activePart.OwnerEpoch);
        Assert.Equal(RebalancePhase.Active, activePart.Phase);

        // New owner claims & completes ALL 20 tasks cleanly -> 0 lost tasks, 0 duplicate durable side effects!
        var completedCount = 0;
        while (true)
        {
            var batch = await frontier.ClaimBatchAsync(
                run.RunId,
                partition,
                newOwner,
                10,
                TimeSpan.FromSeconds(30),
                expectedPartitionOwnerEpoch: activePart.OwnerEpoch);
            if (batch.Count == 0)
            {
                break;
            }

            var commits = batch.Select(t =>
            {
                var key = Encoding.UTF8.GetString(t.Spec.InputPayloadUtf8.Span);
                var res = new ResultEmission($"golden:{key}", "GoldenR15", 1, Encoding.UTF8.GetBytes(key), key);
                return new CommitBatchItem(
                    t.TaskId,
                    t.LeaseEpoch,
                    newOwner,
                    TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [res])),
                    $"idem-new-{t.TaskId}-{t.LeaseEpoch}");
            }).ToArray();

            var acks = await frontier.CommitBatchAsync(
                new CommitBatchRequest(run.RunId, partition, run.Revision, commits, PartitionOwnerEpoch: activePart.OwnerEpoch));
            Assert.All(acks, static a => Assert.True(a.Accepted));
            completedCount += acks.Count;
        }

        Assert.Equal(totalTasks, completedCount);
        var finalResults = await frontier.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: 100));
        Assert.Equal(totalTasks, finalResults.Count);
        Assert.Equal(totalTasks, finalResults.Select(static r => r.ResultKey).Distinct(StringComparer.Ordinal).Count());
        Assert.All(finalResults, static r => Assert.StartsWith("golden:", r.ResultKey, StringComparison.Ordinal));
    }

    [Fact]
    public async Task R07_GracefulAndTimeoutWorkerDrain_RealPostgres16_StopsNewClaimsCommitsFastReleasesStalledZeroLoss()
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();
        var rpcHandler = new ClusterNodeRpcHandler(cluster, frontier);
        var drainCoordinator = new WorkerDrainCoordinator(cluster);

        var tenant = new TenantId("tenant-r07");
        var pkg = new PackageVersionKey("pkg-r07", "1.0.0", "sha256:r07");
        var partition = new PartitionId(1506);
        var worker1 = new WorkerId($"w-r07-1-{Guid.NewGuid():N}"[..24]);
        var worker2 = new WorkerId($"w-r07-2-{Guid.NewGuid():N}"[..24]);

        await RegisterActiveWorkerAsync(cluster, worker1, 1);
        await RegisterActiveWorkerAsync(cluster, worker2, 1);
        var lease = await cluster.TryAcquirePartitionAsync(partition, worker1, TimeSpan.FromSeconds(60));
        Assert.NotNull(lease);

        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenant, new SolutionId("sol-r07"), new SpiderId("sp-r07"), pkg, $"idem-r07-{Guid.NewGuid():N}"));

        // Submit 10 tasks (6 for graceful drain + 4 for timeout drain).
        var items = Enumerable.Range(1, 10)
            .Select(i => new TaskSubmissionItem(new TaskSpec(
                TaskKind.Operation, operationId: "op.r07", sourceId: "src", businessKey: $"r07-{i:D2}", inputPayloadUtf8: Encoding.UTF8.GetBytes($"r07-{i:D2}"))))
            .ToArray();
        await frontier.SubmitAsync(run.RunId, partition, items);

        // === Scenario A: Graceful Drain ===
        // Worker 1 pulls 6 tasks, begins drain -> PullTasks immediately blocked -> finishes & commits all 6 -> Offline cleanly!
        var pullA = await rpcHandler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            HasOwnerEpoch = true,
            OwnerEpoch = lease!.OwnerEpoch,
            WorkerId = worker1.Value,
            WorkerIncarnation = 1,
            Credits = 6,
            MaxBatch = 6,
            LeaseDurationMs = 30_000,
        });
        Assert.Equal(6, pullA.Tasks.Count);

        var inFlightA = new ConcurrentDictionary<long, LeaseRenewalItem>(
            pullA.Tasks.Select(static t => KeyValuePair.Create(t.TaskId, new LeaseRenewalItem(new GlobalTaskId(t.TaskId), new AttemptEpoch(t.LeaseEpoch)))));

        // Background completion of the 6 fast in-flight tasks within 150ms.
        var finishFastTask = Task.Run(async () =>
        {
            await Task.Delay(120);
            var commits = pullA.Tasks.Select(t => new CommitBatchItem(
                new GlobalTaskId(t.TaskId),
                new AttemptEpoch(t.LeaseEpoch),
                worker1,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission($"res-r07-{t.TaskId}", "R07", 1, "{}"u8.ToArray())])),
                $"idem-r07-{t.TaskId}")).ToArray();
            var acks = await frontier.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, run.Revision, commits, lease.OwnerEpoch));
            Assert.All(acks, static a => Assert.True(a.Accepted));
            inFlightA.Clear();
        });

        var drainA = await drainCoordinator.DrainWorkerAsync(
            worker1,
            incarnation: 1,
            maxDrainTimeout: TimeSpan.FromSeconds(5),
            getActiveLeasesAsync: async ct =>
            {
                // Verify while Draining, new PullTasks from worker1 is IMMEDIATELY REJECTED!
                var blockedPull = await rpcHandler.PullTasksAsync(new PullTasksRequest
                {
                    RunId = run.RunId.Value,
                    PartitionId = partition.Value,
                    HasOwnerEpoch = true,
                    OwnerEpoch = lease.OwnerEpoch,
                    WorkerId = worker1.Value,
                    WorkerIncarnation = 1,
                    Credits = 4,
                    MaxBatch = 4,
                    LeaseDurationMs = 30_000,
                }, ct);
                Assert.Empty(blockedPull.Tasks);
                Assert.NotEmpty(blockedPull.RejectedReason);
                return inFlightA.Values.ToArray();
            },
            frontierStore: frontier);

        await finishFastTask;
        Assert.True(drainA.CompletedGracefully);
        Assert.Equal(0, drainA.ReleasedLeaseCount);
        Assert.Equal(WorkerState.Offline, drainA.FinalState);

        // === Scenario B: Timeout Drain ===
        // Worker 1 restarts as incarnation 2, claims remaining 4 tasks (2 fast commit, 2 stall past timeout)!
        await RegisterActiveWorkerAsync(cluster, worker1, incarnation: 2);
        var pullB = await rpcHandler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            HasOwnerEpoch = true,
            OwnerEpoch = lease.OwnerEpoch,
            WorkerId = worker1.Value,
            WorkerIncarnation = 2,
            Credits = 4,
            MaxBatch = 4,
            LeaseDurationMs = 30_000,
        });
        Assert.Equal(4, pullB.Tasks.Count);

        // Commit 2 fast tasks right away; leave 2 tasks stalled in flight!
        var fast2 = pullB.Tasks.Take(2).ToArray();
        var stalled2 = pullB.Tasks.Skip(2).ToArray();
        var fastCommits = fast2.Select(t => new CommitBatchItem(
            new GlobalTaskId(t.TaskId),
            new AttemptEpoch(t.LeaseEpoch),
            worker1,
            TaskExecutionOutcome.Succeeded(new CrawlEffects(
                results: [new ResultEmission($"res-r07-{t.TaskId}", "R07", 1, "{}"u8.ToArray())])),
            $"idem-r07-b-{t.TaskId}")).ToArray();
        var fastAcks = await frontier.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, run.Revision, fastCommits, lease.OwnerEpoch));
        Assert.All(fastAcks, static a => Assert.True(a.Accepted));

        var remainingStalled = stalled2
            .Select(static t => new LeaseRenewalItem(new GlobalTaskId(t.TaskId), new AttemptEpoch(t.LeaseEpoch)))
            .ToArray();

        // Drain with short timeout (150ms) -> releases the 2 stalled leases cleanly back to Ready -> Worker 1 Offline!
        var drainB = await drainCoordinator.DrainWorkerAsync(
            worker1,
            incarnation: 2,
            maxDrainTimeout: TimeSpan.FromMilliseconds(150),
            getActiveLeasesAsync: _ => ValueTask.FromResult<IReadOnlyList<LeaseRenewalItem>>(remainingStalled),
            frontierStore: frontier);

        Assert.False(drainB.CompletedGracefully);
        Assert.Equal(2, drainB.ReleasedLeaseCount);
        Assert.Equal(0, drainB.RemainingActiveLeaseCount);
        Assert.Equal(WorkerState.Offline, drainB.FinalState);

        // Worker 2 claims & completes the 2 safely released tasks -> 10/10 golden results, 0 lost confirmed tasks!
        var w2Pull = await rpcHandler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            HasOwnerEpoch = true,
            OwnerEpoch = lease.OwnerEpoch,
            WorkerId = worker2.Value,
            WorkerIncarnation = 1,
            Credits = 10,
            MaxBatch = 10,
            LeaseDurationMs = 30_000,
        });
        Assert.Equal(2, w2Pull.Tasks.Count);

        var w2Commits = w2Pull.Tasks.Select(t => new CommitBatchItem(
            new GlobalTaskId(t.TaskId),
            new AttemptEpoch(t.LeaseEpoch),
            worker2,
            TaskExecutionOutcome.Succeeded(new CrawlEffects(
                results: [new ResultEmission($"res-r07-{t.TaskId}", "R07", 1, "{}"u8.ToArray())])),
            $"idem-r07-w2-{t.TaskId}")).ToArray();
        var w2Acks = await frontier.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, run.Revision, w2Commits, lease.OwnerEpoch));
        Assert.All(w2Acks, static a => Assert.True(a.Accepted));

        var allResults = await frontier.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: 50));
        Assert.Equal(10, allResults.Count);
        Assert.Equal(10, allResults.Select(static r => r.ResultKey).Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task W16_CoordinatorLossAndWorkerIncarnationRestart_RealPostgres16_ZeroLostConfirmedTasksAndStaleIncarnationRejected()
    {
        await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString });
        await frontier.MigrateAsync();
        var cluster = frontier.CreateClusterStateStore();
        var rpcHandler = new ClusterNodeRpcHandler(cluster, frontier);
        var rebalancer = new PartitionRebalanceCoordinator(cluster);

        var partition = new PartitionId(1507);
        var coord1 = new WorkerId("coord-primary-w16");
        var coord2 = new WorkerId("coord-standby-w16");
        var worker = new WorkerId($"w-w16-{Guid.NewGuid():N}"[..24]);
        var tenant = new TenantId("tenant-w16");
        var pkg = new PackageVersionKey("pkg-w16", "1.0.0", "sha256:w16");

        // 1. Register Worker incarnation 1 via RPC and Coordinator 1 acquires partition 1507 with a comfortable 30s TTL for setup.
        var reg1 = await rpcHandler.RegisterWorkerAsync(new RegisterWorkerRequest
        {
            WorkerId = worker.Value,
            Incarnation = 1,
            Zone = "az-1",
            PoolId = "pool-w16",
            InitialState = (int)WorkerState.Active,
            TelemetrySequence = 1,
        });
        Assert.True(reg1.Accepted);

        var lease1 = await cluster.TryAcquirePartitionAsync(partition, coord1, TimeSpan.FromSeconds(30));
        Assert.NotNull(lease1);
        Assert.Equal(1L, lease1!.OwnerEpoch);

        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenant, new SolutionId("sol-w16"), new SpiderId("sp-w16"), pkg, $"idem-w16-{Guid.NewGuid():N}"));

        // Submit 12 tasks; Worker incarnation 1 completes 4 tasks, claims 4 more (short lease 350ms), then BOTH Coord 1 & Worker inc 1 crash!
        await frontier.SubmitAsync(
            run.RunId,
            partition,
            Enumerable.Range(1, 12)
                .Select(i => new TaskSubmissionItem(new TaskSpec(
                    TaskKind.Operation, operationId: "op.w16", sourceId: "src", businessKey: $"w16-{i:D2}", inputPayloadUtf8: Encoding.UTF8.GetBytes($"w16-{i:D2}"))))
                .ToArray());

        var first4 = await rpcHandler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            HasOwnerEpoch = true,
            OwnerEpoch = 1,
            WorkerId = worker.Value,
            WorkerIncarnation = 1,
            Credits = 4,
            MaxBatch = 4,
            LeaseDurationMs = 10_000,
        });
        Assert.Equal(4, first4.Tasks.Count);

        var commitFirst4 = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            first4.Tasks.Select(t => new CommitBatchItem(
                new GlobalTaskId(t.TaskId),
                new AttemptEpoch(t.LeaseEpoch),
                worker,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission($"w16-res-{t.TaskId}", "W16", 1, "{}"u8.ToArray())])),
                $"idem-w16-first-{t.TaskId}")).ToArray(),
            PartitionOwnerEpoch: 1));
        Assert.All(commitFirst4, static a => Assert.True(a.Accepted));

        // Claim 4 more tasks with short 350ms lease -> then shorten partition lease to 350ms and simulate sudden crash of BOTH Coord 1 & Worker inc 1!
        var crashed4 = await rpcHandler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            HasOwnerEpoch = true,
            OwnerEpoch = 1,
            WorkerId = worker.Value,
            WorkerIncarnation = 1,
            Credits = 4,
            MaxBatch = 4,
            LeaseDurationMs = 350,
        });
        Assert.Equal(4, crashed4.Tasks.Count);

        Assert.True(await cluster.RenewPartitionAsync(partition, coord1, 1, TimeSpan.FromMilliseconds(350)));

        // Wait past real PostgreSQL clock_timestamp() expiry for both Coordinator 1 partition lease and Worker 1 task leases!
        await Task.Delay(550);

        // 2. Standby Coordinator 2 fences expired partition 9 and recovers expired task leases (epoch 1 -> 2)!
        var takeover = await rebalancer.ExecuteForcedTakeoverAsync(
            "op-w16-coord-failover",
            partition,
            coord2,
            TimeSpan.FromSeconds(30),
            frontier);
        Assert.Equal(RebalancePhase.Active, takeover.Phase);
        Assert.Equal(2L, takeover.NewEpoch);

        // Old Coordinator 1 renewal with epoch 1 MUST be rejected!
        Assert.False(await cluster.RenewPartitionAsync(partition, coord1, 1, TimeSpan.FromSeconds(30)));

        // 3. Restarted Worker registers incarnation 2 via RPC!
        var reg2 = await rpcHandler.RegisterWorkerAsync(new RegisterWorkerRequest
        {
            WorkerId = worker.Value,
            Incarnation = 2,
            Zone = "az-1",
            PoolId = "pool-w16",
            InitialState = (int)WorkerState.Active,
            TelemetrySequence = 1,
        });
        Assert.True(reg2.Accepted);

        // ALL stale incarnation 1 requests (RegisterWorker, Heartbeat, PullTasks, CommitBatch) MUST BE REJECTED!
        var staleReg1 = await rpcHandler.RegisterWorkerAsync(new RegisterWorkerRequest
        {
            WorkerId = worker.Value,
            Incarnation = 1,
            Zone = "az-1",
            PoolId = "pool-w16",
            InitialState = (int)WorkerState.Active,
            TelemetrySequence = 99,
        });
        Assert.False(staleReg1.Accepted);

        var staleHb1 = await rpcHandler.HeartbeatAsync(new HeartbeatRequest
        {
            WorkerId = worker.Value,
            Incarnation = 1,
            TelemetrySequence = 50,
            State = (int)WorkerState.Active,
        });
        Assert.False(staleHb1.Accepted);

        var stalePull1 = await rpcHandler.PullTasksAsync(new PullTasksRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            HasOwnerEpoch = true,
            OwnerEpoch = 2,
            WorkerId = worker.Value,
            WorkerIncarnation = 1,
            Credits = 4,
            MaxBatch = 4,
            LeaseDurationMs = 10_000,
        });
        Assert.Empty(stalePull1.Tasks);
        Assert.NotEmpty(stalePull1.RejectedReason);

        var staleCommitReq1 = new CommitBatchGrpcRequest
        {
            RunId = run.RunId.Value,
            PartitionId = partition.Value,
            ExpectedRunRevision = run.Revision.Value,
            HasPartitionOwnerEpoch = true,
            PartitionOwnerEpoch = 2,
            WorkerId = worker.Value,
            WorkerIncarnation = 1,
        };
        staleCommitReq1.Items.Add(new CommitBatchItemProto
        {
            TaskId = crashed4.Tasks[0].TaskId,
            LeaseEpoch = crashed4.Tasks[0].LeaseEpoch,
            WorkerId = worker.Value,
            IdempotencyKey = "stale-inc1-commit",
            OutcomeKind = (int)TaskOutcomeKind.Succeeded,
        });
        var staleCommitResp1 = await rpcHandler.CommitBatchAsync(staleCommitReq1);
        Assert.Single(staleCommitResp1.Results);
        Assert.False(staleCommitResp1.Results[0].Accepted);
        Assert.Equal((int)CommitItemStatus.FencedRejected, staleCommitResp1.Results[0].Status);

        // 4. Worker incarnation 2 under Coordinator 2 (epoch 2) pulls & finishes ALL remaining 8 tasks (4 recovered + 4 fresh)!
        var recoveredAndRemaining = 0;
        while (true)
        {
            var pull2 = await rpcHandler.PullTasksAsync(new PullTasksRequest
            {
                RunId = run.RunId.Value,
                PartitionId = partition.Value,
                HasOwnerEpoch = true,
                OwnerEpoch = 2,
                WorkerId = worker.Value,
                WorkerIncarnation = 2,
                Credits = 10,
                MaxBatch = 10,
                LeaseDurationMs = 30_000,
            });
            if (pull2.Tasks.Count == 0)
            {
                break;
            }

            var commits = pull2.Tasks.Select(t => new CommitBatchItem(
                new GlobalTaskId(t.TaskId),
                new AttemptEpoch(t.LeaseEpoch),
                worker,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission($"w16-res-{t.TaskId}", "W16", 1, "{}"u8.ToArray())])),
                $"idem-w16-inc2-{t.TaskId}-{t.LeaseEpoch}")).ToArray();
            var acks = await frontier.CommitBatchAsync(
                new CommitBatchRequest(run.RunId, partition, run.Revision, commits, PartitionOwnerEpoch: 2));
            Assert.All(acks, static a => Assert.True(a.Accepted));
            recoveredAndRemaining += acks.Count;
        }

        Assert.Equal(8, recoveredAndRemaining);

        var finalResults = await frontier.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: 50));
        Assert.Equal(12, finalResults.Count);
        Assert.Equal(12, finalResults.Select(static r => r.ResultKey).Distinct(StringComparer.Ordinal).Count());
    }

    private static async Task RegisterActiveWorkerAsync(IClusterStateStore cluster, WorkerId workerId, long incarnation)
    {
        var now = DateTimeOffset.UtcNow;
        var cap = new WorkerCapacitySnapshot(4, 8, 2, 0, 1024 * 1024 * 1024, 10L * 1024 * 1024 * 1024, 100_000_000, 0, 0.0, now);
        await cluster.RegisterWorkerNodeAsync(new WorkerNodeDescriptor(
            new WorkerRegistration(workerId, incarnation, WorkerState.Active, "az-1", ["http"], [], now, 1),
            "default",
            cap,
            new Dictionary<string, string>(),
            ["v1"]));
    }
}
