using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.Coordination;
using Crawler.Frontier.Identity;
using Crawler.Frontier.Indexing;
using Crawler.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class FrontierStoreContractTests
{
    [Fact]
    public async Task SqliteWal_100SeedsMultiStageDynamicDiscovery_Produces400GoldenResults_R01_R02()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-100-seeds"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-1");

        // Also submit 2 Blocked tasks to verify honest Blocked accounting in FrontierProgressSnapshot.
        var blockedItems = new[]
        {
            new TaskSubmissionItem(MakeOpSpec("op.blocked", "blk-1"), InitialState: TaskState.Blocked),
            new TaskSubmissionItem(MakeOpSpec("op.blocked", "blk-2"), InitialState: TaskState.Blocked),
        };
        var blockedAck = await harness.Store.SubmitAsync(run.RunId, partition, blockedItems);
        Assert.All(blockedAck, static r => Assert.True(r.Accepted));

        // Submit 100 seeds.
        var seeds = Enumerable.Range(1, 100)
            .Select(i => new TaskSubmissionItem(MakeOpSpec("op.seed", $"seed-{i:D3}")))
            .ToArray();
        var seedAck = await harness.Store.SubmitAsync(run.RunId, partition, seeds);
        Assert.Equal(100, seedAck.Count);
        Assert.All(seedAck, static r => Assert.True(r.Accepted && r.TaskId is { IsValid: true }));

        var preProgress = await harness.Store.GetProgressAsync(run.RunId);
        Assert.Equal(102, preProgress.Discovered);
        Assert.Equal(102, preProgress.Admitted);
        Assert.Equal(2, preProgress.Blocked);
        Assert.Equal(100, preProgress.Ready);

        // Execute Stage 1 (100 seeds): each emits 1 seed result + fans out 3 child tasks -> 300 children.
        var seedsProcessed = 0;
        while (true)
        {
            var claimed = await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 25, TimeSpan.FromSeconds(60));
            if (claimed.Count == 0)
            {
                break;
            }

            var commits = new List<CommitBatchItem>(claimed.Count);
            foreach (var task in claimed)
            {
                var key = Encoding.UTF8.GetString(task.Spec.InputPayloadUtf8.Span);
                if (task.Spec.OperationId == "op.seed")
                {
                    seedsProcessed++;
                    var children = Enumerable.Range(1, 3)
                        .Select(c => MakeOpSpec("op.child", $"{key}:child-{c}"))
                        .ToArray();
                    var res = new ResultEmission(
                        $"res:{key}",
                        "SeedResult",
                        1,
                        Encoding.UTF8.GetBytes($"{{\"item\":\"{key}\"}}"),
                        businessKey: key);
                    var effects = new CrawlEffects(results: [res], childTasks: children);
                    commits.Add(new CommitBatchItem(
                        task.TaskId,
                        task.LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.Succeeded(effects),
                        $"idem-{task.TaskId}-{task.LeaseEpoch}"));
                }
                else
                {
                    var res = new ResultEmission(
                        $"res:{key}",
                        "ChildResult",
                        1,
                        Encoding.UTF8.GetBytes($"{{\"item\":\"{key}\"}}"),
                        businessKey: key);
                    var effects = new CrawlEffects(results: [res]);
                    commits.Add(new CommitBatchItem(
                        task.TaskId,
                        task.LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.Succeeded(effects),
                        $"idem-{task.TaskId}-{task.LeaseEpoch}"));
                }
            }

            var acks = await harness.Store.CommitBatchAsync(
                new CommitBatchRequest(run.RunId, partition, run.Revision, commits));
            Assert.All(acks, static a => Assert.True(a.Accepted && a.Status == CommitItemStatus.Accepted));
        }

        Assert.Equal(100, seedsProcessed);

        // Close and reopen SQLite file to verify full on-disk WAL durability (R01).
        await harness.DisposeAsync();
        await using var reopened = await env.OpenStoreAsync(migrate: false);

        var progress = await reopened.Store.GetProgressAsync(run.RunId);
        Assert.Equal(402, progress.Discovered);
        Assert.Equal(402, progress.Admitted);
        Assert.Equal(0, progress.Duplicate);
        Assert.Equal(2, progress.Blocked);
        Assert.Equal(0, progress.Ready);
        Assert.Equal(0, progress.Leased);
        Assert.Equal(400, progress.Succeeded);

        var allResults = await reopened.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: 500));
        Assert.Equal(400, allResults.Count);
        var distinctKeys = allResults.Select(static r => r.ResultKey).ToHashSet(StringComparer.Ordinal);
        Assert.Equal(400, distinctKeys.Count);
    }

    [Fact]
    public async Task SqliteWal_ConcurrentDuplicateSubmissions_20ParallelTasks_Exactly1Admitted_R10()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-dup-race"));
        var partition = new PartitionId(0);
        var sharedSpec = MakeOpSpec("op.dedup", "same-sku-999");

        var tasks = Enumerable.Range(0, 20)
            .Select(_ => Task.Run(async () => await harness.Store.SubmitAsync(
                run.RunId,
                partition,
                [new TaskSubmissionItem(sharedSpec)])))
            .ToArray();

        var allAcks = await Task.WhenAll(tasks);
        var flat = allAcks.SelectMany(static x => x).ToArray();

        Assert.Equal(1, flat.Count(static r => r.Accepted));
        Assert.Equal(19, flat.Count(static r => r.IsDuplicate && !r.Accepted));

        var acceptedId = flat.Single(static r => r.Accepted).TaskId;
        Assert.NotNull(acceptedId);
        Assert.All(flat, r => Assert.Equal(acceptedId, r.TaskId));

        var progress = await harness.Store.GetProgressAsync(run.RunId);
        Assert.Equal(20, progress.Discovered);
        Assert.Equal(1, progress.Admitted);
        Assert.Equal(19, progress.Duplicate);
        Assert.Equal(1, progress.Ready);
    }

    [Fact]
    public async Task SqliteWal_Forced128BitFingerprintCollision_AdmitsBothDistinctKeys_R10()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-fp-collision"));
        var partition = new PartitionId(0);
        var collidingFp = new UInt128(0xCAFE_BABE_0000_1111UL, 0x2222_3333_4444_5555UL);

        var keyA = new DedupKey(
            run.TenantId,
            run.RunId.Value,
            "src-1",
            "auth-1",
            TaskKind.Operation,
            1,
            "canonical-payload-A"u8,
            collidingFp);
        var keyB = new DedupKey(
            run.TenantId,
            run.RunId.Value,
            "src-1",
            "auth-1",
            TaskKind.Operation,
            1,
            "canonical-payload-B"u8,
            collidingFp);

        Assert.Equal(keyA.Fingerprint128, keyB.Fingerprint128);
        Assert.NotEqual(keyA, keyB);

        var acks = await harness.Store.SubmitAsync(
            run.RunId,
            partition,
            [
                new TaskSubmissionItem(MakeOpSpec("op.col", "A"), DedupKey: keyA),
                new TaskSubmissionItem(MakeOpSpec("op.col", "B"), DedupKey: keyB),
                new TaskSubmissionItem(MakeOpSpec("op.col", "A-dup"), DedupKey: keyA),
            ]);

        Assert.True(acks[0].Accepted);
        Assert.True(acks[1].Accepted);
        Assert.NotEqual(acks[0].TaskId, acks[1].TaskId);
        Assert.False(acks[2].Accepted);
        Assert.True(acks[2].IsDuplicate);
        Assert.Equal(acks[0].TaskId, acks[2].TaskId);

        var progress = await harness.Store.GetProgressAsync(run.RunId);
        Assert.Equal(2, progress.Admitted);
        Assert.Equal(1, progress.Duplicate);
        Assert.Equal(2, progress.Ready);
    }

    [Fact]
    public async Task SqliteWal_Fencing_StaleEpoch_WrongOwner_ExpiredLease_HardPauseRevision_AllFencedRejected_R03()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync(timeProvider: clock);

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-fencing"));
        var partition = new PartitionId(0);
        var workerA = new WorkerId("worker-A");
        var workerB = new WorkerId("worker-B");

        await harness.Store.SubmitAsync(
            run.RunId,
            partition,
            [
                new TaskSubmissionItem(MakeOpSpec("op.fence", "t1")),
                new TaskSubmissionItem(MakeOpSpec("op.fence", "t2")),
                new TaskSubmissionItem(MakeOpSpec("op.fence", "t3")),
            ]);

        var claimed = await harness.Store.ClaimBatchAsync(run.RunId, partition, workerA, 3, TimeSpan.FromSeconds(10));
        Assert.Equal(3, claimed.Count);

        var t1 = claimed[0];
        var t2 = claimed[1];
        var t3 = claimed[2];

        static TaskExecutionOutcome MakePoisonOutcome(string tag) => TaskExecutionOutcome.Succeeded(new CrawlEffects(
            results: [new ResultEmission($"poison:{tag}", "Poison", 1, Encoding.UTF8.GetBytes(tag))],
            childTasks: [MakeOpSpec("op.poison.child", $"child:{tag}")],
            events: [new EventEmission(new EventId($"evt-{tag}"), "poison.event", 1, Encoding.UTF8.GetBytes(tag), DateTimeOffset.UtcNow)],
            checkpoints: [new CheckpointUpdate("cp", 1, Encoding.UTF8.GetBytes(tag), tag)]));

        // 1. Stale lease_epoch (use epoch + 99 or epoch 1 after reclaim; here test mismatched epoch 99).
        var staleEpochAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(t1.TaskId, new AttemptEpoch(99), workerA, MakePoisonOutcome("stale-epoch"), "idem-1")]));
        Assert.False(staleEpochAck[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, staleEpochAck[0].Status);

        // 2. Wrong lease_owner (workerB tries to commit workerA's lease).
        var wrongOwnerAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(t1.TaskId, t1.LeaseEpoch, workerB, MakePoisonOutcome("wrong-owner"), "idem-2")]));
        Assert.False(wrongOwnerAck[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, wrongOwnerAck[0].Status);

        // 3. Stale Run revision while Running.
        var wrongRevAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            new PolicyRevision(999),
            [new CommitBatchItem(t1.TaskId, t1.LeaseEpoch, workerA, MakePoisonOutcome("wrong-rev"), "idem-3")]));
        Assert.False(wrongRevAck[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, wrongRevAck[0].Status);

        // 4. Expired lease (advance clock past 10s lease).
        clock.Advance(TimeSpan.FromSeconds(15));
        var expiredAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(t2.TaskId, t2.LeaseEpoch, workerA, MakePoisonOutcome("expired"), "idem-4")]));
        Assert.False(expiredAck[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, expiredAck[0].Status);

        // 5. HardPause bumps revision and releases active leases -> stale workerA commit on t3 is FencedRejected!
        var pausedRun = await harness.Store.PauseRunAsync(run.RunId, PauseMode.HardPause, run.Revision);
        Assert.Equal(RunState.Paused, pausedRun.State);
        Assert.Equal(run.Revision.Next(), pausedRun.Revision);

        // Wrong expectedRevision CAS on Resume must throw PolicyRevisionMismatchException.
        await Assert.ThrowsAsync<PolicyRevisionMismatchException>(async () =>
            await harness.Store.ResumeRunAsync(run.RunId, run.Revision));

        var hardPauseAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(t3.TaskId, t3.LeaseEpoch, workerA, MakePoisonOutcome("hard-pause"), "idem-5")]));
        Assert.False(hardPauseAck[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, hardPauseAck[0].Status);

        // Verify ZERO mutated results, ZERO children, ZERO checkpoints, ZERO outbox events!
        Assert.Empty(await harness.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Empty(await harness.Store.QueryOutboxAsync(run.RunId));
        Assert.Empty(await harness.Store.QueryCheckpointsAsync(t1.TaskId));
        Assert.Empty(await harness.Store.QueryCheckpointsAsync(t2.TaskId));
        Assert.Empty(await harness.Store.QueryCheckpointsAsync(t3.TaskId));
        var tasks = await harness.Store.QueryTasksAsync(new TaskQueryFilter(run.RunId));
        Assert.Equal(3, tasks.Count);
    }

    [Fact]
    public async Task SqliteWal_AtomicFanOut_MidTransactionFaultInjection_RollsBackEverything_R04()
    {
        using var env = new TempSqliteEnv();
        var injectFailure = true;

        await using var harness = await env.OpenStoreAsync(
            faultHook: (stage, _) =>
            {
                if (injectFailure && stage == "commit.before_tx_commit")
                {
                    throw new IOException("Simulated crash right before SQLite WAL COMMIT.");
                }

                return ValueTask.CompletedTask;
            });

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-atomic-rollback"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-fault");

        var sub = await harness.Store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.parent", "p1"))]);
        var parentId = sub[0].TaskId!.Value;
        var claimed = await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60));
        var parent = claimed[0];

        var effects = new CrawlEffects(
            results: [new ResultEmission("res-p1", "ParentRes", 1, "{\"ok\":true}"u8.ToArray())],
            childTasks: [MakeOpSpec("op.child", "c1"), MakeOpSpec("op.child", "c2")],
            events: [new EventEmission(new EventId("evt-p1"), "parent.done", 1, "{}"u8.ToArray(), DateTimeOffset.UtcNow)],
            checkpoints: [new CheckpointUpdate("fanout", 1, "{}"u8.ToArray(), "cursor-1")]);

        await Assert.ThrowsAsync<IOException>(async () =>
            await harness.Store.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [new CommitBatchItem(parent.TaskId, parent.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), "idem-atomic")])));

        // Complete ACID rollback proven: ZERO results, ZERO children, ZERO checkpoints, ZERO outbox, parent still Leased!
        Assert.Empty(await harness.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Empty(await harness.Store.QueryOutboxAsync(run.RunId));
        Assert.Empty(await harness.Store.QueryCheckpointsAsync(parentId));
        var allTasks = await harness.Store.QueryTasksAsync(new TaskQueryFilter(run.RunId));
        Assert.Single(allTasks);
        Assert.Equal(TaskState.Leased, allTasks[0].State);

        // Disable fault and commit -> everything commits atomically and cleanly!
        injectFailure = false;
        var acks = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(parent.TaskId, parent.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), "idem-atomic")]));

        Assert.True(acks[0].Accepted);
        Assert.Equal(2, acks[0].AcceptedChildTasks);
        Assert.Single(await harness.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Single(await harness.Store.QueryOutboxAsync(run.RunId));
        Assert.Single(await harness.Store.QueryCheckpointsAsync(parentId));
        Assert.Equal(3, (await harness.Store.QueryTasksAsync(new TaskQueryFilter(run.RunId))).Count);

        // Idempotent replay of the exact same commit returns IdempotentReplay without duplicating anything!
        var replay = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(parent.TaskId, parent.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), "idem-atomic")]));
        Assert.True(replay[0].Accepted);
        Assert.Equal(CommitItemStatus.IdempotentReplay, replay[0].Status);
        Assert.Single(await harness.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Equal(3, (await harness.Store.QueryTasksAsync(new TaskQueryFilter(run.RunId))).Count);
    }

    [Fact]
    public async Task SqliteWal_LeaseExpiryRecovery_BumpsEpochAndFencesLateOldWorker_R03_R06()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 13, 0, 0, TimeSpan.Zero));
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync(timeProvider: clock);

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-lease-recovery"));
        var partition = new PartitionId(0);
        var workerOld = new WorkerId("worker-old");
        var workerNew = new WorkerId("worker-new");

        await harness.Store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.work", "k1"))]);

        // Old worker claims (epoch 1) and renews once while valid.
        var claim1 = (await harness.Store.ClaimBatchAsync(run.RunId, partition, workerOld, 1, TimeSpan.FromSeconds(10)))[0];
        Assert.Equal(1L, claim1.LeaseEpoch.Value);

        clock.Advance(TimeSpan.FromSeconds(5));
        var renewOk = await harness.Store.RenewLeasesAsync(
            workerOld,
            [new LeaseRenewalItem(claim1.TaskId, claim1.LeaseEpoch)],
            TimeSpan.FromSeconds(10));
        Assert.True(renewOk[0].Renewed);

        // Old worker stalls past renewed lease -> lease expires.
        clock.Advance(TimeSpan.FromSeconds(11));

        // Late renewal fails.
        var renewLate = await harness.Store.RenewLeasesAsync(
            workerOld,
            [new LeaseRenewalItem(claim1.TaskId, claim1.LeaseEpoch)],
            TimeSpan.FromSeconds(10));
        Assert.False(renewLate[0].Renewed);

        // Recovery returns task to Ready.
        var recovered = await harness.Store.RecoverExpiredLeasesAsync(partition, 10);
        Assert.Equal(1, recovered);

        // New worker claims with incremented monotonic epoch 2 and commits cleanly.
        var claim2 = (await harness.Store.ClaimBatchAsync(run.RunId, partition, workerNew, 1, TimeSpan.FromSeconds(30)))[0];
        Assert.Equal(claim1.TaskId, claim2.TaskId);
        Assert.Equal(2L, claim2.LeaseEpoch.Value);
        Assert.Equal(2, claim2.AttemptCount);

        var newCommit = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                claim2.TaskId,
                claim2.LeaseEpoch,
                workerNew,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission("r-new", "Res", 1, "\"from-new\""u8.ToArray())])),
                "idem-new")]));
        Assert.True(newCommit[0].Accepted);

        // Late commit from old worker (epoch 1) MUST be FencedRejected without writing its stale result!
        var oldCommit = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                claim1.TaskId,
                claim1.LeaseEpoch,
                workerOld,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission("r-old", "Res", 1, "\"from-old\""u8.ToArray())])),
                "idem-old")]));
        Assert.False(oldCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, oldCommit[0].Status);

        var results = await harness.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId));
        Assert.Single(results);
        Assert.Equal("r-new", results[0].ResultKey);

        var attempts = await harness.Store.QueryAttemptsAsync(claim1.TaskId);
        Assert.Equal(2, attempts.Count);
        Assert.Equal(1L, attempts[0].LeaseEpoch.Value);
        Assert.Equal(ErrorCategory.LeaseLost, attempts[0].ErrorCategory);
        Assert.Equal(2L, attempts[1].LeaseEpoch.Value);
        Assert.Equal(TaskState.Succeeded, attempts[1].ResultingState);
    }

    [Fact]
    public async Task SqliteWal_UnknownTotalProducerSealBarrier_BlocksFinalizationUntilSealedAndDrained()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-producer-seal"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-seal");

        var producer = await harness.Store.RegisterProducerAsync(run.RunId, "feed-alpha", generation: 1);
        Assert.False(producer.IsSealed);

        // Even with 0 pending tasks, unsealed producer blocks Run finalization!
        var progress0 = await harness.Store.GetProgressAsync(run.RunId);
        Assert.False(progress0.AllProducersSealed);
        var attempt0 = await harness.Store.TryFinalizeRunAsync(run.RunId);
        Assert.False(attempt0.Finalized);
        Assert.Equal(RunState.Running, attempt0.ResultingState);

        // Producer submits dynamic seed, then seals.
        await harness.Store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.feed", "f1"))]);
        var sealedProd = await harness.Store.SealProducerAsync(run.RunId, "feed-alpha", generation: 1);
        Assert.True(sealedProd.IsSealed);

        // Still cannot finalize while task f1 is Ready!
        var attempt1 = await harness.Store.TryFinalizeRunAsync(run.RunId);
        Assert.False(attempt1.Finalized);

        // Claim and complete f1 (spawning child f2).
        var c1 = (await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(30)))[0];
        await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                c1.TaskId,
                c1.LeaseEpoch,
                worker,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: [MakeOpSpec("op.feed.child", "f2")])),
                "idem-f1")]));

        // Still cannot finalize while child f2 is Ready!
        var attempt2 = await harness.Store.TryFinalizeRunAsync(run.RunId);
        Assert.False(attempt2.Finalized);

        // Complete child f2 -> now finalization succeeds!
        var c2 = (await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(30)))[0];
        await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                c2.TaskId,
                c2.LeaseEpoch,
                worker,
                TaskExecutionOutcome.Succeeded(),
                "idem-f2")]));

        var finalRes = await harness.Store.TryFinalizeRunAsync(run.RunId);
        Assert.True(finalRes.Finalized);
        Assert.Equal(RunState.Succeeded, finalRes.ResultingState);

        var runAfter = await harness.Store.GetRunAsync(run.RunId);
        Assert.Equal(RunState.Succeeded, runAfter!.State);
        Assert.NotNull(runAfter.CompletedAtUtc);
    }

    [Fact]
    public async Task SqliteWal_D03_RealDurableCrashRecovery_BeforeAndAfterBCommit_ExactGoldenOutputs()
    {
        // D03: A -> B (simultaneous Result + ChildTask C) -> C, plus offline task D (zero network).
        // Verify BOTH:
        // (Scenario 1) Crash BEFORE B commits -> close DB, reopen, expire lease, recover, re-run B -> C finishes.
        // (Scenario 2) Crash AFTER B commits -> close DB, reopen -> B is NOT re-run, C finishes.
        await RunD03ScenarioAsync(crashBeforeBCommit: true);
        await RunD03ScenarioAsync(crashBeforeBCommit: false);
    }

    [Fact]
    public async Task SqliteWal_GracefulDrainPause_AndAuditedReplay_PreserveHistory()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-drain-replay"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-drain");

        await harness.Store.SubmitAsync(
            run.RunId,
            partition,
            [
                new TaskSubmissionItem(MakeOpSpec("op.a", "1"), MaxAttempts: 1),
                new TaskSubmissionItem(MakeOpSpec("op.b", "2"), MaxAttempts: 1),
            ]);

        // Claim task 1 only.
        var task1 = (await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60)))[0];

        // GracefulDrain Pause -> Run enters Pausing (task 1 still active), new claims blocked!
        var pausing = await harness.Store.PauseRunAsync(run.RunId, PauseMode.GracefulDrain, run.Revision);
        Assert.Equal(RunState.Pausing, pausing.State);
        Assert.Empty(await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 5, TimeSpan.FromSeconds(60)));

        // Task 1 commits during GracefulDrain with pre-pause revision -> ACCEPTED and spawns child!
        var commitAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                task1.TaskId,
                task1.LeaseEpoch,
                worker,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission("res-1", "R", 1, "{}"u8.ToArray())],
                    childTasks: [MakeOpSpec("op.child", "child-of-1")])),
                "idem-drain-1")]));
        Assert.True(commitAck[0].Accepted);
        Assert.Equal(1, commitAck[0].AcceptedChildTasks);

        // Once last active lease completes, GracefulDrain converges automatically to Paused!
        var converged = await harness.Store.GetRunAsync(run.RunId);
        Assert.Equal(RunState.Paused, converged!.State);

        // Resume Run -> claim task 2 -> fail permanently (Dead) -> ReplayTaskAsync -> succeeds!
        var resumed = await harness.Store.ResumeRunAsync(run.RunId, converged.Revision);
        Assert.Equal(RunState.Running, resumed.State);

        var nextBatch = await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 5, TimeSpan.FromSeconds(60));
        Assert.Equal(2, nextBatch.Count); // task 2 + child-of-1
        var task2 = nextBatch.Single(static t => t.Spec.OperationId == "op.b");

        await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            resumed.Revision,
            [new CommitBatchItem(
                task2.TaskId,
                task2.LeaseEpoch,
                worker,
                TaskExecutionOutcome.PermanentFailure(ErrorCategory.ParseSchemaError, "bad schema"),
                "idem-fail-2")]));

        Assert.Equal(TaskState.Dead, (await harness.Store.GetTaskAsync(task2.TaskId))!.State);

        var replayRes = await harness.Store.ReplayTaskAsync(task2.TaskId, additionalAttempts: 1, auditReason: "fixed parser");
        Assert.True(replayRes.Replayed);
        Assert.Equal(TaskState.Ready, replayRes.ResultingState);

        var replayedClaim = (await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60)))[0];
        Assert.Equal(task2.TaskId, replayedClaim.TaskId);
        Assert.Equal(2L, replayedClaim.LeaseEpoch.Value);

        await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            resumed.Revision,
            [new CommitBatchItem(
                replayedClaim.TaskId,
                replayedClaim.LeaseEpoch,
                worker,
                TaskExecutionOutcome.Succeeded(),
                "idem-replay-ok")]));

        // Immutable attempt history preserves BOTH the original failed attempt AND the replayed succeeded attempt!
        var history = await harness.Store.QueryAttemptsAsync(task2.TaskId);
        Assert.Equal(2, history.Count);
        Assert.Equal(TaskState.Dead, history[0].ResultingState);
        Assert.Equal(TaskState.Succeeded, history[1].ResultingState);
    }

    [Fact]
    public async Task FrontierBufferCoordinator_BridgesSqliteL2ToBoundedL1_AndReleasesUnstartedOnDrain()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync(useHiLo: true);

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-l1-bridge"));
        var partition = new PartitionId(0);
        var workerA = new WorkerId("worker-l1-a");
        var workerB = new WorkerId("worker-l1-b");

        var seeds = Enumerable.Range(1, 20)
            .Select(i => new TaskSubmissionItem(MakeOpSpec("op.l1", $"item-{i:D2}")))
            .ToArray();
        await harness.Store.SubmitAsync(run.RunId, partition, seeds);

        // L1 window strictly capped at 5 descriptors even though L2 backlog is 20!
        var coordinator = new FrontierBufferCoordinator(
            harness.Store,
            new FrontierBufferCoordinatorOptions
            {
                MaxL1Descriptors = 5,
                MaxL1AccountedBytes = 64 * 1024,
                MaxClaimBatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(60),
            });

        var filled = await coordinator.RefillOnceAsync(run.RunId, partition, workerA);
        Assert.Equal(5, filled);
        Assert.Equal(5, coordinator.BufferedCount);

        // Second refill while full claims 0 tasks (backpressure!).
        Assert.Equal(0, await coordinator.RefillOnceAsync(run.RunId, partition, workerA));

        // Dequeue 2 tasks -> L1 immediately drops to 3.
        Assert.True(coordinator.TryDequeue(out var t1));
        Assert.NotNull(t1);
        var t2 = await coordinator.DequeueAsync();
        Assert.NotEqual(t1!.TaskId, t2.TaskId);
        Assert.Equal(3, coordinator.BufferedCount);

        // Graceful shutdown drains remaining 3 unstarted L1 leases cleanly back to L2 Ready!
        var released = await coordinator.DrainAndReleaseAsync(workerA);
        Assert.Equal(3, released);
        Assert.Equal(0, coordinator.BufferedCount);

        // Another worker can immediately claim all 18 unstarted tasks without waiting for lease timeout.
        var reclaimed = await harness.Store.ClaimBatchAsync(run.RunId, partition, workerB, 25, TimeSpan.FromSeconds(60));
        Assert.Equal(18, reclaimed.Count);

        // WP02-F07: Voluntary DrainAndReleaseAsync preserved attempt_count (reclaimed released tasks have AttemptCount == 1, not 2!).
        Assert.All(reclaimed, static t => Assert.Equal(1, t.AttemptCount));
    }

    [Fact]
    public async Task SqliteWal_DedupKeyNormalizer_InteropWithAutoDerivedSubmitAndChildFanOut_AndIpv6Brackets_WP02F01_F13()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-interop-ipv6"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-interop");

        var sharedHttpSpec = new TaskSpec(
            TaskKind.HandlerRequest,
            handlerId: "parse.detail",
            request: new RequestSpec("GET", new Uri("https://example.test/item?a=1&a=2&sig=xyz"), "src-local"));

        // 1. Submit with explicit DedupKeyNormalizer.Default.BuildKey(...).
        var explicitKey = DedupKeyNormalizer.Default.BuildKey(run.TenantId, run.RunId.Value, sharedHttpSpec);
        var ack1 = await harness.Store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(sharedHttpSpec, explicitKey)]);
        Assert.True(ack1[0].Accepted);

        // 2. Resubmit identical spec WITHOUT explicit DedupKey (store auto-derives) -> MUST match as exact duplicate!
        var ack2 = await harness.Store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(sharedHttpSpec)]);
        Assert.False(ack2[0].Accepted);
        Assert.True(ack2[0].IsDuplicate);
        Assert.Equal(ack1[0].TaskId, ack2[0].TaskId);

        // 3. Emit identical spec as child task inside CommitBatchAsync -> MUST deduplicate against seed!
        var claimed = (await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60)))[0];
        var commitAck = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                claimed.TaskId,
                claimed.LeaseEpoch,
                worker,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: [sharedHttpSpec])),
                "idem-child-dup")]));
        Assert.True(commitAck[0].Accepted);
        Assert.Equal(0, commitAck[0].AcceptedChildTasks);
        Assert.Equal(1, commitAck[0].DuplicateChildTasks);

        // 4. WP02-F13: IPv6 host + port vs IPv6 host with 8080 segment MUST be distinct!
        var ipv6WithPort = new TaskSpec(
            TaskKind.HandlerRequest,
            handlerId: "parse.ipv6",
            request: new RequestSpec("GET", new Uri("http://[2001:db8::1]:8080/a"), "src-ipv6"));
        var ipv6NoPort = new TaskSpec(
            TaskKind.HandlerRequest,
            handlerId: "parse.ipv6",
            request: new RequestSpec("GET", new Uri("http://[2001:db8::1:8080]/a"), "src-ipv6"));

        var ipv6Ack = await harness.Store.SubmitAsync(
            run.RunId,
            partition,
            [new TaskSubmissionItem(ipv6WithPort), new TaskSubmissionItem(ipv6NoPort)]);
        Assert.True(ipv6Ack[0].Accepted);
        Assert.True(ipv6Ack[1].Accepted);
        Assert.NotEqual(ipv6Ack[0].TaskId, ipv6Ack[1].TaskId);
    }

    [Fact]
    public async Task SqliteWal_CancelOActive_RetryPromote_ReplayGuards_InvalidIds_DuplicateCommitIds_AndPartitionEpoch_WP02()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 16, 0, 0, TimeSpan.Zero));
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync(timeProvider: clock);

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-guards"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-guards");

        // WP02-F04: Uninitialized default(GlobalTaskId) as ExplicitTaskId MUST be rejected!
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await harness.Store.SubmitAsync(
                run.RunId,
                partition,
                [new TaskSubmissionItem(MakeOpSpec("op.bad", "0"), ExplicitTaskId: default(GlobalTaskId))]));

        // Submit 4 tasks: 1 for retry promotion, 1 for permanent dead + JSON-escaped replay, 2 left queued/blocked for O(active) CancelRun.
        var sub = await harness.Store.SubmitAsync(
            run.RunId,
            partition,
            [
                new TaskSubmissionItem(MakeOpSpec("op.retry", "r1"), MaxAttempts: 3),
                new TaskSubmissionItem(MakeOpSpec("op.dead", "d1"), MaxAttempts: 1),
                new TaskSubmissionItem(MakeOpSpec("op.queued", "q1")),
                new TaskSubmissionItem(MakeOpSpec("op.blocked", "b1"), InitialState: TaskState.Blocked),
            ]);
        var retryTaskId = sub[0].TaskId!.Value;
        var deadTaskId = sub[1].TaskId!.Value;
        var queuedTaskId = sub[2].TaskId!.Value;

        var batch = await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 2, TimeSpan.FromSeconds(60));
        var claimedRetry = batch.Single(t => t.TaskId == retryTaskId);
        var claimedDead = batch.Single(t => t.TaskId == deadTaskId);

        // WP02-F03: Duplicate TaskId inside a single CommitBatchRequest MUST be rejected!
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await harness.Store.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [
                    new CommitBatchItem(claimedRetry.TaskId, claimedRetry.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(), "idem-a"),
                    new CommitBatchItem(claimedRetry.TaskId, claimedRetry.LeaseEpoch, worker, TaskExecutionOutcome.PermanentFailure(ErrorCategory.PluginFault, "dup"), "idem-b"),
                ])));

        // WP02-F20: PartitionOwnerEpoch fence rejects mismatched owner_epoch when cluster_partition row exists.
        await using (var rawConn = new SqliteConnection(harness.Store.Options.ConnectionString))
        {
            await rawConn.OpenAsync();
            await using var cmd = rawConn.CreateCommand();
            cmd.CommandText =
                "INSERT INTO cluster_partition (partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until_utc, phase) VALUES (0, 1, 'shard-0', 'w1', 5, @leaseUntil, 0);";
            cmd.Parameters.AddWithValue("@leaseUntil", clock.GetUtcNow().AddMinutes(5).UtcTicks);
            await cmd.ExecuteNonQueryAsync();
        }

        var stalePartCommit = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(claimedRetry.TaskId, claimedRetry.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(), "idem-stale-part")],
            PartitionOwnerEpoch: 4));
        Assert.False(stalePartCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, stalePartCommit[0].Status);

        // Commit retryTask as RetryableFailure (5s delay) and deadTask as PermanentFailure with matching PartitionOwnerEpoch = 5.
        var commitRes = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [
                new CommitBatchItem(
                    claimedRetry.TaskId,
                    claimedRetry.LeaseEpoch,
                    worker,
                    TaskExecutionOutcome.RetryableFailure(ErrorCategory.TransientNetwork, "timeout", TimeSpan.FromSeconds(5)),
                    "idem-retry-1"),
                new CommitBatchItem(
                    claimedDead.TaskId,
                    claimedDead.LeaseEpoch,
                    worker,
                    TaskExecutionOutcome.PermanentFailure(ErrorCategory.ParseSchemaError, "bad"),
                    "idem-dead-1"),
            ],
            PartitionOwnerEpoch: 5));
        Assert.All(commitRes, static r => Assert.True(r.Accepted));
        Assert.Equal(TaskState.RetryWait, commitRes[0].ResultingState);
        Assert.Equal(TaskState.Dead, commitRes[1].ResultingState);

        // PromoteDueRetryTasksAsync promotes 0 before due time, and 1 after due time!
        Assert.Equal(0, await harness.Store.PromoteDueRetryTasksAsync(partition, 10));
        clock.Advance(TimeSpan.FromSeconds(6));
        Assert.Equal(1, await harness.Store.PromoteDueRetryTasksAsync(partition, 10));
        Assert.Equal(TaskState.Ready, (await harness.Store.GetTaskAsync(retryTaskId))!.State);

        // WP02-F17: ReplayTaskAsync with quotes/backslashes/newlines produces valid JSON in outbox!
        var hostileReason = "replayed \"reason\" with \\backslash\nand\tcontrol";
        var replayOk = await harness.Store.ReplayTaskAsync(deadTaskId, additionalAttempts: 1, auditReason: hostileReason);
        Assert.True(replayOk.Replayed);
        var outbox = await harness.Store.QueryOutboxAsync(run.RunId);
        Assert.Single(outbox);
        using var parsedDoc = JsonDocument.Parse(outbox[0].PayloadUtf8);
        Assert.Equal(hostileReason, parsedDoc.RootElement.GetProperty("reason").GetString());

        // Claim ready tasks, release queuedTask back to Ready (so it remains unswept for CancelRun),
        // succeed retryTask with a result (proving committed results are preserved), and fail deadTask again.
        var readyBatch = await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 5, TimeSpan.FromSeconds(60));
        var reQueued = readyBatch.Single(t => t.TaskId == queuedTaskId);
        var reRetry = readyBatch.Single(t => t.TaskId == retryTaskId);
        var reDead = readyBatch.Single(t => t.TaskId == deadTaskId);

        Assert.Equal(1, await harness.Store.ReleaseAsync(worker, [new LeaseRenewalItem(reQueued.TaskId, reQueued.LeaseEpoch)]));

        var finalCommits = await harness.Store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [
                new CommitBatchItem(
                    reRetry.TaskId,
                    reRetry.LeaseEpoch,
                    worker,
                    TaskExecutionOutcome.Succeeded(new CrawlEffects(
                        results: [new ResultEmission("kept-res", "Res", 1, "{}"u8.ToArray())])),
                    "idem-kept"),
                new CommitBatchItem(
                    reDead.TaskId,
                    reDead.LeaseEpoch,
                    worker,
                    TaskExecutionOutcome.PermanentFailure(ErrorCategory.PluginFault, "dead2"),
                    "idem-dead-2"),
            ]));
        Assert.All(finalCommits, static r => Assert.True(r.Accepted));

        // WP02-F12: CancelRunAsync fences Run O(active), reconciles unswept queued/blocked tasks as Cancelled, preserves committed results!
        var cancelledRun = await harness.Store.CancelRunAsync(run.RunId, run.Revision);
        Assert.Equal(RunState.Cancelled, cancelledRun.State);
        Assert.Empty(await harness.Store.ClaimBatchAsync(run.RunId, partition, worker, 10, TimeSpan.FromSeconds(60)));
        Assert.Equal(TaskState.Cancelled, (await harness.Store.GetTaskAsync(queuedTaskId))!.State);

        var progress = await harness.Store.GetProgressAsync(run.RunId);
        Assert.Equal(0, progress.Ready);
        Assert.Equal(0, progress.Blocked);
        Assert.Equal(1, progress.Succeeded);
        Assert.Equal(1, progress.Dead);
        Assert.Equal(2, progress.Cancelled);
        Assert.Single(await harness.Store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));

        // Lazy chunked sweep updates unswept rows cleanly.
        var swept = await harness.Store.SweepCancelledTasksAsync(run.RunId, 10);
        Assert.Equal(2, swept);

        // WP02-F02: ReplayTaskAsync MUST reject replay on terminal Cancelled Run!
        var rejectedReplay = await harness.Store.ReplayTaskAsync(deadTaskId);
        Assert.False(rejectedReplay.Replayed);
        Assert.Contains("Cancelled", rejectedReplay.RejectionReason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task FrontierBufferCoordinator_OversizedSingleTaskProgress_AndOverflowReleasePreservesAttemptCount_WP02F06_F07()
    {
        using var env = new TempSqliteEnv();
        await using var harness = await env.OpenStoreAsync();

        var run = await harness.Store.CreateRunAsync(CreateSampleRunRequest("run-oversized-l1"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("worker-l1-big");

        // 1. Oversized single task (20 KiB payload > MaxL1AccountedBytes 4096) makes forward progress without leaking slots!
        var bigPayload = new byte[20 * 1024];
        Array.Fill(bigPayload, (byte)'A');
        var bigSpec = new TaskSpec(TaskKind.Operation, operationId: "op.big", inputPayloadUtf8: bigPayload, sourceId: "src");
        await harness.Store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(bigSpec)]);

        var smallBudgetCoord = new FrontierBufferCoordinator(
            harness.Store,
            new FrontierBufferCoordinatorOptions
            {
                MaxL1Descriptors = 4,
                MaxL1AccountedBytes = 4096,
                MaxClaimBatchSize = 4,
            });

        Assert.Equal(1, await smallBudgetCoord.RefillOnceAsync(run.RunId, partition, worker));
        Assert.Equal(1, smallBudgetCoord.BufferedCount);
        Assert.True(smallBudgetCoord.TryDequeue(out var bigTask));
        Assert.Equal(20 * 1024, bigTask!.Spec.InputPayloadUtf8.Length);
        Assert.Equal(0, smallBudgetCoord.BufferedCount);
        Assert.Equal(0, smallBudgetCoord.BufferedAccountedBytes);

        // 2. Overflow voluntary release inside RefillOnceAsync preserves attempt_count == 0 on released tasks (WP02-F07)!
        var mediumPayload = new byte[1500];
        var items = Enumerable.Range(1, 4)
            .Select(i => new TaskSubmissionItem(
                new TaskSpec(TaskKind.Operation, operationId: "op.med", inputPayloadUtf8: mediumPayload, businessKey: $"m-{i}", sourceId: "src")))
            .ToArray();
        var acks = await harness.Store.SubmitAsync(run.RunId, partition, items);

        // Budget 4096 fits 2 × ~1676B = 3352B, so 2 tasks buffer and 2 overflow-release back to L2!
        var buffered = await smallBudgetCoord.RefillOnceAsync(run.RunId, partition, worker);
        Assert.Equal(2, buffered);

        var releasedTasks = await harness.Store.QueryTasksAsync(new TaskQueryFilter(run.RunId, State: TaskState.Ready));
        Assert.Equal(2, releasedTasks.Count);
        Assert.All(releasedTasks, static t => Assert.Equal(0, t.AttemptCount));
    }

    private static async Task RunD03ScenarioAsync(bool crashBeforeBCommit)
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 15, 0, 0, TimeSpan.Zero));
        using var env = new TempSqliteEnv();
        var partition = new PartitionId(0);
        var workerBeforeCrash = new WorkerId("worker-before-crash");
        var workerAfterCrash = new WorkerId("worker-after-crash");

        RunId runId;
        GlobalTaskId bTaskId;
        var bExecutions = 0;

        // Phase 1: Run A, Run Offline D, execute B (crash either right BEFORE or right AFTER B commits).
        await using (var store1 = await env.OpenStoreAsync(timeProvider: clock))
        {
            var run = await store1.Store.CreateRunAsync(CreateSampleRunRequest($"d03-{(crashBeforeBCommit ? "before" : "after")}"));
            runId = run.RunId;

            await store1.Store.SubmitAsync(
                runId,
                partition,
                [
                    new TaskSubmissionItem(MakeOpSpec("op.A.session", "sku-42")),
                    new TaskSubmissionItem(new TaskSpec(
                        TaskKind.OfflineCompute,
                        operationId: "op.D.offline",
                        inputPayloadUtf8: "fixture-offline-42"u8.ToArray())),
                ]);

            // Execute A -> emits ChildTask B. Execute Offline D -> emits Result D (zero network).
            var firstClaims = await store1.Store.ClaimBatchAsync(runId, partition, workerBeforeCrash, 10, TimeSpan.FromSeconds(15));
            Assert.Equal(2, firstClaims.Count);

            var commits = new List<CommitBatchItem>();
            foreach (var t in firstClaims)
            {
                if (t.Spec.OperationId == "op.A.session")
                {
                    var childB = MakeOpSpec("op.B.detail", "sku-42-session-ok");
                    commits.Add(new CommitBatchItem(
                        t.TaskId,
                        t.LeaseEpoch,
                        workerBeforeCrash,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: [childB])),
                        $"idem-A-{t.TaskId}"));
                }
                else
                {
                    Assert.Equal(TaskKind.OfflineCompute, t.Spec.TaskKind);
                    Assert.Null(t.Spec.Request);
                    commits.Add(new CommitBatchItem(
                        t.TaskId,
                        t.LeaseEpoch,
                        workerBeforeCrash,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(
                            results: [new ResultEmission("res-D-offline", "OfflineDto", 1, "{\"offline\":true}"u8.ToArray(), "sku-42")])),
                        $"idem-D-{t.TaskId}"));
                }
            }

            await store1.Store.CommitBatchAsync(new CommitBatchRequest(runId, partition, run.Revision, commits));

            // Claim B.
            var bClaim = (await store1.Store.ClaimBatchAsync(runId, partition, workerBeforeCrash, 1, TimeSpan.FromSeconds(15)))[0];
            Assert.Equal("op.B.detail", bClaim.Spec.OperationId);
            bTaskId = bClaim.TaskId;
            bExecutions++;

            if (!crashBeforeBCommit)
            {
                // Commit B atomically (Result B + ChildTask C) BEFORE crash!
                var bEffects = new CrawlEffects(
                    results: [new ResultEmission("res-B-detail", "DetailDto", 1, "{\"sku\":42,\"detail\":\"ok\"}"u8.ToArray(), "sku-42")],
                    childTasks: [MakeOpSpec("op.C.download", "file-42.bin")]);
                var bAck = await store1.Store.CommitBatchAsync(new CommitBatchRequest(
                    runId,
                    partition,
                    run.Revision,
                    [new CommitBatchItem(bClaim.TaskId, bClaim.LeaseEpoch, workerBeforeCrash, TaskExecutionOutcome.Succeeded(bEffects), "idem-B")]));
                Assert.True(bAck[0].Accepted);
                Assert.Equal(1, bAck[0].AcceptedChildTasks);
            }

            // Simulate process crash by disposing SQLite store without releasing leases!
        }

        // Phase 2: Reopen SQLite WAL database from disk after crash!
        clock.Advance(TimeSpan.FromSeconds(20));
        await using var store2 = await env.OpenStoreAsync(migrate: false, timeProvider: clock);

        var recoveredCount = await store2.Store.RecoverExpiredLeasesAsync(partition, 100);
        Assert.Equal(crashBeforeBCommit ? 1 : 0, recoveredCount);

        var currentRun = (await store2.Store.GetRunAsync(runId))!;
        while (true)
        {
            var claimed = await store2.Store.ClaimBatchAsync(runId, partition, workerAfterCrash, 10, TimeSpan.FromSeconds(30));
            if (claimed.Count == 0)
            {
                break;
            }

            foreach (var t in claimed)
            {
                if (t.Spec.OperationId == "op.B.detail")
                {
                    bExecutions++;
                    var bEffects = new CrawlEffects(
                        results: [new ResultEmission("res-B-detail", "DetailDto", 1, "{\"sku\":42,\"detail\":\"ok\"}"u8.ToArray(), "sku-42")],
                        childTasks: [MakeOpSpec("op.C.download", "file-42.bin")]);
                    await store2.Store.CommitBatchAsync(new CommitBatchRequest(
                        runId,
                        partition,
                        currentRun.Revision,
                        [new CommitBatchItem(t.TaskId, t.LeaseEpoch, workerAfterCrash, TaskExecutionOutcome.Succeeded(bEffects), $"idem-B-{t.LeaseEpoch}")]));
                }
                else if (t.Spec.OperationId == "op.C.download")
                {
                    var cEffects = new CrawlEffects(
                        results: [new ResultEmission("res-C-file", "FileDto", 1, "{\"file\":\"file-42.bin\",\"sha256\":\"abc\"}"u8.ToArray(), "sku-42")]);
                    await store2.Store.CommitBatchAsync(new CommitBatchRequest(
                        runId,
                        partition,
                        currentRun.Revision,
                        [new CommitBatchItem(t.TaskId, t.LeaseEpoch, workerAfterCrash, TaskExecutionOutcome.Succeeded(cEffects), $"idem-C-{t.LeaseEpoch}")]));
                }
            }
        }

        // Verify exact execution count of B: 2 if crashed before commit (re-executed once), 1 if crashed after commit (NEVER re-run!).
        Assert.Equal(crashBeforeBCommit ? 2 : 1, bExecutions);

        // Verify exact 1:1 golden outputs: D, B, C (zero duplicates, zero missing children!).
        var results = await store2.Store.QueryResultsAsync(new ResultQueryFilter(runId));
        var keys = results.Select(static r => r.ResultKey).OrderBy(static k => k, StringComparer.Ordinal).ToArray();
        Assert.Equal(["res-B-detail", "res-C-file", "res-D-offline"], keys);

        var finalRes = await store2.Store.TryFinalizeRunAsync(runId);
        Assert.True(finalRes.Finalized);
        Assert.Equal(RunState.Succeeded, finalRes.ResultingState);

        var bAttempts = await store2.Store.QueryAttemptsAsync(bTaskId);
        Assert.Equal(crashBeforeBCommit ? 2 : 1, bAttempts.Count);
    }

    private static CreateRunRequest CreateSampleRunRequest(string idempotencyKey) =>
        new(
            new TenantId("tenant-contract"),
            new SolutionId("sol-contract"),
            new SpiderId("spider-contract"),
            new PackageVersionKey("pkg.contract", "1.0.0", "sha256-contract"),
            idempotencyKey);

    private static TaskSpec MakeOpSpec(string operationId, string payload) =>
        new(
            TaskKind.Operation,
            operationId: operationId,
            inputPayloadUtf8: Encoding.UTF8.GetBytes(payload),
            sourceId: "src-local");

    private sealed class TempSqliteEnv : IDisposable
    {
        private readonly string _dir;

        public TempSqliteEnv()
        {
            _dir = Path.Combine(Path.GetTempPath(), $"crawler-v7-sqlite-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_dir);
            DbPath = Path.Combine(_dir, "frontier.db");
        }

        public string DbPath { get; }

        public async ValueTask<SqliteHarness> OpenStoreAsync(
            bool migrate = true,
            TimeProvider? timeProvider = null,
            bool useHiLo = false,
            Func<string, CancellationToken, ValueTask>? faultHook = null)
        {
            var opts = SqlitePersistenceOptions.FromDatabasePath(DbPath);
            HiLoIdAllocator? hilo = null;
            SqliteIdRangeAuthority? authority = null;

            if (migrate)
            {
                var migrator = new SqliteMigrationRunner(opts);
                await migrator.MigrateAsync();
            }

            if (useHiLo)
            {
                authority = new SqliteIdRangeAuthority(opts, timeProvider);
                hilo = new HiLoIdAllocator(authority, new HiLoIdAllocatorOptions { BlockSize = 16 });
            }

            var store = new SqliteFrontierStore(opts, timeProvider, hilo, faultHook);
            return new SqliteHarness(store, hilo, authority);
        }

        public void Dispose()
        {
            try
            {
                if (Directory.Exists(_dir))
                {
                    Directory.Delete(_dir, recursive: true);
                }
            }
            catch
            {
                // Best-effort temp cleanup.
            }
        }
    }

    private sealed class SqliteHarness(
        SqliteFrontierStore store,
        HiLoIdAllocator? hilo,
        SqliteIdRangeAuthority? authority) : IAsyncDisposable
    {
        public SqliteFrontierStore Store { get; } = store;

        public async ValueTask DisposeAsync()
        {
            if (hilo is not null)
            {
                await hilo.DisposeAsync();
            }

            authority?.Dispose();
            Store.Dispose();
        }
    }

    private sealed class ManualTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private long _utcTicks = initialUtc.UtcTicks;

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

        public void Advance(TimeSpan delta) => Interlocked.Add(ref _utcTicks, delta.Ticks);
    }
}
