using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Persistence.Sqlite;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class ControlPlaneStoreContractTests
{
    [Fact]
    public async Task SqliteWal_MigrationsV001ToV003_IdempotentAndHealthy()
    {
        using var env = new TempSqliteDb();

        using var store = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(env.DbPath));
        var first = await store.MigrateAsync();
        Assert.Contains(SqliteMigrationRunner.ControlPlaneSchemaVersion, first);
        Assert.Contains(SqliteMigrationRunner.AssetCatalogSchemaVersion, first);
        Assert.Contains(SqliteMigrationRunner.ColdStorageSchemaVersion, first);
        Assert.Contains(SqliteMigrationRunner.IncrementalAndDeliverySchemaVersion, first);
        Assert.Contains(SqliteMigrationRunner.ClusterCoordinationSchemaVersion, first);
        Assert.Equal(7, first.Count);

        var second = await store.MigrateAsync();
        Assert.Empty(second);

        var cpStore = store.CreateControlPlaneStore();
        Assert.True(await cpStore.ProbeHealthAsync());
    }

    [Fact]
    public async Task SqliteWal_Idempotency_AtomicClaimReplayConflictAndRelease_SurvivesDbReopen()
    {
        using var env = new TempSqliteDb();
        var hashA = Sha256Hex("""{"sku":"A-1"}""");
        var hashB = Sha256Hex("""{"sku":"B-2"}""");

        using (var store = await env.OpenMigratedAsync())
        {
            var cp = store.CreateControlPlaneStore();

            var c1 = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-100", hashA);
            Assert.Equal(IdempotencyClaimOutcome.Claimed, c1.Outcome);

            var cInFlight = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-100", hashA);
            Assert.Equal(IdempotencyClaimOutcome.InProgress, cInFlight.Outcome);

            var cConflictInFlight = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-100", hashB);
            Assert.Equal(IdempotencyClaimOutcome.Conflict, cConflictInFlight.Outcome);

            await cp.CompleteIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-100", 200, """{"invocationId":"inv-42"}""");

            // Release-on-failure on a separate key.
            var cFail = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-fail", hashA);
            Assert.Equal(IdempotencyClaimOutcome.Claimed, cFail.Outcome);
            await cp.ReleaseFailedIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-fail");
        }

        // Reopen DB from disk to verify real SQLite WAL durability!
        using (var reopened = await env.OpenMigratedAsync())
        {
            var cp = reopened.CreateControlPlaneStore();

            var replay = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-100", hashA);
            Assert.Equal(IdempotencyClaimOutcome.Replay, replay.Outcome);
            Assert.NotNull(replay.ExistingEntry);
            Assert.Equal(200, replay.ExistingEntry!.StatusCode);
            Assert.Equal("""{"invocationId":"inv-42"}""", replay.ExistingEntry.ResponseJson);

            var conflict = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-100", hashB);
            Assert.Equal(IdempotencyClaimOutcome.Conflict, conflict.Outcome);

            // Different tenant does NOT collide.
            var tenantB = await cp.TryClaimIdempotencyAsync("tenant-b", "POST:/v1/invoke", "k-100", hashB);
            Assert.Equal(IdempotencyClaimOutcome.Claimed, tenantB.Outcome);

            // Released key can be claimed again.
            var retried = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/invoke", "k-fail", hashA);
            Assert.Equal(IdempotencyClaimOutcome.Claimed, retried.Outcome);
        }
    }

    [Fact]
    public async Task SqliteWal_InvocationLink_AuthoritativeProjections_BusinessKeyFilters_AndKeysetPagination()
    {
        using var env = new TempSqliteDb();
        var runId = new RunId("run-contract-paging");
        var tenantA = new TenantId("tenant-a");
        var tenantB = new TenantId("tenant-b");
        var partition = new PartitionId(0);
        var worker = new WorkerId("w-contract-1");
        GlobalTaskId firstTaskId;

        using (var frontier = await env.OpenMigratedAsync())
        {
            var cp = frontier.CreateControlPlaneStore();

            var run = await frontier.CreateRunAsync(
                new CreateRunRequest(
                    TenantId: tenantA,
                    SolutionId: new SolutionId("sol-1"),
                    SpiderId: new SpiderId("spider.catalog"),
                    PackageVersion: new PackageVersionKey("pkg.catalog", "1.0.0", "hash-v1"),
                    IdempotencyKey: "run-idem-contract-1",
                    IsContinuous: false),
                explicitRunId: runId);

            // Submit 6 tasks across two BusinessKeys, two operations, two sources.
            var items = new[]
            {
                MakeSubmission("catalog.query", "src-east", "bk-alpha", """{"i":1}"""),
                MakeSubmission("catalog.query", "src-east", "bk-alpha", """{"i":2}"""),
                MakeSubmission("catalog.query", "src-west", "bk-beta", """{"i":3}"""),
                MakeSubmission("catalog.detail", "src-west", "bk-beta", """{"i":4}"""),
                MakeSubmission("catalog.detail", "src-east", "bk-gamma", """{"i":5}"""),
                MakeSubmission("catalog.detail", "src-east", "bk-gamma", """{"i":6}"""),
            };
            var acks = await frontier.SubmitAsync(run.RunId, partition, items);
            Assert.All(acks, static a => Assert.True(a.Accepted && a.TaskId is { IsValid: true }));
            firstTaskId = acks[0].TaskId!.Value;

            // Link invocation to authoritative Run + Task 1.
            await cp.SaveInvocationLinkAsync(new InvocationLink(
                new InvocationId("inv-link-01"),
                tenantA,
                new SpiderId("spider.catalog"),
                "1.0.0",
                "hash-v1",
                "catalog.query",
                run.RunId,
                firstTaskId,
                "bk-alpha",
                DateTimeOffset.UtcNow));

            // Claim first 2 tasks: succeed task 1 with durable result, permanently fail task 2.
            var claimed = await frontier.ClaimBatchAsync(run.RunId, partition, worker, 2, TimeSpan.FromSeconds(30));
            Assert.Equal(2, claimed.Count);

            var res = new ResultEmission(
                resultKey: "res-1",
                schemaName: "CatalogItem",
                schemaVersion: 1,
                payloadUtf8: Encoding.UTF8.GetBytes("""{"sku":"A-1","price":9.95}"""),
                businessKey: "bk-alpha");

            var commitRes = await frontier.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [
                    new CommitBatchItem(
                        claimed[0].TaskId,
                        claimed[0].LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [res])),
                        "commit-1"),
                    new CommitBatchItem(
                        claimed[1].TaskId,
                        claimed[1].LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.PermanentFailure(ErrorCategory.ParseSchemaError, "Missing price node"),
                        "commit-2"),
                ]));
            Assert.All(commitRes, static c => Assert.Equal(CommitItemStatus.Accepted, c.Status));
        }

        // Reopen DB and verify every authoritative projection, filter, keyset page, and tenant boundary!
        using (var reopened = await env.OpenMigratedAsync())
        {
            var cp = reopened.CreateControlPlaneStore();

            var inv = await cp.GetInvocationLinkAsync(new InvocationId("inv-link-01"));
            Assert.NotNull(inv);
            Assert.Equal(firstTaskId, inv!.TaskId);
            Assert.Equal(runId, inv.RunId);

            var runView = await cp.GetRunViewAsync(runId);
            Assert.NotNull(runView);
            Assert.Equal(tenantA, runView!.TenantId);
            Assert.Equal("1.0.0", runView.SpiderVersion);

            var taskView = await cp.GetTaskViewAsync(firstTaskId);
            Assert.NotNull(taskView);
            Assert.Equal(TaskState.Succeeded, taskView!.State);
            Assert.Equal("catalog.query", taskView.OperationName);
            Assert.Equal("bk-alpha", taskView.BusinessKey);

            var attempts = await cp.QueryTaskAttemptsAsync(firstTaskId);
            Assert.Single(attempts);
            Assert.Equal(TaskState.Succeeded, attempts[0].ResultingState);
            Assert.Equal(worker, attempts[0].WorkerId);

            // Walk all 6 tasks with keyset pagination (Limit = 2 -> 3 exact pages, zero duplicates/gaps!).
            var walkedIds = new List<long>();
            GlobalTaskId? afterTask = null;
            var pageCount = 0;
            while (true)
            {
                var page = await cp.QueryTasksAsync(new ControlTaskQueryFilter(
                    TenantId: tenantA,
                    RunId: runId,
                    AfterTaskId: afterTask,
                    Limit: 2));
                pageCount++;
                walkedIds.AddRange(page.Items.Select(static t => t.TaskId.Value));
                if (!page.HasMore)
                {
                    Assert.Null(page.NextCursor);
                    break;
                }

                Assert.NotNull(page.NextCursor);
                afterTask = new GlobalTaskId(long.Parse(page.NextCursor!, CultureInfo.InvariantCulture));
            }

            Assert.Equal(3, pageCount);
            Assert.Equal(6, walkedIds.Count);
            Assert.Equal(6, walkedIds.Distinct().Count());
            Assert.Equal(walkedIds.OrderBy(static id => id), walkedIds);

            // Filter by BusinessKey + OperationName + SourceId + State.
            var byBk = await cp.QueryTasksAsync(new ControlTaskQueryFilter(TenantId: tenantA, RunId: runId, BusinessKey: "bk-beta"));
            Assert.Equal(2, byBk.Items.Count);
            Assert.All(byBk.Items, static t => Assert.Equal("bk-beta", t.BusinessKey));

            var byOp = await cp.QueryTasksAsync(new ControlTaskQueryFilter(TenantId: tenantA, RunId: runId, OperationName: "catalog.detail"));
            Assert.Equal(3, byOp.Items.Count);

            var bySource = await cp.QueryTasksAsync(new ControlTaskQueryFilter(TenantId: tenantA, RunId: runId, SourceId: "src-west"));
            Assert.Equal(2, bySource.Items.Count);

            var byState = await cp.QueryTasksAsync(new ControlTaskQueryFilter(TenantId: tenantA, RunId: runId, State: TaskState.Dead));
            Assert.Single(byState.Items);

            // Strict tenant isolation: tenantB gets 0 tasks and 0 results!
            var crossTenantTasks = await cp.QueryTasksAsync(new ControlTaskQueryFilter(TenantId: tenantB, RunId: runId));
            Assert.Empty(crossTenantTasks.Items);

            var resultsPage = await cp.QueryResultsAsync(new ControlResultQueryFilter(TenantId: tenantA, RunId: runId, BusinessKey: "bk-alpha"));
            Assert.Single(resultsPage.Items);
            var singleRes = await cp.GetResultByIdAsync(resultsPage.Items[0].ResultSequence);
            Assert.NotNull(singleRes);
            Assert.Contains("9.95", singleRes!.PayloadJson, StringComparison.Ordinal);

            var crossTenantResults = await cp.QueryResultsAsync(new ControlResultQueryFilter(TenantId: tenantB, RunId: runId));
            Assert.Empty(crossTenantResults.Items);
        }
    }

    [Fact]
    public async Task SqliteWal_RunEvents_RetentionHorizon_ControlOps_Subscriptions_AndWorkers_Durable()
    {
        using var env = new TempSqliteDb();
        var runId = new RunId("run-contract-events");
        var tenantA = new TenantId("tenant-a");
        var tenantB = new TenantId("tenant-b");
        var now = DateTimeOffset.UtcNow;

        using (var store = await env.OpenMigratedAsync())
        {
            await store.CreateRunAsync(
                new CreateRunRequest(
                    TenantId: tenantA,
                    SolutionId: new SolutionId("sol-ev"),
                    SpiderId: new SpiderId("spider.events"),
                    PackageVersion: new PackageVersionKey("pkg.events", "1.0.0", "hash-ev"),
                    IdempotencyKey: "run-ev-idem-1",
                    IsContinuous: false),
                explicitRunId: runId);

            var cp = store.CreateControlPlaneStore();

            // 1. Append 5 monotonic events.
            var seqs = new List<long>();
            for (var i = 1; i <= 5; i++)
            {
                var ev = await cp.AppendRunEventAsync(runId, tenantA, "task.progress", $$"""{"step":{{i}}}""");
                seqs.Add(ev.EventSeq);
            }

            Assert.Equal(seqs.OrderBy(static s => s), seqs);
            Assert.Equal(5, seqs.Distinct().Count());

            var pruned = await cp.PruneRunEventsBeforeAsync(runId, keepFromEventSeq: seqs[3]);
            Assert.Equal(3, pruned);

            // 2. Control operation lifecycle.
            await cp.SaveControlOperationAsync(new ControlOperationRecord(
                "op-pause-1",
                tenantA,
                "run.pause",
                runId.Value,
                ControlOperationState.Accepted,
                ExpectedRevision: 1,
                AppliedRevision: null,
                Summary: "Accepted",
                CreatedAtUtc: now,
                UpdatedAtUtc: now,
                CompletedAtUtc: null));
            await cp.UpdateControlOperationAsync(
                "op-pause-1",
                ControlOperationState.Completed,
                appliedRevision: 2,
                summary: "Paused cleanly",
                completedAtUtc: now.AddSeconds(1));

            // 3. Subscriptions + deliveries (4 records for keyset pagination).
            await cp.CreateSubscriptionAsync(new SubscriptionRecord(
                "sub-a-1",
                tenantA,
                SubscriptionTargetKind.Webhook,
                "https://hooks.example.com/events",
                ["run.completed", "task.dead"],
                SecretRef: "vault:hook-a",
                Enabled: true,
                CreatedAtUtc: now));
            await cp.CreateSubscriptionAsync(new SubscriptionRecord(
                "sub-b-1",
                tenantB,
                SubscriptionTargetKind.Kafka,
                "topic-b",
                ["*"],
                SecretRef: null,
                Enabled: true,
                CreatedAtUtc: now));

            for (var d = 1; d <= 4; d++)
            {
                await cp.RecordDeliveryAsync(new SubscriptionDeliveryRecord(
                    DeliveryId: $"del-{d:D3}",
                    SubscriptionId: "sub-a-1",
                    TenantId: tenantA,
                    EventSeq: seqs[3],
                    AttemptCount: 1,
                    Status: SubscriptionDeliveryStatus.Delivered,
                    LastStatusCode: 200,
                    LastError: null,
                    CreatedAtUtc: now.AddMilliseconds(d),
                    DeliveredAtUtc: now.AddMilliseconds(d + 5)));
            }

            // 4. Worker & partition registry.
            await cp.UpsertWorkerNodeAsync(new WorkerNodeView(
                new WorkerId("w-01"),
                Incarnation: 1,
                WorkerState.Active,
                Role: "worker",
                Zone: "az-1",
                Capabilities: ["http"],
                PluginVersions: ["pkg.catalog@1.0.0"],
                LastSeenUtc: now,
                TelemetrySequence: 10));
            await cp.SetWorkerStateAsync(new WorkerId("w-01"), WorkerState.Draining);
            await cp.UpsertPartitionOwnershipAsync(new PartitionOwnershipView(
                new PartitionId(0),
                new ShardId("shard-0"),
                RouteVersion: 1,
                OwnerId: new WorkerId("w-01"),
                OwnerEpoch: 3,
                LeaseUntilUtc: now.AddSeconds(30),
                Phase: RebalancePhase.Active));
        }

        // Reopen DB and verify everything survived!
        using (var reopened = await env.OpenMigratedAsync())
        {
            var cp = reopened.CreateControlPlaneStore();

            // Stale cursor (before seq 4) triggers ResyncRequired = true!
            var stale = await cp.QueryRunEventsAsync(runId, afterEventSeq: 1);
            Assert.True(stale.ResyncRequired);
            Assert.Equal(4L, stale.EarliestAvailableSeq);
            Assert.Equal(5L, stale.LatestSeq);

            // Valid cursor at 4 returns [5] without resync.
            var live = await cp.QueryRunEventsAsync(runId, afterEventSeq: 4);
            Assert.False(live.ResyncRequired);
            Assert.Single(live.Events);
            Assert.Equal(5L, live.Events[0].EventSeq);

            // Control operation.
            var op = await cp.GetControlOperationAsync("op-pause-1");
            Assert.NotNull(op);
            Assert.Equal(ControlOperationState.Completed, op!.State);
            Assert.Equal(2L, op.AppliedRevision);

            // Tenant-scoped subscriptions.
            var subsA = await cp.ListSubscriptionsAsync(tenantA);
            Assert.Single(subsA);
            Assert.Equal("sub-a-1", subsA[0].SubscriptionId);

            // Keyset pagination on deliveries (2 + 2 = 4).
            var delPage1 = await cp.QueryDeliveriesAsync("sub-a-1", afterDeliveryId: null, limit: 2);
            Assert.Equal(2, delPage1.Items.Count);
            Assert.True(delPage1.HasMore);
            var delPage2 = await cp.QueryDeliveriesAsync("sub-a-1", afterDeliveryId: delPage1.NextCursor, limit: 2);
            Assert.Equal(2, delPage2.Items.Count);
            Assert.False(delPage2.HasMore);
            Assert.Equal(
                ["del-001", "del-002", "del-003", "del-004"],
                delPage1.Items.Concat(delPage2.Items).Select(static d => d.DeliveryId).ToArray());

            // Workers & partitions.
            var workers = await cp.ListWorkersAsync();
            var w = Assert.Single(workers);
            Assert.Equal(WorkerState.Draining, w.State);

            var partitions = await cp.ListPartitionsAsync();
            var p = Assert.Single(partitions);
            Assert.Equal(3L, p.OwnerEpoch);
            Assert.Equal(new WorkerId("w-01"), p.OwnerId);
        }
    }

    [Fact]
    public async Task SqliteWal_Idempotency_StaleIncompleteClaimTakenOverAfterTtl_AndPlanHijackPrevented_AndOver64RunsPaginated()
    {
        // Regression contract tests for WP09-02, WP09-06, and WP09-07.
        using var env = new TempSqliteDb();
        using var frontier = await env.OpenMigratedAsync();
        var cp = frontier.CreateControlPlaneStore();
        var planStore = frontier.CreateSchedulePlanStore();

        // 1. WP09-06: Stale incomplete idempotency claim (simulating mid-flight host crash) MUST be reclaimed after TTL!
        var hashA = Sha256Hex("""{"op":"crash-recovery"}""");
        var hashB = Sha256Hex("""{"op":"different"}""");
        var first = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/runs", "k-crash-1", hashA, TimeSpan.FromMinutes(1));
        Assert.Equal(IdempotencyClaimOutcome.Claimed, first.Outcome);

        // Immediately still InProgress under normal TTL.
        var inProg = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/runs", "k-crash-1", hashA, TimeSpan.FromMinutes(1));
        Assert.Equal(IdempotencyClaimOutcome.InProgress, inProg.Outcome);

        // Wait 80ms and reclaim with short 40ms TTL -> atomically taken over cleanly!
        await Task.Delay(80);
        var reclaimed = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/runs", "k-crash-1", hashB, TimeSpan.FromMilliseconds(40));
        Assert.Equal(IdempotencyClaimOutcome.Claimed, reclaimed.Outcome);

        await cp.CompleteIdempotencyAsync("tenant-a", "POST:/v1/runs", "k-crash-1", 201, """{"runId":"r-recovered"}""");
        var replay = await cp.TryClaimIdempotencyAsync("tenant-a", "POST:/v1/runs", "k-crash-1", hashB, TimeSpan.FromMilliseconds(40));
        Assert.Equal(IdempotencyClaimOutcome.Replay, replay.Outcome);
        Assert.Equal("""{"runId":"r-recovered"}""", replay.ExistingEntry!.ResponseJson);

        // 2. WP09-02: Atomic TryCreatePlanAsync rejects duplicate planId across tenants, and UpsertPlanAsync enforces tenant immutability!
        var now = DateTimeOffset.UtcNow;
        var planA = new SchedulePlan(
            PlanId: new PlanId("shared-plan-id-001"),
            TenantId: new TenantId("tenant-a"),
            SpiderId: new SpiderId("spider-a"),
            CronExpression: "*/5 * * * *",
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Skip,
            OverlapPolicy: OverlapPolicy.Forbid,
            MaxCatchUpCount: 1,
            Revision: new PolicyRevision(1),
            ScheduleKind: ScheduleKind.Cron,
            SolutionId: new SolutionId("sol-a"),
            SpiderVersionHash: "hash-a",
            PackageId: "pkg-a",
            PackageVersion: "1.0.0",
            NextFireUtc: now.AddMinutes(5),
            LastFireUtc: null,
            ActiveRunId: null,
            ExcludedDates: null,
            OneShotAtUtc: null,
            EntryOperationName: "catalog.query",
            EntryInputJson: """{"cursor":0}""");

        var createdA = await planStore.TryCreatePlanAsync(planA);
        Assert.NotNull(createdA);
        Assert.Equal("catalog.query", createdA!.EntryOperationName);

        var hijackAttempt = planA with { TenantId = new TenantId("tenant-b"), CronExpression = "* * * * *" };
        var createdB = await planStore.TryCreatePlanAsync(hijackAttempt);
        Assert.Null(createdB);

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            planStore.UpsertPlanAsync(hijackAttempt).AsTask());

        var intactA = await planStore.GetPlanAsync(planA.PlanId);
        Assert.NotNull(intactA);
        Assert.Equal(new TenantId("tenant-a"), intactA!.TenantId);
        Assert.Equal("*/5 * * * *", intactA.CronExpression);

        // 3. WP09-07: ListActiveRunsAsync keyset pagination walks ALL 70 active runs without starvation!
        for (var i = 0; i < 70; i++)
        {
            await frontier.CreateRunAsync(
                new CreateRunRequest(
                    TenantId: new TenantId("tenant-a"),
                    SolutionId: new SolutionId("sol-many"),
                    SpiderId: new SpiderId("spider-many"),
                    PackageVersion: new PackageVersionKey("pkg-many", "1.0.0", "hash-many"),
                    IdempotencyKey: $"many-run-{i:D3}",
                    IsContinuous: true),
                explicitRunId: new RunId($"run-many-{i:D3}"));
        }

        var walked = new List<string>();
        string? cursor = null;
        while (true)
        {
            var page = await cp.ListActiveRunsAsync(limit: 64, afterRunId: cursor);
            if (page.Count == 0)
            {
                break;
            }

            walked.AddRange(page.Select(static r => r.RunId.Value));
            if (page.Count < 64)
            {
                break;
            }

            cursor = page[^1].RunId.Value;
        }

        Assert.Equal(70, walked.Count);
        Assert.Equal(70, walked.Distinct(StringComparer.Ordinal).Count());
        Assert.Contains("run-many-069", walked);
    }

    [Fact]
    public async Task SqliteWal_ClaimDueWebhookDeliveries_ZeroBrokerStarvation_AndConcurrentDisjointClaims()
    {
        // Regression contract test for WP09-R2-01 & WP09-R2-04 on real SQLite WAL!
        using var env = new TempSqliteDb();
        using var frontier = await env.OpenMigratedAsync();
        var cp = frontier.CreateControlPlaneStore();
        var tenant = new TenantId("tenant-sql-hook");
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

        await cp.CreateSubscriptionAsync(new SubscriptionRecord("sub-sql-kafka", tenant, SubscriptionTargetKind.Kafka, "topic-sql", ["*"], null, Enabled: true, now));
        await cp.CreateSubscriptionAsync(new SubscriptionRecord("sub-sql-rmq", tenant, SubscriptionTargetKind.RabbitMq, "q-sql", ["*"], null, Enabled: true, now));
        await cp.CreateSubscriptionAsync(new SubscriptionRecord("sub-sql-off", tenant, SubscriptionTargetKind.Webhook, "https://off.example/h", ["*"], null, Enabled: false, now));
        await cp.CreateSubscriptionAsync(new SubscriptionRecord("sub-sql-on", tenant, SubscriptionTargetKind.Webhook, "https://on.example/h", ["*"], null, Enabled: true, now));

        // Enqueue 45 older non-webhook / disabled-webhook rows BEFORE 4 active webhook deliveries.
        for (var i = 0; i < 15; i++)
        {
            await cp.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"sql-kafka-{i:D3}", "sub-sql-kafka", tenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-120 + i), null, "task.succeeded", "{}", now.AddSeconds(-120 + i)));
            await cp.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"sql-rmq-{i:D3}", "sub-sql-rmq", tenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-90 + i), null, "task.succeeded", "{}", now.AddSeconds(-90 + i)));
            await cp.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"sql-off-{i:D3}", "sub-sql-off", tenant, i + 1, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-60 + i), null, "task.succeeded", "{}", now.AddSeconds(-60 + i)));
        }

        for (var i = 0; i < 4; i++)
        {
            await cp.RecordDeliveryAsync(new SubscriptionDeliveryRecord($"sql-web-{i:D3}", "sub-sql-on", tenant, 200 + i, 0, SubscriptionDeliveryStatus.Pending, null, null, now.AddSeconds(-10 + i), null, "task.succeeded", "{}", now.AddSeconds(-10 + i)));
        }

        // Concurrent coordinator replicas claiming 2 each MUST obtain strictly disjoint active webhook rows (zero duplicates, zero starvation)!
        var claimTasks = await Task.WhenAll(
            cp.ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 2).AsTask(),
            cp.ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 2).AsTask());

        var combined = claimTasks[0].Concat(claimTasks[1]).ToArray();
        Assert.Equal(4, combined.Length);
        Assert.Equal(4, combined.Select(static d => d.DeliveryId).Distinct(StringComparer.Ordinal).Count());
        Assert.All(combined, static d => Assert.Equal("sub-sql-on", d.SubscriptionId));

        // Immediate third claim returns empty while lease holds.
        var third = await cp.ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 32);
        Assert.Empty(third);
    }

    private static TaskSubmissionItem MakeSubmission(string operation, string sourceId, string businessKey, string inputJson)
    {
        var spec = new TaskSpec(
            TaskKind.Operation,
            operationId: operation,
            inputPayloadUtf8: Encoding.UTF8.GetBytes(inputJson),
            sourceId: sourceId,
            businessKey: businessKey);
        return new TaskSubmissionItem(spec);
    }

    private static string Sha256Hex(string input) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    private sealed class TempSqliteDb : IDisposable
    {
        private readonly string _dir;

        public TempSqliteDb()
        {
            _dir = Path.Combine(Path.GetTempPath(), $"crawler-cp-contract-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_dir);
            DbPath = Path.Combine(_dir, "control-plane-contract.db");
        }

        public string DbPath { get; }

        public async ValueTask<SqliteFrontierStore> OpenMigratedAsync()
        {
            var store = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(DbPath));
            await store.MigrateAsync().ConfigureAwait(false);
            return store;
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
}
