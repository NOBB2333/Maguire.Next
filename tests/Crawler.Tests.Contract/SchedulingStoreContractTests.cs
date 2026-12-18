using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Persistence.Sqlite;
using Crawler.Scheduling.Resources;
using Crawler.Scheduling.Triggers;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class SchedulingStoreContractTests
{
    [Fact]
    public async Task SqliteQuotaGrantAuthority_AtomicMultiScope_Idempotency_FreezeConfirm_Drain_RateRefill_PersistsAcrossReopen()
    {
        using var db = new TempSqliteDb();
        var clock = new ContractManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(db.Path);

        string frozenGrantId1;
        string frozenGrantId2;

        // Session 1: Migrate V001+V002, configure policies + wildcard default, acquire grants, test idempotency & freeze.
        using (var authority = new SqliteQuotaGrantAuthority(opts, clock))
        {
            var applied = await authority.MigrateAsync();
            Assert.Contains(SqliteMigrationRunner.InitialSchemaVersion, applied);
            Assert.Contains(SqliteMigrationRunner.SchedulingSchemaVersion, applied);
            // Second migrate is strictly idempotent.
            Assert.Empty(await authority.MigrateAsync());

            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 5, revision: PolicyRevision.Zero));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, "tenant-a", ResourceKind.RequestConcurrency, limit: 3, revision: PolicyRevision.Zero));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 2, revision: PolicyRevision.Zero));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate, limit: 2, burstCapacity: 0, windowSeconds: 2, revision: PolicyRevision.Zero));

            // Stale policy revision MUST be rejected.
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, "tenant-a", ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(2)));
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, "tenant-a", ResourceKind.RequestConcurrency, limit: 10, revision: new PolicyRevision(1))));

            var scope = new ResourceScopeVector(tenantId: new TenantId("tenant-a"), sourceId: "src-wildcard");
            var req1 = new QuotaGrantRequest(new WorkerId("w-1"), 1, ResourceKind.RequestConcurrency, scope, requestedQuantity: 1, idempotencyGrantId: "idem-grant-1");
            var g1 = await authority.TryAcquireGrantAsync(req1);
            Assert.True(g1.IsGranted);
            Assert.Equal("idem-grant-1", g1.GrantId);

            // Idempotent RPC retry with identical IdempotencyGrantId MUST NOT double-deduct!
            var g1Retry = await authority.TryAcquireGrantAsync(req1);
            Assert.True(g1Retry.IsGranted);
            Assert.Equal(g1.GrantId, g1Retry.GrantId);
            Assert.Equal(1, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);

            // Second grant reaches wildcard source cap (2/2).
            var g2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-1"), 1, ResourceKind.RequestConcurrency, scope, requestedQuantity: 1));
            Assert.True(g2.IsGranted);
            frozenGrantId1 = g1.GrantId;
            frozenGrantId2 = g2.GrantId;

            // Third grant MUST be denied cleanly with zero partial mutation on Global/Tenant!
            var g3Denied = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-2"), 1, ResourceKind.RequestConcurrency, scope, requestedQuantity: 1));
            Assert.False(g3Denied.IsGranted);
            Assert.Equal(WaitReason.SourceLimit, g3Denied.BlockingWaitReason);
            Assert.Equal(2, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);

            // Reduce Global limit 5 -> 1 while in_flight == 2 -> enters Draining!
            var draining = await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 1, revision: new PolicyRevision(1)));
            Assert.Equal(PolicyEnforcementState.Draining, draining.EnforcementState);

            // Simulate worker w-1 crash -> freeze its 2 active grants (occupancy remains 2!).
            var frozen = await authority.FreezeWorkerGrantsAsync(new WorkerId("w-1"), 1);
            Assert.Equal(2, frozen);

            // Consume 2 rate tokens & verify no burst reset on rate increase.
            var rateScope = new ResourceScopeVector(sourceId: "src-rate");
            var rBatch = await authority.TryAcquireBatchGrantsAsync(
            [
                new QuotaGrantRequest(new WorkerId("w-2"), 1, ResourceKind.RequestRate, rateScope, 1),
                new QuotaGrantRequest(new WorkerId("w-2"), 1, ResourceKind.RequestRate, rateScope, 1),
            ]);
            Assert.All(rBatch, static r => Assert.True(r.IsGranted));
            // Attempting release on rate grant is a strict no-op (never refunded).
            Assert.Equal(0, await authority.ReleaseConcurrencyGrantAsync(rBatch[0].GrantId, 1));

            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate, limit: 10, burstCapacity: 5, windowSeconds: 2, revision: new PolicyRevision(1)));
            Assert.Equal(0, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate)).Available);
        }

        // Session 2: Reopen SQLite WAL database from disk -> verify frozen state survived cleanly, confirm stop -> Draining -> Satisfied!
        using (var reopened = new SqliteQuotaGrantAuthority(opts, clock))
        {
            var snapBefore = await reopened.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
            Assert.Equal(2, snapBefore.InFlight);
            Assert.Equal(2, snapBefore.FrozenInFlight);
            Assert.Equal(PolicyEnforcementState.Draining, snapBefore.EnforcementState);

            // Normal release on frozen grant is rejected (0 released).
            Assert.Equal(0, await reopened.ReleaseConcurrencyGrantAsync(frozenGrantId1, 1));

            // Explicit stop confirmation reclaims frozen capacity and transitions Draining -> Satisfied once <= 1!
            Assert.True(await reopened.ConfirmGrantStoppedAsync(frozenGrantId1));
            Assert.False(await reopened.ConfirmGrantStoppedAsync(frozenGrantId1)); // Idempotent!

            var midSnap = await reopened.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
            Assert.Equal(1, midSnap.InFlight);
            Assert.Equal(1, midSnap.FrozenInFlight);
            Assert.Equal(PolicyEnforcementState.Satisfied, midSnap.EnforcementState);

            Assert.True(await reopened.ConfirmGrantStoppedAsync(frozenGrantId2));
            var finalSnap = await reopened.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
            Assert.Equal(0, finalSnap.InFlight);
            Assert.Equal(0, finalSnap.FrozenInFlight);

            // Advance clock 200ms -> rate bucket (10 per 2s = 5/s) refills smoothly to 1 token.
            clock.Advance(TimeSpan.FromMilliseconds(200));
            Assert.Equal(1, (await reopened.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate)).Available);

            // Verify duplicate release on normal active grant never underflows.
            await reopened.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(2)));
            var fresh = await reopened.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-3"), 1, ResourceKind.RequestConcurrency, new ResourceScopeVector(sourceId: "src-wildcard"), 1));
            Assert.True(fresh.IsGranted);
            Assert.Equal(1, await reopened.ReleaseConcurrencyGrantAsync(fresh.GrantId, 1));
            Assert.Equal(0, await reopened.ReleaseConcurrencyGrantAsync(fresh.GrantId, 1));
            Assert.Equal(0, (await reopened.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        }
    }

    [Fact]
    public async Task SqliteSchedulePlanStore_AtomicOccurrenceUniqueness_RunCreation_AndOverlapPolicies_AcrossReopen()
    {
        using var db = new TempSqliteDb();
        var t0 = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var clock = new ContractManualTimeProvider(t0);
        var opts = SqlitePersistenceOptions.FromDatabasePath(db.Path);

        RunId firstForbidRunId;
        RunId firstReplaceRunId;

        using (var frontier = new SqliteFrontierStore(opts, clock))
        {
            await frontier.MigrateAsync();
            var planStore = frontier.CreateSchedulePlanStore();
            var engine = new CronosTriggerEngine(planStore, new CronosTriggerEngineOptions { CoordinatorId = "sqlite-coord-1" }, clock);

            var forbidPlan = new SchedulePlan(
                PlanId: new PlanId("sqlite-plan-forbid"),
                TenantId: new TenantId("t-sq"),
                SpiderId: new SpiderId("sp-sq"),
                CronExpression: null,
                Interval: TimeSpan.FromMinutes(1),
                TimeZoneId: "UTC",
                Enabled: true,
                MisfirePolicy: MisfirePolicy.Coalesce,
                OverlapPolicy: OverlapPolicy.Forbid,
                MaxCatchUpCount: 1,
                Revision: PolicyRevision.Zero,
                ScheduleKind: ScheduleKind.FixedInterval,
                NextFireUtc: t0);

            var replacePlan = forbidPlan with
            {
                PlanId = new PlanId("sqlite-plan-replace"),
                OverlapPolicy = OverlapPolicy.Replace,
            };

            await engine.UpsertPlanAsync(forbidPlan);
            await engine.UpsertPlanAsync(replacePlan);

            // Stale plan revision rejected.
            await engine.UpsertPlanAsync(forbidPlan with { Revision = new PolicyRevision(2) });
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await engine.UpsertPlanAsync(forbidPlan with { Revision = new PolicyRevision(1) }));

            // Fire both plans at t0 -> 2 Runs created inside runtime_run atomically!
            var wave1 = await engine.TriggerDueAsync(t0);
            Assert.Equal(2, wave1.Count);
            firstForbidRunId = Assert.Single(wave1, static o => o.PlanId.Value == "sqlite-plan-forbid").CreatedRunId!.Value;
            firstReplaceRunId = Assert.Single(wave1, static o => o.PlanId.Value == "sqlite-plan-replace").CreatedRunId!.Value;

            Assert.Equal(RunState.Running, (await frontier.GetRunAsync(firstForbidRunId))!.State);
            Assert.Equal(RunState.Running, (await frontier.GetRunAsync(firstReplaceRunId))!.State);

            // Direct duplicate claim for the exact same (plan_id, scheduled_fire_utc) MUST return DuplicateOccurrence!
            var dupClaim = await planStore.TryClaimOccurrenceAndCreateRunAsync(new TriggerOccurrenceClaim(
                forbidPlan.PlanId,
                t0,
                t0,
                "sqlite-coord-2",
                new PolicyRevision(2),
                t0.AddMinutes(1)));
            Assert.Equal(TriggerClaimStatus.DuplicateOccurrence, dupClaim.Status);
        }

        // Reopen SQLite WAL database -> verify OverlapPolicy.Forbid skips while Running & OverlapPolicy.Replace cancels prior Run!
        using (var frontierReopened = new SqliteFrontierStore(opts, clock))
        {
            var planStore = frontierReopened.CreateSchedulePlanStore();
            var engine = new CronosTriggerEngine(planStore, new CronosTriggerEngineOptions { CoordinatorId = "sqlite-coord-2" }, clock);

            var t1 = t0.AddMinutes(1);
            var wave2 = await engine.TriggerDueAsync(t1);

            // Forbid skipped while firstForbidRunId is Running; Replace cancelled firstReplaceRunId and created a new Run!
            var replaceOcc = Assert.Single(wave2);
            Assert.Equal("sqlite-plan-replace", replaceOcc.PlanId.Value);
            Assert.NotEqual(firstReplaceRunId, replaceOcc.CreatedRunId!.Value);

            var cancelledRun = await frontierReopened.GetRunAsync(firstReplaceRunId);
            Assert.NotNull(cancelledRun);
            Assert.Equal(RunState.Cancelled, cancelledRun!.State);

            var newRun = await frontierReopened.GetRunAsync(replaceOcc.CreatedRunId!.Value);
            Assert.NotNull(newRun);
            Assert.Equal(RunState.Running, newRun!.State);

            var forbidAfterSkip = await planStore.GetPlanAsync(new PlanId("sqlite-plan-forbid"));
            Assert.Equal(t0.AddMinutes(2), forbidAfterSkip!.NextFireUtc);
        }
    }

    [Fact]
    public async Task SqliteQuotaGrantAuthority_WildcardIsolation_DynamicPropagation_IdempotencyValidation_AndLimitZero_WP03()
    {
        using var db = new TempSqliteDb();
        var clock = new ContractManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(db.Path);

        using var authority = new SqliteQuotaGrantAuthority(opts, clock);
        await authority.MigrateAsync();

        var v0 = await authority.GetPolicyCatalogVersionAsync();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-zero-c", ResourceKind.RequestConcurrency, limit: 0, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-zero-r", ResourceKind.RequestRate, limit: 0, windowSeconds: 1, revision: new PolicyRevision(1)));
        var v1 = await authority.GetPolicyCatalogVersionAsync();
        Assert.True(v1 > v0);

        var tA = new TenantId("sq-tenant-A");
        var tB = new TenantId("sq-tenant-B");
        var tC = new TenantId("sq-tenant-C");
        var sol = new SolutionId("goods");
        var sp = new SpiderId("price");
        var w = new WorkerId("sq-w-1");

        // Snapshot falls back to "*" for unmaterialized tenant-scoped spider, NOT for bare cross-tenant spider!
        var snapUnmat = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, sol, sp), ResourceKind.RequestConcurrency);
        Assert.Equal(2, snapUnmat.Limit);
        var snapBare = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, sp.Value, ResourceKind.RequestConcurrency);
        Assert.Equal(long.MaxValue, snapBare.Limit);

        // Tenant A & B each acquire 2 simultaneously (proving bare cross-tenant Spider was NOT materialized from "*")!
        var scopeA = new ResourceScopeVector(tenantId: tA, solutionId: sol, spiderId: sp);
        var scopeB = new ResourceScopeVector(tenantId: tB, solutionId: sol, spiderId: sp);
        var gA1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeA, 1));
        var gA2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeA, 1));
        var gB1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeB, 1));
        var gB2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeB, 1));
        Assert.True(gA1.IsGranted && gA2.IsGranted && gB1.IsGranted && gB2.IsGranted);

        // Denied request (Limit == 0 on source) MUST NOT materialize Tenant C spider row in SQLite!
        var deniedZeroConc = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, new ResourceScopeVector(tenantId: tC, solutionId: sol, spiderId: sp, sourceId: "src-zero-c"), 1));
        Assert.False(deniedZeroConc.IsGranted);
        Assert.Equal(WaitReason.SourceLimit, deniedZeroConc.BlockingWaitReason);
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, sol, sp), ResourceKind.RequestConcurrency));

        // Limit == 0 on rate blocks immediately!
        var deniedZeroRate = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestRate, new ResourceScopeVector(sourceId: "src-zero-r"), 1));
        Assert.False(deniedZeroRate.IsGranted);
        Assert.Equal(WaitReason.RateLimit, deniedZeroRate.BlockingWaitReason);

        // Explicit override on Tenant A (limit 5) survives dynamic Spider/* reduction (2 -> 1); inherited Tenant B enters Draining!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(1)));
        var reducedWildcard = await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 1, revision: new PolicyRevision(2)));
        Assert.Equal(PolicyEnforcementState.Draining, reducedWildcard.EnforcementState);

        var snapA = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency);
        var snapB = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency);
        Assert.Equal(5, snapA.Limit);
        Assert.Equal(1, snapB.Limit);
        Assert.Equal(PolicyEnforcementState.Draining, snapB.EnforcementState);

        // WP03-02: Intra-batch duplicate IdempotencyGrantId throws ArgumentException; conflicting replay throws InvalidOperationException!
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await authority.TryAcquireBatchGrantsAsync(
            [
                new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "sq-dup"),
                new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "sq-dup"),
            ]));

        var idem1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "sq-idem-strict"));
        Assert.True(idem1.IsGranted);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeA, 2, idempotencyGrantId: "sq-idem-strict")));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestConcurrency, scopeB, 1, idempotencyGrantId: "sq-idem-strict")));

        // WP03-R2-05: Releasing all grants on inherited scopeB prunes the idle inherited concurrency row immediately,
        // while explicit scopeA AND an inherited rate row remain intact!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestRate, limit: 50, windowSeconds: 1, revision: new PolicyRevision(1)));
        var gRateInh = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w, 1, ResourceKind.RequestRate, new ResourceScopeVector(sourceId: "sq-rate-inh"), 1));
        Assert.True(gRateInh.IsGranted);

        Assert.Equal(1L, await authority.ReleaseConcurrencyGrantAsync(gB1.GrantId, 1));
        Assert.NotNull(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency));
        Assert.Equal(1L, await authority.ReleaseConcurrencyGrantAsync(gB2.GrantId, 1));
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency));

        // Freeze + ConfirmGrantStopped also prunes idle inherited concurrency row!
        var gFreezeInh = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("sq-w-frz"), 1, ResourceKind.RequestConcurrency, scopeB, 1));
        Assert.True(gFreezeInh.IsGranted);
        Assert.Equal(1, await authority.FreezeWorkerGrantsAsync(new WorkerId("sq-w-frz"), 1));
        Assert.True(await authority.ConfirmGrantStoppedAsync(gFreezeInh.GrantId));
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency));

        // Explicit concurrency row (scopeA) and inherited rate row (sq-rate-inh) stay intact!
        Assert.NotNull(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency));
        Assert.NotNull(await authority.GetPolicyAsync(ResourceScopeKind.Source, "sq-rate-inh", ResourceKind.RequestRate));
    }

    [Fact]
    public async Task SqliteSchedulePlanStore_OverlapReplace_CancelsActiveTasksFencesWorkerAndClosesAttempts_DuplicateSafe_AndCasSkip_WP03()
    {
        using var db = new TempSqliteDb();
        var t0 = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var clock = new ContractManualTimeProvider(t0);
        var opts = SqlitePersistenceOptions.FromDatabasePath(db.Path);

        using var frontier = new SqliteFrontierStore(opts, clock);
        await frontier.MigrateAsync();
        var planStore = frontier.CreateSchedulePlanStore();
        var engine = new CronosTriggerEngine(planStore, new CronosTriggerEngineOptions { CoordinatorId = "sq-replace-coord" }, clock);

        var planId = new PlanId("sq-replace-fence");
        var plan = new SchedulePlan(
            PlanId: planId,
            TenantId: new TenantId("t-sq-f"),
            SpiderId: new SpiderId("sp-sq-f"),
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(1),
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Coalesce,
            OverlapPolicy: OverlapPolicy.Replace,
            MaxCatchUpCount: 1,
            Revision: PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.FixedInterval,
            NextFireUtc: t0);
        await engine.UpsertPlanAsync(plan);

        // Fire Run 1 at t0, submit & claim an active task so an open runtime_attempt exists, then pause Run 1 (sets pause_mode)!
        var wave1 = await engine.TriggerDueAsync(t0);
        var run1Id = Assert.Single(wave1).CreatedRunId!.Value;
        var partition = new PartitionId(0);
        var worker = new WorkerId("sq-stale-worker");

        var spec = new TaskSpec(TaskKind.Operation, operationId: "op.test", inputPayloadUtf8: Encoding.UTF8.GetBytes("{\"id\":1}"), sourceId: "src-sq");
        var sub = await frontier.SubmitAsync(run1Id, partition, [new TaskSubmissionItem(spec)]);
        Assert.True(sub[0].Accepted);
        var claimed = await frontier.ClaimBatchAsync(run1Id, partition, worker, 1, TimeSpan.FromMinutes(5));
        var activeTask = Assert.Single(claimed);

        // Pause Run 1 (GracefulDrain sets pause_mode != NULL) so we prove Replace clears pause_mode = NULL and validates RunStateMachine!
        var pausedRun1 = await frontier.PauseRunAsync(run1Id, PauseMode.GracefulDrain, PolicyRevision.Zero);
        Assert.Equal(RunState.Pausing, pausedRun1.State);

        // WP03-03: Duplicate claim for t0 MUST NOT cancel Run 1!
        var dup = await planStore.TryClaimOccurrenceAndCreateRunAsync(new TriggerOccurrenceClaim(
            planId, t0, t0, "sq-coord-dup", PolicyRevision.Zero, t0.AddMinutes(1)));
        Assert.Equal(TriggerClaimStatus.DuplicateOccurrence, dup.Status);
        Assert.Equal(RunState.Pausing, (await frontier.GetRunAsync(run1Id))!.State);

        // Fire Run 2 at t0 + 1m -> OverlapPolicy.Replace cancels Run 1, clears pause_mode, cancels leased task (+1 lease_epoch), and closes open attempt!
        var wave2 = await engine.TriggerDueAsync(t0.AddMinutes(1));
        var run2Id = Assert.Single(wave2).CreatedRunId!.Value;
        Assert.NotEqual(run1Id, run2Id);

        var run1After = await frontier.GetRunAsync(run1Id);
        Assert.NotNull(run1After);
        Assert.Equal(RunState.Cancelled, run1After!.State);

        // Verify pause_mode IS NULL directly in SQLite runtime_run!
        await using (var verifyConn = new SqliteConnection(opts.ConnectionString))
        {
            await verifyConn.OpenAsync();
            await using var cmd = verifyConn.CreateCommand();
            cmd.CommandText = "SELECT pause_mode FROM runtime_run WHERE run_id = @rid;";
            cmd.Parameters.AddWithValue("@rid", run1Id.Value);
            Assert.True(await cmd.ExecuteScalarAsync() is null or DBNull);
        }

        var taskAfter = await frontier.GetTaskAsync(activeTask.TaskId);
        Assert.NotNull(taskAfter);
        Assert.Equal(TaskState.Cancelled, taskAfter!.State);
        Assert.Equal(activeTask.LeaseEpoch.Value + 1, taskAfter.LeaseEpoch);
        Assert.Null(taskAfter.LeaseOwner);

        var attempts = await frontier.QueryAttemptsAsync(activeTask.TaskId);
        var attempt = Assert.Single(attempts);
        Assert.Equal(TaskState.Cancelled, attempt.ResultingState);
        Assert.NotNull(attempt.CompletedAtUtc);

        // Stale worker attempting to commit with its old LeaseEpoch MUST be FencedRejected!
        var commitRes = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run1Id,
            partition,
            pausedRun1.Revision,
            [
                new CommitBatchItem(
                    activeTask.TaskId,
                    activeTask.LeaseEpoch,
                    worker,
                    TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [new ResultEmission("r-stale", "Test", 1, "{}"u8.ToArray())])),
                    "stale-sq-commit"),
            ]));
        Assert.False(commitRes[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, commitRes[0].Status);

        // WP03-04: CAS skip advance succeeds on exact match and rejects stale revision / wrong next_fire_utc!
        var currentPlan = (await planStore.GetPlanAsync(planId))!;
        Assert.False(await planStore.TryAdvanceSkippedScheduleAsync(planId, new PolicyRevision(99), currentPlan.NextFireUtc!.Value, t0.AddMinutes(5)));
        Assert.False(await planStore.TryAdvanceSkippedScheduleAsync(planId, currentPlan.Revision, t0, t0.AddMinutes(5)));
        Assert.True(await planStore.TryAdvanceSkippedScheduleAsync(planId, currentPlan.Revision, currentPlan.NextFireUtc!.Value, t0.AddMinutes(5)));
        Assert.Equal(t0.AddMinutes(5), (await planStore.GetPlanAsync(planId))!.NextFireUtc);
    }

    private sealed class TempSqliteDb : IDisposable
    {
        private readonly string _dir;

        public TempSqliteDb()
        {
            _dir = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"crawler-v7-sched-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_dir);
            Path = System.IO.Path.Combine(_dir, "scheduling.db");
        }

        public string Path { get; }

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
                // Best-effort cleanup.
            }
        }
    }

    private sealed class ContractManualTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private DateTimeOffset _utcNow = initialUtc;
        private long _ts = 1_000_000_000L;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public override long GetTimestamp() => Volatile.Read(ref _ts);

        public void Advance(TimeSpan delta)
        {
            _utcNow = _utcNow.Add(delta);
            Interlocked.Add(ref _ts, delta.Ticks);
        }
    }
}
