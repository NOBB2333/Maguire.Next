using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Persistence.PostgreSql;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Scheduling.Resources;
using Crawler.Scheduling.Triggers;
using Crawler.Transport.Http;
using Npgsql;
using Xunit;

namespace Crawler.Tests.Integration;

[Collection(PostgresIntegrationCollection.Name)]
public sealed class GlobalQuotaAndTriggerIntegrationTests(PostgresContainerFixture fixture)
{
    private readonly PostgresContainerFixture _fixture = fixture;

    [Fact]
    public async Task D08_FourWorkers_LiveKestrel_RealPostgres16_EnforcesGlobalHierarchicalAndCrossCuttingLimits()
    {
        Assert.Contains("PostgreSQL 16", _fixture.ServerVersion, StringComparison.OrdinalIgnoreCase);

        var pgOptions = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        await using var authority = new PostgresQuotaGrantAuthority(pgOptions);
        await authority.MigrateAsync();
        await ResetQuotaTablesAsync(_fixture.ConnectionString);

        await using var server = await WorkloadServerApp.StartAsync();

        var runTag = Guid.NewGuid().ToString("N")[..8];
        var tA = new TenantId($"d08-A-{runTag}");
        var tB = new TenantId($"d08-B-{runTag}");
        var tC = new TenantId($"d08-C-{runTag}");
        var tD = new TenantId($"d08-D-{runTag}");
        var solGoods = new SolutionId("goods");
        var spPrice = new SpiderId("price");
        var runA1 = new RunId($"d08-run-a1-{runTag}");
        var runA2 = new RunId($"d08-run-a2-{runTag}");
        var sharedSource = $"d08-shared-src-{runTag}";

        // Configure hierarchical + cross-cutting policies in real PostgreSQL 16:
        // Global = 10; Tenants A=4, B=4, C=4, D=4 (nominal sum 16 > Global 10!).
        // Tenant A Price Spider = 3; Run1 = 4, Run2 = 4 (Run1 + Run2 <= 3!).
        // Cross-tenant shared Source = 3 (shared across A & B, NEVER doubled to 6!).
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 10, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 5000, burstCapacity: 1000, windowSeconds: 1, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tA.Value, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tB.Value, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tC.Value, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tD.Value, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, solGoods, spPrice), ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Run, runA1.Value, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Run, runA2.Value, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, sharedSource, ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(1)));

        // Spin up 4 independent Worker stacks all pointing at the SAME PostgreSQL 16 authority + live Kestrel server.
        var workers = new WorkerStack[4];
        for (var i = 0; i < 4; i++)
        {
            workers[i] = new WorkerStack(new WorkerId($"d08-worker-{i + 1}"), 1, authority, server.BaseAddress);
        }

        try
        {
            // Phase 1: Oversubscribed Tenants A/B/C/D (nominal 16) vs Global=10 across 4 Workers!
            var tenants = new[] { tA, tB, tC, tD };
            var phase1Tasks = new Task[48];
            for (var i = 0; i < phase1Tasks.Length; i++)
            {
                var worker = workers[i % 4];
                var tenant = tenants[i % 4];
                var taskNum = i + 1;
                phase1Tasks[i] = ExecuteLiveSlowRequestAsync(
                    worker,
                    tenant,
                    solGoods,
                    new SpiderId($"sp-p1-{i % 4}"),
                    new RunId($"run-p1-{i % 4}-{runTag}"),
                    sourceId: $"src-p1-{i % 4}",
                    taskId: taskNum,
                    chunks: 5,
                    delayMs: 50);
            }

            await Task.WhenAll(phase1Tasks);

            Assert.Equal(48, server.Telemetry.TotalPhysicalRequests);
            Assert.True(
                server.Telemetry.PeakInFlightRequests <= 10,
                $"Global concurrency limit (10) breached on live Kestrel: observed PeakInFlight={server.Telemetry.PeakInFlightRequests}.");
            Assert.True(
                server.Telemetry.PeakInFlightRequests >= 4,
                $"Expected genuine multi-worker overlap (>= 4), observed PeakInFlight={server.Telemetry.PeakInFlightRequests}.");

            foreach (var t in tenants)
            {
                var tenantPeak = server.Telemetry.GetDimensionPeakInFlight($"tenant:{t.Value}");
                Assert.True(
                    tenantPeak <= 4,
                    $"Tenant '{t.Value}' concurrency limit (4) breached on live Kestrel: observed peak={tenantPeak}.");
            }

            Assert.Equal(0, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);

            // Phase 2: Tenant A Run1 (limit 4) + Run2 (limit 4) sharing A/goods/price Spider (limit 3)!
            server.Telemetry.Reset();
            var phase2Tasks = new Task[24];
            for (var i = 0; i < phase2Tasks.Length; i++)
            {
                var worker = workers[i % 4];
                var runId = (i % 2 == 0) ? runA1 : runA2;
                phase2Tasks[i] = ExecuteLiveSlowRequestAsync(
                    worker,
                    tA,
                    solGoods,
                    spPrice,
                    runId,
                    sourceId: $"src-p2-{i % 2}",
                    taskId: 100 + i,
                    chunks: 3,
                    delayMs: 25,
                    spiderHeaderOverride: ResourceScopeKey.FormatSpiderInstanceScope(tA, solGoods, spPrice));
            }

            await Task.WhenAll(phase2Tasks);

            var spiderPeak = server.Telemetry.GetDimensionPeakInFlight($"spider:{ResourceScopeKey.FormatSpiderInstanceScope(tA, solGoods, spPrice)}");
            Assert.Equal(24, server.Telemetry.TotalPhysicalRequests);
            Assert.True(spiderPeak <= 3, $"A/goods/price Spider limit (3) breached across Run1+Run2: observed peak={spiderPeak}.");
            Assert.Equal(0, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);

            // Phase 3: Cross-tenant shared Source (limit 3) hit simultaneously by Tenant A (limit 4) and Tenant B (limit 4)!
            server.Telemetry.Reset();
            var phase3Tasks = new Task[24];
            for (var i = 0; i < phase3Tasks.Length; i++)
            {
                var worker = workers[i % 4];
                var tenant = (i % 2 == 0) ? tA : tB;
                phase3Tasks[i] = ExecuteLiveSlowRequestAsync(
                    worker,
                    tenant,
                    solGoods,
                    new SpiderId($"sp-p3-{i % 2}"),
                    new RunId($"run-p3-{i % 2}-{runTag}"),
                    sourceId: sharedSource,
                    taskId: 200 + i,
                    chunks: 3,
                    delayMs: 25);
            }

            await Task.WhenAll(phase3Tasks);

            var sharedSourcePeak = server.Telemetry.GetDimensionPeakInFlight($"source:{sharedSource}");
            Assert.Equal(24, server.Telemetry.TotalPhysicalRequests);
            Assert.True(sharedSourcePeak <= 3, $"Cross-tenant shared Source limit (3) breached: observed peak={sharedSourcePeak}.");
            Assert.Equal(0, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, sharedSource, ResourceKind.RequestConcurrency)).InFlight);

            // Phase 4: Dynamic Live Reduction (Global 10 -> 3) while sustained in-flight load is active!
            server.Telemetry.Reset();
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tA.Value, ResourceKind.RequestConcurrency, limit: 10, revision: new PolicyRevision(2)));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tB.Value, ResourceKind.RequestConcurrency, limit: 10, revision: new PolicyRevision(2)));

            var sustainedWave = Enumerable.Range(0, 10)
                .Select(i => ExecuteLiveSlowRequestAsync(
                    workers[i % 4],
                    i % 2 == 0 ? tA : tB,
                    solGoods,
                    new SpiderId("sp-drain"),
                    new RunId($"run-drain-{runTag}"),
                    sourceId: $"src-drain-{i % 2}",
                    taskId: 300 + i,
                    chunks: 6,
                    delayMs: 80))
                .ToArray();

            // Wait until real in-flight in PG exceeds the upcoming reduced limit (3).
            var reachedHighInFlight = await WaitUntilAsync(
                async () => (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight >= 5,
                TimeSpan.FromSeconds(5));
            Assert.True(reachedHighInFlight, "Expected >= 5 concurrent requests in-flight in PostgreSQL before dynamic reduction.");

            // Apply live dynamic reduction 10 -> 3 -> MUST enter PolicyEnforcementState.Draining!
            var reducedPolicy = await authority.UpdatePolicyAsync(
                new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(2)));
            Assert.Equal(PolicyEnforcementState.Draining, reducedPolicy.EnforcementState);

            // Launch additional concurrent wave while draining; ZERO duringDrainWave requests may enter Kestrel while InFlight > 3 (WP03-11)!
            var drainSource = $"src-during-drain-{runTag}";
            var duringDrainWave = Enumerable.Range(0, 8)
                .Select(i => ExecuteLiveSlowRequestAsync(
                    workers[i % 4],
                    i % 2 == 0 ? tA : tB,
                    solGoods,
                    new SpiderId("sp-drain"),
                    new RunId($"run-drain-{runTag}"),
                    sourceId: drainSource,
                    taskId: 400 + i,
                    chunks: 2,
                    delayMs: 25))
                .ToArray();

            // Continuously sample while active Kestrel requests > 3: ZERO during-drain requests may slip through!
            var sampledHighWhileDraining = false;
            var pollEnd = DateTimeOffset.UtcNow.AddMilliseconds(350);
            while (DateTimeOffset.UtcNow < pollEnd)
            {
                var activeOnServer = server.Telemetry.ActiveInFlightRequests;
                var drainArrivals = server.Telemetry.GetDimensionTotalRequests($"source:{drainSource}");
                if (activeOnServer > 3)
                {
                    sampledHighWhileDraining = true;
                    Assert.Equal(0L, drainArrivals);
                }
                else if (drainArrivals > 0)
                {
                    break;
                }

                await Task.Delay(10);
            }

            Assert.True(sampledHighWhileDraining, "Expected to observe live Kestrel ActiveInFlightRequests > 3 during Draining window.");

            await Task.WhenAll(sustainedWave.Concat(duringDrainWave));

            Assert.Equal(8L, server.Telemetry.GetDimensionTotalRequests($"source:{drainSource}"));
            Assert.True(
                server.Telemetry.GetDimensionPeakInFlight($"source:{drainSource}") <= 3,
                $"duringDrainWave breached reduced limit (3): peak={server.Telemetry.GetDimensionPeakInFlight($"source:{drainSource}")}.");

            var postDrainSnap = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
            Assert.Equal(PolicyEnforcementState.Satisfied, postDrainSnap.EnforcementState);
            Assert.Equal(0, postDrainSnap.InFlight);

            // Post-drain wave MUST observe PeakInFlight <= 3 on live Kestrel!
            server.Telemetry.Reset();
            var postDrainWave = Enumerable.Range(0, 16)
                .Select(i => ExecuteLiveSlowRequestAsync(
                    workers[i % 4],
                    i % 2 == 0 ? tA : tB,
                    solGoods,
                    new SpiderId("sp-post-drain"),
                    new RunId($"run-post-drain-{runTag}"),
                    sourceId: $"src-post-{i % 2}",
                    taskId: 500 + i,
                    chunks: 3,
                    delayMs: 25))
                .ToArray();
            await Task.WhenAll(postDrainWave);

            Assert.Equal(16, server.Telemetry.TotalPhysicalRequests);
            Assert.True(
                server.Telemetry.PeakInFlightRequests <= 3,
                $"Post-drain Global limit (3) breached on live Kestrel: PeakInFlight={server.Telemetry.PeakInFlightRequests}.");
        }
        finally
        {
            foreach (var w in workers)
            {
                w.Dispose();
            }
        }
    }

    [Fact]
    public async Task D08_FaultInjections_WorkerCrashFreeze_AuthorityOutageFailClosed_DuplicateRelease_AndObserverParity_RealPostgres16()
    {
        var pgOptions = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        await using var pgAuthority = new PostgresQuotaGrantAuthority(pgOptions);
        await pgAuthority.MigrateAsync();
        await ResetQuotaTablesAsync(_fixture.ConnectionString);

        var faultAuthority = new ToggleOutageQuotaGrantAuthority(pgAuthority);
        await using var server = await WorkloadServerApp.StartAsync();

        var runTag = Guid.NewGuid().ToString("N")[..8];
        var freezeSource = $"d08-freeze-src-{runTag}";
        var tenant = new TenantId($"d08-fault-t-{runTag}");
        var sol = new SolutionId("goods");
        var sp = new SpiderId("sp-fault");
        var runId = new RunId($"run-fault-{runTag}");

        await pgAuthority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 20, revision: new PolicyRevision(1)));
        await pgAuthority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 5000, burstCapacity: 1000, windowSeconds: 1, revision: new PolicyRevision(1)));
        await pgAuthority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, freezeSource, ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(1)));

        using var worker1 = new WorkerStack(new WorkerId("fault-w-1"), 1, faultAuthority, server.BaseAddress);
        using var worker2 = new WorkerStack(new WorkerId("fault-w-2"), 1, faultAuthority, server.BaseAddress);
        using var worker3 = new WorkerStack(new WorkerId("fault-w-3"), 1, faultAuthority, server.BaseAddress);
        using var worker4 = new WorkerStack(new WorkerId("fault-w-4"), 1, faultAuthority, server.BaseAddress);

        // 1. Worker 1 acquires 2 active grants on freezeSource (limit 3) and simulates a crash -> FreezeWorkerGrantsAsync!
        var freezeScope = new ResourceScopeVector(tenantId: tenant, solutionId: sol, spiderId: sp, runId: runId, sourceId: freezeSource);
        var crashedPermit1 = await worker1.Governor.AcquireAsync(new ResourceReservationRequest(freezeScope, ResourceKind.RequestConcurrency));
        var crashedPermit2 = await worker1.Governor.AcquireAsync(new ResourceReservationRequest(freezeScope, ResourceKind.RequestConcurrency));

        var frozenCount = await pgAuthority.FreezeWorkerGrantsAsync(new WorkerId("fault-w-1"), 1);
        Assert.Equal(2, frozenCount);

        var frozenSnap = await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, freezeSource, ResourceKind.RequestConcurrency);
        Assert.Equal(2, frozenSnap.InFlight);
        Assert.Equal(2, frozenSnap.FrozenInFlight);
        Assert.Equal(1, frozenSnap.Available);

        // Workers 2, 3, 4 send 9 concurrent live HTTP requests to Kestrel -> MUST NOT steal frozen slots (peak <= 1)!
        var survivingWorkers = new[] { worker2, worker3, worker4 };
        await Task.WhenAll(Enumerable.Range(0, 9).Select(i =>
            ExecuteLiveSlowRequestAsync(survivingWorkers[i % 3], tenant, sol, sp, runId, freezeSource, taskId: 1000 + i, chunks: 3, delayMs: 20)));

        Assert.Equal(9, server.Telemetry.TotalPhysicalRequests);
        Assert.True(
            server.Telemetry.GetDimensionPeakInFlight($"source:{freezeSource}") <= 1,
            $"Frozen worker slots were stolen! Observed peak={server.Telemetry.GetDimensionPeakInFlight($"source:{freezeSource}")} (expected <= 1).");

        // Confirm stop boundary for both frozen grants -> capacity reclaimed!
        Assert.True(await pgAuthority.ConfirmGrantStoppedAsync(crashedPermit1.GrantId));
        Assert.False(await pgAuthority.ConfirmGrantStoppedAsync(crashedPermit1.GrantId)); // Idempotent!
        Assert.True(await pgAuthority.ConfirmGrantStoppedAsync(crashedPermit2.GrantId));
        Assert.Equal(0, (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, freezeSource, ResourceKind.RequestConcurrency)).InFlight);

        // Now surviving workers can use up to all 3 slots!
        server.Telemetry.Reset();
        await Task.WhenAll(Enumerable.Range(0, 12).Select(i =>
            ExecuteLiveSlowRequestAsync(survivingWorkers[i % 3], tenant, sol, sp, runId, freezeSource, taskId: 1100 + i, chunks: 5, delayMs: 50)));
        var reclaimedPeak = server.Telemetry.GetDimensionPeakInFlight($"source:{freezeSource}");
        Assert.InRange(reclaimedPeak, 2, 3);

        // 2. Duplicate release idempotency against real PG 16 (zero underflow).
        var single = await pgAuthority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("fault-w-2"), 1, ResourceKind.RequestConcurrency, freezeScope));
        Assert.True(single.IsGranted);
        Assert.Equal(1, await pgAuthority.ReleaseConcurrencyGrantAsync(single.GrantId, 1));
        Assert.Equal(0, await pgAuthority.ReleaseConcurrencyGrantAsync(single.GrantId, 1));
        Assert.Equal(0, await pgAuthority.ReleaseConcurrencyGrantAsync(single.GrantId, 1));
        Assert.Equal(0, (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, freezeSource, ResourceKind.RequestConcurrency)).InFlight);

        // 3. Authority outage fail-closed: ZERO unauthorized HTTP requests reach live Kestrel!
        server.Telemetry.Reset();
        faultAuthority.IsOutage = true;
        var outageFailures = 0;
        for (var i = 0; i < 4; i++)
        {
            var ex = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
                await ExecuteLiveSlowRequestAsync(worker2, tenant, sol, sp, runId, freezeSource, taskId: 1200 + i, chunks: 1, delayMs: 5));
            Assert.Equal(WaitReason.GrantUnavailable, ex.PrimaryWaitReason);
            outageFailures++;
        }

        Assert.Equal(4, outageFailures);
        Assert.Equal(0, server.Telemetry.TotalPhysicalRequests);

        // Restore authority -> live HTTP requests succeed cleanly again!
        faultAuthority.IsOutage = false;
        await ExecuteLiveSlowRequestAsync(worker2, tenant, sol, sp, runId, freezeSource, taskId: 1250, chunks: 1, delayMs: 5);
        Assert.Equal(1, server.Telemetry.TotalPhysicalRequests);

        // 4. Observer ON vs Observer OFF quota parity!
        var recordingObserver = new CountingExecutionObserver();
        using var workerObsOn = new WorkerStack(new WorkerId("obs-on-w"), 1, pgAuthority, server.BaseAddress, observer: recordingObserver, enableObserver: true);
        using var workerObsOff = new WorkerStack(new WorkerId("obs-off-w"), 1, pgAuthority, server.BaseAddress, observer: recordingObserver, enableObserver: false);

        var obsSrc = $"d08-obs-src-{runTag}";
        await pgAuthority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, obsSrc, ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(1)));

        server.Telemetry.Reset();
        var grantedBeforeOn = (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, obsSrc, ResourceKind.RequestConcurrency)).Granted;
        await Task.WhenAll(Enumerable.Range(0, 12).Select(i =>
            ExecuteLiveSlowRequestAsync(workerObsOn, tenant, sol, sp, runId, obsSrc, taskId: 1300 + i, chunks: 2, delayMs: 10)));
        var httpOn = server.Telemetry.TotalPhysicalRequests;
        var grantedDeltaOn = (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, obsSrc, ResourceKind.RequestConcurrency)).Granted - grantedBeforeOn;
        Assert.True(recordingObserver.RequestCompletedCount >= 12);

        server.Telemetry.Reset();
        var grantedBeforeOff = (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, obsSrc, ResourceKind.RequestConcurrency)).Granted;
        await Task.WhenAll(Enumerable.Range(0, 12).Select(i =>
            ExecuteLiveSlowRequestAsync(workerObsOff, tenant, sol, sp, runId, obsSrc, taskId: 1400 + i, chunks: 2, delayMs: 10)));
        var httpOff = server.Telemetry.TotalPhysicalRequests;
        var grantedDeltaOff = (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, obsSrc, ResourceKind.RequestConcurrency)).Granted - grantedBeforeOff;

        Assert.Equal(12, httpOn);
        Assert.Equal(httpOn, httpOff);
        Assert.Equal(12, grantedDeltaOn);
        Assert.Equal(grantedDeltaOn, grantedDeltaOff);
        Assert.Equal(0, (await pgAuthority.GetScopeSnapshotAsync(ResourceScopeKind.Source, obsSrc, ResourceKind.RequestConcurrency)).InFlight);
    }

    [Fact]
    public async Task P17_FourConcurrentCoordinators_100DuePlans_RealPostgres16_ZeroDuplicateTriggers_AndOverlapPolicies()
    {
        var pgOptions = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        await using var frontier = new PostgresFrontierStore(pgOptions);
        await frontier.MigrateAsync();

        var planPrefix = $"p17-{Guid.NewGuid():N}"[..16];
        var dueAtUtc = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var pollNowUtc = dueAtUtc.AddSeconds(5);

        await using (var seedStore = new PostgresSchedulePlanStore(pgOptions))
        {
            var seedEngine = new CronosTriggerEngine(seedStore, new CronosTriggerEngineOptions { CoordinatorId = "seed" });
            for (var i = 0; i < 100; i++)
            {
                var plan = new SchedulePlan(
                    PlanId: new PlanId(string.Create(CultureInfo.InvariantCulture, $"{planPrefix}-plan-{i:D3}")),
                    TenantId: new TenantId($"t-p17-{i % 4}"),
                    SpiderId: new SpiderId($"sp-p17-{i % 10}"),
                    CronExpression: "*/5 * * * *",
                    Interval: null,
                    TimeZoneId: "UTC",
                    Enabled: true,
                    MisfirePolicy: MisfirePolicy.Coalesce,
                    OverlapPolicy: OverlapPolicy.Allow,
                    MaxCatchUpCount: 1,
                    Revision: PolicyRevision.Zero,
                    ScheduleKind: ScheduleKind.Cron,
                    SolutionId: new SolutionId("sol-p17"),
                    NextFireUtc: dueAtUtc);
                await seedEngine.UpsertPlanAsync(plan);
            }
        }

        // Launch 4 independent Coordinators polling all 100 due plans simultaneously against real PostgreSQL 16!
        var coordStores = Enumerable.Range(1, 4).Select(_ => new PostgresSchedulePlanStore(pgOptions)).ToArray();
        try
        {
            var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var pollTasks = Enumerable.Range(0, 4)
                .Select(i => Task.Run(async () =>
                {
                    var coordId = $"pg-coord-{i + 1}";
                    var engine = new CronosTriggerEngine(coordStores[i], new CronosTriggerEngineOptions { CoordinatorId = coordId });
                    await startGate.Task;
                    return await engine.PollAndFireDuePlansAsync(coordId, pollNowUtc, maxPlans: 200);
                }))
                .ToArray();

            startGate.SetResult();
            var coordResults = await Task.WhenAll(pollTasks);

            var allFired = coordResults
                .SelectMany(static r => r)
                .Where(o => o.PlanId.Value.StartsWith(planPrefix, StringComparison.Ordinal))
                .ToList();

            // EXACTLY 100 unique trigger occurrences and 100 unique Runs created — ZERO duplicates!
            Assert.Equal(100, allFired.Count);
            Assert.Equal(100, allFired.Select(static o => o.PlanId.Value).Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(100, allFired.Select(static o => o.CreatedRunId!.Value.Value).Distinct(StringComparer.Ordinal).Count());

            // Verify directly in PostgreSQL 16 authoritative tables!
            await using var conn = new NpgsqlConnection(_fixture.ConnectionString);
            await conn.OpenAsync();

            await using (var occCmd = new NpgsqlCommand(
                "SELECT COUNT(*) FROM runtime.trigger_occurrence WHERE plan_id LIKE @p;",
                conn))
            {
                occCmd.Parameters.AddWithValue("@p", planPrefix + "%");
                var occCount = Convert.ToInt64(await occCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
                Assert.Equal(100L, occCount);
            }

            await using (var runCmd = new NpgsqlCommand(
                "SELECT COUNT(*) FROM runtime.run WHERE idempotency_key LIKE @p;",
                conn))
            {
                runCmd.Parameters.AddWithValue("@p", $"trigger:{planPrefix}%");
                var runCount = Convert.ToInt64(await runCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
                Assert.Equal(100L, runCount);
            }

            // Second simultaneous 4-Coordinator poll wave at same timestamp -> 0 additional triggers!
            var secondWave = await Task.WhenAll(Enumerable.Range(0, 4).Select(i => Task.Run(async () =>
            {
                var coordId = $"pg-coord-{i + 1}";
                var engine = new CronosTriggerEngine(coordStores[i], new CronosTriggerEngineOptions { CoordinatorId = coordId });
                return await engine.PollAndFireDuePlansAsync(coordId, pollNowUtc, maxPlans: 200);
            })));
            var secondWaveFired = secondWave
                .SelectMany(static r => r)
                .Where(o => o.PlanId.Value.StartsWith(planPrefix, StringComparison.Ordinal))
                .ToList();
            Assert.Empty(secondWaveFired);

            // Also verify OverlapPolicy.Forbid & OverlapPolicy.Replace atomically against real PG 16 runtime.run!
            var ovEngine = new CronosTriggerEngine(coordStores[0], new CronosTriggerEngineOptions { CoordinatorId = "pg-coord-ov" });
            var forbidId = new PlanId($"{planPrefix}-ov-forbid");
            var replaceId = new PlanId($"{planPrefix}-ov-replace");

            await ovEngine.UpsertPlanAsync(new SchedulePlan(
                forbidId, new TenantId("t-ov"), new SpiderId("sp-ov"), null, TimeSpan.FromMinutes(1), "UTC",
                Enabled: true, MisfirePolicy.Coalesce, OverlapPolicy.Forbid, 1, PolicyRevision.Zero,
                ScheduleKind: ScheduleKind.FixedInterval, NextFireUtc: dueAtUtc));
            await ovEngine.UpsertPlanAsync(new SchedulePlan(
                replaceId, new TenantId("t-ov"), new SpiderId("sp-ov"), null, TimeSpan.FromMinutes(1), "UTC",
                Enabled: true, MisfirePolicy.Coalesce, OverlapPolicy.Replace, 1, PolicyRevision.Zero,
                ScheduleKind: ScheduleKind.FixedInterval, NextFireUtc: dueAtUtc));

            var ovWave1 = await ovEngine.PollAndFireDuePlansAsync("pg-coord-ov", dueAtUtc, maxPlans: 200);
            var origReplaceRun = Assert.Single(ovWave1, o => o.PlanId == replaceId).CreatedRunId!.Value;
            Assert.Single(ovWave1, o => o.PlanId == forbidId);

            var ovWave2 = await ovEngine.PollAndFireDuePlansAsync("pg-coord-ov", dueAtUtc.AddMinutes(1), maxPlans: 200);
            Assert.DoesNotContain(ovWave2, o => o.PlanId == forbidId);
            var newReplaceRun = Assert.Single(ovWave2, o => o.PlanId == replaceId).CreatedRunId!.Value;
            Assert.NotEqual(origReplaceRun, newReplaceRun);
            Assert.Equal(RunState.Cancelled, (await frontier.GetRunAsync(origReplaceRun))!.State);
            Assert.Equal(RunState.Running, (await frontier.GetRunAsync(newReplaceRun))!.State);
        }
        finally
        {
            foreach (var store in coordStores)
            {
                await store.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task D08_LiveKestrel_RealPostgres16_PostRetryRangeRedirectMetering_LimitZero_AndMultiWorkerRateBatchingRevocation()
    {
        var pgOptions = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        await using var authority = new PostgresQuotaGrantAuthority(pgOptions);
        await authority.MigrateAsync();
        await ResetQuotaTablesAsync(_fixture.ConnectionString);

        await using var server = await WorkloadServerApp.StartAsync();

        var runTag = Guid.NewGuid().ToString("N")[..8];
        var tenant = new TenantId($"d08-m-{runTag}");
        var sol = new SolutionId("goods");
        var sp = new SpiderId("sp-meter");
        var runId = new RunId($"run-meter-{runTag}");
        var meterSource = $"src-meter-{runTag}";
        var zeroConcSrc = $"src-zero-c-{runTag}";
        var zeroRateSrc = $"src-zero-r-{runTag}";
        var batchSrc = $"src-batch-pg-{runTag}";

        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 20, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, meterSource, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, meterSource, ResourceKind.RequestRate, limit: 100, burstCapacity: 50, windowSeconds: 1, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, zeroConcSrc, ResourceKind.RequestConcurrency, limit: 0, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, zeroRateSrc, ResourceKind.RequestRate, limit: 0, windowSeconds: 1, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, batchSrc, ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, batchSrc, ResourceKind.RequestRate, limit: 1000, burstCapacity: 0, windowSeconds: 1, revision: new PolicyRevision(1)));

        using var workerA = new WorkerStack(new WorkerId("meter-w-A"), 1, authority, server.BaseAddress, enableBoundedRateBatching: true);
        using var workerB = new WorkerStack(new WorkerId("meter-w-B"), 1, authority, server.BaseAddress, enableBoundedRateBatching: true);

        var ctx = new RequestExecutionContext(runId, new GlobalTaskId(5001), AttemptEpoch.Initial, tenant, sol, sp, "1.0.0", PolicyRevision.Zero, TaskClass: "meter");

        // 1. POST metering (/api/echo-body)
        var postSpec = new RequestSpec(
            method: "POST",
            uri: new Uri(server.BaseAddress, "/api/echo-body"),
            sourceId: meterSource,
            body: new JsonUtf8BodySpec(Encoding.UTF8.GetBytes("{\"probe\":\"post-metering\"}")),
            retryPolicy: RetryPolicy.None);
        await using (var postResp = await workerA.Executor.ExecuteAsync(postSpec, ctx))
        {
            Assert.Equal(200, postResp.StatusCode);
        }

        // 2. Retry 429 metering (/api/flaky?failCount=1&status=429&retryAfter=0 -> 2 physical attempts metered!)
        var rateGrantedBeforeRetry = (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, meterSource, ResourceKind.RequestRate)).Granted;
        var flakySpec = new RequestSpec(
            method: "GET",
            uri: new Uri(server.BaseAddress, $"/api/flaky?key=d08-{runTag}&failCount=1&status=429&retryAfter=0"),
            sourceId: meterSource,
            retryPolicy: new RetryPolicy(maxAttempts: 2, baseDelay: TimeSpan.FromMilliseconds(10), maxDelay: TimeSpan.FromMilliseconds(50)));
        await using (var flakyResp = await workerA.Executor.ExecuteAsync(flakySpec, ctx with { TaskId = new GlobalTaskId(5002) }))
        {
            Assert.Equal(200, flakyResp.StatusCode);
        }

        var concSnapAfterRetry = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, meterSource, ResourceKind.RequestConcurrency);
        Assert.Equal(0, concSnapAfterRetry.InFlight);
        Assert.True(concSnapAfterRetry.Granted >= 3, $"Expected >= 3 concurrency admissions (1 POST + 2 retry attempts), got {concSnapAfterRetry.Granted}.");
        Assert.True(server.Telemetry.GetEndpointCount("/api/flaky") == 2);

        // 3. Range 206 metering (POST /api/signed-c/download with Range: bytes=0-63)
        var fileToken = $"tok-{runTag}";
        var rangePayload = Encoding.UTF8.GetBytes($"{{\"fileToken\":\"{fileToken}\"}}");
        var sigC = WorkloadGoldenData.ComputeSignatureC(server.Options.DefaultSigningSecret, fileToken, rangePayload);
        var rangeSpec = new RequestSpec(
            method: "POST",
            uri: new Uri(server.BaseAddress, "/api/signed-c/download?size=1024"),
            sourceId: meterSource,
            headers:
            [
                new("X-File-Token", fileToken),
                new("X-Sig-C", sigC),
                new("Range", "bytes=0-63"),
            ],
            body: new BytesBodySpec(rangePayload, "application/json"),
            retryPolicy: RetryPolicy.None);
        await using (var rangeResp = await workerA.Executor.ExecuteAsync(rangeSpec, ctx with { TaskId = new GlobalTaskId(5003) }))
        {
            Assert.Equal(206, rangeResp.StatusCode);
            Assert.Equal(64L, rangeResp.Metadata.ContentLength);
        }

        // 4. Redirect hop metering (/api/redirect/safe -> 302 -> /api/echo-headers)
        var concBeforeRedirect = (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, meterSource, ResourceKind.RequestConcurrency)).Granted;
        var redirectSpec = new RequestSpec(
            method: "GET",
            uri: new Uri(server.BaseAddress, "/api/redirect/safe"),
            sourceId: meterSource,
            retryPolicy: RetryPolicy.None);
        await using (var redirResp = await workerA.Executor.ExecuteAsync(redirectSpec, ctx with { TaskId = new GlobalTaskId(5004) }))
        {
            Assert.Equal(200, redirResp.StatusCode);
        }

        var concAfterRedirect = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, meterSource, ResourceKind.RequestConcurrency);
        Assert.Equal(0, concAfterRedirect.InFlight);
        Assert.True(concAfterRedirect.Granted - concBeforeRedirect >= 2, "Expected both redirect hop and target hop to be metered against PostgreSQL quota.");
        Assert.Equal(1L, server.Telemetry.GetEndpointCount("/api/redirect/safe"));
        Assert.Equal(1L, server.Telemetry.GetEndpointCount("/api/echo-headers"));
        Assert.True(rateGrantedBeforeRetry >= 1);

        // 5. Limit == 0 blocks immediately on PG 16 (ZERO physical requests reach Kestrel)!
        server.Telemetry.Reset();
        var zeroConcSpec = new RequestSpec("GET", new Uri(server.BaseAddress, "/api/echo-headers"), sourceId: zeroConcSrc, overallDeadline: TimeSpan.FromMilliseconds(50), retryPolicy: RetryPolicy.None);
        var zeroConcEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerA.Executor.ExecuteAsync(zeroConcSpec, ctx with { TaskId = new GlobalTaskId(5005) }));
        Assert.Equal(WaitReason.SourceLimit, zeroConcEx.PrimaryWaitReason);

        var zeroRateSpec = new RequestSpec("GET", new Uri(server.BaseAddress, "/api/echo-headers"), sourceId: zeroRateSrc, overallDeadline: TimeSpan.FromMilliseconds(50), retryPolicy: RetryPolicy.None);
        var zeroRateEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerA.Executor.ExecuteAsync(zeroRateSpec, ctx with { TaskId = new GlobalTaskId(5006) }));
        Assert.Equal(WaitReason.RateLimit, zeroRateEx.PrimaryWaitReason);
        Assert.Equal(0L, server.Telemetry.TotalPhysicalRequests);

        // 6. WP03-05: Multi-worker bounded rate-credit batching revocation on real PostgreSQL 16!
        var batchSpec = new RequestSpec("GET", new Uri(server.BaseAddress, "/api/echo-headers"), sourceId: batchSrc, overallDeadline: TimeSpan.FromMilliseconds(80), retryPolicy: RetryPolicy.None);
        await using (var firstBatchResp = await workerB.Executor.ExecuteAsync(batchSpec, ctx with { TaskId = new GlobalTaskId(5007) }))
        {
            Assert.Equal(200, firstBatchResp.StatusCode);
        }

        Assert.True(workerB.Governor.CachedRateBucketCount >= 1, "Expected Worker B to cache bounded surplus rate credits.");

        // Worker A reduces batchSrc rate 1000 -> 0 in PostgreSQL 16 -> Worker B's VERY NEXT request revokes stale cache immediately!
        await workerA.Governor.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, batchSrc, ResourceKind.RequestRate, limit: 0, windowSeconds: 1, revision: new PolicyRevision(2)));
        server.Telemetry.Reset();
        var revokedEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerB.Executor.ExecuteAsync(batchSpec, ctx with { TaskId = new GlobalTaskId(5008) }));
        Assert.Equal(WaitReason.RateLimit, revokedEx.PrimaryWaitReason);
        Assert.Equal(0L, server.Telemetry.TotalPhysicalRequests);
        Assert.Equal(0, workerB.Governor.CachedRateBucketCount);

        // 7. WP03-14: WorkloadServerTelemetry.BeginRequest / EndRequest symmetry never leaks _dimensions!
        var standaloneTelemetry = new WorkloadServerTelemetry();
        standaloneTelemetry.BeginRequest(
            "GET",
            "/probe-sym",
            DateTimeOffset.UtcNow,
            new Dictionary<string, string[]> { ["X-Source-Id"] = ["sym-src"] },
            new Dictionary<string, string>());
        standaloneTelemetry.EndRequest();
        Assert.Equal(0L, standaloneTelemetry.ActiveInFlightRequests);
        Assert.Equal(0L, standaloneTelemetry.GetDimensionActiveInFlight("path:/probe-sym"));
        Assert.Equal(0L, standaloneTelemetry.GetDimensionActiveInFlight("source:sym-src"));
    }

    [Fact]
    public async Task WP03_RealPostgres16_ConcurrencyRaces_WildcardPropagation_AndOverlapReplaceTaskFencing()
    {
        var pgOptions = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        await using var authority = new PostgresQuotaGrantAuthority(pgOptions);
        await using var frontier = new PostgresFrontierStore(pgOptions);
        await frontier.MigrateAsync();
        await ResetQuotaTablesAsync(_fixture.ConnectionString);

        var runTag = Guid.NewGuid().ToString("N")[..8];

        // 1. WP03-02a: 10 parallel first-insert UpdatePolicyAsync on the exact same brand-new scope -> 0 23505 crashes!
        var raceSource = $"pg-race-src-{runTag}";
        var policyRaceTasks = Enumerable.Range(0, 10)
            .Select(_ => Task.Run(async () => await authority.UpdatePolicyAsync(
                new ResourcePolicy(ResourceScopeKind.Source, raceSource, ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(1)))))
            .ToArray();
        var policyRaceResults = await Task.WhenAll(policyRaceTasks);
        Assert.All(policyRaceResults, static r => Assert.Equal(5L, r.Limit));

        // 2. WP03-02b: 10 parallel TryAcquireGrantAsync with identical new IdempotencyGrantId -> 0 23505 crashes, exact InFlight == 1!
        var sharedIdemId = $"pg-idem-race-{runTag}";
        var raceScope = new ResourceScopeVector(sourceId: raceSource);
        var grantRaceTasks = Enumerable.Range(0, 10)
            .Select(_ => Task.Run(async () => await authority.TryAcquireGrantAsync(
                new QuotaGrantRequest(new WorkerId("pg-w-race"), 1, ResourceKind.RequestConcurrency, raceScope, 1, idempotencyGrantId: sharedIdemId))))
            .ToArray();
        var grantRaceResults = await Task.WhenAll(grantRaceTasks);
        Assert.All(grantRaceResults, r =>
        {
            Assert.True(r.IsGranted);
            Assert.Equal(sharedIdemId, r.GrantId);
        });
        Assert.Equal(1L, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, raceSource, ResourceKind.RequestConcurrency)).InFlight);

        // Conflicting replay parameter throws InvalidOperationException; intra-batch duplicate throws ArgumentException!
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-race"), 1, ResourceKind.RequestConcurrency, raceScope, 2, idempotencyGrantId: sharedIdemId)));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await authority.TryAcquireBatchGrantsAsync(
            [
                new QuotaGrantRequest(new WorkerId("pg-w-race"), 1, ResourceKind.RequestConcurrency, raceScope, 1, idempotencyGrantId: $"dup-{runTag}"),
                new QuotaGrantRequest(new WorkerId("pg-w-race"), 1, ResourceKind.RequestConcurrency, raceScope, 1, idempotencyGrantId: $"dup-{runTag}"),
            ]));
        await authority.ReleaseConcurrencyGrantAsync(sharedIdemId, 1);

        // 3. WP03-01: Multi-tenant Spider/* isolation, explicit override protection, dynamic "*" propagation & no commit on denial on real PG 16!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(1)));
        var tA = new TenantId($"pg-wA-{runTag}");
        var tB = new TenantId($"pg-wB-{runTag}");
        var tC = new TenantId($"pg-wC-{runTag}");
        var sol = new SolutionId("goods");
        var sp = new SpiderId("price");
        var scopeA = new ResourceScopeVector(tenantId: tA, solutionId: sol, spiderId: sp);
        var scopeB = new ResourceScopeVector(tenantId: tB, solutionId: sol, spiderId: sp);

        var gA1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-1"), 1, ResourceKind.RequestConcurrency, scopeA, 1));
        var gA2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-1"), 1, ResourceKind.RequestConcurrency, scopeA, 1));
        var gB1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-1"), 1, ResourceKind.RequestConcurrency, scopeB, 1));
        var gB2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-1"), 1, ResourceKind.RequestConcurrency, scopeB, 1));
        Assert.True(gA1.IsGranted && gA2.IsGranted && gB1.IsGranted && gB2.IsGranted);

        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tC.Value, ResourceKind.RequestConcurrency, limit: 0, revision: new PolicyRevision(1)));
        var deniedC = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-1"), 1, ResourceKind.RequestConcurrency, new ResourceScopeVector(tenantId: tC, solutionId: sol, spiderId: sp), 1));
        Assert.False(deniedC.IsGranted);
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, sol, sp), ResourceKind.RequestConcurrency));

        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(1)));
        var reducedStar = await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 1, revision: new PolicyRevision(2)));
        Assert.Equal(PolicyEnforcementState.Draining, reducedStar.EnforcementState);
        Assert.Equal(5L, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency)).Limit);
        var pgSnapB = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency);
        Assert.Equal(1L, pgSnapB.Limit);
        Assert.Equal(PolicyEnforcementState.Draining, pgSnapB.EnforcementState);

        // 4. WP03-02c + WP03-03 + WP03-04: PostgresSchedulePlanStore concurrent upsert race, OverlapPolicy.Replace task/attempt fencing, & CAS skip!
        await using var planStore = new PostgresSchedulePlanStore(pgOptions);
        var planId = new PlanId($"pg-rep-fence-{runTag}");
        var t0 = new DateTimeOffset(2026, 12, 18, 15, 0, 0, TimeSpan.Zero);
        var basePlan = new SchedulePlan(
            PlanId: planId,
            TenantId: tA,
            SpiderId: sp,
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(1),
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Coalesce,
            OverlapPolicy: OverlapPolicy.Replace,
            MaxCatchUpCount: 1,
            Revision: new PolicyRevision(2),
            ScheduleKind: ScheduleKind.FixedInterval,
            NextFireUtc: t0);

        // 8 parallel first-inserts of the same plan -> 0 23505 crashes!
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(async () => await planStore.UpsertPlanAsync(basePlan))));

        // Stale revision rejected!
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await planStore.UpsertPlanAsync(basePlan with { Revision = new PolicyRevision(1) }));

        var engine = new CronosTriggerEngine(planStore, new CronosTriggerEngineOptions { CoordinatorId = "pg-rep-coord" });
        var w1 = await engine.PollAndFireDuePlansAsync("pg-rep-coord", t0, maxPlans: 500);
        var run1Id = Assert.Single(w1, o => o.PlanId == planId).CreatedRunId!.Value;

        // Submit + claim task on Run 1, pause Run 1 (sets pause_mode), then test duplicate occurrence & OverlapPolicy.Replace fencing!
        var partition = new PartitionId(0);
        var staleWorker = new WorkerId("pg-stale-worker");
        var sub = await frontier.SubmitAsync(
            run1Id,
            partition,
            [new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.pg.rep", inputPayloadUtf8: Encoding.UTF8.GetBytes("{\"k\":1}"), sourceId: "src-pg"))]);
        Assert.True(sub[0].Accepted);
        var claimed = await frontier.ClaimBatchAsync(run1Id, partition, staleWorker, 1, TimeSpan.FromMinutes(5));
        var activeTask = Assert.Single(claimed);
        var pausedRun1 = await frontier.PauseRunAsync(run1Id, PauseMode.GracefulDrain, PolicyRevision.Zero);
        Assert.Equal(RunState.Pausing, pausedRun1.State);

        // Duplicate claim returns DuplicateOccurrence BEFORE checking OverlapPolicy!
        var dupRes = await planStore.TryClaimOccurrenceAndCreateRunAsync(new TriggerOccurrenceClaim(
            planId, t0, t0, "pg-dup-coord", new PolicyRevision(2), t0.AddMinutes(1)));
        Assert.Equal(TriggerClaimStatus.DuplicateOccurrence, dupRes.Status);
        Assert.Equal(RunState.Pausing, (await frontier.GetRunAsync(run1Id))!.State);

        // Fire next occurrence -> Replace cancels Run 1, clears pause_mode, cancels leased task (+1 lease_epoch), and closes open attempt!
        var w2 = await engine.PollAndFireDuePlansAsync("pg-rep-coord", t0.AddMinutes(1), maxPlans: 500);
        var run2Id = Assert.Single(w2, o => o.PlanId == planId).CreatedRunId!.Value;
        Assert.NotEqual(run1Id, run2Id);

        var run1After = await frontier.GetRunAsync(run1Id);
        Assert.Equal(RunState.Cancelled, run1After!.State);

        // Verify pause_mode IS NULL directly in PostgreSQL runtime.run!
        await using (var verifyConn = new NpgsqlConnection(_fixture.ConnectionString))
        {
            await verifyConn.OpenAsync();
            await using var cmd = new NpgsqlCommand("SELECT pause_mode FROM runtime.run WHERE run_id = @rid;", verifyConn);
            cmd.Parameters.AddWithValue("@rid", run1Id.Value);
            Assert.True(await cmd.ExecuteScalarAsync() is null or DBNull);
        }

        var taskAfter = await frontier.GetTaskAsync(activeTask.TaskId);
        Assert.Equal(TaskState.Cancelled, taskAfter!.State);
        Assert.Equal(activeTask.LeaseEpoch.Value + 1, taskAfter.LeaseEpoch);
        Assert.Null(taskAfter.LeaseOwner);

        var attempt = Assert.Single(await frontier.QueryAttemptsAsync(activeTask.TaskId));
        Assert.Equal(TaskState.Cancelled, attempt.ResultingState);
        Assert.NotNull(attempt.CompletedAtUtc);

        // Stale worker commit is FencedRejected!
        var commitRes = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run1Id,
            partition,
            pausedRun1.Revision,
            [
                new CommitBatchItem(
                    activeTask.TaskId,
                    activeTask.LeaseEpoch,
                    staleWorker,
                    TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [new ResultEmission("pg-stale-r", "T", 1, "{}"u8.ToArray())])),
                    "pg-stale-commit-key"),
            ]));
        Assert.False(commitRes[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, commitRes[0].Status);

        // CAS skip advance check on PG 16!
        var planNow = (await planStore.GetPlanAsync(planId))!;
        Assert.False(await planStore.TryAdvanceSkippedScheduleAsync(planId, new PolicyRevision(99), planNow.NextFireUtc!.Value, t0.AddMinutes(5)));
        Assert.False(await planStore.TryAdvanceSkippedScheduleAsync(planId, planNow.Revision, t0, t0.AddMinutes(5)));
        Assert.True(await planStore.TryAdvanceSkippedScheduleAsync(planId, planNow.Revision, planNow.NextFireUtc!.Value, t0.AddMinutes(5)));
        Assert.Equal(t0.AddMinutes(5), (await planStore.GetPlanAsync(planId))!.NextFireUtc);
    }

    [Fact]
    public async Task WP03_R2_01_05_RealPostgres16_WildcardConcurrencyRaces_AndIdleInheritedPruning()
    {
        var pgOptions = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        await using var authority = new PostgresQuotaGrantAuthority(pgOptions);
        await authority.MigrateAsync();
        await ResetQuotaTablesAsync(_fixture.ConnectionString);

        var runTag = Guid.NewGuid().ToString("N")[..8];

        // 1. WP03-R2-01a: Concurrent UpdatePolicyAsync("*") reduction vs wildcard acquires on fresh scopes -> ZERO stale limits!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 10, revision: new PolicyRevision(1)));
        var heldRaceGrants = new ConcurrentBag<string>();
        var gate1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var acqTasks = Enumerable.Range(0, 12).Select(i => Task.Run(async () =>
        {
            await gate1.Task;
            for (var round = 0; round < 3; round++)
            {
                var scope = new ResourceScopeVector(sourceId: $"pg-wstar-{runTag}-{i}-{round}");
                var g = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId($"pg-ws-{i}"), 1, ResourceKind.RequestConcurrency, scope, 1));
                if (g.IsGranted)
                {
                    heldRaceGrants.Add(g.GrantId);
                }
            }
        })).ToArray();

        var reduceTask = Task.Run(async () =>
        {
            await gate1.Task;
            await Task.Delay(5);
            return await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 1, revision: new PolicyRevision(2)));
        });

        gate1.SetResult();
        await Task.WhenAll(acqTasks);
        var reducedStar = await reduceTask;
        Assert.Equal(1L, reducedStar.Limit);

        // Verify directly in PostgreSQL that EVERY materialized inherited Source row now has limit_value = 1 (ZERO stale limit_value = 10 rows)!
        await using (var conn = new NpgsqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT COUNT(*) FROM cluster.resource_policy WHERE scope_kind = @sk AND resource_kind = @rk AND is_inherited_default = TRUE AND limit_value <> 1;",
                conn);
            cmd.Parameters.AddWithValue("@sk", (short)ResourceScopeKind.Source);
            cmd.Parameters.AddWithValue("@rk", (short)ResourceKind.RequestConcurrency);
            var staleRows = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            Assert.Equal(0L, staleRows);
        }

        // Release all held race grants -> WP03-R2-05 verifies ALL idle inherited Source concurrency rows are pruned immediately!
        foreach (var gid in heldRaceGrants)
        {
            _ = await authority.ReleaseConcurrencyGrantAsync(gid, 1);
        }

        await using (var conn = new NpgsqlConnection(_fixture.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT COUNT(*) FROM cluster.resource_policy WHERE scope_kind = @sk AND resource_kind = @rk AND is_inherited_default = TRUE;",
                conn);
            cmd.Parameters.AddWithValue("@sk", (short)ResourceScopeKind.Source);
            cmd.Parameters.AddWithValue("@rk", (short)ResourceKind.RequestConcurrency);
            var remainingInherited = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            Assert.Equal(0L, remainingInherited);
        }

        // 2. WP03-R2-01b: Concurrent concrete UpdatePolicyAsync vs wildcard acquires on fresh scopes -> ZERO 23505 errors!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(3)));
        var concreteGrants = new ConcurrentBag<string>();

        for (var c = 0; c < 10; c++)
        {
            var srcId = $"pg-conc-race-{runTag}-{c}";
            var gate2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var concreteTask = Task.Run(async () =>
            {
                await gate2.Task;
                return await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, srcId, ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(1)));
            });
            var wildcardAcquirers = Enumerable.Range(0, 4).Select(w => Task.Run(async () =>
            {
                await gate2.Task;
                var g = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId($"pg-wc-{c}-{w}"), 1, ResourceKind.RequestConcurrency, new ResourceScopeVector(sourceId: srcId), 1));
                if (g.IsGranted)
                {
                    concreteGrants.Add(g.GrantId);
                }
            })).ToArray();

            gate2.SetResult();
            var appliedConcrete = await concreteTask;
            await Task.WhenAll(wildcardAcquirers);
            Assert.Equal(2L, appliedConcrete.Limit);
        }

        foreach (var gid in concreteGrants)
        {
            _ = await authority.ReleaseConcurrencyGrantAsync(gid, 1);
        }

        // All 10 concrete rows MUST remain intact (is_inherited_default = FALSE, limit_value = 2)!
        for (var c = 0; c < 10; c++)
        {
            var srcId = $"pg-conc-race-{runTag}-{c}";
            var pol = await authority.GetPolicyAsync(ResourceScopeKind.Source, srcId, ResourceKind.RequestConcurrency);
            Assert.NotNull(pol);
            Assert.Equal(2L, pol!.Limit);
        }

        // 3. WP03-R2-05: Freeze + ConfirmGrantStopped prunes idle inherited concurrency row, while inherited rate row stays intact!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestRate, limit: 100, windowSeconds: 1, revision: new PolicyRevision(1)));
        var frzSrc = $"pg-frz-prune-{runTag}";
        var rateSrc = $"pg-rate-keep-{runTag}";
        var gFrz = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-fp"), 1, ResourceKind.RequestConcurrency, new ResourceScopeVector(sourceId: frzSrc), 1));
        Assert.True(gFrz.IsGranted);
        Assert.Equal(1, await authority.FreezeWorkerGrantsAsync(new WorkerId("pg-w-fp"), 1));
        Assert.NotNull(await authority.GetPolicyAsync(ResourceScopeKind.Source, frzSrc, ResourceKind.RequestConcurrency));
        Assert.True(await authority.ConfirmGrantStoppedAsync(gFrz.GrantId));
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Source, frzSrc, ResourceKind.RequestConcurrency));

        var gRate = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("pg-w-fp"), 1, ResourceKind.RequestRate, new ResourceScopeVector(sourceId: rateSrc), 1));
        Assert.True(gRate.IsGranted);
        Assert.NotNull(await authority.GetPolicyAsync(ResourceScopeKind.Source, rateSrc, ResourceKind.RequestRate));
    }

    private static async Task ExecuteLiveSlowRequestAsync(
        WorkerStack worker,
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        RunId runId,
        string sourceId,
        long taskId,
        int chunks,
        int delayMs,
        string? spiderHeaderOverride = null)
    {
        var path = string.Create(CultureInfo.InvariantCulture, $"/api/slow-stream?chunks={chunks}&chunkBytes=256&delayMs={delayMs}");
        var headers = new KeyValuePair<string, string>[]
        {
            new("X-Tenant-Id", tenantId.Value),
            new("X-Spider-Id", spiderHeaderOverride ?? spiderId.Value),
            new("X-Source-Id", sourceId),
            new("X-Run-Id", runId.Value),
        };

        var spec = new RequestSpec(
            method: "GET",
            uri: new Uri(worker.ServerBaseAddress, path),
            sourceId: sourceId,
            headers: headers,
            responseMode: ResponseMode.Stream,
            overallDeadline: TimeSpan.FromSeconds(30),
            retryPolicy: RetryPolicy.None);

        var ctx = new RequestExecutionContext(
            RunId: runId,
            TaskId: new GlobalTaskId(taskId),
            Attempt: AttemptEpoch.Initial,
            TenantId: tenantId,
            SolutionId: solutionId,
            SpiderId: spiderId,
            SpiderVersion: "1.0.0",
            PolicyRevision: PolicyRevision.Zero,
            TaskClass: "d08-stream");

        await using var response = await worker.Executor.ExecuteAsync(spec, ctx);
        Assert.Equal(200, response.StatusCode);

        // Drain the complete streaming body while holding the concurrency permit (Design 08 §1 & §4.2)!
        if (response.Body is StreamingResponseBody streaming)
        {
            var buf = new byte[512];
            long totalRead = 0;
            while (true)
            {
                var read = await streaming.Stream.ReadAsync(buf);
                if (read == 0)
                {
                    break;
                }

                totalRead += read;
            }

            Assert.Equal(chunks * 256L, totalRead);
        }
    }

    private static async Task ResetQuotaTablesAsync(string connectionString)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("TRUNCATE TABLE cluster.quota_grant, cluster.resource_policy;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<bool> WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await predicate())
            {
                return true;
            }

            await Task.Delay(15);
        }

        return await predicate();
    }

    private sealed class WorkerStack : IDisposable
    {
        private readonly StandardHttpTransport _transport;
        private readonly ExecutionObserverDispatcher _obsDispatcher;

        public WorkerStack(
            WorkerId workerId,
            long incarnation,
            IQuotaGrantAuthority authority,
            Uri serverBaseAddress,
            IExecutionObserver? observer = null,
            bool enableObserver = false,
            bool enableBoundedRateBatching = false)
        {
            ServerBaseAddress = serverBaseAddress;
            _transport = new StandardHttpTransport(new HttpTransportOptions
            {
                SsrfPolicy = SsrfPolicy.ForLocalTestServer(serverBaseAddress.Port),
                MaxConnectionsPerServer = 32,
            });
            Governor = new ClusterResourceGovernor(
                authority,
                new ClusterResourceGovernorOptions
                {
                    WorkerId = workerId,
                    WorkerIncarnation = incarnation,
                    InitialPollDelay = TimeSpan.FromMilliseconds(5),
                    MaxPollDelay = TimeSpan.FromMilliseconds(25),
                    FailFastOnAuthorityOutage = true,
                    EnableBoundedRateCreditBatching = enableBoundedRateBatching,
                    RateCreditBatchSize = 8,
                    MaxRateCreditWindow = TimeSpan.FromSeconds(5),
                    RateCreditMaxStaleness = TimeSpan.Zero,
                });
            var sessionStore = new InMemorySessionStore();
            _obsDispatcher = new ExecutionObserverDispatcher(
                options: new RuntimeObservabilityOptions
                {
                    WorkerId = workerId.Value,
                    WorkerIncarnation = incarnation,
                    EnableObservability = enableObserver,
                },
                customObserver: enableObserver ? observer : null);

            Executor = new FixedRequestExecutor(
                [_transport],
                Governor,
                sessionStore,
                _obsDispatcher,
                new FixedRequestExecutorOptions());
        }

        public Uri ServerBaseAddress { get; }

        public ClusterResourceGovernor Governor { get; }

        public FixedRequestExecutor Executor { get; }

        public void Dispose()
        {
            Governor.Dispose();
            _obsDispatcher.Dispose();
            _transport.Dispose();
        }
    }

    private sealed class ToggleOutageQuotaGrantAuthority(IQuotaGrantAuthority inner) : IQuotaGrantAuthority
    {
        private volatile bool _isOutage;

        public bool IsOutage
        {
            get => _isOutage;
            set => _isOutage = value;
        }

        public ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.TryAcquireGrantAsync(request, ct);
        }

        public ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(IReadOnlyList<QuotaGrantRequest> requests, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.TryAcquireBatchGrantsAsync(requests, ct);
        }

        public ValueTask<long> ReleaseConcurrencyGrantAsync(string grantId, long quantity, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.ReleaseConcurrencyGrantAsync(grantId, quantity, ct);
        }

        public ValueTask<int> FreezeWorkerGrantsAsync(WorkerId workerId, long workerIncarnation, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.FreezeWorkerGrantsAsync(workerId, workerIncarnation, ct);
        }

        public ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.ConfirmGrantStoppedAsync(grantId, ct);
        }

        public ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(WorkerId workerId, long? workerIncarnation = null, QuotaGrantState? state = null, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.ListWorkerGrantsAsync(workerId, workerIncarnation, state, ct);
        }

        public ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.UpdatePolicyAsync(policy, ct);
        }

        public ValueTask<ResourcePolicy?> GetPolicyAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.GetPolicyAsync(scopeKind, scopeId, resourceKind, ct);
        }

        public ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(ResourceScopeKind? scopeKind = null, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.ListPoliciesAsync(scopeKind, ct);
        }

        public ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.GetScopeSnapshotAsync(scopeKind, scopeId, resourceKind, ct);
        }

        public ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default)
        {
            ThrowIfOutage();
            return inner.GetPolicyCatalogVersionAsync(ct);
        }

        private void ThrowIfOutage()
        {
            if (_isOutage)
            {
                throw new IOException("Simulated PostgreSQL quota authority outage.");
            }
        }
    }

    private sealed class CountingExecutionObserver : IExecutionObserver
    {
        private int _completed;

        public int RequestCompletedCount => Volatile.Read(ref _completed);

        public void OnStarted(in ExecutionStartSnapshot snapshot)
        {
        }

        public void OnCompleted(in ExecutionCompleteSnapshot snapshot)
        {
            if (snapshot.Boundary == ExecutionBoundaryKind.Request)
            {
                Interlocked.Increment(ref _completed);
            }
        }
    }
}
