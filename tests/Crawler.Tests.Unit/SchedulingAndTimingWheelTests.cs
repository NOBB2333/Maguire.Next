using System.Diagnostics;
using System.Globalization;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Composition;
using Crawler.Scheduling.Fairness;
using Crawler.Scheduling.Resources;
using Crawler.Scheduling.Timing;
using Crawler.Scheduling.Triggers;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class SchedulingAndTimingWheelTests
{
    [Fact]
    public void HierarchicalTimingWheel_100kItemsAcrossAll3LevelsAndOverflow_ExpiresExactlyWithZeroPrematureFires_P17()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var wheel = new HierarchicalTimingWheel(clock);

        const int totalItems = 100_000;
        var scheduledDueTs = new Dictionary<long, long>(totalItems);
        var baseTs = clock.GetTimestamp();

        // Distribute 100,000 items across all 3 wheel levels + >1h overflow heap:
        // - 40,000 in Level 0 (10ms..990ms)
        // - 30,000 in Level 1 (1s..59s)
        // - 20,000 in Level 2 (1m..59m)
        // - 10,000 in Overflow (61m..90m)
        for (var i = 0; i < totalItems; i++)
        {
            TimeSpan delay;
            if (i < 40_000)
            {
                delay = TimeSpan.FromMilliseconds(10 + ((i * 7) % 980));
            }
            else if (i < 70_000)
            {
                delay = TimeSpan.FromMilliseconds(1_010 + ((i * 37) % 57_990));
            }
            else if (i < 90_000)
            {
                delay = TimeSpan.FromSeconds(61 + ((i * 19) % 3_500));
            }
            else
            {
                delay = TimeSpan.FromSeconds(3_660 + ((i * 13) % 1_740));
            }

            var desc = MakeDescriptor(i + 1, routeKey: i % 100);
            var token = wheel.Schedule(in desc, delay);
            Assert.True(token.IsValid);

            var expectedDue = baseTs + (long)Math.Round(delay.TotalSeconds * clock.TimestampFrequency);
            scheduledDueTs[desc.TaskId] = expectedDue;
        }

        Assert.Equal(totalItems, wheel.Count);

        var expired = new List<DelayEntry>(4096);
        var seenTaskIds = new HashSet<long>(totalItems);
        var maxNearTermErrorMs = 0.0;

        void StepAndDrain(TimeSpan step, bool measureNearTermError)
        {
            clock.Advance(step);
            var nowTs = clock.GetTimestamp();
            expired.Clear();
            var count = wheel.Advance(nowTs, expired);
            Assert.Equal(expired.Count, count);

            for (var i = 0; i < expired.Count; i++)
            {
                var entry = expired[i];
                Assert.True(seenTaskIds.Add(entry.Descriptor.TaskId), $"Duplicate expiry for task {entry.Descriptor.TaskId}.");
                Assert.True(entry.DueTimestamp <= nowTs, $"Premature expiry detected for task {entry.Descriptor.TaskId}.");

                if (measureNearTermError)
                {
                    var latenessMs = clock.GetElapsedTime(entry.DueTimestamp, nowTs).TotalMilliseconds;
                    if (latenessMs > maxNearTermErrorMs)
                    {
                        maxNearTermErrorMs = latenessMs;
                    }
                }
            }
        }

        // Advance Level 0 in exact 10ms steps (1 second total) and measure near-term tick accuracy (P17: <= 100ms).
        for (var tick = 0; tick < 100; tick++)
        {
            StepAndDrain(TimeSpan.FromMilliseconds(10), measureNearTermError: true);
        }

        Assert.Equal(40_000, seenTaskIds.Count);
        Assert.True(maxNearTermErrorMs <= 10.001, $"Expected near-term tick error <= 10ms (P17 <= 100ms), got {maxNearTermErrorMs:F3}ms.");

        // Advance Level 1 in 1s steps (59 seconds).
        for (var sec = 0; sec < 59; sec++)
        {
            StepAndDrain(TimeSpan.FromSeconds(1), measureNearTermError: false);
        }

        Assert.Equal(70_000, seenTaskIds.Count);

        // Advance Level 2 in 1-minute steps (59 minutes).
        for (var min = 0; min < 59; min++)
        {
            StepAndDrain(TimeSpan.FromMinutes(1), measureNearTermError: false);
        }

        Assert.Equal(90_000, seenTaskIds.Count);

        // Advance Overflow in 5-minute steps (35 minutes).
        for (var step = 0; step < 7; step++)
        {
            StepAndDrain(TimeSpan.FromMinutes(5), measureNearTermError: false);
        }

        Assert.Equal(totalItems, seenTaskIds.Count);
        Assert.Equal(0, wheel.Count);
    }

    [Fact]
    public void HierarchicalTimingWheel_10kSimultaneousExpiryBurst_O1Cancel_AndBoundedCatchUp()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var wheel = new HierarchicalTimingWheel(clock);

        const int activeBurst = 10_000;
        const int cancelledBurst = 2_000;
        var tokensToCancel = new DelayCancelToken[cancelledBurst];

        for (var i = 0; i < activeBurst; i++)
        {
            var desc = MakeDescriptor(i + 1);
            _ = wheel.Schedule(in desc, TimeSpan.FromMilliseconds(250));
        }

        for (var i = 0; i < cancelledBurst; i++)
        {
            var desc = MakeDescriptor(activeBurst + i + 1);
            tokensToCancel[i] = wheel.Schedule(in desc, TimeSpan.FromMilliseconds(250));
        }

        Assert.Equal(activeBurst + cancelledBurst, wheel.Count);

        // O(1) cancel all 2,000 entries and verify idempotent double-cancel returns false.
        for (var i = 0; i < cancelledBurst; i++)
        {
            Assert.True(wheel.Cancel(tokensToCancel[i]));
            Assert.False(wheel.Cancel(tokensToCancel[i]));
        }

        Assert.Equal(activeBurst, wheel.Count);

        // Advance past 250ms and drain the 10,000 simultaneous expiry burst in bounded batches of 1,000.
        clock.Advance(TimeSpan.FromMilliseconds(250));
        var nowTs = clock.GetTimestamp();
        var batch = new List<DelayEntry>(1000);
        var drained = new HashSet<long>(activeBurst);
        var batches = 0;

        while (true)
        {
            batch.Clear();
            var got = wheel.Advance(nowTs, batch, maxCount: 1000);
            if (got == 0)
            {
                break;
            }

            batches++;
            Assert.True(got <= 1000);
            for (var i = 0; i < batch.Count; i++)
            {
                Assert.True(batch[i].Descriptor.TaskId <= activeBurst, "Cancelled entry fired!");
                Assert.True(drained.Add(batch[i].Descriptor.TaskId));
            }
        }

        Assert.Equal(10, batches);
        Assert.Equal(activeBurst, drained.Count);
        Assert.Equal(0, wheel.Count);

        // Bounded catch-up test when ticks lag by 200 ticks (2 seconds) with MaxCatchUpTicksPerAdvance = 50.
        var boundedWheel = new HierarchicalTimingWheel(
            clock,
            new HierarchicalTimingWheelOptions { MaxCatchUpTicksPerAdvance = 50 });
        for (var i = 1; i <= 4; i++)
        {
            var desc = MakeDescriptor(100_000 + i);
            _ = boundedWheel.Schedule(in desc, TimeSpan.FromMilliseconds(i * 500));
        }

        clock.Advance(TimeSpan.FromSeconds(2));
        var targetTs = clock.GetTimestamp();
        var catchUp = new List<DelayEntry>();

        // 4 calls of 50 ticks (500ms each) catch up smoothly across the 200-tick lag.
        var totalCaughtUp = 0;
        for (var round = 0; round < 4; round++)
        {
            catchUp.Clear();
            var n = boundedWheel.Advance(targetTs, catchUp);
            Assert.Equal(1, n);
            totalCaughtUp += n;
        }

        Assert.Equal(4, totalCaughtUp);
        Assert.Equal(0, boundedWheel.Count);
    }

    [Fact]
    public async Task CronosTriggerEngine_DstSpringForward_DstFallBack_CalendarExclusions_AndScheduleKinds_P17()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 3, 8, 6, 0, 0, TimeSpan.Zero));
        var store = new InMemorySchedulePlanStore(clock);
        var engine = new CronosTriggerEngine(store, new CronosTriggerEngineOptions { CoordinatorId = "coord-dst" }, clock);

        // 1. DST Spring-Forward: America/New_York 2026-03-08 clocks jump 02:00 EST -> 03:00 EDT (02:30 does not exist).
        // Per Cronos / POSIX Vixie-cron DST spring-forward rules, a skipped local wall time fires immediately at the
        // first valid post-transition instant (03:00 EDT = 07:00 UTC) rather than silently dropping the day, and resumes
        // at 02:30 EDT (06:30 UTC) the next day.
        var springPlan = new SchedulePlan(
            PlanId: new PlanId("plan-dst-spring"),
            TenantId: new TenantId("t-dst"),
            SpiderId: new SpiderId("sp-dst"),
            CronExpression: "30 2 * * *",
            Interval: null,
            TimeZoneId: "America/New_York",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Coalesce,
            OverlapPolicy: OverlapPolicy.Allow,
            MaxCatchUpCount: 1,
            Revision: PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.Cron);

        var springFirst = engine.ComputeNextFireUtc(springPlan, new DateTimeOffset(2026, 3, 8, 6, 0, 0, TimeSpan.Zero));
        Assert.Equal(new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero), springFirst);
        var springSecond = engine.ComputeNextFireUtc(springPlan, springFirst!.Value);
        Assert.Equal(new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero), springSecond);

        // 2. DST Fall-Back: America/New_York 2026-11-01 01:30 occurs twice (EDT UTC-4, then EST UTC-5).
        // Cronos must fire ONCE on 2026-11-01 at 05:30 UTC (first 01:30 EDT) and next on 2026-11-02 at 06:30 UTC (01:30 EST)!
        var fallPlan = springPlan with { PlanId = new PlanId("plan-dst-fall"), CronExpression = "30 1 * * *" };
        var fallFirst = engine.ComputeNextFireUtc(fallPlan, new DateTimeOffset(2026, 11, 1, 4, 0, 0, TimeSpan.Zero));
        Assert.Equal(new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero), fallFirst);

        var fallSecond = engine.ComputeNextFireUtc(fallPlan, fallFirst!.Value);
        Assert.Equal(new DateTimeOffset(2026, 11, 2, 6, 30, 0, TimeSpan.Zero), fallSecond);

        // 3. Calendar date exclusions (skip 2026-05-01 and 2026-05-02 in UTC).
        var holidayPlan = springPlan with
        {
            PlanId = new PlanId("plan-holidays"),
            CronExpression = "0 9 * * *",
            TimeZoneId = "UTC",
            ExcludedDates = [new DateOnly(2026, 5, 1), new DateOnly(2026, 5, 2)],
        };
        var afterHolidays = engine.ComputeNextFireUtc(holidayPlan, new DateTimeOffset(2026, 4, 30, 10, 0, 0, TimeSpan.Zero));
        Assert.Equal(new DateTimeOffset(2026, 5, 3, 9, 0, 0, TimeSpan.Zero), afterHolidays);

        // 4. OneShot fires exactly once and disables itself.
        var oneShotTime = new DateTimeOffset(2026, 3, 8, 6, 5, 0, TimeSpan.Zero);
        var oneShotPlan = new SchedulePlan(
            PlanId: new PlanId("plan-oneshot"),
            TenantId: new TenantId("t-dst"),
            SpiderId: new SpiderId("sp-dst"),
            CronExpression: null,
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Coalesce,
            OverlapPolicy: OverlapPolicy.Allow,
            MaxCatchUpCount: 1,
            Revision: PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.OneShot,
            OneShotAtUtc: oneShotTime);

        await engine.UpsertPlanAsync(oneShotPlan);
        var firstFire = await engine.TriggerDueAsync(oneShotTime);
        Assert.Single(firstFire);
        Assert.NotNull(firstFire[0].CreatedRunId);

        var reloadedOneShot = await engine.GetPlanAsync(oneShotPlan.PlanId);
        Assert.NotNull(reloadedOneShot);
        Assert.False(reloadedOneShot!.Enabled);
        Assert.Empty(await engine.TriggerDueAsync(oneShotTime.AddMinutes(5)));

        // 5. EventDriven plan fires only via TriggerEventAsync with deduplication.
        var eventPlan = new SchedulePlan(
            PlanId: new PlanId("plan-event"),
            TenantId: new TenantId("t-dst"),
            SpiderId: new SpiderId("sp-dst"),
            CronExpression: null,
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Coalesce,
            OverlapPolicy: OverlapPolicy.Allow,
            MaxCatchUpCount: 1,
            Revision: PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.EventDriven);

        await engine.UpsertPlanAsync(eventPlan);
        Assert.Null(engine.ComputeNextFireUtc(eventPlan, oneShotTime));

        var evTime = new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero);
        var evClaim1 = await engine.TriggerEventAsync(eventPlan.PlanId, evTime);
        var evClaim2 = await engine.TriggerEventAsync(eventPlan.PlanId, evTime);
        Assert.Equal(TriggerClaimStatus.Claimed, evClaim1.Status);
        Assert.Equal(TriggerClaimStatus.DuplicateOccurrence, evClaim2.Status);
    }

    [Fact]
    public async Task CronosTriggerEngine_MisfirePolicies_Skip_Coalesce_CatchUpBounded()
    {
        var baseTime = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var clock = new TestManualTimeProvider(baseTime);
        var store = new InMemorySchedulePlanStore(clock);
        var engine = new CronosTriggerEngine(
            store,
            new CronosTriggerEngineOptions { CoordinatorId = "coord-misfire", MisfireGraceWindow = TimeSpan.FromSeconds(60) },
            clock);

        // 5 missed occurrences at 10:00, 10:05, 10:10, 10:15, 10:20; poll occurs at 10:22 (2 minutes after latest).
        var pollTime = baseTime.AddMinutes(22);

        SchedulePlan MakeIntervalPlan(string id, MisfirePolicy policy, int maxCatchUp) => new(
            PlanId: new PlanId(id),
            TenantId: new TenantId("t-m"),
            SpiderId: new SpiderId("sp-m"),
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(5),
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: policy,
            OverlapPolicy: OverlapPolicy.Allow,
            MaxCatchUpCount: maxCatchUp,
            Revision: PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.FixedInterval,
            NextFireUtc: baseTime);

        await engine.UpsertPlanAsync(MakeIntervalPlan("plan-skip", MisfirePolicy.Skip, 1));
        await engine.UpsertPlanAsync(MakeIntervalPlan("plan-coalesce", MisfirePolicy.Coalesce, 1));
        await engine.UpsertPlanAsync(MakeIntervalPlan("plan-catchup", MisfirePolicy.CatchUpBounded, 3));

        var fired = await engine.TriggerDueAsync(pollTime);

        // Skip: 0 fires (10:20 is > 60s grace window), advances next_fire_utc to 10:25.
        Assert.Equal(0, fired.Count(static f => f.PlanId.Value == "plan-skip"));
        Assert.Equal(baseTime.AddMinutes(25), (await engine.GetPlanAsync(new PlanId("plan-skip")))!.NextFireUtc);

        // Coalesce: exactly 1 fire (at 10:20), advances next_fire_utc to 10:25.
        var coalesced = fired.Where(static f => f.PlanId.Value == "plan-coalesce").ToList();
        Assert.Single(coalesced);
        Assert.Equal(baseTime.AddMinutes(20), coalesced[0].ScheduledAtUtc);
        Assert.Equal(baseTime.AddMinutes(25), (await engine.GetPlanAsync(new PlanId("plan-coalesce")))!.NextFireUtc);

        // CatchUpBounded(3): exactly 3 fires (10:10, 10:15, 10:20), advances next_fire_utc to 10:25 so next poll fires 0!
        var caughtUp = fired.Where(static f => f.PlanId.Value == "plan-catchup").ToList();
        Assert.Equal(3, caughtUp.Count);
        Assert.Equal(baseTime.AddMinutes(25), (await engine.GetPlanAsync(new PlanId("plan-catchup")))!.NextFireUtc);
        Assert.Empty(await engine.TriggerDueAsync(pollTime.AddSeconds(10)));
    }

    [Fact]
    public async Task CronosTriggerEngine_OverlapPolicies_Allow_Queue_Forbid_Replace()
    {
        var t0 = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var clock = new TestManualTimeProvider(t0);
        var store = new InMemorySchedulePlanStore(clock);
        var engine = new CronosTriggerEngine(store, new CronosTriggerEngineOptions { CoordinatorId = "coord-ov" }, clock);

        SchedulePlan MakePlan(string id, OverlapPolicy overlap) => new(
            PlanId: new PlanId(id),
            TenantId: new TenantId("t-ov"),
            SpiderId: new SpiderId("sp-ov"),
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(1),
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.Coalesce,
            OverlapPolicy: overlap,
            MaxCatchUpCount: 1,
            Revision: PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.FixedInterval,
            NextFireUtc: t0);

        await engine.UpsertPlanAsync(MakePlan("ov-allow", OverlapPolicy.Allow));
        await engine.UpsertPlanAsync(MakePlan("ov-forbid", OverlapPolicy.Forbid));
        await engine.UpsertPlanAsync(MakePlan("ov-queue", OverlapPolicy.Queue));
        await engine.UpsertPlanAsync(MakePlan("ov-replace", OverlapPolicy.Replace));

        // First fire at t0: all 4 launch active Running runs.
        var wave1 = await engine.TriggerDueAsync(t0);
        Assert.Equal(4, wave1.Count);
        var runByPlan1 = wave1.ToDictionary(static o => o.PlanId.Value, static o => o.CreatedRunId!.Value);

        // Second fire at t0 + 1m while all 4 Runs are still Running:
        var t1 = t0.AddMinutes(1);
        var wave2 = await engine.TriggerDueAsync(t1);

        // Allow: creates a 2nd concurrent Run.
        Assert.Contains(wave2, static o => o.PlanId.Value == "ov-allow");
        // Forbid: skips t1 (0 Runs created for ov-forbid) AND advances NextFireUtc to t0 + 2m!
        Assert.DoesNotContain(wave2, static o => o.PlanId.Value == "ov-forbid");
        Assert.Equal(t0.AddMinutes(2), (await engine.GetPlanAsync(new PlanId("ov-forbid")))!.NextFireUtc);
        // Queue: defers t1 (0 Runs created) AND preserves NextFireUtc == t1 until active Run completes!
        Assert.DoesNotContain(wave2, static o => o.PlanId.Value == "ov-queue");
        Assert.Equal(t1, (await engine.GetPlanAsync(new PlanId("ov-queue")))!.NextFireUtc);
        // Replace: cancels Run 1 and launches Run 2!
        var replaceWave2 = Assert.Single(wave2, static o => o.PlanId.Value == "ov-replace");
        Assert.NotEqual(runByPlan1["ov-replace"], replaceWave2.CreatedRunId!.Value);
        Assert.Equal(RunState.Cancelled, store.GetRun(runByPlan1["ov-replace"])!.State);

        // Complete the active Run for ov-queue -> queued t1 immediately fires on next poll!
        store.UpdateRunState(runByPlan1["ov-queue"], RunState.Succeeded);
        var wave3 = await engine.TriggerDueAsync(t1.AddSeconds(5));
        var queuedFired = Assert.Single(wave3, static o => o.PlanId.Value == "ov-queue");
        Assert.Equal(t1, queuedFired.ScheduledAtUtc);
        Assert.NotNull(queuedFired.CreatedRunId);
    }

    [Fact]
    public void DrrFairScheduler_EqualWeightBacklog_MixedCost_NonHoLBlocking_Aging_AndRealtimeShare_P14()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var scheduler = new DrrFairScheduler(
            new DrrFairSchedulerOptions
            {
                BaseQuantum = 10.0,
                AgingThresholdSelections = 16,
                MaxConsecutiveRealtimeSelections = 4,
            },
            clock);

        // 1. P14 Equal-weight continuous backlog across 4 sources -> delivered cost share deviation <= 15% (exact ~0%).
        var keys = Enumerable.Range(1, 4)
            .Select(i => new FairQueueKey(
                TenantId: new TenantId($"tenant-{i}"),
                SolutionId: new SolutionId("sol-1"),
                SpiderId: new SpiderId("sp-1"),
                RunId: new RunId($"run-{i}"),
                TaskClass: "json",
                SourceId: $"src-{i}"))
            .ToArray();

        long nextId = 1;
        for (var q = 0; q < 4; q++)
        {
            for (var n = 0; n < 500; n++)
            {
                var desc = MakeDescriptor(nextId++, routeKey: q + 1);
                Assert.True(scheduler.Enqueue(keys[q], in desc, estimatedCost: 1));
            }
        }

        for (var i = 0; i < 1200; i++)
        {
            Assert.True(scheduler.TrySelectNext((Func<FairQueueKey, TaskDescriptor, bool>?)null, out _, out _));
        }

        var expectedShare = 0.25;
        for (var q = 0; q < 4; q++)
        {
            var stats = scheduler.GetQueueStats(keys[q])!.Value;
            var actualShare = (double)stats.DeliveredCost / 1200.0;
            var deviation = Math.Abs(actualShare - expectedShare) / expectedShare;
            Assert.True(deviation <= 0.15, $"Queue {q} delivered share {actualShare:P2} deviated {deviation:P2} (>15%).");
        }

        // 2. P14 Mixed high-cost LargeFile (cost=100) vs small JSON (cost=1): JSON is NOT starved/HoL-blocked & cost share <= 15% deviation!
        var mixedScheduler = new DrrFairScheduler(new DrrFairSchedulerOptions { BaseQuantum = 10.0 }, clock);
        var jsonKey = new FairQueueKey(TenantId: new TenantId("t-mix"), TaskClass: "json", SourceId: "src-json");
        var fileKey = new FairQueueKey(TenantId: new TenantId("t-mix"), TaskClass: "large-file", SourceId: "src-file");

        for (var i = 0; i < 1000; i++)
        {
            var d = MakeDescriptor(nextId++, routeKey: 10);
            mixedScheduler.Enqueue(jsonKey, in d, estimatedCost: 1);
        }

        for (var i = 0; i < 20; i++)
        {
            var d = MakeDescriptor(nextId++, routeKey: 11);
            mixedScheduler.Enqueue(fileKey, in d, estimatedCost: 100);
        }

        var first100SelectionsJson = 0;
        var totalCostBudget = 1000L; // 500 json + 500 file (5 files)
        long deliveredTotalCost = 0;
        var selections = 0;
        while (deliveredTotalCost < totalCostBudget)
        {
            Assert.True(mixedScheduler.TrySelectNext((Func<FairQueueKey, TaskDescriptor, bool>?)null, out _, out var picked));
            selections++;
            if (picked == jsonKey)
            {
                deliveredTotalCost += 1;
                if (selections <= 100)
                {
                    first100SelectionsJson++;
                }
            }
            else
            {
                deliveredTotalCost += 100;
            }
        }

        Assert.True(first100SelectionsJson >= 90, $"Expected JSON tasks NOT to be starved by large files (got {first100SelectionsJson} in first 100).");
        var jsonCost = mixedScheduler.GetQueueStats(jsonKey)!.Value.DeliveredCost;
        var fileCost = mixedScheduler.GetQueueStats(fileKey)!.Value.DeliveredCost;
        var jsonShare = (double)jsonCost / (jsonCost + fileCost);
        Assert.True(Math.Abs(jsonShare - 0.5) / 0.5 <= 0.15, $"Mixed cost share deviated: json={jsonCost}, file={fileCost}.");

        // 3. Non-HoL-blocking eligibility predicate: blocked source A NEVER blocks sibling source B!
        var holScheduler = new DrrFairScheduler(new DrrFairSchedulerOptions { BaseQuantum = 10.0 }, clock);
        var blockedKey = new FairQueueKey(SourceId: "src-blocked");
        var readyKey = new FairQueueKey(SourceId: "src-ready");
        for (var i = 0; i < 50; i++)
        {
            var d1 = MakeDescriptor(nextId++, routeKey: 100);
            var d2 = MakeDescriptor(nextId++, routeKey: 101);
            holScheduler.Enqueue(blockedKey, in d1, 1);
            holScheduler.Enqueue(readyKey, in d2, 1);
        }

        for (var i = 0; i < 50; i++)
        {
            Assert.True(holScheduler.TrySelectNext(
                (key, _) => !string.Equals(key.SourceId, "src-blocked", StringComparison.Ordinal),
                out _,
                out var picked));
            Assert.Equal(readyKey, picked);
        }

        // Once src-ready empties and src-blocked is still ineligible, TrySelectNext returns false cleanly.
        Assert.False(holScheduler.TrySelectNext(
            (key, _) => !string.Equals(key.SourceId, "src-blocked", StringComparison.Ordinal),
            out _,
            out _));

        // 4. Priority ageing (anti-starvation) + Realtime reserved share!
        var prioScheduler = new DrrFairScheduler(
            new DrrFairSchedulerOptions { BaseQuantum = 10.0, AgingThresholdSelections = 8, MaxConsecutiveRealtimeSelections = 4 },
            clock);
        var rtKey = new FairQueueKey(TaskClass: "realtime");
        var highKey = new FairQueueKey(TaskClass: "high");
        var bgKey = new FairQueueKey(TaskClass: "background");
        prioScheduler.RegisterQueue(rtKey, weight: 1.0, priority: PriorityClass.Realtime);
        prioScheduler.RegisterQueue(highKey, weight: 1.0, priority: PriorityClass.High);
        prioScheduler.RegisterQueue(bgKey, weight: 1.0, priority: PriorityClass.Background);

        for (var i = 0; i < 60; i++)
        {
            var rt = MakeDescriptor(nextId++, priority: PriorityClass.Realtime);
            var hi = MakeDescriptor(nextId++, priority: PriorityClass.High);
            var bg = MakeDescriptor(nextId++, priority: PriorityClass.Background);
            prioScheduler.Enqueue(rtKey, in rt, 1);
            prioScheduler.Enqueue(highKey, in hi, 1);
            prioScheduler.Enqueue(bgKey, in bg, 1);
        }

        var rtCount = 0;
        var highCount = 0;
        var bgCount = 0;
        for (var i = 0; i < 50; i++)
        {
            Assert.True(prioScheduler.TrySelectNext((Func<FairQueueKey, TaskDescriptor, bool>?)null, out _, out var picked));
            if (picked == rtKey)
            {
                rtCount++;
            }
            else if (picked == highKey)
            {
                highCount++;
            }
            else if (picked == bgKey)
            {
                bgCount++;
            }
        }

        Assert.True(rtCount > highCount, $"Expected Realtime priority dominance (rt={rtCount}, high={highCount}).");
        Assert.True(highCount > 0, "Expected batch High tasks to retain guaranteed service share alongside Realtime.");
        Assert.True(bgCount > 0, "Expected Background tasks to age up and execute with zero starvation.");
    }

    [Fact]
    public async Task DrrFairScheduler_And_InMemoryAuthority_P02_100ActiveSources_SubMillisecondP99AndHighThroughput()
    {
        const int sourceCount = 100;
        const int ops = 20_000;

        var policies = new List<ResourcePolicy>(sourceCount + 1)
        {
            new(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 10_000),
        };
        var scopes = new ResourceScopeVector[sourceCount];
        var scheduler = new DrrFairScheduler(new DrrFairSchedulerOptions { BaseQuantum = 4.0 });

        for (var s = 0; s < sourceCount; s++)
        {
            var srcId = string.Create(CultureInfo.InvariantCulture, $"src-{s:D3}");
            policies.Add(new ResourcePolicy(ResourceScopeKind.Source, srcId, ResourceKind.RequestConcurrency, limit: 100));
            scopes[s] = new ResourceScopeVector(sourceId: srcId);
        }

        var authority = new InMemoryQuotaGrantAuthority(policies);
        var workerId = new WorkerId("worker-p02");

        for (var i = 0; i < ops; i++)
        {
            var route = i % sourceCount;
            var desc = MakeDescriptor(i + 1, routeKey: route);
            Assert.True(scheduler.Enqueue(in desc, estimatedCost: 1));
        }

        // Warmup 500 ops to JIT hot path.
        for (var w = 0; w < 500; w++)
        {
            var grant = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(workerId, 1, ResourceKind.RequestConcurrency, scopes[w % sourceCount]));
            Assert.True(grant.IsGranted);
            _ = await authority.ReleaseConcurrencyGrantAsync(grant.GrantId, 1);
        }

        var latenciesTicks = new long[ops];
        var totalSw = Stopwatch.StartNew();
        for (var i = 0; i < ops; i++)
        {
            var t0 = Stopwatch.GetTimestamp();
            Assert.True(scheduler.TrySelectNext(isRouteEligible: null, out var desc));
            var grant = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(workerId, 1, ResourceKind.RequestConcurrency, scopes[desc.RouteKey]));
            Assert.True(grant.IsGranted);
            _ = await authority.ReleaseConcurrencyGrantAsync(grant.GrantId, 1);
            latenciesTicks[i] = Stopwatch.GetTimestamp() - t0;
        }

        totalSw.Stop();
        Array.Sort(latenciesTicks);
        var p99Ticks = latenciesTicks[(int)(ops * 0.99)];
        var p99Ms = (p99Ticks * 1000.0) / Stopwatch.Frequency;
        var opsPerSec = ops / Math.Max(0.0001, totalSw.Elapsed.TotalSeconds);

        Assert.True(p99Ms <= 1.0, $"P02 p99 admission latency exceeded 1ms: {p99Ms:F4}ms (throughput={opsPerSec:F0} ops/s).");
        Assert.True(opsPerSec >= 100_000, $"P02 pure-memory DRR+authority throughput below 100k/s target: {opsPerSec:F0} ops/s (p99={p99Ms:F4}ms).");

        // Also benchmark end-to-end admission through ClusterResourceGovernor (WP03-11)!
        using var governor = new ClusterResourceGovernor(
            authority,
            new ClusterResourceGovernorOptions { WorkerId = workerId, WorkerIncarnation = 1 });
        var govRequests = new ResourceReservationRequest[sourceCount];
        for (var s = 0; s < sourceCount; s++)
        {
            govRequests[s] = new ResourceReservationRequest(scopes[s], ResourceKind.RequestConcurrency, quantity: 1);
        }

        const int govOps = 10_000;
        for (var i = 0; i < govOps; i++)
        {
            var desc = MakeDescriptor(ops + i + 1, routeKey: i % sourceCount);
            Assert.True(scheduler.Enqueue(in desc, estimatedCost: 1));
        }

        for (var w = 0; w < 200; w++)
        {
            await using var warm = await governor.AcquireAsync(govRequests[w % sourceCount]);
        }

        var govLatencies = new long[govOps];
        var govSw = Stopwatch.StartNew();
        for (var i = 0; i < govOps; i++)
        {
            var t0 = Stopwatch.GetTimestamp();
            Assert.True(scheduler.TrySelectNext(isRouteEligible: null, out var desc));
            await using var permit = await governor.AcquireAsync(govRequests[desc.RouteKey]);
            govLatencies[i] = Stopwatch.GetTimestamp() - t0;
        }

        govSw.Stop();
        Array.Sort(govLatencies);
        var govP99Ms = (govLatencies[(int)(govOps * 0.99)] * 1000.0) / Stopwatch.Frequency;
        var govOpsPerSec = govOps / Math.Max(0.0001, govSw.Elapsed.TotalSeconds);
        Assert.True(govP99Ms <= 1.0, $"P02 ClusterResourceGovernor p99 latency exceeded 1ms: {govP99Ms:F4}ms (throughput={govOpsPerSec:F0} ops/s).");
        Assert.True(govOpsPerSec >= 50_000, $"P02 ClusterResourceGovernor throughput below 50k/s: {govOpsPerSec:F0} ops/s (p99={govP99Ms:F4}ms).");
    }

    [Fact]
    public async Task ClusterResourceGovernor_Diagram02Hierarchy_CrossTenantSpider_StageBudgets_Drain_Freeze_AutoThrottle_FailClosed_D08()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var tA = new TenantId("tenant-A");
        var tB = new TenantId("tenant-B");
        var tC = new TenantId("tenant-C");
        var tD = new TenantId("tenant-D");
        var solGoods = new SolutionId("goods");
        var spPrice = new SpiderId("price");
        var spDetail = new SpiderId("detail");
        var spLogistics = new SpiderId("logistics");
        var runA1 = new RunId("run-a-price-1");
        var runA2 = new RunId("run-a-price-2");

        // Exact Diagram 02 hierarchy (Design 08 §4, scaled 1:1 to exact numbers: 1000 / 100 / 300 / 500 / +300)!
        var initialPolicies = new ResourcePolicy[]
        {
            new(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 1000),

            new(ResourceScopeKind.Tenant, tA.Value, ResourceKind.RequestConcurrency, limit: 100),
            new(ResourceScopeKind.Solution, ResourceScopeKey.FormatSolutionInstanceScope(tA, solGoods), ResourceKind.RequestConcurrency, limit: 100),
            new(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, solGoods, spPrice), ResourceKind.RequestConcurrency, limit: 60),
            new(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, solGoods, spDetail), ResourceKind.RequestConcurrency, limit: 40),
            new(ResourceScopeKind.Run, runA1.Value, ResourceKind.RequestConcurrency, limit: 40),
            new(ResourceScopeKind.Run, runA2.Value, ResourceKind.RequestConcurrency, limit: 30),

            new(ResourceScopeKind.Tenant, tB.Value, ResourceKind.RequestConcurrency, limit: 300),
            new(ResourceScopeKind.Solution, ResourceScopeKey.FormatSolutionInstanceScope(tB, solGoods), ResourceKind.RequestConcurrency, limit: 300),
            new(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, solGoods, spPrice), ResourceKind.RequestConcurrency, limit: 200),
            new(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, solGoods, spDetail), ResourceKind.RequestConcurrency, limit: 150),

            new(ResourceScopeKind.Tenant, tC.Value, ResourceKind.RequestConcurrency, limit: 500),
            new(ResourceScopeKind.Solution, ResourceScopeKey.FormatSolutionInstanceScope(tC, solGoods), ResourceKind.RequestConcurrency, limit: 500),
            new(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, solGoods, spPrice), ResourceKind.RequestConcurrency, limit: 350),
            new(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, solGoods, spLogistics), ResourceKind.RequestConcurrency, limit: 250),

            // Stage resource budgets
            new(ResourceScopeKind.Global, "global", ResourceKind.ActiveTaskCredit, limit: 10),
            new(ResourceScopeKind.Global, "global", ResourceKind.CpuSlot, limit: 4),
            new(ResourceScopeKind.Global, "global", ResourceKind.ParseSlot, limit: 4),
            new(ResourceScopeKind.Global, "global", ResourceKind.StorageSlot, limit: 4),
            new(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 2),
            new(ResourceScopeKind.Global, "global", ResourceKind.BrowserSlot, limit: 1),
            new(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 1024),
            new(ResourceScopeKind.Global, "global", ResourceKind.DiskStagingBytes, limit: 4096),

            // Rate resource
            new(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate, limit: 2, burstCapacity: 0, windowSeconds: 2),
        };

        var authority = new InMemoryQuotaGrantAuthority(initialPolicies, clock);
        using var worker1 = new ClusterResourceGovernor(
            authority,
            new ClusterResourceGovernorOptions { WorkerId = new WorkerId("w-1"), WorkerIncarnation = 1 },
            timeProvider: clock);
        using var worker2 = new ClusterResourceGovernor(
            authority,
            new ClusterResourceGovernorOptions { WorkerId = new WorkerId("w-2"), WorkerIncarnation = 1 },
            timeProvider: clock);

        var held = new List<IResourcePermit>(1024);

        // 1. Tenant A Price Run1 (40) + Run2 (30) -> Spider ceiling is 60!
        var scopeARun1 = new ResourceScopeVector(tenantId: tA, solutionId: solGoods, spiderId: spPrice, runId: runA1);
        var scopeARun2 = new ResourceScopeVector(tenantId: tA, solutionId: solGoods, spiderId: spPrice, runId: runA2);
        var scopeADetail = new ResourceScopeVector(tenantId: tA, solutionId: solGoods, spiderId: spDetail);

        held.Add(await worker1.AcquireAsync(new ResourceReservationRequest(scopeARun1, ResourceKind.RequestConcurrency, quantity: 40)));
        held.Add(await worker1.AcquireAsync(new ResourceReservationRequest(scopeARun2, ResourceKind.RequestConcurrency, quantity: 20)));

        // 61st unit on A.Price (via Run2 which still has 10 left) MUST block on SpiderLimit!
        var spiderEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await worker2.AcquireAsync(new ResourceReservationRequest(scopeARun2, ResourceKind.RequestConcurrency, quantity: 1, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.SpiderLimit, spiderEx.PrimaryWaitReason);

        // Fill A.Detail = 40 -> Tenant A now at 100/100; B = 300/300; C = 500/500 -> total 900 (cannot use unused 100 past tenant hard caps!).
        held.Add(await worker1.AcquireAsync(new ResourceReservationRequest(scopeADetail, ResourceKind.RequestConcurrency, quantity: 40)));
        held.Add(await worker1.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tB, solutionId: solGoods, spiderId: spPrice), ResourceKind.RequestConcurrency, quantity: 200)));
        held.Add(await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tB, solutionId: solGoods, spiderId: spDetail), ResourceKind.RequestConcurrency, quantity: 100)));
        held.Add(await worker1.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tC, solutionId: solGoods, spiderId: spPrice), ResourceKind.RequestConcurrency, quantity: 350)));
        held.Add(await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tC, solutionId: solGoods, spiderId: spLogistics), ResourceKind.RequestConcurrency, quantity: 150)));

        Assert.Equal(900, (await worker1.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        var tenantBBlocked = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await worker2.AcquireAsync(new ResourceReservationRequest(
                new ResourceScopeVector(tenantId: tB, solutionId: solGoods, spiderId: spDetail),
                ResourceKind.RequestConcurrency,
                quantity: 1,
                timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.TenantLimit, tenantBBlocked.PrimaryWaitReason);

        // Add Tenant D = 300 (nominal total = 1200) -> Global caps total at strictly 1000!
        await worker1.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tD.Value, ResourceKind.RequestConcurrency, limit: 300, revision: new PolicyRevision(1)));
        held.Add(await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tD), ResourceKind.RequestConcurrency, quantity: 100)));
        Assert.Equal(1000, (await worker1.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);

        var globalBlocked = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tD), ResourceKind.RequestConcurrency, quantity: 1, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.GlobalLimit, globalBlocked.PrimaryWaitReason);

        // 2. Dynamic reduction 1000 -> 500: enters Draining, blocks new admission until drained to <= 500 -> Satisfied!
        var reduced = await worker1.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 500, revision: new PolicyRevision(1)));
        Assert.Equal(PolicyEnforcementState.Draining, reduced.EnforcementState);

        // Stale PolicyRevision rejected!
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await worker1.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 900, revision: PolicyRevision.Zero)));

        // Release all permits -> Draining transitions to Satisfied!
        foreach (var p in held)
        {
            await p.DisposeAsync();
        }

        held.Clear();
        var postDrainSnap = await worker1.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
        Assert.Equal(PolicyEnforcementState.Satisfied, postDrainSnap.EnforcementState);
        Assert.Equal(0, postDrainSnap.InFlight);

        // 3. Optional cross-tenant Spider ceiling ("price" <= 150 across A + B).
        await worker1.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, spPrice.Value, ResourceKind.RequestConcurrency, limit: 150, revision: new PolicyRevision(1)));
        await using var crossA = await worker1.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tA, solutionId: solGoods, spiderId: spPrice), ResourceKind.RequestConcurrency, quantity: 60));
        await using var crossB = await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tB, solutionId: solGoods, spiderId: spPrice), ResourceKind.RequestConcurrency, quantity: 90));
        var crossSpiderEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(tenantId: tB, solutionId: solGoods, spiderId: spPrice), ResourceKind.RequestConcurrency, quantity: 1, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.SpiderLimit, crossSpiderEx.PrimaryWaitReason);
        await crossA.DisposeAsync();
        await crossB.DisposeAsync();

        // 4. Atomic stage budgets: reserve all 8 stages simultaneously, then verify rollback on single stage failure!
        var stageScope = new ResourceScopeVector(tenantId: tA);
        var stagePermits = await worker1.AcquireAllAsync(
        [
            new ResourceReservationRequest(stageScope, ResourceKind.ActiveTaskCredit, 1),
            new ResourceReservationRequest(stageScope, ResourceKind.CpuSlot, 1),
            new ResourceReservationRequest(stageScope, ResourceKind.ParseSlot, 1),
            new ResourceReservationRequest(stageScope, ResourceKind.StorageSlot, 1),
            new ResourceReservationRequest(stageScope, ResourceKind.FileSlot, 1),
            new ResourceReservationRequest(stageScope, ResourceKind.BrowserSlot, 1),
            new ResourceReservationRequest(stageScope, ResourceKind.BufferedBytes, 512),
            new ResourceReservationRequest(stageScope, ResourceKind.DiskStagingBytes, 1024),
        ]);
        Assert.Equal(8, stagePermits.Count);

        // BrowserSlot is 1/1 -> multi-stage request demanding CpuSlot + BrowserSlot MUST roll back cleanly (CpuSlot stays at 1, not 2!).
        await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await worker2.AcquireAllAsync(
            [
                new ResourceReservationRequest(stageScope, ResourceKind.CpuSlot, 1, timeout: TimeSpan.Zero),
                new ResourceReservationRequest(stageScope, ResourceKind.BrowserSlot, 1, timeout: TimeSpan.Zero),
            ]));
        Assert.Equal(1, (await worker1.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.CpuSlot)).InFlight);

        foreach (var sp in stagePermits)
        {
            await sp.DisposeAsync();
        }

        // 5. Rate token non-refund & NO burst reset on policy increase!
        var rateScope = new ResourceScopeVector(sourceId: "src-rate");
        var rt1 = await worker1.AcquireAsync(new ResourceReservationRequest(rateScope, ResourceKind.RequestRate));
        var rt2 = await worker1.AcquireAsync(new ResourceReservationRequest(rateScope, ResourceKind.RequestRate));
        await rt1.DisposeAsync();
        await rt2.DisposeAsync();
        Assert.Equal(0, (await worker1.GetSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate)).Available);

        await worker1.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate, limit: 10, burstCapacity: 5, windowSeconds: 2, revision: new PolicyRevision(1)));
        Assert.Equal(0, (await worker1.GetSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate)).Available);
        clock.Advance(TimeSpan.FromMilliseconds(200));
        Assert.Equal(1, (await worker1.GetSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate)).Available);

        // 6. Worker crash FreezeWorkerGrantsAsync -> capacity stays frozen until ConfirmGrantStoppedAsync!
        await worker1.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-freeze", ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(1)));
        var crashedPermit1 = await worker1.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-freeze"), ResourceKind.RequestConcurrency));
        var crashedPermit2 = await worker1.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-freeze"), ResourceKind.RequestConcurrency));

        var frozenCount = await authority.FreezeWorkerGrantsAsync(new WorkerId("w-1"), 1);
        Assert.Equal(2, frozenCount);

        var frozenSnap = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-freeze", ResourceKind.RequestConcurrency);
        Assert.Equal(2, frozenSnap.InFlight);
        Assert.Equal(2, frozenSnap.FrozenInFlight);
        Assert.Equal(0, frozenSnap.Available);

        // Worker 2 CANNOT steal frozen capacity!
        await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await worker2.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-freeze"), ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));

        // Even normal release on a frozen grant is ignored (0 released); ONLY explicit ConfirmGrantStoppedAsync reclaims it!
        Assert.Equal(0, await authority.ReleaseConcurrencyGrantAsync(crashedPermit1.GrantId, 1));
        Assert.True(await authority.ConfirmGrantStoppedAsync(crashedPermit1.GrantId));
        Assert.False(await authority.ConfirmGrantStoppedAsync(crashedPermit1.GrantId)); // Idempotent!
        Assert.True(await authority.ConfirmGrantStoppedAsync(crashedPermit2.GrantId));

        var reclaimedSnap = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-freeze", ResourceKind.RequestConcurrency);
        Assert.Equal(0, reclaimedSnap.InFlight);
        Assert.Equal(0, reclaimedSnap.FrozenInFlight);
        Assert.Equal(2, reclaimedSnap.Available);

        // 7. AutoThrottleController strictly clamped inside [MinConcurrency, MaxConcurrency] AND <= configuredHardLimit!
        var throttle = new AutoThrottleController(new AutoThrottleOptions
        {
            Enabled = true,
            MinConcurrency = 5,
            MaxConcurrency = 50,
            InitialConcurrency = 10,
            TargetLatency = TimeSpan.FromMilliseconds(100),
            LatencyUpperThreshold = TimeSpan.FromMilliseconds(300),
        });
        Assert.Equal(11, throttle.RecordSuccess("src-at", TimeSpan.FromMilliseconds(50)));
        // Single transient spike is smoothed by EWMA (0.25*600 + 0.75*50 = 187.5ms <= 300ms); sustained high latency backs off!
        Assert.Equal(11, throttle.RecordSuccess("src-at", TimeSpan.FromMilliseconds(600)));
        _ = throttle.RecordSuccess("src-at", TimeSpan.FromMilliseconds(600));
        Assert.Equal(5, throttle.RecordSuccess("src-at", TimeSpan.FromMilliseconds(600)));
        Assert.Equal(5, throttle.RecordCongestion("src-at"));
        // Even when MinConcurrency == 5, configuredHardLimit == 3 or 0 ALWAYS wins!
        Assert.Equal(3, throttle.GetEffectiveConcurrencyLimit("src-at", configuredHardLimit: 3));
        Assert.Equal(0, throttle.GetEffectiveConcurrencyLimit("src-at", configuredHardLimit: 0));

        // 8. Authority outage fails closed immediately with WaitReason.GrantUnavailable!
        using var outageGovernor = new ClusterResourceGovernor(
            new ThrowingQuotaGrantAuthority(),
            new ClusterResourceGovernorOptions { WorkerId = new WorkerId("w-outage"), FailFastOnAuthorityOutage = true });
        var outageEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await outageGovernor.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-any"), ResourceKind.RequestConcurrency)));
        Assert.Equal(WaitReason.GrantUnavailable, outageEx.PrimaryWaitReason);
    }

    [Fact]
    public void AddCrawlerScheduling_ComposesAllEnginesWithoutHotPathServiceLocation()
    {
        var services = new ServiceCollection();
        services.AddCrawlerScheduling(opts =>
        {
            opts.Governor = new ClusterResourceGovernorOptions { WorkerId = new WorkerId("worker-di") };
            opts.AutoThrottle = new AutoThrottleOptions { Enabled = true, MinConcurrency = 1, MaxConcurrency = 20, InitialConcurrency = 4 };
            opts.InitialResourcePolicies =
            [
                new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 100),
            ];
        });

        services.AddCrawlerScheduling(opts =>
        {
            opts.Governor = new ClusterResourceGovernorOptions { WorkerId = new WorkerId("worker-di-v2") };
            opts.AutoThrottle = new AutoThrottleOptions { Enabled = true, MinConcurrency = 1, MaxConcurrency = 20, InitialConcurrency = 4 };
        });

        Assert.Equal(1, services.Count(static d => d.ServiceType == typeof(ClusterResourceGovernorOptions)));
        Assert.Equal(1, services.Count(static d => d.ServiceType == typeof(DrrFairSchedulerOptions)));

        using var provider = services.BuildServiceProvider();
        var gov = Assert.IsType<ClusterResourceGovernor>(provider.GetRequiredService<IResourceGovernor>());
        Assert.Equal(new WorkerId("worker-di-v2"), gov.Options.WorkerId);
        Assert.IsType<InMemoryQuotaGrantAuthority>(provider.GetRequiredService<IQuotaGrantAuthority>());
        Assert.IsType<AutoThrottleController>(provider.GetRequiredService<AutoThrottleController>());
        Assert.IsType<DrrFairScheduler>(provider.GetRequiredService<IScheduler>());
        Assert.IsType<HierarchicalTimingWheel>(provider.GetRequiredService<IDelayQueue>());
        Assert.IsType<CronosTriggerEngine>(provider.GetRequiredService<ITriggerEngine>());
        Assert.IsType<InMemorySchedulePlanStore>(provider.GetRequiredService<ISchedulePlanStore>());
    }

    [Fact]
    public async Task WP03_01_02_13_InMemory_WildcardIsolation_DynamicPropagation_NoCommitOnDenial_AndIdempotencyChecks()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var authority = new InMemoryQuotaGrantAuthority(timeProvider: clock);

        // Configure wildcard Spider/* = 2 (NO explicit cross-tenant bare Spider policy!).
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(1)));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 10, revision: new PolicyRevision(1)));

        var tA = new TenantId("tenant-A");
        var tB = new TenantId("tenant-B");
        var tC = new TenantId("tenant-C");
        var sol = new SolutionId("goods");
        var sp = new SpiderId("price");

        // Snapshot on unmaterialized tenant-scoped spider falls back to "*" template; bare cross-tenant spider does NOT (WP03-13)!
        var unmatTenantSnap = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, sol, sp), ResourceKind.RequestConcurrency);
        Assert.Equal(2, unmatTenantSnap.Limit);
        Assert.Equal(2, unmatTenantSnap.Available);
        var bareSpiderSnap = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, sp.Value, ResourceKind.RequestConcurrency);
        Assert.Equal(long.MaxValue, bareSpiderSnap.Limit);

        // Tenant A and Tenant B MUST each get 2 simultaneous permits (4 total!) proving bare cross-tenant Spider was NOT materialized!
        var scopeA = new ResourceScopeVector(tenantId: tA, solutionId: sol, spiderId: sp);
        var scopeB = new ResourceScopeVector(tenantId: tB, solutionId: sol, spiderId: sp);
        var w1 = new WorkerId("w-iso-1");

        var gA1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeA, 1));
        var gA2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeA, 1));
        var gB1 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeB, 1));
        var gB2 = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeB, 1));
        Assert.True(gA1.IsGranted && gA2.IsGranted && gB1.IsGranted && gB2.IsGranted);

        // Denied request on Tenant C when Tenant C has Limit == 0 MUST NOT materialize C's spider bucket into _policies (WP03-01)!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Tenant, tC.Value, ResourceKind.RequestConcurrency, limit: 0, revision: new PolicyRevision(1)));
        var scopeC = new ResourceScopeVector(tenantId: tC, solutionId: sol, spiderId: sp);
        var deniedC = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeC, 1));
        Assert.False(deniedC.IsGranted);
        Assert.Equal(WaitReason.TenantLimit, deniedC.BlockingWaitReason);
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tC, sol, sp), ResourceKind.RequestConcurrency));

        // Explicit concrete override on Tenant A (limit 5) MUST be protected when Spider/* reduces 2 -> 1!
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(1)));
        var updatedWildcard = await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 1, revision: new PolicyRevision(2)));
        Assert.Equal(PolicyEnforcementState.Draining, updatedWildcard.EnforcementState);

        // Tenant B (inherited) immediately dropped to Limit=1 and entered Draining; Tenant A (explicit) stays Limit=5!
        var snapB = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency);
        Assert.Equal(1, snapB.Limit);
        Assert.Equal(PolicyEnforcementState.Draining, snapB.EnforcementState);
        var snapA = await authority.GetScopeSnapshotAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tA, sol, sp), ResourceKind.RequestConcurrency);
        Assert.Equal(5, snapA.Limit);

        // Release Tenant B grants -> idle inherited row is pruned when "*" updates again (WP03-01, WP03-12).
        await authority.ReleaseConcurrencyGrantAsync(gB1.GrantId, 1);
        await authority.ReleaseConcurrencyGrantAsync(gB2.GrantId, 1);
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Spider, "*", ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(3)));
        Assert.Null(await authority.GetPolicyAsync(ResourceScopeKind.Spider, ResourceScopeKey.FormatSpiderInstanceScope(tB, sol, sp), ResourceKind.RequestConcurrency));

        // WP03-02: Intra-batch duplicate IdempotencyGrantId throws ArgumentException; conflicting replay throws InvalidOperationException!
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await authority.TryAcquireBatchGrantsAsync(
            [
                new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "dup-batch-id"),
                new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "dup-batch-id"),
            ]));

        var firstIdem = await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "strict-idem-1"));
        Assert.True(firstIdem.IsGranted);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeA, 2, idempotencyGrantId: "strict-idem-1")));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 2, ResourceKind.RequestConcurrency, scopeA, 1, idempotencyGrantId: "strict-idem-1")));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await authority.TryAcquireGrantAsync(new QuotaGrantRequest(w1, 1, ResourceKind.RequestConcurrency, scopeB, 1, idempotencyGrantId: "strict-idem-1")));

        // WP03-13: Delimiter escaping prevents composite scope collisions & windowSeconds <= 0 rejected for rate policies!
        var esc1 = ResourceScopeKey.FormatSolutionInstanceScope(new TenantId("a/b"), new SolutionId("c"));
        var esc2 = ResourceScopeKey.FormatSolutionInstanceScope(new TenantId("a"), new SolutionId("b/c"));
        Assert.NotEqual(esc1, esc2);
        Assert.Throws<ArgumentOutOfRangeException>(() => new ResourcePolicy(ResourceScopeKind.Source, "s", ResourceKind.RequestRate, limit: 10, windowSeconds: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new ResourcePolicy(ResourceScopeKind.Source, "s", ResourceKind.BandwidthBytesPerSec, limit: 10, windowSeconds: 0));
        var longPolicy = new ResourcePolicy(ResourceScopeKind.Domain, "EXAMPLE.COM", ResourceKind.RequestConcurrency, limit: 1);
        Assert.Equal("example.com", longPolicy.ScopeId);
        var longScopeId = new string('x', 512);
        var compositePolicy = new ResourcePolicy(ResourceScopeKind.Spider, longScopeId, ResourceKind.RequestConcurrency, limit: 1);
        Assert.Equal(512, compositePolicy.ScopeId.Length);
    }

    [Fact]
    public async Task WP03_04_10_13_CronosTriggerEngine_OneShotExcluded_EventPreservesNextFire_Over2000MissedTicks_AndCasSkip()
    {
        var t0 = new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new TestManualTimeProvider(t0);
        var store = new InMemorySchedulePlanStore(clock);
        var engine = new CronosTriggerEngine(
            store,
            new CronosTriggerEngineOptions { CoordinatorId = "coord-misfire", MisfireGraceWindow = TimeSpan.FromSeconds(30) },
            clock);

        // WP03-04: OneShot on an excluded date (with non-UTC offset) normalizes to UTC and produces NextFireUtc = null!
        var oneShotLocal = new DateTimeOffset(2026, 6, 15, 10, 0, 0, TimeSpan.FromHours(-4));
        var excludedOneShot = await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("oneshot-excluded"), new TenantId("t1"), new SpiderId("sp1"), null, null, "America/New_York",
            Enabled: true, MisfirePolicy.Coalesce, OverlapPolicy.Allow, 1, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.OneShot, ExcludedDates: [new DateOnly(2026, 6, 15)], OneShotAtUtc: oneShotLocal));
        Assert.Null(excludedOneShot.NextFireUtc);
        Assert.Equal(TimeSpan.Zero, excludedOneShot.OneShotAtUtc!.Value.Offset);

        // WP03-13: TriggerEventAsync on a recurring plan preserves NextFireUtc atomically!
        var futureNext = t0.AddHours(2);
        await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("recurring-event"), new TenantId("t1"), new SpiderId("sp1"), "0 * * * *", null, "UTC",
            Enabled: true, MisfirePolicy.Coalesce, OverlapPolicy.Allow, 1, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.Cron, NextFireUtc: futureNext));
        var eventRes = await engine.TriggerEventAsync(new PlanId("recurring-event"), t0.AddMinutes(5));
        Assert.Equal(TriggerClaimStatus.Claimed, eventRes.Status);
        Assert.Equal(futureNext, (await store.GetPlanAsync(new PlanId("recurring-event")))!.NextFireUtc);

        // WP03-04: TryAdvanceSkippedScheduleAsync CAS guard rejects stale revision or changed next_fire_utc!
        Assert.False(await store.TryAdvanceSkippedScheduleAsync(new PlanId("recurring-event"), new PolicyRevision(99), futureNext, futureNext.AddHours(1)));
        Assert.False(await store.TryAdvanceSkippedScheduleAsync(new PlanId("recurring-event"), PolicyRevision.Zero, futureNext.AddMinutes(1), futureNext.AddHours(1)));
        Assert.True(await store.TryAdvanceSkippedScheduleAsync(new PlanId("recurring-event"), PolicyRevision.Zero, futureNext, futureNext.AddHours(1)));
        Assert.Equal(futureNext.AddHours(1), (await store.GetPlanAsync(new PlanId("recurring-event")))!.NextFireUtc);

        // WP03-10: >2,000 missed ticks (2,500 missed 1-minute ticks!) for BOTH FixedInterval AND Cron!
        var nowAfter2500m = t0.AddMinutes(2500).AddSeconds(10); // 10s past tick #2500 (within 30s grace window).
        var nowSkipLate = t0.AddMinutes(2500).AddSeconds(45);   // 45s past tick #2500 (past 30s grace window).

        await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("fi-coalesce-2500"), new TenantId("t1"), new SpiderId("sp1"), null, TimeSpan.FromMinutes(1), "UTC",
            Enabled: true, MisfirePolicy.Coalesce, OverlapPolicy.Allow, 1, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.FixedInterval, NextFireUtc: t0));
        await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("fi-catchup-2500"), new TenantId("t1"), new SpiderId("sp1"), null, TimeSpan.FromMinutes(1), "UTC",
            Enabled: true, MisfirePolicy.CatchUpBounded, OverlapPolicy.Allow, MaxCatchUpCount: 3, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.FixedInterval, NextFireUtc: t0));
        await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("cron-coalesce-2500"), new TenantId("t1"), new SpiderId("sp1"), "* * * * *", null, "UTC",
            Enabled: true, MisfirePolicy.Coalesce, OverlapPolicy.Allow, 1, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.Cron, NextFireUtc: t0));
        await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("cron-catchup-2500"), new TenantId("t1"), new SpiderId("sp1"), "* * * * *", null, "UTC",
            Enabled: true, MisfirePolicy.CatchUpBounded, OverlapPolicy.Allow, MaxCatchUpCount: 3, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.Cron, NextFireUtc: t0));

        var fired2500 = await engine.TriggerDueAsync(nowAfter2500m);

        var fiCoal = Assert.Single(fired2500, static o => o.PlanId.Value == "fi-coalesce-2500");
        Assert.Equal(t0.AddMinutes(2500), fiCoal.ScheduledAtUtc);

        var cronCoal = Assert.Single(fired2500, static o => o.PlanId.Value == "cron-coalesce-2500");
        Assert.Equal(t0.AddMinutes(2500), cronCoal.ScheduledAtUtc);

        var fiCatch = fired2500.Where(static o => o.PlanId.Value == "fi-catchup-2500").Select(static o => o.ScheduledAtUtc).ToArray();
        Assert.Equal([t0.AddMinutes(2498), t0.AddMinutes(2499), t0.AddMinutes(2500)], fiCatch);

        var cronCatch = fired2500.Where(static o => o.PlanId.Value == "cron-catchup-2500").Select(static o => o.ScheduledAtUtc).ToArray();
        Assert.Equal([t0.AddMinutes(2498), t0.AddMinutes(2499), t0.AddMinutes(2500)], cronCatch);

        Assert.Equal(t0.AddMinutes(2501), (await store.GetPlanAsync(new PlanId("fi-coalesce-2500")))!.NextFireUtc);
        Assert.Equal(t0.AddMinutes(2501), (await store.GetPlanAsync(new PlanId("cron-coalesce-2500")))!.NextFireUtc);

        // Skip policy past grace window across 2,500 missed ticks advances cleanly via CAS without firing!
        await engine.UpsertPlanAsync(new SchedulePlan(
            new PlanId("cron-skip-2500"), new TenantId("t1"), new SpiderId("sp1"), "* * * * *", null, "UTC",
            Enabled: true, MisfirePolicy.Skip, OverlapPolicy.Allow, 1, PolicyRevision.Zero,
            ScheduleKind: ScheduleKind.Cron, NextFireUtc: t0));
        var skippedFired = await engine.TriggerDueAsync(nowSkipLate);
        Assert.DoesNotContain(skippedFired, static o => o.PlanId.Value == "cron-skip-2500");
        Assert.Equal(t0.AddMinutes(2501), (await store.GetPlanAsync(new PlanId("cron-skip-2500")))!.NextFireUtc);
    }

    [Fact]
    public async Task WP03_05_06_11_12_14_ClusterResourceGovernor_RateBatchingRevocation_CancelCleanup_AutoThrottle_LimitZero_AndBoundedMemory()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var authority = new InMemoryQuotaGrantAuthority(
            [
                new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 10),
                new ResourcePolicy(ResourceScopeKind.Source, "src-batch", ResourceKind.RequestRate, limit: 1000, burstCapacity: 0, windowSeconds: 1),
                new ResourcePolicy(ResourceScopeKind.TaskClass, "tc-zero", ResourceKind.RequestRate, limit: 0, windowSeconds: 1),
                new ResourcePolicy(ResourceScopeKind.Source, "src-zero-conc", ResourceKind.RequestConcurrency, limit: 0),
                new ResourcePolicy(ResourceScopeKind.Source, "src-zero-rate", ResourceKind.RequestRate, limit: 0, windowSeconds: 1),
            ],
            clock);

        var throttle = new AutoThrottleController(
            new AutoThrottleOptions
            {
                Enabled = true,
                MinConcurrency = 1,
                MaxConcurrency = 10,
                InitialConcurrency = 4,
                TargetLatency = TimeSpan.FromMilliseconds(100),
                LatencyUpperThreshold = TimeSpan.FromMilliseconds(300),
                MaxTrackedScopes = 32,
            },
            clock);

        using var workerA = new ClusterResourceGovernor(
            authority,
            new ClusterResourceGovernorOptions
            {
                WorkerId = new WorkerId("w-A"),
                EnableBoundedRateCreditBatching = true,
                RateCreditBatchSize = 8,
                MaxRateCreditWindow = TimeSpan.FromSeconds(5),
                RateCreditMaxStaleness = TimeSpan.Zero,
            },
            timeProvider: clock);

        using var workerB = new ClusterResourceGovernor(
            authority,
            new ClusterResourceGovernorOptions
            {
                WorkerId = new WorkerId("w-B"),
                EnableBoundedRateCreditBatching = true,
                RateCreditBatchSize = 8,
                MaxRateCreditWindow = TimeSpan.FromSeconds(5),
                RateCreditMaxStaleness = TimeSpan.Zero,
            },
            autoThrottle: throttle,
            timeProvider: clock);

        // 1. WP03-11: Limit == 0 immediately blocks both concurrency and rate!
        var zeroConcEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerA.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-zero-conc"), ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.SourceLimit, zeroConcEx.PrimaryWaitReason);

        var zeroRateEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerA.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-zero-rate"), ResourceKind.RequestRate, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.RateLimit, zeroRateEx.PrimaryWaitReason);

        // 2. WP03-05: TaskClass isolation in rate cache + multi-worker revocation when Worker A reduces rate 1000 -> 0!
        var tcOkScope = new ResourceScopeVector(sourceId: "src-batch", taskClass: "tc-ok");
        var tcZeroScope = new ResourceScopeVector(sourceId: "src-batch", taskClass: "tc-zero");
        await using (var p1 = await workerB.AcquireAsync(new ResourceReservationRequest(tcOkScope, ResourceKind.RequestRate)))
        {
            Assert.NotNull(p1);
        }

        Assert.Equal(1, workerB.CachedRateBucketCount);

        // Different TaskClass ("tc-zero") MUST NOT consume "tc-ok"'s cached credit!
        var tcBlockedEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerB.AcquireAsync(new ResourceReservationRequest(tcZeroScope, ResourceKind.RequestRate, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.RateLimit, tcBlockedEx.PrimaryWaitReason);

        // Combined [concurrency, rate] batch in AcquireAllAsync reuses cached rate credit cleanly!
        var combo = await workerB.AcquireAllAsync(
        [
            new ResourceReservationRequest(tcOkScope, ResourceKind.RequestConcurrency),
            new ResourceReservationRequest(tcOkScope, ResourceKind.RequestRate),
        ]);
        Assert.Equal(2, combo.Count);
        foreach (var p in combo)
        {
            await p.DisposeAsync();
        }

        // Worker A dynamically reduces src-batch rate 1000 -> 0 -> Worker B's VERY NEXT call revokes cached credits immediately!
        await workerA.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-batch", ResourceKind.RequestRate, limit: 0, windowSeconds: 1, revision: new PolicyRevision(1)));
        var revokedEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerB.AcquireAsync(new ResourceReservationRequest(tcOkScope, ResourceKind.RequestRate, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.RateLimit, revokedEx.PrimaryWaitReason);
        Assert.Equal(0, workerB.CachedRateBucketCount);

        // 3. WP03-11: AutoThrottle wired into ClusterResourceGovernor (AIMD shrink + recovery)!
        var atScope = new ResourceScopeVector(sourceId: "src-wired-at");
        var atPermits = new List<IResourcePermit>();
        for (var i = 0; i < 4; i++)
        {
            atPermits.Add(await workerB.AcquireAsync(new ResourceReservationRequest(atScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        }

        // 5th permit blocked by AutoThrottle (Initial=4 < Global=10)!
        var atEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerB.AcquireAsync(new ResourceReservationRequest(atScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        Assert.Equal(WaitReason.SourceLimit, atEx.PrimaryWaitReason);
        foreach (var p in atPermits)
        {
            await p.DisposeAsync();
        }

        atPermits.Clear();

        // Congestion shrinks target 4 -> 2!
        Assert.Equal(2, throttle.RecordCongestion("src-wired-at"));
        atPermits.Add(await workerB.AcquireAsync(new ResourceReservationRequest(atScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        atPermits.Add(await workerB.AcquireAsync(new ResourceReservationRequest(atScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await workerB.AcquireAsync(new ResourceReservationRequest(atScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        foreach (var p in atPermits)
        {
            await p.DisposeAsync();
        }

        atPermits.Clear();

        // Healthy latency observations recover target 2 -> 3 -> 4!
        Assert.Equal(3, throttle.RecordSuccess("src-wired-at", TimeSpan.FromMilliseconds(40)));
        Assert.Equal(4, throttle.RecordSuccess("src-wired-at", TimeSpan.FromMilliseconds(40)));
        for (var i = 0; i < 4; i++)
        {
            atPermits.Add(await workerB.AcquireAsync(new ResourceReservationRequest(atScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero)));
        }

        foreach (var p in atPermits)
        {
            await p.DisposeAsync();
        }

        // 4. WP03-12: _pendingByScope cleaned back to 0 & AutoThrottleController stays capped at MaxTrackedScopes (32)!
        Assert.Equal(0, workerB.TrackedPendingScopeCount);
        for (var i = 0; i < 128; i++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(10));
            _ = throttle.RecordSuccess($"ephemeral-src-{i}", TimeSpan.FromMilliseconds(50));
        }

        Assert.True(throttle.TrackedScopeCount <= 32, $"Expected AutoThrottle tracked scopes <= 32, got {throttle.TrackedScopeCount}.");

        // 5. WP03-06: Commit-ACK cancellation triggers automatic client-ID release (ZERO leaked in-flight permits)!
        using var cancelCts = new CancellationTokenSource();
        var commitThenCancelAuthority = new CommitThenCancelQuotaGrantAuthority(authority, cancelCts);
        using var cancelGov = new ClusterResourceGovernor(
            commitThenCancelAuthority,
            new ClusterResourceGovernorOptions { WorkerId = new WorkerId("w-cancel"), WorkerIncarnation = 1 },
            timeProvider: clock);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await cancelGov.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-cancel"), ResourceKind.RequestConcurrency), cancelCts.Token));
        Assert.Equal(0, (await authority.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);

        // 6. WP03-14: Disposing a permit whose grant was Frozen (authority returns 0) does NOT increment TotalConcurrencyPermitsReleased!
        var releasedBefore = workerA.TotalConcurrencyPermitsReleased;
        var freezePermit = await workerA.AcquireAsync(new ResourceReservationRequest(new ResourceScopeVector(sourceId: "src-rel-check"), ResourceKind.RequestConcurrency));
        Assert.Equal(1, await authority.FreezeWorkerGrantsAsync(new WorkerId("w-A"), 1));
        await freezePermit.DisposeAsync();
        Assert.Equal(releasedBefore, workerA.TotalConcurrencyPermitsReleased);
        Assert.True(await authority.ConfirmGrantStoppedAsync(freezePermit.GrantId));
    }

    [Fact]
    public void WP03_08_12_DrrFairScheduler_BlockedRealtimeAgeing_SingleEligibilityEval_MultiQuantumBalance_AndQueueLifecycle()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var scheduler = new DrrFairScheduler(
            new DrrFairSchedulerOptions
            {
                BaseQuantum = 10.0,
                AgingThresholdSelections = 4,
                AgingThresholdDuration = TimeSpan.FromSeconds(10),
                MaxConsecutiveRealtimeSelections = 4,
            },
            clock);

        // 1. Blocked Realtime + continuous High backlog + Background -> Background MUST age up and execute!
        var rtKey = new FairQueueKey(TaskClass: "rt-blocked");
        var hiKey = new FairQueueKey(TaskClass: "hi-active");
        var bgKey = new FairQueueKey(TaskClass: "bg-waiting");
        var rtRoute = scheduler.RegisterQueue(rtKey, weight: 1.0, priority: PriorityClass.Realtime, explicitRouteKey: 100);
        var hiRoute = scheduler.RegisterQueue(hiKey, weight: 1.0, priority: PriorityClass.High, explicitRouteKey: 200);
        var bgRoute = scheduler.RegisterQueue(bgKey, weight: 1.0, priority: PriorityClass.Background, explicitRouteKey: 300);

        // Colliding explicitRouteKey for a different FairQueueKey MUST throw ArgumentException (WP03-12)!
        Assert.Throws<ArgumentException>(() =>
            scheduler.RegisterQueue(new FairQueueKey(TaskClass: "colliding"), weight: 1.0, priority: PriorityClass.Normal, explicitRouteKey: 100));

        scheduler.Enqueue(rtKey, MakeDescriptor(1, rtRoute, PriorityClass.Realtime), estimatedCost: 1);
        for (var i = 0; i < 20; i++)
        {
            scheduler.Enqueue(hiKey, MakeDescriptor(100 + i, hiRoute, PriorityClass.High), estimatedCost: 1);
        }

        scheduler.Enqueue(bgKey, MakeDescriptor(999, bgRoute, PriorityClass.Background), estimatedCost: 1);

        var bgServed = false;
        for (var step = 0; step < 12; step++)
        {
            var evalCounts = new Dictionary<FairQueueKey, int>();
            var ok = scheduler.TrySelectNext(
                (key, _) =>
                {
                    evalCounts[key] = evalCounts.TryGetValue(key, out var c) ? c + 1 : 1;
                    return key != rtKey; // Realtime is blocked!
                },
                out _,
                out var chosen);
            Assert.True(ok);
            // WP03-08: isEligible evaluated AT MOST ONCE per bucket per selection call!
            Assert.All(evalCounts.Values, static count => Assert.Equal(1, count));
            if (chosen == bgKey)
            {
                bgServed = true;
                break;
            }
        }

        Assert.True(bgServed, "Blocked Realtime queue must NEVER prevent Background tasks from ageing up past High backlog.");

        // 2. Multi-quantum Pass-2 cost balance (100 vs 105 with BaseQuantum=10) & single isEligible evaluation in Pass 2!
        var balanceScheduler = new DrrFairScheduler(new DrrFairSchedulerOptions { BaseQuantum = 10.0 }, clock);
        var k100 = new FairQueueKey(SourceId: "cost-100");
        var k105 = new FairQueueKey(SourceId: "cost-105");
        var r100 = balanceScheduler.RegisterQueue(k100, weight: 1.0, priority: PriorityClass.Normal);
        var r105 = balanceScheduler.RegisterQueue(k105, weight: 1.0, priority: PriorityClass.Normal);

        for (var i = 0; i < 120; i++)
        {
            balanceScheduler.Enqueue(k100, MakeDescriptor(1000 + i, r100), estimatedCost: 100);
            balanceScheduler.Enqueue(k105, MakeDescriptor(2000 + i, r105), estimatedCost: 105);
        }

        for (var step = 0; step < 160; step++)
        {
            var evalCounts = new Dictionary<FairQueueKey, int>();
            Assert.True(balanceScheduler.TrySelectNext(
                (key, _) =>
                {
                    evalCounts[key] = evalCounts.TryGetValue(key, out var c) ? c + 1 : 1;
                    return true;
                },
                out _,
                out _));
            Assert.All(evalCounts.Values, static count => Assert.Equal(1, count));
        }

        var s100 = balanceScheduler.GetQueueStats(k100)!.Value;
        var s105 = balanceScheduler.GetQueueStats(k105)!.Value;
        var avgCost = (s100.DeliveredCost + s105.DeliveredCost) / 2.0;
        var relDiff = Math.Abs(s100.DeliveredCost - s105.DeliveredCost) / avgCost;
        Assert.True(relDiff <= 0.05, $"Expected tight multi-quantum DRR balance (<=5%), observed cost100={s100.DeliveredCost}, cost105={s105.DeliveredCost} (diff={relDiff:P2}).");

        // 3. Queue lifecycle removal & idle pruning (WP03-12)!
        Assert.True(scheduler.RemoveQueue(rtKey));
        Assert.Null(scheduler.GetQueueStats(rtKey));
        Assert.True(scheduler.PruneIdleQueues() >= 1);
    }

    [Fact]
    public void WP03_09_12_13_HierarchicalTimingWheel_MaxValueOverflowGuard_DeadHeapCompaction_AndTruePeek()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var wheel = new HierarchicalTimingWheel(clock);

        // WP03-09: TimeSpan.MaxValue clamps cleanly to long.MaxValue instead of overflowing negative!
        var maxToken = wheel.Schedule(MakeDescriptor(1), TimeSpan.MaxValue);
        Assert.True(maxToken.IsValid);
        Assert.True(wheel.TryPeekNextExactDueTimestamp(out var maxPeek));
        Assert.Equal(long.MaxValue, maxPeek);

        // Advancing 1 year MUST NOT prematurely expire TimeSpan.MaxValue!
        var expired = new List<DelayEntry>();
        clock.Advance(TimeSpan.FromDays(365));
        Assert.Equal(0, wheel.AdvanceNow(expired));
        Assert.Equal(1, wheel.Count);
        Assert.True(wheel.Cancel(maxToken));
        Assert.Equal(0, wheel.Count);

        // WP03-13: TryPeekNextExactDueTimestamp inspects L0, L1, L2, AND overflow heap!
        var tL2 = wheel.Schedule(MakeDescriptor(2), TimeSpan.FromMinutes(10));
        var expectedL2Ts = clock.GetTimestamp() + TimeSpan.FromMinutes(10).Ticks;
        Assert.True(wheel.TryPeekNextExactDueTimestamp(out var peekL2));
        Assert.Equal(expectedL2Ts, peekL2);

        var tL0 = wheel.Schedule(MakeDescriptor(3), TimeSpan.FromMilliseconds(250));
        var expectedL0Ts = clock.GetTimestamp() + TimeSpan.FromMilliseconds(250).Ticks;
        Assert.True(wheel.TryPeekNextExactDueTimestamp(out var peekL0));
        Assert.Equal(expectedL0Ts, peekL0);
        Assert.True(wheel.Cancel(tL0));
        Assert.True(wheel.Cancel(tL2));

        // WP03-12: Mass cancellations in overflow AND exact heaps trigger dead-ratio compaction (bounded by live + 256)!
        var tokens = new DelayCancelToken[2_000];
        for (var i = 0; i < tokens.Length; i++)
        {
            tokens[i] = wheel.Schedule(MakeDescriptor(100 + i), TimeSpan.FromHours(2) + TimeSpan.FromSeconds(i));
        }

        Assert.Equal(2_000, wheel.OverflowHeapCount);
        for (var i = 0; i < 1_900; i++)
        {
            Assert.True(wheel.Cancel(tokens[i]));
        }

        Assert.Equal(100, wheel.Count);
        Assert.True(wheel.OverflowHeapCount <= 356, $"Expected dead overflow heap compaction (<= 356), observed OverflowHeapCount={wheel.OverflowHeapCount}.");

        var exactTokens = new DelayCancelToken[1_000];
        for (var i = 0; i < exactTokens.Length; i++)
        {
            exactTokens[i] = wheel.Schedule(MakeDescriptor(5_000 + i), TimeSpan.Zero);
        }

        Assert.Equal(1_000, wheel.ExactHeapCount);
        for (var i = 0; i < 900; i++)
        {
            Assert.True(wheel.Cancel(exactTokens[i]));
        }

        Assert.Equal(200, wheel.Count);
        Assert.True(wheel.ExactHeapCount <= 356, $"Expected dead exact heap compaction (<= 356), observed ExactHeapCount={wheel.ExactHeapCount}.");
    }

    [Fact]
    public void WP03_R2_03_HierarchicalTimingWheel_TryPeekNextExactDueTimestamp_InspectsUncascadedLevel1AndLevel2()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var wheel = new HierarchicalTimingWheel(clock);
        var expired = new List<DelayEntry>();

        // Case 1: Earlier un-cascaded item in _level1 vs later item in _level0.
        // At t=0: due = +1.05s lands in _level1[1].
        var l1Due = clock.GetTimestamp() + TimeSpan.FromMilliseconds(1050).Ticks;
        var tL1 = wheel.Schedule(MakeDescriptor(1), TimeSpan.FromMilliseconds(1050));

        // Advance 500ms (currentTick0 = 50 -> _level1[1] has NOT cascaded yet!).
        clock.Advance(TimeSpan.FromMilliseconds(500));
        Assert.Equal(0, wheel.AdvanceNow(expired));

        // At t=0.50s: schedule item at delay=800ms (due = 1.30s -> 80 ticks ahead -> lands in _level0!).
        var tL0 = wheel.Schedule(MakeDescriptor(2), TimeSpan.FromMilliseconds(800));

        Assert.True(wheel.TryPeekNextExactDueTimestamp(out var peek1));
        Assert.Equal(l1Due, peek1);
        Assert.True(wheel.Cancel(tL0));
        Assert.True(wheel.Cancel(tL1));

        // Case 2: Earlier un-cascaded item in _level2 vs later item in _level0.
        var l2Due = clock.GetTimestamp() + TimeSpan.FromSeconds(61).Ticks;
        var tL2 = wheel.Schedule(MakeDescriptor(3), TimeSpan.FromSeconds(61)); // Lands in _level2!

        // Advance 60.5s (currentTick0 = 6050 -> just past L2 boundary? No, anchor at t=0.5s; advance 59.5s -> t=60.0s, wait: L2 ticks at multiples of 6000!).
        // Check exact L2 boundary: currentTick0 = 50, targetTick0 for +61s = 6150 (L2 bucket 1 = [6000..11999]).
        // Advancing +59.4s brings currentTick0 = 5990 (< 6000, so L2 bucket 1 has NOT cascaded yet!), while +1.6s ahead is due at tick 6150 (l2Due).
        //Wait: 5990 -> +90 ticks = 6080 is earlier than 6150, so put L2 item at tick 6020 (current + 59.70s = 60.20s -> targetTick0=6020 -> L2!)
        Assert.True(wheel.Cancel(tL2));

        // Clean fresh wheel from tick 0:
        var wheel2 = new HierarchicalTimingWheel(clock);
        var l2ItemDue = clock.GetTimestamp() + TimeSpan.FromMilliseconds(60_200).Ticks; // targetTick0 = 6020 -> L2[1]!
        _ = wheel2.Schedule(MakeDescriptor(4), TimeSpan.FromMilliseconds(60_200));

        clock.Advance(TimeSpan.FromMilliseconds(59_800)); // currentTick0 = 5980 (< 6000 -> L2[1] NOT cascaded yet!).
        Assert.Equal(0, wheel2.AdvanceNow(expired));

        // Schedule due at +800ms -> targetTick0 = 6060 (ticksAhead = 80 < 100 -> lands in _level0!), strictly LATER than l2ItemDue (6020)!
        _ = wheel2.Schedule(MakeDescriptor(5), TimeSpan.FromMilliseconds(800));

        Assert.True(wheel2.TryPeekNextExactDueTimestamp(out var peek2));
        Assert.Equal(l2ItemDue, peek2);
    }

    [Fact]
    public async Task WP03_R2_02_04_05_StalePoppedRateCreditRollback_InstanceNonce_AndIdleInheritedPruning()
    {
        var clock = new TestManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var inner = new InMemoryQuotaGrantAuthority(
            [
                new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 10),
                new ResourcePolicy(ResourceScopeKind.Source, "src-stale", ResourceKind.RequestRate, limit: 1000, windowSeconds: 1),
                new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 2),
                new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestRate, limit: 100, windowSeconds: 1),
                new ResourcePolicy(ResourceScopeKind.Source, "src-explicit", ResourceKind.RequestConcurrency, limit: 3),
            ],
            clock);

        // 1. WP03-R2-02: Stale popped local rate credits MUST be rejected & authority concurrency grant rolled back
        // when the authority batch returns a higher PolicyCatalogVersion!
        var raceAuthority = new BumpCatalogDuringAcquireAuthority(
            inner,
            new ResourcePolicy(ResourceScopeKind.Source, "src-stale", ResourceKind.RequestRate, limit: 0, windowSeconds: 1, revision: new PolicyRevision(2)));

        using var gov = new ClusterResourceGovernor(
            raceAuthority,
            new ClusterResourceGovernorOptions
            {
                WorkerId = new WorkerId("w-stale"),
                EnableBoundedRateCreditBatching = true,
                RateCreditBatchSize = 8,
                MaxRateCreditWindow = TimeSpan.FromSeconds(5),
                RateCreditMaxStaleness = TimeSpan.Zero,
            },
            timeProvider: clock);

        var staleScope = new ResourceScopeVector(sourceId: "src-stale");
        // First call populates local rate credit cache at catalog version V1.
        var initialPermits = await gov.AcquireAllAsync(
        [
            new ResourceReservationRequest(staleScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero),
            new ResourceReservationRequest(staleScope, ResourceKind.RequestRate, timeout: TimeSpan.Zero),
        ]);
        foreach (var p in initialPermits)
        {
            await p.DisposeAsync();
        }

        Assert.Equal(1, gov.CachedRateBucketCount);

        // Arm the TOCTOU hook: on the next concurrency batch (after worker popped local rate credit at V1),
        // update src-stale rate 1000 -> 0 (bumping catalog version to V2) right before the batch runs!
        raceAuthority.ArmBumpOnNextAcquire();
        var ex = await Assert.ThrowsAsync<ResourceAdmissionException>(async () =>
            await gov.AcquireAllAsync(
            [
                new ResourceReservationRequest(staleScope, ResourceKind.RequestConcurrency, timeout: TimeSpan.Zero),
                new ResourceReservationRequest(staleScope, ResourceKind.RequestRate, timeout: TimeSpan.Zero),
            ]));
        Assert.Equal(WaitReason.RateLimit, ex.PrimaryWaitReason);
        // Concurrency permit acquired during the stale attempt MUST have been rolled back (InFlight == 0) & cache cleared!
        Assert.Equal(0L, (await inner.GetScopeSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        Assert.Equal(0, gov.CachedRateBucketCount);

        // 2. WP03-R2-04: Two ClusterResourceGovernor instances with identical (WorkerId, WorkerIncarnation)
        // generate distinct non-colliding client grant IDs (per-instance nonce)!
        using var inst1 = new ClusterResourceGovernor(inner, new ClusterResourceGovernorOptions { WorkerId = new WorkerId("w-same"), WorkerIncarnation = 1 }, timeProvider: clock);
        using var inst2 = new ClusterResourceGovernor(inner, new ClusterResourceGovernorOptions { WorkerId = new WorkerId("w-same"), WorkerIncarnation = 1 }, timeProvider: clock);
        var expScope = new ResourceScopeVector(sourceId: "src-explicit");
        await using var pInst1 = await inst1.AcquireAsync(new ResourceReservationRequest(expScope, ResourceKind.RequestConcurrency));
        await using var pInst2 = await inst2.AcquireAsync(new ResourceReservationRequest(expScope, ResourceKind.RequestConcurrency));
        Assert.NotEqual(pInst1.GrantId, pInst2.GrantId);
        Assert.Equal(2L, (await inner.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-explicit", ResourceKind.RequestConcurrency)).InFlight);
        await pInst1.DisposeAsync();
        await pInst2.DisposeAsync();

        // 3. WP03-R2-05: Idle inherited concurrency rows are pruned immediately on Release AND ConfirmGrantStopped,
        // while explicit concurrency rows and inherited rate rows remain intact!
        var inhConcScope = new ResourceScopeVector(sourceId: "src-ephemeral-conc");
        var gConc = await inner.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-p"), 1, ResourceKind.RequestConcurrency, inhConcScope, 1));
        Assert.True(gConc.IsGranted);
        Assert.NotNull(await inner.GetPolicyAsync(ResourceScopeKind.Source, "src-ephemeral-conc", ResourceKind.RequestConcurrency));
        Assert.Equal(1L, await inner.ReleaseConcurrencyGrantAsync(gConc.GrantId, 1));
        Assert.Null(await inner.GetPolicyAsync(ResourceScopeKind.Source, "src-ephemeral-conc", ResourceKind.RequestConcurrency));

        // Freeze + ConfirmGrantStopped also prunes idle inherited concurrency row!
        var inhFreezeScope = new ResourceScopeVector(sourceId: "src-ephemeral-freeze");
        var gFreeze = await inner.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-pf"), 1, ResourceKind.RequestConcurrency, inhFreezeScope, 1));
        Assert.True(gFreeze.IsGranted);
        Assert.Equal(1, await inner.FreezeWorkerGrantsAsync(new WorkerId("w-pf"), 1));
        Assert.NotNull(await inner.GetPolicyAsync(ResourceScopeKind.Source, "src-ephemeral-freeze", ResourceKind.RequestConcurrency));
        Assert.True(await inner.ConfirmGrantStoppedAsync(gFreeze.GrantId));
        Assert.Null(await inner.GetPolicyAsync(ResourceScopeKind.Source, "src-ephemeral-freeze", ResourceKind.RequestConcurrency));

        // Explicit concurrency row and inherited rate row MUST remain intact!
        Assert.NotNull(await inner.GetPolicyAsync(ResourceScopeKind.Source, "src-explicit", ResourceKind.RequestConcurrency));
        var inhRateScope = new ResourceScopeVector(sourceId: "src-ephemeral-rate");
        var gRate = await inner.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-p"), 1, ResourceKind.RequestRate, inhRateScope, 1));
        Assert.True(gRate.IsGranted);
        Assert.NotNull(await inner.GetPolicyAsync(ResourceScopeKind.Source, "src-ephemeral-rate", ResourceKind.RequestRate));
    }

    private static TaskDescriptor MakeDescriptor(
        long taskId,
        int routeKey = 1,
        PriorityClass priority = PriorityClass.Normal) => new(
        taskId: new GlobalTaskId(taskId),
        leaseEpoch: AttemptEpoch.Initial,
        bodyRefOrOrdinal: taskId,
        dueTicks: 0,
        routeKey: routeKey,
        flags: TaskDescriptorFlags.None,
        priorityClass: priority,
        partitionId: new PartitionId(0));

    private sealed class TestManualTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private DateTimeOffset _utcNow = initialUtc;
        private long _timestamp = 1_000_000_000L;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public override long GetTimestamp() => Volatile.Read(ref _timestamp);

        public void Advance(TimeSpan delta)
        {
            _utcNow = _utcNow.Add(delta);
            Interlocked.Add(ref _timestamp, delta.Ticks);
        }
    }

    private sealed class ThrowingQuotaGrantAuthority : IQuotaGrantAuthority
    {
        public ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(IReadOnlyList<QuotaGrantRequest> requests, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<long> ReleaseConcurrencyGrantAsync(string grantId, long quantity, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<int> FreezeWorkerGrantsAsync(WorkerId workerId, long workerIncarnation, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(WorkerId workerId, long? workerIncarnation = null, QuotaGrantState? state = null, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<ResourcePolicy?> GetPolicyAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(ResourceScopeKind? scopeKind = null, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");

        public ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default) =>
            throw new IOException("Simulated authority database outage.");
    }

    private sealed class CommitThenCancelQuotaGrantAuthority(
        IQuotaGrantAuthority inner,
        CancellationTokenSource ctsToCancel) : IQuotaGrantAuthority
    {
        public ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default) =>
            inner.TryAcquireGrantAsync(request, ct);

        public async ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(IReadOnlyList<QuotaGrantRequest> requests, CancellationToken ct = default)
        {
            // Commit inside the authority, THEN simulate caller cancellation before ACK arrives (WP03-06)!
            _ = await inner.TryAcquireBatchGrantsAsync(requests, CancellationToken.None).ConfigureAwait(false);
            await ctsToCancel.CancelAsync().ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
            throw new OperationCanceledException(ct);
        }

        public ValueTask<long> ReleaseConcurrencyGrantAsync(string grantId, long quantity, CancellationToken ct = default) =>
            inner.ReleaseConcurrencyGrantAsync(grantId, quantity, ct);

        public ValueTask<int> FreezeWorkerGrantsAsync(WorkerId workerId, long workerIncarnation, CancellationToken ct = default) =>
            inner.FreezeWorkerGrantsAsync(workerId, workerIncarnation, ct);

        public ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default) =>
            inner.ConfirmGrantStoppedAsync(grantId, ct);

        public ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(WorkerId workerId, long? workerIncarnation = null, QuotaGrantState? state = null, CancellationToken ct = default) =>
            inner.ListWorkerGrantsAsync(workerId, workerIncarnation, state, ct);

        public ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default) =>
            inner.UpdatePolicyAsync(policy, ct);

        public ValueTask<ResourcePolicy?> GetPolicyAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default) =>
            inner.GetPolicyAsync(scopeKind, scopeId, resourceKind, ct);

        public ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(ResourceScopeKind? scopeKind = null, CancellationToken ct = default) =>
            inner.ListPoliciesAsync(scopeKind, ct);

        public ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default) =>
            inner.GetScopeSnapshotAsync(scopeKind, scopeId, resourceKind, ct);

        public ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default) =>
            inner.GetPolicyCatalogVersionAsync(ct);
    }

    private sealed class BumpCatalogDuringAcquireAuthority(
        IQuotaGrantAuthority inner,
        ResourcePolicy policyToApplyInFlight) : IQuotaGrantAuthority
    {
        private int _armed;

        public void ArmBumpOnNextAcquire() => Interlocked.Exchange(ref _armed, 1);

        public ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default) =>
            inner.TryAcquireGrantAsync(request, ct);

        public async ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(IReadOnlyList<QuotaGrantRequest> requests, CancellationToken ct = default)
        {
            if (Interlocked.Exchange(ref _armed, 0) == 1)
            {
                await inner.UpdatePolicyAsync(policyToApplyInFlight, ct).ConfigureAwait(false);
            }

            return await inner.TryAcquireBatchGrantsAsync(requests, ct).ConfigureAwait(false);
        }

        public ValueTask<long> ReleaseConcurrencyGrantAsync(string grantId, long quantity, CancellationToken ct = default) =>
            inner.ReleaseConcurrencyGrantAsync(grantId, quantity, ct);

        public ValueTask<int> FreezeWorkerGrantsAsync(WorkerId workerId, long workerIncarnation, CancellationToken ct = default) =>
            inner.FreezeWorkerGrantsAsync(workerId, workerIncarnation, ct);

        public ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default) =>
            inner.ConfirmGrantStoppedAsync(grantId, ct);

        public ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(WorkerId workerId, long? workerIncarnation = null, QuotaGrantState? state = null, CancellationToken ct = default) =>
            inner.ListWorkerGrantsAsync(workerId, workerIncarnation, state, ct);

        public ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default) =>
            inner.UpdatePolicyAsync(policy, ct);

        public ValueTask<ResourcePolicy?> GetPolicyAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default) =>
            inner.GetPolicyAsync(scopeKind, scopeId, resourceKind, ct);

        public ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(ResourceScopeKind? scopeKind = null, CancellationToken ct = default) =>
            inner.ListPoliciesAsync(scopeKind, ct);

        public ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind, CancellationToken ct = default) =>
            inner.GetScopeSnapshotAsync(scopeKind, scopeId, resourceKind, ct);

        public ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default) =>
            inner.GetPolicyCatalogVersionAsync(ct);
    }
}
