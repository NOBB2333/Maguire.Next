using System.Globalization;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Cronos;

namespace Crawler.Scheduling.Triggers;

/// <summary>
/// Configuration options for <see cref="CronosTriggerEngine"/> (TECHNICAL-SPEC.md §8.3, P17).
/// </summary>
public sealed class CronosTriggerEngineOptions
{
    /// <summary>Gets or sets the Coordinator identifier stamped on claimed trigger occurrences.</summary>
    public string CoordinatorId { get; init; } = "coordinator-local";

    /// <summary>
    /// Gets or sets the grace window within which a slightly delayed occurrence is still considered on-time
    /// rather than misfired under <see cref="MisfirePolicy.Skip"/> (default 60s).
    /// </summary>
    public TimeSpan MisfireGraceWindow { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets or sets the maximum number of due plans polled per sweep (default 100).</summary>
    public int DefaultMaxPlansPerPoll { get; init; } = 100;

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(CoordinatorId);
        if (MisfireGraceWindow < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MisfireGraceWindow), "MisfireGraceWindow cannot be negative.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DefaultMaxPlansPerPoll);
    }
}

/// <summary>
/// Built-in durable Trigger Engine using <see cref="Cronos"/> solely for Cron parsing and timezone/DST-aware
/// next-fire UTC calculation (zero Quartz, zero Hangfire, zero TickerQ per TECHNICAL-SPEC.md §8.3).
/// Enforces calendar date exclusions, <see cref="ScheduleKind"/>, <see cref="MisfirePolicy"/>,
/// <see cref="OverlapPolicy"/>, and zero-duplicate multi-Coordinator claiming via <see cref="ISchedulePlanStore"/> (P17).
/// </summary>
public sealed class CronosTriggerEngine : ITriggerEngine
{
    private const int MaxExcludedDateSkipIterations = 10_000;

    private readonly ISchedulePlanStore _planStore;
    private readonly CronosTriggerEngineOptions _options;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a <see cref="CronosTriggerEngine"/> backed by <paramref name="planStore"/>.
    /// </summary>
    public CronosTriggerEngine(
        ISchedulePlanStore planStore,
        CronosTriggerEngineOptions? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(planStore);
        _planStore = planStore;
        _options = options ?? new CronosTriggerEngineOptions();
        _options.Validate();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the backing authoritative schedule plan store.</summary>
    public ISchedulePlanStore PlanStore => _planStore;

    /// <summary>Gets the active engine options.</summary>
    public CronosTriggerEngineOptions Options => _options;

    /// <inheritdoc />
    public async ValueTask<SchedulePlan?> TryCreatePlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        var effective = PreparePlanForPersistence(plan);
        return await _planStore.TryCreatePlanAsync(effective, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<SchedulePlan> UpsertPlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        var effective = PreparePlanForPersistence(plan);
        return await _planStore.UpsertPlanAsync(effective, ct).ConfigureAwait(false);
    }

    private SchedulePlan PreparePlanForPersistence(SchedulePlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ValidatePlanSchedule(plan);

        var effective = plan;
        if (plan.ScheduleKind == ScheduleKind.OneShot && plan.OneShotAtUtc.HasValue)
        {
            effective = effective with { OneShotAtUtc = plan.OneShotAtUtc.Value.ToUniversalTime() };
        }

        if (effective.Enabled && !effective.NextFireUtc.HasValue && effective.ScheduleKind != ScheduleKind.EventDriven)
        {
            var anchor = _timeProvider.GetUtcNow();
            DateTimeOffset? computedNext;
            if (effective.ScheduleKind == ScheduleKind.OneShot)
            {
                if (!effective.OneShotAtUtc.HasValue)
                {
                    computedNext = null;
                }
                else
                {
                    var tz = ResolveTimeZone(effective.TimeZoneId);
                    var excludedSet = BuildExcludedDateSet(effective.ExcludedDates);
                    var oneShotUtc = effective.OneShotAtUtc.Value.ToUniversalTime();
                    computedNext = IsDateExcluded(oneShotUtc, tz, excludedSet) ? null : oneShotUtc;
                }
            }
            else
            {
                computedNext = ComputeNextFireUtc(effective, anchor);
            }

            effective = effective with { NextFireUtc = computedNext };
        }
        else if (effective.NextFireUtc.HasValue)
        {
            effective = effective with { NextFireUtc = effective.NextFireUtc.Value.ToUniversalTime() };
        }

        return effective;
    }

    /// <inheritdoc />
    public ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default) =>
        _planStore.GetPlanAsync(planId, ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<TriggerOccurrence>> TriggerDueAsync(DateTimeOffset nowUtc, CancellationToken ct = default) =>
        PollAndFireDuePlansAsync(_options.CoordinatorId, nowUtc, _options.DefaultMaxPlansPerPoll, ct);

    /// <summary>
    /// Polls due plans from <see cref="ISchedulePlanStore"/> as <paramref name="coordinatorId"/> and atomically
    /// claims unique occurrences and creates Runs (guaranteed zero duplicates across concurrent Coordinators).
    /// </summary>
    public async ValueTask<IReadOnlyList<TriggerOccurrence>> PollAndFireDuePlansAsync(
        string coordinatorId,
        DateTimeOffset? nowUtc = null,
        int? maxPlans = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(coordinatorId);
        var effectiveNow = nowUtc ?? _timeProvider.GetUtcNow();
        var effectiveMax = maxPlans ?? _options.DefaultMaxPlansPerPoll;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(effectiveMax);

        var duePlans = await _planStore.ListDuePlansAsync(effectiveNow, effectiveMax, ct).ConfigureAwait(false);
        if (duePlans.Count == 0)
        {
            return Array.Empty<TriggerOccurrence>();
        }

        var fired = new List<TriggerOccurrence>(duePlans.Count);
        for (var i = 0; i < duePlans.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            await ProcessDuePlanAsync(duePlans[i], coordinatorId.Trim(), effectiveNow, fired, ct).ConfigureAwait(false);
        }

        return Array.AsReadOnly(fired.ToArray());
    }

    /// <summary>
    /// Explicitly triggers an <see cref="ScheduleKind.EventDriven"/> (or any enabled) plan at <paramref name="eventTimestampUtc"/>
    /// with full atomic occurrence deduplication and <see cref="OverlapPolicy"/> enforcement.
    /// </summary>
    public async ValueTask<TriggerClaimResult> TriggerEventAsync(
        PlanId planId,
        DateTimeOffset eventTimestampUtc,
        string? coordinatorId = null,
        CancellationToken ct = default)
    {
        var plan = await _planStore.GetPlanAsync(planId, ct).ConfigureAwait(false);
        if (plan is null || !plan.Enabled)
        {
            return new TriggerClaimResult(TriggerClaimStatus.PlanDisabledOrMissing, null, null);
        }

        var claim = new TriggerOccurrenceClaim(
            PlanId: plan.PlanId,
            ScheduledFireUtc: eventTimestampUtc,
            ClaimedAtUtc: _timeProvider.GetUtcNow(),
            CoordinatorId: string.IsNullOrWhiteSpace(coordinatorId) ? _options.CoordinatorId : coordinatorId.Trim(),
            ScheduleRevision: plan.Revision,
            NextFireUtc: plan.NextFireUtc,
            ProposedRunId: null,
            DisableAfterClaim: plan.ScheduleKind == ScheduleKind.OneShot,
            PreserveNextFireUtc: true);

        return await _planStore.TryClaimOccurrenceAndCreateRunAsync(claim, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public DateTimeOffset? ComputeNextFireUtc(SchedulePlan plan, DateTimeOffset afterUtc)
    {
        ArgumentNullException.ThrowIfNull(plan);

        var tz = ResolveTimeZone(plan.TimeZoneId);
        var excludedSet = BuildExcludedDateSet(plan.ExcludedDates);

        switch (plan.ScheduleKind)
        {
            case ScheduleKind.EventDriven:
                return null;

            case ScheduleKind.OneShot:
            {
                if (!plan.OneShotAtUtc.HasValue || plan.OneShotAtUtc.Value <= afterUtc)
                {
                    return null;
                }

                return IsDateExcluded(plan.OneShotAtUtc.Value, tz, excludedSet)
                    ? null
                    : plan.OneShotAtUtc.Value.ToUniversalTime();
            }

            case ScheduleKind.FixedInterval:
            {
                if (!plan.Interval.HasValue || plan.Interval.Value <= TimeSpan.Zero)
                {
                    throw new ArgumentException("FixedInterval schedule requires a positive Interval.", nameof(plan));
                }

                var candidate = afterUtc.ToUniversalTime().Add(plan.Interval.Value);
                if (excludedSet is null)
                {
                    return candidate;
                }

                for (var iter = 0; iter < MaxExcludedDateSkipIterations; iter++)
                {
                    if (!IsDateExcluded(candidate, tz, excludedSet))
                    {
                        return candidate;
                    }

                    candidate = candidate.Add(plan.Interval.Value);
                }

                return null;
            }

            case ScheduleKind.Cron:
            default:
            {
                var cron = ParseCronExpression(plan.CronExpression);
                var cursor = afterUtc.ToUniversalTime();

                for (var iter = 0; iter < MaxExcludedDateSkipIterations; iter++)
                {
                    var next = cron.GetNextOccurrence(cursor, tz, inclusive: false);
                    if (!next.HasValue)
                    {
                        return null;
                    }

                    var utcNext = next.Value.ToUniversalTime();
                    if (!IsDateExcluded(utcNext, tz, excludedSet))
                    {
                        return utcNext;
                    }

                    cursor = utcNext;
                }

                return null;
            }
        }
    }

    private async ValueTask ProcessDuePlanAsync(
        SchedulePlan plan,
        string coordinatorId,
        DateTimeOffset nowUtc,
        List<TriggerOccurrence> firedOutput,
        CancellationToken ct)
    {
        if (!plan.Enabled || !plan.NextFireUtc.HasValue || plan.NextFireUtc.Value > nowUtc)
        {
            return;
        }

        // Gather all due occurrence timestamps up to nowUtc.
        var dueOccurrences = CollectDueOccurrences(plan, plan.NextFireUtc.Value, nowUtc, out var futureNextFireUtc);
        if (dueOccurrences.Count == 0)
        {
            if (futureNextFireUtc != plan.NextFireUtc)
            {
                _ = await _planStore.TryAdvanceSkippedScheduleAsync(
                    plan.PlanId,
                    plan.Revision,
                    plan.NextFireUtc.Value,
                    futureNextFireUtc,
                    disablePlan: plan.ScheduleKind == ScheduleKind.OneShot,
                    ct).ConfigureAwait(false);
            }

            return;
        }

        var selectedToFire = SelectOccurrencesForMisfirePolicy(plan, dueOccurrences, nowUtc);
        if (selectedToFire.Count == 0)
        {
            // MisfirePolicy.Skip with all due occurrences older than grace window: CAS-advance next_fire_utc without creating a Run (WP03-04).
            _ = await _planStore.TryAdvanceSkippedScheduleAsync(
                plan.PlanId,
                plan.Revision,
                plan.NextFireUtc.Value,
                futureNextFireUtc,
                disablePlan: plan.ScheduleKind == ScheduleKind.OneShot,
                ct).ConfigureAwait(false);

            return;
        }

        var disableAfterFinal = plan.ScheduleKind == ScheduleKind.OneShot;
        for (var i = 0; i < selectedToFire.Count; i++)
        {
            var isLast = i == selectedToFire.Count - 1;
            var scheduledFireUtc = selectedToFire[i];
            var nextFireAfterClaim = isLast ? futureNextFireUtc : selectedToFire[i + 1];

            var claim = new TriggerOccurrenceClaim(
                PlanId: plan.PlanId,
                ScheduledFireUtc: scheduledFireUtc,
                ClaimedAtUtc: nowUtc,
                CoordinatorId: coordinatorId,
                ScheduleRevision: plan.Revision,
                NextFireUtc: nextFireAfterClaim,
                ProposedRunId: null,
                DisableAfterClaim: isLast && disableAfterFinal);

            var result = await _planStore.TryClaimOccurrenceAndCreateRunAsync(claim, ct).ConfigureAwait(false);
            if (result.Status == TriggerClaimStatus.Claimed && result.Occurrence is not null)
            {
                firedOutput.Add(result.Occurrence);
            }
            else if (result.Status is TriggerClaimStatus.DeferredOverlapQueued or
                     TriggerClaimStatus.PlanDisabledOrMissing)
            {
                break;
            }
            else if (result.Status == TriggerClaimStatus.DuplicateOccurrence)
            {
                // Another Coordinator already claimed this occurrence; stop competing on this plan in this pass.
                break;
            }
        }
    }

    private List<DateTimeOffset> CollectDueOccurrences(
        SchedulePlan plan,
        DateTimeOffset firstDueUtc,
        DateTimeOffset nowUtc,
        out DateTimeOffset? futureNextFireUtc)
    {
        var firstUtc = firstDueUtc.ToUniversalTime();
        var now = nowUtc.ToUniversalTime();

        if (plan.ScheduleKind == ScheduleKind.OneShot || plan.ScheduleKind == ScheduleKind.EventDriven)
        {
            futureNextFireUtc = null;
            return [firstUtc];
        }

        var windowCapacity = Math.Max(2, plan.MaxCatchUpCount);
        var tz = ResolveTimeZone(plan.TimeZoneId);
        var excludedSet = BuildExcludedDateSet(plan.ExcludedDates);

        if (plan.ScheduleKind == ScheduleKind.FixedInterval)
        {
            return CollectFixedIntervalDueOccurrences(plan, firstUtc, now, windowCapacity, tz, excludedSet, out futureNextFireUtc);
        }

        return CollectCronDueOccurrences(plan, firstUtc, now, windowCapacity, tz, excludedSet, out futureNextFireUtc);
    }

    private static List<DateTimeOffset> CollectFixedIntervalDueOccurrences(
        SchedulePlan plan,
        DateTimeOffset firstUtc,
        DateTimeOffset nowUtc,
        int windowCapacity,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excludedSet,
        out DateTimeOffset? futureNextFireUtc)
    {
        if (!plan.Interval.HasValue || plan.Interval.Value <= TimeSpan.Zero)
        {
            throw new ArgumentException("FixedInterval schedule requires a positive Interval.", nameof(plan));
        }

        var intervalTicks = plan.Interval.Value.Ticks;
        var elapsedTicks = Math.Max(0L, nowUtc.UtcTicks - firstUtc.UtcTicks);
        var totalSteps = elapsedTicks / intervalTicks;

        // Compute the trailing due window in O(1) arithmetic without truncating at 1,024 missed ticks (WP03-10).
        if (excludedSet is null)
        {
            var startStep = Math.Max(0L, totalSteps - windowCapacity + 1);
            var count = (int)(totalSteps - startStep + 1);
            var list = new List<DateTimeOffset>(count);
            for (var step = startStep; step <= totalSteps; step++)
            {
                var ticks = checked(firstUtc.UtcTicks + (step * intervalTicks));
                list.Add(new DateTimeOffset(ticks, TimeSpan.Zero));
            }

            var nextStep = totalSteps + 1;
            var maxDelta = DateTimeOffset.MaxValue.UtcTicks - firstUtc.UtcTicks;
            futureNextFireUtc = nextStep <= maxDelta / intervalTicks
                ? new DateTimeOffset(firstUtc.UtcTicks + (nextStep * intervalTicks), TimeSpan.Zero)
                : null;
            return list;
        }

        // With excluded dates: walk backward from totalSteps to collect the latest non-excluded due occurrences.
        var trailing = new List<DateTimeOffset>(windowCapacity);
        var backScanLimit = Math.Max(windowCapacity, MaxExcludedDateSkipIterations);
        var scanned = 0;
        for (var step = totalSteps; step >= 0 && trailing.Count < windowCapacity && scanned < backScanLimit; step--, scanned++)
        {
            var candidate = new DateTimeOffset(checked(firstUtc.UtcTicks + (step * intervalTicks)), TimeSpan.Zero);
            if (!IsDateExcluded(candidate, tz, excludedSet))
            {
                trailing.Add(candidate);
            }
        }

        trailing.Reverse();

        futureNextFireUtc = null;
        var futureStep = totalSteps + 1;
        var maxFutureDelta = DateTimeOffset.MaxValue.UtcTicks - firstUtc.UtcTicks;
        for (var iter = 0; iter < MaxExcludedDateSkipIterations; iter++, futureStep++)
        {
            if (futureStep > maxFutureDelta / intervalTicks)
            {
                break;
            }

            var candidate = new DateTimeOffset(firstUtc.UtcTicks + (futureStep * intervalTicks), TimeSpan.Zero);
            if (!IsDateExcluded(candidate, tz, excludedSet))
            {
                futureNextFireUtc = candidate;
                break;
            }
        }

        return trailing;
    }

    private static List<DateTimeOffset> CollectCronDueOccurrences(
        SchedulePlan plan,
        DateTimeOffset firstUtc,
        DateTimeOffset nowUtc,
        int windowCapacity,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excludedSet,
        out DateTimeOffset? futureNextFireUtc)
    {
        // Iterate all the way up to nowUtc keeping a bounded sliding window of the latest occurrences (WP03-10).
        var cron = ParseCronExpression(plan.CronExpression);
        var ring = new Queue<DateTimeOffset>(windowCapacity);
        if (!IsDateExcluded(firstUtc, tz, excludedSet))
        {
            ring.Enqueue(firstUtc);
        }

        var cursor = firstUtc;
        futureNextFireUtc = null;

        while (true)
        {
            var next = cron.GetNextOccurrence(cursor, tz, inclusive: false);
            if (!next.HasValue)
            {
                break;
            }

            var nextUtc = next.Value.ToUniversalTime();
            if (nextUtc > nowUtc)
            {
                if (!IsDateExcluded(nextUtc, tz, excludedSet))
                {
                    futureNextFireUtc = nextUtc;
                    break;
                }

                // Skip excluded future dates until the first valid future instant.
                var futureCursor = nextUtc;
                for (var iter = 0; iter < MaxExcludedDateSkipIterations; iter++)
                {
                    var candidate = cron.GetNextOccurrence(futureCursor, tz, inclusive: false);
                    if (!candidate.HasValue)
                    {
                        break;
                    }

                    var candidateUtc = candidate.Value.ToUniversalTime();
                    if (!IsDateExcluded(candidateUtc, tz, excludedSet))
                    {
                        futureNextFireUtc = candidateUtc;
                        break;
                    }

                    futureCursor = candidateUtc;
                }

                break;
            }

            if (!IsDateExcluded(nextUtc, tz, excludedSet))
            {
                if (ring.Count == windowCapacity)
                {
                    ring.Dequeue();
                }

                ring.Enqueue(nextUtc);
            }

            cursor = nextUtc;
        }

        var result = new List<DateTimeOffset>(ring.Count);
        while (ring.Count > 0)
        {
            result.Add(ring.Dequeue());
        }

        return result;
    }

    private List<DateTimeOffset> SelectOccurrencesForMisfirePolicy(
        SchedulePlan plan,
        List<DateTimeOffset> dueOccurrences,
        DateTimeOffset nowUtc)
    {
        if (dueOccurrences.Count == 1)
        {
            var single = dueOccurrences[0];
            if (plan.MisfirePolicy == MisfirePolicy.Skip &&
                (nowUtc - single) > _options.MisfireGraceWindow)
            {
                return [];
            }

            return dueOccurrences;
        }

        switch (plan.MisfirePolicy)
        {
            case MisfirePolicy.Skip:
            {
                var latest = dueOccurrences[^1];
                return (nowUtc - latest) <= _options.MisfireGraceWindow
                    ? [latest]
                    : [];
            }

            case MisfirePolicy.Coalesce:
                return [dueOccurrences[^1]];

            case MisfirePolicy.CatchUpBounded:
            {
                var maxCount = Math.Max(1, plan.MaxCatchUpCount);
                if (dueOccurrences.Count <= maxCount)
                {
                    return dueOccurrences;
                }

                var startIdx = dueOccurrences.Count - maxCount;
                return dueOccurrences.GetRange(startIdx, maxCount);
            }

            default:
                return [dueOccurrences[^1]];
        }
    }

    private static void ValidatePlanSchedule(SchedulePlan plan)
    {
        if (!plan.PlanId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(plan));
        }

        if (!plan.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(plan));
        }

        if (!plan.SpiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be initialized.", nameof(plan));
        }

        _ = ResolveTimeZone(plan.TimeZoneId);

        switch (plan.ScheduleKind)
        {
            case ScheduleKind.Cron:
                _ = ParseCronExpression(plan.CronExpression);
                break;

            case ScheduleKind.FixedInterval:
                if (!plan.Interval.HasValue || plan.Interval.Value <= TimeSpan.Zero)
                {
                    throw new ArgumentException("FixedInterval schedule requires a positive Interval.", nameof(plan));
                }

                break;

            case ScheduleKind.OneShot:
                if (!plan.OneShotAtUtc.HasValue && !plan.NextFireUtc.HasValue)
                {
                    throw new ArgumentException("OneShot schedule requires OneShotAtUtc or NextFireUtc.", nameof(plan));
                }

                break;

            case ScheduleKind.EventDriven:
                break;
        }
    }

    private static CronExpression ParseCronExpression(string? expression)
    {
        if (string.IsNullOrWhiteSpace(expression))
        {
            throw new ArgumentException("Cron schedule requires a non-empty CronExpression.", nameof(expression));
        }

        var trimmed = expression.Trim();
        var fieldCount = trimmed.Split(' ', StringSplitOptions.RemoveEmptyEntries).Length;
        var format = fieldCount == 6 ? CronFormat.IncludeSeconds : CronFormat.Standard;
        return CronExpression.Parse(trimmed, format);
    }

    private static TimeZoneInfo ResolveTimeZone(string timeZoneId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(timeZoneId);
        var trimmed = timeZoneId.Trim();
        if (string.Equals(trimmed, "UTC", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(trimmed, "Etc/UTC", StringComparison.OrdinalIgnoreCase))
        {
            return TimeZoneInfo.Utc;
        }

        try
        {
            return TimeZoneInfo.FindSystemTimeZoneById(trimmed);
        }
        catch (TimeZoneNotFoundException)
        {
            if (TimeZoneInfo.TryConvertIanaIdToWindowsId(trimmed, out var windowsId))
            {
                return TimeZoneInfo.FindSystemTimeZoneById(windowsId);
            }

            if (TimeZoneInfo.TryConvertWindowsIdToIanaId(trimmed, out var ianaId))
            {
                return TimeZoneInfo.FindSystemTimeZoneById(ianaId);
            }

            throw new TimeZoneNotFoundException(
                string.Create(CultureInfo.InvariantCulture, $"Unknown timezone identifier '{trimmed}'."));
        }
    }

    private static HashSet<DateOnly>? BuildExcludedDateSet(IReadOnlyList<DateOnly>? excludedDates)
    {
        if (excludedDates is null || excludedDates.Count == 0)
        {
            return null;
        }

        var set = new HashSet<DateOnly>(excludedDates.Count);
        for (var i = 0; i < excludedDates.Count; i++)
        {
            set.Add(excludedDates[i]);
        }

        return set;
    }

    private static bool IsDateExcluded(DateTimeOffset utcInstant, TimeZoneInfo tz, HashSet<DateOnly>? excludedSet)
    {
        if (excludedSet is null)
        {
            return false;
        }

        var local = TimeZoneInfo.ConvertTime(utcInstant, tz);
        return excludedSet.Contains(DateOnly.FromDateTime(local.DateTime));
    }
}
