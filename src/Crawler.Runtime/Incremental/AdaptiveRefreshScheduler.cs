using Crawler.Abstractions.Incremental;

namespace Crawler.Runtime.Incremental;

/// <summary>
/// Layer 1 adaptive refresh interval calculator enforcing hard SLA ceilings so unchanged entities
/// back off smoothly without ever decaying to an infinite check interval (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public sealed class AdaptiveRefreshScheduler
{
    private const double EwmaAlpha = 0.25;

    /// <summary>
    /// Computes the next <see cref="RefreshScheduleRecord"/> after observing whether an entity changed
    /// at <paramref name="checkedAtUtc"/>, strictly clamping <see cref="RefreshScheduleRecord.CurrentInterval"/>
    /// to <c>[policy.MinRefreshInterval, policy.MaxRefreshInterval]</c>.
    /// </summary>
    public RefreshScheduleRecord ComputeNextSchedule(
        RefreshGroupPolicy policy,
        RefreshScheduleRecord? previous,
        string entityKey,
        bool changed,
        DateTimeOffset checkedAtUtc,
        string? newCursor = null,
        bool wasFullRescan = false)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);

        var nowUtc = checkedAtUtc.ToUniversalTime();
        var clampedMinTicks = policy.MinRefreshInterval.Ticks;
        var clampedMaxTicks = policy.MaxRefreshInterval.Ticks;

        TimeSpan nextInterval;
        int consecutiveUnchanged;
        double observedChangeRate;
        DateTimeOffset? lastChangedAtUtc;
        DateTimeOffset? lastFullRescanAtUtc;
        long nextVersion;

        if (previous is null)
        {
            nextInterval = ClampInterval(policy.BaseRefreshInterval, policy.MinRefreshInterval, policy.MaxRefreshInterval);
            consecutiveUnchanged = changed ? 0 : 1;
            observedChangeRate = changed ? 1.0 : 0.0;
            lastChangedAtUtc = changed ? nowUtc : null;
            lastFullRescanAtUtc = wasFullRescan ? nowUtc : null;
            nextVersion = 1L;
        }
        else
        {
            observedChangeRate = Math.Clamp(
                ((1.0 - EwmaAlpha) * previous.ObservedChangeRate) + (EwmaAlpha * (changed ? 1.0 : 0.0)),
                0.0,
                1.0);

            if (changed)
            {
                consecutiveUnchanged = 0;
                var reducedTicks = Math.Round(previous.CurrentInterval.Ticks * policy.ChangedResetFactor);
                var cappedTicks = Math.Min(reducedTicks, policy.BaseRefreshInterval.Ticks);
                var finalTicks = (long)Math.Clamp(cappedTicks, clampedMinTicks, clampedMaxTicks);
                nextInterval = TimeSpan.FromTicks(finalTicks);
                lastChangedAtUtc = nowUtc;
            }
            else
            {
                consecutiveUnchanged = previous.ConsecutiveUnchanged < int.MaxValue
                    ? previous.ConsecutiveUnchanged + 1
                    : int.MaxValue;

                // Multiply in double and clamp to MaxRefreshInterval.Ticks to guarantee zero overflow and a strict SLA ceiling.
                var backedOffTicks = Math.Min(
                    (double)clampedMaxTicks,
                    previous.CurrentInterval.Ticks * policy.UnchangedBackoffMultiplier);
                var finalTicks = (long)Math.Clamp(Math.Round(backedOffTicks), clampedMinTicks, clampedMaxTicks);
                nextInterval = TimeSpan.FromTicks(finalTicks);
                lastChangedAtUtc = previous.LastChangedAtUtc;
            }

            lastFullRescanAtUtc = wasFullRescan ? nowUtc : previous.LastFullRescanAtUtc;
            nextVersion = previous.Version + 1L;
        }

        var nextCheckAtUtc = nowUtc + nextInterval;

        // If a periodic full rescan is configured and falls earlier than the normal next check (while still respecting MinRefreshInterval),
        // schedule the entity no later than its full-rescan deadline.
        if (policy.FullRescanInterval.HasValue && lastFullRescanAtUtc.HasValue)
        {
            var fullRescanDueAt = lastFullRescanAtUtc.Value + policy.FullRescanInterval.Value;
            var earliestAllowed = nowUtc + policy.MinRefreshInterval;
            if (fullRescanDueAt < nextCheckAtUtc)
            {
                nextCheckAtUtc = fullRescanDueAt < earliestAllowed ? earliestAllowed : fullRescanDueAt;
            }
        }

        var cursorToStore = newCursor is not null ? newCursor : previous?.LastCursor;

        return new RefreshScheduleRecord(
            policy.TenantId,
            policy.GroupId,
            entityKey,
            lastCheckedAtUtc: nowUtc,
            lastChangedAtUtc: lastChangedAtUtc,
            consecutiveUnchanged: consecutiveUnchanged,
            observedChangeRate: observedChangeRate,
            currentInterval: nextInterval,
            nextCheckAtUtc: nextCheckAtUtc,
            lastCursor: cursorToStore,
            version: nextVersion,
            lastFullRescanAtUtc: lastFullRescanAtUtc);
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="policy"/> requires a periodic full rescan as of <paramref name="asOfUtc"/>.
    /// </summary>
    public bool IsFullRescanDue(
        RefreshGroupPolicy policy,
        RefreshScheduleRecord? schedule,
        DateTimeOffset asOfUtc)
    {
        ArgumentNullException.ThrowIfNull(policy);
        if (!policy.FullRescanInterval.HasValue)
        {
            return false;
        }

        if (schedule is null || !schedule.LastFullRescanAtUtc.HasValue)
        {
            return true;
        }

        return asOfUtc.ToUniversalTime() - schedule.LastFullRescanAtUtc.Value >= policy.FullRescanInterval.Value;
    }

    private static TimeSpan ClampInterval(TimeSpan value, TimeSpan min, TimeSpan max)
    {
        if (value < min)
        {
            return min;
        }

        return value > max ? max : value;
    }
}
