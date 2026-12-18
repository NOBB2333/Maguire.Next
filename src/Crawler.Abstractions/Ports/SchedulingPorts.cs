using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Bounded L1 ready queue transferring compact <see cref="TaskDescriptor"/> values without full-copy or unbounded buffering
/// (TECHNICAL-SPEC.md §7.5, §8.2, P01).
/// </summary>
public interface IReadyQueue
{
    /// <summary>Gets the hard bounded descriptor capacity.</summary>
    int Capacity { get; }

    /// <summary>Gets the approximate current queued descriptor count.</summary>
    int Count { get; }

    /// <summary>Enqueues a descriptor, applying backpressure asynchronously when full.</summary>
    ValueTask EnqueueAsync(TaskDescriptor descriptor, CancellationToken ct = default);

    /// <summary>Attempts to enqueue a descriptor without blocking.</summary>
    bool TryEnqueue(in TaskDescriptor descriptor);

    /// <summary>Dequeues the next descriptor asynchronously.</summary>
    ValueTask<TaskDescriptor> DequeueAsync(CancellationToken ct = default);

    /// <summary>Attempts to dequeue a descriptor without blocking.</summary>
    bool TryDequeue(out TaskDescriptor descriptor);
}

/// <summary>
/// Fair, cost-aware task scheduler contract (DRR + priority aging + cross-cutting source constraints per §8.2, §8.4).
/// </summary>
public interface IScheduler
{
    /// <summary>Schedules a compact task descriptor into its fair queue.</summary>
    ValueTask ScheduleAsync(TaskDescriptor descriptor, long estimatedCost = 1, CancellationToken ct = default);

    /// <summary>Selects and dequeues the next eligible task descriptor respecting fairness and resource eligibility.</summary>
    ValueTask<TaskDescriptor?> TryDequeueNextAsync(CancellationToken ct = default);

    /// <summary>Adjusts runtime priority metadata for a scheduled route without scanning cold backlogs.</summary>
    ValueTask UpdatePriorityAsync(int routeKey, PriorityClass priorityClass, CancellationToken ct = default);
}

/// <summary>
/// Catch-up behavior when scheduled plan occurrences were missed during downtime (TECHNICAL-SPEC.md §8.3).
/// </summary>
public enum MisfirePolicy
{
    /// <summary>Skip missed occurrences and wait for the next future occurrence.</summary>
    Skip = 0,

    /// <summary>Coalesce all missed occurrences into a single immediate trigger.</summary>
    Coalesce = 1,

    /// <summary>Replay up to <see cref="SchedulePlan.MaxCatchUpCount"/> missed occurrences.</summary>
    CatchUpBounded = 2,
}

/// <summary>
/// Overlap policy when a scheduled occurrence fires while a prior Run for the same plan is still active (TECHNICAL-SPEC.md §8.3).
/// </summary>
public enum OverlapPolicy
{
    /// <summary>Allow concurrent overlapping Runs.</summary>
    Allow = 0,

    /// <summary>Queue the new occurrence until the active Run finishes.</summary>
    Queue = 1,

    /// <summary>Skip firing when an active Run already exists.</summary>
    Forbid = 2,

    /// <summary>Cancel the previous Run and start the newly triggered Run.</summary>
    Replace = 3,
}

/// <summary>
/// Durable recurring or one-shot schedule plan definition managed by the built-in Trigger Engine (no Quartz/Hangfire per §8.3).
/// </summary>
public sealed record SchedulePlan(
    PlanId PlanId,
    TenantId TenantId,
    SpiderId SpiderId,
    string? CronExpression,
    TimeSpan? Interval,
    string TimeZoneId,
    bool Enabled,
    MisfirePolicy MisfirePolicy,
    OverlapPolicy OverlapPolicy,
    int MaxCatchUpCount,
    PolicyRevision Revision);

/// <summary>
/// Durable idempotent record of a single fired trigger occurrence preventing duplicate scheduled Runs (P17).
/// </summary>
public sealed record TriggerOccurrence(
    PlanId PlanId,
    long OccurrenceSequence,
    DateTimeOffset ScheduledAtUtc,
    DateTimeOffset FiredAtUtc,
    RunId? CreatedRunId);

/// <summary>
/// Built-in durable Trigger Engine contract replacing external job schedulers (TECHNICAL-SPEC.md §8.3–§8.4).
/// </summary>
public interface ITriggerEngine
{
    /// <summary>Creates or updates a durable schedule plan with revision fencing.</summary>
    ValueTask<SchedulePlan> UpsertPlanAsync(SchedulePlan plan, CancellationToken ct = default);

    /// <summary>Retrieves a schedule plan by identifier, or <see langword="null"/> if not found.</summary>
    ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default);

    /// <summary>Evaluates due plans as of <paramref name="nowUtc"/> and atomically creates idempotent trigger occurrences.</summary>
    ValueTask<IReadOnlyList<TriggerOccurrence>> TriggerDueAsync(DateTimeOffset nowUtc, CancellationToken ct = default);

    /// <summary>Computes the next UTC fire timestamp after <paramref name="afterUtc"/> honoring DST and timezone rules.</summary>
    DateTimeOffset? ComputeNextFireUtc(SchedulePlan plan, DateTimeOffset afterUtc);
}
