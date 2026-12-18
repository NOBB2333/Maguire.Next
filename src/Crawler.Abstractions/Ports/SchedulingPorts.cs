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
/// Schedule cadence kind supported by the built-in Trigger Engine (TECHNICAL-SPEC.md §8.3).
/// </summary>
public enum ScheduleKind
{
    /// <summary>Recurring Cron schedule evaluated via Cronos in the plan's timezone.</summary>
    Cron = 0,

    /// <summary>Fixed recurring interval between occurrences.</summary>
    FixedInterval = 1,

    /// <summary>Single scheduled execution at a specific UTC instant.</summary>
    OneShot = 2,

    /// <summary>Triggered explicitly by external events rather than wall-clock polling.</summary>
    EventDriven = 3,
}

/// <summary>
/// Durable recurring, one-shot, or event-driven schedule plan definition managed by the built-in Trigger Engine
/// (no Quartz/Hangfire per §8.3).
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
    PolicyRevision Revision,
    ScheduleKind ScheduleKind = ScheduleKind.Cron,
    SolutionId? SolutionId = null,
    string? SpiderVersionHash = null,
    string? PackageId = null,
    string? PackageVersion = null,
    DateTimeOffset? NextFireUtc = null,
    DateTimeOffset? LastFireUtc = null,
    RunId? ActiveRunId = null,
    IReadOnlyList<DateOnly>? ExcludedDates = null,
    DateTimeOffset? OneShotAtUtc = null,
    string? EntryOperationName = null,
    string? EntryInputJson = null);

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
/// Authoritative outcome of claiming a single scheduled trigger occurrence and creating its Run (TECHNICAL-SPEC.md §8.3, P17).
/// </summary>
public enum TriggerClaimStatus
{
    /// <summary>Occurrence uniquely claimed and a new Run was created inside the same ACID transaction.</summary>
    Claimed = 0,

    /// <summary>Occurrence was already claimed by another coordinator replica (zero duplicates).</summary>
    DuplicateOccurrence = 1,

    /// <summary>Plan does not exist, is disabled, or has advanced past the claim's schedule revision.</summary>
    PlanDisabledOrMissing = 2,

    /// <summary>Occurrence was recorded and skipped because <see cref="OverlapPolicy.Forbid"/> detected an active Run.</summary>
    SkippedOverlapForbidden = 3,

    /// <summary>Occurrence was deferred without firing because <see cref="OverlapPolicy.Queue"/> detected an active Run.</summary>
    DeferredOverlapQueued = 4,
}

/// <summary>
/// Atomic occurrence-claim and Run-creation request submitted by a Coordinator to <see cref="ISchedulePlanStore"/>.
/// </summary>
public sealed record TriggerOccurrenceClaim(
    PlanId PlanId,
    DateTimeOffset ScheduledFireUtc,
    DateTimeOffset ClaimedAtUtc,
    string CoordinatorId,
    PolicyRevision ScheduleRevision,
    DateTimeOffset? NextFireUtc,
    RunId? ProposedRunId = null,
    bool DisableAfterClaim = false,
    bool PreserveNextFireUtc = false);

/// <summary>
/// Result of attempting to atomically claim a trigger occurrence and launch a Run.
/// </summary>
public sealed record TriggerClaimResult(
    TriggerClaimStatus Status,
    TriggerOccurrence? Occurrence,
    RunRecord? CreatedRun,
    RunId? ReplacedRunId = null);

/// <summary>
/// Authoritative durable store for schedule plans and unique trigger occurrences guaranteeing zero duplicate fires
/// across multiple concurrent Coordinators (TECHNICAL-SPEC.md §8.3, P17).
/// </summary>
public interface ISchedulePlanStore
{
    /// <summary>
    /// Atomically creates a brand-new durable schedule plan using insert-only semantics (WP09-02).
    /// Returns the created <see cref="SchedulePlan"/> on success, or <see langword="null"/> if a plan with
    /// <see cref="SchedulePlan.PlanId"/> already exists under ANY tenant (preventing cross-tenant hijack).
    /// </summary>
    ValueTask<SchedulePlan?> TryCreatePlanAsync(SchedulePlan plan, CancellationToken ct = default);

    /// <summary>Creates or updates a durable schedule plan enforcing tenant immutability and monotonic <see cref="PolicyRevision"/> fencing.</summary>
    ValueTask<SchedulePlan> UpsertPlanAsync(SchedulePlan plan, CancellationToken ct = default);

    /// <summary>Retrieves a durable schedule plan by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default);

    /// <summary>Lists durable schedule plans, optionally filtered by <paramref name="tenantId"/>.</summary>
    ValueTask<IReadOnlyList<SchedulePlan>> ListPlansAsync(TenantId? tenantId = null, CancellationToken ct = default);

    /// <summary>Lists enabled plans whose <see cref="SchedulePlan.NextFireUtc"/> is at or before <paramref name="utcNow"/>.</summary>
    ValueTask<IReadOnlyList<SchedulePlan>> ListDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically verifies plan state and <see cref="OverlapPolicy"/>, inserts the unique
    /// <c>(plan_id, scheduled_fire_utc)</c> occurrence, creates the <c>runtime.run</c> row (when firing),
    /// and advances <c>next_fire_utc</c> inside a single ACID transaction.
    /// </summary>
    ValueTask<TriggerClaimResult> TryClaimOccurrenceAndCreateRunAsync(
        TriggerOccurrenceClaim claim,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically advances <c>next_fire_utc</c> when <see cref="MisfirePolicy.Skip"/> skips expired occurrences,
    /// succeeding ONLY if the persisted plan still matches <paramref name="expectedRevision"/> and
    /// <paramref name="expectedNextFireUtc"/> (CAS guard preventing lost updates across concurrent Coordinators).
    /// </summary>
    ValueTask<bool> TryAdvanceSkippedScheduleAsync(
        PlanId planId,
        PolicyRevision expectedRevision,
        DateTimeOffset expectedNextFireUtc,
        DateTimeOffset? newNextFireUtc,
        bool disablePlan = false,
        CancellationToken ct = default);
}

/// <summary>
/// O(1) lazy cancellation handle returned when scheduling an entry into an <see cref="IDelayQueue"/>.
/// </summary>
public readonly record struct DelayCancelToken(long EntryId)
{
    /// <summary>Gets a value indicating whether this token refers to a scheduled entry.</summary>
    public bool IsValid => EntryId > 0;
}

/// <summary>
/// Compact delayed scheduling entry storing a <see cref="TaskDescriptor"/> and its monotonic due timestamp.
/// </summary>
public readonly record struct DelayEntry(
    long EntryId,
    TaskDescriptor Descriptor,
    long DueTimestamp,
    long WallClockDueUtcTicks);

/// <summary>
/// Near-term monotonic delay queue contract backed by a hierarchical timing wheel and exact-deadline heap
/// without per-task <see cref="System.Threading.Timer"/> or <see cref="Task.Delay(TimeSpan)"/> allocations
/// (TECHNICAL-SPEC.md §8.3–§8.4, P17).
/// </summary>
public interface IDelayQueue
{
    /// <summary>Gets the count of currently scheduled (non-cancelled, non-expired) entries.</summary>
    int Count { get; }

    /// <summary>
    /// Schedules <paramref name="descriptor"/> to become due after <paramref name="delay"/> on the monotonic clock
    /// (with optional durable wall-clock due ticks for pre-execution verification).
    /// </summary>
    DelayCancelToken Schedule(in TaskDescriptor descriptor, TimeSpan delay, long wallClockDueUtcTicks = 0);

    /// <summary>
    /// Schedules <paramref name="descriptor"/> for an exact monotonic <paramref name="dueTimestamp"/>.
    /// </summary>
    DelayCancelToken ScheduleAtTimestamp(in TaskDescriptor descriptor, long dueTimestamp, long wallClockDueUtcTicks = 0);

    /// <summary>
    /// Lazily cancels a previously scheduled entry in O(1) time.
    /// </summary>
    bool Cancel(DelayCancelToken token);

    /// <summary>
    /// Advances the delay queue to <paramref name="nowTimestamp"/> and appends up to <paramref name="maxCount"/>
    /// newly expired entries to <paramref name="expiredOutput"/>.
    /// </summary>
    int Advance(long nowTimestamp, ICollection<DelayEntry> expiredOutput, int maxCount = int.MaxValue);
}

/// <summary>
/// Built-in durable Trigger Engine contract replacing external job schedulers (TECHNICAL-SPEC.md §8.3–§8.4).
/// </summary>
public interface ITriggerEngine
{
    /// <summary>
    /// Validates, computes initial next fire time, and atomically inserts a new durable schedule plan.
    /// Returns <see langword="null"/> if <see cref="SchedulePlan.PlanId"/> already exists under ANY tenant (WP09-02).
    /// </summary>
    ValueTask<SchedulePlan?> TryCreatePlanAsync(SchedulePlan plan, CancellationToken ct = default);

    /// <summary>Creates or updates a durable schedule plan with revision fencing and tenant immutability.</summary>
    ValueTask<SchedulePlan> UpsertPlanAsync(SchedulePlan plan, CancellationToken ct = default);

    /// <summary>Retrieves a schedule plan by identifier, or <see langword="null"/> if not found.</summary>
    ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default);

    /// <summary>Evaluates due plans as of <paramref name="nowUtc"/> and atomically creates idempotent trigger occurrences.</summary>
    ValueTask<IReadOnlyList<TriggerOccurrence>> TriggerDueAsync(DateTimeOffset nowUtc, CancellationToken ct = default);

    /// <summary>Computes the next UTC fire timestamp after <paramref name="afterUtc"/> honoring DST and timezone rules.</summary>
    DateTimeOffset? ComputeNextFireUtc(SchedulePlan plan, DateTimeOffset afterUtc);
}
