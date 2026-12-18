using System.Globalization;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Scheduling.Triggers;

/// <summary>
/// Thread-safe in-process authoritative <see cref="ISchedulePlanStore"/> matching the exact revision-fencing,
/// unique <c>(plan_id, scheduled_fire_utc)</c> occurrence, and <see cref="OverlapPolicy"/> semantics of
/// PostgreSQL and SQLite for unit tests and embedded deployments (TECHNICAL-SPEC.md §8.3, P17).
/// </summary>
public sealed class InMemorySchedulePlanStore : ISchedulePlanStore
{
    private readonly Lock _lock = new();
    private readonly Dictionary<PlanId, SchedulePlan> _plans = [];
    private readonly HashSet<(PlanId PlanId, long ScheduledFireUtcTicks)> _occurrences = [];
    private readonly Dictionary<PlanId, long> _occurrenceSeqByPlan = [];
    private readonly Dictionary<RunId, RunRecord> _runs = [];
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new <see cref="InMemorySchedulePlanStore"/>.</summary>
    public InMemorySchedulePlanStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Retrieves a Run created by this store, or <see langword="null"/> if unknown.</summary>
    public RunRecord? GetRun(RunId runId)
    {
        lock (_lock)
        {
            return _runs.TryGetValue(runId, out var run) ? run : null;
        }
    }

    /// <summary>Lists all Runs created by this store.</summary>
    public IReadOnlyList<RunRecord> ListRuns()
    {
        lock (_lock)
        {
            return Array.AsReadOnly([.. _runs.Values]);
        }
    }

    /// <summary>
    /// Updates the state of a Run created by this store (e.g., marking it <see cref="RunState.Succeeded"/>
    /// to verify <see cref="OverlapPolicy.Queue"/> / <see cref="OverlapPolicy.Forbid"/> convergence).
    /// </summary>
    public RunRecord UpdateRunState(RunId runId, RunState newState)
    {
        lock (_lock)
        {
            if (!_runs.TryGetValue(runId, out var existing))
            {
                throw new InvalidOperationException($"Run '{runId}' does not exist in InMemorySchedulePlanStore.");
            }

            var updated = existing with
            {
                State = newState,
                Revision = existing.Revision.Next(),
                CompletedAtUtc = RunStateMachine.IsTerminal(newState) ? _timeProvider.GetUtcNow() : existing.CompletedAtUtc,
            };
            _runs[runId] = updated;
            return updated;
        }
    }

    /// <inheritdoc />
    public ValueTask<SchedulePlan?> TryCreatePlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ct.ThrowIfCancellationRequested();
        ValidatePlan(plan);

        lock (_lock)
        {
            if (!_plans.TryAdd(plan.PlanId, plan))
            {
                return ValueTask.FromResult<SchedulePlan?>(null);
            }

            return ValueTask.FromResult<SchedulePlan?>(plan);
        }
    }

    /// <inheritdoc />
    public ValueTask<SchedulePlan> UpsertPlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ct.ThrowIfCancellationRequested();
        ValidatePlan(plan);

        lock (_lock)
        {
            if (_plans.TryGetValue(plan.PlanId, out var existing))
            {
                if (existing.TenantId != plan.TenantId)
                {
                    throw new UnauthorizedAccessException(
                        $"SchedulePlan '{plan.PlanId.Value}' belongs to a different tenant and cannot be reassigned.");
                }

                if (plan.Revision.Value < existing.Revision.Value)
                {
                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"Stale SchedulePlan revision {plan.Revision.Value} rejected for plan '{plan.PlanId.Value}'; active revision is {existing.Revision.Value}."));
                }

                var merged = plan with
                {
                    ActiveRunId = plan.ActiveRunId is { IsValid: true } explicitRun ? explicitRun : existing.ActiveRunId,
                };
                _plans[plan.PlanId] = merged;
                return ValueTask.FromResult(merged);
            }

            _plans[plan.PlanId] = plan;
            return ValueTask.FromResult(plan);
        }
    }

    /// <inheritdoc />
    public ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default)
    {
        if (!planId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(planId));
        }

        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            return ValueTask.FromResult(_plans.TryGetValue(planId, out var plan) ? plan : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<SchedulePlan>> ListPlansAsync(TenantId? tenantId = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            var list = new List<SchedulePlan>(_plans.Count);
            foreach (var p in _plans.Values)
            {
                if (tenantId is not { IsValid: true } filter || p.TenantId == filter)
                {
                    list.Add(p);
                }
            }

            list.Sort(static (a, b) => a.PlanId.CompareTo(b.PlanId));
            return ValueTask.FromResult<IReadOnlyList<SchedulePlan>>(Array.AsReadOnly(list.ToArray()));
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<SchedulePlan>> ListDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxPlans);
        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            var due = new List<SchedulePlan>();
            foreach (var plan in _plans.Values)
            {
                if (plan.Enabled && plan.NextFireUtc.HasValue && plan.NextFireUtc.Value <= utcNow)
                {
                    due.Add(plan);
                }
            }

            due.Sort(static (a, b) =>
            {
                var cmp = Nullable.Compare(a.NextFireUtc, b.NextFireUtc);
                return cmp != 0 ? cmp : a.PlanId.CompareTo(b.PlanId);
            });

            if (due.Count > maxPlans)
            {
                due.RemoveRange(maxPlans, due.Count - maxPlans);
            }

            return ValueTask.FromResult<IReadOnlyList<SchedulePlan>>(Array.AsReadOnly(due.ToArray()));
        }
    }

    /// <inheritdoc />
    public ValueTask<TriggerClaimResult> TryClaimOccurrenceAndCreateRunAsync(
        TriggerOccurrenceClaim claim,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        if (!claim.PlanId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(claim));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(claim.CoordinatorId);
        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            if (!_plans.TryGetValue(claim.PlanId, out var plan) ||
                !plan.Enabled ||
                claim.ScheduleRevision.Value < plan.Revision.Value)
            {
                return ValueTask.FromResult(new TriggerClaimResult(TriggerClaimStatus.PlanDisabledOrMissing, null, null));
            }

            var occurrenceKey = (plan.PlanId, claim.ScheduledFireUtc.UtcTicks);
            if (_occurrences.Contains(occurrenceKey))
            {
                return ValueTask.FromResult(new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null));
            }

            RunId? replacedRunId = null;
            if (plan.ActiveRunId is { IsValid: true } activeRunId &&
                _runs.TryGetValue(activeRunId, out var activeRun) &&
                !RunStateMachine.IsTerminal(activeRun.State))
            {
                switch (plan.OverlapPolicy)
                {
                    case OverlapPolicy.Queue:
                        return ValueTask.FromResult(new TriggerClaimResult(TriggerClaimStatus.DeferredOverlapQueued, null, null));

                    case OverlapPolicy.Forbid:
                    {
                        _occurrences.Add(occurrenceKey);
                        var seq = NextSeqLocked(plan.PlanId);
                        var skippedOcc = new TriggerOccurrence(plan.PlanId, seq, claim.ScheduledFireUtc, claim.ClaimedAtUtc, CreatedRunId: null);
                        _plans[plan.PlanId] = plan with
                        {
                            NextFireUtc = claim.PreserveNextFireUtc ? plan.NextFireUtc : claim.NextFireUtc,
                            LastFireUtc = claim.ScheduledFireUtc,
                            Enabled = claim.DisableAfterClaim ? false : plan.Enabled,
                        };
                        return ValueTask.FromResult(new TriggerClaimResult(TriggerClaimStatus.SkippedOverlapForbidden, skippedOcc, null));
                    }

                    case OverlapPolicy.Replace:
                    {
                        var cancellingState = activeRun.State == RunState.Cancelling
                            ? RunState.Cancelling
                            : RunStateMachine.Transition(activeRun.State, RunState.Cancelling);
                        var cancelledState = RunStateMachine.Transition(cancellingState, RunState.Cancelled);
                        var nowCancel = _timeProvider.GetUtcNow();
                        _runs[activeRunId] = activeRun with
                        {
                            State = cancelledState,
                            Revision = activeRun.Revision.Next(),
                            CompletedAtUtc = nowCancel,
                        };
                        replacedRunId = activeRunId;
                        break;
                    }

                    case OverlapPolicy.Allow:
                        break;
                }
            }

            var newRunId = claim.ProposedRunId is { IsValid: true } proposed
                ? proposed
                : new RunId($"run-{Guid.NewGuid():N}");
            var nowUtc = _timeProvider.GetUtcNow();
            var solutionId = plan.SolutionId is { IsValid: true } sol ? sol : new SolutionId("default");
            var pkgId = string.IsNullOrWhiteSpace(plan.PackageId) ? plan.SpiderId.Value : plan.PackageId;
            var pkgVer = string.IsNullOrWhiteSpace(plan.PackageVersion) ? "1.0.0" : plan.PackageVersion;
            var pkgHash = string.IsNullOrWhiteSpace(plan.SpiderVersionHash) ? "plan-pinned" : plan.SpiderVersionHash;

            var initialRunState = string.IsNullOrWhiteSpace(plan.EntryOperationName) ? RunState.Running : RunState.Created;
            var run = new RunRecord(
                RunId: newRunId,
                TenantId: plan.TenantId,
                SolutionId: solutionId,
                SpiderId: plan.SpiderId,
                PackageVersion: new PackageVersionKey(pkgId, pkgVer, pkgHash),
                State: initialRunState,
                Revision: PolicyRevision.Zero,
                CreatedAtUtc: nowUtc,
                StartedAtUtc: initialRunState == RunState.Running ? nowUtc : null,
                CompletedAtUtc: null,
                IsContinuous: false);

            _occurrences.Add(occurrenceKey);
            _runs[newRunId] = run;
            var nextSeq = NextSeqLocked(plan.PlanId);
            var occurrence = new TriggerOccurrence(plan.PlanId, nextSeq, claim.ScheduledFireUtc, claim.ClaimedAtUtc, newRunId);

            _plans[plan.PlanId] = plan with
            {
                NextFireUtc = claim.PreserveNextFireUtc ? plan.NextFireUtc : claim.NextFireUtc,
                LastFireUtc = claim.ScheduledFireUtc,
                ActiveRunId = newRunId,
                Enabled = claim.DisableAfterClaim ? false : plan.Enabled,
            };

            return ValueTask.FromResult(new TriggerClaimResult(TriggerClaimStatus.Claimed, occurrence, run, replacedRunId));
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> TryAdvanceSkippedScheduleAsync(
        PlanId planId,
        PolicyRevision expectedRevision,
        DateTimeOffset expectedNextFireUtc,
        DateTimeOffset? newNextFireUtc,
        bool disablePlan = false,
        CancellationToken ct = default)
    {
        if (!planId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(planId));
        }

        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            if (!_plans.TryGetValue(planId, out var plan) ||
                plan.Revision != expectedRevision ||
                plan.NextFireUtc != expectedNextFireUtc)
            {
                return ValueTask.FromResult(false);
            }

            _plans[planId] = plan with
            {
                NextFireUtc = newNextFireUtc,
                Enabled = disablePlan ? false : plan.Enabled,
            };
            return ValueTask.FromResult(true);
        }
    }

    private long NextSeqLocked(PlanId planId)
    {
        var next = _occurrenceSeqByPlan.TryGetValue(planId, out var cur) ? cur + 1 : 1;
        _occurrenceSeqByPlan[planId] = next;
        return next;
    }

    private static void ValidatePlan(SchedulePlan plan)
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

        ArgumentException.ThrowIfNullOrWhiteSpace(plan.TimeZoneId);
        ArgumentOutOfRangeException.ThrowIfNegative(plan.MaxCatchUpCount);
    }
}
