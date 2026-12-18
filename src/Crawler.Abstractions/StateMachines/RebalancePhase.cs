namespace Crawler.Abstractions.StateMachines;

/// <summary>
/// Partition ownership rebalance phases (TECHNICAL-SPEC.md §12.4, R15).
/// </summary>
public enum RebalancePhase
{
    /// <summary>Partition is actively owned by a single coordinator/owner epoch.</summary>
    Active = 0,

    /// <summary>Graceful transfer initiated; old owner stopped issuing new grants.</summary>
    Draining = 1,

    /// <summary>Old owner cursors and ready refs checkpointed prior to epoch transfer.</summary>
    Checkpointed = 2,

    /// <summary>Authoritative partition owner and incremented epoch committed.</summary>
    OwnerTransferred = 3,

    /// <summary>Old owner lease expired without graceful handoff.</summary>
    Expired = 4,

    /// <summary>Old owner epoch fenced in authoritative storage.</summary>
    Fenced = 5,

    /// <summary>New owner recovering leases and state before entering <see cref="Active"/>.</summary>
    Recovering = 6,
}

/// <summary>
/// Deterministic state machine enforcing partition <see cref="RebalancePhase"/> transitions.
/// </summary>
public static class RebalanceStateMachine
{
    /// <summary>
    /// Checks whether transitioning from <paramref name="from"/> to <paramref name="to"/> is permitted.
    /// </summary>
    public static bool CanTransition(RebalancePhase from, RebalancePhase to) => (from, to) switch
    {
        (RebalancePhase.Active, RebalancePhase.Draining) => true,
        (RebalancePhase.Active, RebalancePhase.Expired) => true,

        (RebalancePhase.Draining, RebalancePhase.Checkpointed) => true,
        (RebalancePhase.Draining, RebalancePhase.Expired) => true,

        (RebalancePhase.Checkpointed, RebalancePhase.OwnerTransferred) => true,
        (RebalancePhase.Checkpointed, RebalancePhase.Expired) => true,

        (RebalancePhase.OwnerTransferred, RebalancePhase.Active) => true,
        (RebalancePhase.OwnerTransferred, RebalancePhase.Expired) => true,

        (RebalancePhase.Expired, RebalancePhase.Fenced) => true,

        (RebalancePhase.Fenced, RebalancePhase.Recovering) => true,
        (RebalancePhase.Fenced, RebalancePhase.Expired) => true,

        (RebalancePhase.Recovering, RebalancePhase.Active) => true,
        (RebalancePhase.Recovering, RebalancePhase.Expired) => true,

        _ => false,
    };

    /// <summary>
    /// Validates and returns <paramref name="to"/> or throws <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    public static RebalancePhase Transition(RebalancePhase from, RebalancePhase to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException(nameof(RebalancePhase), from.ToString(), to.ToString());
        }

        return to;
    }
}
