namespace Crawler.Abstractions.StateMachines;

/// <summary>
/// Authoritative lifecycle states for a specific Worker incarnation (TECHNICAL-SPEC.md §5.1, §12.4).
/// </summary>
public enum WorkerState
{
    /// <summary>Worker incarnation has registered and is initializing capabilities/plugins.</summary>
    Joining = 0,

    /// <summary>Worker incarnation is healthy and eligible to claim tasks.</summary>
    Active = 1,

    /// <summary>Worker stopped claiming new work and is draining existing in-flight leases.</summary>
    Draining = 2,

    /// <summary>Terminal for this incarnation: Worker shut down cleanly.</summary>
    Offline = 3,

    /// <summary>Terminal for this incarnation: Worker heartbeat lease expired and is fenced.</summary>
    Expired = 4,
}

/// <summary>
/// Deterministic state machine enforcing authoritative <see cref="WorkerState"/> transitions per worker incarnation.
/// </summary>
public static class WorkerStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is terminal for the worker incarnation.
    /// A restarting worker registers a new incarnation in <see cref="WorkerState.Joining"/>.
    /// </summary>
    public static bool IsTerminal(WorkerState state) => state is
        WorkerState.Offline or
        WorkerState.Expired;

    /// <summary>
    /// Checks whether transitioning from <paramref name="from"/> to <paramref name="to"/> is permitted.
    /// </summary>
    public static bool CanTransition(WorkerState from, WorkerState to) => (from, to) switch
    {
        (WorkerState.Joining, WorkerState.Active) => true,
        (WorkerState.Joining, WorkerState.Draining) => true,
        (WorkerState.Joining, WorkerState.Offline) => true,
        (WorkerState.Joining, WorkerState.Expired) => true,

        (WorkerState.Active, WorkerState.Draining) => true,
        (WorkerState.Active, WorkerState.Offline) => true,
        (WorkerState.Active, WorkerState.Expired) => true,

        (WorkerState.Draining, WorkerState.Active) => true,
        (WorkerState.Draining, WorkerState.Offline) => true,
        (WorkerState.Draining, WorkerState.Expired) => true,

        _ => false,
    };

    /// <summary>
    /// Validates and returns <paramref name="to"/> or throws <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    public static WorkerState Transition(WorkerState from, WorkerState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException(nameof(WorkerState), from.ToString(), to.ToString());
        }

        return to;
    }
}
