namespace Crawler.Abstractions.StateMachines;

/// <summary>
/// Authoritative lifecycle states of a crawl Run (TECHNICAL-SPEC.md §5.1).
/// </summary>
public enum RunState
{
    /// <summary>Run has been accepted and initialized but has not started executing.</summary>
    Created = 0,

    /// <summary>Run is actively scheduling and executing tasks.</summary>
    Running = 1,

    /// <summary>Pause command accepted; claim barrier is converging according to <see cref="PauseMode"/>.</summary>
    Pausing = 2,

    /// <summary>Pause barrier completed; no active claims are being issued.</summary>
    Paused = 3,

    /// <summary>Cancellation barrier accepted; fencing new claims and in-flight commits.</summary>
    Cancelling = 4,

    /// <summary>Terminal: Run was cancelled.</summary>
    Cancelled = 5,

    /// <summary>Terminal: Run completed all discovered work without terminal task failures.</summary>
    Succeeded = 6,

    /// <summary>Terminal: Run completed all discovered work with one or more dead/failed tasks allowed by policy.</summary>
    CompletedWithErrors = 7,

    /// <summary>Terminal: Run aborted due to fatal failure or exceeded failure threshold.</summary>
    Failed = 8,
}

/// <summary>
/// Pause convergence semantics for a Run (TECHNICAL-SPEC.md §5.1).
/// </summary>
public enum PauseMode
{
    /// <summary>Stop new claims and allow existing valid leases to finish and commit child tasks as paused.</summary>
    GracefulDrain = 0,

    /// <summary>Actively cancel/release in-flight leases and reject commits from stale epochs.</summary>
    HardPause = 1,
}

/// <summary>
/// Deterministic state machine enforcing authoritative <see cref="RunState"/> transitions.
/// </summary>
public static class RunStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is a terminal Run state.
    /// </summary>
    public static bool IsTerminal(RunState state) => state is
        RunState.Cancelled or
        RunState.Succeeded or
        RunState.CompletedWithErrors or
        RunState.Failed;

    /// <summary>
    /// Checks whether transitioning from <paramref name="from"/> to <paramref name="to"/> is permitted.
    /// </summary>
    public static bool CanTransition(RunState from, RunState to) => (from, to) switch
    {
        (RunState.Created, RunState.Running) => true,
        (RunState.Created, RunState.Cancelling) => true,
        (RunState.Created, RunState.Failed) => true,

        (RunState.Running, RunState.Pausing) => true,
        (RunState.Running, RunState.Cancelling) => true,
        (RunState.Running, RunState.Succeeded) => true,
        (RunState.Running, RunState.CompletedWithErrors) => true,
        (RunState.Running, RunState.Failed) => true,

        (RunState.Pausing, RunState.Paused) => true,
        (RunState.Pausing, RunState.Cancelling) => true,
        (RunState.Pausing, RunState.Succeeded) => true,
        (RunState.Pausing, RunState.CompletedWithErrors) => true,
        (RunState.Pausing, RunState.Failed) => true,

        (RunState.Paused, RunState.Running) => true,
        (RunState.Paused, RunState.Cancelling) => true,

        (RunState.Cancelling, RunState.Cancelled) => true,
        (RunState.Cancelling, RunState.Failed) => true,

        _ => false,
    };

    /// <summary>
    /// Validates and returns <paramref name="to"/> or throws <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    public static RunState Transition(RunState from, RunState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException(nameof(RunState), from.ToString(), to.ToString());
        }

        return to;
    }
}
