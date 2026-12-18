namespace Crawler.Abstractions.StateMachines;

/// <summary>
/// Authoritative lifecycle states of a durable Task (TECHNICAL-SPEC.md §5.1).
/// </summary>
public enum TaskState
{
    /// <summary>Task is waiting on unresolved dependencies before becoming claimable.</summary>
    Blocked = 0,

    /// <summary>Task is eligible for scheduling and leasing.</summary>
    Ready = 1,

    /// <summary>Task has been leased to a worker with a monotonic <c>AttemptEpoch</c>.</summary>
    Leased = 2,

    /// <summary>Task is actively executing on a worker.</summary>
    Running = 3,

    /// <summary>Terminal: Task completed and committed atomically.</summary>
    Succeeded = 4,

    /// <summary>Task failed transiently and is waiting for its retry due time.</summary>
    RetryWait = 5,

    /// <summary>Terminal: Task exhausted retries or hit a permanent failure (dead-lettered for audit/replay).</summary>
    Dead = 6,

    /// <summary>Terminal: Task was cancelled.</summary>
    Cancelled = 7,
}

/// <summary>
/// Deterministic state machine enforcing authoritative <see cref="TaskState"/> transitions.
/// </summary>
public static class TaskStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is a terminal Task state.
    /// </summary>
    public static bool IsTerminal(TaskState state) => state is
        TaskState.Succeeded or
        TaskState.Dead or
        TaskState.Cancelled;

    /// <summary>
    /// Checks whether transitioning from <paramref name="from"/> to <paramref name="to"/> is permitted.
    /// </summary>
    public static bool CanTransition(TaskState from, TaskState to) => (from, to) switch
    {
        (TaskState.Blocked, TaskState.Ready) => true,
        (TaskState.Blocked, TaskState.Dead) => true,
        (TaskState.Blocked, TaskState.Cancelled) => true,

        (TaskState.Ready, TaskState.Leased) => true,
        (TaskState.Ready, TaskState.Dead) => true,
        (TaskState.Ready, TaskState.Cancelled) => true,

        (TaskState.Leased, TaskState.Running) => true,
        (TaskState.Leased, TaskState.Ready) => true,
        (TaskState.Leased, TaskState.RetryWait) => true,
        (TaskState.Leased, TaskState.Dead) => true,
        (TaskState.Leased, TaskState.Cancelled) => true,

        (TaskState.Running, TaskState.Succeeded) => true,
        (TaskState.Running, TaskState.RetryWait) => true,
        (TaskState.Running, TaskState.Ready) => true,
        (TaskState.Running, TaskState.Dead) => true,
        (TaskState.Running, TaskState.Cancelled) => true,

        (TaskState.RetryWait, TaskState.Ready) => true,
        (TaskState.RetryWait, TaskState.Dead) => true,
        (TaskState.RetryWait, TaskState.Cancelled) => true,

        _ => false,
    };

    /// <summary>
    /// Validates and returns <paramref name="to"/> or throws <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    public static TaskState Transition(TaskState from, TaskState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException(nameof(TaskState), from.ToString(), to.ToString());
        }

        return to;
    }
}
