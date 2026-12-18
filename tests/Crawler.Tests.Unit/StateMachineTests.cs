using Crawler.Abstractions.StateMachines;
using FsCheck.Xunit;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class StateMachineTests
{
    private static readonly HashSet<(RunState From, RunState To)> AllowedRunTransitions =
    [
        (RunState.Created, RunState.Running),
        (RunState.Created, RunState.Cancelling),
        (RunState.Created, RunState.Failed),
        (RunState.Running, RunState.Pausing),
        (RunState.Running, RunState.Cancelling),
        (RunState.Running, RunState.Succeeded),
        (RunState.Running, RunState.CompletedWithErrors),
        (RunState.Running, RunState.Failed),
        (RunState.Pausing, RunState.Paused),
        (RunState.Pausing, RunState.Cancelling),
        (RunState.Pausing, RunState.Succeeded),
        (RunState.Pausing, RunState.CompletedWithErrors),
        (RunState.Pausing, RunState.Failed),
        (RunState.Paused, RunState.Running),
        (RunState.Paused, RunState.Cancelling),
        (RunState.Cancelling, RunState.Cancelled),
        (RunState.Cancelling, RunState.Failed),
    ];

    private static readonly HashSet<(TaskState From, TaskState To)> AllowedTaskTransitions =
    [
        (TaskState.Blocked, TaskState.Ready),
        (TaskState.Blocked, TaskState.Dead),
        (TaskState.Blocked, TaskState.Cancelled),
        (TaskState.Ready, TaskState.Leased),
        (TaskState.Ready, TaskState.Dead),
        (TaskState.Ready, TaskState.Cancelled),
        (TaskState.Leased, TaskState.Running),
        (TaskState.Leased, TaskState.Ready),
        (TaskState.Leased, TaskState.RetryWait),
        (TaskState.Leased, TaskState.Dead),
        (TaskState.Leased, TaskState.Cancelled),
        (TaskState.Running, TaskState.Succeeded),
        (TaskState.Running, TaskState.RetryWait),
        (TaskState.Running, TaskState.Ready),
        (TaskState.Running, TaskState.Dead),
        (TaskState.Running, TaskState.Cancelled),
        (TaskState.RetryWait, TaskState.Ready),
        (TaskState.RetryWait, TaskState.Dead),
        (TaskState.RetryWait, TaskState.Cancelled),
    ];

    private static readonly HashSet<(WorkerState From, WorkerState To)> AllowedWorkerTransitions =
    [
        (WorkerState.Joining, WorkerState.Active),
        (WorkerState.Joining, WorkerState.Draining),
        (WorkerState.Joining, WorkerState.Offline),
        (WorkerState.Joining, WorkerState.Expired),
        (WorkerState.Active, WorkerState.Draining),
        (WorkerState.Active, WorkerState.Offline),
        (WorkerState.Active, WorkerState.Expired),
        (WorkerState.Draining, WorkerState.Active),
        (WorkerState.Draining, WorkerState.Offline),
        (WorkerState.Draining, WorkerState.Expired),
    ];

    private static readonly HashSet<(PluginVersionState From, PluginVersionState To)> AllowedPluginTransitions =
    [
        (PluginVersionState.Discovered, PluginVersionState.Validated),
        (PluginVersionState.Discovered, PluginVersionState.ValidationFailed),
        (PluginVersionState.Validated, PluginVersionState.Loaded),
        (PluginVersionState.Validated, PluginVersionState.LoadFailed),
        (PluginVersionState.Loaded, PluginVersionState.Active),
        (PluginVersionState.Loaded, PluginVersionState.Unloading),
        (PluginVersionState.Active, PluginVersionState.Draining),
        (PluginVersionState.Active, PluginVersionState.Frozen),
        (PluginVersionState.Draining, PluginVersionState.Unloading),
        (PluginVersionState.Draining, PluginVersionState.Frozen),
        (PluginVersionState.Draining, PluginVersionState.Active),
        (PluginVersionState.Frozen, PluginVersionState.Active),
        (PluginVersionState.Frozen, PluginVersionState.Draining),
        (PluginVersionState.Frozen, PluginVersionState.Unloading),
        (PluginVersionState.Unloading, PluginVersionState.Unloaded),
        (PluginVersionState.Unloading, PluginVersionState.UnloadFailed),
        (PluginVersionState.UnloadFailed, PluginVersionState.Unloading),
        (PluginVersionState.Unloaded, PluginVersionState.Loaded),
        (PluginVersionState.Unloaded, PluginVersionState.LoadFailed),
    ];

    private static readonly HashSet<(RebalancePhase From, RebalancePhase To)> AllowedRebalanceTransitions =
    [
        (RebalancePhase.Active, RebalancePhase.Draining),
        (RebalancePhase.Active, RebalancePhase.Expired),
        (RebalancePhase.Draining, RebalancePhase.Checkpointed),
        (RebalancePhase.Draining, RebalancePhase.Expired),
        (RebalancePhase.Checkpointed, RebalancePhase.OwnerTransferred),
        (RebalancePhase.Checkpointed, RebalancePhase.Expired),
        (RebalancePhase.OwnerTransferred, RebalancePhase.Active),
        (RebalancePhase.OwnerTransferred, RebalancePhase.Expired),
        (RebalancePhase.Expired, RebalancePhase.Fenced),
        (RebalancePhase.Fenced, RebalancePhase.Recovering),
        (RebalancePhase.Fenced, RebalancePhase.Expired),
        (RebalancePhase.Recovering, RebalancePhase.Active),
        (RebalancePhase.Recovering, RebalancePhase.Expired),
    ];

    [Fact]
    public void RunStateMachine_ExhaustiveMatrix_MatchesSpecification()
    {
        var all = Enum.GetValues<RunState>();
        foreach (var from in all)
        {
            var expectedTerminal = from is RunState.Cancelled or RunState.Succeeded or RunState.CompletedWithErrors or RunState.Failed;
            Assert.Equal(expectedTerminal, RunStateMachine.IsTerminal(from));

            foreach (var to in all)
            {
                var expected = AllowedRunTransitions.Contains((from, to));
                Assert.Equal(expected, RunStateMachine.CanTransition(from, to));

                if (expected)
                {
                    Assert.False(RunStateMachine.IsTerminal(from));
                    Assert.Equal(to, RunStateMachine.Transition(from, to));
                }
                else
                {
                    var ex = Assert.Throws<InvalidStateTransitionException>(() => RunStateMachine.Transition(from, to));
                    Assert.Equal(nameof(RunState), ex.EntityKind);
                    Assert.Equal(from.ToString(), ex.FromState);
                    Assert.Equal(to.ToString(), ex.ToState);
                }
            }
        }
    }

    [Fact]
    public void TaskStateMachine_ExhaustiveMatrix_MatchesSpecification()
    {
        var all = Enum.GetValues<TaskState>();
        foreach (var from in all)
        {
            var expectedTerminal = from is TaskState.Succeeded or TaskState.Dead or TaskState.Cancelled;
            Assert.Equal(expectedTerminal, TaskStateMachine.IsTerminal(from));

            foreach (var to in all)
            {
                var expected = AllowedTaskTransitions.Contains((from, to));
                Assert.Equal(expected, TaskStateMachine.CanTransition(from, to));

                if (expected)
                {
                    Assert.False(TaskStateMachine.IsTerminal(from));
                    Assert.Equal(to, TaskStateMachine.Transition(from, to));
                }
                else
                {
                    var ex = Assert.Throws<InvalidStateTransitionException>(() => TaskStateMachine.Transition(from, to));
                    Assert.Equal(nameof(TaskState), ex.EntityKind);
                    Assert.Equal(from.ToString(), ex.FromState);
                    Assert.Equal(to.ToString(), ex.ToState);
                }
            }
        }
    }

    [Fact]
    public void WorkerStateMachine_ExhaustiveMatrix_MatchesSpecification()
    {
        var all = Enum.GetValues<WorkerState>();
        foreach (var from in all)
        {
            var expectedTerminal = from is WorkerState.Offline or WorkerState.Expired;
            Assert.Equal(expectedTerminal, WorkerStateMachine.IsTerminal(from));

            foreach (var to in all)
            {
                var expected = AllowedWorkerTransitions.Contains((from, to));
                Assert.Equal(expected, WorkerStateMachine.CanTransition(from, to));

                if (expected)
                {
                    Assert.Equal(to, WorkerStateMachine.Transition(from, to));
                }
                else
                {
                    Assert.Throws<InvalidStateTransitionException>(() => WorkerStateMachine.Transition(from, to));
                }
            }
        }
    }

    [Fact]
    public void PluginStateMachine_ExhaustiveMatrix_MatchesDesign06()
    {
        var all = Enum.GetValues<PluginVersionState>();
        foreach (var from in all)
        {
            var expectedTerminal = from is PluginVersionState.ValidationFailed or PluginVersionState.LoadFailed;
            Assert.Equal(expectedTerminal, PluginStateMachine.IsTerminal(from));

            foreach (var to in all)
            {
                var expected = AllowedPluginTransitions.Contains((from, to));
                Assert.Equal(expected, PluginStateMachine.CanTransition(from, to));

                if (expected)
                {
                    Assert.Equal(to, PluginStateMachine.Transition(from, to));
                }
                else
                {
                    Assert.Throws<InvalidStateTransitionException>(() => PluginStateMachine.Transition(from, to));
                }
            }
        }
    }

    [Fact]
    public void PluginStateMachine_SupportsReloadAfterMemoryUnload_ForRetainedArtifacts()
    {
        var state = PluginVersionState.Discovered;
        state = PluginStateMachine.Transition(state, PluginVersionState.Validated);
        state = PluginStateMachine.Transition(state, PluginVersionState.Loaded);
        state = PluginStateMachine.Transition(state, PluginVersionState.Active);
        state = PluginStateMachine.Transition(state, PluginVersionState.Frozen);
        state = PluginStateMachine.Transition(state, PluginVersionState.Unloading);
        state = PluginStateMachine.Transition(state, PluginVersionState.Unloaded);
        Assert.False(PluginStateMachine.IsTerminal(state));

        state = PluginStateMachine.Transition(state, PluginVersionState.Loaded);
        state = PluginStateMachine.Transition(state, PluginVersionState.Active);
        Assert.Equal(PluginVersionState.Active, state);
    }

    [Fact]
    public void RebalanceStateMachine_ExhaustiveMatrix_MatchesTechnicalSpec12()
    {
        var all = Enum.GetValues<RebalancePhase>();
        foreach (var from in all)
        {
            foreach (var to in all)
            {
                var expected = AllowedRebalanceTransitions.Contains((from, to));
                Assert.Equal(expected, RebalanceStateMachine.CanTransition(from, to));

                if (expected)
                {
                    Assert.Equal(to, RebalanceStateMachine.Transition(from, to));
                }
                else
                {
                    Assert.Throws<InvalidStateTransitionException>(() => RebalanceStateMachine.Transition(from, to));
                }
            }
        }
    }

    [Property(MaxTest = 200)]
    public bool RebalanceStateMachine_RandomWalks_AlwaysRecoverFromExpiryAtEveryPhase(byte[] steps)
    {
        var phases = Enum.GetValues<RebalancePhase>();
        var current = RebalancePhase.Active;

        foreach (var step in steps ?? [])
        {
            var target = phases[step % phases.Length];
            var can = RebalanceStateMachine.CanTransition(current, target);

            if (current == target && can)
            {
                return false;
            }

            if (can)
            {
                current = RebalanceStateMachine.Transition(current, target);
            }

            // From ANY phase, an expiry/crash must always be recoverable back to Active without deadlock!
            var recovery = current == RebalancePhase.Expired
                ? current
                : RebalanceStateMachine.Transition(current, RebalancePhase.Expired);
            recovery = RebalanceStateMachine.Transition(recovery, RebalancePhase.Fenced);
            recovery = RebalanceStateMachine.Transition(recovery, RebalancePhase.Recovering);
            recovery = RebalanceStateMachine.Transition(recovery, RebalancePhase.Active);
            if (recovery != RebalancePhase.Active)
            {
                return false;
            }
        }

        return true;
    }

    [Property(MaxTest = 200)]
    public bool RunStateMachine_RandomWalks_NeverEscapeTerminalOrSkipPauseBarrier(byte[] steps)
    {
        var states = Enum.GetValues<RunState>();
        var current = RunState.Created;
        var reachedTerminal = false;

        foreach (var step in steps ?? [])
        {
            var target = states[step % states.Length];
            var can = RunStateMachine.CanTransition(current, target);

            if (current == target && can)
            {
                return false;
            }

            if (current == RunState.Running && target == RunState.Paused && can)
            {
                return false;
            }

            if (reachedTerminal && can)
            {
                return false;
            }

            if (can)
            {
                current = RunStateMachine.Transition(current, target);
                if (RunStateMachine.IsTerminal(current))
                {
                    reachedTerminal = true;
                }
            }
        }

        return true;
    }

    [Property(MaxTest = 200)]
    public bool TaskStateMachine_RandomWalks_NeverEscapeTerminalOrSkipLease(byte[] steps)
    {
        var states = Enum.GetValues<TaskState>();
        var current = TaskState.Blocked;
        var reachedTerminal = false;

        foreach (var step in steps ?? [])
        {
            var target = states[step % states.Length];
            var can = TaskStateMachine.CanTransition(current, target);

            if (current == target && can)
            {
                return false;
            }

            if (current == TaskState.Ready && target == TaskState.Running && can)
            {
                return false;
            }

            if (reachedTerminal && can)
            {
                return false;
            }

            if (can)
            {
                current = TaskStateMachine.Transition(current, target);
                if (TaskStateMachine.IsTerminal(current))
                {
                    reachedTerminal = true;
                }
            }
        }

        return true;
    }

    [Property(MaxTest = 200)]
    public bool WorkerStateMachine_RandomWalks_ExpiredAndOfflineAreIrreversible(byte[] steps)
    {
        var states = Enum.GetValues<WorkerState>();
        var current = WorkerState.Joining;
        var reachedTerminal = false;

        foreach (var step in steps ?? [])
        {
            var target = states[step % states.Length];
            var can = WorkerStateMachine.CanTransition(current, target);

            if (reachedTerminal && can)
            {
                return false;
            }

            if (can)
            {
                current = WorkerStateMachine.Transition(current, target);
                if (WorkerStateMachine.IsTerminal(current))
                {
                    reachedTerminal = true;
                }
            }
        }

        return true;
    }

    [Property(MaxTest = 200)]
    public bool PluginStateMachine_RandomWalks_PreserveLifecycleAndUnloadReload(byte[] steps)
    {
        var states = Enum.GetValues<PluginVersionState>();
        var current = PluginVersionState.Discovered;
        var reachedTerminal = false;

        foreach (var step in steps ?? [])
        {
            var target = states[step % states.Length];
            var can = PluginStateMachine.CanTransition(current, target);

            if (current == target && can)
            {
                return false;
            }

            if (reachedTerminal && can)
            {
                return false;
            }

            if (can)
            {
                current = PluginStateMachine.Transition(current, target);
                if (PluginStateMachine.IsTerminal(current))
                {
                    reachedTerminal = true;
                }
            }
        }

        return true;
    }
}
