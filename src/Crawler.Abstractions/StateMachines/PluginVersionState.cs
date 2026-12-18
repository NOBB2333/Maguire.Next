namespace Crawler.Abstractions.StateMachines;

/// <summary>
/// Authoritative lifecycle states for a Spider Package version (Design 06 §2).
/// </summary>
public enum PluginVersionState
{
    /// <summary>Artifact discovered in staging/registry.</summary>
    Discovered = 0,

    /// <summary>Terminal: Artifact failed manifest, hash, or SDK compatibility validation.</summary>
    ValidationFailed = 1,

    /// <summary>Artifact passed validation and is ready to load.</summary>
    Validated = 2,

    /// <summary>Terminal: Artifact failed assembly load or registration self-check.</summary>
    LoadFailed = 3,

    /// <summary>Artifact loaded into isolated context and self-checked, not yet default-routed.</summary>
    Loaded = 4,

    /// <summary>Artifact is active and accepting new runs/invocations.</summary>
    Active = 5,

    /// <summary>Stopped accepting new runs/invocations; existing runs continue necessary derived tasks.</summary>
    Draining = 6,

    /// <summary>Claims halted and pending tasks preserved on disk for later resume; artifact retained.</summary>
    Frozen = 7,

    /// <summary>Cooperative AssemblyLoadContext unload initiated.</summary>
    Unloading = 8,

    /// <summary>Context verified unloaded and collectible; retained disk artifact may be reloaded for paused or delayed Runs.</summary>
    Unloaded = 9,

    /// <summary>Cooperative unload did not reclaim context; isolated for retry or worker recycle.</summary>
    UnloadFailed = 10,
}

/// <summary>
/// Deterministic state machine enforcing authoritative <see cref="PluginVersionState"/> transitions (Design 06 §2).
/// </summary>
public static class PluginStateMachine
{
    /// <summary>
    /// Determines whether <paramref name="state"/> is a terminal plugin version state.
    /// <see cref="PluginVersionState.Unloaded"/> is not terminal because retained artifacts may be reloaded on demand (Design 06 §2).
    /// </summary>
    public static bool IsTerminal(PluginVersionState state) => state is
        PluginVersionState.ValidationFailed or
        PluginVersionState.LoadFailed;

    /// <summary>
    /// Checks whether transitioning from <paramref name="from"/> to <paramref name="to"/> is permitted.
    /// </summary>
    public static bool CanTransition(PluginVersionState from, PluginVersionState to) => (from, to) switch
    {
        (PluginVersionState.Discovered, PluginVersionState.Validated) => true,
        (PluginVersionState.Discovered, PluginVersionState.ValidationFailed) => true,

        (PluginVersionState.Validated, PluginVersionState.Loaded) => true,
        (PluginVersionState.Validated, PluginVersionState.LoadFailed) => true,

        (PluginVersionState.Loaded, PluginVersionState.Active) => true,
        (PluginVersionState.Loaded, PluginVersionState.Unloading) => true,

        (PluginVersionState.Active, PluginVersionState.Draining) => true,
        (PluginVersionState.Active, PluginVersionState.Frozen) => true,

        (PluginVersionState.Draining, PluginVersionState.Unloading) => true,
        (PluginVersionState.Draining, PluginVersionState.Frozen) => true,
        (PluginVersionState.Draining, PluginVersionState.Active) => true,

        (PluginVersionState.Frozen, PluginVersionState.Active) => true,
        (PluginVersionState.Frozen, PluginVersionState.Draining) => true,
        (PluginVersionState.Frozen, PluginVersionState.Unloading) => true,

        (PluginVersionState.Unloading, PluginVersionState.Unloaded) => true,
        (PluginVersionState.Unloading, PluginVersionState.UnloadFailed) => true,

        (PluginVersionState.UnloadFailed, PluginVersionState.Unloading) => true,

        (PluginVersionState.Unloaded, PluginVersionState.Loaded) => true,
        (PluginVersionState.Unloaded, PluginVersionState.LoadFailed) => true,

        _ => false,
    };

    /// <summary>
    /// Validates and returns <paramref name="to"/> or throws <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    public static PluginVersionState Transition(PluginVersionState from, PluginVersionState to)
    {
        if (!CanTransition(from, to))
        {
            throw new InvalidStateTransitionException(nameof(PluginVersionState), from.ToString(), to.ToString());
        }

        return to;
    }
}
