namespace Crawler.Abstractions.StateMachines;

/// <summary>
/// Exception thrown when an entity attempts an illegal state machine transition.
/// </summary>
public sealed class InvalidStateTransitionException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new instance of <see cref="InvalidStateTransitionException"/>.
    /// </summary>
    public InvalidStateTransitionException()
        : base("Invalid state transition.")
    {
        EntityKind = string.Empty;
        FromState = string.Empty;
        ToState = string.Empty;
    }

    /// <summary>
    /// Initializes a new instance of <see cref="InvalidStateTransitionException"/> with a custom message.
    /// </summary>
    public InvalidStateTransitionException(string message)
        : base(message)
    {
        EntityKind = string.Empty;
        FromState = string.Empty;
        ToState = string.Empty;
    }

    /// <summary>
    /// Initializes a new instance of <see cref="InvalidStateTransitionException"/> with a custom message and inner exception.
    /// </summary>
    public InvalidStateTransitionException(string message, Exception innerException)
        : base(message, innerException)
    {
        EntityKind = string.Empty;
        FromState = string.Empty;
        ToState = string.Empty;
    }

    /// <summary>
    /// Initializes a new instance of <see cref="InvalidStateTransitionException"/> with structured transition metadata.
    /// </summary>
    public InvalidStateTransitionException(string entityKind, string fromState, string toState)
        : base($"Illegal {entityKind} state transition from '{fromState}' to '{toState}'.")
    {
        EntityKind = entityKind;
        FromState = fromState;
        ToState = toState;
    }

    /// <summary>Gets the entity state machine kind (e.g., Run, Task, Worker, PluginVersion).</summary>
    public string EntityKind { get; }

    /// <summary>Gets the source state name.</summary>
    public string FromState { get; }

    /// <summary>Gets the rejected target state name.</summary>
    public string ToState { get; }
}
