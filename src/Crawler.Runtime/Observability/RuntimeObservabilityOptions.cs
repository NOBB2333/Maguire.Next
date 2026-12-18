using Crawler.Abstractions.Identifiers;

namespace Crawler.Runtime.Observability;

/// <summary>
/// Configuration for Crawler V7's lightweight 3-boundary runtime observability (Design 04 §2, Design 11 §1–§3).
/// Disabling observability suppresses diagnostic logs/traces/metrics without altering resource admission or business outcomes.
/// </summary>
public sealed class RuntimeObservabilityOptions
{
    /// <summary>Gets a value indicating whether global execution observability is enabled (default <see langword="true"/>).</summary>
    public bool EnableObservability { get; init; } = true;

    /// <summary>Gets a value indicating whether structured <c>[LoggerMessage]</c> boundary logging is enabled (default <see langword="true"/>).</summary>
    public bool EnableDetailedLogging { get; init; } = true;

    /// <summary>Gets a value indicating whether W3C <c>ActivitySource</c> tracing is enabled (default <see langword="true"/>).</summary>
    public bool EnableTracing { get; init; } = true;

    /// <summary>Gets a value indicating whether low-cardinality <c>Meter</c> metrics are recorded (default <see langword="true"/>).</summary>
    public bool EnableMetrics { get; init; } = true;

    /// <summary>Gets the stable worker identifier stamped on execution snapshots.</summary>
    public string WorkerId { get; init; } = "worker-local";

    /// <summary>Gets the strictly positive monotonic worker incarnation number.</summary>
    public long WorkerIncarnation { get; init; } = 1;

    /// <summary>Gets the low-cardinality runtime role label (e.g., <c>"worker"</c>, <c>"all"</c>).</summary>
    public string Role { get; init; } = "worker";

    /// <summary>Gets the low-cardinality worker pool label (e.g., <c>"default"</c>, <c>"http"</c>, <c>"assets"</c>).</summary>
    public string PoolName { get; init; } = "default";

    /// <summary>Gets the maximum observer-fault warning logs emitted per minute (default 10).</summary>
    public int MaxObserverErrorWarningsPerMinute { get; init; } = 10;

    /// <summary>Validates all configured observability properties.</summary>
    public void Validate()
    {
        if (!Crawler.Abstractions.Identifiers.WorkerId.TryParse(WorkerId, out _))
        {
            throw new ArgumentException($"Invalid WorkerId '{WorkerId}'.", nameof(WorkerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(WorkerIncarnation);
        ArgumentException.ThrowIfNullOrWhiteSpace(Role);
        ArgumentException.ThrowIfNullOrWhiteSpace(PoolName);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxObserverErrorWarningsPerMinute);
    }

    /// <summary>Converts <see cref="WorkerId"/> into a validated strongly typed <see cref="Crawler.Abstractions.Identifiers.WorkerId"/>.</summary>
    public WorkerId GetTypedWorkerId() => new(WorkerId);
}
