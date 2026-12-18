using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Hosting.Plugins.Registry;

/// <summary>
/// Execution pin state tying a Run to its immutable Spider Package version (Design 06 §2).
/// </summary>
public enum PluginPinStatus
{
    /// <summary>Run is actively executing or eligible to execute derived child tasks on its pinned package version.</summary>
    Active = 0,

    /// <summary>Run is paused; memory may be unloaded after freezing while disk artifact MUST remain retained for recovery.</summary>
    Paused = 1,

    /// <summary>Run is frozen; claims are halted and disk artifact MUST remain retained for recovery.</summary>
    Frozen = 2,
}

/// <summary>
/// Authoritative pin binding a <see cref="RunId"/> to a fixed <see cref="PackageVersionKey"/> (Design 06 §2).
/// </summary>
public sealed record RunPackagePin(
    RunId RunId,
    PackageVersionKey VersionKey,
    PluginPinStatus Status,
    DateTimeOffset PinnedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Default route mapping a stable <see cref="SpiderId"/> to an active formal <see cref="PackageVersionKey"/>.
/// </summary>
public sealed record PluginRouteEntry(
    SpiderId SpiderId,
    PackageVersionKey VersionKey,
    long RouteRevision,
    DateTimeOffset ActivatedAtUtc);

/// <summary>
/// Serializable point-in-time snapshot of the formal plugin registry state.
/// </summary>
public sealed record PluginRegistrySnapshot(
    long RouteRevision,
    IReadOnlyList<PluginVersionRecord> Versions,
    IReadOnlyList<PluginRouteEntry> Routes,
    IReadOnlyList<RunPackagePin> RunPins);
