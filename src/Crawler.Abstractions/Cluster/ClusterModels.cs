using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.Cluster;

/// <summary>
/// Observed physical and logical capacity telemetry reported by a Worker incarnation (TECHNICAL-SPEC.md §12.3.2–§12.3.3).
/// </summary>
public sealed record WorkerCapacitySnapshot(
    int CpuSlotsAvailable,
    int HttpSlotsAvailable,
    int AssetSlotsAvailable,
    int BrowserSlotsAvailable,
    long MemoryAvailableBytes,
    long DiskAvailableBytes,
    long BandwidthAvailableBytesPerSec,
    int ActiveLeases,
    double FailureRate,
    DateTimeOffset TelemetryObservedAtUtc)
{
    /// <summary>Gets a zero-capacity baseline snapshot observed at Unix epoch.</summary>
    public static WorkerCapacitySnapshot Empty { get; } = new(
        CpuSlotsAvailable: 0,
        HttpSlotsAvailable: 0,
        AssetSlotsAvailable: 0,
        BrowserSlotsAvailable: 0,
        MemoryAvailableBytes: 0,
        DiskAvailableBytes: 0,
        BandwidthAvailableBytesPerSec: 0,
        ActiveLeases: 0,
        FailureRate: 0.0,
        TelemetryObservedAtUtc: DateTimeOffset.UnixEpoch);

    /// <summary>Validates that all capacity metrics are non-negative and <see cref="FailureRate"/> lies in <c>[0.0, 1.0]</c>.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegative(CpuSlotsAvailable);
        ArgumentOutOfRangeException.ThrowIfNegative(HttpSlotsAvailable);
        ArgumentOutOfRangeException.ThrowIfNegative(AssetSlotsAvailable);
        ArgumentOutOfRangeException.ThrowIfNegative(BrowserSlotsAvailable);
        ArgumentOutOfRangeException.ThrowIfNegative(MemoryAvailableBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(DiskAvailableBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(BandwidthAvailableBytesPerSec);
        ArgumentOutOfRangeException.ThrowIfNegative(ActiveLeases);

        if (double.IsNaN(FailureRate) || double.IsInfinity(FailureRate) || FailureRate < 0.0 || FailureRate > 1.0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(FailureRate),
                FailureRate,
                "FailureRate must be finite and within [0.0, 1.0].");
        }
    }
}

/// <summary>
/// Authoritative result of recording a Worker heartbeat, atomically returning whether the heartbeat was accepted
/// alongside the persisted authoritative <see cref="WorkerState"/> (eliminating TOCTOU races around <c>Draining</c>).
/// </summary>
public sealed record WorkerHeartbeatResult(
    bool Accepted,
    WorkerState AuthoritativeState);

/// <summary>
/// Full authoritative descriptor of a registered Worker node including pool membership, live capacity telemetry,
/// fault-domain labels, and supported node-control protocol versions (TECHNICAL-SPEC.md §12.3.2–§12.4).
/// </summary>
public sealed record WorkerNodeDescriptor(
    WorkerRegistration Registration,
    string PoolId,
    WorkerCapacitySnapshot Capacity,
    IReadOnlyDictionary<string, string> Labels,
    IReadOnlyList<string> ProtocolVersions);

/// <summary>
/// Operational availability status of a physical persistence shard in a versioned routing manifest (TECHNICAL-SPEC.md §12.6).
/// </summary>
public enum ShardStatus
{
    /// <summary>Shard is healthy and eligible for primary virtual partition ownership.</summary>
    Active = 0,

    /// <summary>Shard is draining existing partitions and must not receive new primary virtual partition assignments.</summary>
    Draining = 1,

    /// <summary>Shard is offline and excluded from routing.</summary>
    Offline = 2,
}

/// <summary>
/// Metadata describing a single physical database shard participating in versioned routing (TECHNICAL-SPEC.md §12.6).
/// </summary>
public sealed record ShardDescriptor(
    ShardId ShardId,
    double Weight,
    ShardStatus Status,
    string ConnectionGroup);

/// <summary>
/// Versioned immutable mapping from virtual partition buckets and split hot sources to physical shards
/// (TECHNICAL-SPEC.md §12.3.1, §12.6).
/// </summary>
public sealed record RoutingManifest(
    long RouteVersion,
    int VirtualPartitionCount,
    IReadOnlyList<ShardDescriptor> Shards,
    IReadOnlyDictionary<int, ShardId> BucketToShardMap,
    IReadOnlyDictionary<string, IReadOnlyList<int>> HotSourceSplitMap,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Placement request evaluated by the Filter -&gt; Score -&gt; Reserve -&gt; Bind node placement engine (TECHNICAL-SPEC.md §12.3.3).
/// </summary>
public sealed record PlacementRequest(
    string RequestId,
    string PoolId,
    IReadOnlyList<string> RequiredCapabilities,
    PackageVersionKey? RequiredPluginVersion,
    string? PreferredZone,
    string? PreferredAffinityKey,
    long MinMemoryBytes,
    long MinDiskBytes,
    long MinBandwidthBytesPerSec,
    int RequiredCpuSlots,
    int RequiredHttpSlots,
    int RequiredAssetSlots,
    int RequiredBrowserSlots,
    TimeSpan ReservationTtl,
    string? RequiredProtocolVersion = null);

/// <summary>
/// Durable TTL-bounded capacity reservation preventing concurrent coordinators from over-allocating a single Worker snapshot
/// (TECHNICAL-SPEC.md §12.3.3).
/// </summary>
public sealed record PlacementReservation(
    string ReservationId,
    string RequestId,
    WorkerId WorkerId,
    long WorkerIncarnation,
    string PoolId,
    long ReservedMemoryBytes,
    long ReservedDiskBytes,
    long ReservedBandwidthBytesPerSec,
    int ReservedCpuSlots,
    int ReservedHttpSlots,
    int ReservedAssetSlots,
    int ReservedBrowserSlots,
    PolicyRevision PolicyRevision,
    DateTimeOffset ExpiresAtUtc,
    bool Bound,
    DateTimeOffset? BoundAtUtc);

/// <summary>
/// Durable journal record tracking a graceful or forced partition ownership rebalance operation (TECHNICAL-SPEC.md §12.4, R15).
/// </summary>
public sealed record RebalanceOperationRecord(
    string OperationId,
    PartitionId PartitionId,
    WorkerId? OldOwnerId,
    WorkerId? NewOwnerId,
    long OldEpoch,
    long NewEpoch,
    RebalancePhase Phase,
    bool IsForced,
    string? CheckpointJson,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>
/// Durable cross-shard task transfer envelope relayed from source shard <see cref="IOutboxStore"/> to target shard
/// <see cref="IInboxStore"/> and <see cref="IFrontierStore"/> without distributed two-phase commit (TECHNICAL-SPEC.md §12.6).
/// </summary>
public sealed record CrossShardTransferEnvelope(
    string TransferId,
    ShardId SourceShardId,
    ShardId TargetShardId,
    PartitionId PartitionId,
    long RouteVersion,
    TenantId TenantId,
    string SourceId,
    string CanonicalKeyHex,
    string TaskSpecJson,
    EventId OutboxEventId,
    DateTimeOffset CreatedAtUtc,
    RunId? RunId = null,
    string? DedupScope = null,
    string? AuthorizationScope = null,
    int NormalizerVersion = CanonicalTaskKeyBuilder.CurrentVersion);

/// <summary>
/// Elastic scaling recommendation action produced per resource pool (TECHNICAL-SPEC.md §12.4).
/// </summary>
public enum ElasticScaleAction
{
    /// <summary>Maintain current worker count due to deadband, cooldown, or matching capacity.</summary>
    Hold = 0,

    /// <summary>Increase worker count up to configured step and bottleneck ceilings.</summary>
    ScaleUp = 1,

    /// <summary>Decrease worker count gracefully down to configured step and minimum floor.</summary>
    ScaleDown = 2,
}

/// <summary>
/// Inputs to the per-pool elastic scaling formula incorporating backlog cost, arrival rate, downstream bottlenecks,
/// hysteresis deadbands, cooldowns, and maximum step size (TECHNICAL-SPEC.md §12.4).
/// </summary>
public sealed record ElasticScaleInput(
    string PoolId,
    int CurrentWorkers,
    double ReadyCost,
    double TargetClearSeconds,
    double ArrivalCostPerSec,
    double SustainableCostPerWorkerSec,
    int SourceQuotaCeiling,
    int DbCommitCeiling,
    int ObjectStoreCeiling,
    int GlobalMaxWorkers,
    int MinWorkers,
    int MaxScaleStep,
    double ScaleUpHysteresisRatio,
    double ScaleDownHysteresisRatio,
    TimeSpan CooldownWindow,
    DateTimeOffset? LastScaleActionAtUtc,
    DateTimeOffset NowUtc);

/// <summary>
/// Deterministic elastic scaling decision including unconstrained requirement, bottleneck attribution, and rationale
/// (TECHNICAL-SPEC.md §12.4).
/// </summary>
public sealed record ElasticScaleDecision(
    int DesiredWorkers,
    int UnconstrainedNeeded,
    string LimitingBottleneck,
    ElasticScaleAction Action,
    string Reason);

/// <summary>
/// Exception thrown when a worker attempts to register or mutate cluster membership using a stale incarnation number
/// (TECHNICAL-SPEC.md §12.3.2, W16).
/// </summary>
public sealed class StaleIncarnationException : InvalidOperationException
{
    /// <summary>Initializes a new instance of <see cref="StaleIncarnationException"/>.</summary>
    public StaleIncarnationException()
        : base("Worker incarnation is stale.")
    {
    }

    /// <summary>Initializes a new instance of <see cref="StaleIncarnationException"/> with a custom message.</summary>
    public StaleIncarnationException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of <see cref="StaleIncarnationException"/> with a message and inner exception.</summary>
    public StaleIncarnationException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Initializes a new instance of <see cref="StaleIncarnationException"/> with diagnostic incarnation values.</summary>
    public StaleIncarnationException(WorkerId workerId, long attemptedIncarnation, long currentIncarnation)
        : base($"Stale incarnation for worker '{workerId}': attempted {attemptedIncarnation}, current authoritative incarnation is {currentIncarnation}.")
    {
        WorkerId = workerId;
        AttemptedIncarnation = attemptedIncarnation;
        CurrentIncarnation = currentIncarnation;
    }

    /// <summary>Gets the target worker identifier.</summary>
    public WorkerId WorkerId { get; }

    /// <summary>Gets the rejected stale incarnation number.</summary>
    public long AttemptedIncarnation { get; }

    /// <summary>Gets the current authoritative incarnation number persisted in cluster state.</summary>
    public long CurrentIncarnation { get; }
}
