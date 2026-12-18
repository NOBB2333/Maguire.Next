using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.Cluster;

/// <summary>
/// Authoritative persistent cluster coordination contract extending <see cref="IClusterCoordinator"/> with full
/// Worker node descriptors, versioned routing manifests, durable rebalance journals, and atomic capacity reservations
/// (TECHNICAL-SPEC.md §12.3–§12.6, R07, R15, W15, W16).
/// </summary>
public interface IClusterStateStore : IClusterCoordinator
{
    /// <summary>
    /// Registers a Worker node incarnation, rejecting stale incarnations strictly below the persisted incarnation
    /// and cleanly initializing newer incarnations.
    /// </summary>
    ValueTask<WorkerNodeDescriptor> RegisterWorkerNodeAsync(
        WorkerNodeDescriptor descriptor,
        CancellationToken ct = default);

    /// <summary>
    /// Records a monotonic Worker heartbeat with live capacity telemetry, rejecting stale incarnations,
    /// non-monotonic telemetry sequences, terminal incarnations, or illegal <see cref="WorkerStateMachine"/> transitions.
    /// Atomically preserves an authoritative <see cref="WorkerState.Draining"/> state when a routine
    /// <see cref="WorkerState.Active"/> heartbeat arrives.
    /// </summary>
    ValueTask<bool> HeartbeatNodeAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        WorkerCapacitySnapshot capacity,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically records a monotonic Worker heartbeat with live capacity telemetry and returns both acceptance and
    /// the persisted authoritative <see cref="WorkerState"/> (so routine <see cref="WorkerState.Active"/> heartbeats
    /// never revert <see cref="WorkerState.Draining"/> and callers observe <c>Draining</c> with zero TOCTOU race).
    /// </summary>
    ValueTask<WorkerHeartbeatResult> HeartbeatNodeWithStateAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        WorkerCapacitySnapshot capacity,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions a Worker incarnation to <paramref name="targetState"/> validated by <see cref="WorkerStateMachine"/>,
    /// verifying <paramref name="expectedIncarnation"/>.
    /// </summary>
    ValueTask<WorkerNodeDescriptor?> TransitionWorkerStateAsync(
        WorkerId workerId,
        long expectedIncarnation,
        WorkerState targetState,
        CancellationToken ct = default);

    /// <summary>
    /// Durably records a validated drain checkpoint payload against the Worker incarnation's metadata labels,
    /// returning <see langword="false"/> if the worker is absent, incarnation is stale, or state is terminal.
    /// </summary>
    ValueTask<bool> RecordWorkerCheckpointAsync(
        WorkerId workerId,
        long expectedIncarnation,
        string checkpointJson,
        CancellationToken ct = default);

    /// <summary>
    /// Marks non-terminal Workers (<see cref="WorkerState.Joining"/>, <see cref="WorkerState.Active"/>,
    /// <see cref="WorkerState.Draining"/>) whose heartbeat exceeds <paramref name="heartbeatTimeout"/> as
    /// <see cref="WorkerState.Expired"/> via <see cref="WorkerStateMachine"/>.
    /// </summary>
    ValueTask<int> ExpireStaleWorkersAsync(
        TimeSpan heartbeatTimeout,
        CancellationToken ct = default);

    /// <summary>Lists all registered Worker node descriptors including capacity telemetry and labels.</summary>
    ValueTask<IReadOnlyList<WorkerNodeDescriptor>> ListWorkerNodesAsync(CancellationToken ct = default);

    /// <summary>Retrieves a single Worker node descriptor by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<WorkerNodeDescriptor?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default);

    /// <summary>
    /// Persists a versioned <see cref="RoutingManifest"/> using monotonic <see cref="RoutingManifest.RouteVersion"/>
    /// compare-and-swap, returning <see langword="false"/> if a greater or equal version already exists.
    /// </summary>
    ValueTask<bool> SaveRoutingManifestAsync(RoutingManifest manifest, CancellationToken ct = default);

    /// <summary>Retrieves the highest-version persisted <see cref="RoutingManifest"/>, or <see langword="null"/> if none exists.</summary>
    ValueTask<RoutingManifest?> GetLatestRoutingManifestAsync(CancellationToken ct = default);

    /// <summary>Creates or updates an authoritative <see cref="PartitionLease"/> entry.</summary>
    ValueTask<PartitionLease> UpsertPartitionAsync(PartitionLease partition, CancellationToken ct = default);

    /// <summary>Retrieves an authoritative <see cref="PartitionLease"/> by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<PartitionLease?> GetPartitionAsync(PartitionId partitionId, CancellationToken ct = default);

    /// <summary>
    /// Initiates a durable graceful partition rebalance (<see cref="RebalancePhase.Active"/> -&gt;
    /// <see cref="RebalancePhase.Draining"/>), enforcing single active rebalance per partition and expected owner/epoch.
    /// </summary>
    ValueTask<RebalanceOperationRecord> BeginGracefulRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId expectedOldOwner,
        long expectedOldEpoch,
        WorkerId targetNewOwner,
        CancellationToken ct = default);

    /// <summary>
    /// Records the old owner's rebalance checkpoint (<see cref="RebalancePhase.Draining"/> -&gt;
    /// <see cref="RebalancePhase.Checkpointed"/>) verified against <paramref name="expectedEpoch"/>.
    /// </summary>
    ValueTask<RebalanceOperationRecord> CheckpointRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedEpoch,
        string checkpointJson,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically transfers partition ownership (<see cref="RebalancePhase.Checkpointed"/> -&gt;
    /// <see cref="RebalancePhase.OwnerTransferred"/>), incrementing <c>owner_epoch = owner_epoch + 1</c> and assigning
    /// <paramref name="newOwnerId"/> with a fresh authoritative lease.
    /// </summary>
    ValueTask<RebalanceOperationRecord> TransferPartitionOwnerAsync(
        string operationId,
        PartitionId partitionId,
        long expectedOldEpoch,
        WorkerId newOwnerId,
        TimeSpan newLeaseDuration,
        CancellationToken ct = default);

    /// <summary>
    /// Finalizes a graceful (<see cref="RebalancePhase.OwnerTransferred"/> -&gt; <see cref="RebalancePhase.Active"/>)
    /// or forced (<see cref="RebalancePhase.Recovering"/> -&gt; <see cref="RebalancePhase.Active"/>) rebalance operation.
    /// </summary>
    ValueTask<RebalanceOperationRecord> CompleteRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedNewEpoch,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically verifies an expired partition lease (or already <see cref="RebalancePhase.Expired"/>/<see cref="RebalancePhase.Fenced"/>),
    /// fences the old owner (<see cref="RebalancePhase.Expired"/> -&gt; <see cref="RebalancePhase.Fenced"/> -&gt;
    /// <see cref="RebalancePhase.Recovering"/>), increments <c>owner_epoch</c>, and assigns <paramref name="newOwnerId"/>.
    /// </summary>
    ValueTask<RebalanceOperationRecord> ForceFenceExpiredPartitionAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId newOwnerId,
        TimeSpan newLeaseDuration,
        CancellationToken ct = default);

    /// <summary>
    /// First durable step of forced takeover: verifies the partition lease expired (or is <see cref="RebalancePhase.Expired"/>),
    /// transitions to <see cref="RebalancePhase.Fenced"/>, and increments <c>owner_epoch = owner_epoch + 1</c> so the old
    /// owner is immediately fenced before recovery starts (R15).
    /// </summary>
    ValueTask<RebalanceOperationRecord> FenceExpiredPartitionAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId targetNewOwner,
        CancellationToken ct = default);

    /// <summary>
    /// Second durable step of forced takeover: transitions a fenced rebalance operation
    /// (<see cref="RebalancePhase.Fenced"/> -&gt; <see cref="RebalancePhase.Recovering"/>) and grants the new owner a lease
    /// to reclaim expired task leases before activating the partition (R15).
    /// </summary>
    ValueTask<RebalanceOperationRecord> BeginRecoveryPhaseAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId newOwnerId,
        TimeSpan newLeaseDuration,
        CancellationToken ct = default);

    /// <summary>Retrieves a rebalance operation journal record by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<RebalanceOperationRecord?> GetRebalanceOperationAsync(
        string operationId,
        CancellationToken ct = default);

    /// <summary>Lists rebalance operation records, optionally filtered by <paramref name="partitionId"/>.</summary>
    ValueTask<IReadOnlyList<RebalanceOperationRecord>> ListRebalanceOperationsAsync(
        PartitionId? partitionId = null,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically verifies worker liveness, fresh telemetry, and available capacity headroom subtracting all unexpired
    /// reservations for that worker incarnation, inserting an idempotent TTL reservation keyed by
    /// <see cref="PlacementRequest.RequestId"/> (TECHNICAL-SPEC.md §12.3.3).
    /// </summary>
    ValueTask<PlacementReservation?> TryReserveCapacityAsync(
        PlacementRequest request,
        WorkerId workerId,
        long workerIncarnation,
        PolicyRevision policyRevision,
        TimeSpan staleTelemetryThreshold,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently binds an unexpired capacity reservation, returning <see langword="null"/> if missing or expired.
    /// </summary>
    ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        CancellationToken ct = default);

    /// <summary>Releases a capacity reservation immediately, returning <see langword="true"/> if removed.</summary>
    ValueTask<bool> ReleaseReservationAsync(
        string reservationId,
        CancellationToken ct = default);
}
