using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Registered worker incarnation metadata and telemetry sequence (TECHNICAL-SPEC.md §12.3.2).
/// </summary>
public sealed record WorkerRegistration(
    WorkerId WorkerId,
    long Incarnation,
    WorkerState State,
    string Zone,
    IReadOnlyList<string> Capabilities,
    IReadOnlyList<PackageVersionKey> PluginVersions,
    DateTimeOffset LastSeenUtc,
    long TelemetrySequence);

/// <summary>
/// Authoritative virtual partition ownership lease with monotonic owner epoch (TECHNICAL-SPEC.md §12.3.2, R15).
/// </summary>
public sealed record PartitionLease(
    PartitionId PartitionId,
    ShardId ShardId,
    long RouteVersion,
    WorkerId? OwnerId,
    long OwnerEpoch,
    DateTimeOffset LeaseUntilUtc,
    RebalancePhase Phase);

/// <summary>
/// Cluster membership, partition ownership, and lease coordination contract (TECHNICAL-SPEC.md §12.3–§12.4).
/// </summary>
public interface IClusterCoordinator
{
    /// <summary>Registers a worker incarnation and its installed plugin versions.</summary>
    ValueTask<WorkerRegistration> RegisterWorkerAsync(WorkerRegistration registration, CancellationToken ct = default);

    /// <summary>Records a monotonic worker heartbeat, rejecting stale incarnations or sequences.</summary>
    ValueTask<bool> HeartbeatAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        CancellationToken ct = default);

    /// <summary>Attempts to acquire ownership of an expired or released partition, incrementing its owner epoch.</summary>
    ValueTask<PartitionLease?> TryAcquirePartitionAsync(
        PartitionId partitionId,
        WorkerId ownerId,
        TimeSpan leaseDuration,
        CancellationToken ct = default);

    /// <summary>Renews an existing partition lease verifying owner and monotonic epoch.</summary>
    ValueTask<bool> RenewPartitionAsync(
        PartitionId partitionId,
        WorkerId ownerId,
        long ownerEpoch,
        TimeSpan leaseDuration,
        CancellationToken ct = default);

    /// <summary>Lists registered workers.</summary>
    ValueTask<IReadOnlyList<WorkerRegistration>> ListWorkersAsync(CancellationToken ct = default);

    /// <summary>Lists authoritative partition leases.</summary>
    ValueTask<IReadOnlyList<PartitionLease>> ListPartitionsAsync(CancellationToken ct = default);
}

/// <summary>
/// Versioned virtual-partition to physical-shard router ensuring deterministic dedup key ownership (TECHNICAL-SPEC.md §12.6).
/// </summary>
public interface IShardRouter
{
    /// <summary>Gets the active routing manifest version.</summary>
    long RouteVersion { get; }

    /// <summary>Deterministically maps a task's tenant, source, and canonical key to a stable virtual <see cref="PartitionId"/>.</summary>
    PartitionId ResolvePartition(TenantId tenantId, string sourceId, ReadOnlySpan<byte> canonicalKey);

    /// <summary>Maps a virtual <see cref="PartitionId"/> to its authoritative physical <see cref="ShardId"/>.</summary>
    ShardId ResolveShard(PartitionId partitionId);
}

/// <summary>
/// Authoritative Run control record (TECHNICAL-SPEC.md §5.1, §13.1).
/// </summary>
public sealed record RunRecord(
    RunId RunId,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    PackageVersionKey PackageVersion,
    RunState State,
    PolicyRevision Revision,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? StartedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    bool IsContinuous);

/// <summary>
/// Authoritative Operation Invocation correlation record linking an external API call to a Run and root Task (Design 01 §1, §13.1).
/// </summary>
public sealed record InvocationRecord(
    InvocationId InvocationId,
    RunId RunId,
    GlobalTaskId RootTaskId,
    SpiderId SpiderId,
    string OperationId,
    TaskState State,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    ReadOnlyMemory<byte> ResultPayloadUtf8,
    string? ErrorSummary = null);

/// <summary>
/// Historical audit record of a single Task Attempt (TECHNICAL-SPEC.md §5.1, §13.1).
/// </summary>
public sealed record AttemptRecord(
    GlobalTaskId TaskId,
    AttemptEpoch LeaseEpoch,
    WorkerId WorkerId,
    TaskState ResultingState,
    ErrorCategory ErrorCategory,
    string? ErrorSummary,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>
/// Idempotent request to create and start a Run pinned to a specific Spider package version (TECHNICAL-SPEC.md §13.1).
/// </summary>
public sealed record CreateRunRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    PackageVersionKey PackageVersion,
    string IdempotencyKey,
    bool IsContinuous = false,
    IReadOnlyList<TaskSpec>? InitialTasks = null);

/// <summary>
/// Idempotent request to invoke a registered public <c>[SpiderOperation]</c> through the unified Runtime (TECHNICAL-SPEC.md §13.1).
/// </summary>
public sealed record InvokeOperationRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string OperationId,
    ReadOnlyMemory<byte> InputPayloadUtf8,
    int InputSchemaVersion,
    string IdempotencyKey,
    TimeSpan? SyncWaitTimeout = null);

/// <summary>
/// Control-plane Run lifecycle controller contract (TECHNICAL-SPEC.md §4.2, §5.1, §13.1).
/// </summary>
public interface IRunController
{
    /// <summary>Creates a new Run idempotently pinned to a specific Spider package version.</summary>
    ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default);

    /// <summary>Retrieves a Run record by identifier, or <see langword="null"/> if not found.</summary>
    ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default);

    /// <summary>Dynamically submits additional tasks to an active Run.</summary>
    ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitTasksAsync(
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> tasks,
        CancellationToken ct = default);

    /// <summary>Initiates a durable pause command with expected revision fencing.</summary>
    ValueTask<RunRecord> PauseRunAsync(
        RunId runId,
        PauseMode mode,
        PolicyRevision expectedRevision,
        CancellationToken ct = default);

    /// <summary>Resumes a paused Run under a new policy revision.</summary>
    ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default);

    /// <summary>Initiates hard cancellation fencing on a Run.</summary>
    ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        PolicyRevision expectedRevision,
        CancellationToken ct = default);

    /// <summary>Gets authoritative progress counters for a Run.</summary>
    ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default);
}

/// <summary>
/// External embedded or remote client contract used by CLI, tests, third-party apps, and Platform (TECHNICAL-SPEC.md §4.2, §13.1).
/// </summary>
public interface IRuntimeClient
{
    /// <summary>Invokes a registered Spider Operation through the unified Runtime.</summary>
    ValueTask<InvocationRecord> InvokeOperationAsync(InvokeOperationRequest request, CancellationToken ct = default);

    /// <summary>Queries an invocation record by ID.</summary>
    ValueTask<InvocationRecord?> GetInvocationAsync(InvocationId invocationId, CancellationToken ct = default);

    /// <summary>Queries attempt history for a specific task.</summary>
    ValueTask<IReadOnlyList<AttemptRecord>> GetTaskAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Creates a new Run.</summary>
    ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default);

    /// <summary>Retrieves a Run record.</summary>
    ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default);

    /// <summary>Pauses an active Run.</summary>
    ValueTask<RunRecord> PauseRunAsync(RunId runId, PauseMode mode, PolicyRevision expectedRevision, CancellationToken ct = default);

    /// <summary>Resumes a paused Run.</summary>
    ValueTask<RunRecord> ResumeRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default);

    /// <summary>Cancels a Run.</summary>
    ValueTask<RunRecord> CancelRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default);

    /// <summary>Gets progress counters for a Run.</summary>
    ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default);
}
