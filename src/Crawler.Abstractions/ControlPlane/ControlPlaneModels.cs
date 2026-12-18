using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.ControlPlane;

/// <summary>
/// Execution role of a <c>Crawler.Host</c> process sharing the single framework binary (TECHNICAL-SPEC.md §13.1, §13.4).
/// </summary>
public enum HostRole
{
    /// <summary>Runs API/gRPC/SSE control plane, Trigger Engine coordinator, and Task Worker loops in one process.</summary>
    All = 0,

    /// <summary>Runs only the external HTTP REST, SSE, and gRPC API surface without claiming tasks or triggering schedules.</summary>
    Api = 1,

    /// <summary>Runs schedule triggers, cluster reconciliation, and control-plane coordination without claiming worker tasks.</summary>
    Coordinator = 2,

    /// <summary>Runs task claim/execution/commit loops without external API ingress or schedule trigger evaluation.</summary>
    Worker = 3,
}

/// <summary>
/// Queryable correlation record mapping an external <c>/invoke</c> call to its authoritative durable <see cref="RunId"/>
/// and root <see cref="GlobalTaskId"/> (Design 09 §1). Authoritative status, result, and error are ALWAYS derived live
/// from <c>Run</c> + <c>Task</c> + <c>Result</c> + <c>Attempt</c> — never stored as an independent truth here.
/// </summary>
public sealed record InvocationLink(
    InvocationId InvocationId,
    TenantId TenantId,
    SpiderId SpiderId,
    string SpiderVersion,
    string PackageContentHash,
    string OperationName,
    RunId RunId,
    GlobalTaskId TaskId,
    string? BusinessKey,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Outcome of atomically claiming a write <c>Idempotency-Key</c> scoped by tenant and normalized route (TECHNICAL-SPEC.md §13.1).
/// </summary>
public enum IdempotencyClaimOutcome
{
    /// <summary>Caller uniquely claimed the key and should execute the mutation then call completion.</summary>
    Claimed = 0,

    /// <summary>Identical key and identical SHA-256 request body already completed; caller must replay stored response.</summary>
    Replay = 1,

    /// <summary>Same key was previously submitted with a DIFFERENT SHA-256 request body; caller MUST return 409 Conflict.</summary>
    Conflict = 2,

    /// <summary>Identical key and body are currently executing concurrently on another request.</summary>
    InProgress = 3,
}

/// <summary>
/// Durable idempotency record keyed by (<see cref="TenantId"/>, <see cref="ScopeKey"/>, <see cref="IdempotencyKey"/>).
/// </summary>
public sealed record IdempotencyEntry(
    string TenantId,
    string ScopeKey,
    string IdempotencyKey,
    string RequestBodySha256,
    int StatusCode,
    string? ResponseJson,
    bool Completed,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Result of attempting to atomically claim an <see cref="IdempotencyEntry"/>.
/// </summary>
public sealed record IdempotencyClaimResult(
    IdempotencyClaimOutcome Outcome,
    IdempotencyEntry? ExistingEntry = null);

/// <summary>
/// Lifecycle state of an asynchronous control-plane operation (pause/resume/cancel/version/worker drain) (§13.1).
/// Strictly distinguishes <see cref="Accepted"/>/<see cref="Running"/> from <see cref="Completed"/>.
/// </summary>
public enum ControlOperationState
{
    /// <summary>Command has been durably accepted and persisted.</summary>
    Accepted = 0,

    /// <summary>Command barrier is actively converging (e.g., GracefulDrain waiting for active leases to finish).</summary>
    Running = 1,

    /// <summary>Command barrier completed durably.</summary>
    Completed = 2,

    /// <summary>Command failed or timed out without converging.</summary>
    Failed = 3,
}

/// <summary>
/// Durable auditable control-plane operation record queryable via <c>GET /v1/operations/{id}</c> (§13.1).
/// </summary>
public sealed record ControlOperationRecord(
    string OperationId,
    TenantId TenantId,
    string Kind,
    string TargetId,
    ControlOperationState State,
    long? ExpectedRevision,
    long? AppliedRevision,
    string? Summary,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>
/// Enriched authoritative result projection over <c>runtime.result</c> joined with owning Run/Task metadata (§13.1, Design 09 §2).
/// </summary>
public sealed record ControlResultRecord(
    string ResultId,
    long ResultSequence,
    RunId RunId,
    GlobalTaskId TaskId,
    TenantId TenantId,
    string SourceId,
    string? OperationName,
    string? BusinessKey,
    string SpiderVersion,
    string SchemaRef,
    string PayloadJson,
    string? ContentSha256,
    int PayloadBytes,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Monotonically sequenced durable Run event record streamed via SSE (<c>Last-Event-ID</c>) and gRPC <c>WatchRunEvents</c> (§13.1).
/// </summary>
public sealed record RunEventRecord(
    long EventSeq,
    RunId RunId,
    TenantId TenantId,
    string EventType,
    string PayloadJson,
    DateTimeOffset OccurredAtUtc);

/// <summary>
/// Cursor-paginated result of querying Run events with explicit retention-horizon detection for SSE/gRPC resync (§13.1).
/// </summary>
public sealed record RunEventPage(
    IReadOnlyList<RunEventRecord> Events,
    long? EarliestAvailableSeq,
    long LatestSeq,
    bool ResyncRequired);

/// <summary>
/// External delivery target type for an event subscription (§13.1).
/// </summary>
public enum SubscriptionTargetKind
{
    /// <summary>HTTP(S) Webhook endpoint validated against SSRF policy.</summary>
    Webhook = 0,

    /// <summary>RabbitMQ exchange/routing-key target.</summary>
    RabbitMq = 1,

    /// <summary>Kafka topic target.</summary>
    Kafka = 2,
}

/// <summary>
/// Auditable delivery status for a single event sent to a subscription (§13.1).
/// </summary>
public enum SubscriptionDeliveryStatus
{
    /// <summary>Delivery has been queued and has not completed yet.</summary>
    Pending = 0,

    /// <summary>Target confirmed receipt.</summary>
    Delivered = 1,

    /// <summary>Delivery attempt failed transiently and may be retried.</summary>
    Failed = 2,

    /// <summary>Delivery permanently failed or exhausted retries.</summary>
    DeadLettered = 3,
}

/// <summary>
/// Durable tenant-scoped event subscription record (§13.1).
/// </summary>
public sealed record SubscriptionRecord(
    string SubscriptionId,
    TenantId TenantId,
    SubscriptionTargetKind TargetKind,
    string TargetAddress,
    IReadOnlyList<string> EventTypes,
    string? SecretRef,
    bool Enabled,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Auditable delivery attempt record for <c>GET /v1/subscriptions/{id}/deliveries</c> (§13.1).
/// </summary>
public sealed record SubscriptionDeliveryRecord(
    string DeliveryId,
    string SubscriptionId,
    TenantId TenantId,
    long EventSeq,
    int AttemptCount,
    SubscriptionDeliveryStatus Status,
    int? LastStatusCode,
    string? LastError,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? DeliveredAtUtc,
    string? EventType = null,
    string? PayloadJson = null,
    DateTimeOffset? NextAttemptAtUtc = null);

/// <summary>
/// Cluster worker node registration and liveness projection for <c>GET /v1/workers</c> (§13.1).
/// </summary>
public sealed record WorkerNodeView(
    WorkerId WorkerId,
    long Incarnation,
    WorkerState State,
    string Role,
    string Zone,
    IReadOnlyList<string> Capabilities,
    IReadOnlyList<string> PluginVersions,
    DateTimeOffset LastSeenUtc,
    long TelemetrySequence);

/// <summary>
/// Cluster virtual partition ownership projection for <c>GET /v1/partitions</c> (§13.1).
/// </summary>
public sealed record PartitionOwnershipView(
    PartitionId PartitionId,
    ShardId ShardId,
    long RouteVersion,
    WorkerId? OwnerId,
    long OwnerEpoch,
    DateTimeOffset? LeaseUntilUtc,
    RebalancePhase Phase);

/// <summary>
/// Authoritative Run view projected from <c>runtime.run</c> for REST/gRPC responses (§13.1).
/// </summary>
public sealed record RunView(
    RunId RunId,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string PackageId,
    string SpiderVersion,
    string PackageContentHash,
    string PackageSchemaHash,
    RunState State,
    PauseMode? PauseMode,
    PolicyRevision Revision,
    bool IsContinuous,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? StartedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative Task view projected from <c>runtime.task</c> joined with <c>runtime.run</c> (§13.1, Design 09 §1).
/// </summary>
public sealed record TaskView(
    GlobalTaskId TaskId,
    RunId RunId,
    TenantId TenantId,
    PartitionId PartitionId,
    SpiderId SpiderId,
    string SpiderVersion,
    TaskKind TaskKind,
    string? OperationName,
    string? HandlerName,
    string SourceId,
    string? BusinessKey,
    TaskState State,
    long LeaseEpoch,
    WorkerId? LeaseOwner,
    DateTimeOffset? LeaseUntilUtc,
    DateTimeOffset AvailableAtUtc,
    int AttemptCount,
    int MaxAttempts,
    GlobalTaskId? ParentTaskId,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative immutable Task Attempt audit view for <c>GET /v1/tasks/{id}/attempts</c> (§13.1, Design 09 §1).
/// </summary>
public sealed record TaskAttemptView(
    GlobalTaskId TaskId,
    long LeaseEpoch,
    RunId RunId,
    WorkerId WorkerId,
    TaskState ResultingState,
    ErrorCategory ErrorCategory,
    string? ErrorSummary,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    double? DurationMs);

/// <summary>
/// Keyset-paginated multi-dimensional task query filter enforcing tenant isolation (Design 09 §1).
/// </summary>
public sealed record ControlTaskQueryFilter(
    TenantId? TenantId = null,
    RunId? RunId = null,
    string? BusinessKey = null,
    string? SourceId = null,
    string? OperationName = null,
    TaskState? State = null,
    GlobalTaskId? AfterTaskId = null,
    int Limit = 100);

/// <summary>
/// Keyset-paginated multi-dimensional result query filter enforcing tenant isolation (Design 09 §1–§2).
/// </summary>
public sealed record ControlResultQueryFilter(
    TenantId? TenantId = null,
    RunId? RunId = null,
    GlobalTaskId? TaskId = null,
    string? BusinessKey = null,
    string? SourceId = null,
    string? OperationName = null,
    long? AfterSequence = null,
    int Limit = 100);

/// <summary>
/// Uniform keyset-paginated response envelope (§13.1).
/// </summary>
public sealed record PagedResult<T>(
    IReadOnlyList<T> Items,
    string? NextCursor,
    bool HasMore);

/// <summary>
/// Authenticated tenant identity and authorization scopes attached to every REST and gRPC request (§13.3).
/// </summary>
public sealed record TenantPrincipal(
    string TenantId,
    string Subject,
    IReadOnlySet<string> Scopes,
    bool IsOperator)
{
    /// <summary>Gets the strongly typed <see cref="Identifiers.TenantId"/>.</summary>
    public TenantId TypedTenantId => new(TenantId);

    /// <summary>Returns <see langword="true"/> when this principal can access resources owned by <paramref name="ownerTenantId"/>.</summary>
    public bool CanAccessTenant(TenantId ownerTenantId) =>
        IsOperator || string.Equals(TenantId, ownerTenantId.Value, StringComparison.Ordinal);

    /// <summary>Returns <see langword="true"/> when this principal can access resources owned by <paramref name="ownerTenantId"/>.</summary>
    public bool CanAccessTenant(string ownerTenantId) =>
        IsOperator || string.Equals(TenantId, ownerTenantId, StringComparison.Ordinal);

    /// <summary>Returns <see langword="true"/> when this principal holds <paramref name="scope"/> or is an operator.</summary>
    public bool HasScope(string scope) =>
        IsOperator || Scopes.Contains("*") || Scopes.Contains(scope);
}
