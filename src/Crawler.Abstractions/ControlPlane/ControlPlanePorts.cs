using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Abstractions.ControlPlane;

/// <summary>
/// Pure-abstractions tenant authentication port shared identically by REST, SSE, and gRPC control-plane ingress (§13.3).
/// </summary>
public interface ITenantAuthenticator
{
    /// <summary>
    /// Authenticates incoming request credentials (Bearer token or API key header).
    /// Returns <see langword="null"/> when credentials are absent, malformed, expired, or invalid.
    /// </summary>
    ValueTask<TenantPrincipal?> AuthenticateAsync(
        string? authorizationHeader,
        string? apiKeyHeader,
        CancellationToken ct = default);
}

/// <summary>
/// Durable control-plane store contract backing idempotency keys, invocation correlation links,
/// asynchronous control operations, tenant-scoped BusinessKey/keyset queries, monotonic Run events,
/// subscriptions/deliveries, and worker/partition registry views (TECHNICAL-SPEC.md §13.1–§13.2, Design 09).
/// </summary>
public interface IControlPlaneStore
{
    /// <summary>Probes backing storage health for <c>/health/ready</c>.</summary>
    ValueTask<bool> ProbeHealthAsync(CancellationToken ct = default);

    /// <summary>
    /// Atomically claims (<paramref name="tenantId"/>, <paramref name="scopeKey"/>, <paramref name="idempotencyKey"/>)
    /// bound to <paramref name="requestBodySha256"/>. Returns <see cref="IdempotencyClaimOutcome.Conflict"/> if the key
    /// exists with a different SHA-256 body digest, or <see cref="IdempotencyClaimOutcome.Replay"/> if already completed.
    /// Incomplete claims older than <paramref name="inProgressClaimTtl"/> (default 60s) are atomically reclaimed so a
    /// host crash mid-flight never permanently bricks the idempotency key (WP09-06).
    /// </summary>
    ValueTask<IdempotencyClaimResult> TryClaimIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        string requestBodySha256,
        TimeSpan? inProgressClaimTtl = null,
        CancellationToken ct = default);

    /// <summary>Persists the completed HTTP/gRPC status code and serialized response JSON for a claimed idempotency key.</summary>
    ValueTask CompleteIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        int statusCode,
        string responseJson,
        CancellationToken ct = default);

    /// <summary>Releases an incomplete idempotency claim when validation fails before any durable state mutation.</summary>
    ValueTask ReleaseFailedIdempotencyAsync(
        string tenantId,
        string scopeKey,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>Persists an immutable invocation correlation record linking <see cref="InvocationLink.InvocationId"/> to Run/Task.</summary>
    ValueTask SaveInvocationLinkAsync(InvocationLink link, CancellationToken ct = default);

    /// <summary>Retrieves an invocation correlation link by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<InvocationLink?> GetInvocationLinkAsync(InvocationId invocationId, CancellationToken ct = default);

    /// <summary>Persists a new asynchronous control-plane operation record.</summary>
    ValueTask SaveControlOperationAsync(ControlOperationRecord operation, CancellationToken ct = default);

    /// <summary>Updates the convergence state and optional applied revision of an existing control operation.</summary>
    ValueTask UpdateControlOperationAsync(
        string operationId,
        ControlOperationState state,
        long? appliedRevision,
        string? summary,
        DateTimeOffset? completedAtUtc,
        CancellationToken ct = default);

    /// <summary>Retrieves a control operation by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default);

    /// <summary>Retrieves the authoritative <see cref="RunView"/> for <paramref name="runId"/>, or <see langword="null"/>.</summary>
    ValueTask<RunView?> GetRunViewAsync(RunId runId, CancellationToken ct = default);

    /// <summary>Lists Runs currently in <see cref="RunState.Running"/> or <see cref="RunState.Pausing"/> state in keyset order for fair worker polling (WP09-07).</summary>
    ValueTask<IReadOnlyList<RunView>> ListActiveRunsAsync(int limit = 256, string? afterRunId = null, CancellationToken ct = default);

    /// <summary>Retrieves an authoritative <see cref="TaskView"/> by <paramref name="taskId"/>, or <see langword="null"/>.</summary>
    ValueTask<TaskView?> GetTaskViewAsync(GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Queries authoritative tasks with tenant/Run/BusinessKey/Source/Operation/State filters and keyset cursor pagination.</summary>
    ValueTask<PagedResult<TaskView>> QueryTasksAsync(ControlTaskQueryFilter filter, CancellationToken ct = default);

    /// <summary>Queries immutable attempt history for <paramref name="taskId"/> ordered by monotonic lease epoch.</summary>
    ValueTask<IReadOnlyList<TaskAttemptView>> QueryTaskAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default);

    /// <summary>Queries persisted business results with tenant/Run/Task/BusinessKey/Source/Operation filters and keyset cursor pagination.</summary>
    ValueTask<PagedResult<ControlResultRecord>> QueryResultsAsync(ControlResultQueryFilter filter, CancellationToken ct = default);

    /// <summary>Retrieves a single persisted result by its monotonic sequence ID, or <see langword="null"/>.</summary>
    ValueTask<ControlResultRecord?> GetResultByIdAsync(long resultSequence, CancellationToken ct = default);

    /// <summary>Appends a monotonically sequenced durable Run event for SSE and gRPC streaming.</summary>
    ValueTask<RunEventRecord> AppendRunEventAsync(
        RunId runId,
        TenantId tenantId,
        string eventType,
        string payloadJson,
        CancellationToken ct = default);

    /// <summary>
    /// Queries durable Run events strictly after <paramref name="afterEventSeq"/> with explicit retention-horizon detection.
    /// Sets <see cref="RunEventPage.ResyncRequired"/> to <see langword="true"/> when <paramref name="afterEventSeq"/>
    /// precedes retained events (client cursor expired).
    /// </summary>
    ValueTask<RunEventPage> QueryRunEventsAsync(
        RunId runId,
        long afterEventSeq,
        int limit = 200,
        CancellationToken ct = default);

    /// <summary>
    /// Prunes Run events strictly older than <paramref name="keepFromEventSeq"/> and advances the retained horizon
    /// so stale SSE/gRPC cursors deterministically receive a <c>resync_required</c> signal.
    /// </summary>
    ValueTask<int> PruneRunEventsBeforeAsync(RunId runId, long keepFromEventSeq, CancellationToken ct = default);

    /// <summary>Persists a new tenant-scoped event subscription.</summary>
    ValueTask<SubscriptionRecord> CreateSubscriptionAsync(SubscriptionRecord subscription, CancellationToken ct = default);

    /// <summary>Retrieves a subscription by identifier, or <see langword="null"/> if absent.</summary>
    ValueTask<SubscriptionRecord?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default);

    /// <summary>Lists subscriptions optionally filtered by tenant and enabled flag.</summary>
    ValueTask<IReadOnlyList<SubscriptionRecord>> ListSubscriptionsAsync(
        TenantId? tenantId = null,
        bool enabledOnly = false,
        CancellationToken ct = default);

    /// <summary>Inserts or updates an auditable subscription delivery record.</summary>
    ValueTask<SubscriptionDeliveryRecord> RecordDeliveryAsync(
        SubscriptionDeliveryRecord delivery,
        CancellationToken ct = default);

    /// <summary>Queries auditable delivery records for <paramref name="subscriptionId"/> in keyset order.</summary>
    ValueTask<PagedResult<SubscriptionDeliveryRecord>> QueryDeliveriesAsync(
        string subscriptionId,
        string? afterDeliveryId = null,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically claims up to <paramref name="limit"/> due pending/retrying deliveries belonging strictly to enabled
    /// <see cref="SubscriptionTargetKind.Webhook"/> subscriptions and bumps <c>next_attempt_at</c> by
    /// <paramref name="claimLease"/> within the same transaction so concurrent coordinator replicas never dispatch
    /// duplicates and Kafka/RabbitMQ/disabled subscriptions never starve active webhooks (WP09-R2-01).
    /// </summary>
    ValueTask<IReadOnlyList<SubscriptionDeliveryRecord>> ClaimDueWebhookDeliveriesAsync(
        DateTimeOffset nowUtc,
        TimeSpan claimLease,
        int limit = 64,
        CancellationToken ct = default);

    /// <summary>Registers or refreshes a worker node incarnation and telemetry heartbeat.</summary>
    ValueTask UpsertWorkerNodeAsync(WorkerNodeView worker, CancellationToken ct = default);

    /// <summary>Retrieves a worker node view by identifier, or <see langword="null"/>.</summary>
    ValueTask<WorkerNodeView?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default);

    /// <summary>Lists all registered cluster worker nodes.</summary>
    ValueTask<IReadOnlyList<WorkerNodeView>> ListWorkersAsync(CancellationToken ct = default);

    /// <summary>Transitions the authoritative state of <paramref name="workerId"/> (e.g., to <see cref="WorkerState.Draining"/>).</summary>
    ValueTask<WorkerNodeView?> SetWorkerStateAsync(WorkerId workerId, WorkerState state, CancellationToken ct = default);

    /// <summary>Registers or updates virtual partition ownership metadata.</summary>
    ValueTask UpsertPartitionOwnershipAsync(PartitionOwnershipView partition, CancellationToken ct = default);

    /// <summary>Lists authoritative cluster partition ownership views.</summary>
    ValueTask<IReadOnlyList<PartitionOwnershipView>> ListPartitionsAsync(CancellationToken ct = default);
}
