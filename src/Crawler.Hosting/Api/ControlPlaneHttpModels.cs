using System.Text.Json;

namespace Crawler.Hosting.Api;

/// <summary>JSON DTO describing a Spider operation contract.</summary>
public sealed record OperationDto(
    string OperationId,
    string InputType,
    string OutputType,
    int SchemaVersion,
    bool IsPublic,
    string Idempotency,
    string? Description);

/// <summary>JSON DTO describing a registered Spider and its versions.</summary>
public sealed record SpiderSummaryDto(
    string SpiderId,
    string PackageId,
    string? ActiveVersion,
    string? ActiveContentHash,
    string State,
    IReadOnlyList<string> Capabilities,
    IReadOnlyList<SpiderVersionDto> Versions,
    IReadOnlyList<OperationDto> Operations);

/// <summary>JSON DTO describing a single installed version of a Spider package.</summary>
public sealed record SpiderVersionDto(
    string PackageId,
    string Version,
    string ContentHash,
    string State,
    DateTimeOffset UpdatedAtUtc,
    string? FailureReason);

/// <summary>JSON DTO returned by <c>GET /v1/spiders/{id}/operations</c>.</summary>
public sealed record SpiderOperationsResponseDto(
    string SpiderId,
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<OperationDto> Operations);

/// <summary>Request body for <c>POST /v1/spiders</c>.</summary>
public sealed record RegisterSpiderRequestDto(
    string PackagePath,
    bool AutoLoad = true,
    bool AutoActivate = false);

/// <summary>Request body for <c>POST /v1/spiders/{id}/versions/{version}/activate</c>.</summary>
public sealed record ActivateVersionRequestDto(
    string? ContentHash = null,
    bool ExclusiveSwitch = false);

/// <summary>Request body for <c>POST /v1/spiders/{id}/versions/{version}/unload</c>.</summary>
public sealed record UnloadVersionRequestDto(
    string? ContentHash = null,
    bool DeleteArtifact = false);

/// <summary>Request body for <c>POST /v1/spiders/{id}/operations/{operation}/invoke</c>.</summary>
public sealed record InvokeOperationRequestDto(
    JsonElement? Input = null,
    string? BusinessKey = null,
    string? SourceId = null,
    int? WaitTimeoutMs = null,
    int? MaxAttempts = null,
    string? Version = null,
    int InputSchemaVersion = 1);

/// <summary>Authorized result reference returned when a result payload exceeds <c>InlineResultMaxBytes</c>.</summary>
public sealed record ResultReferenceDto(
    string ResultId,
    string Url,
    string SchemaRef,
    int PayloadBytes,
    string? ContentSha256);

/// <summary>JSON DTO representing an authoritative live invocation status projected from Run + Task + Result + Attempt.</summary>
public sealed record InvocationResponseDto(
    string InvocationId,
    string RunId,
    string TaskId,
    string TenantId,
    string SpiderId,
    string SpiderVersion,
    string PackageContentHash,
    string OperationName,
    string? BusinessKey,
    string RunState,
    string TaskState,
    bool Completed,
    string PollUrl,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    JsonElement? Result,
    IReadOnlyList<JsonElement>? Results,
    ResultReferenceDto? ResultRef,
    bool InlineTruncated,
    string? ErrorCategory,
    string? ErrorSummary,
    int AttemptCount);

/// <summary>Single task input item inside <c>POST /v1/runs</c> or <c>POST /v1/runs/{id}/tasks</c>.</summary>
public sealed record SubmitTaskItemDto(
    string? TaskKind = null,
    string? OperationName = null,
    string? HandlerName = null,
    JsonElement? Input = null,
    string? Url = null,
    string? Method = null,
    string? BusinessKey = null,
    string? SourceId = null,
    string? Priority = null,
    string? DedupPolicy = null,
    int? MaxAttempts = null,
    DateTimeOffset? DueAtUtc = null,
    DateTimeOffset? DeadlineUtc = null,
    int InputSchemaVersion = 1);

/// <summary>Request body for <c>POST /v1/runs</c>.</summary>
public sealed record CreateRunRequestDto(
    string SpiderId,
    string? Version = null,
    string? SolutionId = null,
    bool IsContinuous = false,
    bool Seal = false,
    string? ProducerId = null,
    IReadOnlyList<SubmitTaskItemDto>? InitialTasks = null);

/// <summary>Request body for <c>POST /v1/runs/{id}/tasks</c>.</summary>
public sealed record SubmitRunTasksRequestDto(
    IReadOnlyList<SubmitTaskItemDto>? Tasks = null,
    bool Seal = false,
    string? ProducerId = null);

/// <summary>Per-item acknowledgment for batch task submission.</summary>
public sealed record TaskSubmissionAckDto(
    string? TaskId,
    string Status,
    bool Accepted,
    bool IsDuplicate,
    string? RejectionReason);

/// <summary>Response body for <c>POST /v1/runs/{id}/tasks</c>.</summary>
public sealed record SubmitRunTasksResponseDto(
    string RunId,
    int AcceptedCount,
    int DuplicateCount,
    int RejectedCount,
    bool ProducerSealed,
    IReadOnlyList<TaskSubmissionAckDto> Items);

/// <summary>Authoritative Run metadata DTO.</summary>
public sealed record RunResponseDto(
    string RunId,
    string TenantId,
    string SolutionId,
    string SpiderId,
    string PackageId,
    string SpiderVersion,
    string PackageContentHash,
    string State,
    string? PauseMode,
    long Revision,
    bool IsContinuous,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? StartedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>Authoritative honest Run progress DTO (never fabricates total completion percentage).</summary>
public sealed record RunProgressResponseDto(
    string RunId,
    string State,
    long Revision,
    long Discovered,
    long Admitted,
    long Duplicate,
    long Blocked,
    long Ready,
    long Leased,
    long Active,
    long RetryWait,
    long Succeeded,
    long Dead,
    long Cancelled,
    long Unexpanded,
    long TransferPending,
    DateTimeOffset? OldestReadyAtUtc,
    bool AllProducersSealed);

/// <summary>Authoritative Task DTO with string-encoded 64-bit TaskId.</summary>
public sealed record TaskResponseDto(
    string TaskId,
    string RunId,
    string TenantId,
    int PartitionId,
    string SpiderId,
    string SpiderVersion,
    string TaskKind,
    string? OperationName,
    string? HandlerName,
    string SourceId,
    string? BusinessKey,
    string State,
    long LeaseEpoch,
    string? LeaseOwner,
    DateTimeOffset? LeaseUntilUtc,
    DateTimeOffset AvailableAtUtc,
    int AttemptCount,
    int MaxAttempts,
    string? ParentTaskId,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>Authoritative immutable Task Attempt audit DTO.</summary>
public sealed record TaskAttemptResponseDto(
    string TaskId,
    long LeaseEpoch,
    string RunId,
    string WorkerId,
    string ResultingState,
    string ErrorCategory,
    string? ErrorSummary,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    double? DurationMs);

/// <summary>Authoritative persisted result DTO.</summary>
public sealed record ResultResponseDto(
    string ResultId,
    string RunId,
    string TaskId,
    string TenantId,
    string SourceId,
    string? OperationName,
    string? BusinessKey,
    string SpiderVersion,
    string SchemaRef,
    JsonElement Payload,
    string? ContentSha256,
    int PayloadBytes,
    DateTimeOffset CreatedAtUtc);

/// <summary>Keyset-paginated response envelope.</summary>
public sealed record PagedResponseDto<T>(
    IReadOnlyList<T> Items,
    string? NextCursor,
    bool HasMore);

/// <summary>Request body for <c>POST /v1/runs/{id}/pause</c>.</summary>
public sealed record PauseRunRequestDto(
    string Mode = "GracefulDrain",
    long? ExpectedRevision = null);

/// <summary>Request body for <c>POST /v1/runs/{id}/resume</c> and <c>/cancel</c>.</summary>
public sealed record RevisionControlRequestDto(
    long? ExpectedRevision = null);

/// <summary>Request body for <c>POST /v1/tasks/{id}/replay</c>.</summary>
public sealed record ReplayTaskRequestDto(
    int AdditionalAttempts = 1,
    string? AuditReason = null);

/// <summary>Response body for <c>POST /v1/tasks/{id}/replay</c>.</summary>
public sealed record ReplayTaskResponseDto(
    string TaskId,
    bool Replayed,
    string ResultingState,
    int NewMaxAttempts,
    string? RejectionReason);

/// <summary>Asynchronous control-plane operation status DTO.</summary>
public sealed record ControlOperationResponseDto(
    string OperationId,
    string TenantId,
    string Kind,
    string TargetId,
    string State,
    long? ExpectedRevision,
    long? AppliedRevision,
    string? Summary,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>Resource policy and live occupancy DTO for <c>GET/PATCH /v1/resource-policies/{scope}/{id}</c>.</summary>
public sealed record ResourcePolicySnapshotDto(
    string ScopeKind,
    string ScopeId,
    string ResourceKind,
    long Limit,
    long BurstCapacity,
    int WindowSeconds,
    long Revision,
    string EnforcementState,
    long InFlight,
    long FrozenInFlight,
    long Available,
    long Granted,
    string PrimaryWaitReason);

/// <summary>Response envelope for <c>GET /v1/resource-policies/{scope}/{id}</c>.</summary>
public sealed record ResourcePoliciesResponseDto(
    string ScopeKind,
    string ScopeId,
    long CatalogVersion,
    IReadOnlyList<ResourcePolicySnapshotDto> Policies);

/// <summary>Request body for <c>PATCH /v1/resource-policies/{scope}/{id}</c>.</summary>
public sealed record PatchResourcePolicyRequestDto(
    string ResourceKind,
    long Limit,
    long BurstCapacity = 0,
    int WindowSeconds = 1,
    long? ExpectedRevision = null);

/// <summary>Request body for <c>POST /v1/plans</c>.</summary>
public sealed record CreatePlanRequestDto(
    string? PlanId,
    string SpiderId,
    string? CronExpression = null,
    double? IntervalSeconds = null,
    string TimeZoneId = "UTC",
    bool Enabled = true,
    string MisfirePolicy = "Skip",
    string OverlapPolicy = "Forbid",
    int MaxCatchUpCount = 1,
    string ScheduleKind = "Cron",
    string? SolutionId = null,
    string? Version = null,
    DateTimeOffset? OneShotAtUtc = null,
    string? OperationName = null,
    JsonElement? Input = null);

/// <summary>Request body for <c>PATCH /v1/plans/{id}</c>.</summary>
public sealed record PatchPlanRequestDto(
    string? CronExpression = null,
    double? IntervalSeconds = null,
    string? TimeZoneId = null,
    bool? Enabled = null,
    string? MisfirePolicy = null,
    string? OverlapPolicy = null,
    int? MaxCatchUpCount = null,
    long? ExpectedRevision = null,
    string? OperationName = null,
    JsonElement? Input = null);

/// <summary>Durable schedule plan DTO.</summary>
public sealed record PlanResponseDto(
    string PlanId,
    string TenantId,
    string SpiderId,
    string ScheduleKind,
    string? CronExpression,
    double? IntervalSeconds,
    string TimeZoneId,
    bool Enabled,
    string MisfirePolicy,
    string OverlapPolicy,
    int MaxCatchUpCount,
    long Revision,
    DateTimeOffset? NextFireUtc,
    DateTimeOffset? LastFireUtc,
    string? ActiveRunId,
    string? EntryOperationName = null);

/// <summary>Request body for <c>POST /v1/subscriptions</c>.</summary>
public sealed record CreateSubscriptionRequestDto(
    string TargetKind,
    string TargetAddress,
    IReadOnlyList<string>? EventTypes = null,
    string? SecretRef = null,
    bool Enabled = true);

/// <summary>Durable subscription DTO.</summary>
public sealed record SubscriptionResponseDto(
    string SubscriptionId,
    string TenantId,
    string TargetKind,
    string TargetAddress,
    IReadOnlyList<string> EventTypes,
    string? SecretRef,
    bool Enabled,
    DateTimeOffset CreatedAtUtc);

/// <summary>Auditable subscription delivery DTO.</summary>
public sealed record SubscriptionDeliveryResponseDto(
    string DeliveryId,
    string SubscriptionId,
    string TenantId,
    long EventSeq,
    int AttemptCount,
    string Status,
    int? LastStatusCode,
    string? LastError,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? DeliveredAtUtc);

/// <summary>Worker node registry DTO.</summary>
public sealed record WorkerResponseDto(
    string WorkerId,
    long Incarnation,
    string State,
    string Role,
    string Zone,
    IReadOnlyList<string> Capabilities,
    IReadOnlyList<string> PluginVersions,
    DateTimeOffset LastSeenUtc,
    long TelemetrySequence);

/// <summary>Partition ownership DTO.</summary>
public sealed record PartitionResponseDto(
    int PartitionId,
    string ShardId,
    long RouteVersion,
    string? OwnerId,
    long OwnerEpoch,
    DateTimeOffset? LeaseUntilUtc,
    string Phase);

/// <summary>Request body for <c>POST /v1/dev/sessions</c>.</summary>
public sealed record CreateDevSessionRequestDto(
    string? DeveloperId = null,
    string? RequestedSessionId = null,
    int? TtlMinutes = null);

/// <summary>Development session DTO.</summary>
public sealed record DevSessionResponseDto(
    string SessionId,
    string TenantId,
    string DeveloperId,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset ExpiresAtUtc,
    int SequenceNumber,
    string? ActiveDevVersion,
    IReadOnlyList<string> InstalledDevVersions,
    bool IsExpired);

/// <summary>Request body for JSON package path staging on <c>POST /v1/dev/sessions/{id}/packages</c>.</summary>
public sealed record StageDevPackagePathRequestDto(
    string PackagePath);

/// <summary>Response body for <c>POST /v1/dev/sessions/{id}/packages</c>.</summary>
public sealed record DevPackageUploadResponseDto(
    string SessionId,
    bool Succeeded,
    string? PackageId,
    string? Version,
    string? ContentHash,
    double LoadMs,
    IReadOnlyList<string> Spiders,
    string? ErrorMessage);

/// <summary>Request body for <c>POST /v1/dev/sessions/{id}/invoke</c>.</summary>
public sealed record DevInvokeRequestDto(
    string SpiderId,
    string OperationName,
    JsonElement? Input = null,
    string? BusinessKey = null,
    string? SourceId = null);

/// <summary>Response body for <c>POST /v1/dev/sessions/{id}/invoke</c>.</summary>
public sealed record DevInvokeResponseDto(
    string SessionId,
    string DevVersion,
    string SpiderId,
    string OperationName,
    string Outcome,
    double ElapsedMs,
    IReadOnlyList<JsonElement> Results,
    int ChildTaskCount,
    string? ErrorCategory,
    string? ErrorSummary);
