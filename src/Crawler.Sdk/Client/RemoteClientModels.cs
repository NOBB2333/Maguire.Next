using System.Text.Json;

namespace Crawler.Sdk.Client;

/// <summary>
/// Exception thrown by <see cref="CrawlerRemoteHttpClient"/> when the remote <c>Crawler.Host</c> returns a non-success
/// HTTP response, exposing parsed RFC 9457 <c>ProblemDetails</c> fields.
/// </summary>
public sealed class CrawlerRemoteApiException : HttpRequestException
{
    /// <summary>Initializes a <see cref="CrawlerRemoteApiException"/>.</summary>
    public CrawlerRemoteApiException(
        int statusCode,
        string? errorCode,
        string? title,
        string? detail,
        string? rawBody = null)
        : base($"Crawler Host API returned HTTP {statusCode} ({errorCode ?? title ?? "error"}): {detail ?? rawBody}")
    {
        ResponseStatusCode = statusCode;
        ErrorCode = errorCode;
        Title = title;
        Detail = detail;
        RawBody = rawBody;
    }

    /// <summary>Gets the HTTP status code.</summary>
    public int ResponseStatusCode { get; }

    /// <summary>Gets the machine-readable ProblemDetails <c>code</c> extension, if present.</summary>
    public string? ErrorCode { get; }

    /// <summary>Gets the RFC 9457 ProblemDetails title.</summary>
    public string? Title { get; }

    /// <summary>Gets the sanitized RFC 9457 ProblemDetails detail message.</summary>
    public string? Detail { get; }

    /// <summary>Gets the raw response body preview.</summary>
    public string? RawBody { get; }
}

/// <summary>Remote host capabilities returned by <c>GET /v1/capabilities</c> or gRPC <c>GetCapabilities</c>.</summary>
public sealed record RemoteCapabilities(
    string ApiVersion,
    string Role,
    string WorkerId,
    string StorageProvider,
    string SdkVersion,
    int MaxSyncWaitTimeoutMs,
    int InlineResultMaxBytes,
    IReadOnlyList<string> Features);

/// <summary>Remote Spider operation descriptor.</summary>
public sealed record RemoteOperationInfo(
    string OperationId,
    string InputType,
    string OutputType,
    int SchemaVersion,
    bool IsPublic,
    string Idempotency,
    string? Description = null);

/// <summary>Remote Spider catalog summary.</summary>
public sealed record RemoteSpiderSummary(
    string SpiderId,
    string PackageId,
    string? ActiveVersion,
    string? ActiveContentHash,
    string State,
    IReadOnlyList<RemoteOperationInfo> Operations);

/// <summary>Remote Spider operations response.</summary>
public sealed record RemoteSpiderOperations(
    string SpiderId,
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<RemoteOperationInfo> Operations);

/// <summary>Authorized reference to a persisted result exceeding the inline size limit.</summary>
public sealed record RemoteResultReference(
    string ResultId,
    string Url,
    string SchemaRef,
    int PayloadBytes,
    string? ContentSha256);

/// <summary>Request payload for invoking a Spider operation via REST or gRPC.</summary>
public sealed record RemoteInvokeRequest(
    object? Input = null,
    string? BusinessKey = null,
    string? SourceId = null,
    int? WaitTimeoutMs = null,
    int? MaxAttempts = null,
    string? Version = null,
    string? IdempotencyKey = null);

/// <summary>Live authoritative invocation response returned by <c>/invoke</c> (200 or 202) and <c>GET /v1/invocations/{id}</c>.</summary>
public sealed record RemoteInvocationResponse(
    string InvocationId,
    string RunId,
    string TaskId,
    string TenantId,
    string SpiderId,
    string SpiderVersion,
    string OperationName,
    string? BusinessKey,
    string RunState,
    string TaskState,
    bool Completed,
    int StatusCode,
    string? PollUrl,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    JsonElement? Result,
    RemoteResultReference? ResultRef,
    bool InlineTruncated,
    string? ErrorCategory,
    string? ErrorSummary,
    int AttemptCount);

/// <summary>Single task input item for batch submission.</summary>
public sealed record RemoteTaskInput(
    string? TaskKind = null,
    string? OperationName = null,
    string? HandlerName = null,
    object? Input = null,
    string? Url = null,
    string? Method = null,
    string? BusinessKey = null,
    string? SourceId = null,
    string? Priority = null,
    string? DedupPolicy = null,
    int? MaxAttempts = null);

/// <summary>Request payload for creating a batch or continuous Run.</summary>
public sealed record RemoteCreateRunRequest(
    string SpiderId,
    string? Version = null,
    string? SolutionId = null,
    bool IsContinuous = false,
    bool Seal = false,
    string? ProducerId = null,
    IReadOnlyList<RemoteTaskInput>? InitialTasks = null,
    string? IdempotencyKey = null);

/// <summary>Authoritative Run view returned by remote APIs.</summary>
public sealed record RemoteRunView(
    string RunId,
    string TenantId,
    string SolutionId,
    string SpiderId,
    string SpiderVersion,
    string PackageContentHash,
    string State,
    long Revision,
    bool IsContinuous,
    DateTimeOffset CreatedAtUtc);

/// <summary>Per-item acknowledgment for batch task submission.</summary>
public sealed record RemoteTaskSubmissionAck(
    string? TaskId,
    string Status,
    bool Accepted,
    bool IsDuplicate,
    string? RejectionReason);

/// <summary>Batch task submission response.</summary>
public sealed record RemoteSubmitTasksResponse(
    string RunId,
    int AcceptedCount,
    int DuplicateCount,
    int RejectedCount,
    bool ProducerSealed,
    IReadOnlyList<RemoteTaskSubmissionAck> Items);

/// <summary>Honest authoritative Run progress counters.</summary>
public sealed record RemoteRunProgress(
    string RunId,
    string State,
    long Revision,
    long Discovered,
    long Admitted,
    long Duplicate,
    long Ready,
    long Leased,
    long Active,
    long RetryWait,
    long Succeeded,
    long Dead,
    long Cancelled,
    bool AllProducersSealed);

/// <summary>Authoritative Task view.</summary>
public sealed record RemoteTaskView(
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
    int AttemptCount,
    int MaxAttempts);

/// <summary>Authoritative immutable Task Attempt audit record.</summary>
public sealed record RemoteTaskAttemptView(
    string TaskId,
    long LeaseEpoch,
    string RunId,
    string WorkerId,
    string ResultingState,
    string ErrorCategory,
    string? ErrorSummary,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>Authoritative persisted result view.</summary>
public sealed record RemoteResultView(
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

/// <summary>Keyset-paginated remote response.</summary>
public sealed record RemotePagedResult<T>(
    IReadOnlyList<T> Items,
    string? NextCursor,
    bool HasMore);

/// <summary>Asynchronous control-plane operation response.</summary>
public sealed record RemoteControlOperation(
    string OperationId,
    string TenantId,
    string Kind,
    string TargetId,
    string State,
    long? AppliedRevision,
    string? Summary);

/// <summary>Task replay response.</summary>
public sealed record RemoteReplayTaskResponse(
    string TaskId,
    bool Replayed,
    string ResultingState,
    int NewMaxAttempts,
    string? RejectionReason);

/// <summary>Single SSE or gRPC streamed Run event.</summary>
public sealed record RemoteRunEvent(
    long EventSeq,
    string RunId,
    string EventType,
    string PayloadJson,
    DateTimeOffset OccurredAtUtc,
    bool IsSnapshot = false,
    bool ResyncRequired = false);

/// <summary>Isolated development session metadata.</summary>
public sealed record RemoteDevSession(
    string SessionId,
    string TenantId,
    string DeveloperId,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset ExpiresAtUtc,
    int SequenceNumber,
    string? ActiveDevVersion,
    IReadOnlyList<string> InstalledDevVersions,
    bool IsExpired);

/// <summary>Result of uploading/staging a dev package into an isolated development session.</summary>
public sealed record RemoteDevPackageUploadResult(
    string SessionId,
    bool Succeeded,
    string? PackageId,
    string? Version,
    string? ContentHash,
    double LoadMs,
    IReadOnlyList<string> Spiders,
    string? ErrorMessage);

/// <summary>Result of invoking an operation inside an isolated development session.</summary>
public sealed record RemoteDevInvokeResult(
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
