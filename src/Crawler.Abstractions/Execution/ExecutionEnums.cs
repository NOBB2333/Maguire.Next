namespace Crawler.Abstractions.Execution;

/// <summary>
/// Logical execution kind of a durable crawl task.
/// </summary>
public enum TaskKind
{
    /// <summary>Executes a registered <c>[SpiderOperation]</c> using typed serializable business input.</summary>
    Operation = 0,

    /// <summary>Executes a declarative <see cref="RequestSpec"/> and passes the response to a registered <c>[CrawlHandler]</c>.</summary>
    HandlerRequest = 1,

    /// <summary>Downloads a remote binary/file asset via the Asset Engine.</summary>
    AssetDownload = 2,

    /// <summary>Executes pure offline computation with zero network access.</summary>
    OfflineCompute = 3,
}

/// <summary>
/// Discrete scheduling priority classes carried in L1 <c>TaskDescriptor</c>.
/// </summary>
public enum PriorityClass : ushort
{
    /// <summary>Lowest priority background work.</summary>
    Background = 0,

    /// <summary>Standard crawl workload priority.</summary>
    Normal = 1,

    /// <summary>Elevated priority work.</summary>
    High = 2,

    /// <summary>Highest priority interactive or time-sensitive invocation.</summary>
    Realtime = 3,
}

/// <summary>
/// Idempotency classification governing safe automatic retries (TECHNICAL-SPEC.md §5.1, §9.1).
/// </summary>
public enum IdempotencyClass
{
    /// <summary>Safe to automatically retry without risking duplicate side effects (e.g., GET/HEAD).</summary>
    SafeIdempotent = 0,

    /// <summary>Retryable only when explicit idempotency key or conditional validator is present.</summary>
    ConditionalIdempotent = 1,

    /// <summary>Must not be blind-retried automatically unless explicitly overridden.</summary>
    NonIdempotent = 2,
}

/// <summary>
/// Requested response consumption mode guiding transport buffering vs streaming (Design 02 §2, §5).
/// </summary>
public enum ResponseMode
{
    /// <summary>Framework chooses buffered vs streaming based on content length and worker byte budget.</summary>
    Auto = 0,

    /// <summary>Buffer response body into pooled memory up to configured byte budget.</summary>
    Buffer = 1,

    /// <summary>Expose response body as a single-owner forward-only stream.</summary>
    Stream = 2,

    /// <summary>Stream directly into Asset Engine storage and return a <see cref="StoredResponseBody"/>.</summary>
    Asset = 3,
}

/// <summary>
/// Normalized failure classification for retry, dead-letter, and observability decisions (TECHNICAL-SPEC.md §5.1).
/// </summary>
public enum ErrorCategory
{
    /// <summary>No error occurred.</summary>
    None = 0,

    /// <summary>Transient socket, DNS, TLS handshake, or connection reset error.</summary>
    TransientNetwork = 1,

    /// <summary>Remote source responded with HTTP 429 Too Many Requests.</summary>
    RateLimited429 = 2,

    /// <summary>Remote source responded with HTTP 5xx server error.</summary>
    ServerError5xx = 3,

    /// <summary>Headers, read-idle, or overall request deadline exceeded.</summary>
    Timeout = 4,

    /// <summary>Permanent HTTP 4xx client error (excluding 401/403/429).</summary>
    PermanentClient4xx = 5,

    /// <summary>Authentication or authorization failure (HTTP 401/403 or missing source grant).</summary>
    Unauthorized = 6,

    /// <summary>Response parsing or schema validation failure.</summary>
    ParseSchemaError = 7,

    /// <summary>Local or global resource admission budget exhausted.</summary>
    ResourceExhausted = 8,

    /// <summary>Target URI or redirect hop blocked by SSRF / allowlist policy.</summary>
    SsrfBlocked = 9,

    /// <summary>Unhandled business Spider/plugin exception.</summary>
    PluginFault = 10,

    /// <summary>Task lease expired or fenced by a newer attempt epoch.</summary>
    LeaseLost = 11,

    /// <summary>Execution cancelled via CancellationToken or Run cancellation.</summary>
    Cancelled = 12,
}

/// <summary>
/// Deduplication semantics for task submission (TECHNICAL-SPEC.md §6.3).
/// </summary>
public enum DedupPolicy
{
    /// <summary>Exact deduplication strictly enforced within the configured dedup scope.</summary>
    StrictWithinScope = 0,

    /// <summary>Allows periodic or cross-run refresh according to refresh policy.</summary>
    RefreshAllowed = 1,

    /// <summary>Bypasses logical deduplication (explicitly allowed duplicate work).</summary>
    None = 2,
}

/// <summary>
/// Terminal or transitional outcome kind returned by a Task Attempt execution.
/// </summary>
public enum TaskOutcomeKind
{
    /// <summary>Task succeeded and all effects are ready for atomic commit.</summary>
    Succeeded = 0,

    /// <summary>Task failed transiently and should enter RetryWait if attempts remain.</summary>
    RetryableFailure = 1,

    /// <summary>Task hit a permanent failure and should transition to Dead.</summary>
    PermanentFailure = 2,

    /// <summary>Task execution was cancelled.</summary>
    Cancelled = 3,

    /// <summary>Worker lost task lease before commit; do not commit effects.</summary>
    LeaseLost = 4,

    /// <summary>Task deferred back to Ready/RetryWait due to resource backpressure or pause.</summary>
    Deferred = 5,
}

/// <summary>
/// Discriminator for <see cref="ResponseBody"/> representations (TECHNICAL-SPEC.md §10.1).
/// </summary>
public enum ResponseBodyKind
{
    /// <summary>Empty response with zero payload bytes.</summary>
    Empty = 0,

    /// <summary>Response buffered into a single-owner rented memory buffer.</summary>
    Buffered = 1,

    /// <summary>Response exposed as a single-owner forward-only stream.</summary>
    Streaming = 2,

    /// <summary>Response persisted in asset/object storage referenced by <see cref="AssetReference"/>.</summary>
    Stored = 3,
}
