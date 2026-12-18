using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Pure-abstractions error classification contract implemented by transport, parsing, and admission exceptions
/// so <c>Crawler.Runtime</c> classifies failures without referencing concrete adapters or transports (TECHNICAL-SPEC.md §2.2).
/// </summary>
public interface IClassifiedCrawlerException
{
    /// <summary>Gets the normalized error classification.</summary>
    ErrorCategory Category { get; }

    /// <summary>Gets the optional HTTP status code associated with the failure.</summary>
    int? StatusCode { get; }

    /// <summary>Gets the optional server-supplied retry backoff hint.</summary>
    TimeSpan? RetryAfter { get; }
}

/// <summary>
/// Immutable per-attempt execution correlation context passed to <see cref="IRequestExecutor"/> (Design 02 §3, Design 11 §3).
/// </summary>
public sealed record RequestExecutionContext(
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptEpoch Attempt,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string SpiderVersion,
    PolicyRevision PolicyRevision = default,
    SessionId? SessionId = null,
    long MaxBufferedBytes = 1024 * 1024,
    string? TraceId = null,
    string? TaskClass = null);

/// <summary>
/// Fixed, non-interceptable physical HTTP request execution port (Design 02 §3, Design 04 §2).
/// Enforces resource admission before post-admission signing, isolated session cookies, safe retries,
/// single-owner response disposal, and passive Request boundary observation.
/// </summary>
public interface IRequestExecutor
{
    /// <summary>
    /// Executes an immutable <see cref="RequestSpec"/> through resource admission and transport dispatch.
    /// </summary>
    ValueTask<CrawlResponse> ExecuteAsync(
        RequestSpec spec,
        RequestExecutionContext context,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires resource admission for <paramref name="target"/> first, then invokes <paramref name="buildPreparedRequest"/>
    /// strictly post-admission (and re-invokes it on every safe retry) to build and sign the attempt-local request.
    /// </summary>
    ValueTask<CrawlResponse> ExecuteAsync(
        RequestTarget target,
        Func<PreparedRequest> buildPreparedRequest,
        RequestExecutionContext context,
        RetryPolicy? retryPolicy = null,
        IdempotencyClass? idempotencyOverride = null,
        CancellationToken ct = default);
}

/// <summary>
/// Immutable task execution context passed across the pure-abstractions runtime/SDK dispatch boundary (Design 03 §1–§2).
/// </summary>
public sealed record TaskDispatchContext(
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptEpoch Attempt,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string SpiderVersionHash,
    TaskSpec TaskSpec,
    PolicyRevision PolicyRevision = default,
    long MaxBufferedBytes = 1024 * 1024,
    string? TraceId = null,
    string? TaskClass = null);

/// <summary>
/// Pure-abstractions dispatch bridge invoked by <c>Crawler.Runtime</c> to execute registered Spider Operations
/// and Handlers without referencing <c>Crawler.Sdk</c> (TECHNICAL-SPEC.md §2.2).
/// </summary>
public interface ISpiderTaskDispatcher
{
    /// <summary>
    /// Dispatches a <see cref="TaskKind.Operation"/> or <see cref="TaskKind.OfflineCompute"/> task using the provided <paramref name="requestExecutor"/>.
    /// </summary>
    ValueTask<TaskExecutionOutcome> DispatchOperationAsync(
        TaskDispatchContext context,
        IRequestExecutor requestExecutor,
        CancellationToken ct = default);

    /// <summary>
    /// Dispatches a <see cref="TaskKind.HandlerRequest"/> task with its single-owner <paramref name="response"/>.
    /// </summary>
    ValueTask<TaskExecutionOutcome> DispatchHandlerAsync(
        TaskDispatchContext context,
        CrawlResponse response,
        IRequestExecutor requestExecutor,
        CancellationToken ct = default);
}

/// <summary>
/// Pipeline sink port accepting dynamically discovered child tasks emitted by a Spider task attempt.
/// </summary>
public interface IChildTaskSink
{
    /// <summary>Enqueues or persists dynamically discovered child tasks for a parent task.</summary>
    ValueTask EnqueueChildTasksAsync(
        RunId runId,
        GlobalTaskId parentTaskId,
        IReadOnlyList<TaskSpec> childTasks,
        CancellationToken ct = default);
}

/// <summary>
/// Pipeline sink port accepting remote asset download requests and already-acquired binary asset contents.
/// </summary>
public interface IAssetEffectsSink
{
    /// <summary>Processes emitted remote asset requests and acquired asset contents.</summary>
    ValueTask HandleAssetsAsync(
        RunId runId,
        GlobalTaskId taskId,
        IReadOnlyList<AssetRequest> assetRequests,
        IReadOnlyList<AssetContent> assetContents,
        CancellationToken ct = default);
}

/// <summary>
/// Pipeline sink port persisting task attempt checkpoints.
/// </summary>
public interface ICheckpointSink
{
    /// <summary>Persists checkpoint updates emitted during a task attempt.</summary>
    ValueTask SaveCheckpointsAsync(
        RunId runId,
        GlobalTaskId taskId,
        IReadOnlyList<CheckpointUpdate> checkpoints,
        CancellationToken ct = default);
}
