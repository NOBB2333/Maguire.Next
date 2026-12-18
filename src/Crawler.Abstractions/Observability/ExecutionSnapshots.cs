using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;

namespace Crawler.Abstractions.Observability;

/// <summary>
/// Immutable, sanitized start snapshot passed to <see cref="IExecutionObserver.OnStarted"/> at one of the three fixed boundaries.
/// Contains strictly value/string identity fields; NEVER holds plugin types, DTOs, raw exceptions, headers, or tokens (Design 04 §2, Design 11 §3).
/// </summary>
public readonly record struct ExecutionStartSnapshot(
    ExecutionBoundaryKind Boundary,
    TenantId? TenantId,
    SolutionId? SolutionId,
    SpiderId? SpiderId,
    string? SpiderVersion,
    RunId? RunId,
    GlobalTaskId? TaskId,
    AttemptEpoch? Attempt,
    string? RequestId,
    WorkerId? WorkerId,
    long? WorkerIncarnation,
    string? TraceId,
    string? SpanId,
    string Stage,
    PolicyRevision PolicyRevision,
    DateTimeOffset StartedAtUtc,
    long StartTimestamp);

/// <summary>
/// Immutable, sanitized completion snapshot passed to <see cref="IExecutionObserver.OnCompleted"/> at one of the three fixed boundaries.
/// Carries the 17 standardized correlation, timing, wait-reason, and outcome fields from Design 11 §3 with zero plugin object references.
/// </summary>
public readonly record struct ExecutionCompleteSnapshot(
    ExecutionBoundaryKind Boundary,
    TenantId? TenantId,
    SolutionId? SolutionId,
    SpiderId? SpiderId,
    string? SpiderVersion,
    RunId? RunId,
    GlobalTaskId? TaskId,
    AttemptEpoch? Attempt,
    string? RequestId,
    WorkerId? WorkerId,
    long? WorkerIncarnation,
    string? TraceId,
    string? SpanId,
    string Stage,
    string Outcome,
    double DurationMs,
    WaitReason WaitReason,
    PolicyRevision PolicyRevision,
    ErrorCategory ErrorCategory = ErrorCategory.None,
    string? SanitizedErrorSummary = null,
    double WaitDurationMs = 0,
    long BytesTransferred = 0,
    int? StatusCode = null,
    DateTimeOffset CompletedAtUtc = default);

/// <summary>
/// Lightweight, passive, exception-isolated observer invoked at the three fixed execution boundaries (Run, TaskAttempt, Request).
/// Cannot alter requests, responses, routing, retries, or resource admission (Design 04 §2, Design 11 §2).
/// </summary>
public interface IExecutionObserver
{
    /// <summary>
    /// Records the start of a fixed execution boundary using an immutable sanitized snapshot.
    /// </summary>
    void OnStarted(in ExecutionStartSnapshot snapshot);

    /// <summary>
    /// Records the completion of a fixed execution boundary using an immutable sanitized snapshot.
    /// </summary>
    void OnCompleted(in ExecutionCompleteSnapshot snapshot);
}
