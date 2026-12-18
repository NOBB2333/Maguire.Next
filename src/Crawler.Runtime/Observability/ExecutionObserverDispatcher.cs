using System.Diagnostics;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Crawler.Runtime.Observability;

/// <summary>
/// Immutable correlation handle returned when starting one of the three fixed execution observation boundaries
/// (Run, TaskAttempt, Request). Carries monotonic start timestamps and optional W3C trace Activity without retaining plugin objects.
/// </summary>
public readonly struct ObservedBoundaryScope
{
    internal ObservedBoundaryScope(
        ExecutionBoundaryKind boundary,
        TenantId? tenantId,
        SolutionId? solutionId,
        SpiderId? spiderId,
        string? spiderVersion,
        RunId? runId,
        GlobalTaskId? taskId,
        AttemptEpoch? attempt,
        string? requestId,
        PolicyRevision policyRevision,
        string stage,
        string sourceClass,
        DateTimeOffset startedAtUtc,
        long startTimestamp,
        Activity? activity,
        string? traceId,
        string? spanId)
    {
        Boundary = boundary;
        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        RunId = runId;
        TaskId = taskId;
        Attempt = attempt;
        RequestId = requestId;
        PolicyRevision = policyRevision;
        Stage = stage;
        SourceClass = sourceClass;
        StartedAtUtc = startedAtUtc;
        StartTimestamp = startTimestamp;
        Activity = activity;
        TraceId = traceId;
        SpanId = spanId;
    }

    /// <summary>Gets the observed execution boundary kind.</summary>
    public ExecutionBoundaryKind Boundary { get; }

    /// <summary>Gets the correlated tenant ID.</summary>
    public TenantId? TenantId { get; }

    /// <summary>Gets the correlated solution ID.</summary>
    public SolutionId? SolutionId { get; }

    /// <summary>Gets the correlated spider ID.</summary>
    public SpiderId? SpiderId { get; }

    /// <summary>Gets the correlated spider version.</summary>
    public string? SpiderVersion { get; }

    /// <summary>Gets the correlated run ID.</summary>
    public RunId? RunId { get; }

    /// <summary>Gets the correlated task ID.</summary>
    public GlobalTaskId? TaskId { get; }

    /// <summary>Gets the correlated attempt epoch.</summary>
    public AttemptEpoch? Attempt { get; }

    /// <summary>Gets the correlated physical request ID.</summary>
    public string? RequestId { get; }

    /// <summary>Gets the active policy revision.</summary>
    public PolicyRevision PolicyRevision { get; }

    /// <summary>Gets the fixed stage label.</summary>
    public string Stage { get; }

    /// <summary>Gets the low-cardinality source class label.</summary>
    public string SourceClass { get; }

    /// <summary>Gets the authoritative UTC start time.</summary>
    public DateTimeOffset StartedAtUtc { get; }

    /// <summary>Gets the monotonic high-resolution start timestamp from <see cref="Stopwatch.GetTimestamp"/>.</summary>
    public long StartTimestamp { get; }

    /// <summary>Gets the optional W3C trace identifier.</summary>
    public string? TraceId { get; }

    /// <summary>Gets the optional W3C span identifier.</summary>
    public string? SpanId { get; }

    internal Activity? Activity { get; }
}

/// <summary>
/// Passive, fixed 3-boundary execution observation dispatcher for Run, TaskAttempt, and physical Request lifecycles
/// (Design 04 §2, Design 11 §2–§3).
/// Strictly exception-isolated: observer/logging/tracing failures never alter business outcomes, permits, or cancellation.
/// </summary>
public sealed partial class ExecutionObserverDispatcher : IDisposable
{
    private readonly RuntimeObservabilityOptions _options;
    private readonly RuntimeMetrics _metrics;
    private readonly bool _ownsMetrics;
    private readonly ILogger<ExecutionObserverDispatcher> _logger;
    private readonly IExecutionObserver? _customObserver;
    private readonly TimeProvider _timeProvider;
    private readonly ActivitySource _activitySource;
    private readonly WorkerId _workerId;

    private long _observerExceptionCount;
    private long _warningWindowMinute;
    private int _warningsInCurrentMinute;
    private int _disposed;

    /// <summary>
    /// Initializes an <see cref="ExecutionObserverDispatcher"/> assembled once at host composition time.
    /// </summary>
    public ExecutionObserverDispatcher(
        RuntimeObservabilityOptions? options = null,
        RuntimeMetrics? metrics = null,
        ILogger<ExecutionObserverDispatcher>? logger = null,
        IExecutionObserver? customObserver = null,
        TimeProvider? timeProvider = null)
    {
        _options = options ?? new RuntimeObservabilityOptions();
        _options.Validate();

        if (metrics is not null)
        {
            _metrics = metrics;
            _ownsMetrics = false;
        }
        else
        {
            _metrics = new RuntimeMetrics(_options);
            _ownsMetrics = true;
        }

        _logger = logger ?? NullLogger<ExecutionObserverDispatcher>.Instance;
        _customObserver = customObserver;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _activitySource = new ActivitySource(RuntimeMetrics.ActivitySourceName, RuntimeMetrics.Version);
        _workerId = _options.GetTypedWorkerId();
    }

    /// <summary>Gets the active runtime observability options.</summary>
    public RuntimeObservabilityOptions Options => _options;

    /// <summary>Gets the low-cardinality runtime metrics recorder.</summary>
    public RuntimeMetrics Metrics => _metrics;

    /// <summary>Gets the typed worker identifier stamped on all snapshots.</summary>
    public WorkerId WorkerId => _workerId;

    /// <summary>Gets the exact count of isolated exceptions caught from passive observer notifications.</summary>
    public long ObserverExceptionCount => Volatile.Read(ref _observerExceptionCount);

    /// <summary>Starts observation of an authoritative Run lifecycle boundary.</summary>
    public ObservedBoundaryScope StartRun(
        RunId runId,
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        string spiderVersion,
        PolicyRevision policyRevision = default,
        string stage = "run") =>
        StartBoundary(
            ExecutionBoundaryKind.Run,
            tenantId,
            solutionId,
            spiderId,
            spiderVersion,
            runId,
            taskId: null,
            attempt: null,
            requestId: null,
            policyRevision,
            stage,
            sourceClass: "default");

    /// <summary>Starts observation of a leased Task Attempt execution boundary.</summary>
    public ObservedBoundaryScope StartTaskAttempt(
        TaskDispatchContext context,
        string stage = "task_attempt",
        string sourceClass = "default")
    {
        ArgumentNullException.ThrowIfNull(context);
        return StartBoundary(
            ExecutionBoundaryKind.TaskAttempt,
            context.TenantId,
            context.SolutionId,
            context.SpiderId,
            context.SpiderVersionHash,
            context.RunId,
            context.TaskId,
            context.Attempt,
            requestId: null,
            context.PolicyRevision,
            stage,
            sourceClass);
    }

    /// <summary>Starts observation of a single physical network Request lifecycle boundary.</summary>
    public ObservedBoundaryScope StartRequest(
        RequestExecutionContext context,
        string requestId,
        string stage = "request",
        string sourceClass = "http")
    {
        ArgumentNullException.ThrowIfNull(context);
        return StartBoundary(
            ExecutionBoundaryKind.Request,
            context.TenantId,
            context.SolutionId,
            context.SpiderId,
            context.SpiderVersion,
            context.RunId,
            context.TaskId,
            context.Attempt,
            requestId,
            context.PolicyRevision,
            stage,
            sourceClass);
    }

    /// <summary>Completes observation of a previously started fixed execution boundary.</summary>
    public void Complete(
        in ObservedBoundaryScope scope,
        string outcome,
        WaitReason waitReason = WaitReason.None,
        ErrorCategory errorCategory = ErrorCategory.None,
        string? sanitizedErrorSummary = null,
        double waitDurationMs = 0,
        long bytesTransferred = 0,
        int? statusCode = null,
        PolicyRevision? effectivePolicyRevision = null)
    {
        var completedAtUtc = _timeProvider.GetUtcNow();
        var durationMs = _timeProvider.GetElapsedTime(scope.StartTimestamp).TotalMilliseconds;
        var safeOutcome = string.IsNullOrWhiteSpace(outcome) ? "unknown" : outcome.Trim();
        var safeErrorSummary = string.IsNullOrWhiteSpace(sanitizedErrorSummary)
            ? null
            : SensitiveDataRedactor.SanitizeErrorSummary(sanitizedErrorSummary);
        var revision = effectivePolicyRevision ?? scope.PolicyRevision;

        try
        {
            if (!_options.EnableObservability)
            {
                return;
            }

            if (_options.EnableMetrics)
            {
                try
                {
                    _metrics.RecordCompleted(
                        scope.Boundary,
                        scope.Stage,
                        safeOutcome,
                        waitReason,
                        errorCategory,
                        durationMs,
                        waitDurationMs,
                        bytesTransferred,
                        scope.SourceClass);
                }
                catch (Exception ex)
                {
                    RecordIsolatedObserverFault(scope.Boundary, "metrics.complete", ex);
                }
            }

            if (_options.EnableTracing && scope.Activity is not null)
            {
                try
                {
                    scope.Activity.SetTag("crawler.outcome", safeOutcome);
                    scope.Activity.SetTag("crawler.wait_reason", waitReason.ToString());
                    if (statusCode.HasValue)
                    {
                        scope.Activity.SetTag("http.response.status_code", statusCode.Value);
                    }

                    if (errorCategory != ErrorCategory.None)
                    {
                        scope.Activity.SetTag("crawler.error_category", errorCategory.ToString());
                        scope.Activity.SetStatus(ActivityStatusCode.Error, safeErrorSummary);
                    }
                    else
                    {
                        scope.Activity.SetStatus(ActivityStatusCode.Ok);
                    }
                }
                catch (Exception ex)
                {
                    RecordIsolatedObserverFault(scope.Boundary, "trace.complete", ex);
                }
            }

            if (_options.EnableDetailedLogging)
            {
                try
                {
                    if (errorCategory == ErrorCategory.None)
                    {
                        LogBoundaryCompleted(
                            _logger,
                            scope.Boundary.ToString(),
                            scope.TenantId?.Value ?? string.Empty,
                            scope.SolutionId?.Value ?? string.Empty,
                            scope.SpiderId?.Value ?? string.Empty,
                            scope.SpiderVersion ?? string.Empty,
                            scope.RunId?.Value ?? string.Empty,
                            scope.TaskId?.ToString() ?? string.Empty,
                            scope.Attempt?.Value ?? 0L,
                            scope.RequestId ?? string.Empty,
                            _workerId.Value,
                            _options.WorkerIncarnation,
                            scope.TraceId ?? string.Empty,
                            scope.SpanId ?? string.Empty,
                            scope.Stage,
                            safeOutcome,
                            durationMs,
                            waitReason.ToString(),
                            revision.Value,
                            waitDurationMs,
                            bytesTransferred,
                            statusCode ?? 0);
                    }
                    else
                    {
                        LogBoundaryFailed(
                            _logger,
                            scope.Boundary.ToString(),
                            scope.TenantId?.Value ?? string.Empty,
                            scope.SolutionId?.Value ?? string.Empty,
                            scope.SpiderId?.Value ?? string.Empty,
                            scope.SpiderVersion ?? string.Empty,
                            scope.RunId?.Value ?? string.Empty,
                            scope.TaskId?.ToString() ?? string.Empty,
                            scope.Attempt?.Value ?? 0L,
                            scope.RequestId ?? string.Empty,
                            _workerId.Value,
                            _options.WorkerIncarnation,
                            scope.TraceId ?? string.Empty,
                            scope.SpanId ?? string.Empty,
                            scope.Stage,
                            safeOutcome,
                            durationMs,
                            waitReason.ToString(),
                            revision.Value,
                            errorCategory.ToString(),
                            safeErrorSummary ?? string.Empty,
                            statusCode ?? 0);
                    }
                }
                catch (Exception ex)
                {
                    RecordIsolatedObserverFault(scope.Boundary, "logger.complete", ex);
                }
            }

            if (_customObserver is not null)
            {
                var snapshot = new ExecutionCompleteSnapshot(
                    Boundary: scope.Boundary,
                    TenantId: scope.TenantId,
                    SolutionId: scope.SolutionId,
                    SpiderId: scope.SpiderId,
                    SpiderVersion: scope.SpiderVersion,
                    RunId: scope.RunId,
                    TaskId: scope.TaskId,
                    Attempt: scope.Attempt,
                    RequestId: scope.RequestId,
                    WorkerId: _workerId,
                    WorkerIncarnation: _options.WorkerIncarnation,
                    TraceId: scope.TraceId,
                    SpanId: scope.SpanId,
                    Stage: scope.Stage,
                    Outcome: safeOutcome,
                    DurationMs: durationMs,
                    WaitReason: waitReason,
                    PolicyRevision: revision,
                    ErrorCategory: errorCategory,
                    SanitizedErrorSummary: safeErrorSummary,
                    WaitDurationMs: waitDurationMs,
                    BytesTransferred: bytesTransferred,
                    StatusCode: statusCode,
                    CompletedAtUtc: completedAtUtc);

                try
                {
                    _customObserver.OnCompleted(in snapshot);
                }
                catch (Exception ex)
                {
                    RecordIsolatedObserverFault(scope.Boundary, "observer.completed", ex);
                }
            }
        }
        finally
        {
            scope.Activity?.Dispose();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _activitySource.Dispose();
            if (_ownsMetrics)
            {
                _metrics.Dispose();
            }
        }
    }

    private ObservedBoundaryScope StartBoundary(
        ExecutionBoundaryKind boundary,
        TenantId? tenantId,
        SolutionId? solutionId,
        SpiderId? spiderId,
        string? spiderVersion,
        RunId? runId,
        GlobalTaskId? taskId,
        AttemptEpoch? attempt,
        string? requestId,
        PolicyRevision policyRevision,
        string stage,
        string sourceClass)
    {
        var startTs = _timeProvider.GetTimestamp();
        var startedAtUtc = _timeProvider.GetUtcNow();

        if (!_options.EnableObservability)
        {
            return new ObservedBoundaryScope(
                boundary,
                tenantId,
                solutionId,
                spiderId,
                spiderVersion,
                runId,
                taskId,
                attempt,
                requestId,
                policyRevision,
                stage,
                sourceClass,
                startedAtUtc,
                startTs,
                activity: null,
                traceId: null,
                spanId: null);
        }

        Activity? activity = null;
        string? traceId = Activity.Current?.TraceId.ToString();
        string? spanId = Activity.Current?.SpanId.ToString();

        if (_options.EnableTracing)
        {
            try
            {
                var activityKind = boundary == ExecutionBoundaryKind.Request ? ActivityKind.Client : ActivityKind.Internal;
                activity = _activitySource.StartActivity($"crawler.{stage}", activityKind);
                if (activity is not null)
                {
                    traceId = activity.TraceId.ToString();
                    spanId = activity.SpanId.ToString();
                    activity.SetTag("crawler.boundary", boundary.ToString());
                    activity.SetTag("crawler.stage", stage);
                    if (tenantId is { IsValid: true } tid)
                    {
                        activity.SetTag("crawler.tenant_id", tid.Value);
                    }

                    if (spiderId is { IsValid: true } sid)
                    {
                        activity.SetTag("crawler.spider_id", sid.Value);
                    }

                    if (runId is { IsValid: true } rid)
                    {
                        activity.SetTag("crawler.run_id", rid.Value);
                    }

                    if (taskId is { IsValid: true } tkId)
                    {
                        activity.SetTag("crawler.task_id", tkId.ToString());
                    }
                }
            }
            catch (Exception ex)
            {
                RecordIsolatedObserverFault(boundary, "trace.start", ex);
            }
        }

        if (_options.EnableMetrics)
        {
            try
            {
                _metrics.RecordStarted(boundary, stage, sourceClass);
            }
            catch (Exception ex)
            {
                RecordIsolatedObserverFault(boundary, "metrics.start", ex);
            }
        }

        if (_options.EnableDetailedLogging)
        {
            try
            {
                LogBoundaryStarted(
                    _logger,
                    boundary.ToString(),
                    tenantId?.Value ?? string.Empty,
                    solutionId?.Value ?? string.Empty,
                    spiderId?.Value ?? string.Empty,
                    spiderVersion ?? string.Empty,
                    runId?.Value ?? string.Empty,
                    taskId?.ToString() ?? string.Empty,
                    attempt?.Value ?? 0L,
                    requestId ?? string.Empty,
                    _workerId.Value,
                    _options.WorkerIncarnation,
                    traceId ?? string.Empty,
                    spanId ?? string.Empty,
                    stage,
                    policyRevision.Value);
            }
            catch (Exception ex)
            {
                RecordIsolatedObserverFault(boundary, "logger.start", ex);
            }
        }

        if (_customObserver is not null)
        {
            var snapshot = new ExecutionStartSnapshot(
                Boundary: boundary,
                TenantId: tenantId,
                SolutionId: solutionId,
                SpiderId: spiderId,
                SpiderVersion: spiderVersion,
                RunId: runId,
                TaskId: taskId,
                Attempt: attempt,
                RequestId: requestId,
                WorkerId: _workerId,
                WorkerIncarnation: _options.WorkerIncarnation,
                TraceId: traceId,
                SpanId: spanId,
                Stage: stage,
                PolicyRevision: policyRevision,
                StartedAtUtc: startedAtUtc,
                StartTimestamp: startTs);

            try
            {
                _customObserver.OnStarted(in snapshot);
            }
            catch (Exception ex)
            {
                RecordIsolatedObserverFault(boundary, "observer.started", ex);
            }
        }

        return new ObservedBoundaryScope(
            boundary,
            tenantId,
            solutionId,
            spiderId,
            spiderVersion,
            runId,
            taskId,
            attempt,
            requestId,
            policyRevision,
            stage,
            sourceClass,
            startedAtUtc,
            startTs,
            activity,
            traceId,
            spanId);
    }

    private void RecordIsolatedObserverFault(ExecutionBoundaryKind boundary, string operation, Exception exception)
    {
        var totalFaults = Interlocked.Increment(ref _observerExceptionCount);
        try
        {
            if (_options.EnableMetrics)
            {
                _metrics.RecordObserverException(boundary);
            }
        }
        catch
        {
            // Never propagate metrics failure from fault isolation path.
        }

        // Rate-limited warning without passing raw Exception instance or recursively calling observers.
        var currentMinute = _timeProvider.GetUtcNow().ToUnixTimeSeconds() / 60;
        var prevMinute = Volatile.Read(ref _warningWindowMinute);
        if (currentMinute != prevMinute &&
            Interlocked.CompareExchange(ref _warningWindowMinute, currentMinute, prevMinute) == prevMinute)
        {
            Interlocked.Exchange(ref _warningsInCurrentMinute, 0);
        }

        if (Interlocked.Increment(ref _warningsInCurrentMinute) <= _options.MaxObserverErrorWarningsPerMinute)
        {
            try
            {
                var summary = SensitiveDataRedactor.SanitizeExceptionSummary(exception);
                LogObserverFault(_logger, boundary.ToString(), operation, totalFaults, summary);
            }
            catch
            {
                // Suppress recursive logging failure.
            }
        }
    }

    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Debug,
        Message = "Boundary started boundary={boundary} tenant_id={tenant_id} solution_id={solution_id} spider_id={spider_id} spider_version={spider_version} run_id={run_id} task_id={task_id} attempt={attempt} request_id={request_id} worker_id={worker_id} worker_incarnation={worker_incarnation} trace_id={trace_id} span_id={span_id} stage={stage} policy_revision={policy_revision}")]
    private static partial void LogBoundaryStarted(
        ILogger logger,
        string boundary,
        string tenant_id,
        string solution_id,
        string spider_id,
        string spider_version,
        string run_id,
        string task_id,
        long attempt,
        string request_id,
        string worker_id,
        long worker_incarnation,
        string trace_id,
        string span_id,
        string stage,
        long policy_revision);

    [LoggerMessage(
        EventId = 1002,
        Level = LogLevel.Information,
        Message = "Boundary completed boundary={boundary} tenant_id={tenant_id} solution_id={solution_id} spider_id={spider_id} spider_version={spider_version} run_id={run_id} task_id={task_id} attempt={attempt} request_id={request_id} worker_id={worker_id} worker_incarnation={worker_incarnation} trace_id={trace_id} span_id={span_id} stage={stage} outcome={outcome} duration_ms={duration_ms} wait_reason={wait_reason} policy_revision={policy_revision} wait_duration_ms={wait_duration_ms} bytes_transferred={bytes_transferred} status_code={status_code}")]
    private static partial void LogBoundaryCompleted(
        ILogger logger,
        string boundary,
        string tenant_id,
        string solution_id,
        string spider_id,
        string spider_version,
        string run_id,
        string task_id,
        long attempt,
        string request_id,
        string worker_id,
        long worker_incarnation,
        string trace_id,
        string span_id,
        string stage,
        string outcome,
        double duration_ms,
        string wait_reason,
        long policy_revision,
        double wait_duration_ms,
        long bytes_transferred,
        int status_code);

    [LoggerMessage(
        EventId = 1003,
        Level = LogLevel.Warning,
        Message = "Boundary failed boundary={boundary} tenant_id={tenant_id} solution_id={solution_id} spider_id={spider_id} spider_version={spider_version} run_id={run_id} task_id={task_id} attempt={attempt} request_id={request_id} worker_id={worker_id} worker_incarnation={worker_incarnation} trace_id={trace_id} span_id={span_id} stage={stage} outcome={outcome} duration_ms={duration_ms} wait_reason={wait_reason} policy_revision={policy_revision} error_category={error_category} error_summary={error_summary} status_code={status_code}")]
    private static partial void LogBoundaryFailed(
        ILogger logger,
        string boundary,
        string tenant_id,
        string solution_id,
        string spider_id,
        string spider_version,
        string run_id,
        string task_id,
        long attempt,
        string request_id,
        string worker_id,
        long worker_incarnation,
        string trace_id,
        string span_id,
        string stage,
        string outcome,
        double duration_ms,
        string wait_reason,
        long policy_revision,
        string error_category,
        string error_summary,
        int status_code);

    [LoggerMessage(
        EventId = 1099,
        Level = LogLevel.Warning,
        Message = "Isolated observer fault boundary={boundary} operation={operation} total_faults={total_faults} summary={summary}")]
    private static partial void LogObserverFault(
        ILogger logger,
        string boundary,
        string operation,
        long total_faults,
        string summary);
}
