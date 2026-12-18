using System.Diagnostics;
using System.Diagnostics.Metrics;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Resources;

namespace Crawler.Runtime.Observability;

/// <summary>
/// Strictly low-cardinality runtime metrics emitted through <see cref="Meter"/> (<c>"Crawler.Runtime"</c>)
/// per TECHNICAL-SPEC.md §13.3 and Design 11 §3.
/// Never emits high-cardinality labels (<c>tenant_id</c>, <c>run_id</c>, <c>task_id</c>, <c>url</c>, <c>sku</c>).
/// </summary>
public sealed class RuntimeMetrics : IDisposable
{
    /// <summary>Canonical OpenTelemetry <see cref="Meter"/> name.</summary>
    public const string MeterName = "Crawler.Runtime";

    /// <summary>Canonical OpenTelemetry <see cref="ActivitySource"/> name.</summary>
    public const string ActivitySourceName = "Crawler.Runtime";

    /// <summary>Meter semantic version.</summary>
    public const string Version = "0.1.0";

    private readonly Meter _meter;
    private readonly string _role;
    private readonly string _pool;

    private readonly Counter<long> _runsStarted;
    private readonly Counter<long> _runsCompleted;
    private readonly Histogram<double> _runDurationMs;

    private readonly Counter<long> _attemptsStarted;
    private readonly Counter<long> _attemptsCompleted;
    private readonly Histogram<double> _attemptDurationMs;

    private readonly Counter<long> _requestsStarted;
    private readonly Counter<long> _requestsCompleted;
    private readonly Histogram<double> _requestDurationMs;
    private readonly Histogram<double> _requestAdmissionWaitMs;
    private readonly Counter<long> _requestBytesTransferred;

    private readonly Counter<long> _observerExceptions;

    private long _totalRunsStarted;
    private long _totalRunsCompleted;
    private long _totalAttemptsStarted;
    private long _totalAttemptsCompleted;
    private long _totalRequestsStarted;
    private long _totalRequestsCompleted;
    private long _totalBytesTransferred;
    private long _totalObserverExceptions;
    private int _disposed;

    /// <summary>Initializes <see cref="RuntimeMetrics"/> bound to low-cardinality role and pool labels.</summary>
    public RuntimeMetrics(RuntimeObservabilityOptions? options = null)
    {
        var effective = options ?? new RuntimeObservabilityOptions();
        effective.Validate();

        _role = NormalizeLowCardinalityLabel(effective.Role, "worker");
        _pool = NormalizeLowCardinalityLabel(effective.PoolName, "default");

        _meter = new Meter(MeterName, Version);

        _runsStarted = _meter.CreateCounter<long>(
            "crawler.run.started",
            unit: "{run}",
            description: "Total Run execution boundaries started.");
        _runsCompleted = _meter.CreateCounter<long>(
            "crawler.run.completed",
            unit: "{run}",
            description: "Total Run execution boundaries completed.");
        _runDurationMs = _meter.CreateHistogram<double>(
            "crawler.run.duration.ms",
            unit: "ms",
            description: "Run execution wall-clock duration in milliseconds.");

        _attemptsStarted = _meter.CreateCounter<long>(
            "crawler.attempt.started",
            unit: "{attempt}",
            description: "Total Task Attempt boundaries started.");
        _attemptsCompleted = _meter.CreateCounter<long>(
            "crawler.attempt.completed",
            unit: "{attempt}",
            description: "Total Task Attempt boundaries completed.");
        _attemptDurationMs = _meter.CreateHistogram<double>(
            "crawler.attempt.duration.ms",
            unit: "ms",
            description: "Task Attempt elapsed execution duration in milliseconds.");

        _requestsStarted = _meter.CreateCounter<long>(
            "crawler.request.started",
            unit: "{request}",
            description: "Total physical network requests started.");
        _requestsCompleted = _meter.CreateCounter<long>(
            "crawler.request.completed",
            unit: "{request}",
            description: "Total physical network requests completed.");
        _requestDurationMs = _meter.CreateHistogram<double>(
            "crawler.request.duration.ms",
            unit: "ms",
            description: "Full in-flight physical request duration in milliseconds (admission through body disposal).");
        _requestAdmissionWaitMs = _meter.CreateHistogram<double>(
            "crawler.request.admission_wait.ms",
            unit: "ms",
            description: "Resource admission wait duration prior to request send in milliseconds.");
        _requestBytesTransferred = _meter.CreateCounter<long>(
            "crawler.request.bytes",
            unit: "By",
            description: "Total response bytes transferred across physical requests.");

        _observerExceptions = _meter.CreateCounter<long>(
            "crawler.observer.exceptions",
            unit: "{error}",
            description: "Total isolated exceptions caught from passive execution observers.");
    }

    /// <summary>Gets the exact count of Run boundaries started.</summary>
    public long TotalRunsStarted => Volatile.Read(ref _totalRunsStarted);

    /// <summary>Gets the exact count of Run boundaries completed.</summary>
    public long TotalRunsCompleted => Volatile.Read(ref _totalRunsCompleted);

    /// <summary>Gets the exact count of Task Attempt boundaries started.</summary>
    public long TotalAttemptsStarted => Volatile.Read(ref _totalAttemptsStarted);

    /// <summary>Gets the exact count of Task Attempt boundaries completed.</summary>
    public long TotalAttemptsCompleted => Volatile.Read(ref _totalAttemptsCompleted);

    /// <summary>Gets the exact count of physical Request boundaries started.</summary>
    public long TotalRequestsStarted => Volatile.Read(ref _totalRequestsStarted);

    /// <summary>Gets the exact count of physical Request boundaries completed.</summary>
    public long TotalRequestsCompleted => Volatile.Read(ref _totalRequestsCompleted);

    /// <summary>Gets the total bytes transferred across physical requests.</summary>
    public long TotalBytesTransferred => Volatile.Read(ref _totalBytesTransferred);

    /// <summary>Gets the exact count of isolated observer exceptions.</summary>
    public long TotalObserverExceptions => Volatile.Read(ref _totalObserverExceptions);

    /// <summary>Records the start of a fixed execution boundary with strictly low-cardinality tags.</summary>
    public void RecordStarted(ExecutionBoundaryKind boundary, string stage, string sourceClass = "default")
    {
        var tags = new TagList
        {
            { "role", _role },
            { "pool", _pool },
            { "stage", NormalizeLowCardinalityLabel(stage, "unknown") },
            { "source_class", NormalizeSourceClass(sourceClass) },
        };

        switch (boundary)
        {
            case ExecutionBoundaryKind.Run:
                Interlocked.Increment(ref _totalRunsStarted);
                _runsStarted.Add(1, tags);
                break;

            case ExecutionBoundaryKind.TaskAttempt:
                Interlocked.Increment(ref _totalAttemptsStarted);
                _attemptsStarted.Add(1, tags);
                break;

            case ExecutionBoundaryKind.Request:
                Interlocked.Increment(ref _totalRequestsStarted);
                _requestsStarted.Add(1, tags);
                break;
        }
    }

    /// <summary>Records the completion of a fixed execution boundary with strictly low-cardinality tags.</summary>
    public void RecordCompleted(
        ExecutionBoundaryKind boundary,
        string stage,
        string outcome,
        WaitReason waitReason,
        ErrorCategory errorCategory,
        double durationMs,
        double admissionWaitMs = 0,
        long bytesTransferred = 0,
        string sourceClass = "default")
    {
        var normalizedStage = NormalizeLowCardinalityLabel(stage, "unknown");
        var normalizedOutcome = NormalizeLowCardinalityLabel(outcome, "unknown");
        var normalizedWait = waitReason.ToString();
        var normalizedSourceClass = NormalizeSourceClass(sourceClass);

        var tags = new TagList
        {
            { "role", _role },
            { "pool", _pool },
            { "stage", normalizedStage },
            { "outcome", normalizedOutcome },
            { "wait_reason", normalizedWait },
            { "source_class", normalizedSourceClass },
        };

        if (errorCategory != ErrorCategory.None)
        {
            tags.Add("error_category", errorCategory.ToString());
        }

        var safeDuration = double.IsFinite(durationMs) && durationMs >= 0 ? durationMs : 0d;

        switch (boundary)
        {
            case ExecutionBoundaryKind.Run:
                Interlocked.Increment(ref _totalRunsCompleted);
                _runsCompleted.Add(1, tags);
                _runDurationMs.Record(safeDuration, tags);
                break;

            case ExecutionBoundaryKind.TaskAttempt:
                Interlocked.Increment(ref _totalAttemptsCompleted);
                _attemptsCompleted.Add(1, tags);
                _attemptDurationMs.Record(safeDuration, tags);
                break;

            case ExecutionBoundaryKind.Request:
                Interlocked.Increment(ref _totalRequestsCompleted);
                _requestsCompleted.Add(1, tags);
                _requestDurationMs.Record(safeDuration, tags);

                if (double.IsFinite(admissionWaitMs) && admissionWaitMs > 0)
                {
                    _requestAdmissionWaitMs.Record(admissionWaitMs, tags);
                }

                if (bytesTransferred > 0)
                {
                    Interlocked.Add(ref _totalBytesTransferred, bytesTransferred);
                    _requestBytesTransferred.Add(bytesTransferred, tags);
                }

                break;
        }
    }

    /// <summary>Records an isolated observer exception.</summary>
    public void RecordObserverException(ExecutionBoundaryKind boundary)
    {
        Interlocked.Increment(ref _totalObserverExceptions);
        var tags = new TagList
        {
            { "role", _role },
            { "pool", _pool },
            { "stage", boundary.ToString() },
            { "outcome", "observer_fault" },
        };
        _observerExceptions.Add(1, tags);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _meter.Dispose();
        }
    }

    private static string NormalizeLowCardinalityLabel(string? value, string fallback)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return fallback;
        }

        var trimmed = value.Trim().ToLowerInvariant();
        return trimmed.Length <= 32 ? trimmed : trimmed[..32];
    }

    private static string NormalizeSourceClass(string? sourceClass)
    {
        if (string.IsNullOrWhiteSpace(sourceClass))
        {
            return "default";
        }

        return sourceClass.Trim().ToLowerInvariant() switch
        {
            "http" or "api" or "html" or "asset" or "file" or "offline" or "browser" or "default" => sourceClass.Trim().ToLowerInvariant(),
            _ => "custom",
        };
    }
}
