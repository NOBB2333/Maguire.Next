using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Strictly low-cardinality control-plane metrics emitted via <see cref="Meter"/> (<c>"Crawler.Hosting"</c>)
/// and scraped by <see cref="Api.NativePrometheusMetricsExporter"/> without introducing high-cardinality labels (§13.3).
/// </summary>
public sealed class ControlPlaneMetrics : IDisposable
{
    /// <summary>Canonical OpenTelemetry and Prometheus <see cref="Meter"/> name for control-plane ingress.</summary>
    public const string MeterName = "Crawler.Hosting";

    private readonly Meter _meter;
    private readonly Counter<long> _requestsTotal;
    private readonly Histogram<double> _requestDurationMs;
    private readonly Counter<long> _workerTasksProcessed;
    private int _disposed;

    /// <summary>Initializes <see cref="ControlPlaneMetrics"/>.</summary>
    public ControlPlaneMetrics()
    {
        _meter = new Meter(MeterName, "0.1.0");
        _requestsTotal = _meter.CreateCounter<long>(
            "crawler.control.requests",
            unit: "{request}",
            description: "Total control-plane API requests handled.");
        _requestDurationMs = _meter.CreateHistogram<double>(
            "crawler.control.request.duration.ms",
            unit: "ms",
            description: "Control-plane request latency in milliseconds.");
        _workerTasksProcessed = _meter.CreateCounter<long>(
            "crawler.worker.tasks.processed",
            unit: "{task}",
            description: "Total durable Frontier tasks processed by HostTaskWorkerService.");
    }

    /// <summary>Records an incoming REST, SSE, or gRPC control-plane request with strictly low-cardinality labels.</summary>
    public void RecordApiRequest(string kind, int statusCode, double durationMs)
    {
        var statusClass = statusCode switch
        {
            >= 200 and <= 299 => "2xx",
            >= 300 and <= 399 => "3xx",
            >= 400 and <= 499 => "4xx",
            >= 500 and <= 599 => "5xx",
            _ => "other",
        };
        var result = statusCode is >= 200 and <= 399 ? "ok" : "error";
        var tags = new TagList
        {
            { "kind", NormalizeKind(kind) },
            { "status_class", statusClass },
            { "result", result },
        };

        _requestsTotal.Add(1, tags);
        if (double.IsFinite(durationMs) && durationMs >= 0)
        {
            _requestDurationMs.Record(durationMs, tags);
        }
    }

    /// <summary>Records completion of a durable worker task attempt.</summary>
    public void RecordWorkerTaskProcessed(string state, string errorCategory)
    {
        var tags = new TagList
        {
            { "state", NormalizeLowCard(state) },
            { "error_category", NormalizeLowCard(errorCategory) },
        };
        _workerTasksProcessed.Add(1, tags);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _meter.Dispose();
        }
    }

    private static string NormalizeKind(string kind) => kind.Trim().ToLowerInvariant() switch
    {
        "rest" => "rest",
        "grpc" => "grpc",
        "sse" => "sse",
        _ => "other",
    };

    private static string NormalizeLowCard(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return "none";
        }

        var trimmed = value.Trim().ToLowerInvariant();
        return trimmed.Length <= 32 ? trimmed : trimmed[..32];
    }
}
