using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;
using Crawler.Hosting.ControlPlane;
using Crawler.Runtime.Observability;

namespace Crawler.Hosting.Api;

/// <summary>
/// Native zero-dependency Prometheus text exposition exporter backed directly by BCL <see cref="MeterListener"/>
/// listening to <c>"Crawler.Runtime"</c> and <c>"Crawler.Hosting"</c> meters (TECHNICAL-SPEC.md §13.1, §13.3).
/// Enforces a strict low-cardinality tag whitelist and bounded series cap so high-cardinality tags
/// (<c>task_id</c>, <c>run_id</c>, <c>url</c>, <c>tenant_id</c>, <c>business_key</c>) can NEVER leak into <c>/metrics</c>.
/// </summary>
public sealed class NativePrometheusMetricsExporter : IDisposable
{
    /// <summary>Standard Prometheus text exposition content type.</summary>
    public const string PrometheusContentType = "text/plain; version=0.0.4; charset=utf-8";

    /// <summary>Hard maximum distinct label series stored per instrument as defense-in-depth against cardinality blowup.</summary>
    public const int MaxSeriesPerMetric = 4096;

    /// <summary>Strict low-cardinality Prometheus label whitelist (§13.3, WP09).</summary>
    public static readonly IReadOnlySet<string> AllowedTagNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "role",
        "pool",
        "stage",
        "source_class",
        "outcome",
        "wait_reason",
        "state",
        "status_class",
        "error_category",
        "boundary",
        "kind",
        "result",
    };

    private static readonly double[] DefaultHistogramBuckets =
    [
        1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000,
    ];

    private readonly MeterListener _listener;
    private readonly ConcurrentDictionary<string, MetricFamily> _families = new(StringComparer.Ordinal);
    private readonly HashSet<string> _allowedMeters;
    private int _disposed;

    /// <summary>Initializes and starts listening to <c>Crawler.Runtime</c> and <c>Crawler.Hosting</c> meters.</summary>
    public NativePrometheusMetricsExporter()
        : this([])
    {
    }

    /// <summary>Initializes and starts listening to <c>Crawler.Runtime</c>, <c>Crawler.Hosting</c>, and any additional meters.</summary>
    public NativePrometheusMetricsExporter(params string[] additionalMeterNames)
    {
        _allowedMeters = new HashSet<string>(StringComparer.Ordinal)
        {
            RuntimeMetrics.MeterName,
            ControlPlaneMetrics.MeterName,
        };
        if (additionalMeterNames is not null)
        {
            foreach (var name in additionalMeterNames)
            {
                if (!string.IsNullOrWhiteSpace(name))
                {
                    _allowedMeters.Add(name.Trim());
                }
            }
        }

        _listener = new MeterListener
        {
            InstrumentPublished = OnInstrumentPublished,
        };
        _listener.SetMeasurementEventCallback<long>(OnLongMeasurement);
        _listener.SetMeasurementEventCallback<int>(OnIntMeasurement);
        _listener.SetMeasurementEventCallback<double>(OnDoubleMeasurement);
        _listener.Start();
    }

    /// <summary>
    /// Renders all collected metrics in Prometheus text exposition format 0.0.4.
    /// </summary>
    public string RenderPrometheusText()
    {
        _listener.RecordObservableInstruments();

        var sb = new StringBuilder(4096);
        var sorted = _families.Values.OrderBy(static f => f.PrometheusName, StringComparer.Ordinal).ToArray();
        foreach (var family in sorted)
        {
            family.WritePrometheus(sb);
        }

        if (sb.Length == 0)
        {
            sb.Append("# HELP crawler_exporter_up Native Crawler V7 Prometheus MeterListener exporter status.\n");
            sb.Append("# TYPE crawler_exporter_up gauge\n");
            sb.Append("crawler_exporter_up 1\n");
        }

        return sb.ToString();
    }

    /// <summary>Normalizes a .NET metric name into a valid Prometheus identifier.</summary>
    public static string SanitizeMetricName(string rawName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rawName);
        var sb = new StringBuilder(rawName.Length);
        for (var i = 0; i < rawName.Length; i++)
        {
            var ch = rawName[i];
            if (char.IsAsciiLetterOrDigit(ch) || ch == '_' || ch == ':')
            {
                sb.Append(char.ToLowerInvariant(ch));
            }
            else
            {
                sb.Append('_');
            }
        }

        if (sb.Length == 0 || char.IsAsciiDigit(sb[0]))
        {
            sb.Insert(0, '_');
        }

        return sb.ToString();
    }

    /// <summary>
    /// Builds a canonical Prometheus label-set string containing ONLY whitelisted low-cardinality tags.
    /// High-cardinality tags (e.g., <c>task_id</c>, <c>run_id</c>, <c>url</c>, <c>tenant_id</c>, <c>business_key</c>) are dropped.
    /// </summary>
    public static string BuildFilteredLabelSet(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (tags.IsEmpty)
        {
            return string.Empty;
        }

        var deduped = new Dictionary<string, string>(tags.Length, StringComparer.Ordinal);
        for (var i = 0; i < tags.Length; i++)
        {
            var kv = tags[i];
            if (string.IsNullOrWhiteSpace(kv.Key))
            {
                continue;
            }

            var normalizedKey = kv.Key.Trim().ToLowerInvariant();
            if (!AllowedTagNames.Contains(normalizedKey))
            {
                continue;
            }

            var rawVal = Convert.ToString(kv.Value, CultureInfo.InvariantCulture) ?? string.Empty;
            var bounded = rawVal.Length > 64 ? rawVal[..64] : rawVal;
            deduped[normalizedKey] = bounded;
        }

        if (deduped.Count == 0)
        {
            return string.Empty;
        }

        var filtered = deduped.OrderBy(static kv => kv.Key, StringComparer.Ordinal).ToArray();
        var sb = new StringBuilder(filtered.Length * 20);
        for (var i = 0; i < filtered.Length; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            sb.Append(filtered[i].Key);
            sb.Append("=\"");
            AppendEscapedLabelValue(sb, filtered[i].Value);
            sb.Append('"');
        }

        return sb.ToString();
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _listener.Dispose();
        }
    }

    private void OnInstrumentPublished(Instrument instrument, MeterListener listener)
    {
        if (!_allowedMeters.Contains(instrument.Meter.Name))
        {
            return;
        }

        var kind = ClassifyInstrument(instrument);
        var promName = SanitizeMetricName(instrument.Name);
        var help = string.IsNullOrWhiteSpace(instrument.Description)
            ? instrument.Name
            : instrument.Description;

        _families.GetOrAdd(promName, _ => new MetricFamily(promName, help, kind));
        listener.EnableMeasurementEvents(instrument);
    }

    private void OnLongMeasurement(
        Instrument instrument,
        long measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags,
        object? state) =>
        RecordDouble(instrument, measurement, tags);

    private void OnIntMeasurement(
        Instrument instrument,
        int measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags,
        object? state) =>
        RecordDouble(instrument, measurement, tags);

    private void OnDoubleMeasurement(
        Instrument instrument,
        double measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags,
        object? state) =>
        RecordDouble(instrument, measurement, tags);

    private void RecordDouble(
        Instrument instrument,
        double value,
        ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (!double.IsFinite(value))
        {
            return;
        }

        var promName = SanitizeMetricName(instrument.Name);
        var family = _families.GetOrAdd(
            promName,
            _ => new MetricFamily(
                promName,
                string.IsNullOrWhiteSpace(instrument.Description) ? instrument.Name : instrument.Description,
                ClassifyInstrument(instrument)));

        var labelKey = BuildFilteredLabelSet(tags);
        family.Record(labelKey, value);
    }

    private static PrometheusMetricKind ClassifyInstrument(Instrument instrument)
    {
        var typeName = instrument.GetType().Name;
        if (typeName.StartsWith("Histogram", StringComparison.Ordinal))
        {
            return PrometheusMetricKind.Histogram;
        }

        if (typeName.StartsWith("Counter", StringComparison.Ordinal))
        {
            return PrometheusMetricKind.AdditiveCounter;
        }

        if (typeName.StartsWith("ObservableCounter", StringComparison.Ordinal))
        {
            return PrometheusMetricKind.SnapshotCounter;
        }

        if (typeName.StartsWith("UpDownCounter", StringComparison.Ordinal))
        {
            return PrometheusMetricKind.AdditiveGauge;
        }

        // ObservableUpDownCounter, Gauge, ObservableGauge all emit latest snapshot values.
        return PrometheusMetricKind.SnapshotGauge;
    }

    private static void AppendEscapedHelpText(StringBuilder sb, string text)
    {
        for (var i = 0; i < text.Length; i++)
        {
            var ch = text[i];
            switch (ch)
            {
                case '\\':
                    sb.Append(@"\\");
                    break;
                case '\n':
                    sb.Append("\\n");
                    break;
                case '\r':
                    break;
                default:
                    sb.Append(ch);
                    break;
            }
        }
    }

    private static void AppendEscapedLabelValue(StringBuilder sb, string value)
    {
        for (var i = 0; i < value.Length; i++)
        {
            var ch = value[i];
            switch (ch)
            {
                case '\\':
                    sb.Append(@"\\");
                    break;
                case '"':
                    sb.Append("\\\"");
                    break;
                case '\n':
                    sb.Append("\\n");
                    break;
                case '\r':
                    break;
                default:
                    sb.Append(ch);
                    break;
            }
        }
    }

    private enum PrometheusMetricKind
    {
        AdditiveCounter,
        SnapshotCounter,
        AdditiveGauge,
        SnapshotGauge,
        Histogram,
    }

    private sealed class MetricFamily(string prometheusName, string help, PrometheusMetricKind kind)
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<string, SeriesState> _series = new(StringComparer.Ordinal);

        public string PrometheusName { get; } = prometheusName;

        public void Record(string labelSet, double value)
        {
            lock (_gate)
            {
                if (!_series.TryGetValue(labelSet, out var state))
                {
                    if (_series.Count >= MaxSeriesPerMetric)
                    {
                        return;
                    }

                    state = new SeriesState(kind == PrometheusMetricKind.Histogram ? DefaultHistogramBuckets.Length : 0);
                    _series[labelSet] = state;
                }

                switch (kind)
                {
                    case PrometheusMetricKind.AdditiveCounter:
                    case PrometheusMetricKind.AdditiveGauge:
                        state.Scalar += value;
                        break;
                    case PrometheusMetricKind.SnapshotCounter:
                    case PrometheusMetricKind.SnapshotGauge:
                        state.Scalar = value;
                        break;
                    case PrometheusMetricKind.Histogram:
                        state.Count++;
                        state.Sum += value;
                        for (var i = 0; i < DefaultHistogramBuckets.Length; i++)
                        {
                            if (value <= DefaultHistogramBuckets[i])
                            {
                                state.BucketCounts[i]++;
                            }
                        }

                        break;
                }
            }
        }

        public void WritePrometheus(StringBuilder sb)
        {
            KeyValuePair<string, SeriesState>[] snapshot;
            lock (_gate)
            {
                if (_series.Count == 0)
                {
                    return;
                }

                snapshot = _series
                    .OrderBy(static kv => kv.Key, StringComparer.Ordinal)
                    .Select(static kv => new KeyValuePair<string, SeriesState>(kv.Key, kv.Value.Clone()))
                    .ToArray();
            }

            var typeToken = kind switch
            {
                PrometheusMetricKind.AdditiveCounter or PrometheusMetricKind.SnapshotCounter => "counter",
                PrometheusMetricKind.Histogram => "histogram",
                _ => "gauge",
            };

            sb.Append("# HELP ").Append(PrometheusName).Append(' ');
            AppendEscapedHelpText(sb, help);
            sb.Append('\n');
            sb.Append("# TYPE ").Append(PrometheusName).Append(' ').Append(typeToken).Append('\n');

            foreach (var (labels, state) in snapshot)
            {
                if (kind == PrometheusMetricKind.Histogram)
                {
                    for (var i = 0; i < DefaultHistogramBuckets.Length; i++)
                    {
                        var le = DefaultHistogramBuckets[i].ToString(CultureInfo.InvariantCulture);
                        var bucketLabels = string.IsNullOrEmpty(labels)
                            ? $"le=\"{le}\""
                            : $"{labels},le=\"{le}\"";
                        sb.Append(PrometheusName).Append("_bucket{").Append(bucketLabels).Append("} ")
                            .Append(state.BucketCounts[i].ToString(CultureInfo.InvariantCulture)).Append('\n');
                    }

                    var infLabels = string.IsNullOrEmpty(labels)
                        ? "le=\"+Inf\""
                        : $"{labels},le=\"+Inf\"";
                    sb.Append(PrometheusName).Append("_bucket{").Append(infLabels).Append("} ")
                        .Append(state.Count.ToString(CultureInfo.InvariantCulture)).Append('\n');

                    AppendLabeledMetric(sb, $"{PrometheusName}_sum", labels, state.Sum);
                    AppendLabeledMetric(sb, $"{PrometheusName}_count", labels, state.Count);
                }
                else
                {
                    AppendLabeledMetric(sb, PrometheusName, labels, state.Scalar);
                }
            }
        }

        private static void AppendLabeledMetric(StringBuilder sb, string metricName, string labels, double value)
        {
            sb.Append(metricName);
            if (!string.IsNullOrEmpty(labels))
            {
                sb.Append('{').Append(labels).Append('}');
            }

            sb.Append(' ').Append(value.ToString("G17", CultureInfo.InvariantCulture)).Append('\n');
        }
    }

    private sealed class SeriesState(int bucketCount)
    {
        public double Scalar { get; set; }
        public long Count { get; set; }
        public double Sum { get; set; }
        public long[] BucketCounts { get; } = bucketCount > 0 ? new long[bucketCount] : [];

        public SeriesState Clone()
        {
            var copy = new SeriesState(BucketCounts.Length)
            {
                Scalar = Scalar,
                Count = Count,
                Sum = Sum,
            };
            if (BucketCounts.Length > 0)
            {
                Array.Copy(BucketCounts, copy.BucketCounts, BucketCounts.Length);
            }

            return copy;
        }
    }
}
