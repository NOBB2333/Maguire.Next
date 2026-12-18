using System.Collections.Concurrent;

namespace Crawler.Benchmarks.WorkloadServer;

/// <summary>
/// Immutable per-request telemetry capture recorded by <see cref="WorkloadServerTelemetry"/>.
/// </summary>
public sealed record CapturedRequestRecord(
    string Method,
    string Path,
    DateTimeOffset ReceivedAtUtc,
    IReadOnlyDictionary<string, string[]> Headers,
    IReadOnlyDictionary<string, string> Cookies);

/// <summary>
/// Immutable telemetry snapshot returned by <c>GET /api/metrics/counts</c> and <see cref="WorkloadServerTelemetry.GetSnapshot"/>.
/// </summary>
public sealed record WorkloadTelemetrySnapshot(
    long TotalPhysicalRequests,
    long ActiveInFlightRequests,
    long PeakInFlightRequests,
    IReadOnlyDictionary<string, long> EndpointCounts,
    IReadOnlyList<CapturedRequestRecord> RecentCaptures);

/// <summary>
/// Thread-safe physical request telemetry tracker for <see cref="WorkloadServerApp"/>.
/// Maintains exact atomic counters, peak concurrency watermarks, and a bounded ring of captured headers/cookies.
/// </summary>
public sealed class WorkloadServerTelemetry
{
    private readonly int _maxRecentCaptures;
    private readonly ConcurrentDictionary<string, long> _endpointCounts = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, DimensionTracker> _dimensions = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentQueue<CapturedRequestRecord> _recentCaptures = new();

    private long _totalPhysicalRequests;
    private long _activeInFlightRequests;
    private long _peakInFlightRequests;
    private int _captureQueueCount;

    /// <summary>Initializes a <see cref="WorkloadServerTelemetry"/> with a bounded recent-capture capacity.</summary>
    public WorkloadServerTelemetry(int maxRecentCaptures = 2048)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRecentCaptures);
        _maxRecentCaptures = maxRecentCaptures;
    }

    /// <summary>Gets the exact count of physical workload HTTP requests received (excluding <c>/health</c> and <c>/api/metrics/counts</c>).</summary>
    public long TotalPhysicalRequests => Volatile.Read(ref _totalPhysicalRequests);

    /// <summary>Gets the number of currently active in-flight requests.</summary>
    public long ActiveInFlightRequests => Volatile.Read(ref _activeInFlightRequests);

    /// <summary>Gets the observed peak concurrent in-flight request count.</summary>
    public long PeakInFlightRequests => Volatile.Read(ref _peakInFlightRequests);

    /// <summary>Records request arrival, updates active/peak concurrency, and stores a bounded header/cookie capture.</summary>
    public void BeginRequest(
        string method,
        string path,
        DateTimeOffset receivedAtUtc,
        IReadOnlyDictionary<string, string[]> headers,
        IReadOnlyDictionary<string, string> cookies)
    {
        RecordArrivalCore(method, path, receivedAtUtc, headers, cookies);
    }

    /// <summary>
    /// Records request arrival, updates global and per-dimension (<c>path:</c>, <c>tenant:</c>, <c>spider:</c>, <c>source:</c>, <c>run:</c>)
    /// active/peak in-flight watermarks, and returns the tracked dimension keys to pass to <see cref="EndTrackedRequest"/>.
    /// </summary>
    public IReadOnlyList<string> BeginTrackedRequest(
        string method,
        string path,
        DateTimeOffset receivedAtUtc,
        IReadOnlyDictionary<string, string[]> headers,
        IReadOnlyDictionary<string, string> cookies)
    {
        RecordArrivalCore(method, path, receivedAtUtc, headers, cookies);

        var dimKeys = ExtractDimensionKeys(path, headers);
        for (var i = 0; i < dimKeys.Count; i++)
        {
            var tracker = _dimensions.GetOrAdd(dimKeys[i], static _ => new DimensionTracker());
            tracker.Enter();
        }

        return dimKeys;
    }

    private void RecordArrivalCore(
        string method,
        string path,
        DateTimeOffset receivedAtUtc,
        IReadOnlyDictionary<string, string[]> headers,
        IReadOnlyDictionary<string, string> cookies)
    {
        Interlocked.Increment(ref _totalPhysicalRequests);
        var active = Interlocked.Increment(ref _activeInFlightRequests);
        UpdatePeak(active);

        _endpointCounts.AddOrUpdate(path, 1L, static (_, current) => current + 1L);

        _recentCaptures.Enqueue(new CapturedRequestRecord(method, path, receivedAtUtc, headers, cookies));
        if (Interlocked.Increment(ref _captureQueueCount) > _maxRecentCaptures &&
            _recentCaptures.TryDequeue(out _))
        {
            Interlocked.Decrement(ref _captureQueueCount);
        }
    }

    /// <summary>Records request completion and decrements the active in-flight counter.</summary>
    public void EndRequest() => Interlocked.Decrement(ref _activeInFlightRequests);

    /// <summary>Records request completion and decrements both global and per-dimension active in-flight counters.</summary>
    public void EndTrackedRequest(IReadOnlyList<string> dimensionKeys)
    {
        for (var i = 0; i < dimensionKeys.Count; i++)
        {
            if (_dimensions.TryGetValue(dimensionKeys[i], out var tracker))
            {
                tracker.Exit();
            }
        }

        Interlocked.Decrement(ref _activeInFlightRequests);
    }

    /// <summary>Returns the exact observed peak simultaneous in-flight count for a dimension key (e.g., <c>"source:shared-src"</c>).</summary>
    public long GetDimensionPeakInFlight(string dimensionKey) =>
        _dimensions.TryGetValue(dimensionKey, out var tracker) ? tracker.PeakInFlight : 0L;

    /// <summary>Returns the current active in-flight count for a dimension key.</summary>
    public long GetDimensionActiveInFlight(string dimensionKey) =>
        _dimensions.TryGetValue(dimensionKey, out var tracker) ? tracker.ActiveInFlight : 0L;

    /// <summary>Returns the total physical request count for a dimension key.</summary>
    public long GetDimensionTotalRequests(string dimensionKey) =>
        _dimensions.TryGetValue(dimensionKey, out var tracker) ? tracker.TotalRequests : 0L;

    /// <summary>Returns the exact request count for a given normalized path.</summary>
    public long GetEndpointCount(string path) =>
        _endpointCounts.TryGetValue(path, out var count) ? count : 0L;

    /// <summary>Returns all currently retained captures for <paramref name="path"/>.</summary>
    public IReadOnlyList<CapturedRequestRecord> GetCapturesForPath(string path) =>
        _recentCaptures
            .Where(c => string.Equals(c.Path, path, StringComparison.OrdinalIgnoreCase))
            .ToArray();

    /// <summary>Produces a point-in-time immutable telemetry snapshot.</summary>
    public WorkloadTelemetrySnapshot GetSnapshot() => new(
        TotalPhysicalRequests: TotalPhysicalRequests,
        ActiveInFlightRequests: ActiveInFlightRequests,
        PeakInFlightRequests: PeakInFlightRequests,
        EndpointCounts: new Dictionary<string, long>(_endpointCounts, StringComparer.OrdinalIgnoreCase),
        RecentCaptures: _recentCaptures.ToArray());

    /// <summary>Resets all counters and captured request records (intended for test isolation).</summary>
    public void Reset()
    {
        Interlocked.Exchange(ref _totalPhysicalRequests, 0L);
        Interlocked.Exchange(ref _activeInFlightRequests, 0L);
        Interlocked.Exchange(ref _peakInFlightRequests, 0L);
        _endpointCounts.Clear();
        _dimensions.Clear();
        while (_recentCaptures.TryDequeue(out _))
        {
            Interlocked.Decrement(ref _captureQueueCount);
        }

        Interlocked.Exchange(ref _captureQueueCount, 0);
    }

    private static List<string> ExtractDimensionKeys(string path, IReadOnlyDictionary<string, string[]> headers)
    {
        var keys = new List<string>(5) { "path:" + path };
        AddHeaderDimension(keys, headers, "X-Tenant-Id", "tenant:");
        AddHeaderDimension(keys, headers, "X-Spider-Id", "spider:");
        AddHeaderDimension(keys, headers, "X-Source-Id", "source:");
        AddHeaderDimension(keys, headers, "X-Run-Id", "run:");
        return keys;
    }

    private static void AddHeaderDimension(
        List<string> keys,
        IReadOnlyDictionary<string, string[]> headers,
        string headerName,
        string prefix)
    {
        if (headers.TryGetValue(headerName, out var values) &&
            values.Length > 0 &&
            !string.IsNullOrWhiteSpace(values[0]))
        {
            keys.Add(prefix + values[0].Trim());
        }
    }

    private void UpdatePeak(long candidate)
    {
        while (true)
        {
            var observed = Volatile.Read(ref _peakInFlightRequests);
            if (candidate <= observed)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _peakInFlightRequests, candidate, observed) == observed)
            {
                return;
            }
        }
    }

    private sealed class DimensionTracker
    {
        private long _total;
        private long _active;
        private long _peak;

        public long TotalRequests => Volatile.Read(ref _total);

        public long ActiveInFlight => Volatile.Read(ref _active);

        public long PeakInFlight => Volatile.Read(ref _peak);

        public void Enter()
        {
            Interlocked.Increment(ref _total);
            var active = Interlocked.Increment(ref _active);
            while (true)
            {
                var observed = Volatile.Read(ref _peak);
                if (active <= observed)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _peak, active, observed) == observed)
                {
                    return;
                }
            }
        }

        public void Exit() => Interlocked.Decrement(ref _active);
    }
}
