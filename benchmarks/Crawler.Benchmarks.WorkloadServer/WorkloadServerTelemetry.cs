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
        while (_recentCaptures.TryDequeue(out _))
        {
            Interlocked.Decrement(ref _captureQueueCount);
        }

        Interlocked.Exchange(ref _captureQueueCount, 0);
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
}
