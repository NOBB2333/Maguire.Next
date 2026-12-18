using System.Collections.Concurrent;

namespace Crawler.Scheduling.Resources;

/// <summary>
/// Configuration options for <see cref="AutoThrottleController"/> (Design 08 §1–§2, P18).
/// AutoThrottle ONLY adapts within configured hard limits and never overrides authorization caps.
/// </summary>
public sealed class AutoThrottleOptions
{
    /// <summary>Gets or sets a value indicating whether adaptive AIMD concurrency throttling is enabled (default <see langword="true"/>).</summary>
    public bool Enabled { get; init; } = true;

    /// <summary>Gets or sets the minimum adaptive concurrency floor (still clamped to &lt;= configured hard limit, default 1).</summary>
    public long MinConcurrency { get; init; } = 1;

    /// <summary>Gets or sets the maximum adaptive concurrency ceiling (default 200).</summary>
    public long MaxConcurrency { get; init; } = 200;

    /// <summary>Gets or sets the initial concurrency target for newly observed scopes (default 10).</summary>
    public long InitialConcurrency { get; init; } = 10;

    /// <summary>Gets or sets the target healthy response latency below which concurrency increases additively (default 150ms).</summary>
    public TimeSpan TargetLatency { get; init; } = TimeSpan.FromMilliseconds(150);

    /// <summary>Gets or sets the upper latency threshold above which concurrency backs off multiplicatively (default 500ms).</summary>
    public TimeSpan LatencyUpperThreshold { get; init; } = TimeSpan.FromMilliseconds(500);

    /// <summary>Gets or sets the EWMA smoothing factor in (0, 1] applied to observed latencies (default 0.25).</summary>
    public double LatencySmoothingAlpha { get; init; } = 0.25;

    /// <summary>Gets or sets the additive increase increment per healthy observation (default 1.0).</summary>
    public double AdditiveIncreaseStep { get; init; } = 1.0;

    /// <summary>Gets or sets the multiplicative decrease factor in (0, 1) on congestion or 429/503 (default 0.5).</summary>
    public double MultiplicativeDecreaseFactor { get; init; } = 0.5;

    /// <summary>Gets or sets the maximum number of distinct scope entries retained in memory before idle eviction (default 4,096; P18).</summary>
    public int MaxTrackedScopes { get; init; } = 4_096;

    /// <summary>Gets or sets the idle duration after which untouched scope state entries may be evicted (default 30m; P18).</summary>
    public TimeSpan IdleScopeEvictionThreshold { get; init; } = TimeSpan.FromMinutes(30);

    /// <summary>Validates options.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MinConcurrency);
        if (MaxConcurrency < MinConcurrency)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxConcurrency),
                MaxConcurrency,
                $"MaxConcurrency ({MaxConcurrency}) must be >= MinConcurrency ({MinConcurrency}).");
        }

        if (InitialConcurrency < MinConcurrency || InitialConcurrency > MaxConcurrency)
        {
            throw new ArgumentOutOfRangeException(
                nameof(InitialConcurrency),
                InitialConcurrency,
                $"InitialConcurrency ({InitialConcurrency}) must lie within [{MinConcurrency}, {MaxConcurrency}].");
        }

        if (TargetLatency <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(TargetLatency), "TargetLatency must be positive.");
        }

        if (LatencyUpperThreshold < TargetLatency)
        {
            throw new ArgumentOutOfRangeException(nameof(LatencyUpperThreshold), "LatencyUpperThreshold must be >= TargetLatency.");
        }

        if (LatencySmoothingAlpha is <= 0.0 or > 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(LatencySmoothingAlpha), "LatencySmoothingAlpha must be in (0, 1].");
        }

        if (AdditiveIncreaseStep <= 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(AdditiveIncreaseStep), "AdditiveIncreaseStep must be positive.");
        }

        if (MultiplicativeDecreaseFactor is <= 0.0 or >= 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(MultiplicativeDecreaseFactor), "MultiplicativeDecreaseFactor must be in (0, 1).");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxTrackedScopes);
        if (IdleScopeEvictionThreshold <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(IdleScopeEvictionThreshold), "IdleScopeEvictionThreshold must be positive.");
        }
    }
}

/// <summary>
/// Diagnostic snapshot of adaptive throttling state for a single source/scope key.
/// </summary>
public readonly record struct AutoThrottleScopeSnapshot(
    string ScopeKey,
    long AdaptiveTargetConcurrency,
    double EwmaLatencyMs,
    long SampleCount);

/// <summary>
/// AIMD / latency-feedback adaptive concurrency controller strictly bounded within
/// <c>[MinConcurrency, MaxConcurrency]</c>, always clamped <c>&lt;=</c> every configured hard limit,
/// and memory-bounded via idle scope eviction (Design 08 §1–§2, P18: never substitutes for rate limiting or bypasses hard quotas).
/// </summary>
public sealed class AutoThrottleController
{
    private readonly AutoThrottleOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, ScopeThrottleState> _scopes = new(StringComparer.Ordinal);
    private int _evictionInProgress;

    /// <summary>Initializes an <see cref="AutoThrottleController"/> with validated options.</summary>
    public AutoThrottleController(AutoThrottleOptions? options = null, TimeProvider? timeProvider = null)
    {
        _options = options ?? new AutoThrottleOptions();
        _options.Validate();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the active configuration options.</summary>
    public AutoThrottleOptions Options => _options;

    /// <summary>Gets the current count of tracked adaptive scope states (bounded by <see cref="AutoThrottleOptions.MaxTrackedScopes"/>).</summary>
    public int TrackedScopeCount => _scopes.Count;

    /// <summary>
    /// Records a successful request latency observation for <paramref name="scopeKey"/>,
    /// applying additive increase when latency is healthy or multiplicative decrease when latency exceeds threshold.
    /// </summary>
    /// <returns>The updated adaptive concurrency target clamped to <c>[MinConcurrency, MaxConcurrency]</c>.</returns>
    public long RecordSuccess(string scopeKey, TimeSpan observedLatency)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        if (observedLatency < TimeSpan.Zero)
        {
            observedLatency = TimeSpan.Zero;
        }

        var nowTs = _timeProvider.GetTimestamp();
        var state = GetOrCreateState(scopeKey.Trim(), nowTs);
        if (!_options.Enabled)
        {
            return state.GetTarget(nowTs);
        }

        return state.RecordSuccess(observedLatency.TotalMilliseconds, nowTs, _options);
    }

    /// <summary>
    /// Records a downstream congestion/throttle signal (e.g., HTTP 429, 503, timeout) for <paramref name="scopeKey"/>,
    /// immediately applying multiplicative decrease toward <see cref="AutoThrottleOptions.MinConcurrency"/>.
    /// </summary>
    /// <returns>The updated adaptive concurrency target clamped to <c>[MinConcurrency, MaxConcurrency]</c>.</returns>
    public long RecordCongestion(string scopeKey, bool isSevereThrottle = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        var nowTs = _timeProvider.GetTimestamp();
        var state = GetOrCreateState(scopeKey.Trim(), nowTs);
        if (!_options.Enabled)
        {
            return state.GetTarget(nowTs);
        }

        return state.RecordCongestion(isSevereThrottle, nowTs, _options);
    }

    /// <summary>
    /// Computes the effective concurrency ceiling for <paramref name="scopeKey"/> strictly guaranteed to satisfy
    /// <c>result &lt;= configuredHardLimit</c> (and <c>0</c> whenever <paramref name="configuredHardLimit"/> is <c>0</c>).
    /// </summary>
    public long GetEffectiveConcurrencyLimit(string scopeKey, long configuredHardLimit)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        if (configuredHardLimit <= 0)
        {
            return 0L;
        }

        if (!_options.Enabled)
        {
            return configuredHardLimit;
        }

        var nowTs = _timeProvider.GetTimestamp();
        var state = GetOrCreateState(scopeKey.Trim(), nowTs);
        var adaptive = Math.Clamp(state.GetTarget(nowTs), _options.MinConcurrency, _options.MaxConcurrency);
        return Math.Min(configuredHardLimit, adaptive);
    }

    /// <summary>Returns a point-in-time adaptive throttling diagnostic snapshot for <paramref name="scopeKey"/>.</summary>
    public AutoThrottleScopeSnapshot GetSnapshot(string scopeKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        var normalized = scopeKey.Trim();
        var nowTs = _timeProvider.GetTimestamp();
        if (_scopes.TryGetValue(normalized, out var existing))
        {
            return existing.GetSnapshot(normalized);
        }

        return new AutoThrottleScopeSnapshot(normalized, _options.InitialConcurrency, 0.0, 0L);
    }

    /// <summary>Explicitly evicts idle scope states older than <see cref="AutoThrottleOptions.IdleScopeEvictionThreshold"/>.</summary>
    public int EvictIdleScopes()
    {
        var nowTs = _timeProvider.GetTimestamp();
        var removed = 0;
        foreach (var kvp in _scopes)
        {
            if (_timeProvider.GetElapsedTime(kvp.Value.LastTouchedTimestamp, nowTs) >= _options.IdleScopeEvictionThreshold)
            {
                if (_scopes.TryRemove(kvp.Key, out _))
                {
                    removed++;
                }
            }
        }

        return removed;
    }

    private ScopeThrottleState GetOrCreateState(string scopeKey, long nowTs)
    {
        if (_scopes.TryGetValue(scopeKey, out var existing))
        {
            existing.Touch(nowTs);
            return existing;
        }

        var created = new ScopeThrottleState(_options.InitialConcurrency, nowTs);
        var actual = _scopes.GetOrAdd(scopeKey, created);
        if (ReferenceEquals(actual, created) && _scopes.Count > _options.MaxTrackedScopes)
        {
            TrySweepOverCapacity(nowTs, protectKey: scopeKey);
        }

        return actual;
    }

    private void TrySweepOverCapacity(long nowTs, string protectKey)
    {
        if (Interlocked.Exchange(ref _evictionInProgress, 1) != 0)
        {
            return;
        }

        try
        {
            foreach (var kvp in _scopes)
            {
                if (string.Equals(kvp.Key, protectKey, StringComparison.Ordinal))
                {
                    continue;
                }

                if (_timeProvider.GetElapsedTime(kvp.Value.LastTouchedTimestamp, nowTs) >= _options.IdleScopeEvictionThreshold)
                {
                    _scopes.TryRemove(kvp.Key, out _);
                }
            }

            if (_scopes.Count > _options.MaxTrackedScopes)
            {
                var excess = _scopes.Count - _options.MaxTrackedScopes;
                var candidates = new List<(string Key, long LastTs)>(_scopes.Count);
                foreach (var kvp in _scopes)
                {
                    if (!string.Equals(kvp.Key, protectKey, StringComparison.Ordinal))
                    {
                        candidates.Add((kvp.Key, kvp.Value.LastTouchedTimestamp));
                    }
                }

                candidates.Sort(static (a, b) => a.LastTs.CompareTo(b.LastTs));
                var removeCount = Math.Min(excess, candidates.Count);
                for (var i = 0; i < removeCount; i++)
                {
                    _scopes.TryRemove(candidates[i].Key, out _);
                }
            }
        }
        finally
        {
            Volatile.Write(ref _evictionInProgress, 0);
        }
    }

    private sealed class ScopeThrottleState(long initialTarget, long createdTs)
    {
        private readonly Lock _lock = new();
        private double _targetConcurrency = initialTarget;
        private double _ewmaLatencyMs;
        private long _sampleCount;
        private long _lastTouchedTimestamp = createdTs;

        public long LastTouchedTimestamp => Volatile.Read(ref _lastTouchedTimestamp);

        public void Touch(long nowTs) => Volatile.Write(ref _lastTouchedTimestamp, nowTs);

        public long GetTarget(long nowTs)
        {
            Volatile.Write(ref _lastTouchedTimestamp, nowTs);
            lock (_lock)
            {
                return Math.Max(1L, (long)Math.Floor(_targetConcurrency));
            }
        }

        public long RecordSuccess(double latencyMs, long nowTs, AutoThrottleOptions options)
        {
            Volatile.Write(ref _lastTouchedTimestamp, nowTs);
            lock (_lock)
            {
                _sampleCount++;
                _ewmaLatencyMs = _sampleCount == 1
                    ? latencyMs
                    : (options.LatencySmoothingAlpha * latencyMs) + ((1.0 - options.LatencySmoothingAlpha) * _ewmaLatencyMs);

                if (_ewmaLatencyMs <= options.TargetLatency.TotalMilliseconds)
                {
                    _targetConcurrency = Math.Min(
                        options.MaxConcurrency,
                        _targetConcurrency + options.AdditiveIncreaseStep);
                }
                else if (_ewmaLatencyMs > options.LatencyUpperThreshold.TotalMilliseconds)
                {
                    _targetConcurrency = Math.Max(
                        options.MinConcurrency,
                        _targetConcurrency * options.MultiplicativeDecreaseFactor);
                }

                return Math.Clamp((long)Math.Floor(_targetConcurrency), options.MinConcurrency, options.MaxConcurrency);
            }
        }

        public long RecordCongestion(bool isSevereThrottle, long nowTs, AutoThrottleOptions options)
        {
            Volatile.Write(ref _lastTouchedTimestamp, nowTs);
            lock (_lock)
            {
                _sampleCount++;
                var factor = isSevereThrottle
                    ? options.MultiplicativeDecreaseFactor
                    : Math.Min(0.9, (1.0 + options.MultiplicativeDecreaseFactor) * 0.5);
                _targetConcurrency = Math.Max(options.MinConcurrency, Math.Floor(_targetConcurrency * factor));
                return Math.Clamp((long)Math.Floor(_targetConcurrency), options.MinConcurrency, options.MaxConcurrency);
            }
        }

        public AutoThrottleScopeSnapshot GetSnapshot(string scopeKey)
        {
            lock (_lock)
            {
                return new AutoThrottleScopeSnapshot(
                    scopeKey,
                    Math.Max(1L, (long)Math.Floor(_targetConcurrency)),
                    _ewmaLatencyMs,
                    _sampleCount);
            }
        }
    }
}
