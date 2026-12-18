using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;

namespace Crawler.Scheduling.Resources;

/// <summary>
/// Configuration options for <see cref="ClusterResourceGovernor"/> (Design 08 §4.1–§4.3, TECHNICAL-SPEC.md §12.3.4).
/// </summary>
public sealed class ClusterResourceGovernorOptions
{
    /// <summary>Gets or sets the owning worker identifier stamped onto issued quota grants.</summary>
    public WorkerId WorkerId { get; init; } = new("worker-local");

    /// <summary>Gets or sets the monotonic worker incarnation stamped onto issued quota grants (default 1).</summary>
    public long WorkerIncarnation { get; init; } = 1;

    /// <summary>Gets or sets the default lease duration requested for authoritative grants (default 30s).</summary>
    public TimeSpan DefaultGrantLeaseDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the initial polling backoff when waiting for remote worker capacity release (default 5ms).</summary>
    public TimeSpan InitialPollDelay { get; init; } = TimeSpan.FromMilliseconds(5);

    /// <summary>Gets or sets the maximum polling backoff when waiting for remote worker capacity release (default 50ms).</summary>
    public TimeSpan MaxPollDelay { get; init; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets or sets a value indicating whether an unreachable <see cref="IQuotaGrantAuthority"/> fails closed immediately
    /// with <see cref="WaitReason.GrantUnavailable"/> rather than retrying until timeout (default <see langword="true"/>).
    /// </summary>
    public bool FailFastOnAuthorityOutage { get; init; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether bounded local rate-credit batching is enabled for single-unit
    /// <see cref="ResourceKind.RequestRate"/> requests (default <see langword="false"/>).
    /// Cached credits are strictly bounded by <see cref="RateCreditBatchSize"/>, <see cref="MaxRateCreditWindow"/>,
    /// <see cref="MaxRateCreditCacheEntries"/>, and the authoritative policy catalog version, and are revoked
    /// immediately on any remote or local dynamic rate reduction (Design 08 §4.3).
    /// </summary>
    public bool EnableBoundedRateCreditBatching { get; init; }

    /// <summary>Gets or sets the bounded batch size when <see cref="EnableBoundedRateCreditBatching"/> is enabled (default 8).</summary>
    public long RateCreditBatchSize { get; init; } = 8;

    /// <summary>Gets or sets the maximum local validity window for cached rate credits (default 1s).</summary>
    public TimeSpan MaxRateCreditWindow { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Gets or sets the maximum staleness allowed between authoritative policy catalog version checks before consuming
    /// cached rate credits (default <see cref="TimeSpan.Zero"/> = verify catalog version before every local consume for
    /// immediate multi-worker revocation).
    /// </summary>
    public TimeSpan RateCreditMaxStaleness { get; init; } = TimeSpan.Zero;

    /// <summary>Gets or sets the hard upper bound on distinct cached rate-credit scope buckets (default 4,096; P18).</summary>
    public int MaxRateCreditCacheEntries { get; init; } = 4_096;

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        if (!WorkerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(WorkerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(WorkerIncarnation);
        if (DefaultGrantLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(DefaultGrantLeaseDuration), "DefaultGrantLeaseDuration must be positive.");
        }

        if (InitialPollDelay <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(InitialPollDelay), "InitialPollDelay must be positive.");
        }

        if (MaxPollDelay < InitialPollDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxPollDelay), "MaxPollDelay must be >= InitialPollDelay.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(RateCreditBatchSize);
        if (MaxRateCreditWindow <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRateCreditWindow), "MaxRateCreditWindow must be positive.");
        }

        if (RateCreditMaxStaleness < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RateCreditMaxStaleness), "RateCreditMaxStaleness cannot be negative.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxRateCreditCacheEntries);
    }
}

/// <summary>
/// Production hierarchical and cross-cutting <see cref="IResourceGovernor"/> backed by an authoritative
/// <see cref="IQuotaGrantAuthority"/> (PostgreSQL, SQLite, or in-memory reference store).
/// Enforces atomic multi-scope &amp; multi-stage reservation without partial-permit holding, commit-ACK cancellation
/// leak protection via client-generated idempotency IDs, fail-closed behavior on authority outage
/// (<see cref="WaitReason.GrantUnavailable"/>), optional catalog-versioned revocable rate-credit batching,
/// and optional <see cref="AutoThrottleController"/> clamping strictly inside configured hard limits
/// (Design 08 §1–§4, TECHNICAL-SPEC.md §8.2, §12.3.4).
/// </summary>
/// <remarks>
/// When backed by a database-backed <see cref="IQuotaGrantAuthority"/> (PostgreSQL or SQLite), callers should release
/// acquired <see cref="IResourcePermit"/> instances asynchronously via <c>await using</c> / <see cref="IAsyncDisposable.DisposeAsync"/>;
/// synchronous <see cref="IDisposable.Dispose"/> blocks the calling thread while issuing the release RPC.
/// </remarks>
public sealed class ClusterResourceGovernor : IResourceGovernor, IDisposable
{
    private readonly IQuotaGrantAuthority _authority;
    private readonly ClusterResourceGovernorOptions _options;
    private readonly AutoThrottleController? _autoThrottle;
    private readonly TimeProvider _timeProvider;

    private readonly Lock _signalLock = new();
    private TaskCompletionSource _stateChanged = CreateSignal();

    private readonly ConcurrentDictionary<ResourceScopeKey, long> _pendingByScope = new();
    private readonly Lock _throttleLock = new();
    private readonly Dictionary<string, long> _localSourceInFlight = new(StringComparer.Ordinal);
    private readonly Lock _rateCacheLock = new();
    private readonly Dictionary<string, LocalRateCreditBucket> _rateCreditCache = new(StringComparer.Ordinal);
    private readonly string _instanceNonce = Guid.NewGuid().ToString("N")[..8];

    private long _observedCatalogVersion = -1;
    private long _lastCatalogCheckTs;
    private long _clientGrantSeq;
    private long _localGrantSeq;
    private long _totalConcurrencyGranted;
    private long _totalConcurrencyReleased;
    private long _totalRateTokensConsumed;
    private long _totalRatePermitsDisposed;
    private long _failedReleaseCount;
    private int _disposed;

    /// <summary>
    /// Initializes a <see cref="ClusterResourceGovernor"/> backed by <paramref name="authority"/>.
    /// </summary>
    public ClusterResourceGovernor(
        IQuotaGrantAuthority authority,
        ClusterResourceGovernorOptions? options = null,
        AutoThrottleController? autoThrottle = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(authority);
        _authority = authority;
        _options = options ?? new ClusterResourceGovernorOptions();
        _options.Validate();
        _autoThrottle = autoThrottle;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the underlying authoritative grant store.</summary>
    public IQuotaGrantAuthority Authority => _authority;

    /// <summary>Gets the governor configuration options.</summary>
    public ClusterResourceGovernorOptions Options => _options;

    /// <summary>Gets the optional adaptive throttle controller.</summary>
    public AutoThrottleController? AutoThrottle => _autoThrottle;

    /// <summary>Gets total concurrency/stage permits granted through this governor instance.</summary>
    public long TotalConcurrencyPermitsGranted => Volatile.Read(ref _totalConcurrencyGranted);

    /// <summary>Gets total concurrency/stage permits released through this governor instance (only counted when authority releases &gt; 0).</summary>
    public long TotalConcurrencyPermitsReleased => Volatile.Read(ref _totalConcurrencyReleased);

    /// <summary>Gets total rate tokens consumed through this governor instance (never refunded).</summary>
    public long TotalRateTokensConsumed => Volatile.Read(ref _totalRateTokensConsumed);

    /// <summary>Gets total rate permits disposed (audited without token refund).</summary>
    public long TotalRatePermitsDisposed => Volatile.Read(ref _totalRatePermitsDisposed);

    /// <summary>Gets the number of release calls that encountered an authority error during permit disposal.</summary>
    public long FailedReleaseCount => Volatile.Read(ref _failedReleaseCount);

    /// <summary>Gets the current count of tracked non-zero pending scope keys (bounded memory diagnostic, P18).</summary>
    public int TrackedPendingScopeCount => _pendingByScope.Count;

    /// <summary>Gets the current count of cached local rate-credit buckets (bounded memory diagnostic, P18).</summary>
    public int CachedRateBucketCount
    {
        get
        {
            lock (_rateCacheLock)
            {
                return _rateCreditCache.Count;
            }
        }
    }

    /// <summary>
    /// Immediately revokes all locally cached rate credits (e.g., upon dynamic rate reduction or cluster policy notification).
    /// </summary>
    public void RevokeLocalRateCredits()
    {
        lock (_rateCacheLock)
        {
            _rateCreditCache.Clear();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireAsync(ResourceReservationRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        // Fast path: optional bounded local rate-credit batching for single-unit RequestRate reservations (WP03-05).
        if (_options.EnableBoundedRateCreditBatching &&
            request.ResourceKind == ResourceKind.RequestRate &&
            request.Quantity == 1)
        {
            var normalizedScope = NormalizeScopeWithWorker(request.Scope);
            if (HasCachedRateCreditFor(normalizedScope))
            {
                try
                {
                    await EnsureRateCreditCatalogFreshAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch
                {
                    // Revoke local cache and fall through to AcquireAllAsync fail-closed outage handling.
                    RevokeLocalRateCredits();
                    return (await AcquireAllAsync([request], ct).ConfigureAwait(false))[0];
                }

                if (TryReserveLocalRateCredit(normalizedScope, out var reservedCredit))
                {
                    Interlocked.Increment(ref _totalRateTokensConsumed);
                    var localId = string.Create(CultureInfo.InvariantCulture, $"local-rate-{Interlocked.Increment(ref _localGrantSeq)}");
                    return new ClusterResourcePermit(
                        this,
                        localId,
                        ResourceKind.RequestRate,
                        quantity: 1,
                        reservedCredit.PolicyRevision,
                        throttleSourceKey: null,
                        waitDiagnostics: null);
                }
            }
        }

        var permits = await AcquireAllAsync([request], ct).ConfigureAwait(false);
        return permits[0];
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<IResourcePermit>> AcquireAllAsync(
        IReadOnlyList<ResourceReservationRequest> requests,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (requests.Count == 0)
        {
            return Array.AsReadOnly(Array.Empty<IResourcePermit>());
        }

        ct.ThrowIfCancellationRequested();

        var startTs = _timeProvider.GetTimestamp();
        TimeSpan? effectiveTimeout = null;
        for (var i = 0; i < requests.Count; i++)
        {
            ArgumentNullException.ThrowIfNull(requests[i]);
            if (requests[i].Timeout is { } t && (!effectiveTimeout.HasValue || t < effectiveTimeout.Value))
            {
                effectiveTimeout = t;
            }
        }

        var trackingKeys = CollectPendingTrackingKeys(requests);
        var pendingRegistered = false;

        var firstBlockingReason = WaitReason.None;
        var observedConstraints = new List<WaitReason>(4);
        var currentBackoff = _options.InitialPollDelay;
        var allowRateBatchingThisAttempt = _options.EnableBoundedRateCreditBatching;

        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();

                // Step 1: Optional AutoThrottle check (strictly local & MORE conservative than hard caps; never bypasses authority!).
                List<(string SourceKey, long Quantity)>? reservedThrottleSources = null;
                if (_autoThrottle is { Options.Enabled: true })
                {
                    if (!TryReserveAutoThrottleSlots(requests, out reservedThrottleSources))
                    {
                        if (!pendingRegistered)
                        {
                            AdjustPendingCounts(trackingKeys, +1);
                            pendingRegistered = true;
                        }

                        RecordWaitObservation(WaitReason.SourceLimit, [WaitReason.SourceLimit], ref firstBlockingReason, observedConstraints);
                        var signal = CaptureSignal();
                        await DelayOrTimeoutAsync(signal, currentBackoff, startTs, effectiveTimeout, firstBlockingReason, observedConstraints, PolicyRevision.Zero, ct)
                            .ConfigureAwait(false);
                        currentBackoff = AdvanceBackoff(currentBackoff);
                        continue;
                    }
                }

                // Step 2: Check optional bounded local rate credits for single-unit RequestRate items inside AcquireAllAsync (WP03-05).
                List<ReservedLocalRateCredit>? reservedLocalRateCredits = null;
                var authorityIndices = new List<int>(requests.Count);
                if (_options.EnableBoundedRateCreditBatching)
                {
                    var anyCacheCandidate = false;
                    for (var i = 0; i < requests.Count; i++)
                    {
                        var r = requests[i];
                        if (r.ResourceKind == ResourceKind.RequestRate &&
                            r.Quantity == 1 &&
                            HasCachedRateCreditFor(NormalizeScopeWithWorker(r.Scope)))
                        {
                            anyCacheCandidate = true;
                            break;
                        }
                    }

                    if (anyCacheCandidate)
                    {
                        try
                        {
                            await EnsureRateCreditCatalogFreshAsync(ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            ReleaseAutoThrottleSlots(reservedThrottleSources);
                            throw;
                        }
                        catch (Exception ex)
                        {
                            ReleaseAutoThrottleSlots(reservedThrottleSources);
                            RevokeLocalRateCredits();
                            (pendingRegistered, firstBlockingReason, currentBackoff) = await HandleAuthorityOutageAsync(
                                ex,
                                startTs,
                                effectiveTimeout,
                                trackingKeys,
                                pendingRegistered,
                                firstBlockingReason,
                                observedConstraints,
                                currentBackoff,
                                ct).ConfigureAwait(false);
                            continue;
                        }
                    }

                    for (var i = 0; i < requests.Count; i++)
                    {
                        var r = requests[i];
                        if (r.ResourceKind == ResourceKind.RequestRate && r.Quantity == 1)
                        {
                            var normScope = NormalizeScopeWithWorker(r.Scope);
                            if (TryReserveLocalRateCredit(normScope, out var reserved))
                            {
                                reservedLocalRateCredits ??= new List<ReservedLocalRateCredit>(2);
                                reservedLocalRateCredits.Add(reserved with { RequestIndex = i });
                                continue;
                            }
                        }

                        authorityIndices.Add(i);
                    }
                }
                else
                {
                    for (var i = 0; i < requests.Count; i++)
                    {
                        authorityIndices.Add(i);
                    }
                }

                // Fast exit when every request in the batch was satisfied by verified local rate credits.
                if (authorityIndices.Count == 0 && reservedLocalRateCredits is not null)
                {
                    var localPermits = new IResourcePermit[requests.Count];
                    for (var r = 0; r < reservedLocalRateCredits.Count; r++)
                    {
                        var item = reservedLocalRateCredits[r];
                        Interlocked.Increment(ref _totalRateTokensConsumed);
                        var localId = string.Create(CultureInfo.InvariantCulture, $"local-rate-{Interlocked.Increment(ref _localGrantSeq)}");
                        localPermits[item.RequestIndex] = new ClusterResourcePermit(
                            this,
                            localId,
                            ResourceKind.RequestRate,
                            quantity: 1,
                            item.PolicyRevision,
                            throttleSourceKey: null,
                            waitDiagnostics: null);
                    }

                    return Array.AsReadOnly(localPermits);
                }

                // Step 3: Build atomic batch grant requests with client-generated idempotency IDs on concurrency/stage grants (WP03-06).
                var grantRequests = BuildGrantRequests(requests, authorityIndices, allowRateBatchingThisAttempt, out var requestedRateBatch);

                IReadOnlyList<QuotaGrantRecord> grantResults;
                try
                {
                    grantResults = await _authority.TryAcquireBatchGrantsAsync(grantRequests, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    ReturnUnusedLocalRateCredits(reservedLocalRateCredits);
                    ReleaseAutoThrottleSlots(reservedThrottleSources);
                    // Guard against commit-ACK cancellation leak: best-effort release any client-generated concurrency grants (WP03-06).
                    await TryBestEffortReleaseClientGrantsAsync(grantRequests).ConfigureAwait(false);
                    throw;
                }
                catch (Exception ex)
                {
                    // FAIL CLOSED on authority outage (Design 08 §4.1, TECHNICAL-SPEC.md §12.3.4): zero unauthorized grants!
                    ReturnUnusedLocalRateCredits(reservedLocalRateCredits);
                    ReleaseAutoThrottleSlots(reservedThrottleSources);
                    RevokeLocalRateCredits();
                    // Also clean up any grant that may have committed right before a transport drop (WP03-06).
                    await TryBestEffortReleaseClientGrantsAsync(grantRequests).ConfigureAwait(false);

                    (pendingRegistered, firstBlockingReason, currentBackoff) = await HandleAuthorityOutageAsync(
                        ex,
                        startTs,
                        effectiveTimeout,
                        trackingKeys,
                        pendingRegistered,
                        firstBlockingReason,
                        observedConstraints,
                        currentBackoff,
                        ct).ConfigureAwait(false);
                    continue;
                }

                // Step 4: Inspect returned catalog version & verify all grants succeeded atomically.
                var allGranted = true;
                var blockingReason = WaitReason.None;
                IReadOnlyList<WaitReason>? activeConstraints = null;
                TimeSpan? retryAfterDelay = null;
                var maxRevision = PolicyRevision.Zero;
                long observedCatalogFromBatch = -1;

                for (var i = 0; i < grantResults.Count; i++)
                {
                    var gr = grantResults[i];
                    if (gr.PolicyCatalogVersion > observedCatalogFromBatch)
                    {
                        observedCatalogFromBatch = gr.PolicyCatalogVersion;
                    }

                    if (gr.PolicyRevision.Value > maxRevision.Value)
                    {
                        maxRevision = gr.PolicyRevision;
                    }

                    if (!gr.IsGranted)
                    {
                        allGranted = false;
                        if (blockingReason == WaitReason.None && gr.BlockingWaitReason != WaitReason.None)
                        {
                            blockingReason = gr.BlockingWaitReason;
                        }

                        if (gr.ActiveConstraints is { Count: > 0 })
                        {
                            activeConstraints = gr.ActiveConstraints;
                        }

                        if (gr.RetryAfterDelay.HasValue &&
                            (!retryAfterDelay.HasValue || gr.RetryAfterDelay.Value > retryAfterDelay.Value))
                        {
                            retryAfterDelay = gr.RetryAfterDelay.Value;
                        }
                    }
                }

                if (observedCatalogFromBatch >= 0)
                {
                    ObserveCatalogVersion(observedCatalogFromBatch);
                }

                if (allGranted)
                {
                    // Guard against stale popped local rate credits when PolicyCatalogVersion advanced in-flight (WP03-R2-02).
                    if (reservedLocalRateCredits is not null)
                    {
                        var currentObserved = Volatile.Read(ref _observedCatalogVersion);
                        var effectiveCatalog = observedCatalogFromBatch > currentObserved
                            ? observedCatalogFromBatch
                            : currentObserved;
                        var hasStaleLocalCredit = false;
                        for (var r = 0; r < reservedLocalRateCredits.Count; r++)
                        {
                            if (effectiveCatalog >= 0 && reservedLocalRateCredits[r].CatalogVersion < effectiveCatalog)
                            {
                                hasStaleLocalCredit = true;
                                break;
                            }
                        }

                        if (hasStaleLocalCredit)
                        {
                            await RollbackAnyPartialGrantsAsync(grantResults, grantRequests).ConfigureAwait(false);
                            ReleaseAutoThrottleSlots(reservedThrottleSources);
                            // Discard stale popped credits (never return them to cache) and re-acquire cleanly under the updated policy!
                            continue;
                        }
                    }

                    var waitDuration = firstBlockingReason != WaitReason.None
                        ? _timeProvider.GetElapsedTime(startTs)
                        : TimeSpan.Zero;
                    ResourceWaitDiagnostics? waitDiag = firstBlockingReason != WaitReason.None
                        ? new ResourceWaitDiagnostics(firstBlockingReason, observedConstraints.ToArray(), waitDuration, maxRevision)
                        : null;

                    var permits = new IResourcePermit[requests.Count];
                    if (reservedLocalRateCredits is not null)
                    {
                        for (var r = 0; r < reservedLocalRateCredits.Count; r++)
                        {
                            var item = reservedLocalRateCredits[r];
                            Interlocked.Increment(ref _totalRateTokensConsumed);
                            var localId = string.Create(CultureInfo.InvariantCulture, $"local-rate-{Interlocked.Increment(ref _localGrantSeq)}");
                            permits[item.RequestIndex] = new ClusterResourcePermit(
                                this,
                                localId,
                                ResourceKind.RequestRate,
                                quantity: 1,
                                item.PolicyRevision,
                                throttleSourceKey: null,
                                waitDiag);
                        }
                    }

                    for (var i = 0; i < authorityIndices.Count; i++)
                    {
                        var reqIdx = authorityIndices[i];
                        var req = requests[reqIdx];
                        var gr = grantResults[i];

                        if (ResourceScopeKey.IsRateResource(req.ResourceKind))
                        {
                            var consumedNow = req.Quantity;
                            var surplus = gr.GrantedQuantity - consumedNow;
                            if (surplus > 0 && _options.EnableBoundedRateCreditBatching && req.ResourceKind == ResourceKind.RequestRate)
                            {
                                StoreLocalRateCredits(
                                    grantRequests[i].ScopeVector,
                                    surplus,
                                    gr.PolicyRevision,
                                    gr.PolicyCatalogVersion,
                                    gr.ExpiresAtUtc);
                            }

                            Interlocked.Add(ref _totalRateTokensConsumed, consumedNow);
                            permits[reqIdx] = new ClusterResourcePermit(
                                this,
                                gr.GrantId,
                                req.ResourceKind,
                                consumedNow,
                                gr.PolicyRevision,
                                throttleSourceKey: null,
                                waitDiag);
                        }
                        else
                        {
                            Interlocked.Increment(ref _totalConcurrencyGranted);
                            var throttleKey = _autoThrottle is { Options.Enabled: true } &&
                                              req.ResourceKind == ResourceKind.RequestConcurrency &&
                                              !string.IsNullOrWhiteSpace(req.Scope.SourceId)
                                ? req.Scope.SourceId
                                : null;

                            permits[reqIdx] = new ClusterResourcePermit(
                                this,
                                gr.GrantId,
                                req.ResourceKind,
                                req.Quantity,
                                gr.PolicyRevision,
                                throttleKey,
                                waitDiag);
                        }
                    }

                    return Array.AsReadOnly(permits);
                }

                // Denied: return unused local rate credits, release AutoThrottle reservation, and rollback only newly issued partial grants.
                ReturnUnusedLocalRateCredits(reservedLocalRateCredits);
                ReleaseAutoThrottleSlots(reservedThrottleSources);
                await RollbackAnyPartialGrantsAsync(grantResults, grantRequests).ConfigureAwait(false);

                // If a bounded rate-credit batch was denied due to rate limit, immediately retry with exact single-unit quantity.
                if (requestedRateBatch &&
                    blockingReason == WaitReason.RateLimit &&
                    _options.RateCreditBatchSize > 1)
                {
                    allowRateBatchingThisAttempt = false;
                    continue;
                }

                if (!pendingRegistered)
                {
                    AdjustPendingCounts(trackingKeys, +1);
                    pendingRegistered = true;
                }

                RecordWaitObservation(blockingReason, activeConstraints, ref firstBlockingReason, observedConstraints);

                var waitSignal = CaptureSignal();
                var nextDelay = retryAfterDelay.HasValue
                    ? retryAfterDelay.Value
                    : currentBackoff;

                await DelayOrTimeoutAsync(
                    waitSignal,
                    nextDelay,
                    startTs,
                    effectiveTimeout,
                    firstBlockingReason != WaitReason.None ? firstBlockingReason : blockingReason,
                    observedConstraints,
                    maxRevision,
                    ct).ConfigureAwait(false);

                currentBackoff = retryAfterDelay.HasValue ? _options.InitialPollDelay : AdvanceBackoff(currentBackoff);
            }
        }
        finally
        {
            if (pendingRegistered)
            {
                AdjustPendingCounts(trackingKeys, -1);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<ResourceSnapshot> GetSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        var snapshot = await _authority.GetScopeSnapshotAsync(scopeKind, scopeId, resourceKind, ct).ConfigureAwait(false);
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);
        var localPending = _pendingByScope.TryGetValue(key, out var p) ? Math.Max(0L, p) : 0L;
        return localPending == snapshot.Pending ? snapshot : snapshot with { Pending = localPending };
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy> ApplyPolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        var applied = await _authority.UpdatePolicyAsync(policy, ct).ConfigureAwait(false);
        if (ResourceScopeKey.IsRateResource(policy.ResourceKind))
        {
            RevokeLocalRateCredits();
        }

        SignalStateChanged();
        return applied;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        RevokeLocalRateCredits();
        SignalStateChanged();
    }

    private async ValueTask EnsureRateCreditCatalogFreshAsync(CancellationToken ct)
    {
        var nowTs = _timeProvider.GetTimestamp();
        if (_options.RateCreditMaxStaleness > TimeSpan.Zero)
        {
            var lastTs = Volatile.Read(ref _lastCatalogCheckTs);
            if (lastTs != 0 && _timeProvider.GetElapsedTime(lastTs, nowTs) < _options.RateCreditMaxStaleness)
            {
                return;
            }
        }

        var latestVersion = await _authority.GetPolicyCatalogVersionAsync(ct).ConfigureAwait(false);
        ObserveCatalogVersion(latestVersion);
        Volatile.Write(ref _lastCatalogCheckTs, _timeProvider.GetTimestamp());
    }

    private void ObserveCatalogVersion(long catalogVersion)
    {
        lock (_rateCacheLock)
        {
            if (_observedCatalogVersion != -1 && catalogVersion != _observedCatalogVersion)
            {
                // Policy catalog advanced (potentially on another Worker or REST API): revoke stale credits immediately (WP03-05)!
                _rateCreditCache.Clear();
            }

            Volatile.Write(ref _observedCatalogVersion, catalogVersion);
        }
    }

    private async Task<(bool PendingRegistered, WaitReason FirstBlockingReason, TimeSpan NextBackoff)> HandleAuthorityOutageAsync(
        Exception ex,
        long startTs,
        TimeSpan? effectiveTimeout,
        List<ResourceScopeKey> trackingKeys,
        bool pendingRegistered,
        WaitReason firstBlockingReason,
        List<WaitReason> observedConstraints,
        TimeSpan currentBackoff,
        CancellationToken ct)
    {
        RecordWaitObservation(WaitReason.GrantUnavailable, [WaitReason.GrantUnavailable], ref firstBlockingReason, observedConstraints);
        if (_options.FailFastOnAuthorityOutage || !effectiveTimeout.HasValue)
        {
            throw new ResourceAdmissionException(
                WaitReason.GrantUnavailable,
                $"Authoritative quota grant store unavailable; failing closed without issuing new permits ({ex.GetType().Name}).",
                observedConstraints,
                ex);
        }

        var elapsedOutage = _timeProvider.GetElapsedTime(startTs);
        if (elapsedOutage >= effectiveTimeout.Value)
        {
            throw new ResourceAdmissionException(
                WaitReason.GrantUnavailable,
                $"Authoritative quota grant store unavailable after {elapsedOutage.TotalMilliseconds:F0} ms; failing closed.",
                observedConstraints,
                ex);
        }

        if (!pendingRegistered)
        {
            AdjustPendingCounts(trackingKeys, +1);
            pendingRegistered = true;
        }

        var signal = CaptureSignal();
        await DelayOrTimeoutAsync(signal, currentBackoff, startTs, effectiveTimeout, WaitReason.GrantUnavailable, observedConstraints, PolicyRevision.Zero, ct)
            .ConfigureAwait(false);
        return (pendingRegistered, firstBlockingReason, AdvanceBackoff(currentBackoff));
    }

    private ResourceScopeVector NormalizeScopeWithWorker(ResourceScopeVector scope) =>
        scope.WorkerId is { IsValid: true }
            ? scope
            : new ResourceScopeVector(
                tenantId: scope.TenantId,
                solutionId: scope.SolutionId,
                spiderId: scope.SpiderId,
                runId: scope.RunId,
                sourceId: scope.SourceId,
                domain: scope.Domain,
                ipAddress: scope.IpAddress,
                workerId: _options.WorkerId,
                taskClass: scope.TaskClass);

    private QuotaGrantRequest[] BuildGrantRequests(
        IReadOnlyList<ResourceReservationRequest> requests,
        List<int> authorityIndices,
        bool allowRateBatching,
        out bool requestedRateBatch)
    {
        requestedRateBatch = false;
        var result = new QuotaGrantRequest[authorityIndices.Count];
        for (var i = 0; i < authorityIndices.Count; i++)
        {
            var req = requests[authorityIndices[i]];
            var scope = NormalizeScopeWithWorker(req.Scope);

            var requestedQty = req.Quantity;
            var lease = _options.DefaultGrantLeaseDuration;
            string? clientIdempotencyGrantId = null;

            if (ResourceScopeKey.IsRateResource(req.ResourceKind))
            {
                if (allowRateBatching &&
                    req.ResourceKind == ResourceKind.RequestRate &&
                    req.Quantity == 1 &&
                    _options.RateCreditBatchSize > 1)
                {
                    requestedQty = _options.RateCreditBatchSize;
                    lease = _options.MaxRateCreditWindow;
                    requestedRateBatch = true;
                }
            }
            else
            {
                // Deterministic per-instance client-side grant ID prevents collisions across restarts & enables cancel cleanup (WP03-06, WP03-R2-04).
                clientIdempotencyGrantId = string.Create(
                    CultureInfo.InvariantCulture,
                    $"gov:{_options.WorkerId.Value}:{_options.WorkerIncarnation}:{_instanceNonce}:{Interlocked.Increment(ref _clientGrantSeq)}");
            }

            result[i] = new QuotaGrantRequest(
                workerId: _options.WorkerId,
                workerIncarnation: _options.WorkerIncarnation,
                resourceKind: req.ResourceKind,
                scopeVector: scope,
                requestedQuantity: requestedQty,
                leaseDuration: lease,
                requestedBytes: req.ResourceKind is ResourceKind.BufferedBytes or ResourceKind.DiskStagingBytes ? req.Quantity : 0L,
                idempotencyGrantId: clientIdempotencyGrantId);
        }

        return result;
    }

    private async ValueTask TryBestEffortReleaseClientGrantsAsync(QuotaGrantRequest[] grantRequests)
    {
        for (var i = 0; i < grantRequests.Length; i++)
        {
            var req = grantRequests[i];
            if (!ResourceScopeKey.IsRateResource(req.ResourceKind) && !string.IsNullOrEmpty(req.IdempotencyGrantId))
            {
                try
                {
                    _ = await _authority.ReleaseConcurrencyGrantAsync(req.IdempotencyGrantId, req.RequestedQuantity, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                    Interlocked.Increment(ref _failedReleaseCount);
                }
            }
        }
    }

    private async ValueTask RollbackAnyPartialGrantsAsync(
        IReadOnlyList<QuotaGrantRecord> grantResults,
        QuotaGrantRequest[] grantRequests)
    {
        for (var i = 0; i < grantResults.Count; i++)
        {
            var gr = grantResults[i];
            if (!gr.IsGranted || ResourceScopeKey.IsRateResource(gr.ResourceKind) || string.IsNullOrEmpty(gr.GrantId))
            {
                continue;
            }

            // Only roll back grants that correspond to our freshly submitted request (never pre-existing foreign idempotent grants).
            var matchesIssuedClientId = i < grantRequests.Length &&
                                        (string.IsNullOrEmpty(grantRequests[i].IdempotencyGrantId) ||
                                         string.Equals(grantRequests[i].IdempotencyGrantId, gr.GrantId, StringComparison.Ordinal));
            if (!matchesIssuedClientId)
            {
                continue;
            }

            try
            {
                _ = await _authority.ReleaseConcurrencyGrantAsync(gr.GrantId, gr.GrantedQuantity, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch
            {
                Interlocked.Increment(ref _failedReleaseCount);
            }
        }
    }

    private async ValueTask ReleasePermitAsync(ClusterResourcePermit permit)
    {
        if (ResourceScopeKey.IsRateResource(permit.ResourceKind))
        {
            // Rate tokens are NEVER refunded on permit disposal (Design 02 §3, Design 08 §4.1)!
            Interlocked.Increment(ref _totalRatePermitsDisposed);
            return;
        }

        if (!string.IsNullOrEmpty(permit.ThrottleSourceKey))
        {
            ReleaseAutoThrottleSlots([(permit.ThrottleSourceKey, permit.Quantity)]);
        }

        var released = 0L;
        try
        {
            if (!string.IsNullOrEmpty(permit.GrantId))
            {
                released = await _authority.ReleaseConcurrencyGrantAsync(permit.GrantId, permit.Quantity, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            else
            {
                released = permit.Quantity;
            }
        }
        catch
        {
            Interlocked.Increment(ref _failedReleaseCount);
        }
        finally
        {
            if (released > 0)
            {
                Interlocked.Increment(ref _totalConcurrencyReleased);
            }

            SignalStateChanged();
        }
    }

    private void ReleasePermitSync(ClusterResourcePermit permit)
    {
        var vt = ReleasePermitAsync(permit);
        if (!vt.IsCompletedSuccessfully)
        {
            vt.AsTask().GetAwaiter().GetResult();
        }
        else
        {
            vt.GetAwaiter().GetResult();
        }
    }

    private bool TryReserveAutoThrottleSlots(
        IReadOnlyList<ResourceReservationRequest> requests,
        out List<(string SourceKey, long Quantity)>? reserved)
    {
        reserved = null;
        if (_autoThrottle is not { Options.Enabled: true })
        {
            return true;
        }

        Dictionary<string, long>? demand = null;
        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            if (req.ResourceKind == ResourceKind.RequestConcurrency && !string.IsNullOrWhiteSpace(req.Scope.SourceId))
            {
                demand ??= new Dictionary<string, long>(2, StringComparer.Ordinal);
                var src = req.Scope.SourceId!;
                demand[src] = demand.TryGetValue(src, out var cur) ? checked(cur + req.Quantity) : req.Quantity;
            }
        }

        if (demand is null)
        {
            return true;
        }

        lock (_throttleLock)
        {
            foreach (var kvp in demand)
            {
                var current = _localSourceInFlight.TryGetValue(kvp.Key, out var active) ? active : 0L;
                var adaptiveLimit = _autoThrottle.GetEffectiveConcurrencyLimit(kvp.Key, long.MaxValue);
                if (checked(current + kvp.Value) > adaptiveLimit)
                {
                    return false;
                }
            }

            reserved = new List<(string, long)>(demand.Count);
            foreach (var kvp in demand)
            {
                var current = _localSourceInFlight.TryGetValue(kvp.Key, out var active) ? active : 0L;
                _localSourceInFlight[kvp.Key] = checked(current + kvp.Value);
                reserved.Add((kvp.Key, kvp.Value));
            }

            return true;
        }
    }

    private void ReleaseAutoThrottleSlots(List<(string SourceKey, long Quantity)>? reserved)
    {
        if (reserved is null || reserved.Count == 0)
        {
            return;
        }

        lock (_throttleLock)
        {
            for (var i = 0; i < reserved.Count; i++)
            {
                var (sourceKey, qty) = reserved[i];
                if (_localSourceInFlight.TryGetValue(sourceKey, out var current))
                {
                    var next = current - qty;
                    if (next <= 0)
                    {
                        _localSourceInFlight.Remove(sourceKey);
                    }
                    else
                    {
                        _localSourceInFlight[sourceKey] = next;
                    }
                }
            }
        }
    }

    private bool HasCachedRateCreditFor(ResourceScopeVector scope)
    {
        var cacheKey = BuildRateCacheKey(scope);
        var nowUtc = _timeProvider.GetUtcNow();
        lock (_rateCacheLock)
        {
            if (!_rateCreditCache.TryGetValue(cacheKey, out var bucket))
            {
                return false;
            }

            if (nowUtc >= bucket.ExpiresAtUtc || bucket.RemainingCredits <= 0)
            {
                _rateCreditCache.Remove(cacheKey);
                return false;
            }

            return true;
        }
    }

    private bool TryReserveLocalRateCredit(ResourceScopeVector scope, out ReservedLocalRateCredit reserved)
    {
        reserved = default;
        var cacheKey = BuildRateCacheKey(scope);
        var nowUtc = _timeProvider.GetUtcNow();

        lock (_rateCacheLock)
        {
            if (!_rateCreditCache.TryGetValue(cacheKey, out var bucket))
            {
                return false;
            }

            if (nowUtc >= bucket.ExpiresAtUtc ||
                bucket.RemainingCredits <= 0 ||
                (_observedCatalogVersion >= 0 && bucket.CatalogVersion != _observedCatalogVersion))
            {
                _rateCreditCache.Remove(cacheKey);
                return false;
            }

            bucket.RemainingCredits--;
            reserved = new ReservedLocalRateCredit(
                RequestIndex: 0,
                CacheKey: cacheKey,
                PolicyRevision: bucket.PolicyRevision,
                CatalogVersion: bucket.CatalogVersion,
                ExpiresAtUtc: bucket.ExpiresAtUtc);

            if (bucket.RemainingCredits <= 0)
            {
                _rateCreditCache.Remove(cacheKey);
            }

            return true;
        }
    }

    private void ReturnUnusedLocalRateCredits(List<ReservedLocalRateCredit>? reservedCredits)
    {
        if (reservedCredits is null || reservedCredits.Count == 0)
        {
            return;
        }

        var nowUtc = _timeProvider.GetUtcNow();
        lock (_rateCacheLock)
        {
            for (var i = 0; i < reservedCredits.Count; i++)
            {
                var item = reservedCredits[i];
                if (nowUtc >= item.ExpiresAtUtc ||
                    (_observedCatalogVersion >= 0 && item.CatalogVersion != _observedCatalogVersion))
                {
                    continue;
                }

                if (_rateCreditCache.TryGetValue(item.CacheKey, out var existing))
                {
                    if (existing.CatalogVersion == item.CatalogVersion && nowUtc < existing.ExpiresAtUtc)
                    {
                        existing.RemainingCredits = Math.Min(_options.RateCreditBatchSize, existing.RemainingCredits + 1);
                        if (item.ExpiresAtUtc < existing.ExpiresAtUtc)
                        {
                            existing.ExpiresAtUtc = item.ExpiresAtUtc;
                        }
                    }
                }
                else
                {
                    SweepRateCacheLocked(nowUtc);
                    _rateCreditCache[item.CacheKey] = new LocalRateCreditBucket(
                        remainingCredits: 1,
                        item.PolicyRevision,
                        item.CatalogVersion,
                        item.ExpiresAtUtc);
                }
            }
        }
    }

    private void StoreLocalRateCredits(
        ResourceScopeVector scope,
        long surplusCredits,
        PolicyRevision revision,
        long catalogVersion,
        DateTimeOffset expiresAtUtc)
    {
        if (surplusCredits <= 0)
        {
            return;
        }

        var nowUtc = _timeProvider.GetUtcNow();
        var maxAllowedExpiry = nowUtc.Add(_options.MaxRateCreditWindow);
        var boundedExpiry = expiresAtUtc < maxAllowedExpiry ? expiresAtUtc : maxAllowedExpiry;
        if (boundedExpiry <= nowUtc)
        {
            return;
        }

        var cacheKey = BuildRateCacheKey(scope);
        lock (_rateCacheLock)
        {
            if (_observedCatalogVersion >= 0 && catalogVersion < _observedCatalogVersion)
            {
                return;
            }

            if (_rateCreditCache.TryGetValue(cacheKey, out var existing) &&
                existing.CatalogVersion == catalogVersion &&
                nowUtc < existing.ExpiresAtUtc)
            {
                // Safely accumulate surplus credits capped at RateCreditBatchSize without overwriting concurrent fills (WP03-05).
                existing.RemainingCredits = Math.Min(_options.RateCreditBatchSize, checked(existing.RemainingCredits + surplusCredits));
                existing.PolicyRevision = revision.Value > existing.PolicyRevision.Value ? revision : existing.PolicyRevision;
                if (boundedExpiry < existing.ExpiresAtUtc)
                {
                    existing.ExpiresAtUtc = boundedExpiry;
                }

                return;
            }

            SweepRateCacheLocked(nowUtc);
            var boundedQty = Math.Min(_options.RateCreditBatchSize, surplusCredits);
            _rateCreditCache[cacheKey] = new LocalRateCreditBucket(boundedQty, revision, catalogVersion, boundedExpiry);
        }
    }

    private void SweepRateCacheLocked(DateTimeOffset nowUtc)
    {
        if (_rateCreditCache.Count < _options.MaxRateCreditCacheEntries)
        {
            return;
        }

        List<string>? expired = null;
        string? oldestKey = null;
        var oldestExpiry = DateTimeOffset.MaxValue;

        foreach (var kvp in _rateCreditCache)
        {
            var b = kvp.Value;
            if (nowUtc >= b.ExpiresAtUtc ||
                b.RemainingCredits <= 0 ||
                (_observedCatalogVersion >= 0 && b.CatalogVersion != _observedCatalogVersion))
            {
                expired ??= [];
                expired.Add(kvp.Key);
            }
            else if (b.ExpiresAtUtc < oldestExpiry)
            {
                oldestExpiry = b.ExpiresAtUtc;
                oldestKey = kvp.Key;
            }
        }

        if (expired is not null)
        {
            for (var i = 0; i < expired.Count; i++)
            {
                _rateCreditCache.Remove(expired[i]);
            }
        }

        if (_rateCreditCache.Count >= _options.MaxRateCreditCacheEntries && oldestKey is not null)
        {
            _rateCreditCache.Remove(oldestKey);
        }
    }

    private static string BuildRateCacheKey(ResourceScopeVector scope)
    {
        var sb = new StringBuilder(96);
        sb.Append("t=").Append(EscapeKey(scope.TenantId?.Value));
        sb.Append("|s=").Append(EscapeKey(scope.SolutionId?.Value));
        sb.Append("|sp=").Append(EscapeKey(scope.SpiderId?.Value));
        sb.Append("|r=").Append(EscapeKey(scope.RunId?.Value));
        sb.Append("|src=").Append(EscapeKey(scope.SourceId));
        sb.Append("|dom=").Append(EscapeKey(scope.Domain));
        sb.Append("|ip=").Append(EscapeKey(scope.IpAddress));
        sb.Append("|w=").Append(EscapeKey(scope.WorkerId?.Value));
        sb.Append("|tc=").Append(EscapeKey(scope.TaskClass));
        return sb.ToString();
    }

    private static string EscapeKey(string? segment) =>
        string.IsNullOrEmpty(segment) ? string.Empty : ResourceScopeKey.EscapeScopeSegment(segment);

    private async Task DelayOrTimeoutAsync(
        Task waitSignal,
        TimeSpan delay,
        long startTs,
        TimeSpan? effectiveTimeout,
        WaitReason primaryReason,
        List<WaitReason> observedConstraints,
        PolicyRevision maxRevision,
        CancellationToken ct)
    {
        var effectiveDelay = delay;
        if (effectiveTimeout.HasValue)
        {
            var elapsed = _timeProvider.GetElapsedTime(startTs);
            var remaining = effectiveTimeout.Value - elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                throw new ResourceAdmissionException(
                    primaryReason != WaitReason.None ? primaryReason : WaitReason.GlobalLimit,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Cluster resource admission timed out after {elapsed.TotalMilliseconds:F0} ms (reason={primaryReason}, revision={maxRevision.Value})."),
                    observedConstraints);
            }

            if (effectiveDelay > remaining)
            {
                effectiveDelay = remaining;
            }
        }

        if (effectiveDelay <= TimeSpan.Zero)
        {
            return;
        }

        using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var delayTask = Task.Delay(effectiveDelay, _timeProvider, delayCts.Token);
        var completed = await Task.WhenAny(waitSignal, delayTask).ConfigureAwait(false);
        if (ReferenceEquals(completed, waitSignal))
        {
            await delayCts.CancelAsync().ConfigureAwait(false);
        }

        ct.ThrowIfCancellationRequested();
    }

    private TimeSpan AdvanceBackoff(TimeSpan current)
    {
        var doubled = TimeSpan.FromTicks(Math.Min(_options.MaxPollDelay.Ticks, checked(current.Ticks * 2)));
        return doubled < _options.InitialPollDelay ? _options.InitialPollDelay : doubled;
    }

    private Task CaptureSignal()
    {
        lock (_signalLock)
        {
            return _stateChanged.Task;
        }
    }

    private void SignalStateChanged()
    {
        TaskCompletionSource previous;
        lock (_signalLock)
        {
            previous = _stateChanged;
            _stateChanged = CreateSignal();
        }

        previous.TrySetResult();
    }

    private static TaskCompletionSource CreateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static List<ResourceScopeKey> CollectPendingTrackingKeys(IReadOnlyList<ResourceReservationRequest> requests)
    {
        var set = new HashSet<ResourceScopeKey>();
        for (var i = 0; i < requests.Count; i++)
        {
            var keys = ResourceScopeKey.Expand(requests[i].Scope, requests[i].ResourceKind);
            for (var k = 0; k < keys.Count; k++)
            {
                set.Add(keys[k]);
            }
        }

        return [.. set];
    }

    private void AdjustPendingCounts(List<ResourceScopeKey> keys, long delta)
    {
        if (delta > 0)
        {
            for (var i = 0; i < keys.Count; i++)
            {
                _pendingByScope.AddOrUpdate(keys[i], delta, (_, current) => current + delta);
            }

            return;
        }

        // Remove zeroed entries atomically so completed Runs/Spiders never leak in _pendingByScope (WP03-12).
        for (var i = 0; i < keys.Count; i++)
        {
            var key = keys[i];
            while (_pendingByScope.TryGetValue(key, out var current))
            {
                var next = current + delta;
                if (next <= 0)
                {
                    if (_pendingByScope.TryRemove(KeyValuePair.Create(key, current)))
                    {
                        break;
                    }
                }
                else if (_pendingByScope.TryUpdate(key, next, current))
                {
                    break;
                }
            }
        }
    }

    private static void RecordWaitObservation(
        WaitReason blockingReason,
        IReadOnlyList<WaitReason>? activeConstraints,
        ref WaitReason firstBlockingReason,
        List<WaitReason> observedConstraints)
    {
        if (firstBlockingReason == WaitReason.None && blockingReason != WaitReason.None)
        {
            firstBlockingReason = blockingReason;
        }

        if (activeConstraints is not null)
        {
            for (var i = 0; i < activeConstraints.Count; i++)
            {
                var c = activeConstraints[i];
                if (c != WaitReason.None && !observedConstraints.Contains(c))
                {
                    observedConstraints.Add(c);
                }
            }
        }
        else if (blockingReason != WaitReason.None && !observedConstraints.Contains(blockingReason))
        {
            observedConstraints.Add(blockingReason);
        }
    }

    private readonly record struct ReservedLocalRateCredit(
        int RequestIndex,
        string CacheKey,
        PolicyRevision PolicyRevision,
        long CatalogVersion,
        DateTimeOffset ExpiresAtUtc);

    private sealed class LocalRateCreditBucket(
        long remainingCredits,
        PolicyRevision policyRevision,
        long catalogVersion,
        DateTimeOffset expiresAtUtc)
    {
        public long RemainingCredits { get; set; } = remainingCredits;

        public PolicyRevision PolicyRevision { get; set; } = policyRevision;

        public long CatalogVersion { get; } = catalogVersion;

        public DateTimeOffset ExpiresAtUtc { get; set; } = expiresAtUtc;
    }

    private sealed class ClusterResourcePermit(
        ClusterResourceGovernor owner,
        string grantId,
        ResourceKind resourceKind,
        long quantity,
        PolicyRevision policyRevision,
        string? throttleSourceKey,
        ResourceWaitDiagnostics? waitDiagnostics) : IResourcePermit, IResourcePermitDiagnostics
    {
        private int _released;

        public string GrantId { get; } = grantId;

        public ResourceKind ResourceKind { get; } = resourceKind;

        public long Quantity { get; } = quantity;

        public PolicyRevision PolicyRevision { get; } = policyRevision;

        public bool IsReleased => Volatile.Read(ref _released) != 0;

        public ResourceWaitDiagnostics? WaitDiagnostics { get; } = waitDiagnostics;

        internal string? ThrottleSourceKey { get; } = throttleSourceKey;

        /// <summary>
        /// Synchronously releases the permit. Prefer <see cref="DisposeAsync"/> when backed by a database authority
        /// (PostgreSQL/SQLite) to avoid blocking the calling thread on asynchronous I/O.
        /// </summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                owner.ReleasePermitSync(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                return owner.ReleasePermitAsync(this);
            }

            return ValueTask.CompletedTask;
        }
    }
}
