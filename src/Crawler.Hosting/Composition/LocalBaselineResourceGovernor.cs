using System.Globalization;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;

namespace Crawler.Hosting.Composition;

/// <summary>
/// Thread-safe in-process baseline <see cref="IResourceGovernor"/> enforcing hierarchical
/// (<c>Global/Tenant/Solution/Spider/Run</c>) and cross-cutting (<c>Source/Domain/IP/Worker</c>)
/// concurrency limits, token-bucket rate limits, and byte budgets with atomic all-or-nothing multi-scope reservation
/// (Design 02 §3, Design 08 §1–§4).
/// Rate tokens are consumed on admission and NEVER refunded on permit disposal; rate increases never inject burst tokens;
/// stale policy revisions are strictly rejected; concurrency permits are released idempotently on disposal.
/// </summary>
public sealed class LocalBaselineResourceGovernor : IResourceGovernor
{
    private readonly Lock _lock = new();
    private readonly Dictionary<PolicyKey, ScopeState> _states = [];
    private readonly TimeProvider _timeProvider;
    private TaskCompletionSource _stateChanged = CreateSignal();

    private long _grantSequence;
    private long _totalConcurrencyGranted;
    private long _totalConcurrencyReleased;
    private long _totalRateTokensConsumed;
    private long _totalRatePermitsDisposed;

    /// <summary>Initializes a <see cref="LocalBaselineResourceGovernor"/> with optional initial policies.</summary>
    public LocalBaselineResourceGovernor(
        IEnumerable<ResourcePolicy>? initialPolicies = null,
        TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;

        if (initialPolicies is not null)
        {
            foreach (var policy in initialPolicies)
            {
                ArgumentNullException.ThrowIfNull(policy);
                ApplyPolicyLocked(policy);
            }
        }
    }

    /// <summary>Gets the total number of concurrency/stage permits granted.</summary>
    public long TotalConcurrencyPermitsGranted => Volatile.Read(ref _totalConcurrencyGranted);

    /// <summary>Gets the total number of concurrency/stage permits released.</summary>
    public long TotalConcurrencyPermitsReleased => Volatile.Read(ref _totalConcurrencyReleased);

    /// <summary>Gets the currently active (unreleased) concurrency/stage permit count.</summary>
    public long CurrentActiveConcurrencyPermits =>
        Math.Max(0, TotalConcurrencyPermitsGranted - TotalConcurrencyPermitsReleased);

    /// <summary>Gets the cumulative rate tokens permanently consumed across all rate permits (never refunded).</summary>
    public long TotalRateTokensConsumed => Volatile.Read(ref _totalRateTokensConsumed);

    /// <summary>Gets the count of rate permits disposed (for release audit without token refund).</summary>
    public long TotalRatePermitsDisposed => Volatile.Read(ref _totalRatePermitsDisposed);

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireAsync(ResourceReservationRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var permits = await AcquireAllAsync([request], ct).ConfigureAwait(false);
        return permits[0];
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<IResourcePermit>> AcquireAllAsync(
        IReadOnlyList<ResourceReservationRequest> requests,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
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

        var firstBlockingReason = WaitReason.None;
        var observedConstraints = new List<WaitReason>(4);

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            Task waitSignal;
            TimeSpan? rateWakeDelay;
            WaitReason currentPrimary;
            PolicyRevision maxRevision;
            List<ScopeState> blockingStates;

            lock (_lock)
            {
                var nowTs = _timeProvider.GetTimestamp();
                if (TryReserveAllLocked(
                        requests,
                        nowTs,
                        startTs,
                        firstBlockingReason,
                        observedConstraints,
                        out var grantedPermits,
                        out currentPrimary,
                        out var currentConstraints,
                        out blockingStates,
                        out rateWakeDelay,
                        out maxRevision))
                {
                    return grantedPermits;
                }

                if (firstBlockingReason == WaitReason.None && currentPrimary != WaitReason.None)
                {
                    firstBlockingReason = currentPrimary;
                }

                for (var c = 0; c < currentConstraints.Count; c++)
                {
                    if (!observedConstraints.Contains(currentConstraints[c]))
                    {
                        observedConstraints.Add(currentConstraints[c]);
                    }
                }

                // Track live pending waiters on all currently blocking scopes (WP04B-14).
                for (var b = 0; b < blockingStates.Count; b++)
                {
                    blockingStates[b].PendingWaiters++;
                }

                waitSignal = _stateChanged.Task;
            }

            try
            {
                if (effectiveTimeout.HasValue)
                {
                    var elapsed = _timeProvider.GetElapsedTime(startTs);
                    var remaining = effectiveTimeout.Value - elapsed;
                    if (remaining <= TimeSpan.Zero)
                    {
                        throw new ResourceAdmissionException(
                            firstBlockingReason != WaitReason.None ? firstBlockingReason : currentPrimary,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Resource admission timed out after {elapsed.TotalMilliseconds:F0} ms (reason={firstBlockingReason}, revision={maxRevision.Value})."),
                            observedConstraints);
                    }

                    var delay = rateWakeDelay.HasValue && rateWakeDelay.Value < remaining
                        ? rateWakeDelay.Value
                        : remaining;

                    await WaitForSignalOrDelayAsync(waitSignal, delay, ct).ConfigureAwait(false);
                }
                else if (rateWakeDelay.HasValue)
                {
                    await WaitForSignalOrDelayAsync(waitSignal, rateWakeDelay.Value, ct).ConfigureAwait(false);
                }
                else
                {
                    await waitSignal.WaitAsync(ct).ConfigureAwait(false);
                }
            }
            finally
            {
                lock (_lock)
                {
                    for (var b = 0; b < blockingStates.Count; b++)
                    {
                        blockingStates[b].PendingWaiters = Math.Max(0, blockingStates[b].PendingWaiters - 1);
                    }
                }
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<ResourceSnapshot> GetSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeId);
        var key = new PolicyKey(scopeKind, NormalizeScopeId(scopeKind, scopeId), resourceKind);

        lock (_lock)
        {
            if (!_states.TryGetValue(key, out var state))
            {
                return ValueTask.FromResult(new ResourceSnapshot(
                    scopeKind,
                    key.ScopeId,
                    resourceKind,
                    Limit: long.MaxValue,
                    InFlight: 0,
                    Available: long.MaxValue,
                    Granted: 0,
                    Pending: 0,
                    Revision: PolicyRevision.Zero,
                    EnforcementState: PolicyEnforcementState.Applied,
                    PrimaryWaitReason: WaitReason.None));
            }

            if (IsRateKind(resourceKind))
            {
                state.RefillTokens(_timeProvider.GetTimestamp(), _timeProvider);
                var avail = (long)Math.Floor(state.AvailableTokens);
                var waitReason = avail <= 0 ? WaitReason.RateLimit : WaitReason.None;
                return ValueTask.FromResult(new ResourceSnapshot(
                    scopeKind,
                    key.ScopeId,
                    resourceKind,
                    state.Policy.Limit,
                    InFlight: 0,
                    Available: Math.Max(0, avail),
                    Granted: state.TotalGranted,
                    Pending: state.PendingWaiters,
                    Revision: state.Policy.Revision,
                    EnforcementState: state.EnforcementState,
                    PrimaryWaitReason: waitReason));
            }
            else
            {
                var available = Math.Max(0, state.Policy.Limit - state.InFlight);
                var waitReason = available <= 0 ? MapWaitReason(scopeKind, resourceKind) : WaitReason.None;
                return ValueTask.FromResult(new ResourceSnapshot(
                    scopeKind,
                    key.ScopeId,
                    resourceKind,
                    state.Policy.Limit,
                    state.InFlight,
                    available,
                    state.TotalGranted,
                    state.PendingWaiters,
                    state.Policy.Revision,
                    state.EnforcementState,
                    waitReason));
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<ResourcePolicy> ApplyPolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(policy);

        ResourcePolicy effective;
        lock (_lock)
        {
            effective = ApplyPolicyLocked(policy);
            SignalStateChangedLocked();
        }

        return ValueTask.FromResult(effective);
    }

    private ResourcePolicy ApplyPolicyLocked(ResourcePolicy policy)
    {
        var key = new PolicyKey(policy.ScopeKind, NormalizeScopeId(policy.ScopeKind, policy.ScopeId), policy.ResourceKind);
        var nowTs = _timeProvider.GetTimestamp();

        if (_states.TryGetValue(key, out var existing))
        {
            // WP04B-10: Reject stale PolicyRevisions monotonically per Design 08 §4.1.
            if (policy.Revision.Value < existing.Policy.Revision.Value)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existing.Policy.Revision.Value}."));
            }

            var nextEnforcement = !IsRateKind(policy.ResourceKind) && existing.InFlight > policy.Limit
                ? PolicyEnforcementState.Draining
                : PolicyEnforcementState.Satisfied;

            var updatedPolicy = WithEnforcementState(policy, nextEnforcement);
            existing.UpdatePolicy(updatedPolicy, nowTs, _timeProvider);
            return updatedPolicy;
        }
        else
        {
            var initialPolicy = WithEnforcementState(policy, PolicyEnforcementState.Applied);
            var state = new ScopeState(initialPolicy, nowTs);
            _states[key] = state;
            return initialPolicy;
        }
    }

    private static ResourcePolicy WithEnforcementState(ResourcePolicy policy, PolicyEnforcementState state) => new(
        policy.ScopeKind,
        policy.ScopeId,
        policy.ResourceKind,
        policy.Limit,
        policy.BurstCapacity,
        policy.WindowSeconds,
        policy.Revision,
        state);

    private bool TryReserveAllLocked(
        IReadOnlyList<ResourceReservationRequest> requests,
        long nowTs,
        long startTs,
        WaitReason priorBlockingReason,
        List<WaitReason> observedConstraints,
        out IReadOnlyList<IResourcePermit> grantedPermits,
        out WaitReason primaryBlockingReason,
        out List<WaitReason> currentConstraints,
        out List<ScopeState> blockingStates,
        out TimeSpan? rateWakeDelay,
        out PolicyRevision maxRevision)
    {
        grantedPermits = Array.AsReadOnly(Array.Empty<IResourcePermit>());
        primaryBlockingReason = WaitReason.None;
        currentConstraints = new List<WaitReason>(2);
        blockingStates = new List<ScopeState>(2);
        rateWakeDelay = null;
        maxRevision = PolicyRevision.Zero;

        // Phase 1: Collect every constrained ScopeState across ALL requests.
        var matchedPerRequest = new List<ScopeState>[requests.Count];
        var aggregatedDemand = new Dictionary<PolicyKey, (ScopeState State, long TotalQuantity)>();

        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            var matched = new List<ScopeState>(4);
            matchedPerRequest[i] = matched;

            foreach (var key in EnumerateScopeKeys(req.Scope, req.ResourceKind))
            {
                if (!_states.TryGetValue(key, out var state))
                {
                    continue;
                }

                matched.Add(state);
                if (state.Policy.Revision.Value > maxRevision.Value)
                {
                    maxRevision = state.Policy.Revision;
                }

                if (aggregatedDemand.TryGetValue(key, out var existingDemand))
                {
                    aggregatedDemand[key] = (state, checked(existingDemand.TotalQuantity + req.Quantity));
                }
                else
                {
                    aggregatedDemand[key] = (state, req.Quantity);
                }
            }
        }

        // Phase 2 (WP04B-14): Evaluate EVERY aggregated scope so all simultaneous ActiveConstraints
        // and the maximum required rate-refill delay are recorded accurately!
        var anyBlocked = false;
        var hasHardConcurrencyOrZeroBlock = false;
        TimeSpan? maxRateDelay = null;

        foreach (var kvp in aggregatedDemand)
        {
            var state = kvp.Value.State;
            var required = kvp.Value.TotalQuantity;
            var policy = state.Policy;

            if (IsRateKind(policy.ResourceKind))
            {
                state.RefillTokens(nowTs, _timeProvider);
                if (policy.Limit == 0)
                {
                    anyBlocked = true;
                    hasHardConcurrencyOrZeroBlock = true;
                    blockingStates.Add(state);
                    RecordConstraint(WaitReason.RateLimit, ref primaryBlockingReason, currentConstraints);
                }
                else if (state.AvailableTokens + 1e-9 < required)
                {
                    anyBlocked = true;
                    blockingStates.Add(state);
                    RecordConstraint(WaitReason.RateLimit, ref primaryBlockingReason, currentConstraints);

                    var deficit = required - state.AvailableTokens;
                    var refillPerSec = (double)policy.Limit / Math.Max(1, policy.WindowSeconds);
                    var delaySec = Math.Max(0.005, deficit / refillPerSec);
                    var candidate = TimeSpan.FromSeconds(Math.Min(delaySec, 5.0));
                    if (!maxRateDelay.HasValue || candidate > maxRateDelay.Value)
                    {
                        maxRateDelay = candidate;
                    }
                }
            }
            else
            {
                if (policy.Limit == 0 || (state.InFlight + required) > policy.Limit)
                {
                    anyBlocked = true;
                    hasHardConcurrencyOrZeroBlock = true;
                    blockingStates.Add(state);
                    RecordConstraint(MapWaitReason(policy.ScopeKind, policy.ResourceKind), ref primaryBlockingReason, currentConstraints);
                }
            }
        }

        if (anyBlocked)
        {
            rateWakeDelay = hasHardConcurrencyOrZeroBlock ? null : maxRateDelay;
            return false;
        }

        // Phase 3: Atomic commit across all matched scopes (guaranteed zero partial reservations!).
        var waitDuration = priorBlockingReason != WaitReason.None
            ? _timeProvider.GetElapsedTime(startTs)
            : TimeSpan.Zero;

        ResourceWaitDiagnostics? waitDiag = priorBlockingReason != WaitReason.None
            ? new ResourceWaitDiagnostics(priorBlockingReason, observedConstraints.ToArray(), waitDuration, maxRevision)
            : null;

        var permits = new IResourcePermit[requests.Count];
        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            var matched = matchedPerRequest[i];
            var grantId = string.Create(
                CultureInfo.InvariantCulture,
                $"grant-{Interlocked.Increment(ref _grantSequence)}");

            if (IsRateKind(req.ResourceKind))
            {
                for (var s = 0; s < matched.Count; s++)
                {
                    matched[s].ConsumeTokens(req.Quantity);
                }

                Interlocked.Add(ref _totalRateTokensConsumed, req.Quantity);
                permits[i] = new BaselineResourcePermit(
                    this,
                    grantId,
                    req.ResourceKind,
                    req.Quantity,
                    maxRevision,
                    releasableScopes: null,
                    waitDiag);
            }
            else
            {
                for (var s = 0; s < matched.Count; s++)
                {
                    matched[s].AcquireConcurrency(req.Quantity);
                }

                Interlocked.Increment(ref _totalConcurrencyGranted);
                permits[i] = new BaselineResourcePermit(
                    this,
                    grantId,
                    req.ResourceKind,
                    req.Quantity,
                    maxRevision,
                    releasableScopes: matched.Count == 0 ? null : [.. matched],
                    waitDiag);
            }
        }

        grantedPermits = Array.AsReadOnly(permits);
        return true;
    }

    private static void RecordConstraint(WaitReason reason, ref WaitReason primary, List<WaitReason> all)
    {
        if (primary == WaitReason.None)
        {
            primary = reason;
        }

        if (!all.Contains(reason))
        {
            all.Add(reason);
        }
    }

    private void ReleasePermit(BaselineResourcePermit permit)
    {
        if (IsRateKind(permit.ResourceKind))
        {
            // Rate tokens are NEVER refunded when a rate permit is disposed (Design 02 §3, Design 08 §4.2)!
            Interlocked.Increment(ref _totalRatePermitsDisposed);
            return;
        }

        Interlocked.Increment(ref _totalConcurrencyReleased);

        lock (_lock)
        {
            var scopes = permit.ReleasableScopes;
            if (scopes is not null)
            {
                for (var i = 0; i < scopes.Length; i++)
                {
                    scopes[i].ReleaseConcurrency(permit.Quantity);
                }
            }

            SignalStateChangedLocked();
        }
    }

    private void SignalStateChangedLocked()
    {
        var previous = _stateChanged;
        _stateChanged = CreateSignal();
        previous.TrySetResult();
    }

    private async Task WaitForSignalOrDelayAsync(Task signal, TimeSpan delay, CancellationToken ct)
    {
        if (delay <= TimeSpan.Zero)
        {
            return;
        }

        using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var delayTask = Task.Delay(delay, _timeProvider, delayCts.Token);
        var completed = await Task.WhenAny(signal, delayTask).ConfigureAwait(false);
        if (ReferenceEquals(completed, signal))
        {
            await delayCts.CancelAsync().ConfigureAwait(false);
        }

        ct.ThrowIfCancellationRequested();
    }

    private static IEnumerable<PolicyKey> EnumerateScopeKeys(ResourceScopeVector scope, ResourceKind resourceKind)
    {
        yield return new PolicyKey(ResourceScopeKind.Global, "global", resourceKind);

        if (scope.TenantId is { IsValid: true } tenant)
        {
            yield return new PolicyKey(ResourceScopeKind.Tenant, tenant.Value, resourceKind);
        }

        if (scope.SolutionId is { IsValid: true } solution)
        {
            yield return new PolicyKey(ResourceScopeKind.Solution, solution.Value, resourceKind);
        }

        if (scope.SpiderId is { IsValid: true } spider)
        {
            yield return new PolicyKey(ResourceScopeKind.Spider, spider.Value, resourceKind);
        }

        if (scope.RunId is { IsValid: true } run)
        {
            yield return new PolicyKey(ResourceScopeKind.Run, run.Value, resourceKind);
        }

        if (!string.IsNullOrWhiteSpace(scope.SourceId))
        {
            yield return new PolicyKey(ResourceScopeKind.Source, scope.SourceId, resourceKind);
        }

        if (!string.IsNullOrWhiteSpace(scope.Domain))
        {
            yield return new PolicyKey(ResourceScopeKind.Domain, scope.Domain.ToLowerInvariant(), resourceKind);
        }

        if (!string.IsNullOrWhiteSpace(scope.IpAddress))
        {
            yield return new PolicyKey(ResourceScopeKind.IpAddress, scope.IpAddress, resourceKind);
        }

        if (scope.WorkerId is { IsValid: true } worker)
        {
            yield return new PolicyKey(ResourceScopeKind.Worker, worker.Value, resourceKind);
        }

        if (!string.IsNullOrWhiteSpace(scope.TaskClass))
        {
            yield return new PolicyKey(ResourceScopeKind.TaskClass, scope.TaskClass, resourceKind);
        }
    }

    private static string NormalizeScopeId(ResourceScopeKind kind, string scopeId) =>
        kind is ResourceScopeKind.Global or ResourceScopeKind.Domain
            ? scopeId.Trim().ToLowerInvariant()
            : scopeId.Trim();

    private static bool IsRateKind(ResourceKind kind) =>
        kind is ResourceKind.RequestRate or ResourceKind.BandwidthBytesPerSec;

    private static WaitReason MapWaitReason(ResourceScopeKind scopeKind, ResourceKind resourceKind)
    {
        if (resourceKind == ResourceKind.BufferedBytes)
        {
            return WaitReason.ByteBudget;
        }

        if (IsRateKind(resourceKind))
        {
            return WaitReason.RateLimit;
        }

        return scopeKind switch
        {
            ResourceScopeKind.Global => WaitReason.GlobalLimit,
            ResourceScopeKind.Tenant => WaitReason.TenantLimit,
            ResourceScopeKind.Solution => WaitReason.SolutionLimit,
            ResourceScopeKind.Spider => WaitReason.SpiderLimit,
            ResourceScopeKind.Run => WaitReason.RunLimit,
            ResourceScopeKind.Source => WaitReason.SourceLimit,
            ResourceScopeKind.Domain => WaitReason.DomainLimit,
            ResourceScopeKind.IpAddress => WaitReason.IpLimit,
            ResourceScopeKind.Worker => WaitReason.WorkerCapacity,
            _ => WaitReason.GlobalLimit,
        };
    }

    private static TaskCompletionSource CreateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly record struct PolicyKey(ResourceScopeKind ScopeKind, string ScopeId, ResourceKind ResourceKind);

    private sealed class ScopeState
    {
        private long _lastRefillTimestamp;

        public ScopeState(ResourcePolicy policy, long nowTs)
        {
            Policy = policy;
            EnforcementState = policy.EnforcementState;
            _lastRefillTimestamp = nowTs;
            AvailableTokens = ComputeBucketCapacity(policy);
        }

        public ResourcePolicy Policy { get; private set; }

        public PolicyEnforcementState EnforcementState { get; private set; }

        public long InFlight { get; private set; }

        public long TotalGranted { get; private set; }

        public long PendingWaiters { get; set; }

        public double AvailableTokens { get; private set; }

        public void UpdatePolicy(ResourcePolicy newPolicy, long nowTs, TimeProvider timeProvider)
        {
            if (IsRateKind(newPolicy.ResourceKind))
            {
                // WP04B-10: Refill up to nowTs under old rate and clamp to new cap; NEVER inject full burst on rate increase!
                RefillTokens(nowTs, timeProvider);
                var nextCap = ComputeBucketCapacity(newPolicy);
                AvailableTokens = Math.Min(AvailableTokens, nextCap);
            }

            Policy = newPolicy;
            EnforcementState = newPolicy.EnforcementState;
        }

        public void RefillTokens(long nowTs, TimeProvider timeProvider)
        {
            if (Policy.Limit == 0)
            {
                AvailableTokens = 0;
                _lastRefillTimestamp = nowTs;
                return;
            }

            var elapsed = timeProvider.GetElapsedTime(_lastRefillTimestamp, nowTs);
            if (elapsed <= TimeSpan.Zero)
            {
                return;
            }

            _lastRefillTimestamp = nowTs;
            var capacity = ComputeBucketCapacity(Policy);
            var ratePerSecond = (double)Policy.Limit / Math.Max(1, Policy.WindowSeconds);
            AvailableTokens = Math.Min(capacity, AvailableTokens + (elapsed.TotalSeconds * ratePerSecond));
        }

        public void ConsumeTokens(long quantity)
        {
            AvailableTokens = Math.Max(0, AvailableTokens - quantity);
            TotalGranted += quantity;
        }

        public void AcquireConcurrency(long quantity)
        {
            InFlight += quantity;
            TotalGranted += quantity;
        }

        public void ReleaseConcurrency(long quantity)
        {
            InFlight = Math.Max(0, InFlight - quantity);
            if (EnforcementState == PolicyEnforcementState.Draining && InFlight <= Policy.Limit)
            {
                EnforcementState = PolicyEnforcementState.Satisfied;
            }
        }

        private static double ComputeBucketCapacity(ResourcePolicy policy) =>
            policy.Limit == 0 ? 0 : policy.Limit + policy.BurstCapacity;
    }

    private sealed class BaselineResourcePermit(
        LocalBaselineResourceGovernor owner,
        string grantId,
        ResourceKind resourceKind,
        long quantity,
        PolicyRevision policyRevision,
        ScopeState[]? releasableScopes,
        ResourceWaitDiagnostics? waitDiagnostics) : IResourcePermit, IResourcePermitDiagnostics
    {
        private int _released;

        public string GrantId { get; } = grantId;

        public ResourceKind ResourceKind { get; } = resourceKind;

        public long Quantity { get; } = quantity;

        public PolicyRevision PolicyRevision { get; } = policyRevision;

        public bool IsReleased => Volatile.Read(ref _released) != 0;

        public ResourceWaitDiagnostics? WaitDiagnostics { get; } = waitDiagnostics;

        internal ScopeState[]? ReleasableScopes { get; } = releasableScopes;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                owner.ReleasePermit(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
