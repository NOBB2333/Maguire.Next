using System.Globalization;
using System.Text;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;

namespace Crawler.Scheduling.Resources;

/// <summary>
/// Thread-safe in-process authoritative <see cref="IQuotaGrantAuthority"/> sharing identical atomic multi-scope,
/// wildcard-template propagation, rate-refill, drain, idempotent-release, worker-freeze, and stop-confirmation
/// semantics with PostgreSQL and SQLite (Design 08 §4.1–§4.3, P02, P18).
/// </summary>
public sealed class InMemoryQuotaGrantAuthority : IQuotaGrantAuthority
{
    private const int MaxRetainedIdempotentGrants = 65_536;
    private static readonly TimeSpan IdempotentExpiryGrace = TimeSpan.FromMinutes(5);

    private readonly Lock _lock = new();
    private readonly Dictionary<ResourceScopeKey, PolicyBucket> _policies = [];
    private readonly Dictionary<string, MutableGrant> _grants = new(StringComparer.Ordinal);
    private readonly Queue<(string GrantId, DateTimeOffset ExpiresAtUtc)> _terminalIdempotentFifo = new();
    private readonly List<PolicyBucket> _scratchBuckets = new(12);
    private readonly List<PolicyBucket> _scratchPendingMaterialized = new(4);
    private readonly TimeProvider _timeProvider;
    private long _grantSeq;
    private long _policyCatalogVersion;
    private bool _hasWildcardPolicies;

    /// <summary>
    /// Initializes a new <see cref="InMemoryQuotaGrantAuthority"/> with optional initial policies.
    /// </summary>
    public InMemoryQuotaGrantAuthority(
        IEnumerable<ResourcePolicy>? initialPolicies = null,
        TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;

        if (initialPolicies is not null)
        {
            var nowTs = _timeProvider.GetTimestamp();
            foreach (var policy in initialPolicies)
            {
                ArgumentNullException.ThrowIfNull(policy);
                UpsertPolicyLocked(policy, nowTs);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(
        QuotaGrantRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            var results = TryAcquireBatchLocked([request]);
            return ValueTask.FromResult(results[0]);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(
        IReadOnlyList<QuotaGrantRequest> requests,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        ct.ThrowIfCancellationRequested();
        if (requests.Count == 0)
        {
            return ValueTask.FromResult<IReadOnlyList<QuotaGrantRecord>>(Array.Empty<QuotaGrantRecord>());
        }

        // Validate null elements and reject duplicate non-null IdempotencyGrantId within the same batch (WP03-02).
        HashSet<string>? seenBatchIds = null;
        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            ArgumentNullException.ThrowIfNull(req);
            if (!string.IsNullOrEmpty(req.IdempotencyGrantId))
            {
                seenBatchIds ??= new HashSet<string>(requests.Count, StringComparer.Ordinal);
                if (!seenBatchIds.Add(req.IdempotencyGrantId))
                {
                    throw new ArgumentException(
                        $"Duplicate IdempotencyGrantId '{req.IdempotencyGrantId}' within the same TryAcquireBatchGrantsAsync batch.",
                        nameof(requests));
                }
            }
        }

        lock (_lock)
        {
            return ValueTask.FromResult<IReadOnlyList<QuotaGrantRecord>>(TryAcquireBatchLocked(requests));
        }
    }

    /// <inheritdoc />
    public ValueTask<long> ReleaseConcurrencyGrantAsync(
        string grantId,
        long quantity,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(quantity);
        ct.ThrowIfCancellationRequested();

        var normalizedId = grantId.Trim();
        lock (_lock)
        {
            if (!_grants.TryGetValue(normalizedId, out var grant) ||
                ResourceScopeKey.IsRateResource(grant.ResourceKind) ||
                grant.State != QuotaGrantState.Active)
            {
                return ValueTask.FromResult(0L);
            }

            var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);
            var delta = Math.Min(quantity, remaining);
            if (delta <= 0)
            {
                return ValueTask.FromResult(0L);
            }

            grant.ReturnedQuantity += delta;
            if (grant.ReturnedQuantity >= grant.GrantedQuantity)
            {
                grant.State = QuotaGrantState.Released;
                if (!grant.RetainForIdempotency)
                {
                    _grants.Remove(normalizedId);
                }
                else
                {
                    _terminalIdempotentFifo.Enqueue((normalizedId, grant.ExpiresAtUtc));
                }
            }

            for (var i = 0; i < grant.ChargedBuckets.Length; i++)
            {
                var bucket = grant.ChargedBuckets[i];
                bucket.ReleaseInFlight(delta);
                if (bucket.IsInheritedDefault &&
                    !ResourceScopeKey.IsRateResource(bucket.Key.ResourceKind) &&
                    bucket.InFlight == 0 &&
                    bucket.FrozenInFlight == 0)
                {
                    _policies.Remove(bucket.Key);
                }
            }

            return ValueTask.FromResult(delta);
        }
    }

    /// <inheritdoc />
    public ValueTask<int> FreezeWorkerGrantsAsync(
        WorkerId workerId,
        long workerIncarnation,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(workerIncarnation);
        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            var frozenCount = 0;
            foreach (var grant in _grants.Values)
            {
                if (grant.WorkerId != workerId ||
                    grant.WorkerIncarnation != workerIncarnation ||
                    grant.State != QuotaGrantState.Active ||
                    ResourceScopeKey.IsRateResource(grant.ResourceKind))
                {
                    continue;
                }

                var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);
                if (remaining <= 0)
                {
                    continue;
                }

                grant.State = QuotaGrantState.Frozen;
                for (var i = 0; i < grant.ChargedBuckets.Length; i++)
                {
                    grant.ChargedBuckets[i].FreezeInFlight(remaining);
                }

                frozenCount++;
            }

            return ValueTask.FromResult(frozenCount);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ct.ThrowIfCancellationRequested();

        var normalizedId = grantId.Trim();
        lock (_lock)
        {
            if (!_grants.TryGetValue(normalizedId, out var grant) ||
                grant.State != QuotaGrantState.Frozen)
            {
                return ValueTask.FromResult(false);
            }

            var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);
            grant.ReturnedQuantity = grant.GrantedQuantity;
            grant.State = QuotaGrantState.ConfirmedStopped;
            if (!grant.RetainForIdempotency)
            {
                _grants.Remove(normalizedId);
            }
            else
            {
                _terminalIdempotentFifo.Enqueue((normalizedId, grant.ExpiresAtUtc));
            }

            if (remaining > 0)
            {
                for (var i = 0; i < grant.ChargedBuckets.Length; i++)
                {
                    var bucket = grant.ChargedBuckets[i];
                    bucket.ReleaseFrozen(remaining);
                    if (bucket.IsInheritedDefault &&
                        !ResourceScopeKey.IsRateResource(bucket.Key.ResourceKind) &&
                        bucket.InFlight == 0 &&
                        bucket.FrozenInFlight == 0)
                    {
                        _policies.Remove(bucket.Key);
                    }
                }
            }

            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(
        WorkerId workerId,
        long? workerIncarnation = null,
        QuotaGrantState? state = null,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            var catalogVersion = _policyCatalogVersion;
            var list = new List<QuotaGrantRecord>();
            foreach (var grant in _grants.Values)
            {
                if (grant.WorkerId != workerId)
                {
                    continue;
                }

                if (workerIncarnation.HasValue && grant.WorkerIncarnation != workerIncarnation.Value)
                {
                    continue;
                }

                if (state.HasValue && grant.State != state.Value)
                {
                    continue;
                }

                list.Add(grant.ToRecord(catalogVersion));
            }

            return ValueTask.FromResult<IReadOnlyList<QuotaGrantRecord>>(Array.AsReadOnly(list.ToArray()));
        }
    }

    /// <inheritdoc />
    public ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            return ValueTask.FromResult(UpsertPolicyLocked(policy, _timeProvider.GetTimestamp()));
        }
    }

    /// <inheritdoc />
    public ValueTask<ResourcePolicy?> GetPolicyAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);

        lock (_lock)
        {
            return ValueTask.FromResult(_policies.TryGetValue(key, out var bucket) ? bucket.ToPolicy() : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(
        ResourceScopeKind? scopeKind = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        lock (_lock)
        {
            var list = new List<ResourcePolicy>(_policies.Count);
            foreach (var bucket in _policies.Values)
            {
                if (!scopeKind.HasValue || bucket.Key.ScopeKind == scopeKind.Value)
                {
                    list.Add(bucket.ToPolicy());
                }
            }

            list.Sort(static (a, b) =>
                new ResourceScopeKey(a.ScopeKind, a.ScopeId, a.ResourceKind)
                    .CompareTo(new ResourceScopeKey(b.ScopeKind, b.ScopeId, b.ResourceKind)));

            return ValueTask.FromResult<IReadOnlyList<ResourcePolicy>>(Array.AsReadOnly(list.ToArray()));
        }
    }

    /// <inheritdoc />
    public ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);

        lock (_lock)
        {
            if (!_policies.TryGetValue(key, out var bucket))
            {
                // Fall back to active "*" wildcard template for eligible unmaterialized concrete scopes (WP03-13).
                if (_hasWildcardPolicies && ResourceScopeKey.IsSnapshotWildcardEligible(key.ScopeKind, key.ScopeId))
                {
                    var wildcardKey = new ResourceScopeKey(key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, key.ResourceKind);
                    if (_policies.TryGetValue(wildcardKey, out var tpl))
                    {
                        if (ResourceScopeKey.IsRateResource(key.ResourceKind))
                        {
                            var availRate = tpl.Limit == 0
                                ? 0L
                                : (long)Math.Min(long.MaxValue, Math.Floor((double)tpl.Limit + (double)tpl.BurstCapacity));
                            return ValueTask.FromResult(new ResourceSnapshot(
                                key.ScopeKind,
                                key.ScopeId,
                                key.ResourceKind,
                                Limit: tpl.Limit,
                                InFlight: 0,
                                Available: availRate,
                                Granted: 0,
                                Pending: 0,
                                Revision: tpl.Revision,
                                EnforcementState: tpl.EnforcementState,
                                PrimaryWaitReason: availRate <= 0 ? WaitReason.RateLimit : WaitReason.None,
                                FrozenInFlight: 0));
                        }

                        return ValueTask.FromResult(new ResourceSnapshot(
                            key.ScopeKind,
                            key.ScopeId,
                            key.ResourceKind,
                            Limit: tpl.Limit,
                            InFlight: 0,
                            Available: tpl.Limit,
                            Granted: 0,
                            Pending: 0,
                            Revision: tpl.Revision,
                            EnforcementState: tpl.EnforcementState,
                            PrimaryWaitReason: tpl.Limit <= 0
                                ? ResourceScopeKey.MapWaitReason(key.ScopeKind, key.ResourceKind)
                                : WaitReason.None,
                            FrozenInFlight: 0));
                    }
                }

                return ValueTask.FromResult(new ResourceSnapshot(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    Limit: long.MaxValue,
                    InFlight: 0,
                    Available: long.MaxValue,
                    Granted: 0,
                    Pending: 0,
                    Revision: PolicyRevision.Zero,
                    EnforcementState: PolicyEnforcementState.Applied,
                    PrimaryWaitReason: WaitReason.None,
                    FrozenInFlight: 0));
            }

            if (ResourceScopeKey.IsRateResource(key.ResourceKind))
            {
                bucket.RefillTokens(_timeProvider.GetTimestamp(), _timeProvider);
                var avail = Math.Max(0L, (long)Math.Floor(bucket.AvailableTokens));
                return ValueTask.FromResult(new ResourceSnapshot(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    Limit: bucket.Limit,
                    InFlight: 0,
                    Available: avail,
                    Granted: bucket.TotalGranted,
                    Pending: 0,
                    Revision: bucket.Revision,
                    EnforcementState: bucket.EnforcementState,
                    PrimaryWaitReason: avail <= 0 ? WaitReason.RateLimit : WaitReason.None,
                    FrozenInFlight: 0));
            }

            var effectiveInFlight = checked(bucket.InFlight + bucket.FrozenInFlight);
            var available = Math.Max(0L, bucket.Limit - effectiveInFlight);
            var waitReason = available <= 0
                ? ResourceScopeKey.MapWaitReason(key.ScopeKind, key.ResourceKind)
                : WaitReason.None;

            return ValueTask.FromResult(new ResourceSnapshot(
                key.ScopeKind,
                key.ScopeId,
                key.ResourceKind,
                Limit: bucket.Limit,
                InFlight: effectiveInFlight,
                Available: available,
                Granted: bucket.TotalGranted,
                Pending: 0,
                Revision: bucket.Revision,
                EnforcementState: bucket.EnforcementState,
                PrimaryWaitReason: waitReason,
                FrozenInFlight: bucket.FrozenInFlight));
        }
    }

    /// <inheritdoc />
    public ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            return ValueTask.FromResult(_policyCatalogVersion);
        }
    }

    private QuotaGrantRecord[] TryAcquireBatchLocked(IReadOnlyList<QuotaGrantRequest> requests)
    {
        var nowTs = _timeProvider.GetTimestamp();
        var nowUtc = _timeProvider.GetUtcNow();
        var catalogVersion = _policyCatalogVersion;
        var results = new QuotaGrantRecord[requests.Count];

        // Fast path for the common single-request case (avoids Dictionary demand aggregation allocation on P02 hot path).
        if (requests.Count == 1)
        {
            results[0] = TryAcquireSingleLocked(requests[0], nowTs, nowUtc, catalogVersion);
            return results;
        }

        var pendingIndices = new List<int>(requests.Count);
        var matchedBucketsPerReq = new List<PolicyBucket>[requests.Count];
        var demandByBucket = new Dictionary<PolicyBucket, long>(8);
        Dictionary<ResourceScopeKey, PolicyBucket>? pendingWildcardBuckets = null;

        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            if (!string.IsNullOrEmpty(req.IdempotencyGrantId) &&
                _grants.TryGetValue(req.IdempotencyGrantId, out var existing))
            {
                ValidateIdempotentReplayMatch(existing, req);
                results[i] = existing.ToRecord(catalogVersion);
                continue;
            }

            pendingIndices.Add(i);
            var targets = ResourceScopeKey.ExpandTargets(req.ScopeVector, req.ResourceKind);
            var matched = new List<PolicyBucket>(targets.Count);
            matchedBucketsPerReq[i] = matched;

            for (var k = 0; k < targets.Count; k++)
            {
                var target = targets[k];
                var bucket = ResolveOrCreateTentativeBucketLocked(target.Key, target.AllowWildcardDefault, nowTs, ref pendingWildcardBuckets);
                if (bucket is null)
                {
                    continue;
                }

                matched.Add(bucket);
                demandByBucket[bucket] = demandByBucket.TryGetValue(bucket, out var cur)
                    ? checked(cur + req.RequestedQuantity)
                    : req.RequestedQuantity;
            }
        }

        if (pendingIndices.Count == 0)
        {
            return results;
        }

        var anyBlocked = false;
        var hasHardBlock = false;
        var primaryReason = WaitReason.None;
        var constraints = new List<WaitReason>(4);
        TimeSpan? maxRateDelay = null;
        var maxRevision = PolicyRevision.Zero;

        foreach (var kvp in demandByBucket)
        {
            var bucket = kvp.Key;
            var required = kvp.Value;
            if (bucket.Revision.Value > maxRevision.Value)
            {
                maxRevision = bucket.Revision;
            }

            List<WaitReason>? constraintsRef = constraints;
            EvaluateBucket(bucket, required, nowTs, ref anyBlocked, ref hasHardBlock, ref primaryReason, ref constraintsRef, ref maxRateDelay);
        }

        if (anyBlocked)
        {
            // Never commit tentative wildcard buckets on denial (WP03-01 / WP03-12)!
            var retryDelay = hasHardBlock ? null : maxRateDelay;
            var constraintArr = Array.AsReadOnly(constraints.ToArray());
            for (var p = 0; p < pendingIndices.Count; p++)
            {
                var idx = pendingIndices[p];
                var req = requests[idx];
                results[idx] = new QuotaGrantRecord(
                    GrantId: string.Empty,
                    ResourceKind: req.ResourceKind,
                    ScopeKeys: Array.Empty<ResourceScopeKey>(),
                    WorkerId: req.WorkerId,
                    WorkerIncarnation: req.WorkerIncarnation,
                    PolicyRevision: maxRevision,
                    GrantedQuantity: 0,
                    ConsumedOrReturned: 0,
                    State: QuotaGrantState.Released,
                    ExpiresAtUtc: nowUtc,
                    BlockingWaitReason: primaryReason,
                    ActiveConstraints: constraintArr,
                    RetryAfterDelay: retryDelay,
                    PolicyCatalogVersion: catalogVersion);
            }

            return results;
        }

        // Admission succeeded: persist any newly materialized wildcard concrete buckets before charging grants.
        if (pendingWildcardBuckets is not null)
        {
            foreach (var kvp in pendingWildcardBuckets)
            {
                _policies[kvp.Key] = kvp.Value;
            }
        }

        for (var p = 0; p < pendingIndices.Count; p++)
        {
            var idx = pendingIndices[p];
            var req = requests[idx];
            var matched = matchedBucketsPerReq[idx];
            results[idx] = CommitSingleGrantLocked(req, matched, nowUtc, catalogVersion);
        }

        MaybeSweepExpiredIdempotentGrantsLocked(nowUtc);
        return results;
    }

    private QuotaGrantRecord TryAcquireSingleLocked(QuotaGrantRequest req, long nowTs, DateTimeOffset nowUtc, long catalogVersion)
    {
        if (!string.IsNullOrEmpty(req.IdempotencyGrantId) &&
            _grants.TryGetValue(req.IdempotencyGrantId, out var existing))
        {
            ValidateIdempotentReplayMatch(existing, req);
            return existing.ToRecord(catalogVersion);
        }

        var matched = _scratchBuckets;
        var pendingMaterialized = _scratchPendingMaterialized;
        matched.Clear();
        pendingMaterialized.Clear();
        CollectMatchedBucketsLocked(req.ScopeVector, req.ResourceKind, nowTs, matched, pendingMaterialized);

        var anyBlocked = false;
        var hasHardBlock = false;
        var primaryReason = WaitReason.None;
        List<WaitReason>? constraints = null;
        TimeSpan? maxRateDelay = null;
        var maxRevision = PolicyRevision.Zero;

        for (var k = 0; k < matched.Count; k++)
        {
            var bucket = matched[k];
            if (bucket.Revision.Value > maxRevision.Value)
            {
                maxRevision = bucket.Revision;
            }

            EvaluateBucket(bucket, req.RequestedQuantity, nowTs, ref anyBlocked, ref hasHardBlock, ref primaryReason, ref constraints, ref maxRateDelay);
        }

        if (anyBlocked)
        {
            // Never commit tentative wildcard buckets on denial (WP03-01 / WP03-12)!
            pendingMaterialized.Clear();
            return new QuotaGrantRecord(
                GrantId: string.Empty,
                ResourceKind: req.ResourceKind,
                ScopeKeys: Array.Empty<ResourceScopeKey>(),
                WorkerId: req.WorkerId,
                WorkerIncarnation: req.WorkerIncarnation,
                PolicyRevision: maxRevision,
                GrantedQuantity: 0,
                ConsumedOrReturned: 0,
                State: QuotaGrantState.Released,
                ExpiresAtUtc: nowUtc,
                BlockingWaitReason: primaryReason,
                ActiveConstraints: constraints is null ? Array.Empty<WaitReason>() : Array.AsReadOnly(constraints.ToArray()),
                RetryAfterDelay: hasHardBlock ? null : maxRateDelay,
                PolicyCatalogVersion: catalogVersion);
        }

        for (var m = 0; m < pendingMaterialized.Count; m++)
        {
            var newBucket = pendingMaterialized[m];
            _policies[newBucket.Key] = newBucket;
        }

        pendingMaterialized.Clear();

        var record = CommitSingleGrantLocked(req, matched, nowUtc, catalogVersion);
        MaybeSweepExpiredIdempotentGrantsLocked(nowUtc);
        return record;
    }

    private void EvaluateBucket(
        PolicyBucket bucket,
        long required,
        long nowTs,
        ref bool anyBlocked,
        ref bool hasHardBlock,
        ref WaitReason primaryReason,
        ref List<WaitReason>? constraints,
        ref TimeSpan? maxRateDelay)
    {
        if (ResourceScopeKey.IsRateResource(bucket.Key.ResourceKind))
        {
            bucket.RefillTokens(nowTs, _timeProvider);
            if (bucket.Limit == 0)
            {
                anyBlocked = true;
                hasHardBlock = true;
                constraints ??= new List<WaitReason>(2);
                RecordConstraint(WaitReason.RateLimit, ref primaryReason, constraints);
            }
            else if (bucket.AvailableTokens + 1e-9 < required)
            {
                anyBlocked = true;
                constraints ??= new List<WaitReason>(2);
                RecordConstraint(WaitReason.RateLimit, ref primaryReason, constraints);

                var deficit = required - bucket.AvailableTokens;
                var ratePerSec = (double)bucket.Limit / Math.Max(1, bucket.WindowSeconds);
                var delay = TimeSpan.FromSeconds(Math.Clamp(deficit / ratePerSec, 0.005, 5.0));
                if (!maxRateDelay.HasValue || delay > maxRateDelay.Value)
                {
                    maxRateDelay = delay;
                }
            }
        }
        else
        {
            var effectiveOccupied = checked(bucket.InFlight + bucket.FrozenInFlight);
            if (bucket.Limit == 0 || checked(effectiveOccupied + required) > bucket.Limit)
            {
                anyBlocked = true;
                hasHardBlock = true;
                var reason = ResourceScopeKey.MapWaitReason(bucket.Key.ScopeKind, bucket.Key.ResourceKind);
                constraints ??= new List<WaitReason>(2);
                RecordConstraint(reason, ref primaryReason, constraints);
            }
        }
    }

    private QuotaGrantRecord CommitSingleGrantLocked(
        QuotaGrantRequest req,
        List<PolicyBucket> matched,
        DateTimeOffset nowUtc,
        long catalogVersion)
    {
        var hasIdem = !string.IsNullOrEmpty(req.IdempotencyGrantId);
        var grantId = hasIdem
            ? req.IdempotencyGrantId!
            : (++_grantSeq).ToString(CultureInfo.InvariantCulture);

        var isRate = ResourceScopeKey.IsRateResource(req.ResourceKind);
        var maxRevision = PolicyRevision.Zero;
        var bucketArray = matched.Count == 0 ? Array.Empty<PolicyBucket>() : matched.ToArray();
        var keyArray = matched.Count == 0 ? Array.Empty<ResourceScopeKey>() : new ResourceScopeKey[matched.Count];

        for (var i = 0; i < bucketArray.Length; i++)
        {
            var b = bucketArray[i];
            keyArray[i] = b.Key;
            if (b.Revision.Value > maxRevision.Value)
            {
                maxRevision = b.Revision;
            }

            if (isRate)
            {
                b.ConsumeTokens(req.RequestedQuantity);
            }
            else
            {
                b.AcquireInFlight(req.RequestedQuantity);
            }
        }

        var expiresAtUtc = nowUtc.Add(req.LeaseDuration);
        var canonicalScopeRef = hasIdem ? BuildCanonicalScopeVectorRef(req.ScopeVector) : string.Empty;
        var grant = new MutableGrant(
            grantId,
            req.ResourceKind,
            canonicalScopeRef,
            keyArray,
            bucketArray,
            req.WorkerId,
            req.WorkerIncarnation,
            maxRevision,
            req.RequestedQuantity,
            returnedQuantity: isRate ? req.RequestedQuantity : 0L,
            QuotaGrantState.Active,
            expiresAtUtc,
            retainForIdempotency: hasIdem);

        if (!isRate || hasIdem)
        {
            _grants[grantId] = grant;
            if (isRate && hasIdem)
            {
                _terminalIdempotentFifo.Enqueue((grantId, expiresAtUtc));
            }
        }

        return grant.ToRecord(catalogVersion);
    }

    private void CollectMatchedBucketsLocked(
        ResourceScopeVector scope,
        ResourceKind resourceKind,
        long nowTs,
        List<PolicyBucket> destination,
        List<PolicyBucket> pendingMaterialized)
    {
        TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, resourceKind), allowWildcard: false, nowTs, destination, pendingMaterialized);

        var hasTenant = scope.TenantId is { IsValid: true };
        var hasSolution = scope.SolutionId is { IsValid: true };
        var hasSpider = scope.SpiderId is { IsValid: true };

        if (hasTenant)
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Tenant, scope.TenantId!.Value.Value, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }

        if (hasSolution)
        {
            var sol = scope.SolutionId!.Value;
            if (hasTenant)
            {
                var inst = ResourceScopeKey.FormatSolutionInstanceScope(scope.TenantId!.Value, sol);
                // Bare cross-tenant solution key MUST NOT inherit "*" default templates (WP03-01).
                AddTwoBucketsOrderedLocked(
                    ResourceScopeKind.Solution,
                    inst,
                    allowFirstWildcard: true,
                    sol.Value,
                    allowSecondWildcard: false,
                    resourceKind,
                    nowTs,
                    destination,
                    pendingMaterialized);
            }
            else
            {
                TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Solution, sol.Value, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
            }
        }

        if (hasSpider)
        {
            var sp = scope.SpiderId!.Value;
            if (hasTenant && hasSolution)
            {
                var inst = ResourceScopeKey.FormatSpiderInstanceScope(scope.TenantId!.Value, scope.SolutionId!.Value, sp);
                // Bare cross-tenant spider key MUST NOT inherit "*" default templates (WP03-01).
                AddTwoBucketsOrderedLocked(
                    ResourceScopeKind.Spider,
                    inst,
                    allowFirstWildcard: true,
                    sp.Value,
                    allowSecondWildcard: false,
                    resourceKind,
                    nowTs,
                    destination,
                    pendingMaterialized);
            }
            else if (hasTenant)
            {
                var inst = ResourceScopeKey.FormatSpiderInstanceScope(scope.TenantId!.Value, sp);
                AddTwoBucketsOrderedLocked(
                    ResourceScopeKind.Spider,
                    inst,
                    allowFirstWildcard: true,
                    sp.Value,
                    allowSecondWildcard: false,
                    resourceKind,
                    nowTs,
                    destination,
                    pendingMaterialized);
            }
            else
            {
                TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Spider, sp.Value, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
            }
        }

        if (scope.RunId is { IsValid: true } run)
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Run, run.Value, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }

        if (!string.IsNullOrWhiteSpace(scope.SourceId))
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Source, scope.SourceId, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }

        if (!string.IsNullOrWhiteSpace(scope.Domain))
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Domain, scope.Domain, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }

        if (!string.IsNullOrWhiteSpace(scope.IpAddress))
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.IpAddress, scope.IpAddress, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }

        if (scope.WorkerId is { IsValid: true } worker)
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.Worker, worker.Value, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }

        if (!string.IsNullOrWhiteSpace(scope.TaskClass))
        {
            TryAddBucketLocked(new ResourceScopeKey(ResourceScopeKind.TaskClass, scope.TaskClass, resourceKind), allowWildcard: true, nowTs, destination, pendingMaterialized);
        }
    }

    private void AddTwoBucketsOrderedLocked(
        ResourceScopeKind kind,
        string first,
        bool allowFirstWildcard,
        string second,
        bool allowSecondWildcard,
        ResourceKind resourceKind,
        long nowTs,
        List<PolicyBucket> destination,
        List<PolicyBucket> pendingMaterialized)
    {
        var cmp = string.CompareOrdinal(first, second);
        if (cmp == 0)
        {
            TryAddBucketLocked(new ResourceScopeKey(kind, first, resourceKind), allowFirstWildcard || allowSecondWildcard, nowTs, destination, pendingMaterialized);
        }
        else if (cmp < 0)
        {
            TryAddBucketLocked(new ResourceScopeKey(kind, first, resourceKind), allowFirstWildcard, nowTs, destination, pendingMaterialized);
            TryAddBucketLocked(new ResourceScopeKey(kind, second, resourceKind), allowSecondWildcard, nowTs, destination, pendingMaterialized);
        }
        else
        {
            TryAddBucketLocked(new ResourceScopeKey(kind, second, resourceKind), allowSecondWildcard, nowTs, destination, pendingMaterialized);
            TryAddBucketLocked(new ResourceScopeKey(kind, first, resourceKind), allowFirstWildcard, nowTs, destination, pendingMaterialized);
        }
    }

    private void TryAddBucketLocked(
        ResourceScopeKey key,
        bool allowWildcard,
        long nowTs,
        List<PolicyBucket> destination,
        List<PolicyBucket> pendingMaterialized)
    {
        if (_policies.TryGetValue(key, out var existing))
        {
            destination.Add(existing);
            return;
        }

        if (allowWildcard &&
            _hasWildcardPolicies &&
            key.ScopeKind != ResourceScopeKind.Global &&
            !string.Equals(key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal))
        {
            var wildcardKey = new ResourceScopeKey(key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, key.ResourceKind);
            if (_policies.TryGetValue(wildcardKey, out var template))
            {
                var concretePolicy = new ResourcePolicy(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    template.Limit,
                    template.BurstCapacity,
                    template.WindowSeconds,
                    template.Revision,
                    PolicyEnforcementState.Applied);
                var tentative = new PolicyBucket(key, concretePolicy, nowTs, isInheritedDefault: true);
                destination.Add(tentative);
                pendingMaterialized.Add(tentative);
            }
        }
    }

    private PolicyBucket? ResolveOrCreateTentativeBucketLocked(
        ResourceScopeKey key,
        bool allowWildcard,
        long nowTs,
        ref Dictionary<ResourceScopeKey, PolicyBucket>? pendingWildcardBuckets)
    {
        if (_policies.TryGetValue(key, out var existing))
        {
            return existing;
        }

        if (pendingWildcardBuckets is not null && pendingWildcardBuckets.TryGetValue(key, out var tentativeExisting))
        {
            return tentativeExisting;
        }

        if (allowWildcard &&
            _hasWildcardPolicies &&
            key.ScopeKind != ResourceScopeKind.Global &&
            !string.Equals(key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal))
        {
            var wildcardKey = new ResourceScopeKey(key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, key.ResourceKind);
            if (_policies.TryGetValue(wildcardKey, out var template))
            {
                var concretePolicy = new ResourcePolicy(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    template.Limit,
                    template.BurstCapacity,
                    template.WindowSeconds,
                    template.Revision,
                    PolicyEnforcementState.Applied);
                var tentative = new PolicyBucket(key, concretePolicy, nowTs, isInheritedDefault: true);
                pendingWildcardBuckets ??= new Dictionary<ResourceScopeKey, PolicyBucket>(4);
                pendingWildcardBuckets[key] = tentative;
                return tentative;
            }
        }

        return null;
    }

    private ResourcePolicy UpsertPolicyLocked(ResourcePolicy policy, long nowTs)
    {
        var key = new ResourceScopeKey(policy.ScopeKind, policy.ScopeId, policy.ResourceKind);
        var isWildcard = string.Equals(key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal);
        var isRate = ResourceScopeKey.IsRateResource(policy.ResourceKind);

        if (isWildcard)
        {
            _hasWildcardPolicies = true;
            var existed = _policies.TryGetValue(key, out var existingTemplate);
            if (existed && policy.Revision.Value < existingTemplate!.Revision.Value)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existingTemplate.Revision.Value}."));
            }

            var templateState = existed ? PolicyEnforcementState.Satisfied : PolicyEnforcementState.Applied;
            List<ResourceScopeKey>? idleToPrune = null;

            foreach (var kvp in _policies)
            {
                var bucket = kvp.Value;
                if (!bucket.IsInheritedDefault ||
                    bucket.Key.ScopeKind != key.ScopeKind ||
                    bucket.Key.ResourceKind != key.ResourceKind)
                {
                    continue;
                }

                var occupied = checked(bucket.InFlight + bucket.FrozenInFlight);
                if (!isRate && occupied == 0)
                {
                    idleToPrune ??= [];
                    idleToPrune.Add(kvp.Key);
                    continue;
                }

                bucket.ApplyWildcardPropagation(policy, nowTs, _timeProvider);
                if (bucket.EnforcementState == PolicyEnforcementState.Draining)
                {
                    templateState = PolicyEnforcementState.Draining;
                }
            }

            if (idleToPrune is not null)
            {
                for (var i = 0; i < idleToPrune.Count; i++)
                {
                    _policies.Remove(idleToPrune[i]);
                }
            }

            if (existed)
            {
                existingTemplate!.UpdatePolicy(policy, nowTs, _timeProvider, isInheritedDefault: false, overrideEnforcementState: templateState);
                _policyCatalogVersion++;
                return existingTemplate.ToPolicy();
            }

            var initialTemplatePolicy = new ResourcePolicy(
                key.ScopeKind,
                key.ScopeId,
                key.ResourceKind,
                policy.Limit,
                policy.BurstCapacity,
                policy.WindowSeconds,
                policy.Revision,
                templateState);
            var templateBucket = new PolicyBucket(key, initialTemplatePolicy, nowTs, isInheritedDefault: false);
            _policies[key] = templateBucket;
            _policyCatalogVersion++;
            return templateBucket.ToPolicy();
        }

        if (_policies.TryGetValue(key, out var existing))
        {
            if (!existing.IsInheritedDefault && policy.Revision.Value < existing.Revision.Value)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existing.Revision.Value}."));
            }

            existing.UpdatePolicy(policy, nowTs, _timeProvider, isInheritedDefault: false);
            _policyCatalogVersion++;
            return existing.ToPolicy();
        }

        var initialPolicy = new ResourcePolicy(
            key.ScopeKind,
            key.ScopeId,
            key.ResourceKind,
            policy.Limit,
            policy.BurstCapacity,
            policy.WindowSeconds,
            policy.Revision,
            PolicyEnforcementState.Applied);
        var newBucket = new PolicyBucket(key, initialPolicy, nowTs, isInheritedDefault: false);
        _policies[key] = newBucket;
        _policyCatalogVersion++;
        return newBucket.ToPolicy();
    }

    private void MaybeSweepExpiredIdempotentGrantsLocked(DateTimeOffset nowUtc)
    {
        if (_terminalIdempotentFifo.Count == 0)
        {
            return;
        }

        var cutoff = nowUtc - IdempotentExpiryGrace;
        while (_terminalIdempotentFifo.TryPeek(out var head) &&
               (head.ExpiresAtUtc <= cutoff || _terminalIdempotentFifo.Count > MaxRetainedIdempotentGrants))
        {
            _terminalIdempotentFifo.Dequeue();
            if (_grants.TryGetValue(head.GrantId, out var g))
            {
                var isTerminal = ResourceScopeKey.IsRateResource(g.ResourceKind) ||
                                 g.State is QuotaGrantState.Released or QuotaGrantState.ConfirmedStopped or QuotaGrantState.ExpiredRateWindow;
                if (isTerminal)
                {
                    _grants.Remove(head.GrantId);
                }
            }
        }
    }

    private static void ValidateIdempotentReplayMatch(MutableGrant existing, QuotaGrantRequest req)
    {
        var canonicalScopeRef = BuildCanonicalScopeVectorRef(req.ScopeVector);
        if (existing.WorkerId != req.WorkerId ||
            existing.WorkerIncarnation != req.WorkerIncarnation ||
            existing.ResourceKind != req.ResourceKind ||
            existing.GrantedQuantity != req.RequestedQuantity ||
            !string.Equals(existing.CanonicalScopeVectorRef, canonicalScopeRef, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Conflicting idempotent replay for IdempotencyGrantId '{req.IdempotencyGrantId}': parameters do not match existing grant.");
        }
    }

    private static string BuildCanonicalScopeVectorRef(ResourceScopeVector scope)
    {
        var sb = new StringBuilder(96);
        sb.Append("t=").Append(EscapeRef(scope.TenantId?.Value));
        sb.Append("|s=").Append(EscapeRef(scope.SolutionId?.Value));
        sb.Append("|sp=").Append(EscapeRef(scope.SpiderId?.Value));
        sb.Append("|r=").Append(EscapeRef(scope.RunId?.Value));
        sb.Append("|src=").Append(EscapeRef(scope.SourceId));
        sb.Append("|dom=").Append(EscapeRef(scope.Domain));
        sb.Append("|ip=").Append(EscapeRef(scope.IpAddress));
        sb.Append("|w=").Append(EscapeRef(scope.WorkerId?.Value));
        sb.Append("|tc=").Append(EscapeRef(scope.TaskClass));
        return sb.ToString();
    }

    private static string EscapeRef(string? value) =>
        string.IsNullOrEmpty(value) ? string.Empty : ResourceScopeKey.EscapeScopeSegment(value);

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

    private sealed class PolicyBucket
    {
        private long _lastRefillTs;

        public PolicyBucket(ResourceScopeKey key, ResourcePolicy policy, long nowTs, bool isInheritedDefault)
        {
            Key = key;
            Limit = policy.Limit;
            BurstCapacity = policy.BurstCapacity;
            WindowSeconds = policy.WindowSeconds;
            Revision = policy.Revision;
            EnforcementState = policy.EnforcementState;
            IsInheritedDefault = isInheritedDefault;
            _lastRefillTs = nowTs;
            AvailableTokens = ResourceScopeKey.IsRateResource(key.ResourceKind) && policy.Limit > 0
                ? (double)policy.Limit + (double)policy.BurstCapacity
                : 0.0;
        }

        public ResourceScopeKey Key { get; }

        public long Limit { get; private set; }

        public long BurstCapacity { get; private set; }

        public int WindowSeconds { get; private set; }

        public PolicyRevision Revision { get; private set; }

        public PolicyEnforcementState EnforcementState { get; private set; }

        public bool IsInheritedDefault { get; private set; }

        public long InFlight { get; private set; }

        public long FrozenInFlight { get; private set; }

        public long TotalGranted { get; private set; }

        public double AvailableTokens { get; private set; }

        public void RefillTokens(long nowTs, TimeProvider timeProvider)
        {
            if (Limit == 0)
            {
                AvailableTokens = 0.0;
                if (nowTs > _lastRefillTs)
                {
                    _lastRefillTs = nowTs;
                }

                return;
            }

            var elapsed = timeProvider.GetElapsedTime(_lastRefillTs, nowTs);
            if (elapsed <= TimeSpan.Zero)
            {
                return;
            }

            _lastRefillTs = nowTs;
            var cap = (double)Limit + (double)BurstCapacity;
            var rate = (double)Limit / Math.Max(1, WindowSeconds);
            AvailableTokens = Math.Min(cap, AvailableTokens + (elapsed.TotalSeconds * rate));
        }

        public void ConsumeTokens(long quantity)
        {
            AvailableTokens = Math.Max(0.0, AvailableTokens - quantity);
            TotalGranted += quantity;
        }

        public void AcquireInFlight(long quantity)
        {
            InFlight += quantity;
            TotalGranted += quantity;
        }

        public void ReleaseInFlight(long quantity)
        {
            InFlight = Math.Max(0L, InFlight - quantity);
            CheckDrainingSatisfied();
        }

        public void FreezeInFlight(long quantity)
        {
            var actual = Math.Min(InFlight, quantity);
            InFlight -= actual;
            FrozenInFlight += quantity;
        }

        public void ReleaseFrozen(long quantity)
        {
            FrozenInFlight = Math.Max(0L, FrozenInFlight - quantity);
            CheckDrainingSatisfied();
        }

        public void UpdatePolicy(
            ResourcePolicy policy,
            long nowTs,
            TimeProvider timeProvider,
            bool isInheritedDefault,
            PolicyEnforcementState? overrideEnforcementState = null)
        {
            var isRate = ResourceScopeKey.IsRateResource(policy.ResourceKind);
            if (isRate)
            {
                RefillTokens(nowTs, timeProvider);
                var nextCap = policy.Limit == 0 ? 0.0 : (double)policy.Limit + (double)policy.BurstCapacity;
                AvailableTokens = Math.Min(AvailableTokens, nextCap);
            }

            Limit = policy.Limit;
            BurstCapacity = policy.BurstCapacity;
            WindowSeconds = policy.WindowSeconds;
            Revision = policy.Revision;
            IsInheritedDefault = isInheritedDefault;

            if (overrideEnforcementState.HasValue)
            {
                EnforcementState = overrideEnforcementState.Value;
            }
            else
            {
                var effectiveOccupied = checked(InFlight + FrozenInFlight);
                EnforcementState = !isRate && effectiveOccupied > Limit
                    ? PolicyEnforcementState.Draining
                    : PolicyEnforcementState.Satisfied;
            }
        }

        public void ApplyWildcardPropagation(ResourcePolicy templatePolicy, long nowTs, TimeProvider timeProvider)
        {
            var isRate = ResourceScopeKey.IsRateResource(templatePolicy.ResourceKind);
            if (isRate)
            {
                RefillTokens(nowTs, timeProvider);
                var nextCap = templatePolicy.Limit == 0 ? 0.0 : (double)templatePolicy.Limit + (double)templatePolicy.BurstCapacity;
                AvailableTokens = Math.Min(AvailableTokens, nextCap);
            }

            Limit = templatePolicy.Limit;
            BurstCapacity = templatePolicy.BurstCapacity;
            WindowSeconds = templatePolicy.WindowSeconds;
            if (templatePolicy.Revision.Value > Revision.Value)
            {
                Revision = templatePolicy.Revision;
            }

            var effectiveOccupied = checked(InFlight + FrozenInFlight);
            EnforcementState = !isRate && effectiveOccupied > Limit
                ? PolicyEnforcementState.Draining
                : PolicyEnforcementState.Satisfied;
        }

        public ResourcePolicy ToPolicy() => new(
            Key.ScopeKind,
            Key.ScopeId,
            Key.ResourceKind,
            Limit,
            BurstCapacity,
            WindowSeconds,
            Revision,
            EnforcementState);

        private void CheckDrainingSatisfied()
        {
            if (EnforcementState == PolicyEnforcementState.Draining &&
                checked(InFlight + FrozenInFlight) <= Limit)
            {
                EnforcementState = PolicyEnforcementState.Satisfied;
            }
        }
    }

    private sealed class MutableGrant(
        string grantId,
        ResourceKind resourceKind,
        string canonicalScopeVectorRef,
        ResourceScopeKey[] scopeKeys,
        PolicyBucket[] chargedBuckets,
        WorkerId workerId,
        long workerIncarnation,
        PolicyRevision policyRevision,
        long grantedQuantity,
        long returnedQuantity,
        QuotaGrantState state,
        DateTimeOffset expiresAtUtc,
        bool retainForIdempotency)
    {
        public string GrantId { get; } = grantId;

        public ResourceKind ResourceKind { get; } = resourceKind;

        public string CanonicalScopeVectorRef { get; } = canonicalScopeVectorRef;

        public ResourceScopeKey[] ScopeKeys { get; } = scopeKeys;

        public PolicyBucket[] ChargedBuckets { get; } = chargedBuckets;

        public WorkerId WorkerId { get; } = workerId;

        public long WorkerIncarnation { get; } = workerIncarnation;

        public PolicyRevision PolicyRevision { get; } = policyRevision;

        public long GrantedQuantity { get; } = grantedQuantity;

        public long ReturnedQuantity { get; set; } = returnedQuantity;

        public QuotaGrantState State { get; set; } = state;

        public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;

        public bool RetainForIdempotency { get; } = retainForIdempotency;

        public QuotaGrantRecord ToRecord(long catalogVersion) => new(
            GrantId: GrantId,
            ResourceKind: ResourceKind,
            ScopeKeys: ScopeKeys,
            WorkerId: WorkerId,
            WorkerIncarnation: WorkerIncarnation,
            PolicyRevision: PolicyRevision,
            GrantedQuantity: GrantedQuantity,
            ConsumedOrReturned: ReturnedQuantity,
            State: State,
            ExpiresAtUtc: ExpiresAtUtc,
            BlockingWaitReason: WaitReason.None,
            ActiveConstraints: Array.Empty<WaitReason>(),
            RetryAfterDelay: null,
            PolicyCatalogVersion: catalogVersion);
    }
}
