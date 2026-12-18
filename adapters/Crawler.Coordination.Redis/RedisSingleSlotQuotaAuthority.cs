using System.Globalization;
using System.Text;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;
using StackExchange.Redis;

namespace Crawler.Coordination.Redis;

/// <summary>
/// Optional mutually-exclusive single-hash-slot Redis/Garnet implementation of <see cref="IQuotaGrantAuthority"/>
/// enforcing atomic multi-scope concurrency &amp; non-refundable rate-token admission inside a single Redis Cluster
/// hash slot (<c>{crawler:quota:&lt;hashTag&gt;}</c>) via server-side Lua scripts.
/// Supports multi-node cluster boot-nonce joining (<c>SET NX</c>), conservative fail-closed behavior on Redis
/// <c>FLUSHDB</c>/restart/outage (<see cref="WaitReason.GrantUnavailable"/>), idempotency payload conflict detection,
/// dynamic wildcard (<c>"*"</c>) propagation with idle pruning, bounded grant memory with opportunistic ZSET expiry
/// cleanup, Lua 5.1 safe-integer formatting, NTP monotonic refill clamping, and live <c>TIME</c>-based snapshots
/// (TECHNICAL-SPEC.md §11.3, §12.3.4, Design 08 §4.1–§4.3).
/// </summary>
public sealed class RedisSingleSlotQuotaAuthority : IQuotaGrantAuthority, IAsyncDisposable, IDisposable
{
    /// <summary>Maximum exact integer representable in Lua 5.1 IEEE-754 double arithmetic (<c>2^53 - 1</c>).</summary>
    public const long MaxLuaSafeInteger = 9_007_199_254_740_991L;

    private const char FieldSep = '\x1f';
    private const char RecordSep = '\x1e';
    private const char SubSep = '\x1d';
    private const char AltSep = '\x1c';

    private readonly RedisCoordinationOptions _options;
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly bool _ownsMultiplexer;
    private readonly string _hashSlotPrefix;
    private readonly RedisKey _nonceKey;
    private readonly RedisKey _catalogVerKey;
    private readonly RedisKey _policiesKey;
    private readonly RedisKey _grantsKey;
    private readonly RedisKey _inheritedFieldsKey;
    private readonly RedisKey _grantExpiryKey;
    private readonly Lock _epochGate = new();
    private string _bootNonce;
    private volatile bool _epochInitialized;
    private int _disposed;

    /// <summary>Initializes a standalone <see cref="RedisSingleSlotQuotaAuthority"/> owning its Redis connection.</summary>
    public RedisSingleSlotQuotaAuthority(RedisCoordinationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(requireConfiguration: true);
        _options = options;
        _multiplexer = ConnectionMultiplexer.Connect(options.Configuration);
        _ownsMultiplexer = true;
        (_hashSlotPrefix, _nonceKey, _catalogVerKey, _policiesKey, _grantsKey, _inheritedFieldsKey, _grantExpiryKey) =
            BuildKeys(options.QuotaHashTag);
        _bootNonce = Guid.NewGuid().ToString("N");
    }

    /// <summary>Initializes a <see cref="RedisSingleSlotQuotaAuthority"/> sharing an existing <see cref="IConnectionMultiplexer"/>.</summary>
    public RedisSingleSlotQuotaAuthority(RedisCoordinationOptions options, IConnectionMultiplexer sharedMultiplexer)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedMultiplexer);
        options.Validate(requireConfiguration: false);
        _options = options;
        _multiplexer = sharedMultiplexer;
        _ownsMultiplexer = false;
        (_hashSlotPrefix, _nonceKey, _catalogVerKey, _policiesKey, _grantsKey, _inheritedFieldsKey, _grantExpiryKey) =
            BuildKeys(options.QuotaHashTag);
        _bootNonce = Guid.NewGuid().ToString("N");
    }

    /// <summary>Gets the Redis Cluster single-hash-slot key prefix (<c>{crawler:quota:&lt;hashTag&gt;}</c>).</summary>
    public string HashSlotPrefix => _hashSlotPrefix;

    /// <summary>Gets the active authority boot nonce value verifying Redis has not restarted or flushed.</summary>
    public string ActiveBootNonce
    {
        get
        {
            lock (_epochGate)
            {
                return _bootNonce;
            }
        }
    }

    /// <summary>
    /// Atomically joins an existing Redis cluster authority epoch via <c>SET NX</c> or seeds a new epoch when none
    /// exists, adopting the shared cluster boot nonce so multiple Coordinators/Workers never split-brain (WP07-04).
    /// </summary>
    public async ValueTask InitializeEpochAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        if (_epochInitialized)
        {
            return;
        }

        var proposedNonce = Guid.NewGuid().ToString("N");
        var db = _multiplexer.GetDatabase(_options.Database);
        var clusterNonce = (string)(await db.ScriptEvaluateAsync(
            InitOrJoinEpochLua,
            [_nonceKey, _catalogVerKey],
            [proposedNonce]).ConfigureAwait(false))!;

        lock (_epochGate)
        {
            _bootNonce = clusterNonce;
            _epochInitialized = true;
        }
    }

    /// <summary>
    /// Explicitly replaces the Redis authority boot nonce after a verified restart/<c>FLUSHDB</c> recovery boundary
    /// and optionally re-applies authoritative policies (Design 08 §4.1, WP07-04).
    /// </summary>
    public async ValueTask ReSeedAuthorityEpochAsync(
        IReadOnlyList<ResourcePolicy>? authoritativePolicies = null,
        string? explicitNonce = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var freshNonce = string.IsNullOrWhiteSpace(explicitNonce)
            ? Guid.NewGuid().ToString("N")
            : explicitNonce.Trim();

        var db = _multiplexer.GetDatabase(_options.Database);
        _ = await db.ScriptEvaluateAsync(
            ReSeedEpochLua,
            [_nonceKey, _catalogVerKey],
            [freshNonce]).ConfigureAwait(false);

        lock (_epochGate)
        {
            _bootNonce = freshNonce;
            _epochInitialized = true;
        }

        if (authoritativePolicies is { Count: > 0 })
        {
            for (var i = 0; i < authoritativePolicies.Count; i++)
            {
                _ = await UpdatePolicyAsync(authoritativePolicies[i], ct).ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var batch = await TryAcquireBatchGrantsAsync([request], ct).ConfigureAwait(false);
        return batch[0];
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(
        IReadOnlyList<QuotaGrantRequest> requests,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(requests);

        if (requests.Count == 0)
        {
            return [];
        }

        var seenIdem = new HashSet<string>(StringComparer.Ordinal);
        var expanded = new IReadOnlyList<ResourceScopeTarget>[requests.Count];
        var scopeVectorRefs = new string[requests.Count];
        var extraKeys = new List<RedisKey>();
        var extraKeyIndices = new Dictionary<string, int>(StringComparer.Ordinal);

        int RegisterExtraKey(string keyStr)
        {
            if (!extraKeyIndices.TryGetValue(keyStr, out var idx))
            {
                idx = extraKeys.Count;
                extraKeyIndices[keyStr] = idx;
                extraKeys.Add(keyStr);
            }

            return 7 + idx; // KEYS[1..6] are fixed; KEYS[7..] are dynamic single-slot worker sets.
        }

        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            ArgumentNullException.ThrowIfNull(req);
            ValidateLuaSafeInteger(req.RequestedQuantity, nameof(req.RequestedQuantity));

            if (!string.IsNullOrEmpty(req.IdempotencyGrantId) && !seenIdem.Add(req.IdempotencyGrantId))
            {
                throw new ArgumentException(
                    $"Duplicate IdempotencyGrantId '{req.IdempotencyGrantId}' within the same TryAcquireBatchGrantsAsync call.",
                    nameof(requests));
            }

            expanded[i] = ResourceScopeKey.ExpandTargets(req.ScopeVector, req.ResourceKind);
            scopeVectorRefs[i] = BuildCanonicalScopeVectorRef(req.ScopeVector);
        }

        // Conservative fail-closed if authority epoch has never been initialized.
        if (!_epochInitialized)
        {
            return BuildConservativeDeniedBatch(requests, expanded);
        }

        var args = new List<RedisValue>(2 + (requests.Count * 12))
        {
            ActiveBootNonce,
            requests.Count,
        };

        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            var hasExplicitIdem = !string.IsNullOrEmpty(req.IdempotencyGrantId);
            var grantId = hasExplicitIdem ? req.IdempotencyGrantId! : $"rg-{Guid.NewGuid():N}";
            var isRate = ResourceScopeKey.IsRateResource(req.ResourceKind) ? 1 : 0;
            var leaseMs = Math.Min(MaxLuaSafeInteger, Math.Max(1L, (long)Math.Round(req.LeaseDuration.TotalMilliseconds)));
            var incarnationStr = req.WorkerIncarnation.ToString(CultureInfo.InvariantCulture);

            var wgLuaKeyIdx = RegisterExtraKey(FormatWorkerGrantSetKey(req.WorkerId, incarnationStr));
            var wincsLuaKeyIdx = RegisterExtraKey(FormatWorkerIncarnationsSetKey(req.WorkerId));

            var targets = expanded[i];
            var scopeSpecBuilder = new StringBuilder();
            for (var k = 0; k < targets.Count; k++)
            {
                if (k > 0)
                {
                    scopeSpecBuilder.Append(RecordSep);
                }

                var target = targets[k];
                var scopeField = FormatPolicyField(target.Key.ScopeKind, target.Key.ScopeId, target.Key.ResourceKind);
                var wildcardField = target.AllowWildcardDefault &&
                                    target.Key.ScopeKind != ResourceScopeKind.Global &&
                                    !string.Equals(target.Key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal)
                    ? FormatPolicyField(target.Key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, target.Key.ResourceKind)
                    : string.Empty;
                var waitReason = (int)ResourceScopeKey.MapWaitReason(target.Key.ScopeKind, target.Key.ResourceKind);

                scopeSpecBuilder.Append(scopeField)
                    .Append(SubSep)
                    .Append(wildcardField)
                    .Append(SubSep)
                    .Append(waitReason);
            }

            args.Add(grantId);
            args.Add(hasExplicitIdem ? 1 : 0);
            args.Add((int)req.ResourceKind);
            args.Add(isRate);
            args.Add(req.WorkerId.Value);
            args.Add(incarnationStr);
            args.Add(req.RequestedQuantity);
            args.Add(leaseMs);
            args.Add(wgLuaKeyIdx);
            args.Add(wincsLuaKeyIdx);
            args.Add(scopeVectorRefs[i]);
            args.Add(scopeSpecBuilder.ToString());
        }

        var keys = new RedisKey[6 + extraKeys.Count];
        keys[0] = _nonceKey;
        keys[1] = _catalogVerKey;
        keys[2] = _policiesKey;
        keys[3] = _grantsKey;
        keys[4] = _inheritedFieldsKey;
        keys[5] = _grantExpiryKey;
        for (var i = 0; i < extraKeys.Count; i++)
        {
            keys[6 + i] = extraKeys[i];
        }

        RedisResult rawResult;
        try
        {
            var db = _multiplexer.GetDatabase(_options.Database);
            rawResult = await db.ScriptEvaluateAsync(AcquireBatchLua, keys, args.ToArray()).ConfigureAwait(false);
        }
        catch (RedisException)
        {
            // Conservative fail-closed on Redis outage/network partition: NEVER issue unverified grants!
            return BuildConservativeDeniedBatch(requests, expanded);
        }

        var elements = (RedisResult[])rawResult!;
        var status = (string)elements[0]!;

        if (string.Equals(status, "FAIL_CLOSED_NONCE", StringComparison.Ordinal))
        {
            return BuildConservativeDeniedBatch(requests, expanded);
        }

        if (string.Equals(status, "IDEMPOTENCY_CONFLICT", StringComparison.Ordinal))
        {
            var conflictGrantId = (string)elements[1]!;
            throw new InvalidOperationException(
                $"IdempotencyGrantId '{conflictGrantId}' already exists with conflicting resource kind, worker, incarnation, quantity, or scope vector.");
        }

        var catalogVersion = (long)elements[1];
        if (string.Equals(status, "DENIED", StringComparison.Ordinal))
        {
            var primaryReason = (WaitReason)(int)elements[2];
            var retryMs = (double)elements[3];
            TimeSpan? retryAfter = retryMs > 0 ? TimeSpan.FromMilliseconds(retryMs) : null;

            var denied = new QuotaGrantRecord[requests.Count];
            for (var i = 0; i < requests.Count; i++)
            {
                var req = requests[i];
                denied[i] = new QuotaGrantRecord(
                    GrantId: req.IdempotencyGrantId ?? string.Empty,
                    ResourceKind: req.ResourceKind,
                    ScopeKeys: ExtractScopeKeys(expanded[i]),
                    WorkerId: req.WorkerId,
                    WorkerIncarnation: req.WorkerIncarnation,
                    PolicyRevision: PolicyRevision.Zero,
                    GrantedQuantity: 0,
                    ConsumedOrReturned: 0,
                    State: QuotaGrantState.Active,
                    ExpiresAtUtc: DateTimeOffset.UtcNow,
                    BlockingWaitReason: primaryReason,
                    ActiveConstraints: [primaryReason],
                    RetryAfterDelay: retryAfter,
                    PolicyCatalogVersion: catalogVersion);
            }

            return denied;
        }

        var granted = new QuotaGrantRecord[requests.Count];
        var cursor = 2;
        for (var i = 0; i < requests.Count; i++)
        {
            var grantId = (string)elements[cursor++]!;
            var policyRev = (long)elements[cursor++];
            var grantedQty = (long)elements[cursor++];
            var returnedQty = (long)elements[cursor++];
            var grantState = (QuotaGrantState)(int)elements[cursor++];
            var expiresAtMs = (long)elements[cursor++];

            var req = requests[i];
            granted[i] = new QuotaGrantRecord(
                GrantId: grantId,
                ResourceKind: req.ResourceKind,
                ScopeKeys: ExtractScopeKeys(expanded[i]),
                WorkerId: req.WorkerId,
                WorkerIncarnation: req.WorkerIncarnation,
                PolicyRevision: new PolicyRevision(policyRev),
                GrantedQuantity: grantedQty,
                ConsumedOrReturned: returnedQty,
                State: grantState,
                ExpiresAtUtc: DateTimeOffset.FromUnixTimeMilliseconds(expiresAtMs),
                BlockingWaitReason: WaitReason.None,
                ActiveConstraints: [],
                RetryAfterDelay: null,
                PolicyCatalogVersion: catalogVersion);
        }

        return granted;
    }

    /// <inheritdoc />
    public async ValueTask<long> ReleaseConcurrencyGrantAsync(string grantId, long quantity, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(quantity);
        ValidateLuaSafeInteger(quantity, nameof(quantity));

        if (!_epochInitialized)
        {
            return 0;
        }

        var trimmedGrantId = grantId.Trim();
        try
        {
            var db = _multiplexer.GetDatabase(_options.Database);
            var grantRaw = await db.HashGetAsync(_grantsKey, trimmedGrantId).ConfigureAwait(false);
            if (grantRaw.IsNull || !TryExtractGrantWorkerSetKey((string)grantRaw!, out var wgKey))
            {
                return 0;
            }

            var res = await db.ScriptEvaluateAsync(
                ReleaseGrantLua,
                [_nonceKey, _policiesKey, _grantsKey, _inheritedFieldsKey, _grantExpiryKey, wgKey],
                [ActiveBootNonce, trimmedGrantId, quantity]).ConfigureAwait(false);
            var released = (long)res;
            return released > 0 ? released : 0;
        }
        catch (RedisException)
        {
            return 0;
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> FreezeWorkerGrantsAsync(WorkerId workerId, long workerIncarnation, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(workerIncarnation);
        if (!_epochInitialized)
        {
            return 0;
        }

        var wgKey = (RedisKey)FormatWorkerGrantSetKey(workerId, workerIncarnation.ToString(CultureInfo.InvariantCulture));
        var db = _multiplexer.GetDatabase(_options.Database);
        var res = await db.ScriptEvaluateAsync(
            FreezeWorkerGrantsLua,
            [_nonceKey, _policiesKey, _grantsKey, wgKey],
            [ActiveBootNonce]).ConfigureAwait(false);
        var frozen = (long)res;
        return frozen > 0 ? (int)frozen : 0;
    }

    /// <inheritdoc />
    public async ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);

        if (!_epochInitialized)
        {
            return false;
        }

        var trimmedGrantId = grantId.Trim();
        var db = _multiplexer.GetDatabase(_options.Database);
        var grantRaw = await db.HashGetAsync(_grantsKey, trimmedGrantId).ConfigureAwait(false);
        if (grantRaw.IsNull || !TryExtractGrantWorkerSetKey((string)grantRaw!, out var wgKey))
        {
            return false;
        }

        var res = await db.ScriptEvaluateAsync(
            ConfirmGrantStoppedLua,
            [_nonceKey, _policiesKey, _grantsKey, _inheritedFieldsKey, _grantExpiryKey, wgKey],
            [ActiveBootNonce, trimmedGrantId]).ConfigureAwait(false);
        return (long)res == 1;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(
        WorkerId workerId,
        long? workerIncarnation = null,
        QuotaGrantState? state = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        var db = _multiplexer.GetDatabase(_options.Database);
        var grantIdSet = new HashSet<string>(StringComparer.Ordinal);

        // Query strictly via per-worker sets + HMGET (NEVER HGETALL over full grant history; WP07-07)!
        if (workerIncarnation.HasValue)
        {
            var wgKey = (RedisKey)FormatWorkerGrantSetKey(workerId, workerIncarnation.Value.ToString(CultureInfo.InvariantCulture));
            var members = await db.SetMembersAsync(wgKey).ConfigureAwait(false);
            for (var i = 0; i < members.Length; i++)
            {
                if (!members[i].IsNull)
                {
                    grantIdSet.Add((string)members[i]!);
                }
            }
        }
        else
        {
            var wincsKey = (RedisKey)FormatWorkerIncarnationsSetKey(workerId);
            var incMembers = await db.SetMembersAsync(wincsKey).ConfigureAwait(false);
            for (var i = 0; i < incMembers.Length; i++)
            {
                if (incMembers[i].IsNull)
                {
                    continue;
                }

                var wgKey = (RedisKey)FormatWorkerGrantSetKey(workerId, (string)incMembers[i]!);
                var members = await db.SetMembersAsync(wgKey).ConfigureAwait(false);
                for (var j = 0; j < members.Length; j++)
                {
                    if (!members[j].IsNull)
                    {
                        grantIdSet.Add((string)members[j]!);
                    }
                }
            }
        }

        if (grantIdSet.Count == 0)
        {
            return [];
        }

        var grantIds = grantIdSet.ToArray();
        var hashFields = new RedisValue[grantIds.Length];
        for (var i = 0; i < grantIds.Length; i++)
        {
            hashFields[i] = grantIds[i];
        }

        var values = await db.HashGetAsync(_grantsKey, hashFields).ConfigureAwait(false);
        var catalogVer = await GetPolicyCatalogVersionAsync(ct).ConfigureAwait(false);
        var results = new List<QuotaGrantRecord>(grantIds.Length);

        for (var i = 0; i < grantIds.Length; i++)
        {
            if (values[i].IsNull)
            {
                continue;
            }

            if (!TryParseGrant(grantIds[i], (string)values[i]!, catalogVer, out var record))
            {
                continue;
            }

            if (workerIncarnation.HasValue && record.WorkerIncarnation != workerIncarnation.Value)
            {
                continue;
            }

            if (state.HasValue && record.State != state.Value)
            {
                continue;
            }

            results.Add(record);
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(policy);
        ValidateLuaSafeInteger(policy.Limit, nameof(policy.Limit));
        ValidateLuaSafeInteger(policy.BurstCapacity, nameof(policy.BurstCapacity));
        ValidateLuaSafeInteger(policy.Revision.Value, nameof(policy.Revision));

        if (!_epochInitialized)
        {
            await InitializeEpochAsync(ct).ConfigureAwait(false);
        }

        var field = FormatPolicyField(policy.ScopeKind, policy.ScopeId, policy.ResourceKind);
        var isRate = ResourceScopeKey.IsRateResource(policy.ResourceKind) ? 1 : 0;
        var isWildcard = string.Equals(policy.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal) ? 1 : 0;
        var scopePrefix = string.Create(CultureInfo.InvariantCulture, $"{(int)policy.ScopeKind}{FieldSep}");
        var scopeSuffix = string.Create(CultureInfo.InvariantCulture, $"{FieldSep}{(int)policy.ResourceKind}");

        var db = _multiplexer.GetDatabase(_options.Database);
        var result = (RedisResult[])(await db.ScriptEvaluateAsync(
            UpdatePolicyLua,
            [_nonceKey, _catalogVerKey, _policiesKey, _inheritedFieldsKey],
            [
                ActiveBootNonce,
                field,
                policy.Limit,
                policy.BurstCapacity,
                policy.WindowSeconds,
                policy.Revision.Value,
                isRate,
                isWildcard,
                scopePrefix,
                scopeSuffix,
            ]).ConfigureAwait(false))!;

        var status = (string)result[0]!;
        if (string.Equals(status, "FAIL_CLOSED_NONCE", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Redis quota authority boot nonce is missing or mismatched (Redis restarted/flushed); call ReSeedAuthorityEpochAsync before updating policies.");
        }

        if (string.Equals(status, "STALE_REVISION", StringComparison.Ordinal))
        {
            var existingRev = (long)result[1];
            throw new InvalidOperationException(
                $"Stale policy revision {policy.Revision.Value} rejected for {policy.ScopeKind}:{policy.ScopeId}:{policy.ResourceKind} (current revision is {existingRev}).");
        }

        var enforcementState = (PolicyEnforcementState)(int)result[1];
        return new ResourcePolicy(
            policy.ScopeKind,
            policy.ScopeId,
            policy.ResourceKind,
            policy.Limit,
            policy.BurstCapacity,
            policy.WindowSeconds,
            policy.Revision,
            enforcementState);
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy?> GetPolicyAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var normalizedId = ResourceScopeKey.NormalizeScopeId(scopeKind, scopeId);
        var field = FormatPolicyField(scopeKind, normalizedId, resourceKind);
        var db = _multiplexer.GetDatabase(_options.Database);
        var raw = await db.HashGetAsync(_policiesKey, field).ConfigureAwait(false);
        if (raw.IsNull)
        {
            return null;
        }

        var parsed = ParsePolicyState((string)raw!);
        if (parsed.IsInherited)
        {
            // Inherited runtime materializations are not explicit policies (matches ListPoliciesAsync; WP07-R2-03).
            return null;
        }

        return new ResourcePolicy(
            scopeKind,
            normalizedId,
            resourceKind,
            parsed.Limit,
            parsed.BurstCapacity,
            parsed.WindowSeconds,
            new PolicyRevision(parsed.Revision),
            parsed.EnforcementState);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(
        ResourceScopeKind? scopeKind = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var db = _multiplexer.GetDatabase(_options.Database);
        var entries = await db.HashGetAllAsync(_policiesKey).ConfigureAwait(false);
        var policies = new List<ResourcePolicy>();

        for (var i = 0; i < entries.Length; i++)
        {
            if (!TryParsePolicyField((string)entries[i].Name!, out var sk, out var sid, out var rk))
            {
                continue;
            }

            if (scopeKind.HasValue && sk != scopeKind.Value)
            {
                continue;
            }

            var parsed = ParsePolicyState((string)entries[i].Value!);
            if (parsed.IsInherited)
            {
                continue;
            }

            policies.Add(new ResourcePolicy(
                sk,
                sid,
                rk,
                parsed.Limit,
                parsed.BurstCapacity,
                parsed.WindowSeconds,
                new PolicyRevision(parsed.Revision),
                parsed.EnforcementState));
        }

        return policies;
    }

    /// <inheritdoc />
    public async ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var normalizedId = ResourceScopeKey.NormalizeScopeId(scopeKind, scopeId);
        var field = FormatPolicyField(scopeKind, normalizedId, resourceKind);
        var wildcardField = ResourceScopeKey.IsSnapshotWildcardEligible(scopeKind, normalizedId)
            ? FormatPolicyField(scopeKind, ResourceScopeKey.DefaultWildcardScopeId, resourceKind)
            : string.Empty;
        var isRate = ResourceScopeKey.IsRateResource(resourceKind) ? 1 : 0;

        var db = _multiplexer.GetDatabase(_options.Database);
        var rawResult = (RedisResult[])(await db.ScriptEvaluateAsync(
            GetScopeSnapshotLua,
            [_policiesKey],
            [field, wildcardField, isRate]).ConfigureAwait(false))!;

        var status = (string)rawResult[0]!;
        if (string.Equals(status, "UNCONFIGURED", StringComparison.Ordinal))
        {
            // Unconfigured scopes impose no extra cap (matching PostgreSQL/SQLite authorities; Design 08 §1, WP07-07).
            return new ResourceSnapshot(
                scopeKind,
                normalizedId,
                resourceKind,
                Limit: long.MaxValue,
                InFlight: 0,
                Available: long.MaxValue,
                Granted: 0,
                Pending: 0,
                Revision: PolicyRevision.Zero,
                EnforcementState: PolicyEnforcementState.Applied,
                PrimaryWaitReason: WaitReason.None,
                FrozenInFlight: 0);
        }

        var limit = (long)rawResult[1];
        var revision = (long)rawResult[2];
        var enforcementState = (PolicyEnforcementState)(int)rawResult[3];
        var inFlight = (long)rawResult[4];
        var frozenInFlight = (long)rawResult[5];
        var totalGranted = (long)rawResult[6];
        var available = (long)rawResult[7];

        var occupied = inFlight + frozenInFlight;
        var primaryWait = available == 0 && (limit == 0 || occupied >= limit || isRate == 1)
            ? ResourceScopeKey.MapWaitReason(scopeKind, resourceKind)
            : WaitReason.None;

        return new ResourceSnapshot(
            scopeKind,
            normalizedId,
            resourceKind,
            Limit: limit,
            InFlight: inFlight,
            Available: available,
            Granted: totalGranted,
            Pending: 0,
            Revision: new PolicyRevision(revision),
            EnforcementState: enforcementState,
            PrimaryWaitReason: primaryWait,
            FrozenInFlight: frozenInFlight);
    }

    /// <inheritdoc />
    public async ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        try
        {
            var db = _multiplexer.GetDatabase(_options.Database);
            var val = await db.StringGetAsync(_catalogVerKey).ConfigureAwait(false);
            return val.HasValue && long.TryParse((string)val!, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ver)
                ? ver
                : 0L;
        }
        catch (RedisException)
        {
            return 0L;
        }
    }

    private static void ValidateLuaSafeInteger(long value, string paramName)
    {
        if (value > MaxLuaSafeInteger)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                $"Value {value} exceeds Redis Lua 5.1 exact safe integer ceiling ({MaxLuaSafeInteger}).");
        }
    }

    private static (
        string Prefix,
        RedisKey Nonce,
        RedisKey CatalogVer,
        RedisKey Policies,
        RedisKey Grants,
        RedisKey InheritedFields,
        RedisKey GrantExpiry) BuildKeys(string hashTag)
    {
        var prefix = $"{{crawler:quota:{hashTag.Trim()}}}";
        return (
            prefix,
            $"{prefix}:nonce",
            $"{prefix}:catalog_ver",
            $"{prefix}:policies",
            $"{prefix}:grants",
            $"{prefix}:inh_fields",
            $"{prefix}:grant_exp");
    }

    private string FormatWorkerGrantSetKey(WorkerId workerId, string incarnationStr) =>
        $"{_hashSlotPrefix}:wg:{workerId.Value}:{incarnationStr}";

    private bool TryExtractGrantWorkerSetKey(string rawGrant, out RedisKey workerGrantSetKey)
    {
        workerGrantSetKey = default;
        var parts = rawGrant.Split(FieldSep);
        if (parts.Length < 3 || string.IsNullOrEmpty(parts[1]) || string.IsNullOrEmpty(parts[2]))
        {
            return false;
        }

        workerGrantSetKey = (RedisKey)$"{_hashSlotPrefix}:wg:{parts[1]}:{parts[2]}";
        return true;
    }

    private string FormatWorkerIncarnationsSetKey(WorkerId workerId) =>
        $"{_hashSlotPrefix}:wincs:{workerId.Value}";

    private static string BuildCanonicalScopeVectorRef(ResourceScopeVector scope) =>
        string.Join(
            '|',
            scope.TenantId?.Value ?? string.Empty,
            scope.SolutionId?.Value ?? string.Empty,
            scope.SpiderId?.Value ?? string.Empty,
            scope.RunId?.Value ?? string.Empty,
            scope.SourceId ?? string.Empty,
            scope.Domain ?? string.Empty,
            scope.IpAddress ?? string.Empty,
            scope.WorkerId?.Value ?? string.Empty,
            scope.TaskClass ?? string.Empty);

    private static string FormatPolicyField(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind) =>
        string.Create(CultureInfo.InvariantCulture, $"{(int)scopeKind}{FieldSep}{scopeId}{FieldSep}{(int)resourceKind}");

    private static bool TryParsePolicyField(
        string field,
        out ResourceScopeKind scopeKind,
        out string scopeId,
        out ResourceKind resourceKind)
    {
        scopeKind = default;
        scopeId = string.Empty;
        resourceKind = default;

        var parts = field.Split(FieldSep);
        if (parts.Length != 3 ||
            !int.TryParse(parts[0], NumberStyles.Integer, CultureInfo.InvariantCulture, out var sk) ||
            !int.TryParse(parts[2], NumberStyles.Integer, CultureInfo.InvariantCulture, out var rk))
        {
            return false;
        }

        scopeKind = (ResourceScopeKind)sk;
        scopeId = parts[1];
        resourceKind = (ResourceKind)rk;
        return true;
    }

    private static PolicyState ParsePolicyState(string raw)
    {
        var parts = raw.Split(FieldSep);
        return new PolicyState(
            Limit: long.Parse(parts[0], CultureInfo.InvariantCulture),
            BurstCapacity: long.Parse(parts[1], CultureInfo.InvariantCulture),
            WindowSeconds: int.Parse(parts[2], CultureInfo.InvariantCulture),
            Revision: long.Parse(parts[3], CultureInfo.InvariantCulture),
            EnforcementState: (PolicyEnforcementState)int.Parse(parts[4], CultureInfo.InvariantCulture),
            IsInherited: string.Equals(parts[5], "1", StringComparison.Ordinal),
            InFlight: long.Parse(parts[6], CultureInfo.InvariantCulture),
            FrozenInFlight: long.Parse(parts[7], CultureInfo.InvariantCulture),
            TotalGranted: long.Parse(parts[8], CultureInfo.InvariantCulture),
            Tokens: double.Parse(parts[9], CultureInfo.InvariantCulture));
    }

    private static bool TryParseGrant(string grantId, string raw, long catalogVer, out QuotaGrantRecord record)
    {
        record = null!;
        var parts = raw.Split(FieldSep);
        if (parts.Length < 9)
        {
            return false;
        }

        var rk = (ResourceKind)int.Parse(parts[0], CultureInfo.InvariantCulture);
        var workerId = new WorkerId(parts[1]);
        var incarnation = long.Parse(parts[2], CultureInfo.InvariantCulture);
        var policyRev = new PolicyRevision(long.Parse(parts[3], CultureInfo.InvariantCulture));
        var grantedQty = long.Parse(parts[4], CultureInfo.InvariantCulture);
        var returnedQty = long.Parse(parts[5], CultureInfo.InvariantCulture);
        var grantState = (QuotaGrantState)int.Parse(parts[6], CultureInfo.InvariantCulture);
        var expiresAtMs = long.Parse(parts[7], CultureInfo.InvariantCulture);
        var scopeKeys = new List<ResourceScopeKey>();

        if (!string.IsNullOrEmpty(parts[8]))
        {
            foreach (var item in parts[8].Split(RecordSep, StringSplitOptions.RemoveEmptyEntries))
            {
                var scopeParts = item.Split(AltSep);
                if (scopeParts.Length == 3 &&
                    int.TryParse(scopeParts[0], NumberStyles.Integer, CultureInfo.InvariantCulture, out var sk) &&
                    int.TryParse(scopeParts[2], NumberStyles.Integer, CultureInfo.InvariantCulture, out var srk))
                {
                    scopeKeys.Add(new ResourceScopeKey((ResourceScopeKind)sk, scopeParts[1], (ResourceKind)srk));
                }
            }
        }

        record = new QuotaGrantRecord(
            grantId,
            rk,
            scopeKeys,
            workerId,
            incarnation,
            policyRev,
            grantedQty,
            returnedQty,
            grantState,
            DateTimeOffset.FromUnixTimeMilliseconds(expiresAtMs),
            WaitReason.None,
            [],
            null,
            catalogVer);
        return true;
    }

    private static IReadOnlyList<ResourceScopeKey> ExtractScopeKeys(IReadOnlyList<ResourceScopeTarget> targets)
    {
        var keys = new ResourceScopeKey[targets.Count];
        for (var i = 0; i < targets.Count; i++)
        {
            keys[i] = targets[i].Key;
        }

        return keys;
    }

    private static QuotaGrantRecord[] BuildConservativeDeniedBatch(
        IReadOnlyList<QuotaGrantRequest> requests,
        IReadOnlyList<ResourceScopeTarget>[] expanded)
    {
        var denied = new QuotaGrantRecord[requests.Count];
        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            denied[i] = new QuotaGrantRecord(
                GrantId: req.IdempotencyGrantId ?? string.Empty,
                ResourceKind: req.ResourceKind,
                ScopeKeys: ExtractScopeKeys(expanded[i]),
                WorkerId: req.WorkerId,
                WorkerIncarnation: req.WorkerIncarnation,
                PolicyRevision: PolicyRevision.Zero,
                GrantedQuantity: 0,
                ConsumedOrReturned: 0,
                State: QuotaGrantState.Active,
                ExpiresAtUtc: DateTimeOffset.UtcNow,
                BlockingWaitReason: WaitReason.GrantUnavailable,
                ActiveConstraints: [WaitReason.GrantUnavailable],
                RetryAfterDelay: TimeSpan.FromSeconds(1),
                PolicyCatalogVersion: 0);
        }

        return denied;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsMultiplexer)
        {
            _multiplexer.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsMultiplexer)
        {
            await _multiplexer.DisposeAsync().ConfigureAwait(false);
        }
    }

    private readonly record struct PolicyState(
        long Limit,
        long BurstCapacity,
        int WindowSeconds,
        long Revision,
        PolicyEnforcementState EnforcementState,
        bool IsInherited,
        long InFlight,
        long FrozenInFlight,
        long TotalGranted,
        double Tokens);

    // -------------------------------------------------------------------------
    // Single-Hash-Slot Atomic Lua Scripts (compatible with Redis 7.4 & Garnet)
    // All integer counters formatted via string.format('%.0f', ...) to avoid Lua 5.1 scientific notation!
    // -------------------------------------------------------------------------

    private const string InitOrJoinEpochLua =
        """
        redis.call('SET', KEYS[1], ARGV[1], 'NX')
        redis.call('SET', KEYS[2], '0', 'NX')
        return redis.call('GET', KEYS[1])
        """;

    private const string ReSeedEpochLua =
        """
        redis.call('SET', KEYS[1], ARGV[1])
        redis.call('SET', KEYS[2], '0', 'NX')
        return 1
        """;

    private const string UpdatePolicyLua =
        """
        local sep = string.char(31)
        local curNonce = redis.call('GET', KEYS[1])
        if (not curNonce) or (curNonce ~= ARGV[1]) then
            return {'FAIL_CLOSED_NONCE', 0}
        end

        local function fmtInt(n)
            return string.format('%.0f', n)
        end

        local function split(str, delim)
            local out = {}
            local start = 1
            while true do
                local idx = string.find(str, delim, start, true)
                if not idx then
                    out[#out + 1] = string.sub(str, start)
                    break
                end
                out[#out + 1] = string.sub(str, start, idx - 1)
                start = idx + 1
            end
            return out
        end

        local function startsWith(s, prefix)
            return string.sub(s, 1, #prefix) == prefix
        end

        local function endsWith(s, suffix)
            return suffix == '' or string.sub(s, -#suffix) == suffix
        end

        local t = redis.call('TIME')
        local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

        local field = ARGV[2]
        local newLimit = tonumber(ARGV[3])
        local newBurst = tonumber(ARGV[4])
        local newWin = tonumber(ARGV[5])
        local newRev = tonumber(ARGV[6])
        local isRate = tonumber(ARGV[7])
        local isWildcard = tonumber(ARGV[8])
        local scopePrefix = ARGV[9]
        local scopeSuffix = ARGV[10]

        local inFlight = 0
        local frozen = 0
        local totalGranted = 0
        local tokens = 0
        local lastRefillMs = nowMs
        local enfState = 0

        local existingRaw = redis.call('HGET', KEYS[3], field)
        if existingRaw then
            local p = split(existingRaw, sep)
            local oldLimit = tonumber(p[1])
            local oldBurst = tonumber(p[2])
            local oldWin = tonumber(p[3])
            local oldRev = tonumber(p[4])
            local oldInherited = tonumber(p[6])
            -- Exempt inherited materialized scopes from stale-revision rejection when upgrading to explicit policy (WP07-05)
            if oldInherited == 0 and newRev < oldRev then
                return {'STALE_REVISION', oldRev}
            end
            inFlight = tonumber(p[7])
            frozen = tonumber(p[8])
            totalGranted = tonumber(p[9])
            tokens = tonumber(p[10])
            lastRefillMs = tonumber(p[11])

            if isRate == 1 then
                if oldLimit > 0 and oldWin > 0 then
                    local elapsedSec = math.max(0, (nowMs - lastRefillMs) / 1000.0)
                    local oldCap = oldLimit + oldBurst
                    tokens = math.min(oldCap, tokens + elapsedSec * (oldLimit / oldWin))
                else
                    tokens = 0
                end
                local newCap = (newLimit > 0) and (newLimit + newBurst) or 0
                if tokens > newCap then
                    tokens = newCap
                end
                lastRefillMs = math.max(lastRefillMs, nowMs)
            end
        else
            if isRate == 1 and newLimit > 0 then
                tokens = newLimit + newBurst
            end
        end

        if isRate == 0 and (inFlight + frozen) > newLimit then
            enfState = 1
        else
            enfState = 0
        end

        local encoded = table.concat({
            fmtInt(newLimit), fmtInt(newBurst), fmtInt(newWin), fmtInt(newRev),
            fmtInt(enfState), '0', fmtInt(inFlight), fmtInt(frozen),
            fmtInt(totalGranted), string.format('%.6f', tokens), fmtInt(lastRefillMs)
        }, sep)

        redis.call('HSET', KEYS[3], field, encoded)
        if isWildcard == 0 then
            redis.call('SREM', KEYS[4], field)
        else
            -- Propagate wildcard '*' update atomically to active inherited concrete scopes and prune idle ones (WP07-05)!
            local inheritedMembers = redis.call('SMEMBERS', KEYS[4])
            for i = 1, #inheritedMembers do
                local cf = inheritedMembers[i]
                if startsWith(cf, scopePrefix) and endsWith(cf, scopeSuffix) then
                    local cRaw = redis.call('HGET', KEYS[3], cf)
                    if not cRaw then
                        redis.call('SREM', KEYS[4], cf)
                    else
                        local cp = split(cRaw, sep)
                        if tonumber(cp[6]) == 1 then
                            local cInFlight = tonumber(cp[7])
                            local cFrozen = tonumber(cp[8])
                            if isRate == 0 and (cInFlight + cFrozen) == 0 then
                                redis.call('HDEL', KEYS[3], cf)
                                redis.call('SREM', KEYS[4], cf)
                            else
                                local cOldLimit = tonumber(cp[1])
                                local cOldBurst = tonumber(cp[2])
                                local cOldWin = tonumber(cp[3])
                                local cTokens = tonumber(cp[10])
                                local cLastRefill = tonumber(cp[11])
                                local pruneIdleRate = false
                                if isRate == 1 then
                                    if cOldLimit > 0 and cOldWin > 0 then
                                        local elapsedSec = math.max(0, (nowMs - cLastRefill) / 1000.0)
                                        cTokens = math.min(cOldLimit + cOldBurst, cTokens + elapsedSec * (cOldLimit / cOldWin))
                                    else
                                        cTokens = 0
                                    end
                                    local cNewCap = (newLimit > 0) and (newLimit + newBurst) or 0
                                    if cTokens + 1e-9 >= cNewCap then
                                        pruneIdleRate = true
                                    end
                                    cLastRefill = math.max(cLastRefill, nowMs)
                                end
                                if pruneIdleRate then
                                    -- Prune idle inherited rate scopes already at or above new full capacity (WP07-R2-03)!
                                    redis.call('HDEL', KEYS[3], cf)
                                    redis.call('SREM', KEYS[4], cf)
                                else
                                    local cEnf = (isRate == 0 and (cInFlight + cFrozen) > newLimit) and 1 or 0
                                    local cEncoded = table.concat({
                                        fmtInt(newLimit), fmtInt(newBurst), fmtInt(newWin), fmtInt(newRev),
                                        fmtInt(cEnf), '1', fmtInt(cInFlight), fmtInt(cFrozen),
                                        cp[9], string.format('%.6f', cTokens), fmtInt(cLastRefill)
                                    }, sep)
                                    redis.call('HSET', KEYS[3], cf, cEncoded)
                                end
                            end
                        else
                            redis.call('SREM', KEYS[4], cf)
                        end
                    end
                end
            end
        end

        redis.call('INCR', KEYS[2])
        return {'OK', enfState}
        """;

    private const string AcquireBatchLua =
        """
        local sep = string.char(31)
        local recSep = string.char(30)
        local subSep = string.char(29)
        local altSep = string.char(28)

        local curNonce = redis.call('GET', KEYS[1])
        if (not curNonce) or (curNonce ~= ARGV[1]) then
            return {'FAIL_CLOSED_NONCE'}
        end

        local function fmtInt(n)
            return string.format('%.0f', n)
        end

        local function split(str, delim)
            local out = {}
            local start = 1
            while true do
                local idx = string.find(str, delim, start, true)
                if not idx then
                    out[#out + 1] = string.sub(str, start)
                    break
                end
                out[#out + 1] = string.sub(str, start, idx - 1)
                start = idx + 1
            end
            return out
        end

        local t = redis.call('TIME')
        local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

        -- Opportunistic bounded pruning of expired terminal/idempotent grant records (WP07-07)
        local expiredGrants = redis.call('ZRANGEBYSCORE', KEYS[6], '-inf', nowMs, 'LIMIT', 0, 64)
        for i = 1, #expiredGrants do
            redis.call('HDEL', KEYS[4], expiredGrants[i])
            redis.call('ZREM', KEYS[6], expiredGrants[i])
        end

        local catalogVer = tonumber(redis.call('GET', KEYS[2]) or '0')
        local reqCount = tonumber(ARGV[2])

        local polCache = {}
        local function loadPolicy(field, wildcardField, isRate)
            if polCache[field] ~= nil then
                return polCache[field]
            end
            local raw = redis.call('HGET', KEYS[3], field)
            local newlyInherited = false
            if (not raw) and wildcardField ~= '' then
                raw = redis.call('HGET', KEYS[3], wildcardField)
                if raw then
                    newlyInherited = true
                end
            end
            if not raw then
                polCache[field] = false
                return false
            end
            local p = split(raw, sep)
            local pol = {
                limit = tonumber(p[1]),
                burst = tonumber(p[2]),
                win = tonumber(p[3]),
                rev = tonumber(p[4]),
                enf = newlyInherited and 0 or tonumber(p[5]),
                inherited = newlyInherited and 1 or tonumber(p[6]),
                inFlight = newlyInherited and 0 or tonumber(p[7]),
                frozen = newlyInherited and 0 or tonumber(p[8]),
                totalGranted = newlyInherited and 0 or tonumber(p[9]),
                tokens = tonumber(p[10]),
                lastRefillMs = newlyInherited and nowMs or tonumber(p[11]),
                dirty = newlyInherited,
                newlyInherited = newlyInherited
            }
            if newlyInherited then
                pol.tokens = (isRate == 1 and pol.limit > 0) and (pol.limit + pol.burst) or 0
            elseif isRate == 1 then
                if pol.limit > 0 and pol.win > 0 then
                    local elapsedSec = math.max(0, (nowMs - pol.lastRefillMs) / 1000.0)
                    local cap = pol.limit + pol.burst
                    pol.tokens = math.min(cap, pol.tokens + elapsedSec * (pol.limit / pol.win))
                else
                    pol.tokens = 0
                end
                pol.lastRefillMs = math.max(pol.lastRefillMs, nowMs)
            end
            polCache[field] = pol
            return pol
        end

        local parsedReqs = {}
        local argIdx = 3
        for i = 1, reqCount do
            local r = {
                grantId = ARGV[argIdx],
                hasExplicitIdem = tonumber(ARGV[argIdx + 1]),
                rk = tonumber(ARGV[argIdx + 2]),
                isRate = tonumber(ARGV[argIdx + 3]),
                workerId = ARGV[argIdx + 4],
                incarnationStr = ARGV[argIdx + 5],
                qty = tonumber(ARGV[argIdx + 6]),
                leaseMs = tonumber(ARGV[argIdx + 7]),
                wgKeyIdx = tonumber(ARGV[argIdx + 8]),
                wincsKeyIdx = tonumber(ARGV[argIdx + 9]),
                scopeVectorRef = ARGV[argIdx + 10],
                scopeSpecs = {},
                existing = nil
            }
            local specStr = ARGV[argIdx + 11]
            argIdx = argIdx + 12

            if r.hasExplicitIdem == 1 or r.isRate == 0 then
                local existingGrantRaw = redis.call('HGET', KEYS[4], r.grantId)
                if existingGrantRaw then
                    local eg = split(existingGrantRaw, sep)
                    -- Strictly validate idempotency tuple (rk, workerId, incarnationStr, qty, scopeVectorRef; WP07-05)
                    if tonumber(eg[1]) ~= r.rk or
                       eg[2] ~= r.workerId or
                       eg[3] ~= r.incarnationStr or
                       tonumber(eg[5]) ~= r.qty or
                       (eg[10] or '') ~= r.scopeVectorRef then
                        return {'IDEMPOTENCY_CONFLICT', r.grantId}
                    end
                    r.existing = eg
                end
            end

            if not r.existing then
                local entries = split(specStr, recSep)
                for j = 1, #entries do
                    local sp = split(entries[j], subSep)
                    r.scopeSpecs[#r.scopeSpecs + 1] = {
                        field = sp[1],
                        wildcard = sp[2],
                        waitReason = tonumber(sp[3])
                    }
                end
            end
            parsedReqs[i] = r
        end

        -- Phase 1: Validate all non-replay requests against cumulative batch consumption
        local concDelta = {}
        local rateDelta = {}
        for i = 1, reqCount do
            local r = parsedReqs[i]
            if not r.existing then
                for j = 1, #r.scopeSpecs do
                    local sp = r.scopeSpecs[j]
                    local pol = loadPolicy(sp.field, sp.wildcard, r.isRate)
                    if pol then
                        if r.isRate == 1 then
                            local used = rateDelta[sp.field] or 0
                            if pol.limit == 0 then
                                return {'DENIED', catalogVer, sp.waitReason, 1000}
                            end
                            local avail = pol.tokens - used
                            if avail + 1e-9 < r.qty then
                                local deficit = r.qty - avail
                                local ratePerSec = pol.limit / math.max(1, pol.win)
                                local waitMs = math.max(1, math.ceil((deficit / ratePerSec) * 1000.0))
                                return {'DENIED', catalogVer, sp.waitReason, waitMs}
                            end
                            rateDelta[sp.field] = used + r.qty
                        else
                            local used = concDelta[sp.field] or 0
                            local occupied = pol.inFlight + pol.frozen + used
                            if pol.limit == 0 or (occupied + r.qty) > pol.limit then
                                return {'DENIED', catalogVer, sp.waitReason, 50}
                            end
                            concDelta[sp.field] = used + r.qty
                        end
                    end
                end
            end
        end

        -- Phase 2: Commit all deductions & grants atomically
        local out = {'OK', catalogVer}
        for i = 1, reqCount do
            local r = parsedReqs[i]
            if r.existing then
                local eg = r.existing
                out[#out + 1] = r.grantId
                out[#out + 1] = tonumber(eg[4])
                out[#out + 1] = tonumber(eg[5])
                out[#out + 1] = tonumber(eg[6])
                out[#out + 1] = tonumber(eg[7])
                out[#out + 1] = tonumber(eg[8])
            else
                local maxRev = 0
                local appliedScopes = {}
                for j = 1, #r.scopeSpecs do
                    local sp = r.scopeSpecs[j]
                    local pol = polCache[sp.field]
                    if pol then
                        if pol.rev > maxRev then
                            maxRev = pol.rev
                        end
                        if r.isRate == 1 then
                            pol.tokens = math.max(0, pol.tokens - r.qty)
                            pol.totalGranted = pol.totalGranted + r.qty
                        else
                            pol.inFlight = pol.inFlight + r.qty
                            pol.totalGranted = pol.totalGranted + r.qty
                        end
                        pol.dirty = true
                        appliedScopes[#appliedScopes + 1] = string.gsub(sp.field, sep, altSep)
                    end
                end

                local expiresAtMs = nowMs + r.leaseMs
                local grantState = 0
                local returnedQty = (r.isRate == 1) and r.qty or 0

                -- Persist concurrency grants (tracked in wg set) and ONLY explicit-idempotency rate grants (with ZSET TTL; WP07-07)!
                if r.isRate == 0 then
                    local encodedGrant = table.concat({
                        fmtInt(r.rk), r.workerId, r.incarnationStr, fmtInt(maxRev),
                        fmtInt(r.qty), fmtInt(returnedQty), fmtInt(grantState), fmtInt(expiresAtMs),
                        table.concat(appliedScopes, recSep), r.scopeVectorRef
                    }, sep)
                    redis.call('HSET', KEYS[4], r.grantId, encodedGrant)
                    redis.call('SADD', KEYS[r.wgKeyIdx], r.grantId)
                    redis.call('SADD', KEYS[r.wincsKeyIdx], r.incarnationStr)
                elseif r.hasExplicitIdem == 1 then
                    local encodedGrant = table.concat({
                        fmtInt(r.rk), r.workerId, r.incarnationStr, fmtInt(maxRev),
                        fmtInt(r.qty), fmtInt(returnedQty), fmtInt(grantState), fmtInt(expiresAtMs),
                        table.concat(appliedScopes, recSep), r.scopeVectorRef
                    }, sep)
                    redis.call('HSET', KEYS[4], r.grantId, encodedGrant)
                    redis.call('ZADD', KEYS[6], nowMs + math.max(r.leaseMs, 60000), r.grantId)
                end

                out[#out + 1] = r.grantId
                out[#out + 1] = maxRev
                out[#out + 1] = r.qty
                out[#out + 1] = returnedQty
                out[#out + 1] = grantState
                out[#out + 1] = expiresAtMs
            end
        end

        for field, pol in pairs(polCache) do
            if pol and pol.dirty then
                local encoded = table.concat({
                    fmtInt(pol.limit), fmtInt(pol.burst), fmtInt(pol.win), fmtInt(pol.rev),
                    fmtInt(pol.enf), fmtInt(pol.inherited), fmtInt(pol.inFlight), fmtInt(pol.frozen),
                    fmtInt(pol.totalGranted), string.format('%.6f', pol.tokens), fmtInt(pol.lastRefillMs)
                }, sep)
                redis.call('HSET', KEYS[3], field, encoded)
                if pol.inherited == 1 then
                    redis.call('SADD', KEYS[5], field)
                end
            end
        end

        return out
        """;

    private const string ReleaseGrantLua =
        """
        local sep = string.char(31)
        local recSep = string.char(30)
        local altSep = string.char(28)

        local curNonce = redis.call('GET', KEYS[1])
        if (not curNonce) or (curNonce ~= ARGV[1]) then
            return -1
        end

        local function fmtInt(n)
            return string.format('%.0f', n)
        end

        local function split(str, delim)
            local out = {}
            local start = 1
            while true do
                local idx = string.find(str, delim, start, true)
                if not idx then
                    out[#out + 1] = string.sub(str, start)
                    break
                end
                out[#out + 1] = string.sub(str, start, idx - 1)
                start = idx + 1
            end
            return out
        end

        local t = redis.call('TIME')
        local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

        local grantId = ARGV[2]
        local reqRelease = tonumber(ARGV[3])

        local grantRaw = redis.call('HGET', KEYS[3], grantId)
        if not grantRaw then
            return 0
        end

        local g = split(grantRaw, sep)
        local rk = tonumber(g[1])
        if rk == 1 or rk == 7 then
            return 0
        end

        local state = tonumber(g[7])
        if state ~= 0 then
            return 0
        end

        local grantedQty = tonumber(g[5])
        local returnedQty = tonumber(g[6])
        local remaining = grantedQty - returnedQty
        local toRelease = math.min(reqRelease, remaining)
        if toRelease <= 0 then
            return 0
        end

        returnedQty = returnedQty + toRelease
        if returnedQty >= grantedQty then
            state = 1
        end

        if g[9] and g[9] ~= '' then
            local scopes = split(g[9], recSep)
            for i = 1, #scopes do
                local field = string.gsub(scopes[i], altSep, sep)
                local pRaw = redis.call('HGET', KEYS[2], field)
                if pRaw then
                    local p = split(pRaw, sep)
                    local limit = tonumber(p[1])
                    local enf = tonumber(p[5])
                    local inherited = tonumber(p[6])
                    local inFlight = math.max(0, tonumber(p[7]) - toRelease)
                    local frozen = tonumber(p[8])
                    if inherited == 1 and inFlight == 0 and frozen == 0 then
                        -- Prune idle inherited concurrency scope (WP07-05)
                        redis.call('HDEL', KEYS[2], field)
                        redis.call('SREM', KEYS[4], field)
                    else
                        if enf == 1 and (inFlight + frozen) <= limit then
                            enf = 2
                        end
                        p[5] = fmtInt(enf)
                        p[7] = fmtInt(inFlight)
                        redis.call('HSET', KEYS[2], field, table.concat(p, sep))
                    end
                end
            end
        end

        g[6] = fmtInt(returnedQty)
        g[7] = fmtInt(state)
        redis.call('HSET', KEYS[3], grantId, table.concat(g, sep))

        if state == 1 then
            redis.call('SREM', KEYS[6], grantId)
            redis.call('ZADD', KEYS[5], nowMs + 60000, grantId)
        end

        return toRelease
        """;

    private const string FreezeWorkerGrantsLua =
        """
        local sep = string.char(31)
        local recSep = string.char(30)
        local altSep = string.char(28)

        local curNonce = redis.call('GET', KEYS[1])
        if (not curNonce) or (curNonce ~= ARGV[1]) then
            return 0
        end

        local function fmtInt(n)
            return string.format('%.0f', n)
        end

        local function split(str, delim)
            local out = {}
            local start = 1
            while true do
                local idx = string.find(str, delim, start, true)
                if not idx then
                    out[#out + 1] = string.sub(str, start)
                    break
                end
                out[#out + 1] = string.sub(str, start, idx - 1)
                start = idx + 1
            end
            return out
        end

        local members = redis.call('SMEMBERS', KEYS[4])
        local frozenCount = 0
        for m = 1, #members do
            local grantId = members[m]
            local grantRaw = redis.call('HGET', KEYS[3], grantId)
            if grantRaw then
                local g = split(grantRaw, sep)
                local rk = tonumber(g[1])
                local state = tonumber(g[7])
                local remaining = tonumber(g[5]) - tonumber(g[6])
                if rk ~= 1 and rk ~= 7 and state == 0 and remaining > 0 then
                    if g[9] and g[9] ~= '' then
                        local scopes = split(g[9], recSep)
                        for i = 1, #scopes do
                            local field = string.gsub(scopes[i], altSep, sep)
                            local pRaw = redis.call('HGET', KEYS[2], field)
                            if pRaw then
                                local p = split(pRaw, sep)
                                local inFlight = math.max(0, tonumber(p[7]) - remaining)
                                local frozen = tonumber(p[8]) + remaining
                                p[7] = fmtInt(inFlight)
                                p[8] = fmtInt(frozen)
                                redis.call('HSET', KEYS[2], field, table.concat(p, sep))
                            end
                        end
                    end
                    g[7] = '2'
                    redis.call('HSET', KEYS[3], grantId, table.concat(g, sep))
                    frozenCount = frozenCount + 1
                end
            end
        end

        return frozenCount
        """;

    private const string ConfirmGrantStoppedLua =
        """
        local sep = string.char(31)
        local recSep = string.char(30)
        local altSep = string.char(28)

        local curNonce = redis.call('GET', KEYS[1])
        if (not curNonce) or (curNonce ~= ARGV[1]) then
            return 0
        end

        local function fmtInt(n)
            return string.format('%.0f', n)
        end

        local function split(str, delim)
            local out = {}
            local start = 1
            while true do
                local idx = string.find(str, delim, start, true)
                if not idx then
                    out[#out + 1] = string.sub(str, start)
                    break
                end
                out[#out + 1] = string.sub(str, start, idx - 1)
                start = idx + 1
            end
            return out
        end

        local t = redis.call('TIME')
        local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

        local grantId = ARGV[2]
        local grantRaw = redis.call('HGET', KEYS[3], grantId)
        if not grantRaw then
            return 0
        end

        local g = split(grantRaw, sep)
        local state = tonumber(g[7])
        if state ~= 2 then
            return 0
        end

        local remaining = tonumber(g[5]) - tonumber(g[6])
        if remaining > 0 and g[9] and g[9] ~= '' then
            local scopes = split(g[9], recSep)
            for i = 1, #scopes do
                local field = string.gsub(scopes[i], altSep, sep)
                local pRaw = redis.call('HGET', KEYS[2], field)
                if pRaw then
                    local p = split(pRaw, sep)
                    local limit = tonumber(p[1])
                    local enf = tonumber(p[5])
                    local inherited = tonumber(p[6])
                    local inFlight = tonumber(p[7])
                    local frozen = math.max(0, tonumber(p[8]) - remaining)
                    if inherited == 1 and inFlight == 0 and frozen == 0 then
                        -- Prune idle inherited concurrency scope (WP07-05)
                        redis.call('HDEL', KEYS[2], field)
                        redis.call('SREM', KEYS[4], field)
                    else
                        if enf == 1 and (inFlight + frozen) <= limit then
                            enf = 2
                        end
                        p[5] = fmtInt(enf)
                        p[8] = fmtInt(frozen)
                        redis.call('HSET', KEYS[2], field, table.concat(p, sep))
                    end
                end
            end
        end

        g[6] = g[5]
        g[7] = '3'
        redis.call('HSET', KEYS[3], grantId, table.concat(g, sep))

        redis.call('SREM', KEYS[6], grantId)
        redis.call('ZADD', KEYS[5], nowMs + 60000, grantId)
        return 1
        """;

    private const string GetScopeSnapshotLua =
        """
        local sep = string.char(31)
        local function split(str, delim)
            local out = {}
            local start = 1
            while true do
                local idx = string.find(str, delim, start, true)
                if not idx then
                    out[#out + 1] = string.sub(str, start)
                    break
                end
                out[#out + 1] = string.sub(str, start, idx - 1)
                start = idx + 1
            end
            return out
        end

        local field = ARGV[1]
        local wildcardField = ARGV[2]
        local isRate = tonumber(ARGV[3])

        local raw = redis.call('HGET', KEYS[1], field)
        local fromWildcard = false
        if (not raw) and wildcardField ~= '' then
            raw = redis.call('HGET', KEYS[1], wildcardField)
            if raw then
                fromWildcard = true
            end
        end

        if not raw then
            return {'UNCONFIGURED'}
        end

        local p = split(raw, sep)
        local limit = tonumber(p[1])
        local burst = tonumber(p[2])
        local win = tonumber(p[3])
        local rev = tonumber(p[4])
        local enf = fromWildcard and 0 or tonumber(p[5])
        local inFlight = fromWildcard and 0 or tonumber(p[7])
        local frozen = fromWildcard and 0 or tonumber(p[8])
        local totalGranted = fromWildcard and 0 or tonumber(p[9])

        local available = 0
        if isRate == 1 then
            if fromWildcard then
                available = (limit > 0) and (limit + burst) or 0
            elseif limit > 0 and win > 0 then
                local t = redis.call('TIME')
                local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
                local tokens = tonumber(p[10])
                local lastRefillMs = tonumber(p[11])
                local elapsedSec = math.max(0, (nowMs - lastRefillMs) / 1000.0)
                local liveTokens = math.min(limit + burst, tokens + elapsedSec * (limit / win))
                available = math.max(0, math.floor(liveTokens))
            else
                available = 0
            end
        else
            available = math.max(0, limit - (inFlight + frozen))
        end

        return {'OK', limit, rev, enf, inFlight, frozen, totalGranted, available}
        """;
}
