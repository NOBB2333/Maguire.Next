using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="IQuotaGrantAuthority"/> enforcing deadlock-free
/// canonical multi-scope locking (<c>ORDER BY scope_kind ASC, scope_id COLLATE "C" ASC, resource_kind ASC FOR UPDATE</c>),
/// PostgreSQL <c>clock_timestamp()</c> rate-token refill without burst resets or NTP backward drift,
/// wildcard (<c>"*"</c>) inheritance with dynamic propagation and multi-tenant isolation,
/// concurrency-safe policy/idempotency writes, idempotent concurrency release, worker-crash capacity freezing,
/// and explicit stop confirmation (Design 08 §4.1–§4.3, TECHNICAL-SPEC.md §12.3.4).
/// </summary>
public sealed class PostgresQuotaGrantAuthority : IQuotaGrantAuthority, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>
    /// Initializes a standalone <see cref="PostgresQuotaGrantAuthority"/> owning its connection pool.
    /// </summary>
    public PostgresQuotaGrantAuthority(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresQuotaGrantAuthority(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Runs advisory-lock guarded PostgreSQL V001+V002 schema migrations using this authority's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(
        QuotaGrantRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var results = await TryAcquireBatchGrantsAsync([request], ct).ConfigureAwait(false);
        return results[0];
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(
        IReadOnlyList<QuotaGrantRequest> requests,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
        {
            return Array.AsReadOnly(Array.Empty<QuotaGrantRecord>());
        }

        // Validate non-null entries and reject duplicate non-null IdempotencyGrantId values within the same batch (WP03-02).
        var batchIdemIds = new HashSet<string>(StringComparer.Ordinal);
        var sortedIdemIds = new List<string>();
        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            ArgumentNullException.ThrowIfNull(req);
            if (!string.IsNullOrEmpty(req.IdempotencyGrantId))
            {
                if (!batchIdemIds.Add(req.IdempotencyGrantId))
                {
                    throw new ArgumentException(
                        $"Duplicate IdempotencyGrantId '{req.IdempotencyGrantId}' within the same TryAcquireBatchGrantsAsync call.",
                        nameof(requests));
                }

                sortedIdemIds.Add(req.IdempotencyGrantId);
            }
        }

        sortedIdemIds.Sort(StringComparer.Ordinal);

        // Pre-expand all requests in pure memory BEFORE opening the DB transaction so all lock/read/materialize
        // steps execute in ONE single pipelined NpgsqlBatch round-trip (eliminating 5 sequential TCP round-trips!).
        var expandedPerRequest = new IReadOnlyList<ResourceScopeTarget>[requests.Count];
        var canonicalVectorsPerRequest = new string[requests.Count];
        var allDemandKeySet = new HashSet<ResourceScopeKey>();
        var allWildcardEligibleSet = new HashSet<ResourceScopeKey>();

        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            canonicalVectorsPerRequest[i] = BuildCanonicalScopeVectorRef(req.ScopeVector);
            var targets = ResourceScopeKey.ExpandTargets(req.ScopeVector, req.ResourceKind);
            expandedPerRequest[i] = targets;
            for (var k = 0; k < targets.Count; k++)
            {
                var target = targets[k];
                allDemandKeySet.Add(target.Key);
                if (target.AllowWildcardDefault &&
                    target.Key.ScopeKind != ResourceScopeKind.Global &&
                    !string.Equals(target.Key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal))
                {
                    allWildcardEligibleSet.Add(target.Key);
                }
            }
        }

        var sortedAllDemandKeys = new List<ResourceScopeKey>(allDemandKeySet);
        sortedAllDemandKeys.Sort();

        var sortedWildcardKeys = new List<ResourceScopeKey>(allWildcardEligibleSet);
        sortedWildcardKeys.Sort();

        // Extract sorted distinct (scope_kind, resource_kind) pairs for Level 0b shared wildcard advisory locks (WP03-R2-01a).
        List<(short ScopeKind, short ResourceKind)>? sortedWildcardLockPairs = null;
        if (sortedWildcardKeys.Count > 0)
        {
            var pairSet = new HashSet<(short, short)>();
            for (var i = 0; i < sortedWildcardKeys.Count; i++)
            {
                pairSet.Add(((short)sortedWildcardKeys[i].ScopeKind, (short)sortedWildcardKeys[i].ResourceKind));
            }

            sortedWildcardLockPairs = [.. pairSet];
            sortedWildcardLockPairs.Sort(static (a, b) =>
            {
                var cmp = a.ScopeKind.CompareTo(b.ScopeKind);
                return cmp != 0 ? cmp : a.ResourceKind.CompareTo(b.ResourceKind);
            });
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Single pipelined NpgsqlBatch enforcing strict deadlock-free canonical lock hierarchy (WP03-07, WP03-R2-01a):
            //   Level 0a: pg_advisory_xact_lock(sorted grant_ids) [exclusive]
            //   Level 0b: pg_advisory_xact_lock_shared(sorted wildcard (sk, rk) pairs) [shared vs UpdatePolicyAsync("*") exclusive]
            //   Level 1:  SELECT cluster.quota_grant ORDER BY grant_id COLLATE "C" ASC FOR UPDATE
            //   Meta:     SELECT clock_timestamp(), catalog_version
            //   Wildcard: INSERT ... SELECT FROM '*' template ON CONFLICT DO NOTHING (rolled back if denied/replay)
            //   Level 2:  SELECT cluster.resource_policy ORDER BY scope_kind, scope_id COLLATE "C", resource_kind FOR UPDATE
            var existingByGrantId = new Dictionary<string, GrantRow>(StringComparer.Ordinal);
            var lockedPolicies = new Dictionary<ResourceScopeKey, PolicyRow>();
            DateTimeOffset dbNowUtc;
            long catalogVersion;

            await using (var preBatch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds })
            {
                var hasIdemIds = sortedIdemIds.Count > 0;
                var hasWildcards = sortedWildcardLockPairs is { Count: > 0 };
                string[]? gidArray = hasIdemIds ? sortedIdemIds.ToArray() : null;

                if (hasIdemIds)
                {
                    var advCmd = new NpgsqlBatchCommand(
                        "SELECT pg_advisory_xact_lock(hashtextextended('crawler:grant:' || g.gid, 0)) FROM unnest(@gids) WITH ORDINALITY AS g(gid, ord) ORDER BY g.ord;");
                    advCmd.Parameters.Add(new NpgsqlParameter("@gids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = gidArray! });
                    preBatch.BatchCommands.Add(advCmd);
                }

                if (hasWildcards)
                {
                    var wlockSk = new short[sortedWildcardLockPairs!.Count];
                    var wlockRk = new short[sortedWildcardLockPairs.Count];
                    for (var i = 0; i < sortedWildcardLockPairs.Count; i++)
                    {
                        wlockSk[i] = sortedWildcardLockPairs[i].ScopeKind;
                        wlockRk[i] = sortedWildcardLockPairs[i].ResourceKind;
                    }

                    var wlockCmd = new NpgsqlBatchCommand(
                        "SELECT pg_advisory_xact_lock_shared(hashtextextended('crawler:policy:wildcard:' || k.sk || ':' || k.rk, 0)) FROM unnest(@wlockSk, @wlockRk) WITH ORDINALITY AS k(sk, rk, ord) ORDER BY k.ord;");
                    wlockCmd.Parameters.Add(new NpgsqlParameter("@wlockSk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = wlockSk });
                    wlockCmd.Parameters.Add(new NpgsqlParameter("@wlockRk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = wlockRk });
                    preBatch.BatchCommands.Add(wlockCmd);
                }

                if (hasIdemIds)
                {
                    var existingCmd = new NpgsqlBatchCommand(
                        """
                        SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                               granted_qty, returned_qty, state, expires_at, scope_keys_json::text
                        FROM cluster.quota_grant
                        WHERE grant_id = ANY(@gids)
                        ORDER BY grant_id COLLATE "C" ASC
                        FOR UPDATE;
                        """);
                    existingCmd.Parameters.Add(new NpgsqlParameter("@gids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = gidArray! });
                    preBatch.BatchCommands.Add(existingCmd);
                }

                var metaCmd = new NpgsqlBatchCommand(
                    "SELECT clock_timestamp(), COALESCE((SELECT catalog_version FROM cluster.resource_policy_meta WHERE meta_key = 1), 0);");
                preBatch.BatchCommands.Add(metaCmd);

                if (hasWildcards)
                {
                    var wsk = new short[sortedWildcardKeys.Count];
                    var wsid = new string[sortedWildcardKeys.Count];
                    var wrk = new short[sortedWildcardKeys.Count];
                    var wrate = new bool[sortedWildcardKeys.Count];
                    for (var i = 0; i < sortedWildcardKeys.Count; i++)
                    {
                        wsk[i] = (short)sortedWildcardKeys[i].ScopeKind;
                        wsid[i] = sortedWildcardKeys[i].ScopeId;
                        wrk[i] = (short)sortedWildcardKeys[i].ResourceKind;
                        wrate[i] = ResourceScopeKey.IsRateResource(sortedWildcardKeys[i].ResourceKind);
                    }

                    var matCmd = new NpgsqlBatchCommand(
                        """
                        INSERT INTO cluster.resource_policy (
                            scope_kind, scope_id, resource_kind,
                            limit_value, burst_capacity, window_seconds,
                            revision, enforcement_state, is_inherited_default,
                            in_flight, frozen_in_flight, total_granted,
                            tokens, last_refill_at, updated_at
                        )
                        SELECT
                            t.scope_kind, t.scope_id, t.resource_kind,
                            tpl.limit_value, tpl.burst_capacity, tpl.window_seconds,
                            tpl.revision, 0, TRUE,
                            0, 0, 0,
                            CASE WHEN t.is_rate AND tpl.limit_value > 0
                                 THEN tpl.limit_value::double precision + tpl.burst_capacity::double precision
                                 ELSE 0.0 END,
                            clock_timestamp(), clock_timestamp()
                        FROM unnest(@wsk, @wsid, @wrk, @wrate) AS t(scope_kind, scope_id, resource_kind, is_rate)
                        JOIN cluster.resource_policy tpl
                          ON tpl.scope_kind = t.scope_kind
                         AND tpl.scope_id = '*'
                         AND tpl.resource_kind = t.resource_kind
                        ON CONFLICT (scope_kind, scope_id, resource_kind) DO NOTHING;
                        """);
                    matCmd.Parameters.Add(new NpgsqlParameter("@wsk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = wsk });
                    matCmd.Parameters.Add(new NpgsqlParameter("@wsid", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = wsid });
                    matCmd.Parameters.Add(new NpgsqlParameter("@wrk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = wrk });
                    matCmd.Parameters.Add(new NpgsqlParameter("@wrate", NpgsqlDbType.Array | NpgsqlDbType.Boolean) { Value = wrate });
                    preBatch.BatchCommands.Add(matCmd);
                }

                var sk = new short[sortedAllDemandKeys.Count];
                var sid = new string[sortedAllDemandKeys.Count];
                var rk = new short[sortedAllDemandKeys.Count];
                for (var i = 0; i < sortedAllDemandKeys.Count; i++)
                {
                    sk[i] = (short)sortedAllDemandKeys[i].ScopeKind;
                    sid[i] = sortedAllDemandKeys[i].ScopeId;
                    rk[i] = (short)sortedAllDemandKeys[i].ResourceKind;
                }

                var lockPoliciesCmd = new NpgsqlBatchCommand(
                    """
                    SELECT clock_timestamp(), p.scope_kind, p.scope_id, p.resource_kind,
                           p.limit_value, p.burst_capacity, p.window_seconds, p.revision,
                           p.enforcement_state, p.is_inherited_default, p.in_flight, p.frozen_in_flight,
                           p.total_granted, p.tokens, p.last_refill_at
                    FROM cluster.resource_policy p
                    JOIN unnest(@sk, @sid, @rk) AS k(scope_kind, scope_id, resource_kind)
                      ON p.scope_kind = k.scope_kind
                     AND p.scope_id = k.scope_id
                     AND p.resource_kind = k.resource_kind
                    ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC, p.resource_kind ASC
                    FOR UPDATE;
                    """);
                lockPoliciesCmd.Parameters.Add(new NpgsqlParameter("@sk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = sk });
                lockPoliciesCmd.Parameters.Add(new NpgsqlParameter("@sid", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = sid });
                lockPoliciesCmd.Parameters.Add(new NpgsqlParameter("@rk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = rk });
                preBatch.BatchCommands.Add(lockPoliciesCmd);

                await using var reader = await preBatch.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (hasIdemIds)
                {
                    // Result: Level 0a grant advisory locks (discard).
                    await reader.NextResultAsync(ct).ConfigureAwait(false);
                }

                if (hasWildcards)
                {
                    // Result: Level 0b shared wildcard advisory locks (discard).
                    await reader.NextResultAsync(ct).ConfigureAwait(false);
                }

                if (hasIdemIds)
                {
                    // Result: Level 1 existing grants.
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        var row = ReadGrantRow(reader);
                        existingByGrantId[row.GrantId] = row;
                    }

                    await reader.NextResultAsync(ct).ConfigureAwait(false);
                }

                // Meta result: clock_timestamp(), catalog_version.
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    dbNowUtc = reader.GetFieldValue<DateTimeOffset>(0);
                    catalogVersion = reader.GetInt64(1);
                }
                else
                {
                    dbNowUtc = DateTimeOffset.UtcNow;
                    catalogVersion = 0L;
                }

                // Advance past INSERT DML (if any) to the Level 2 policy lock result set.
                await reader.NextResultAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    dbNowUtc = reader.GetFieldValue<DateTimeOffset>(0);
                    var row = ReadPolicyRow(reader, offset: 1);
                    lockedPolicies[row.Key] = row;
                }
            }

            var results = new QuotaGrantRecord[requests.Count];
            var pendingIndices = new List<int>(requests.Count);
            var demandByKey = new Dictionary<ResourceScopeKey, long>();

            for (var i = 0; i < requests.Count; i++)
            {
                var req = requests[i];
                var canonicalVec = canonicalVectorsPerRequest[i];

                if (!string.IsNullOrEmpty(req.IdempotencyGrantId) &&
                    existingByGrantId.TryGetValue(req.IdempotencyGrantId, out var existing))
                {
                    ValidateIdempotentReplayMatch(existing, req, canonicalVec);
                    results[i] = existing.ToRecord() with { PolicyCatalogVersion = catalogVersion };
                    continue;
                }

                pendingIndices.Add(i);
                var targets = expandedPerRequest[i];
                for (var k = 0; k < targets.Count; k++)
                {
                    var key = targets[k].Key;
                    demandByKey[key] = demandByKey.TryGetValue(key, out var cur)
                        ? checked(cur + req.RequestedQuantity)
                        : req.RequestedQuantity;
                }
            }

            if (pendingIndices.Count == 0)
            {
                // Roll back so an idempotent replay never commits any speculative wildcard materialization!
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return Array.AsReadOnly(results);
            }

            var sortedDemandKeys = new List<ResourceScopeKey>(demandByKey.Keys);
            sortedDemandKeys.Sort();

            var anyBlocked = false;
            var hasHardBlock = false;
            var primaryReason = WaitReason.None;
            var activeConstraints = new List<WaitReason>(4);
            TimeSpan? maxRateDelay = null;
            var maxRevision = PolicyRevision.Zero;
            var refilledTokensByKey = new Dictionary<ResourceScopeKey, double>(lockedPolicies.Count);

            for (var i = 0; i < sortedDemandKeys.Count; i++)
            {
                var demandKey = sortedDemandKeys[i];
                if (!lockedPolicies.TryGetValue(demandKey, out var policyRow))
                {
                    continue;
                }

                if (policyRow.Revision > maxRevision.Value)
                {
                    maxRevision = new PolicyRevision(policyRow.Revision);
                }

                var required = demandByKey[policyRow.Key];
                if (ResourceScopeKey.IsRateResource(policyRow.Key.ResourceKind))
                {
                    var refilled = ComputeRefilledTokens(policyRow, dbNowUtc);
                    refilledTokensByKey[policyRow.Key] = refilled;

                    if (policyRow.LimitValue == 0)
                    {
                        anyBlocked = true;
                        hasHardBlock = true;
                        RecordConstraint(WaitReason.RateLimit, ref primaryReason, activeConstraints);
                    }
                    else if (refilled + 1e-9 < required)
                    {
                        anyBlocked = true;
                        RecordConstraint(WaitReason.RateLimit, ref primaryReason, activeConstraints);

                        var deficit = required - refilled;
                        var ratePerSec = (double)policyRow.LimitValue / Math.Max(1, policyRow.WindowSeconds);
                        var delaySec = Math.Clamp(deficit / ratePerSec, 0.005, 5.0);
                        var delay = TimeSpan.FromSeconds(delaySec);
                        if (!maxRateDelay.HasValue || delay > maxRateDelay.Value)
                        {
                            maxRateDelay = delay;
                        }
                    }
                }
                else
                {
                    var effectiveOccupied = checked(policyRow.InFlight + policyRow.FrozenInFlight);
                    if (policyRow.LimitValue == 0 || checked(effectiveOccupied + required) > policyRow.LimitValue)
                    {
                        anyBlocked = true;
                        hasHardBlock = true;
                        var waitReason = ResourceScopeKey.MapWaitReason(policyRow.Key.ScopeKind, policyRow.Key.ResourceKind);
                        RecordConstraint(waitReason, ref primaryReason, activeConstraints);
                    }
                }
            }

            if (anyBlocked)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);

                var effectiveRetryDelay = hasHardBlock ? null : maxRateDelay;
                var constraintSnapshot = Array.AsReadOnly(activeConstraints.ToArray());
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
                        ExpiresAtUtc: dbNowUtc,
                        BlockingWaitReason: primaryReason,
                        ActiveConstraints: constraintSnapshot,
                        RetryAfterDelay: effectiveRetryDelay,
                        PolicyCatalogVersion: catalogVersion);
                }

                return Array.AsReadOnly(results);
            }

            // All constraints satisfied -> apply all policy deductions and grant inserts in ONE NpgsqlBatch round-trip!
            await using var batch = new NpgsqlBatch(conn, tx)
            {
                Timeout = _options.CommandTimeoutSeconds,
            };

            foreach (var key in sortedDemandKeys)
            {
                if (!lockedPolicies.TryGetValue(key, out _))
                {
                    continue;
                }

                var qty = demandByKey[key];
                if (ResourceScopeKey.IsRateResource(key.ResourceKind))
                {
                    var remainingTokens = Math.Max(0.0, refilledTokensByKey[key] - qty);
                    var cmd = new NpgsqlBatchCommand(
                        """
                        UPDATE cluster.resource_policy
                        SET tokens = @tokens,
                            total_granted = total_granted + @qty,
                            last_refill_at = GREATEST(last_refill_at, @now),
                            updated_at = GREATEST(updated_at, @now)
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                        """);
                    cmd.Parameters.AddWithValue("@tokens", remainingTokens);
                    cmd.Parameters.AddWithValue("@qty", qty);
                    cmd.Parameters.AddWithValue("@now", dbNowUtc);
                    cmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                    cmd.Parameters.AddWithValue("@sid", key.ScopeId);
                    cmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                    batch.BatchCommands.Add(cmd);
                }
                else
                {
                    var cmd = new NpgsqlBatchCommand(
                        """
                        UPDATE cluster.resource_policy
                        SET in_flight = in_flight + @qty,
                            total_granted = total_granted + @qty,
                            updated_at = GREATEST(updated_at, @now)
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                        """);
                    cmd.Parameters.AddWithValue("@qty", qty);
                    cmd.Parameters.AddWithValue("@now", dbNowUtc);
                    cmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                    cmd.Parameters.AddWithValue("@sid", key.ScopeId);
                    cmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                    batch.BatchCommands.Add(cmd);
                }
            }

            for (var p = 0; p < pendingIndices.Count; p++)
            {
                var idx = pendingIndices[p];
                var req = requests[idx];
                var grantId = !string.IsNullOrEmpty(req.IdempotencyGrantId)
                    ? req.IdempotencyGrantId
                    : $"pg-grant-{Guid.NewGuid():N}";

                var chargedKeys = new List<ResourceScopeKey>(expandedPerRequest[idx].Count);
                var reqMaxRevision = 0L;
                for (var k = 0; k < expandedPerRequest[idx].Count; k++)
                {
                    var key = expandedPerRequest[idx][k].Key;
                    if (lockedPolicies.TryGetValue(key, out var policyRow))
                    {
                        chargedKeys.Add(key);
                        if (policyRow.Revision > reqMaxRevision)
                        {
                            reqMaxRevision = policyRow.Revision;
                        }
                    }
                }

                var isRate = ResourceScopeKey.IsRateResource(req.ResourceKind);
                var expiresAtUtc = dbNowUtc.Add(req.LeaseDuration);
                var consumedOrReturned = isRate ? req.RequestedQuantity : 0L;
                var scopeKeysJson = SerializeScopeKeys(chargedKeys);
                var scopeVectorRef = canonicalVectorsPerRequest[idx];
                var windowId = string.Create(CultureInfo.InvariantCulture, $"w-{dbNowUtc.ToUnixTimeSeconds()}");

                var insertGrant = new NpgsqlBatchCommand(
                    """
                    INSERT INTO cluster.quota_grant (
                        grant_id, resource_kind, scope_vector_ref, window_id,
                        worker_id, worker_incarnation, policy_revision, quota_epoch,
                        granted, consumed_or_returned, expires_at, safe_reclaim_state,
                        scope_keys_json, granted_qty, returned_qty, state, created_at
                    ) VALUES (
                        @gid, @rk, @svRef, @win,
                        @wid, @winc, @rev, 1,
                        @qty, @ret, @exp, @state,
                        @keysJson::jsonb, @qty, @ret, @state, @now
                    );
                    """);
                insertGrant.Parameters.AddWithValue("@gid", grantId);
                insertGrant.Parameters.AddWithValue("@rk", (short)req.ResourceKind);
                insertGrant.Parameters.AddWithValue("@svRef", scopeVectorRef);
                insertGrant.Parameters.AddWithValue("@win", windowId);
                insertGrant.Parameters.AddWithValue("@wid", req.WorkerId.Value);
                insertGrant.Parameters.AddWithValue("@winc", req.WorkerIncarnation);
                insertGrant.Parameters.AddWithValue("@rev", reqMaxRevision);
                insertGrant.Parameters.AddWithValue("@qty", req.RequestedQuantity);
                insertGrant.Parameters.AddWithValue("@ret", consumedOrReturned);
                insertGrant.Parameters.AddWithValue("@exp", expiresAtUtc);
                insertGrant.Parameters.AddWithValue("@state", (short)QuotaGrantState.Active);
                insertGrant.Parameters.AddWithValue("@keysJson", scopeKeysJson);
                insertGrant.Parameters.AddWithValue("@now", dbNowUtc);
                batch.BatchCommands.Add(insertGrant);

                results[idx] = new QuotaGrantRecord(
                    GrantId: grantId,
                    ResourceKind: req.ResourceKind,
                    ScopeKeys: Array.AsReadOnly(chargedKeys.ToArray()),
                    WorkerId: req.WorkerId,
                    WorkerIncarnation: req.WorkerIncarnation,
                    PolicyRevision: new PolicyRevision(reqMaxRevision),
                    GrantedQuantity: req.RequestedQuantity,
                    ConsumedOrReturned: consumedOrReturned,
                    State: QuotaGrantState.Active,
                    ExpiresAtUtc: expiresAtUtc,
                    BlockingWaitReason: WaitReason.None,
                    ActiveConstraints: Array.Empty<WaitReason>(),
                    RetryAfterDelay: null,
                    PolicyCatalogVersion: catalogVersion);
            }

            if (batch.BatchCommands.Count > 0)
            {
                await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return Array.AsReadOnly(results);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<long> ReleaseConcurrencyGrantAsync(
        string grantId,
        long quantity,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(quantity);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Level 1 lock: grant row.
            var grant = await LockSingleGrantAsync(conn, tx, grantId.Trim(), ct).ConfigureAwait(false);
            if (grant is null ||
                ResourceScopeKey.IsRateResource(grant.ResourceKind) ||
                grant.State != QuotaGrantState.Active)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return 0L;
            }

            var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);
            var delta = Math.Min(quantity, remaining);
            if (delta <= 0)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return 0L;
            }

            var newReturned = grant.ReturnedQuantity + delta;
            var newState = newReturned >= grant.GrantedQuantity ? QuotaGrantState.Released : QuotaGrantState.Active;

            // Level 2 lock: affected resource_policy rows in strictly sorted COLLATE "C" canonical order.
            var sortedKeys = SortAndDeduplicate(grant.ScopeKeys);
            if (sortedKeys.Count > 0)
            {
                _ = await LockPoliciesInCanonicalOrderAsync(conn, tx, sortedKeys, ct).ConfigureAwait(false);
            }

            await using var batch = new NpgsqlBatch(conn, tx)
            {
                Timeout = _options.CommandTimeoutSeconds,
            };

            var updateGrant = new NpgsqlBatchCommand(
                """
                UPDATE cluster.quota_grant
                SET returned_qty = @ret,
                    consumed_or_returned = @ret,
                    state = @state,
                    safe_reclaim_state = @state
                WHERE grant_id = @gid;
                """);
            updateGrant.Parameters.AddWithValue("@ret", newReturned);
            updateGrant.Parameters.AddWithValue("@state", (short)newState);
            updateGrant.Parameters.AddWithValue("@gid", grant.GrantId);
            batch.BatchCommands.Add(updateGrant);

            for (var i = 0; i < sortedKeys.Count; i++)
            {
                var key = sortedKeys[i];
                var updatePolicy = new NpgsqlBatchCommand(
                    """
                    UPDATE cluster.resource_policy
                    SET in_flight = GREATEST(0, in_flight - @delta),
                        enforcement_state = CASE
                            WHEN enforcement_state = @draining
                                 AND (GREATEST(0, in_flight - @delta) + frozen_in_flight) <= limit_value
                                THEN @satisfied
                            ELSE enforcement_state
                        END,
                        updated_at = clock_timestamp()
                    WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                    """);
                updatePolicy.Parameters.AddWithValue("@delta", delta);
                updatePolicy.Parameters.AddWithValue("@draining", (short)PolicyEnforcementState.Draining);
                updatePolicy.Parameters.AddWithValue("@satisfied", (short)PolicyEnforcementState.Satisfied);
                updatePolicy.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                updatePolicy.Parameters.AddWithValue("@sid", key.ScopeId);
                updatePolicy.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                batch.BatchCommands.Add(updatePolicy);
            }

            // Prune idle inherited concurrency rows in the same write batch (zero extra round-trips, WP03-R2-05).
            if (sortedKeys.Count > 0)
            {
                AddPruneIdleInheritedConcurrencyCommand(batch, sortedKeys);
            }

            await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return delta;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> FreezeWorkerGrantsAsync(
        WorkerId workerId,
        long workerIncarnation,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(workerIncarnation);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Level 1 lock: all Active concurrency/stage grants sorted by grant_id COLLATE "C" ASC FOR UPDATE.
            var activeGrants = new List<GrantRow>();
            await using (var selectCmd = new NpgsqlCommand(
                """
                SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                       granted_qty, returned_qty, state, expires_at, scope_keys_json::text
                FROM cluster.quota_grant
                WHERE worker_id = @wid
                  AND worker_incarnation = @winc
                  AND state = @activeState
                ORDER BY grant_id COLLATE "C" ASC
                FOR UPDATE;
                """,
                conn,
                tx))
            {
                selectCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                selectCmd.Parameters.AddWithValue("@wid", workerId.Value);
                selectCmd.Parameters.AddWithValue("@winc", workerIncarnation);
                selectCmd.Parameters.AddWithValue("@activeState", (short)QuotaGrantState.Active);

                await using var reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    var row = ReadGrantRow(reader);
                    if (!ResourceScopeKey.IsRateResource(row.ResourceKind) &&
                        row.GrantedQuantity > row.ReturnedQuantity)
                    {
                        activeGrants.Add(row);
                    }
                }
            }

            if (activeGrants.Count == 0)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return 0;
            }

            var freezeDeltaByKey = new Dictionary<ResourceScopeKey, long>();
            for (var i = 0; i < activeGrants.Count; i++)
            {
                var grant = activeGrants[i];
                var remaining = grant.GrantedQuantity - grant.ReturnedQuantity;
                for (var k = 0; k < grant.ScopeKeys.Count; k++)
                {
                    var key = grant.ScopeKeys[k];
                    freezeDeltaByKey[key] = freezeDeltaByKey.TryGetValue(key, out var cur)
                        ? checked(cur + remaining)
                        : remaining;
                }
            }

            // Level 2 lock: affected resource_policy rows in strictly sorted COLLATE "C" canonical order.
            var sortedKeys = new List<ResourceScopeKey>(freezeDeltaByKey.Keys);
            sortedKeys.Sort();
            if (sortedKeys.Count > 0)
            {
                _ = await LockPoliciesInCanonicalOrderAsync(conn, tx, sortedKeys, ct).ConfigureAwait(false);
            }

            await using var batch = new NpgsqlBatch(conn, tx)
            {
                Timeout = _options.CommandTimeoutSeconds,
            };

            var grantIds = new string[activeGrants.Count];
            for (var i = 0; i < activeGrants.Count; i++)
            {
                grantIds[i] = activeGrants[i].GrantId;
            }

            var updateGrantsCmd = new NpgsqlBatchCommand(
                """
                UPDATE cluster.quota_grant
                SET state = @frozen,
                    safe_reclaim_state = @frozen
                WHERE grant_id = ANY(@gids);
                """);
            updateGrantsCmd.Parameters.AddWithValue("@frozen", (short)QuotaGrantState.Frozen);
            updateGrantsCmd.Parameters.Add(new NpgsqlParameter("@gids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = grantIds });
            batch.BatchCommands.Add(updateGrantsCmd);

            for (var i = 0; i < sortedKeys.Count; i++)
            {
                var key = sortedKeys[i];
                var delta = freezeDeltaByKey[key];
                var updatePolicyCmd = new NpgsqlBatchCommand(
                    """
                    UPDATE cluster.resource_policy
                    SET in_flight = GREATEST(0, in_flight - @delta),
                        frozen_in_flight = frozen_in_flight + @delta,
                        updated_at = clock_timestamp()
                    WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                    """);
                updatePolicyCmd.Parameters.AddWithValue("@delta", delta);
                updatePolicyCmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                updatePolicyCmd.Parameters.AddWithValue("@sid", key.ScopeId);
                updatePolicyCmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                batch.BatchCommands.Add(updatePolicyCmd);
            }

            await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return activeGrants.Count;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Level 1 lock: grant row.
            var grant = await LockSingleGrantAsync(conn, tx, grantId.Trim(), ct).ConfigureAwait(false);
            if (grant is null || grant.State != QuotaGrantState.Frozen)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);

            // Level 2 lock: affected resource_policy rows in strictly sorted COLLATE "C" canonical order.
            var sortedKeys = SortAndDeduplicate(grant.ScopeKeys);
            if (sortedKeys.Count > 0)
            {
                _ = await LockPoliciesInCanonicalOrderAsync(conn, tx, sortedKeys, ct).ConfigureAwait(false);
            }

            await using var batch = new NpgsqlBatch(conn, tx)
            {
                Timeout = _options.CommandTimeoutSeconds,
            };

            var updateGrant = new NpgsqlBatchCommand(
                """
                UPDATE cluster.quota_grant
                SET returned_qty = granted_qty,
                    consumed_or_returned = granted_qty,
                    state = @confirmed,
                    safe_reclaim_state = @confirmed
                WHERE grant_id = @gid;
                """);
            updateGrant.Parameters.AddWithValue("@confirmed", (short)QuotaGrantState.ConfirmedStopped);
            updateGrant.Parameters.AddWithValue("@gid", grant.GrantId);
            batch.BatchCommands.Add(updateGrant);

            if (remaining > 0)
            {
                for (var i = 0; i < sortedKeys.Count; i++)
                {
                    var key = sortedKeys[i];
                    var updatePolicy = new NpgsqlBatchCommand(
                        """
                        UPDATE cluster.resource_policy
                        SET frozen_in_flight = GREATEST(0, frozen_in_flight - @delta),
                            enforcement_state = CASE
                                WHEN enforcement_state = @draining
                                     AND (in_flight + GREATEST(0, frozen_in_flight - @delta)) <= limit_value
                                    THEN @satisfied
                                ELSE enforcement_state
                            END,
                            updated_at = clock_timestamp()
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                        """);
                    updatePolicy.Parameters.AddWithValue("@delta", remaining);
                    updatePolicy.Parameters.AddWithValue("@draining", (short)PolicyEnforcementState.Draining);
                    updatePolicy.Parameters.AddWithValue("@satisfied", (short)PolicyEnforcementState.Satisfied);
                    updatePolicy.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                    updatePolicy.Parameters.AddWithValue("@sid", key.ScopeId);
                    updatePolicy.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                    batch.BatchCommands.Add(updatePolicy);
                }

                // Prune idle inherited concurrency rows once frozen occupancy drains to 0 (WP03-R2-05).
                if (sortedKeys.Count > 0 && !ResourceScopeKey.IsRateResource(grant.ResourceKind))
                {
                    AddPruneIdleInheritedConcurrencyCommand(batch, sortedKeys);
                }
            }

            await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return true;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(
        WorkerId workerId,
        long? workerIncarnation = null,
        QuotaGrantState? state = null,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                   granted_qty, returned_qty, state, expires_at, scope_keys_json::text
            FROM cluster.quota_grant
            WHERE worker_id = @wid
              AND (@winc IS NULL OR worker_incarnation = @winc)
              AND (@state IS NULL OR state = @state)
            ORDER BY created_at, grant_id COLLATE "C";
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@wid", workerId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@winc", NpgsqlDbType.Bigint) { Value = workerIncarnation.HasValue ? workerIncarnation.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@state", NpgsqlDbType.Smallint) { Value = state.HasValue ? (short)state.Value : DBNull.Value });

        var list = new List<QuotaGrantRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadGrantRow(reader).ToRecord());
        }

        return Array.AsReadOnly(list.ToArray());
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        var key = new ResourceScopeKey(policy.ScopeKind, policy.ScopeId, policy.ResourceKind);
        var isWildcard = string.Equals(key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Level 0 lock: serialize concurrent first-time inserts/updates for this policy key (zero 23505 races, WP03-02).
            var advisoryKey = isWildcard
                ? string.Create(CultureInfo.InvariantCulture, $"crawler:policy:wildcard:{(int)key.ScopeKind}:{(int)key.ResourceKind}")
                : string.Create(CultureInfo.InvariantCulture, $"crawler:policy:{(int)key.ScopeKind}:{key.ScopeId}:{(int)key.ResourceKind}");
            await AcquireSingleAdvisoryXactLockAsync(conn, tx, advisoryKey, ct).ConfigureAwait(false);

            var isRate = ResourceScopeKey.IsRateResource(policy.ResourceKind);
            var nextCap = ComputeBucketCapacity(policy.Limit, policy.BurstCapacity);

            if (isWildcard)
            {
                // Lock template + ALL existing inherited concrete rows for this (scope_kind, resource_kind) in canonical COLLATE "C" order (WP03-01)!
                var inheritedAndTemplate = new List<PolicyRow>();
                DateTimeOffset? dbNowNullable = null;
                await using (var lockAllCmd = new NpgsqlCommand(
                    """
                    SELECT clock_timestamp(), scope_kind, scope_id, resource_kind,
                           limit_value, burst_capacity, window_seconds, revision,
                           enforcement_state, is_inherited_default, in_flight, frozen_in_flight,
                           total_granted, tokens, last_refill_at
                    FROM cluster.resource_policy
                    WHERE scope_kind = @sk
                      AND resource_kind = @rk
                      AND (scope_id = '*' OR is_inherited_default = TRUE)
                    ORDER BY scope_kind ASC, scope_id COLLATE "C" ASC, resource_kind ASC
                    FOR UPDATE;
                    """,
                    conn,
                    tx))
                {
                    lockAllCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    lockAllCmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                    lockAllCmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                    await using var reader = await lockAllCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        dbNowNullable ??= reader.GetFieldValue<DateTimeOffset>(0);
                        inheritedAndTemplate.Add(ReadPolicyRow(reader, offset: 1));
                    }
                }

                var dbNowUtc = dbNowNullable ?? await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);
                PolicyRow? existingTemplate = null;
                for (var i = 0; i < inheritedAndTemplate.Count; i++)
                {
                    if (string.Equals(inheritedAndTemplate[i].Key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal))
                    {
                        existingTemplate = inheritedAndTemplate[i];
                        break;
                    }
                }

                if (existingTemplate.HasValue && policy.Revision.Value < existingTemplate.Value.Revision)
                {
                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existingTemplate.Value.Revision}."));
                }

                await using var batch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds };
                var templateState = existingTemplate.HasValue ? PolicyEnforcementState.Satisfied : PolicyEnforcementState.Applied;

                // Propagate wildcard update to all active inherited concrete rows, and prune idle inherited rows (WP03-01, WP03-12).
                for (var i = 0; i < inheritedAndTemplate.Count; i++)
                {
                    var row = inheritedAndTemplate[i];
                    if (string.Equals(row.Key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    var occupied = checked(row.InFlight + row.FrozenInFlight);
                    if (!isRate && occupied == 0)
                    {
                        var deleteIdle = new NpgsqlBatchCommand(
                            "DELETE FROM cluster.resource_policy WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;");
                        deleteIdle.Parameters.AddWithValue("@sk", (short)row.Key.ScopeKind);
                        deleteIdle.Parameters.AddWithValue("@sid", row.Key.ScopeId);
                        deleteIdle.Parameters.AddWithValue("@rk", (short)row.Key.ResourceKind);
                        batch.BatchCommands.Add(deleteIdle);
                        continue;
                    }

                    var childTokens = row.Tokens;
                    if (isRate)
                    {
                        var refilled = ComputeRefilledTokens(row, dbNowUtc);
                        childTokens = Math.Min(refilled, nextCap);
                    }

                    var childState = !isRate && occupied > policy.Limit
                        ? PolicyEnforcementState.Draining
                        : PolicyEnforcementState.Satisfied;
                    if (childState == PolicyEnforcementState.Draining)
                    {
                        templateState = PolicyEnforcementState.Draining;
                    }

                    var updateChild = new NpgsqlBatchCommand(
                        """
                        UPDATE cluster.resource_policy
                        SET limit_value = @limit,
                            burst_capacity = @burst,
                            window_seconds = @win,
                            revision = GREATEST(revision, @rev),
                            enforcement_state = @state,
                            tokens = @tokens,
                            last_refill_at = GREATEST(last_refill_at, @now),
                            updated_at = GREATEST(updated_at, @now)
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                        """);
                    updateChild.Parameters.AddWithValue("@limit", policy.Limit);
                    updateChild.Parameters.AddWithValue("@burst", policy.BurstCapacity);
                    updateChild.Parameters.AddWithValue("@win", policy.WindowSeconds);
                    updateChild.Parameters.AddWithValue("@rev", policy.Revision.Value);
                    updateChild.Parameters.AddWithValue("@state", (short)childState);
                    updateChild.Parameters.AddWithValue("@tokens", childTokens);
                    updateChild.Parameters.AddWithValue("@now", dbNowUtc);
                    updateChild.Parameters.AddWithValue("@sk", (short)row.Key.ScopeKind);
                    updateChild.Parameters.AddWithValue("@sid", row.Key.ScopeId);
                    updateChild.Parameters.AddWithValue("@rk", (short)row.Key.ResourceKind);
                    batch.BatchCommands.Add(updateChild);
                }

                var templateTokens = isRate
                    ? (existingTemplate.HasValue ? Math.Min(ComputeRefilledTokens(existingTemplate.Value, dbNowUtc), nextCap) : nextCap)
                    : 0.0;

                var upsertTemplate = new NpgsqlBatchCommand(
                    """
                    INSERT INTO cluster.resource_policy (
                        scope_kind, scope_id, resource_kind,
                        limit_value, burst_capacity, window_seconds,
                        revision, enforcement_state, is_inherited_default,
                        in_flight, frozen_in_flight, total_granted,
                        tokens, last_refill_at, updated_at
                    ) VALUES (
                        @sk, @sid, @rk,
                        @limit, @burst, @win,
                        @rev, @state, FALSE,
                        0, 0, 0,
                        @tokens, @now, @now
                    )
                    ON CONFLICT (scope_kind, scope_id, resource_kind) DO UPDATE SET
                        limit_value = EXCLUDED.limit_value,
                        burst_capacity = EXCLUDED.burst_capacity,
                        window_seconds = EXCLUDED.window_seconds,
                        revision = EXCLUDED.revision,
                        enforcement_state = EXCLUDED.enforcement_state,
                        is_inherited_default = FALSE,
                        tokens = EXCLUDED.tokens,
                        last_refill_at = GREATEST(cluster.resource_policy.last_refill_at, EXCLUDED.last_refill_at),
                        updated_at = GREATEST(cluster.resource_policy.updated_at, EXCLUDED.updated_at);
                    """);
                upsertTemplate.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                upsertTemplate.Parameters.AddWithValue("@sid", key.ScopeId);
                upsertTemplate.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                upsertTemplate.Parameters.AddWithValue("@limit", policy.Limit);
                upsertTemplate.Parameters.AddWithValue("@burst", policy.BurstCapacity);
                upsertTemplate.Parameters.AddWithValue("@win", policy.WindowSeconds);
                upsertTemplate.Parameters.AddWithValue("@rev", policy.Revision.Value);
                upsertTemplate.Parameters.AddWithValue("@state", (short)templateState);
                upsertTemplate.Parameters.AddWithValue("@tokens", templateTokens);
                upsertTemplate.Parameters.AddWithValue("@now", dbNowUtc);
                batch.BatchCommands.Add(upsertTemplate);

                await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await BumpPolicyCatalogVersionInTxAsync(conn, tx, ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);

                return new ResourcePolicy(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    policy.Limit,
                    policy.BurstCapacity,
                    policy.WindowSeconds,
                    policy.Revision,
                    templateState);
            }

            // Concrete explicit policy upsert (always sets is_inherited_default = FALSE so wildcard updates never overwrite it!).
            // Uses ON CONFLICT DO NOTHING + re-lock loop to eliminate 23505 races with concurrent wildcard materialization (WP03-R2-01b).
            PolicyRow existing;
            DateTimeOffset nowUtc;
            while (true)
            {
                var (locked, clockNow) = await LockPoliciesInCanonicalOrderWithClockAsync(conn, tx, [key], ct).ConfigureAwait(false);
                nowUtc = clockNow;
                if (locked.TryGetValue(key, out existing))
                {
                    break;
                }

                var initialTokens = isRate ? nextCap : 0.0;
                const PolicyEnforcementState initialState = PolicyEnforcementState.Applied;

                await using var insertCmd = new NpgsqlCommand(
                    """
                    INSERT INTO cluster.resource_policy (
                        scope_kind, scope_id, resource_kind,
                        limit_value, burst_capacity, window_seconds,
                        revision, enforcement_state, is_inherited_default,
                        in_flight, frozen_in_flight, total_granted,
                        tokens, last_refill_at, updated_at
                    ) VALUES (
                        @sk, @sid, @rk,
                        @limit, @burst, @win,
                        @rev, @state, FALSE,
                        0, 0, 0,
                        @tokens, @now, @now
                    )
                    ON CONFLICT (scope_kind, scope_id, resource_kind) DO NOTHING;
                    """,
                    conn,
                    tx);
                insertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insertCmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
                insertCmd.Parameters.AddWithValue("@sid", key.ScopeId);
                insertCmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
                insertCmd.Parameters.AddWithValue("@limit", policy.Limit);
                insertCmd.Parameters.AddWithValue("@burst", policy.BurstCapacity);
                insertCmd.Parameters.AddWithValue("@win", policy.WindowSeconds);
                insertCmd.Parameters.AddWithValue("@rev", policy.Revision.Value);
                insertCmd.Parameters.AddWithValue("@state", (short)initialState);
                insertCmd.Parameters.AddWithValue("@tokens", initialTokens);
                insertCmd.Parameters.AddWithValue("@now", nowUtc);
                var inserted = await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                if (inserted > 0)
                {
                    await BumpPolicyCatalogVersionInTxAsync(conn, tx, ct).ConfigureAwait(false);
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return new ResourcePolicy(
                        key.ScopeKind,
                        key.ScopeId,
                        key.ResourceKind,
                        policy.Limit,
                        policy.BurstCapacity,
                        policy.WindowSeconds,
                        policy.Revision,
                        initialState);
                }
            }

            // An explicit concrete policy overrides an inherited default cleanly; otherwise enforce monotonic revision fencing!
            if (!existing.IsInheritedDefault && policy.Revision.Value < existing.Revision)
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existing.Revision}."));
            }

            var nextTokens = existing.Tokens;
            if (isRate)
            {
                var refilled = ComputeRefilledTokens(existing, nowUtc);
                nextTokens = Math.Min(refilled, nextCap);
            }

            var effectiveOccupied = checked(existing.InFlight + existing.FrozenInFlight);
            var nextState = !isRate && effectiveOccupied > policy.Limit
                ? PolicyEnforcementState.Draining
                : PolicyEnforcementState.Satisfied;

            await using var updateCmd = new NpgsqlCommand(
                """
                UPDATE cluster.resource_policy
                SET limit_value = @limit,
                    burst_capacity = @burst,
                    window_seconds = @win,
                    revision = @rev,
                    enforcement_state = @state,
                    is_inherited_default = FALSE,
                    tokens = @tokens,
                    last_refill_at = GREATEST(last_refill_at, @now),
                    updated_at = GREATEST(updated_at, @now)
                WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                """,
                conn,
                tx);
            updateCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            updateCmd.Parameters.AddWithValue("@limit", policy.Limit);
            updateCmd.Parameters.AddWithValue("@burst", policy.BurstCapacity);
            updateCmd.Parameters.AddWithValue("@win", policy.WindowSeconds);
            updateCmd.Parameters.AddWithValue("@rev", policy.Revision.Value);
            updateCmd.Parameters.AddWithValue("@state", (short)nextState);
            updateCmd.Parameters.AddWithValue("@tokens", nextTokens);
            updateCmd.Parameters.AddWithValue("@now", nowUtc);
            updateCmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
            updateCmd.Parameters.AddWithValue("@sid", key.ScopeId);
            updateCmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);
            await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            await BumpPolicyCatalogVersionInTxAsync(conn, tx, ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new ResourcePolicy(
                key.ScopeKind,
                key.ScopeId,
                key.ResourceKind,
                policy.Limit,
                policy.BurstCapacity,
                policy.WindowSeconds,
                policy.Revision,
                nextState);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy?> GetPolicyAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT scope_kind, scope_id, resource_kind, limit_value, burst_capacity,
                   window_seconds, revision, enforcement_state
            FROM cluster.resource_policy
            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
        cmd.Parameters.AddWithValue("@sid", key.ScopeId);
        cmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new ResourcePolicy(
            (ResourceScopeKind)reader.GetInt16(0),
            reader.GetString(1),
            (ResourceKind)reader.GetInt16(2),
            reader.GetInt64(3),
            reader.GetInt64(4),
            reader.GetInt32(5),
            new PolicyRevision(reader.GetInt64(6)),
            (PolicyEnforcementState)reader.GetInt16(7));
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(
        ResourceScopeKind? scopeKind = null,
        CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT scope_kind, scope_id, resource_kind, limit_value, burst_capacity,
                   window_seconds, revision, enforcement_state
            FROM cluster.resource_policy
            WHERE (@sk IS NULL OR scope_kind = @sk)
            ORDER BY scope_kind ASC, scope_id COLLATE "C" ASC, resource_kind ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@sk", NpgsqlDbType.Smallint) { Value = scopeKind.HasValue ? (short)scopeKind.Value : DBNull.Value });

        var list = new List<ResourcePolicy>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new ResourcePolicy(
                (ResourceScopeKind)reader.GetInt16(0),
                reader.GetString(1),
                (ResourceKind)reader.GetInt16(2),
                reader.GetInt64(3),
                reader.GetInt64(4),
                reader.GetInt32(5),
                new PolicyRevision(reader.GetInt64(6)),
                (PolicyEnforcementState)reader.GetInt16(7)));
        }

        return Array.AsReadOnly(list.ToArray());
    }

    /// <inheritdoc />
    public async ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        var (row, dbNowUtc) = await ReadPolicySnapshotRowAsync(conn, key, ct).ConfigureAwait(false);

        if (!row.HasValue && ResourceScopeKey.IsSnapshotWildcardEligible(key.ScopeKind, key.ScopeId))
        {
            var wildcardKey = new ResourceScopeKey(key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, key.ResourceKind);
            var (templateRow, _) = await ReadPolicySnapshotRowAsync(conn, wildcardKey, ct).ConfigureAwait(false);
            if (templateRow.HasValue)
            {
                var tpl = templateRow.Value;
                if (ResourceScopeKey.IsRateResource(key.ResourceKind))
                {
                    var availRate = tpl.LimitValue == 0
                        ? 0L
                        : (long)Math.Min(long.MaxValue, Math.Floor(ComputeBucketCapacity(tpl.LimitValue, tpl.BurstCapacity)));
                    return new ResourceSnapshot(
                        key.ScopeKind,
                        key.ScopeId,
                        key.ResourceKind,
                        Limit: tpl.LimitValue,
                        InFlight: 0,
                        Available: availRate,
                        Granted: 0,
                        Pending: 0,
                        Revision: new PolicyRevision(tpl.Revision),
                        EnforcementState: tpl.EnforcementState,
                        PrimaryWaitReason: availRate <= 0 ? WaitReason.RateLimit : WaitReason.None,
                        FrozenInFlight: 0);
                }

                return new ResourceSnapshot(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    Limit: tpl.LimitValue,
                    InFlight: 0,
                    Available: tpl.LimitValue,
                    Granted: 0,
                    Pending: 0,
                    Revision: new PolicyRevision(tpl.Revision),
                    EnforcementState: tpl.EnforcementState,
                    PrimaryWaitReason: tpl.LimitValue <= 0
                        ? ResourceScopeKey.MapWaitReason(key.ScopeKind, key.ResourceKind)
                        : WaitReason.None,
                    FrozenInFlight: 0);
            }
        }

        if (!row.HasValue)
        {
            return new ResourceSnapshot(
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
                FrozenInFlight: 0);
        }

        var r = row.Value;
        if (ResourceScopeKey.IsRateResource(key.ResourceKind))
        {
            var refilled = ComputeRefilledTokens(r, dbNowUtc);
            var available = Math.Max(0L, (long)Math.Floor(refilled));
            return new ResourceSnapshot(
                key.ScopeKind,
                key.ScopeId,
                key.ResourceKind,
                Limit: r.LimitValue,
                InFlight: 0,
                Available: available,
                Granted: r.TotalGranted,
                Pending: 0,
                Revision: new PolicyRevision(r.Revision),
                EnforcementState: r.EnforcementState,
                PrimaryWaitReason: available <= 0 ? WaitReason.RateLimit : WaitReason.None,
                FrozenInFlight: 0);
        }

        var effectiveInFlight = checked(r.InFlight + r.FrozenInFlight);
        var avail = Math.Max(0L, r.LimitValue - effectiveInFlight);
        var waitReason = avail <= 0
            ? ResourceScopeKey.MapWaitReason(key.ScopeKind, key.ResourceKind)
            : WaitReason.None;

        return new ResourceSnapshot(
            key.ScopeKind,
            key.ScopeId,
            key.ResourceKind,
            Limit: r.LimitValue,
            InFlight: effectiveInFlight,
            Available: avail,
            Granted: r.TotalGranted,
            Pending: 0,
            Revision: new PolicyRevision(r.Revision),
            EnforcementState: r.EnforcementState,
            PrimaryWaitReason: waitReason,
            FrozenInFlight: r.FrozenInFlight);
    }

    /// <inheritdoc />
    public async ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            "SELECT catalog_version FROM cluster.resource_policy_meta WHERE meta_key = 1;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is null ? 0L : Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsDataSource)
        {
            _dataSource.Dispose();
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() =>
        _ownsDataSource ? _dataSource.DisposeAsync() : ValueTask.CompletedTask;

    private async ValueTask<(PolicyRow? Row, DateTimeOffset DbNowUtc)> ReadPolicySnapshotRowAsync(
        NpgsqlConnection conn,
        ResourceScopeKey key,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT clock_timestamp(), scope_kind, scope_id, resource_kind,
                   limit_value, burst_capacity, window_seconds, revision,
                   enforcement_state, is_inherited_default, in_flight, frozen_in_flight,
                   total_granted, tokens, last_refill_at
            FROM cluster.resource_policy
            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@sk", (short)key.ScopeKind);
        cmd.Parameters.AddWithValue("@sid", key.ScopeId);
        cmd.Parameters.AddWithValue("@rk", (short)key.ResourceKind);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return (null, DateTimeOffset.UtcNow);
        }

        return (ReadPolicyRow(reader, offset: 1), reader.GetFieldValue<DateTimeOffset>(0));
    }

    private async ValueTask BumpPolicyCatalogVersionInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO cluster.resource_policy_meta (meta_key, catalog_version, updated_at)
            VALUES (1, 1, clock_timestamp())
            ON CONFLICT (meta_key) DO UPDATE SET
                catalog_version = cluster.resource_policy_meta.catalog_version + 1,
                updated_at = clock_timestamp();
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask AcquireSingleAdvisoryXactLockAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string lockKey,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended(@k, 0));",
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@k", lockKey);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<DateTimeOffset> ReadDbClockAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT clock_timestamp();", conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is DateTime dt
            ? new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc))
            : (DateTimeOffset)result!;
    }

    private async ValueTask<GrantRow?> LockSingleGrantAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string grantId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                   granted_qty, returned_qty, state, expires_at, scope_keys_json::text
            FROM cluster.quota_grant
            WHERE grant_id = @gid
            FOR UPDATE;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@gid", grantId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadGrantRow(reader) : null;
    }

    private static void AddPruneIdleInheritedConcurrencyCommand(NpgsqlBatch batch, List<ResourceScopeKey> sortedKeys)
    {
        var sk = new short[sortedKeys.Count];
        var sid = new string[sortedKeys.Count];
        var rk = new short[sortedKeys.Count];
        var count = 0;
        for (var i = 0; i < sortedKeys.Count; i++)
        {
            if (!ResourceScopeKey.IsRateResource(sortedKeys[i].ResourceKind))
            {
                sk[count] = (short)sortedKeys[i].ScopeKind;
                sid[count] = sortedKeys[i].ScopeId;
                rk[count] = (short)sortedKeys[i].ResourceKind;
                count++;
            }
        }

        if (count == 0)
        {
            return;
        }

        if (count < sortedKeys.Count)
        {
            Array.Resize(ref sk, count);
            Array.Resize(ref sid, count);
            Array.Resize(ref rk, count);
        }

        var pruneCmd = new NpgsqlBatchCommand(
            """
            DELETE FROM cluster.resource_policy p
            USING unnest(@sk, @sid, @rk) AS k(scope_kind, scope_id, resource_kind)
            WHERE p.scope_kind = k.scope_kind
              AND p.scope_id = k.scope_id
              AND p.resource_kind = k.resource_kind
              AND p.is_inherited_default = TRUE
              AND p.in_flight = 0
              AND p.frozen_in_flight = 0;
            """);
        pruneCmd.Parameters.Add(new NpgsqlParameter("@sk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = sk });
        pruneCmd.Parameters.Add(new NpgsqlParameter("@sid", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = sid });
        pruneCmd.Parameters.Add(new NpgsqlParameter("@rk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = rk });
        batch.BatchCommands.Add(pruneCmd);
    }

    private async ValueTask<Dictionary<ResourceScopeKey, PolicyRow>> LockPoliciesInCanonicalOrderAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<ResourceScopeKey> sortedKeys,
        CancellationToken ct)
    {
        var (policies, _) = await LockPoliciesInCanonicalOrderWithClockAsync(conn, tx, sortedKeys, ct).ConfigureAwait(false);
        return policies;
    }

    private async ValueTask<(Dictionary<ResourceScopeKey, PolicyRow> Policies, DateTimeOffset DbNowUtc)>
        LockPoliciesInCanonicalOrderWithClockAsync(
            NpgsqlConnection conn,
            NpgsqlTransaction tx,
            IReadOnlyList<ResourceScopeKey> sortedKeys,
            CancellationToken ct)
    {
        var result = new Dictionary<ResourceScopeKey, PolicyRow>(sortedKeys.Count);
        if (sortedKeys.Count == 0)
        {
            var nowOnly = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);
            return (result, nowOnly);
        }

        var skArr = new short[sortedKeys.Count];
        var sidArr = new string[sortedKeys.Count];
        var rkArr = new short[sortedKeys.Count];
        for (var i = 0; i < sortedKeys.Count; i++)
        {
            skArr[i] = (short)sortedKeys[i].ScopeKind;
            sidArr[i] = sortedKeys[i].ScopeId;
            rkArr[i] = (short)sortedKeys[i].ResourceKind;
        }

        DateTimeOffset? dbNowUtc = null;
        await using (var cmd = new NpgsqlCommand(
            """
            SELECT clock_timestamp(), p.scope_kind, p.scope_id, p.resource_kind,
                   p.limit_value, p.burst_capacity, p.window_seconds, p.revision,
                   p.enforcement_state, p.is_inherited_default, p.in_flight, p.frozen_in_flight,
                   p.total_granted, p.tokens, p.last_refill_at
            FROM cluster.resource_policy p
            JOIN unnest(@sk, @sid, @rk) AS k(scope_kind, scope_id, resource_kind)
              ON p.scope_kind = k.scope_kind
             AND p.scope_id = k.scope_id
             AND p.resource_kind = k.resource_kind
            ORDER BY p.scope_kind ASC, p.scope_id COLLATE "C" ASC, p.resource_kind ASC
            FOR UPDATE;
            """,
            conn,
            tx))
        {
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.Add(new NpgsqlParameter("@sk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = skArr });
            cmd.Parameters.Add(new NpgsqlParameter("@sid", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = sidArr });
            cmd.Parameters.Add(new NpgsqlParameter("@rk", NpgsqlDbType.Array | NpgsqlDbType.Smallint) { Value = rkArr });

            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                dbNowUtc ??= reader.GetFieldValue<DateTimeOffset>(0);
                var row = ReadPolicyRow(reader, offset: 1);
                result[row.Key] = row;
            }
        }

        var effectiveNow = dbNowUtc ?? await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);
        return (result, effectiveNow);
    }

    private static PolicyRow ReadPolicyRow(NpgsqlDataReader reader, int offset)
    {
        var key = new ResourceScopeKey(
            (ResourceScopeKind)reader.GetInt16(offset + 0),
            reader.GetString(offset + 1),
            (ResourceKind)reader.GetInt16(offset + 2));

        return new PolicyRow(
            Key: key,
            LimitValue: reader.GetInt64(offset + 3),
            BurstCapacity: reader.GetInt64(offset + 4),
            WindowSeconds: reader.GetInt32(offset + 5),
            Revision: reader.GetInt64(offset + 6),
            EnforcementState: (PolicyEnforcementState)reader.GetInt16(offset + 7),
            IsInheritedDefault: reader.GetBoolean(offset + 8),
            InFlight: reader.GetInt64(offset + 9),
            FrozenInFlight: reader.GetInt64(offset + 10),
            TotalGranted: reader.GetInt64(offset + 11),
            Tokens: reader.GetDouble(offset + 12),
            LastRefillAtUtc: reader.GetFieldValue<DateTimeOffset>(offset + 13));
    }

    private static GrantRow ReadGrantRow(NpgsqlDataReader reader) => new(
        GrantId: reader.GetString(0),
        ResourceKind: (ResourceKind)reader.GetInt16(1),
        ScopeVectorRef: reader.GetString(2),
        WorkerId: new WorkerId(reader.GetString(3)),
        WorkerIncarnation: reader.GetInt64(4),
        PolicyRevision: reader.GetInt64(5),
        GrantedQuantity: reader.GetInt64(6),
        ReturnedQuantity: reader.GetInt64(7),
        State: (QuotaGrantState)reader.GetInt16(8),
        ExpiresAtUtc: reader.GetFieldValue<DateTimeOffset>(9),
        ScopeKeys: DeserializeScopeKeys(reader.GetString(10)));

    private static void ValidateIdempotentReplayMatch(GrantRow existing, QuotaGrantRequest req, string canonicalScopeVectorRef)
    {
        if (existing.WorkerId != req.WorkerId ||
            existing.WorkerIncarnation != req.WorkerIncarnation ||
            existing.ResourceKind != req.ResourceKind ||
            existing.GrantedQuantity != req.RequestedQuantity ||
            !string.Equals(existing.ScopeVectorRef, canonicalScopeVectorRef, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Conflicting idempotent replay for IdempotencyGrantId '{req.IdempotencyGrantId}': parameters do not match existing grant.");
        }
    }

    private static double ComputeBucketCapacity(long limit, long burst) =>
        limit == 0 ? 0.0 : (double)limit + (double)burst;

    private static double ComputeRefilledTokens(PolicyRow row, DateTimeOffset nowUtc)
    {
        if (row.LimitValue == 0)
        {
            return 0.0;
        }

        var capacity = ComputeBucketCapacity(row.LimitValue, row.BurstCapacity);
        var elapsedSeconds = Math.Max(0.0, (nowUtc - row.LastRefillAtUtc).TotalSeconds);
        if (elapsedSeconds <= 0.0)
        {
            return Math.Min(capacity, row.Tokens);
        }

        var ratePerSecond = (double)row.LimitValue / Math.Max(1, row.WindowSeconds);
        return Math.Min(capacity, row.Tokens + (elapsedSeconds * ratePerSecond));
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

    private static List<ResourceScopeKey> SortAndDeduplicate(IReadOnlyList<ResourceScopeKey> keys)
    {
        var list = new List<ResourceScopeKey>(keys.Count);
        for (var i = 0; i < keys.Count; i++)
        {
            list.Add(keys[i]);
        }

        list.Sort();
        var write = 0;
        for (var i = 0; i < list.Count; i++)
        {
            if (write == 0 || list[i] != list[write - 1])
            {
                list[write++] = list[i];
            }
        }

        if (write < list.Count)
        {
            list.RemoveRange(write, list.Count - write);
        }

        return list;
    }

    private static string SerializeScopeKeys(IReadOnlyList<ResourceScopeKey> keys)
    {
        using var ms = new MemoryStream(Math.Max(64, keys.Count * 48));
        using (var writer = new Utf8JsonWriter(ms))
        {
            writer.WriteStartArray();
            for (var i = 0; i < keys.Count; i++)
            {
                writer.WriteStartObject();
                writer.WriteNumber("k", (int)keys[i].ScopeKind);
                writer.WriteString("i", keys[i].ScopeId);
                writer.WriteNumber("r", (int)keys[i].ResourceKind);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
        }

        return Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length);
    }

    private static IReadOnlyList<ResourceScopeKey> DeserializeScopeKeys(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return Array.Empty<ResourceScopeKey>();
        }

        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Array || doc.RootElement.GetArrayLength() == 0)
        {
            return Array.Empty<ResourceScopeKey>();
        }

        var list = new ResourceScopeKey[doc.RootElement.GetArrayLength()];
        var idx = 0;
        foreach (var el in doc.RootElement.EnumerateArray())
        {
            var sk = (ResourceScopeKind)el.GetProperty("k").GetInt32();
            var sid = el.GetProperty("i").GetString() ?? ResourceScopeKey.GlobalScopeId;
            var rk = (ResourceKind)el.GetProperty("r").GetInt32();
            list[idx++] = new ResourceScopeKey(sk, sid, rk);
        }

        return Array.AsReadOnly(list);
    }

    private static string BuildCanonicalScopeVectorRef(ResourceScopeVector sv)
    {
        var sb = new StringBuilder(128);
        sb.Append("g");
        AppendSeg(sb, "|t:", sv.TenantId?.Value);
        AppendSeg(sb, "|sol:", sv.SolutionId?.Value);
        AppendSeg(sb, "|sp:", sv.SpiderId?.Value);
        AppendSeg(sb, "|r:", sv.RunId?.Value);
        AppendSeg(sb, "|src:", sv.SourceId);
        AppendSeg(sb, "|dom:", sv.Domain);
        AppendSeg(sb, "|ip:", sv.IpAddress);
        AppendSeg(sb, "|w:", sv.WorkerId?.Value);
        AppendSeg(sb, "|tc:", sv.TaskClass);
        return sb.ToString();
    }

    private static void AppendSeg(StringBuilder sb, string prefix, string? value)
    {
        if (!string.IsNullOrEmpty(value))
        {
            sb.Append(prefix).Append(ResourceScopeKey.EscapeScopeSegment(value));
        }
    }

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask original exception if transaction or connection is already closed.
        }
    }

    private readonly record struct PolicyRow(
        ResourceScopeKey Key,
        long LimitValue,
        long BurstCapacity,
        int WindowSeconds,
        long Revision,
        PolicyEnforcementState EnforcementState,
        bool IsInheritedDefault,
        long InFlight,
        long FrozenInFlight,
        long TotalGranted,
        double Tokens,
        DateTimeOffset LastRefillAtUtc);

    private sealed record GrantRow(
        string GrantId,
        ResourceKind ResourceKind,
        string ScopeVectorRef,
        WorkerId WorkerId,
        long WorkerIncarnation,
        long PolicyRevision,
        long GrantedQuantity,
        long ReturnedQuantity,
        QuotaGrantState State,
        DateTimeOffset ExpiresAtUtc,
        IReadOnlyList<ResourceScopeKey> ScopeKeys)
    {
        public QuotaGrantRecord ToRecord() => new(
            GrantId: GrantId,
            ResourceKind: ResourceKind,
            ScopeKeys: ScopeKeys,
            WorkerId: WorkerId,
            WorkerIncarnation: WorkerIncarnation,
            PolicyRevision: new PolicyRevision(PolicyRevision),
            GrantedQuantity: GrantedQuantity,
            ConsumedOrReturned: ReturnedQuantity,
            State: State,
            ExpiresAtUtc: ExpiresAtUtc,
            BlockingWaitReason: WaitReason.None,
            ActiveConstraints: Array.Empty<WaitReason>(),
            RetryAfterDelay: null);
    }
}
