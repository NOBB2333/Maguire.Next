using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="IQuotaGrantAuthority"/> executing all quota evaluations,
/// multi-scope deductions, wildcard (<c>"*"</c>) inheritance with dynamic propagation and multi-tenant isolation,
/// rate-token refills, idempotent releases, worker-crash freezes, and stop confirmations
/// inside serialized <c>BEGIN IMMEDIATE</c> transactions (Design 08 §4.1–§4.3, TECHNICAL-SPEC.md §12.3.4).
/// </summary>
public sealed class SqliteQuotaGrantAuthority : IQuotaGrantAuthority, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a standalone <see cref="SqliteQuotaGrantAuthority"/> owning its SQLite WAL write gate.
    /// </summary>
    public SqliteQuotaGrantAuthority(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
    {
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal SqliteQuotaGrantAuthority(
        SqliteConnectionContext sharedContext,
        bool ownsContext,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(sharedContext);
        _context = sharedContext;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Applies SQLite WAL PRAGMAs and idempotent V001+V002 schema migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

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

        // Reject duplicate non-null IdempotencyGrantId within the same batch (WP03-02).
        var batchIdemIds = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < requests.Count; i++)
        {
            var req = requests[i];
            ArgumentNullException.ThrowIfNull(req);
            if (!string.IsNullOrEmpty(req.IdempotencyGrantId) && !batchIdemIds.Add(req.IdempotencyGrantId))
            {
                throw new ArgumentException(
                    $"Duplicate IdempotencyGrantId '{req.IdempotencyGrantId}' within the same TryAcquireBatchGrantsAsync call.",
                    nameof(requests));
            }
        }

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowUtc = _timeProvider.GetUtcNow();
                var nowTicks = nowUtc.UtcTicks;
                var catalogVersion = await ReadCatalogVersionAsync(conn, tx, token).ConfigureAwait(false);

                var results = new QuotaGrantRecord[requests.Count];
                var pendingIndices = new List<int>(requests.Count);
                var expandedPerRequest = new IReadOnlyList<ResourceScopeTarget>[requests.Count];
                var canonicalVectorsPerRequest = new string[requests.Count];
                var demandByKey = new Dictionary<ResourceScopeKey, long>();
                var wildcardEligibleKeys = new HashSet<ResourceScopeKey>();

                for (var i = 0; i < requests.Count; i++)
                {
                    var req = requests[i];
                    var canonicalVec = BuildCanonicalScopeVectorRef(req.ScopeVector);
                    canonicalVectorsPerRequest[i] = canonicalVec;

                    if (!string.IsNullOrEmpty(req.IdempotencyGrantId))
                    {
                        var existing = await ReadGrantAsync(conn, tx, req.IdempotencyGrantId, token).ConfigureAwait(false);
                        if (existing is not null)
                        {
                            ValidateIdempotentReplayMatch(existing, req, canonicalVec);
                            results[i] = existing.ToRecord(catalogVersion);
                            continue;
                        }
                    }

                    pendingIndices.Add(i);
                    var targets = ResourceScopeKey.ExpandTargets(req.ScopeVector, req.ResourceKind);
                    expandedPerRequest[i] = targets;
                    for (var k = 0; k < targets.Count; k++)
                    {
                        var target = targets[k];
                        demandByKey[target.Key] = demandByKey.TryGetValue(target.Key, out var cur)
                            ? checked(cur + req.RequestedQuantity)
                            : req.RequestedQuantity;
                        if (target.AllowWildcardDefault)
                        {
                            wildcardEligibleKeys.Add(target.Key);
                        }
                    }
                }

                if (pendingIndices.Count == 0)
                {
                    return Array.AsReadOnly(results);
                }

                var sortedDemandKeys = new List<ResourceScopeKey>(demandByKey.Keys);
                sortedDemandKeys.Sort();

                // Read concrete policies + pending wildcard materializations WITHOUT writing yet (so denial commits ZERO rows! WP03-01).
                var policies = new Dictionary<ResourceScopeKey, PolicyRow>(sortedDemandKeys.Count);
                var pendingWildcardInserts = new List<PolicyRow>();

                for (var i = 0; i < sortedDemandKeys.Count; i++)
                {
                    var key = sortedDemandKeys[i];
                    var row = await ReadPolicyAsync(conn, tx, key, token).ConfigureAwait(false);
                    if (row is null &&
                        wildcardEligibleKeys.Contains(key) &&
                        key.ScopeKind != ResourceScopeKind.Global &&
                        !string.Equals(key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal))
                    {
                        var wildcard = await ReadPolicyAsync(
                            conn,
                            tx,
                            new ResourceScopeKey(key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, key.ResourceKind),
                            token).ConfigureAwait(false);

                        if (wildcard.HasValue)
                        {
                            var initTokens = ResourceScopeKey.IsRateResource(key.ResourceKind)
                                ? ComputeBucketCapacity(wildcard.Value.LimitValue, wildcard.Value.BurstCapacity)
                                : 0.0;
                            var virtualRow = new PolicyRow(
                                Key: key,
                                LimitValue: wildcard.Value.LimitValue,
                                BurstCapacity: wildcard.Value.BurstCapacity,
                                WindowSeconds: wildcard.Value.WindowSeconds,
                                Revision: wildcard.Value.Revision,
                                EnforcementState: PolicyEnforcementState.Applied,
                                IsInheritedDefault: true,
                                InFlight: 0,
                                FrozenInFlight: 0,
                                TotalGranted: 0,
                                Tokens: initTokens,
                                LastRefillAtUtc: nowUtc);
                            row = virtualRow;
                            pendingWildcardInserts.Add(virtualRow);
                        }
                    }

                    if (row.HasValue)
                    {
                        policies[key] = row.Value;
                    }
                }

                var anyBlocked = false;
                var hasHardBlock = false;
                var primaryReason = WaitReason.None;
                var activeConstraints = new List<WaitReason>(4);
                TimeSpan? maxRateDelay = null;
                var maxRevision = PolicyRevision.Zero;
                var refilledTokensByKey = new Dictionary<ResourceScopeKey, double>(policies.Count);

                foreach (var policyRow in policies.Values)
                {
                    if (policyRow.Revision > maxRevision.Value)
                    {
                        maxRevision = new PolicyRevision(policyRow.Revision);
                    }

                    var required = demandByKey[policyRow.Key];
                    if (ResourceScopeKey.IsRateResource(policyRow.Key.ResourceKind))
                    {
                        var refilled = ComputeRefilledTokens(policyRow, nowUtc);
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
                    // Zero writes were executed — denied admission NEVER materializes wildcard rows (WP03-01)!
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
                            ExpiresAtUtc: nowUtc,
                            BlockingWaitReason: primaryReason,
                            ActiveConstraints: constraintSnapshot,
                            RetryAfterDelay: effectiveRetryDelay,
                            PolicyCatalogVersion: catalogVersion);
                    }

                    return Array.AsReadOnly(results);
                }

                // Persist newly materialized inherited-default rows ONLY now that admission succeeded!
                for (var i = 0; i < pendingWildcardInserts.Count; i++)
                {
                    var w = pendingWildcardInserts[i];
                    await InsertPolicyRowAsync(
                        conn,
                        tx,
                        w.Key,
                        w.LimitValue,
                        w.BurstCapacity,
                        w.WindowSeconds,
                        w.Revision,
                        w.EnforcementState,
                        isInheritedDefault: true,
                        w.Tokens,
                        nowTicks,
                        token).ConfigureAwait(false);
                }

                foreach (var key in sortedDemandKeys)
                {
                    if (!policies.TryGetValue(key, out _))
                    {
                        continue;
                    }

                    var qty = demandByKey[key];
                    await using var updateCmd = conn.CreateCommand();
                    updateCmd.Transaction = tx;

                    if (ResourceScopeKey.IsRateResource(key.ResourceKind))
                    {
                        var remainingTokens = Math.Max(0.0, refilledTokensByKey[key] - qty);
                        updateCmd.CommandText =
                            """
                            UPDATE cluster_resource_policy
                            SET tokens = @tokens,
                                total_granted = total_granted + @qty,
                                last_refill_at_utc = MAX(last_refill_at_utc, @now),
                                updated_at_utc = MAX(updated_at_utc, @now)
                            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                            """;
                        updateCmd.Parameters.AddWithValue("@tokens", remainingTokens);
                    }
                    else
                    {
                        updateCmd.CommandText =
                            """
                            UPDATE cluster_resource_policy
                            SET in_flight = in_flight + @qty,
                                total_granted = total_granted + @qty,
                                updated_at_utc = MAX(updated_at_utc, @now)
                            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                            """;
                    }

                    updateCmd.Parameters.AddWithValue("@qty", qty);
                    updateCmd.Parameters.AddWithValue("@now", nowTicks);
                    updateCmd.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
                    updateCmd.Parameters.AddWithValue("@sid", key.ScopeId);
                    updateCmd.Parameters.AddWithValue("@rk", (int)key.ResourceKind);
                    await updateCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                for (var p = 0; p < pendingIndices.Count; p++)
                {
                    var idx = pendingIndices[p];
                    var req = requests[idx];
                    var grantId = !string.IsNullOrEmpty(req.IdempotencyGrantId)
                        ? req.IdempotencyGrantId
                        : $"sqlite-grant-{Guid.NewGuid():N}";

                    var chargedKeys = new List<ResourceScopeKey>(expandedPerRequest[idx].Count);
                    var reqMaxRevision = 0L;
                    for (var k = 0; k < expandedPerRequest[idx].Count; k++)
                    {
                        var key = expandedPerRequest[idx][k].Key;
                        if (policies.TryGetValue(key, out var policyRow))
                        {
                            chargedKeys.Add(key);
                            if (policyRow.Revision > reqMaxRevision)
                            {
                                reqMaxRevision = policyRow.Revision;
                            }
                        }
                    }

                    var isRate = ResourceScopeKey.IsRateResource(req.ResourceKind);
                    var expiresAtUtc = nowUtc.Add(req.LeaseDuration);
                    var consumedOrReturned = isRate ? req.RequestedQuantity : 0L;
                    var scopeKeysJson = SerializeScopeKeys(chargedKeys);
                    var scopeVectorRef = canonicalVectorsPerRequest[idx];
                    var windowId = string.Create(CultureInfo.InvariantCulture, $"w-{nowUtc.ToUnixTimeSeconds()}");

                    await using var insertGrant = conn.CreateCommand();
                    insertGrant.Transaction = tx;
                    insertGrant.CommandText =
                        """
                        INSERT INTO cluster_quota_grant (
                            grant_id, resource_kind, scope_vector_ref, window_id,
                            worker_id, worker_incarnation, policy_revision, quota_epoch,
                            granted, consumed_or_returned, expires_at_utc, safe_reclaim_state,
                            scope_keys_json, granted_qty, returned_qty, state, created_at_utc
                        ) VALUES (
                            @gid, @rk, @svRef, @win,
                            @wid, @winc, @rev, 1,
                            @qty, @ret, @exp, @state,
                            @keysJson, @qty, @ret, @state, @now
                        );
                        """;
                    insertGrant.Parameters.AddWithValue("@gid", grantId);
                    insertGrant.Parameters.AddWithValue("@rk", (int)req.ResourceKind);
                    insertGrant.Parameters.AddWithValue("@svRef", scopeVectorRef);
                    insertGrant.Parameters.AddWithValue("@win", windowId);
                    insertGrant.Parameters.AddWithValue("@wid", req.WorkerId.Value);
                    insertGrant.Parameters.AddWithValue("@winc", req.WorkerIncarnation);
                    insertGrant.Parameters.AddWithValue("@rev", reqMaxRevision);
                    insertGrant.Parameters.AddWithValue("@qty", req.RequestedQuantity);
                    insertGrant.Parameters.AddWithValue("@ret", consumedOrReturned);
                    insertGrant.Parameters.AddWithValue("@exp", expiresAtUtc.UtcTicks);
                    insertGrant.Parameters.AddWithValue("@state", (int)QuotaGrantState.Active);
                    insertGrant.Parameters.AddWithValue("@keysJson", scopeKeysJson);
                    insertGrant.Parameters.AddWithValue("@now", nowTicks);
                    await insertGrant.ExecuteNonQueryAsync(token).ConfigureAwait(false);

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

                return Array.AsReadOnly(results);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<long> ReleaseConcurrencyGrantAsync(
        string grantId,
        long quantity,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(quantity);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var grant = await ReadGrantAsync(conn, tx, grantId.Trim(), token).ConfigureAwait(false);
                if (grant is null ||
                    ResourceScopeKey.IsRateResource(grant.ResourceKind) ||
                    grant.State != QuotaGrantState.Active)
                {
                    return 0L;
                }

                var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);
                var delta = Math.Min(quantity, remaining);
                if (delta <= 0)
                {
                    return 0L;
                }

                var newReturned = grant.ReturnedQuantity + delta;
                var newState = newReturned >= grant.GrantedQuantity ? QuotaGrantState.Released : QuotaGrantState.Active;
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

                await using (var updateGrant = conn.CreateCommand())
                {
                    updateGrant.Transaction = tx;
                    updateGrant.CommandText =
                        """
                        UPDATE cluster_quota_grant
                        SET returned_qty = @ret,
                            consumed_or_returned = @ret,
                            state = @state,
                            safe_reclaim_state = @state
                        WHERE grant_id = @gid;
                        """;
                    updateGrant.Parameters.AddWithValue("@ret", newReturned);
                    updateGrant.Parameters.AddWithValue("@state", (int)newState);
                    updateGrant.Parameters.AddWithValue("@gid", grant.GrantId);
                    await updateGrant.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                for (var i = 0; i < grant.ScopeKeys.Count; i++)
                {
                    var key = grant.ScopeKeys[i];
                    await using var updatePolicy = conn.CreateCommand();
                    updatePolicy.Transaction = tx;
                    updatePolicy.CommandText =
                        """
                        UPDATE cluster_resource_policy
                        SET in_flight = MAX(0, in_flight - @delta),
                            enforcement_state = CASE
                                WHEN enforcement_state = @draining
                                     AND (MAX(0, in_flight - @delta) + frozen_in_flight) <= limit_value
                                    THEN @satisfied
                                ELSE enforcement_state
                            END,
                            updated_at_utc = MAX(updated_at_utc, @now)
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;

                        DELETE FROM cluster_resource_policy
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk
                          AND is_inherited_default = 1
                          AND in_flight = 0
                          AND frozen_in_flight = 0;
                        """;
                    updatePolicy.Parameters.AddWithValue("@delta", delta);
                    updatePolicy.Parameters.AddWithValue("@draining", (int)PolicyEnforcementState.Draining);
                    updatePolicy.Parameters.AddWithValue("@satisfied", (int)PolicyEnforcementState.Satisfied);
                    updatePolicy.Parameters.AddWithValue("@now", nowTicks);
                    updatePolicy.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
                    updatePolicy.Parameters.AddWithValue("@sid", key.ScopeId);
                    updatePolicy.Parameters.AddWithValue("@rk", (int)key.ResourceKind);
                    await updatePolicy.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return delta;
            },
            ct).ConfigureAwait(false);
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

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var activeGrants = new List<GrantRow>();
                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                               granted_qty, returned_qty, state, expires_at_utc, scope_keys_json
                        FROM cluster_quota_grant
                        WHERE worker_id = @wid
                          AND worker_incarnation = @winc
                          AND state = @active
                        ORDER BY grant_id;
                        """;
                    cmd.Parameters.AddWithValue("@wid", workerId.Value);
                    cmd.Parameters.AddWithValue("@winc", workerIncarnation);
                    cmd.Parameters.AddWithValue("@active", (int)QuotaGrantState.Active);

                    await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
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

                    await using var freezeGrantCmd = conn.CreateCommand();
                    freezeGrantCmd.Transaction = tx;
                    freezeGrantCmd.CommandText =
                        """
                        UPDATE cluster_quota_grant
                        SET state = @frozen,
                            safe_reclaim_state = @frozen
                        WHERE grant_id = @gid;
                        """;
                    freezeGrantCmd.Parameters.AddWithValue("@frozen", (int)QuotaGrantState.Frozen);
                    freezeGrantCmd.Parameters.AddWithValue("@gid", grant.GrantId);
                    await freezeGrantCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                foreach (var kvp in freezeDeltaByKey)
                {
                    await using var updatePolicy = conn.CreateCommand();
                    updatePolicy.Transaction = tx;
                    updatePolicy.CommandText =
                        """
                        UPDATE cluster_resource_policy
                        SET in_flight = MAX(0, in_flight - @delta),
                            frozen_in_flight = frozen_in_flight + @delta,
                            updated_at_utc = MAX(updated_at_utc, @now)
                        WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                        """;
                    updatePolicy.Parameters.AddWithValue("@delta", kvp.Value);
                    updatePolicy.Parameters.AddWithValue("@now", nowTicks);
                    updatePolicy.Parameters.AddWithValue("@sk", (int)kvp.Key.ScopeKind);
                    updatePolicy.Parameters.AddWithValue("@sid", kvp.Key.ScopeId);
                    updatePolicy.Parameters.AddWithValue("@rk", (int)kvp.Key.ResourceKind);
                    await updatePolicy.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return activeGrants.Count;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var grant = await ReadGrantAsync(conn, tx, grantId.Trim(), token).ConfigureAwait(false);
                if (grant is null || grant.State != QuotaGrantState.Frozen)
                {
                    return false;
                }

                var remaining = Math.Max(0L, grant.GrantedQuantity - grant.ReturnedQuantity);
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

                await using (var updateGrant = conn.CreateCommand())
                {
                    updateGrant.Transaction = tx;
                    updateGrant.CommandText =
                        """
                        UPDATE cluster_quota_grant
                        SET returned_qty = granted_qty,
                            consumed_or_returned = granted_qty,
                            state = @confirmed,
                            safe_reclaim_state = @confirmed
                        WHERE grant_id = @gid;
                        """;
                    updateGrant.Parameters.AddWithValue("@confirmed", (int)QuotaGrantState.ConfirmedStopped);
                    updateGrant.Parameters.AddWithValue("@gid", grant.GrantId);
                    await updateGrant.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                if (remaining > 0)
                {
                    var pruneInherited = !ResourceScopeKey.IsRateResource(grant.ResourceKind);
                    for (var i = 0; i < grant.ScopeKeys.Count; i++)
                    {
                        var key = grant.ScopeKeys[i];
                        await using var updatePolicy = conn.CreateCommand();
                        updatePolicy.Transaction = tx;
                        updatePolicy.CommandText = pruneInherited
                            ? """
                              UPDATE cluster_resource_policy
                              SET frozen_in_flight = MAX(0, frozen_in_flight - @delta),
                                  enforcement_state = CASE
                                      WHEN enforcement_state = @draining
                                           AND (in_flight + MAX(0, frozen_in_flight - @delta)) <= limit_value
                                          THEN @satisfied
                                      ELSE enforcement_state
                                  END,
                                  updated_at_utc = MAX(updated_at_utc, @now)
                              WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;

                              DELETE FROM cluster_resource_policy
                              WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk
                                AND is_inherited_default = 1
                                AND in_flight = 0
                                AND frozen_in_flight = 0;
                              """
                            : """
                              UPDATE cluster_resource_policy
                              SET frozen_in_flight = MAX(0, frozen_in_flight - @delta),
                                  enforcement_state = CASE
                                      WHEN enforcement_state = @draining
                                           AND (in_flight + MAX(0, frozen_in_flight - @delta)) <= limit_value
                                          THEN @satisfied
                                      ELSE enforcement_state
                                  END,
                                  updated_at_utc = MAX(updated_at_utc, @now)
                              WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                              """;
                        updatePolicy.Parameters.AddWithValue("@delta", remaining);
                        updatePolicy.Parameters.AddWithValue("@draining", (int)PolicyEnforcementState.Draining);
                        updatePolicy.Parameters.AddWithValue("@satisfied", (int)PolicyEnforcementState.Satisfied);
                        updatePolicy.Parameters.AddWithValue("@now", nowTicks);
                        updatePolicy.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
                        updatePolicy.Parameters.AddWithValue("@sid", key.ScopeId);
                        updatePolicy.Parameters.AddWithValue("@rk", (int)key.ResourceKind);
                        await updatePolicy.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }
                }

                return true;
            },
            ct).ConfigureAwait(false);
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

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                var catalogVersion = await ReadCatalogVersionAsync(conn, tx, token).ConfigureAwait(false);
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                           granted_qty, returned_qty, state, expires_at_utc, scope_keys_json
                    FROM cluster_quota_grant
                    WHERE worker_id = @wid
                      AND (@winc IS NULL OR worker_incarnation = @winc)
                      AND (@state IS NULL OR state = @state)
                    ORDER BY created_at_utc, grant_id;
                    """;
                cmd.Parameters.AddWithValue("@wid", workerId.Value);
                cmd.Parameters.AddWithValue("@winc", workerIncarnation.HasValue ? workerIncarnation.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@state", state.HasValue ? (int)state.Value : DBNull.Value);

                var list = new List<QuotaGrantRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(ReadGrantRow(reader).ToRecord(catalogVersion));
                }

                return (IReadOnlyList<QuotaGrantRecord>)Array.AsReadOnly(list.ToArray());
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        var key = new ResourceScopeKey(policy.ScopeKind, policy.ScopeId, policy.ResourceKind);
        var isWildcard = string.Equals(key.ScopeId, ResourceScopeKey.DefaultWildcardScopeId, StringComparison.Ordinal);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowUtc = _timeProvider.GetUtcNow();
                var nowTicks = nowUtc.UtcTicks;
                var isRate = ResourceScopeKey.IsRateResource(policy.ResourceKind);
                var nextCap = ComputeBucketCapacity(policy.Limit, policy.BurstCapacity);

                if (isWildcard)
                {
                    var existingTemplate = await ReadPolicyAsync(conn, tx, key, token).ConfigureAwait(false);
                    if (existingTemplate.HasValue && policy.Revision.Value < existingTemplate.Value.Revision)
                    {
                        throw new InvalidOperationException(
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existingTemplate.Value.Revision}."));
                    }

                    var inheritedChildren = new List<PolicyRow>();
                    await using (var selCmd = conn.CreateCommand())
                    {
                        selCmd.Transaction = tx;
                        selCmd.CommandText =
                            """
                            SELECT scope_kind, scope_id, resource_kind,
                                   limit_value, burst_capacity, window_seconds, revision,
                                   enforcement_state, is_inherited_default, in_flight, frozen_in_flight,
                                   total_granted, tokens, last_refill_at_utc
                            FROM cluster_resource_policy
                            WHERE scope_kind = @sk
                              AND resource_kind = @rk
                              AND is_inherited_default = 1
                            ORDER BY scope_id;
                            """;
                        selCmd.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
                        selCmd.Parameters.AddWithValue("@rk", (int)key.ResourceKind);
                        await using var reader = await selCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                        while (await reader.ReadAsync(token).ConfigureAwait(false))
                        {
                            inheritedChildren.Add(ReadPolicyRow(reader));
                        }
                    }

                    var templateState = existingTemplate.HasValue ? PolicyEnforcementState.Satisfied : PolicyEnforcementState.Applied;

                    for (var i = 0; i < inheritedChildren.Count; i++)
                    {
                        var child = inheritedChildren[i];
                        var occupied = checked(child.InFlight + child.FrozenInFlight);
                        if (!isRate && occupied == 0)
                        {
                            await using var delCmd = conn.CreateCommand();
                            delCmd.Transaction = tx;
                            delCmd.CommandText =
                                "DELETE FROM cluster_resource_policy WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;";
                            delCmd.Parameters.AddWithValue("@sk", (int)child.Key.ScopeKind);
                            delCmd.Parameters.AddWithValue("@sid", child.Key.ScopeId);
                            delCmd.Parameters.AddWithValue("@rk", (int)child.Key.ResourceKind);
                            await delCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                            continue;
                        }

                        var childTokens = child.Tokens;
                        if (isRate)
                        {
                            var refilled = ComputeRefilledTokens(child, nowUtc);
                            childTokens = Math.Min(refilled, nextCap);
                        }

                        var childState = !isRate && occupied > policy.Limit
                            ? PolicyEnforcementState.Draining
                            : PolicyEnforcementState.Satisfied;
                        if (childState == PolicyEnforcementState.Draining)
                        {
                            templateState = PolicyEnforcementState.Draining;
                        }

                        await using var updChild = conn.CreateCommand();
                        updChild.Transaction = tx;
                        updChild.CommandText =
                            """
                            UPDATE cluster_resource_policy
                            SET limit_value = @limit,
                                burst_capacity = @burst,
                                window_seconds = @win,
                                revision = MAX(revision, @rev),
                                enforcement_state = @state,
                                tokens = @tokens,
                                last_refill_at_utc = MAX(last_refill_at_utc, @now),
                                updated_at_utc = MAX(updated_at_utc, @now)
                            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
                            """;
                        updChild.Parameters.AddWithValue("@limit", policy.Limit);
                        updChild.Parameters.AddWithValue("@burst", policy.BurstCapacity);
                        updChild.Parameters.AddWithValue("@win", policy.WindowSeconds);
                        updChild.Parameters.AddWithValue("@rev", policy.Revision.Value);
                        updChild.Parameters.AddWithValue("@state", (int)childState);
                        updChild.Parameters.AddWithValue("@tokens", childTokens);
                        updChild.Parameters.AddWithValue("@now", nowTicks);
                        updChild.Parameters.AddWithValue("@sk", (int)child.Key.ScopeKind);
                        updChild.Parameters.AddWithValue("@sid", child.Key.ScopeId);
                        updChild.Parameters.AddWithValue("@rk", (int)child.Key.ResourceKind);
                        await updChild.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    }

                    var templateTokens = isRate
                        ? (existingTemplate.HasValue ? Math.Min(ComputeRefilledTokens(existingTemplate.Value, nowUtc), nextCap) : nextCap)
                        : 0.0;

                    if (existingTemplate.HasValue)
                    {
                        await UpdatePolicyRowAsync(
                            conn,
                            tx,
                            key,
                            policy.Limit,
                            policy.BurstCapacity,
                            policy.WindowSeconds,
                            policy.Revision.Value,
                            templateState,
                            isInheritedDefault: false,
                            templateTokens,
                            nowTicks,
                            token).ConfigureAwait(false);
                    }
                    else
                    {
                        await InsertPolicyRowAsync(
                            conn,
                            tx,
                            key,
                            policy.Limit,
                            policy.BurstCapacity,
                            policy.WindowSeconds,
                            policy.Revision.Value,
                            templateState,
                            isInheritedDefault: false,
                            templateTokens,
                            nowTicks,
                            token).ConfigureAwait(false);
                    }

                    await BumpCatalogVersionAsync(conn, tx, nowTicks, token).ConfigureAwait(false);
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

                var existing = await ReadPolicyAsync(conn, tx, key, token).ConfigureAwait(false);
                if (existing.HasValue)
                {
                    if (!existing.Value.IsInheritedDefault && policy.Revision.Value < existing.Value.Revision)
                    {
                        throw new InvalidOperationException(
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Stale PolicyRevision {policy.Revision.Value} rejected for {key.ScopeKind}/{key.ScopeId}/{key.ResourceKind}; active revision is {existing.Value.Revision}."));
                    }

                    var nextTokens = existing.Value.Tokens;
                    if (isRate)
                    {
                        var refilled = ComputeRefilledTokens(existing.Value, nowUtc);
                        nextTokens = Math.Min(refilled, nextCap);
                    }

                    var effectiveOccupied = checked(existing.Value.InFlight + existing.Value.FrozenInFlight);
                    var nextState = !isRate && effectiveOccupied > policy.Limit
                        ? PolicyEnforcementState.Draining
                        : PolicyEnforcementState.Satisfied;

                    await UpdatePolicyRowAsync(
                        conn,
                        tx,
                        key,
                        policy.Limit,
                        policy.BurstCapacity,
                        policy.WindowSeconds,
                        policy.Revision.Value,
                        nextState,
                        isInheritedDefault: false,
                        nextTokens,
                        nowTicks,
                        token).ConfigureAwait(false);

                    await BumpCatalogVersionAsync(conn, tx, nowTicks, token).ConfigureAwait(false);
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

                var initTokens = isRate ? nextCap : 0.0;
                await InsertPolicyRowAsync(
                    conn,
                    tx,
                    key,
                    policy.Limit,
                    policy.BurstCapacity,
                    policy.WindowSeconds,
                    policy.Revision.Value,
                    PolicyEnforcementState.Applied,
                    isInheritedDefault: false,
                    initTokens,
                    nowTicks,
                    token).ConfigureAwait(false);

                await BumpCatalogVersionAsync(conn, tx, nowTicks, token).ConfigureAwait(false);
                return new ResourcePolicy(
                    key.ScopeKind,
                    key.ScopeId,
                    key.ResourceKind,
                    policy.Limit,
                    policy.BurstCapacity,
                    policy.WindowSeconds,
                    policy.Revision,
                    PolicyEnforcementState.Applied);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicy?> GetPolicyAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                var row = await ReadPolicyAsync(conn, tx, key, token).ConfigureAwait(false);
                if (!row.HasValue)
                {
                    return null;
                }

                return new ResourcePolicy(
                    row.Value.Key.ScopeKind,
                    row.Value.Key.ScopeId,
                    row.Value.Key.ResourceKind,
                    row.Value.LimitValue,
                    row.Value.BurstCapacity,
                    row.Value.WindowSeconds,
                    new PolicyRevision(row.Value.Revision),
                    row.Value.EnforcementState);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(
        ResourceScopeKind? scopeKind = null,
        CancellationToken ct = default)
    {
        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT scope_kind, scope_id, resource_kind, limit_value, burst_capacity,
                           window_seconds, revision, enforcement_state
                    FROM cluster_resource_policy
                    WHERE (@sk IS NULL OR scope_kind = @sk)
                    ORDER BY scope_kind, scope_id, resource_kind;
                    """;
                cmd.Parameters.AddWithValue("@sk", scopeKind.HasValue ? (int)scopeKind.Value : DBNull.Value);

                var list = new List<ResourcePolicy>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(new ResourcePolicy(
                        (ResourceScopeKind)reader.GetInt32(0),
                        reader.GetString(1),
                        (ResourceKind)reader.GetInt32(2),
                        reader.GetInt64(3),
                        reader.GetInt64(4),
                        reader.GetInt32(5),
                        new PolicyRevision(reader.GetInt64(6)),
                        (PolicyEnforcementState)reader.GetInt32(7)));
                }

                return (IReadOnlyList<ResourcePolicy>)Array.AsReadOnly(list.ToArray());
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default)
    {
        var key = new ResourceScopeKey(scopeKind, scopeId, resourceKind);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                var row = await ReadPolicyAsync(conn, tx, key, token).ConfigureAwait(false);
                if (!row.HasValue && ResourceScopeKey.IsSnapshotWildcardEligible(key.ScopeKind, key.ScopeId))
                {
                    var template = await ReadPolicyAsync(
                        conn,
                        tx,
                        new ResourceScopeKey(key.ScopeKind, ResourceScopeKey.DefaultWildcardScopeId, key.ResourceKind),
                        token).ConfigureAwait(false);
                    if (template.HasValue)
                    {
                        var tpl = template.Value;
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
                    var refilled = ComputeRefilledTokens(r, _timeProvider.GetUtcNow());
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
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default)
    {
        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) => await ReadCatalogVersionAsync(conn, tx, token).ConfigureAwait(false),
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }

    private static async ValueTask<long> ReadCatalogVersionAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT catalog_version FROM cluster_resource_policy_meta WHERE meta_key = 1;";
        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is null ? 0L : Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask BumpCatalogVersionAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT INTO cluster_resource_policy_meta (meta_key, catalog_version, updated_at_utc)
            VALUES (1, 1, @now)
            ON CONFLICT (meta_key) DO UPDATE SET
                catalog_version = cluster_resource_policy_meta.catalog_version + 1,
                updated_at_utc = @now;
            """;
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<PolicyRow?> ReadPolicyAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        ResourceScopeKey key,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT scope_kind, scope_id, resource_kind,
                   limit_value, burst_capacity, window_seconds, revision,
                   enforcement_state, is_inherited_default, in_flight, frozen_in_flight,
                   total_granted, tokens, last_refill_at_utc
            FROM cluster_resource_policy
            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
            """;
        cmd.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
        cmd.Parameters.AddWithValue("@sid", key.ScopeId);
        cmd.Parameters.AddWithValue("@rk", (int)key.ResourceKind);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPolicyRow(reader) : null;
    }

    private static PolicyRow ReadPolicyRow(SqliteDataReader reader) => new(
        Key: new ResourceScopeKey(
            (ResourceScopeKind)reader.GetInt32(0),
            reader.GetString(1),
            (ResourceKind)reader.GetInt32(2)),
        LimitValue: reader.GetInt64(3),
        BurstCapacity: reader.GetInt64(4),
        WindowSeconds: reader.GetInt32(5),
        Revision: reader.GetInt64(6),
        EnforcementState: (PolicyEnforcementState)reader.GetInt32(7),
        IsInheritedDefault: reader.GetInt32(8) != 0,
        InFlight: reader.GetInt64(9),
        FrozenInFlight: reader.GetInt64(10),
        TotalGranted: reader.GetInt64(11),
        Tokens: reader.GetDouble(12),
        LastRefillAtUtc: new DateTimeOffset(reader.GetInt64(13), TimeSpan.Zero));

    private static async ValueTask InsertPolicyRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        ResourceScopeKey key,
        long limit,
        long burst,
        int windowSeconds,
        long revision,
        PolicyEnforcementState state,
        bool isInheritedDefault,
        double initialTokens,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            INSERT OR IGNORE INTO cluster_resource_policy (
                scope_kind, scope_id, resource_kind,
                limit_value, burst_capacity, window_seconds,
                revision, enforcement_state, is_inherited_default,
                in_flight, frozen_in_flight, total_granted,
                tokens, last_refill_at_utc, updated_at_utc
            ) VALUES (
                @sk, @sid, @rk,
                @limit, @burst, @win,
                @rev, @state, @inherited,
                0, 0, 0,
                @tokens, @now, @now
            );
            """;
        cmd.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
        cmd.Parameters.AddWithValue("@sid", key.ScopeId);
        cmd.Parameters.AddWithValue("@rk", (int)key.ResourceKind);
        cmd.Parameters.AddWithValue("@limit", limit);
        cmd.Parameters.AddWithValue("@burst", burst);
        cmd.Parameters.AddWithValue("@win", windowSeconds);
        cmd.Parameters.AddWithValue("@rev", revision);
        cmd.Parameters.AddWithValue("@state", (int)state);
        cmd.Parameters.AddWithValue("@inherited", isInheritedDefault ? 1 : 0);
        cmd.Parameters.AddWithValue("@tokens", initialTokens);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdatePolicyRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        ResourceScopeKey key,
        long limit,
        long burst,
        int windowSeconds,
        long revision,
        PolicyEnforcementState state,
        bool isInheritedDefault,
        double tokens,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            UPDATE cluster_resource_policy
            SET limit_value = @limit,
                burst_capacity = @burst,
                window_seconds = @win,
                revision = @rev,
                enforcement_state = @state,
                is_inherited_default = @inherited,
                tokens = @tokens,
                last_refill_at_utc = MAX(last_refill_at_utc, @now),
                updated_at_utc = MAX(updated_at_utc, @now)
            WHERE scope_kind = @sk AND scope_id = @sid AND resource_kind = @rk;
            """;
        cmd.Parameters.AddWithValue("@limit", limit);
        cmd.Parameters.AddWithValue("@burst", burst);
        cmd.Parameters.AddWithValue("@win", windowSeconds);
        cmd.Parameters.AddWithValue("@rev", revision);
        cmd.Parameters.AddWithValue("@state", (int)state);
        cmd.Parameters.AddWithValue("@inherited", isInheritedDefault ? 1 : 0);
        cmd.Parameters.AddWithValue("@tokens", tokens);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@sk", (int)key.ScopeKind);
        cmd.Parameters.AddWithValue("@sid", key.ScopeId);
        cmd.Parameters.AddWithValue("@rk", (int)key.ResourceKind);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<GrantRow?> ReadGrantAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string grantId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT grant_id, resource_kind, scope_vector_ref, worker_id, worker_incarnation, policy_revision,
                   granted_qty, returned_qty, state, expires_at_utc, scope_keys_json
            FROM cluster_quota_grant
            WHERE grant_id = @gid;
            """;
        cmd.Parameters.AddWithValue("@gid", grantId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadGrantRow(reader) : null;
    }

    private static GrantRow ReadGrantRow(SqliteDataReader reader) => new(
        GrantId: reader.GetString(0),
        ResourceKind: (ResourceKind)reader.GetInt32(1),
        ScopeVectorRef: reader.GetString(2),
        WorkerId: new WorkerId(reader.GetString(3)),
        WorkerIncarnation: reader.GetInt64(4),
        PolicyRevision: reader.GetInt64(5),
        GrantedQuantity: reader.GetInt64(6),
        ReturnedQuantity: reader.GetInt64(7),
        State: (QuotaGrantState)reader.GetInt32(8),
        ExpiresAtUtc: new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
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
        public QuotaGrantRecord ToRecord(long catalogVersion) => new(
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
            RetryAfterDelay: null,
            PolicyCatalogVersion: catalogVersion);
    }
}
