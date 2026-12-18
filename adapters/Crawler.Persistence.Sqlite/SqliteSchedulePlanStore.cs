using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="ISchedulePlanStore"/> guaranteeing atomic single-transaction
/// <c>(plan_id, scheduled_fire_utc)</c> occurrence uniqueness, <see cref="OverlapPolicy"/> enforcement,
/// and <c>runtime_run</c> creation under <c>BEGIN IMMEDIATE</c> (TECHNICAL-SPEC.md §8.3, P17).
/// </summary>
public sealed class SqliteSchedulePlanStore : ISchedulePlanStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a standalone <see cref="SqliteSchedulePlanStore"/> owning its SQLite WAL write gate.
    /// </summary>
    public SqliteSchedulePlanStore(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
    {
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal SqliteSchedulePlanStore(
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
    public async ValueTask<SchedulePlan?> TryCreatePlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        ValidatePlan(plan);

        var solutionId = plan.SolutionId is { IsValid: true } sol ? sol : new SolutionId("default");
        var packageId = string.IsNullOrWhiteSpace(plan.PackageId) ? plan.SpiderId.Value : plan.PackageId.Trim();
        var packageVersion = string.IsNullOrWhiteSpace(plan.PackageVersion) ? "1.0.0" : plan.PackageVersion.Trim();
        var spiderHash = string.IsNullOrWhiteSpace(plan.SpiderVersionHash) ? "plan-pinned" : plan.SpiderVersionHash.Trim();
        var excludedJson = SerializeExcludedDates(plan.ExcludedDates);
        long? intervalTicks = plan.Interval.HasValue ? plan.Interval.Value.Ticks : null;
        double? intervalSec = plan.Interval.HasValue ? plan.Interval.Value.TotalSeconds : null;

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                await using var insertCmd = conn.CreateCommand();
                insertCmd.Transaction = tx;
                insertCmd.CommandText =
                    """
                    INSERT OR IGNORE INTO runtime_plan (
                        plan_id, tenant_id, solution_id, spider_id,
                        spider_version_hash, package_id, package_version,
                        schedule_kind, cron_expression, interval_ticks, interval_seconds,
                        time_zone_id, excluded_dates_json, enabled,
                        misfire_policy, overlap_policy, max_catchup_count,
                        revision, next_fire_at_utc, next_fire_utc, last_fire_utc,
                        one_shot_at_utc, active_run_id, entry_operation_name, entry_input_json, updated_at_utc
                    ) VALUES (
                        @pid, @tid, @solId, @spId,
                        @spHash, @pkgId, @pkgVer,
                        @kind, @cron, @intTicks, @intSec,
                        @tz, @excl, @enabled,
                        @misfire, @overlap, @maxCatch,
                        @rev, @nextFire, @nextFire, @lastFire,
                        @oneShot, @activeRun, @entryOp, @entryInput, @now
                    );
                    """;
                insertCmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
                insertCmd.Parameters.AddWithValue("@tid", plan.TenantId.Value);
                insertCmd.Parameters.AddWithValue("@solId", solutionId.Value);
                insertCmd.Parameters.AddWithValue("@spId", plan.SpiderId.Value);
                insertCmd.Parameters.AddWithValue("@spHash", spiderHash);
                insertCmd.Parameters.AddWithValue("@pkgId", packageId);
                insertCmd.Parameters.AddWithValue("@pkgVer", packageVersion);
                insertCmd.Parameters.AddWithValue("@kind", (int)plan.ScheduleKind);
                insertCmd.Parameters.AddWithValue("@cron", (object?)plan.CronExpression ?? DBNull.Value);
                insertCmd.Parameters.AddWithValue("@intTicks", intervalTicks.HasValue ? intervalTicks.Value : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@intSec", intervalSec.HasValue ? intervalSec.Value : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@tz", plan.TimeZoneId);
                insertCmd.Parameters.AddWithValue("@excl", excludedJson);
                insertCmd.Parameters.AddWithValue("@enabled", plan.Enabled ? 1 : 0);
                insertCmd.Parameters.AddWithValue("@misfire", (int)plan.MisfirePolicy);
                insertCmd.Parameters.AddWithValue("@overlap", (int)plan.OverlapPolicy);
                insertCmd.Parameters.AddWithValue("@maxCatch", plan.MaxCatchUpCount);
                insertCmd.Parameters.AddWithValue("@rev", plan.Revision.Value);
                insertCmd.Parameters.AddWithValue("@nextFire", plan.NextFireUtc.HasValue ? plan.NextFireUtc.Value.UtcTicks : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@lastFire", plan.LastFireUtc.HasValue ? plan.LastFireUtc.Value.UtcTicks : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@oneShot", plan.OneShotAtUtc.HasValue ? plan.OneShotAtUtc.Value.UtcTicks : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@activeRun", plan.ActiveRunId is { IsValid: true } ar ? ar.Value : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@entryOp", (object?)plan.EntryOperationName ?? DBNull.Value);
                insertCmd.Parameters.AddWithValue("@entryInput", (object?)plan.EntryInputJson ?? DBNull.Value);
                insertCmd.Parameters.AddWithValue("@now", nowTicks);

                var inserted = await insertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                if (inserted == 0)
                {
                    return (SchedulePlan?)null;
                }

                return plan with
                {
                    SolutionId = solutionId,
                    PackageId = packageId,
                    PackageVersion = packageVersion,
                    SpiderVersionHash = spiderHash,
                };
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<SchedulePlan> UpsertPlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        ValidatePlan(plan);

        var solutionId = plan.SolutionId is { IsValid: true } sol ? sol : new SolutionId("default");
        var packageId = string.IsNullOrWhiteSpace(plan.PackageId) ? plan.SpiderId.Value : plan.PackageId.Trim();
        var packageVersion = string.IsNullOrWhiteSpace(plan.PackageVersion) ? "1.0.0" : plan.PackageVersion.Trim();
        var spiderHash = string.IsNullOrWhiteSpace(plan.SpiderVersionHash) ? "plan-pinned" : plan.SpiderVersionHash.Trim();
        var excludedJson = SerializeExcludedDates(plan.ExcludedDates);
        long? intervalTicks = plan.Interval.HasValue ? plan.Interval.Value.Ticks : null;
        double? intervalSec = plan.Interval.HasValue ? plan.Interval.Value.TotalSeconds : null;

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                long? existingRevision = null;
                string? existingActiveRunId = null;
                string? existingTenantId = null;

                await using (var checkCmd = conn.CreateCommand())
                {
                    checkCmd.Transaction = tx;
                    checkCmd.CommandText = "SELECT revision, active_run_id, tenant_id FROM runtime_plan WHERE plan_id = @pid;";
                    checkCmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
                    await using var reader = await checkCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        existingRevision = reader.GetInt64(0);
                        existingActiveRunId = reader.IsDBNull(1) ? null : reader.GetString(1);
                        existingTenantId = reader.GetString(2);
                    }
                }

                if (!string.IsNullOrEmpty(existingTenantId) &&
                    !string.Equals(existingTenantId, plan.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException(
                        $"SchedulePlan '{plan.PlanId.Value}' belongs to a different tenant and cannot be reassigned.");
                }

                if (existingRevision.HasValue && plan.Revision.Value < existingRevision.Value)
                {
                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"Stale SchedulePlan revision {plan.Revision.Value} rejected for plan '{plan.PlanId.Value}'; active revision is {existingRevision.Value}."));
                }

                var effectiveActiveRunId = plan.ActiveRunId is { IsValid: true } explicitRun
                    ? explicitRun.Value
                    : existingActiveRunId;
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

                await using (var upsertCmd = conn.CreateCommand())
                {
                    upsertCmd.Transaction = tx;
                    upsertCmd.CommandText =
                        """
                        INSERT INTO runtime_plan (
                            plan_id, tenant_id, solution_id, spider_id,
                            spider_version_hash, package_id, package_version,
                            schedule_kind, cron_expression, interval_ticks, interval_seconds,
                            time_zone_id, excluded_dates_json, enabled,
                            misfire_policy, overlap_policy, max_catchup_count,
                            revision, next_fire_at_utc, next_fire_utc, last_fire_utc,
                            one_shot_at_utc, active_run_id, entry_operation_name, entry_input_json, updated_at_utc
                        ) VALUES (
                            @pid, @tid, @solId, @spId,
                            @spHash, @pkgId, @pkgVer,
                            @kind, @cron, @intTicks, @intSec,
                            @tz, @excl, @enabled,
                            @misfire, @overlap, @maxCatch,
                            @rev, @nextFire, @nextFire, @lastFire,
                            @oneShot, @activeRun, @entryOp, @entryInput, @now
                        )
                        ON CONFLICT (plan_id) DO UPDATE SET
                            solution_id = excluded.solution_id,
                            spider_id = excluded.spider_id,
                            spider_version_hash = excluded.spider_version_hash,
                            package_id = excluded.package_id,
                            package_version = excluded.package_version,
                            schedule_kind = excluded.schedule_kind,
                            cron_expression = excluded.cron_expression,
                            interval_ticks = excluded.interval_ticks,
                            interval_seconds = excluded.interval_seconds,
                            time_zone_id = excluded.time_zone_id,
                            excluded_dates_json = excluded.excluded_dates_json,
                            enabled = excluded.enabled,
                            misfire_policy = excluded.misfire_policy,
                            overlap_policy = excluded.overlap_policy,
                            max_catchup_count = excluded.max_catchup_count,
                            revision = excluded.revision,
                            next_fire_at_utc = excluded.next_fire_at_utc,
                            next_fire_utc = excluded.next_fire_utc,
                            last_fire_utc = excluded.last_fire_utc,
                            one_shot_at_utc = excluded.one_shot_at_utc,
                            active_run_id = excluded.active_run_id,
                            entry_operation_name = excluded.entry_operation_name,
                            entry_input_json = excluded.entry_input_json,
                            updated_at_utc = excluded.updated_at_utc;
                        """;
                    upsertCmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
                    upsertCmd.Parameters.AddWithValue("@tid", plan.TenantId.Value);
                    upsertCmd.Parameters.AddWithValue("@solId", solutionId.Value);
                    upsertCmd.Parameters.AddWithValue("@spId", plan.SpiderId.Value);
                    upsertCmd.Parameters.AddWithValue("@spHash", spiderHash);
                    upsertCmd.Parameters.AddWithValue("@pkgId", packageId);
                    upsertCmd.Parameters.AddWithValue("@pkgVer", packageVersion);
                    upsertCmd.Parameters.AddWithValue("@kind", (int)plan.ScheduleKind);
                    upsertCmd.Parameters.AddWithValue("@cron", (object?)plan.CronExpression ?? DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@intTicks", intervalTicks.HasValue ? intervalTicks.Value : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@intSec", intervalSec.HasValue ? intervalSec.Value : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@tz", plan.TimeZoneId);
                    upsertCmd.Parameters.AddWithValue("@excl", excludedJson);
                    upsertCmd.Parameters.AddWithValue("@enabled", plan.Enabled ? 1 : 0);
                    upsertCmd.Parameters.AddWithValue("@misfire", (int)plan.MisfirePolicy);
                    upsertCmd.Parameters.AddWithValue("@overlap", (int)plan.OverlapPolicy);
                    upsertCmd.Parameters.AddWithValue("@maxCatch", plan.MaxCatchUpCount);
                    upsertCmd.Parameters.AddWithValue("@rev", plan.Revision.Value);
                    upsertCmd.Parameters.AddWithValue("@nextFire", plan.NextFireUtc.HasValue ? plan.NextFireUtc.Value.UtcTicks : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@lastFire", plan.LastFireUtc.HasValue ? plan.LastFireUtc.Value.UtcTicks : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@oneShot", plan.OneShotAtUtc.HasValue ? plan.OneShotAtUtc.Value.UtcTicks : DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@activeRun", (object?)effectiveActiveRunId ?? DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@entryOp", (object?)plan.EntryOperationName ?? DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@entryInput", (object?)plan.EntryInputJson ?? DBNull.Value);
                    upsertCmd.Parameters.AddWithValue("@now", nowTicks);
                    await upsertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return plan with
                {
                    SolutionId = solutionId,
                    PackageId = packageId,
                    PackageVersion = packageVersion,
                    SpiderVersionHash = spiderHash,
                    ActiveRunId = !string.IsNullOrWhiteSpace(effectiveActiveRunId) ? new RunId(effectiveActiveRunId) : null,
                };
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default)
    {
        if (!planId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(planId));
        }

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) => await ReadPlanByIdAsync(conn, tx, planId, token).ConfigureAwait(false),
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SchedulePlan>> ListPlansAsync(TenantId? tenantId = null, CancellationToken ct = default)
    {
        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = SelectPlanSql + " WHERE (@tid IS NULL OR tenant_id = @tid) ORDER BY plan_id;";
                cmd.Parameters.AddWithValue("@tid", tenantId is { IsValid: true } t ? t.Value : DBNull.Value);

                var list = new List<SchedulePlan>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(ReadPlanRow(reader));
                }

                return (IReadOnlyList<SchedulePlan>)Array.AsReadOnly(list.ToArray());
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SchedulePlan>> ListDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxPlans);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = SelectPlanSql +
                    """
                     WHERE enabled = 1
                       AND next_fire_utc IS NOT NULL
                       AND next_fire_utc <= @now
                     ORDER BY next_fire_utc, plan_id
                     LIMIT @lim;
                    """;
                cmd.Parameters.AddWithValue("@now", utcNow.UtcTicks);
                cmd.Parameters.AddWithValue("@lim", maxPlans);

                var list = new List<SchedulePlan>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(ReadPlanRow(reader));
                }

                return (IReadOnlyList<SchedulePlan>)Array.AsReadOnly(list.ToArray());
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<TriggerClaimResult> TryClaimOccurrenceAndCreateRunAsync(
        TriggerOccurrenceClaim claim,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(claim);
        if (!claim.PlanId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(claim));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(claim.CoordinatorId);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var plan = await ReadPlanByIdAsync(conn, tx, claim.PlanId, token).ConfigureAwait(false);
                if (plan is null || !plan.Enabled || claim.ScheduleRevision.Value < plan.Revision.Value)
                {
                    return new TriggerClaimResult(TriggerClaimStatus.PlanDisabledOrMissing, null, null);
                }

                var nowUtc = _timeProvider.GetUtcNow();
                var nowTicks = nowUtc.UtcTicks;

                var newRunId = claim.ProposedRunId is { IsValid: true } proposed
                    ? proposed
                    : new RunId($"run-{Guid.NewGuid():N}");
                var runIdemKey = string.Create(
                    CultureInfo.InvariantCulture,
                    $"trigger:{plan.PlanId.Value}:{claim.ScheduledFireUtc.UtcTicks}");

                // Verify occurrence uniqueness AND run idempotency BEFORE mutating any active Run (WP03-03)!
                if (await OccurrenceExistsAsync(conn, tx, plan.PlanId, claim.ScheduledFireUtc.UtcTicks, token).ConfigureAwait(false) ||
                    await RunExistsByIdempotencyOrIdAsync(conn, tx, runIdemKey, newRunId, token).ConfigureAwait(false))
                {
                    return new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null);
                }

                RunId? replacedRunId = null;
                if (plan.ActiveRunId is { IsValid: true } activeRunId)
                {
                    var activeState = await ReadRunStateAsync(conn, tx, activeRunId, token).ConfigureAwait(false);
                    if (activeState.HasValue && !RunStateMachine.IsTerminal(activeState.Value))
                    {
                        switch (plan.OverlapPolicy)
                        {
                            case OverlapPolicy.Queue:
                                return new TriggerClaimResult(TriggerClaimStatus.DeferredOverlapQueued, null, null);

                            case OverlapPolicy.Forbid:
                            {
                                var occ = await InsertOccurrenceAsync(
                                    conn,
                                    tx,
                                    plan.PlanId,
                                    claim.ScheduledFireUtc,
                                    runId: null,
                                    plan.Revision,
                                    claim.CoordinatorId,
                                    claim.ClaimedAtUtc,
                                    token).ConfigureAwait(false);

                                await AdvancePlanScheduleAsync(
                                    conn,
                                    tx,
                                    plan.PlanId,
                                    claim.NextFireUtc,
                                    claim.ScheduledFireUtc,
                                    activeRunId.Value,
                                    claim.DisableAfterClaim,
                                    claim.PreserveNextFireUtc,
                                    nowTicks,
                                    token).ConfigureAwait(false);

                                return new TriggerClaimResult(TriggerClaimStatus.SkippedOverlapForbidden, occ, null);
                            }

                            case OverlapPolicy.Replace:
                            {
                                // Validate transition via RunStateMachine & fence active leased tasks + open attempts (WP03-03)!
                                var cancellingState = activeState.Value == RunState.Cancelling
                                    ? RunState.Cancelling
                                    : RunStateMachine.Transition(activeState.Value, RunState.Cancelling);
                                var cancelledState = RunStateMachine.Transition(cancellingState, RunState.Cancelled);

                                // WP06-04: Transition non-terminal cold blocks for replaced run to Cancelled in the same transaction!
                                await using (var cancelBlocks = conn.CreateCommand())
                                {
                                    cancelBlocks.Transaction = tx;
                                    cancelBlocks.CommandText =
                                        """
                                        UPDATE frontier_block
                                        SET status = 4,
                                            updated_at_utc = @now
                                        WHERE run_id = @rid
                                          AND status IN (0, 1, 2);
                                        """;
                                    cancelBlocks.Parameters.AddWithValue("@now", nowTicks);
                                    cancelBlocks.Parameters.AddWithValue("@rid", activeRunId.Value);
                                    await cancelBlocks.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                                }

                                await using (var cancelTasks = conn.CreateCommand())
                                {
                                    cancelTasks.Transaction = tx;
                                    cancelTasks.CommandText =
                                        """
                                        UPDATE runtime_attempt
                                        SET resulting_state = 7,
                                            error_category = @errCat,
                                            error_summary = 'Run cancelled (replaced by OverlapPolicy.Replace)',
                                            completed_at_utc = @now
                                        WHERE run_id = @rid
                                          AND completed_at_utc IS NULL;

                                        UPDATE runtime_task
                                        SET state = 7,
                                            lease_owner = NULL,
                                            lease_until_utc = NULL,
                                            lease_epoch = lease_epoch + 1,
                                            updated_at_utc = @now
                                        WHERE run_id = @rid
                                          AND state IN (2, 3);
                                        """;
                                    cancelTasks.Parameters.AddWithValue("@rid", activeRunId.Value);
                                    cancelTasks.Parameters.AddWithValue("@errCat", (int)ErrorCategory.Cancelled);
                                    cancelTasks.Parameters.AddWithValue("@now", nowTicks);
                                    await cancelTasks.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                                }

                                await using (var cancelCmd = conn.CreateCommand())
                                {
                                    cancelCmd.Transaction = tx;
                                    cancelCmd.CommandText =
                                        """
                                        UPDATE runtime_run
                                        SET state = @cancelled,
                                            pause_mode = NULL,
                                            revision = revision + 1,
                                            completed_at_utc = @now,
                                            updated_at_utc = @now
                                        WHERE run_id = @rid;
                                        """;
                                    cancelCmd.Parameters.AddWithValue("@cancelled", (int)cancelledState);
                                    cancelCmd.Parameters.AddWithValue("@now", nowTicks);
                                    cancelCmd.Parameters.AddWithValue("@rid", activeRunId.Value);
                                    await cancelCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                                }

                                replacedRunId = activeRunId;
                                break;
                            }

                            case OverlapPolicy.Allow:
                                break;
                        }
                    }
                }

                var solutionId = plan.SolutionId is { IsValid: true } sId ? sId : new SolutionId("default");
                var pkgId = string.IsNullOrWhiteSpace(plan.PackageId) ? plan.SpiderId.Value : plan.PackageId;
                var pkgVer = string.IsNullOrWhiteSpace(plan.PackageVersion) ? "1.0.0" : plan.PackageVersion;
                var pkgHash = string.IsNullOrWhiteSpace(plan.SpiderVersionHash) ? "plan-pinned" : plan.SpiderVersionHash;

                await using (var insertRun = conn.CreateCommand())
                {
                    insertRun.Transaction = tx;
                    insertRun.CommandText =
                        """
                        INSERT OR IGNORE INTO runtime_run (
                            run_id, tenant_id, solution_id, spider_id,
                            package_id, package_version, package_content_hash,
                            idempotency_key, state, pause_mode, revision, is_continuous,
                            discovered_count, admitted_count, duplicate_count,
                            unexpanded_count, transfer_pending_count,
                            created_at_utc, started_at_utc, completed_at_utc, updated_at_utc
                        ) VALUES (
                            @runId, @tenantId, @solutionId, @spiderId,
                            @pkgId, @pkgVer, @pkgHash,
                            @idemKey, @state, NULL, 0, 0,
                            0, 0, 0,
                            0, 0,
                            @now, @now, NULL, @now
                        );
                        """;
                    insertRun.Parameters.AddWithValue("@runId", newRunId.Value);
                    var initialRunState = string.IsNullOrWhiteSpace(plan.EntryOperationName) ? RunState.Running : RunState.Created;
                    insertRun.Parameters.AddWithValue("@tenantId", plan.TenantId.Value);
                    insertRun.Parameters.AddWithValue("@solutionId", solutionId.Value);
                    insertRun.Parameters.AddWithValue("@spiderId", plan.SpiderId.Value);
                    insertRun.Parameters.AddWithValue("@pkgId", pkgId);
                    insertRun.Parameters.AddWithValue("@pkgVer", pkgVer);
                    insertRun.Parameters.AddWithValue("@pkgHash", pkgHash);
                    insertRun.Parameters.AddWithValue("@idemKey", runIdemKey);
                    insertRun.Parameters.AddWithValue("@state", (int)initialRunState);
                    insertRun.Parameters.AddWithValue("@now", nowTicks);

                    var inserted = await insertRun.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    if (inserted == 0)
                    {
                        return new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null);
                    }
                }

                var occurrence = await InsertOccurrenceAsync(
                    conn,
                    tx,
                    plan.PlanId,
                    claim.ScheduledFireUtc,
                    runId: newRunId,
                    plan.Revision,
                    claim.CoordinatorId,
                    claim.ClaimedAtUtc,
                    token).ConfigureAwait(false);

                await AdvancePlanScheduleAsync(
                    conn,
                    tx,
                    plan.PlanId,
                    claim.NextFireUtc,
                    claim.ScheduledFireUtc,
                    newRunId.Value,
                    claim.DisableAfterClaim,
                    claim.PreserveNextFireUtc,
                    nowTicks,
                    token).ConfigureAwait(false);

                var createdState = string.IsNullOrWhiteSpace(plan.EntryOperationName) ? RunState.Running : RunState.Created;
                var runRecord = new RunRecord(
                    RunId: newRunId,
                    TenantId: plan.TenantId,
                    SolutionId: solutionId,
                    SpiderId: plan.SpiderId,
                    PackageVersion: new PackageVersionKey(pkgId, pkgVer, pkgHash),
                    State: createdState,
                    Revision: PolicyRevision.Zero,
                    CreatedAtUtc: nowUtc,
                    StartedAtUtc: createdState == RunState.Running ? nowUtc : null,
                    CompletedAtUtc: null,
                    IsContinuous: false);

                return new TriggerClaimResult(TriggerClaimStatus.Claimed, occurrence, runRecord, replacedRunId);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryAdvanceSkippedScheduleAsync(
        PlanId planId,
        PolicyRevision expectedRevision,
        DateTimeOffset expectedNextFireUtc,
        DateTimeOffset? newNextFireUtc,
        bool disablePlan = false,
        CancellationToken ct = default)
    {
        if (!planId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(planId));
        }

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE runtime_plan
                    SET next_fire_utc = @newNext,
                        next_fire_at_utc = @newNext,
                        enabled = CASE WHEN @disable = 1 THEN 0 ELSE enabled END,
                        updated_at_utc = @now
                    WHERE plan_id = @pid
                      AND revision = @expRev
                      AND COALESCE(next_fire_utc, next_fire_at_utc) = @expNext;
                    """;
                cmd.Parameters.AddWithValue("@newNext", newNextFireUtc.HasValue ? newNextFireUtc.Value.UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@disable", disablePlan ? 1 : 0);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@pid", planId.Value);
                cmd.Parameters.AddWithValue("@expRev", expectedRevision.Value);
                cmd.Parameters.AddWithValue("@expNext", expectedNextFireUtc.UtcTicks);

                var rows = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return rows > 0;
            },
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

    private static async ValueTask<SchedulePlan?> ReadPlanByIdAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PlanId planId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = SelectPlanSql + " WHERE plan_id = @pid;";
        cmd.Parameters.AddWithValue("@pid", planId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPlanRow(reader) : null;
    }

    private static async ValueTask<bool> OccurrenceExistsAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PlanId planId,
        long scheduledFireUtcTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            "SELECT 1 FROM runtime_trigger_occurrence WHERE plan_id = @pid AND scheduled_fire_utc = @sched LIMIT 1;";
        cmd.Parameters.AddWithValue("@pid", planId.Value);
        cmd.Parameters.AddWithValue("@sched", scheduledFireUtcTicks);
        return await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
    }

    private static async ValueTask<bool> RunExistsByIdempotencyOrIdAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string idempotencyKey,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            "SELECT 1 FROM runtime_run WHERE idempotency_key = @idem OR run_id = @rid LIMIT 1;";
        cmd.Parameters.AddWithValue("@idem", idempotencyKey);
        cmd.Parameters.AddWithValue("@rid", runId.Value);
        return await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
    }

    private static async ValueTask<RunState?> ReadRunStateAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT state FROM runtime_run WHERE run_id = @rid;";
        cmd.Parameters.AddWithValue("@rid", runId.Value);
        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is null ? null : (RunState)Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask<TriggerOccurrence> InsertOccurrenceAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PlanId planId,
        DateTimeOffset scheduledFireUtc,
        RunId? runId,
        PolicyRevision revision,
        string coordinatorId,
        DateTimeOffset claimedAtUtc,
        CancellationToken ct)
    {
        long nextSeq;
        await using (var seqCmd = conn.CreateCommand())
        {
            seqCmd.Transaction = tx;
            seqCmd.CommandText = "SELECT COALESCE(MAX(occurrence_seq), 0) + 1 FROM runtime_trigger_occurrence WHERE plan_id = @pid;";
            seqCmd.Parameters.AddWithValue("@pid", planId.Value);
            nextSeq = Convert.ToInt64(await seqCmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
        }

        await using (var cmd = conn.CreateCommand())
        {
            cmd.Transaction = tx;
            cmd.CommandText =
                """
                INSERT INTO runtime_trigger_occurrence (
                    plan_id, scheduled_fire_utc, occurrence_seq, run_id,
                    schedule_revision, claimed_by, claimed_at_utc
                ) VALUES (
                    @pid, @sched, @seq, @rid,
                    @rev, @coord, @claimed
                );
                """;
            cmd.Parameters.AddWithValue("@pid", planId.Value);
            cmd.Parameters.AddWithValue("@sched", scheduledFireUtc.UtcTicks);
            cmd.Parameters.AddWithValue("@seq", nextSeq);
            cmd.Parameters.AddWithValue("@rid", runId is { IsValid: true } r ? r.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@rev", revision.Value);
            cmd.Parameters.AddWithValue("@coord", coordinatorId.Trim());
            cmd.Parameters.AddWithValue("@claimed", claimedAtUtc.UtcTicks);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        return new TriggerOccurrence(planId, nextSeq, scheduledFireUtc, claimedAtUtc, runId);
    }

    private static async ValueTask AdvancePlanScheduleAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PlanId planId,
        DateTimeOffset? nextFireUtc,
        DateTimeOffset lastFireUtc,
        string? activeRunId,
        bool disablePlan,
        bool preserveNextFireUtc,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            UPDATE runtime_plan
            SET next_fire_utc = CASE WHEN @preserveNext = 1 THEN next_fire_utc ELSE @nextFire END,
                next_fire_at_utc = CASE WHEN @preserveNext = 1 THEN next_fire_at_utc ELSE @nextFire END,
                last_fire_utc = @lastFire,
                active_run_id = @activeRun,
                enabled = CASE WHEN @disable = 1 THEN 0 ELSE enabled END,
                updated_at_utc = @now
            WHERE plan_id = @pid;
            """;
        cmd.Parameters.AddWithValue("@preserveNext", preserveNextFireUtc ? 1 : 0);
        cmd.Parameters.AddWithValue("@nextFire", nextFireUtc.HasValue ? nextFireUtc.Value.UtcTicks : DBNull.Value);
        cmd.Parameters.AddWithValue("@lastFire", lastFireUtc.UtcTicks);
        cmd.Parameters.AddWithValue("@activeRun", (object?)activeRunId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@disable", disablePlan ? 1 : 0);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@pid", planId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static SchedulePlan ReadPlanRow(SqliteDataReader reader)
    {
        var planId = new PlanId(reader.GetString(0));
        var tenantId = new TenantId(reader.GetString(1));
        var solutionIdStr = reader.GetString(2);
        var spiderId = new SpiderId(reader.GetString(3));
        var spiderHash = reader.GetString(4);
        var packageId = reader.GetString(5);
        var packageVersion = reader.GetString(6);
        var scheduleKind = (ScheduleKind)reader.GetInt32(7);
        var cron = reader.IsDBNull(8) ? null : reader.GetString(8);
        TimeSpan? interval = null;
        if (!reader.IsDBNull(9))
        {
            interval = TimeSpan.FromSeconds(reader.GetDouble(9));
        }
        else if (!reader.IsDBNull(10))
        {
            interval = TimeSpan.FromTicks(reader.GetInt64(10));
        }

        var tz = reader.GetString(11);
        var excludedJson = reader.GetString(12);
        var enabled = reader.GetInt32(13) != 0;
        var misfire = (MisfirePolicy)reader.GetInt32(14);
        var overlap = (OverlapPolicy)reader.GetInt32(15);
        var maxCatch = reader.GetInt32(16);
        var rev = new PolicyRevision(reader.GetInt64(17));
        DateTimeOffset? nextFire = reader.IsDBNull(18) ? null : new DateTimeOffset(reader.GetInt64(18), TimeSpan.Zero);
        DateTimeOffset? lastFire = reader.IsDBNull(19) ? null : new DateTimeOffset(reader.GetInt64(19), TimeSpan.Zero);
        DateTimeOffset? oneShot = reader.IsDBNull(20) ? null : new DateTimeOffset(reader.GetInt64(20), TimeSpan.Zero);
        RunId? activeRun = reader.IsDBNull(21) ? null : new RunId(reader.GetString(21));
        var entryOp = reader.IsDBNull(22) ? null : reader.GetString(22);
        var entryInput = reader.IsDBNull(23) ? null : reader.GetString(23);

        return new SchedulePlan(
            PlanId: planId,
            TenantId: tenantId,
            SpiderId: spiderId,
            CronExpression: cron,
            Interval: interval,
            TimeZoneId: tz,
            Enabled: enabled,
            MisfirePolicy: misfire,
            OverlapPolicy: overlap,
            MaxCatchUpCount: maxCatch,
            Revision: rev,
            ScheduleKind: scheduleKind,
            SolutionId: string.IsNullOrWhiteSpace(solutionIdStr) ? null : new SolutionId(solutionIdStr),
            SpiderVersionHash: string.IsNullOrWhiteSpace(spiderHash) ? null : spiderHash,
            PackageId: string.IsNullOrWhiteSpace(packageId) ? null : packageId,
            PackageVersion: string.IsNullOrWhiteSpace(packageVersion) ? null : packageVersion,
            NextFireUtc: nextFire,
            LastFireUtc: lastFire,
            ActiveRunId: activeRun,
            ExcludedDates: DeserializeExcludedDates(excludedJson),
            OneShotAtUtc: oneShot,
            EntryOperationName: string.IsNullOrWhiteSpace(entryOp) ? null : entryOp,
            EntryInputJson: string.IsNullOrWhiteSpace(entryInput) ? null : entryInput);
    }

    private static void ValidatePlan(SchedulePlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        if (!plan.PlanId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(plan));
        }

        if (!plan.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(plan));
        }

        if (!plan.SpiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be initialized.", nameof(plan));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(plan.TimeZoneId);
        ArgumentOutOfRangeException.ThrowIfNegative(plan.MaxCatchUpCount);
    }

    private static string SerializeExcludedDates(IReadOnlyList<DateOnly>? dates)
    {
        if (dates is null || dates.Count == 0)
        {
            return "[]";
        }

        using var ms = new MemoryStream(dates.Count * 16);
        using (var writer = new Utf8JsonWriter(ms))
        {
            writer.WriteStartArray();
            for (var i = 0; i < dates.Count; i++)
            {
                writer.WriteStringValue(dates[i].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
            }

            writer.WriteEndArray();
        }

        return Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length);
    }

    private static IReadOnlyList<DateOnly>? DeserializeExcludedDates(string json)
    {
        if (string.IsNullOrWhiteSpace(json) || string.Equals(json, "[]", StringComparison.Ordinal))
        {
            return null;
        }

        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Array || doc.RootElement.GetArrayLength() == 0)
        {
            return null;
        }

        var list = new List<DateOnly>(doc.RootElement.GetArrayLength());
        foreach (var el in doc.RootElement.EnumerateArray())
        {
            var raw = el.GetString();
            if (!string.IsNullOrWhiteSpace(raw) &&
                DateOnly.TryParseExact(raw, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var d))
            {
                list.Add(d);
            }
        }

        return list.Count == 0 ? null : Array.AsReadOnly(list.ToArray());
    }

    private const string SelectPlanSql =
        """
        SELECT plan_id, tenant_id, solution_id, spider_id,
               spider_version_hash, package_id, package_version,
               schedule_kind, cron_expression, interval_seconds, interval_ticks,
               time_zone_id, excluded_dates_json, enabled,
               misfire_policy, overlap_policy, max_catchup_count,
               revision, COALESCE(next_fire_utc, next_fire_at_utc), last_fire_utc,
               one_shot_at_utc, active_run_id, entry_operation_name, entry_input_json
        FROM runtime_plan
        """;
}
