using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="ISchedulePlanStore"/> guaranteeing single-transaction
/// unique <c>(plan_id, scheduled_fire_utc)</c> occurrence claiming, <see cref="OverlapPolicy"/> enforcement,
/// and atomic <c>runtime.run</c> creation across multiple concurrent Coordinator replicas (TECHNICAL-SPEC.md §8.3, P17).
/// </summary>
public sealed class PostgresSchedulePlanStore : ISchedulePlanStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>
    /// Initializes a standalone <see cref="PostgresSchedulePlanStore"/> owning its connection pool.
    /// </summary>
    public PostgresSchedulePlanStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresSchedulePlanStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Runs advisory-lock guarded PostgreSQL V001+V002 schema migrations using this store's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<SchedulePlan?> TryCreatePlanAsync(SchedulePlan plan, CancellationToken ct = default)
    {
        ValidatePlan(plan);

        var solutionId = plan.SolutionId is { IsValid: true } sol ? sol : new SolutionId("default");
        var packageId = string.IsNullOrWhiteSpace(plan.PackageId) ? plan.SpiderId.Value : plan.PackageId.Trim();
        var packageVersion = string.IsNullOrWhiteSpace(plan.PackageVersion) ? "1.0.0" : plan.PackageVersion.Trim();
        var spiderHash = string.IsNullOrWhiteSpace(plan.SpiderVersionHash) ? "plan-pinned" : plan.SpiderVersionHash.Trim();
        var excludedJson = SerializeExcludedDates(plan.ExcludedDates);
        long? intervalMs = plan.Interval.HasValue ? (long)Math.Round(plan.Interval.Value.TotalMilliseconds) : null;
        double? intervalSec = plan.Interval.HasValue ? plan.Interval.Value.TotalSeconds : null;

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.plan (
                plan_id, tenant_id, solution_id, spider_id,
                spider_version_hash, package_id, package_version,
                schedule_kind, cron_expression, interval_ms, interval_seconds,
                time_zone_id, excluded_dates_json, enabled,
                misfire_policy, overlap_policy, max_catchup_count,
                revision, next_fire_at, next_fire_utc, last_fire_utc,
                one_shot_at_utc, active_run_id, entry_operation_name, entry_input_json, updated_at
            ) VALUES (
                @pid, @tid, @solId, @spId,
                @spHash, @pkgId, @pkgVer,
                @kind, @cron, @intMs, @intSec,
                @tz, @excl::jsonb, @enabled,
                @misfire, @overlap, @maxCatch,
                @rev, @nextFire, @nextFire, @lastFire,
                @oneShot, @activeRun, @entryOp, @entryInput, clock_timestamp()
            )
            ON CONFLICT (plan_id) DO NOTHING;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
        cmd.Parameters.AddWithValue("@tid", plan.TenantId.Value);
        cmd.Parameters.AddWithValue("@solId", solutionId.Value);
        cmd.Parameters.AddWithValue("@spId", plan.SpiderId.Value);
        cmd.Parameters.AddWithValue("@spHash", spiderHash);
        cmd.Parameters.AddWithValue("@pkgId", packageId);
        cmd.Parameters.AddWithValue("@pkgVer", packageVersion);
        cmd.Parameters.AddWithValue("@kind", (short)plan.ScheduleKind);
        cmd.Parameters.Add(new NpgsqlParameter("@cron", NpgsqlDbType.Text) { Value = (object?)plan.CronExpression ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@intMs", NpgsqlDbType.Bigint) { Value = intervalMs.HasValue ? intervalMs.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@intSec", NpgsqlDbType.Double) { Value = intervalSec.HasValue ? intervalSec.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@tz", plan.TimeZoneId);
        cmd.Parameters.AddWithValue("@excl", excludedJson);
        cmd.Parameters.AddWithValue("@enabled", plan.Enabled);
        cmd.Parameters.AddWithValue("@misfire", (short)plan.MisfirePolicy);
        cmd.Parameters.AddWithValue("@overlap", (short)plan.OverlapPolicy);
        cmd.Parameters.AddWithValue("@maxCatch", plan.MaxCatchUpCount);
        cmd.Parameters.AddWithValue("@rev", plan.Revision.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@nextFire", NpgsqlDbType.TimestampTz) { Value = plan.NextFireUtc.HasValue ? plan.NextFireUtc.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@lastFire", NpgsqlDbType.TimestampTz) { Value = plan.LastFireUtc.HasValue ? plan.LastFireUtc.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@oneShot", NpgsqlDbType.TimestampTz) { Value = plan.OneShotAtUtc.HasValue ? plan.OneShotAtUtc.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@activeRun", NpgsqlDbType.Text) { Value = plan.ActiveRunId is { IsValid: true } ar ? ar.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@entryOp", NpgsqlDbType.Text) { Value = (object?)plan.EntryOperationName ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@entryInput", NpgsqlDbType.Text) { Value = (object?)plan.EntryInputJson ?? DBNull.Value });

        var inserted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (inserted == 0)
        {
            return null;
        }

        return plan with
        {
            SolutionId = solutionId,
            PackageId = packageId,
            PackageVersion = packageVersion,
            SpiderVersionHash = spiderHash,
        };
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
        long? intervalMs = plan.Interval.HasValue ? (long)Math.Round(plan.Interval.Value.TotalMilliseconds) : null;
        double? intervalSec = plan.Interval.HasValue ? plan.Interval.Value.TotalSeconds : null;

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Single concurrency-safe atomic upsert enforcing tenant immutability AND monotonic revision guard (WP09-02).
            string? effectiveActiveRunId;
            await using (var upsertCmd = new NpgsqlCommand(
                """
                INSERT INTO runtime.plan (
                    plan_id, tenant_id, solution_id, spider_id,
                    spider_version_hash, package_id, package_version,
                    schedule_kind, cron_expression, interval_ms, interval_seconds,
                    time_zone_id, excluded_dates_json, enabled,
                    misfire_policy, overlap_policy, max_catchup_count,
                    revision, next_fire_at, next_fire_utc, last_fire_utc,
                    one_shot_at_utc, active_run_id, entry_operation_name, entry_input_json, updated_at
                ) VALUES (
                    @pid, @tid, @solId, @spId,
                    @spHash, @pkgId, @pkgVer,
                    @kind, @cron, @intMs, @intSec,
                    @tz, @excl::jsonb, @enabled,
                    @misfire, @overlap, @maxCatch,
                    @rev, @nextFire, @nextFire, @lastFire,
                    @oneShot, @activeRun, @entryOp, @entryInput, clock_timestamp()
                )
                ON CONFLICT (plan_id) DO UPDATE SET
                    solution_id = EXCLUDED.solution_id,
                    spider_id = EXCLUDED.spider_id,
                    spider_version_hash = EXCLUDED.spider_version_hash,
                    package_id = EXCLUDED.package_id,
                    package_version = EXCLUDED.package_version,
                    schedule_kind = EXCLUDED.schedule_kind,
                    cron_expression = EXCLUDED.cron_expression,
                    interval_ms = EXCLUDED.interval_ms,
                    interval_seconds = EXCLUDED.interval_seconds,
                    time_zone_id = EXCLUDED.time_zone_id,
                    excluded_dates_json = EXCLUDED.excluded_dates_json,
                    enabled = EXCLUDED.enabled,
                    misfire_policy = EXCLUDED.misfire_policy,
                    overlap_policy = EXCLUDED.overlap_policy,
                    max_catchup_count = EXCLUDED.max_catchup_count,
                    revision = EXCLUDED.revision,
                    next_fire_at = EXCLUDED.next_fire_at,
                    next_fire_utc = EXCLUDED.next_fire_utc,
                    last_fire_utc = EXCLUDED.last_fire_utc,
                    one_shot_at_utc = EXCLUDED.one_shot_at_utc,
                    active_run_id = COALESCE(EXCLUDED.active_run_id, runtime.plan.active_run_id),
                    entry_operation_name = EXCLUDED.entry_operation_name,
                    entry_input_json = EXCLUDED.entry_input_json,
                    updated_at = clock_timestamp()
                WHERE runtime.plan.tenant_id = EXCLUDED.tenant_id
                  AND runtime.plan.revision <= EXCLUDED.revision
                RETURNING revision, active_run_id;
                """,
                conn,
                tx))
            {
                upsertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                upsertCmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
                upsertCmd.Parameters.AddWithValue("@tid", plan.TenantId.Value);
                upsertCmd.Parameters.AddWithValue("@solId", solutionId.Value);
                upsertCmd.Parameters.AddWithValue("@spId", plan.SpiderId.Value);
                upsertCmd.Parameters.AddWithValue("@spHash", spiderHash);
                upsertCmd.Parameters.AddWithValue("@pkgId", packageId);
                upsertCmd.Parameters.AddWithValue("@pkgVer", packageVersion);
                upsertCmd.Parameters.AddWithValue("@kind", (short)plan.ScheduleKind);
                upsertCmd.Parameters.Add(new NpgsqlParameter("@cron", NpgsqlDbType.Text) { Value = (object?)plan.CronExpression ?? DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@intMs", NpgsqlDbType.Bigint) { Value = intervalMs.HasValue ? intervalMs.Value : DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@intSec", NpgsqlDbType.Double) { Value = intervalSec.HasValue ? intervalSec.Value : DBNull.Value });
                upsertCmd.Parameters.AddWithValue("@tz", plan.TimeZoneId);
                upsertCmd.Parameters.AddWithValue("@excl", excludedJson);
                upsertCmd.Parameters.AddWithValue("@enabled", plan.Enabled);
                upsertCmd.Parameters.AddWithValue("@misfire", (short)plan.MisfirePolicy);
                upsertCmd.Parameters.AddWithValue("@overlap", (short)plan.OverlapPolicy);
                upsertCmd.Parameters.AddWithValue("@maxCatch", plan.MaxCatchUpCount);
                upsertCmd.Parameters.AddWithValue("@rev", plan.Revision.Value);
                upsertCmd.Parameters.Add(new NpgsqlParameter("@nextFire", NpgsqlDbType.TimestampTz) { Value = plan.NextFireUtc.HasValue ? plan.NextFireUtc.Value : DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@lastFire", NpgsqlDbType.TimestampTz) { Value = plan.LastFireUtc.HasValue ? plan.LastFireUtc.Value : DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@oneShot", NpgsqlDbType.TimestampTz) { Value = plan.OneShotAtUtc.HasValue ? plan.OneShotAtUtc.Value : DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@activeRun", NpgsqlDbType.Text) { Value = plan.ActiveRunId is { IsValid: true } ar ? ar.Value : DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@entryOp", NpgsqlDbType.Text) { Value = (object?)plan.EntryOperationName ?? DBNull.Value });
                upsertCmd.Parameters.Add(new NpgsqlParameter("@entryInput", NpgsqlDbType.Text) { Value = (object?)plan.EntryInputJson ?? DBNull.Value });

                await using var reader = await upsertCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    await reader.DisposeAsync().ConfigureAwait(false);
                    long activeRev = -1;
                    string? ownerTenant = null;
                    await using var revCmd = new NpgsqlCommand("SELECT revision, tenant_id FROM runtime.plan WHERE plan_id = @pid;", conn, tx);
                    revCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    revCmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
                    await using var revReader = await revCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    if (await revReader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        activeRev = revReader.GetInt64(0);
                        ownerTenant = revReader.GetString(1);
                    }

                    if (!string.IsNullOrEmpty(ownerTenant) && !string.Equals(ownerTenant, plan.TenantId.Value, StringComparison.Ordinal))
                    {
                        throw new UnauthorizedAccessException(
                            $"SchedulePlan '{plan.PlanId.Value}' belongs to a different tenant and cannot be reassigned.");
                    }

                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"Stale SchedulePlan revision {plan.Revision.Value} rejected for plan '{plan.PlanId.Value}'; active revision is {activeRev}."));
                }

                effectiveActiveRunId = reader.IsDBNull(1) ? null : reader.GetString(1);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return plan with
            {
                SolutionId = solutionId,
                PackageId = packageId,
                PackageVersion = packageVersion,
                SpiderVersionHash = spiderHash,
                ActiveRunId = !string.IsNullOrWhiteSpace(effectiveActiveRunId) ? new RunId(effectiveActiveRunId) : null,
            };
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<SchedulePlan?> GetPlanAsync(PlanId planId, CancellationToken ct = default)
    {
        if (!planId.IsValid)
        {
            throw new ArgumentException("PlanId must be initialized.", nameof(planId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            SelectPlanSql + " WHERE plan_id = @pid;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@pid", planId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPlanRow(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SchedulePlan>> ListPlansAsync(TenantId? tenantId = null, CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            SelectPlanSql + " WHERE (@tid IS NULL OR tenant_id = @tid) ORDER BY plan_id;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.Add(new NpgsqlParameter("@tid", NpgsqlDbType.Text)
        {
            Value = tenantId is { IsValid: true } t ? t.Value : DBNull.Value,
        });

        var list = new List<SchedulePlan>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadPlanRow(reader));
        }

        return Array.AsReadOnly(list.ToArray());
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<SchedulePlan>> ListDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxPlans);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            SelectPlanSql +
            """
             WHERE enabled = TRUE
               AND next_fire_utc IS NOT NULL
               AND next_fire_utc <= @now
             ORDER BY next_fire_utc, plan_id
             LIMIT @lim;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@now", utcNow);
        cmd.Parameters.AddWithValue("@lim", maxPlans);

        var list = new List<SchedulePlan>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadPlanRow(reader));
        }

        return Array.AsReadOnly(list.ToArray());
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Step 1: Lock the plan row FOR UPDATE to serialize concurrent Coordinator replicas cleanly.
            SchedulePlan? plan;
            await using (var lockPlanCmd = new NpgsqlCommand(
                SelectPlanSql + " WHERE plan_id = @pid FOR UPDATE;",
                conn,
                tx))
            {
                lockPlanCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                lockPlanCmd.Parameters.AddWithValue("@pid", claim.PlanId.Value);
                await using var reader = await lockPlanCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                plan = await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPlanRow(reader) : null;
            }

            if (plan is null || !plan.Enabled || claim.ScheduleRevision.Value < plan.Revision.Value)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new TriggerClaimResult(TriggerClaimStatus.PlanDisabledOrMissing, null, null);
            }

            // Step 2: Check occurrence uniqueness BEFORE checking OverlapPolicy so duplicate Coordinator calls
            // never return spurious overlap errors or perform unnecessary run locks (WP03-04).
            await using (var dupCheckCmd = new NpgsqlCommand(
                "SELECT 1 FROM runtime.trigger_occurrence WHERE plan_id = @pid AND scheduled_fire_utc = @sched LIMIT 1;",
                conn,
                tx))
            {
                dupCheckCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                dupCheckCmd.Parameters.AddWithValue("@pid", plan.PlanId.Value);
                dupCheckCmd.Parameters.AddWithValue("@sched", claim.ScheduledFireUtc);
                if (await dupCheckCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null);
                }
            }

            // Step 3: Check OverlapPolicy if an active Run exists on this plan.
            // Lock order: runtime.plan -> runtime.run -> runtime.task (ORDER BY task_id ASC) -> runtime.attempt (deadlock-free!).
            RunId? replacedRunId = null;
            if (plan.ActiveRunId is { IsValid: true } activeRunId)
            {
                RunState? activeRunState = null;
                await using (var checkRunCmd = new NpgsqlCommand(
                    "SELECT state FROM runtime.run WHERE run_id = @rid FOR UPDATE;",
                    conn,
                    tx))
                {
                    checkRunCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    checkRunCmd.Parameters.AddWithValue("@rid", activeRunId.Value);
                    var scalar = await checkRunCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                    if (scalar is short s)
                    {
                        activeRunState = (RunState)s;
                    }
                    else if (scalar is int i)
                    {
                        activeRunState = (RunState)i;
                    }
                }

                if (activeRunState.HasValue && !RunStateMachine.IsTerminal(activeRunState.Value))
                {
                    switch (plan.OverlapPolicy)
                    {
                        case OverlapPolicy.Queue:
                            await tx.CommitAsync(ct).ConfigureAwait(false);
                            return new TriggerClaimResult(TriggerClaimStatus.DeferredOverlapQueued, null, null);

                        case OverlapPolicy.Forbid:
                        {
                            var forbidOcc = await TryInsertOccurrenceAsync(
                                conn,
                                tx,
                                plan.PlanId,
                                claim.ScheduledFireUtc,
                                runId: null,
                                plan.Revision,
                                claim.CoordinatorId,
                                claim.ClaimedAtUtc,
                                ct).ConfigureAwait(false);

                            if (forbidOcc is null)
                            {
                                await tx.RollbackAsync(ct).ConfigureAwait(false);
                                return new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null);
                            }

                            await AdvancePlanScheduleAsync(
                                conn,
                                tx,
                                plan.PlanId,
                                claim.NextFireUtc,
                                claim.ScheduledFireUtc,
                                activeRunId: activeRunId.Value,
                                disablePlan: claim.DisableAfterClaim,
                                preserveNextFireUtc: claim.PreserveNextFireUtc,
                                ct).ConfigureAwait(false);

                            await tx.CommitAsync(ct).ConfigureAwait(false);
                            return new TriggerClaimResult(TriggerClaimStatus.SkippedOverlapForbidden, forbidOcc, null);
                        }

                        case OverlapPolicy.Replace:
                        {
                            // Validate legal transition via RunStateMachine & synchronously fence active leased tasks + open attempts (WP03-03)!
                            var cancellingState = activeRunState.Value == RunState.Cancelling
                                ? RunState.Cancelling
                                : RunStateMachine.Transition(activeRunState.Value, RunState.Cancelling);
                            var cancelledState = RunStateMachine.Transition(cancellingState, RunState.Cancelled);

                            // WP06-04: Transition non-terminal cold blocks for replaced run to Cancelled (runtime.run -> frontier.block -> runtime.task).
                            await using (var cancelBlocksCmd = new NpgsqlCommand(
                                """
                                UPDATE frontier.block
                                SET status = 4,
                                    updated_at = clock_timestamp()
                                WHERE run_id = @rid
                                  AND status IN (0, 1, 2);
                                """,
                                conn,
                                tx))
                            {
                                cancelBlocksCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                                cancelBlocksCmd.Parameters.AddWithValue("@rid", activeRunId.Value);
                                await cancelBlocksCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                            }

                            await using (var cancelTasksCmd = new NpgsqlCommand(
                                """
                                WITH target AS (
                                    SELECT task_id, lease_epoch
                                    FROM runtime.task
                                    WHERE run_id = @rid
                                      AND state IN (2, 3)
                                    ORDER BY task_id ASC
                                    FOR UPDATE
                                ),
                                cancelled AS (
                                    UPDATE runtime.task t
                                    SET state = 7,
                                        lease_owner = NULL,
                                        lease_until = NULL,
                                        lease_epoch = t.lease_epoch + 1,
                                        updated_at = clock_timestamp()
                                    FROM target tg
                                    WHERE t.task_id = tg.task_id
                                    RETURNING tg.task_id, tg.lease_epoch
                                )
                                UPDATE runtime.attempt a
                                SET resulting_state = 7,
                                    error_category = @errCat,
                                    error_summary = 'Run cancelled (replaced by OverlapPolicy.Replace)',
                                    completed_at = clock_timestamp()
                                FROM cancelled c
                                WHERE a.task_id = c.task_id
                                  AND a.lease_epoch = c.lease_epoch
                                  AND a.completed_at IS NULL;
                                """,
                                conn,
                                tx))
                            {
                                cancelTasksCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                                cancelTasksCmd.Parameters.AddWithValue("@rid", activeRunId.Value);
                                cancelTasksCmd.Parameters.AddWithValue("@errCat", (short)ErrorCategory.Cancelled);
                                await cancelTasksCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                            }

                            await using (var cancelPriorCmd = new NpgsqlCommand(
                                """
                                UPDATE runtime.run
                                SET state = @cancelled,
                                    pause_mode = NULL,
                                    revision = revision + 1,
                                    completed_at = clock_timestamp(),
                                    updated_at = clock_timestamp()
                                WHERE run_id = @rid;
                                """,
                                conn,
                                tx))
                            {
                                cancelPriorCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                                cancelPriorCmd.Parameters.AddWithValue("@cancelled", (short)cancelledState);
                                cancelPriorCmd.Parameters.AddWithValue("@rid", activeRunId.Value);
                                await cancelPriorCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                            }

                            replacedRunId = activeRunId;
                            break;
                        }

                        case OverlapPolicy.Allow:
                            break;
                    }
                }
            }

            // Step 3: Insert new runtime.run with deterministic per-occurrence idempotency key.
            var newRunId = claim.ProposedRunId is { IsValid: true } proposed
                ? proposed
                : new RunId($"run-{Guid.NewGuid():N}");
            var runIdemKey = string.Create(
                CultureInfo.InvariantCulture,
                $"trigger:{plan.PlanId.Value}:{claim.ScheduledFireUtc.UtcTicks}");

            var solutionId = plan.SolutionId is { IsValid: true } sId ? sId : new SolutionId("default");
            var pkgId = string.IsNullOrWhiteSpace(plan.PackageId) ? plan.SpiderId.Value : plan.PackageId;
            var pkgVer = string.IsNullOrWhiteSpace(plan.PackageVersion) ? "1.0.0" : plan.PackageVersion;
            var pkgHash = string.IsNullOrWhiteSpace(plan.SpiderVersionHash) ? "plan-pinned" : plan.SpiderVersionHash;

            var initialRunState = string.IsNullOrWhiteSpace(plan.EntryOperationName) ? RunState.Running : RunState.Created;
            DateTimeOffset runCreatedAt;
            await using (var insertRunCmd = new NpgsqlCommand(
                """
                INSERT INTO runtime.run (
                    run_id, tenant_id, solution_id, spider_id,
                    package_id, package_version, package_content_hash,
                    idempotency_key, state, pause_mode, revision, is_continuous,
                    created_at, started_at, completed_at, updated_at
                ) VALUES (
                    @runId, @tenantId, @solutionId, @spiderId,
                    @pkgId, @pkgVer, @pkgHash,
                    @idemKey, @state, NULL, 0, FALSE,
                    clock_timestamp(), CASE WHEN @state = 1 THEN clock_timestamp() ELSE NULL END, NULL, clock_timestamp()
                )
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING created_at;
                """,
                conn,
                tx))
            {
                insertRunCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insertRunCmd.Parameters.AddWithValue("@runId", newRunId.Value);
                insertRunCmd.Parameters.AddWithValue("@tenantId", plan.TenantId.Value);
                insertRunCmd.Parameters.AddWithValue("@solutionId", solutionId.Value);
                insertRunCmd.Parameters.AddWithValue("@spiderId", plan.SpiderId.Value);
                insertRunCmd.Parameters.AddWithValue("@pkgId", pkgId);
                insertRunCmd.Parameters.AddWithValue("@pkgVer", pkgVer);
                insertRunCmd.Parameters.AddWithValue("@pkgHash", pkgHash);
                insertRunCmd.Parameters.AddWithValue("@idemKey", runIdemKey);
                insertRunCmd.Parameters.AddWithValue("@state", (short)initialRunState);

                var createdObj = await insertRunCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (createdObj is null)
                {
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null);
                }

                runCreatedAt = createdObj is DateTime dt
                    ? new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc))
                    : (DateTimeOffset)createdObj;
            }

            // Step 4: Insert unique (plan_id, scheduled_fire_utc) occurrence row (ON CONFLICT DO NOTHING).
            var occurrence = await TryInsertOccurrenceAsync(
                conn,
                tx,
                plan.PlanId,
                claim.ScheduledFireUtc,
                runId: newRunId,
                plan.Revision,
                claim.CoordinatorId,
                claim.ClaimedAtUtc,
                ct).ConfigureAwait(false);

            if (occurrence is null)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return new TriggerClaimResult(TriggerClaimStatus.DuplicateOccurrence, null, null);
            }

            // Step 5: Advance runtime.plan next_fire_utc, last_fire_utc, active_run_id in the SAME transaction!
            await AdvancePlanScheduleAsync(
                conn,
                tx,
                plan.PlanId,
                claim.NextFireUtc,
                claim.ScheduledFireUtc,
                activeRunId: newRunId.Value,
                disablePlan: claim.DisableAfterClaim,
                preserveNextFireUtc: claim.PreserveNextFireUtc,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);

            var runRecord = new RunRecord(
                RunId: newRunId,
                TenantId: plan.TenantId,
                SolutionId: solutionId,
                SpiderId: plan.SpiderId,
                PackageVersion: new PackageVersionKey(pkgId, pkgVer, pkgHash),
                State: initialRunState,
                Revision: PolicyRevision.Zero,
                CreatedAtUtc: runCreatedAt,
                StartedAtUtc: initialRunState == RunState.Running ? runCreatedAt : null,
                CompletedAtUtc: null,
                IsContinuous: false);

            return new TriggerClaimResult(TriggerClaimStatus.Claimed, occurrence, runRecord, replacedRunId);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await using var cmd = new NpgsqlCommand(
                """
                UPDATE runtime.plan
                SET next_fire_utc = @newNext,
                    next_fire_at = @newNext,
                    enabled = CASE WHEN @disable THEN FALSE ELSE enabled END,
                    updated_at = clock_timestamp()
                WHERE plan_id = @pid
                  AND revision = @expRev
                  AND COALESCE(next_fire_utc, next_fire_at) = @expNext
                RETURNING 1;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.Add(new NpgsqlParameter("@newNext", NpgsqlDbType.TimestampTz) { Value = newNextFireUtc.HasValue ? newNextFireUtc.Value : DBNull.Value });
            cmd.Parameters.AddWithValue("@disable", disablePlan);
            cmd.Parameters.AddWithValue("@pid", planId.Value);
            cmd.Parameters.AddWithValue("@expRev", expectedRevision.Value);
            cmd.Parameters.AddWithValue("@expNext", expectedNextFireUtc);

            var updated = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return updated;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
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

    private async ValueTask<TriggerOccurrence?> TryInsertOccurrenceAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PlanId planId,
        DateTimeOffset scheduledFireUtc,
        RunId? runId,
        PolicyRevision revision,
        string coordinatorId,
        DateTimeOffset claimedAtUtc,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.trigger_occurrence (
                plan_id, scheduled_fire_utc, run_id, schedule_revision, claimed_by, claimed_at
            ) VALUES (
                @pid, @sched, @rid, @rev, @coord, @claimedAt
            )
            ON CONFLICT (plan_id, scheduled_fire_utc) DO NOTHING
            RETURNING occurrence_seq, claimed_at;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@pid", planId.Value);
        cmd.Parameters.AddWithValue("@sched", scheduledFireUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@rid", NpgsqlDbType.Text) { Value = runId is { IsValid: true } r ? r.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@rev", revision.Value);
        cmd.Parameters.AddWithValue("@coord", coordinatorId.Trim());
        cmd.Parameters.AddWithValue("@claimedAt", claimedAtUtc);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        var seq = reader.GetInt64(0);
        var firedAt = reader.GetFieldValue<DateTimeOffset>(1);
        return new TriggerOccurrence(planId, seq, scheduledFireUtc, firedAt, runId);
    }

    private async ValueTask AdvancePlanScheduleAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PlanId planId,
        DateTimeOffset? nextFireUtc,
        DateTimeOffset lastFireUtc,
        string? activeRunId,
        bool disablePlan,
        bool preserveNextFireUtc,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE runtime.plan
            SET next_fire_utc = CASE WHEN @preserveNext THEN next_fire_utc ELSE @nextFire END,
                next_fire_at = CASE WHEN @preserveNext THEN next_fire_at ELSE @nextFire END,
                last_fire_utc = @lastFire,
                active_run_id = @activeRun,
                enabled = CASE WHEN @disable THEN FALSE ELSE enabled END,
                updated_at = clock_timestamp()
            WHERE plan_id = @pid;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@preserveNext", preserveNextFireUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@nextFire", NpgsqlDbType.TimestampTz) { Value = nextFireUtc.HasValue ? nextFireUtc.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@lastFire", lastFireUtc);
        cmd.Parameters.Add(new NpgsqlParameter("@activeRun", NpgsqlDbType.Text) { Value = (object?)activeRunId ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@disable", disablePlan);
        cmd.Parameters.AddWithValue("@pid", planId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static SchedulePlan ReadPlanRow(NpgsqlDataReader reader)
    {
        var planId = new PlanId(reader.GetString(0));
        var tenantId = new TenantId(reader.GetString(1));
        var solutionIdStr = reader.GetString(2);
        var spiderId = new SpiderId(reader.GetString(3));
        var spiderHash = reader.GetString(4);
        var packageId = reader.GetString(5);
        var packageVersion = reader.GetString(6);
        var scheduleKind = (ScheduleKind)reader.GetInt16(7);
        var cron = reader.IsDBNull(8) ? null : reader.GetString(8);
        TimeSpan? interval = null;
        if (!reader.IsDBNull(9))
        {
            interval = TimeSpan.FromSeconds(reader.GetDouble(9));
        }
        else if (!reader.IsDBNull(10))
        {
            interval = TimeSpan.FromMilliseconds(reader.GetInt64(10));
        }

        var tz = reader.GetString(11);
        var excludedJson = reader.GetString(12);
        var enabled = reader.GetBoolean(13);
        var misfire = (MisfirePolicy)reader.GetInt16(14);
        var overlap = (OverlapPolicy)reader.GetInt16(15);
        var maxCatch = reader.GetInt32(16);
        var rev = new PolicyRevision(reader.GetInt64(17));
        DateTimeOffset? nextFire = reader.IsDBNull(18) ? null : reader.GetFieldValue<DateTimeOffset>(18);
        DateTimeOffset? lastFire = reader.IsDBNull(19) ? null : reader.GetFieldValue<DateTimeOffset>(19);
        DateTimeOffset? oneShot = reader.IsDBNull(20) ? null : reader.GetFieldValue<DateTimeOffset>(20);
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

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask original failure on torn-down connection.
        }
    }

    private const string SelectPlanSql =
        """
        SELECT plan_id, tenant_id, solution_id, spider_id,
               spider_version_hash, package_id, package_version,
               schedule_kind, cron_expression, interval_seconds, interval_ms,
               time_zone_id, excluded_dates_json::text, enabled,
               misfire_policy, overlap_policy, max_catchup_count,
               revision, COALESCE(next_fire_utc, next_fire_at), last_fire_utc,
               one_shot_at_utc, active_run_id, entry_operation_name, entry_input_json
        FROM runtime.plan
        """;
}
