using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Idempotent schema migration runner for SQLite WAL persistence creating all §13.2 authoritative tables and indexes.
/// Enforces <c>PRAGMA journal_mode = WAL</c>, <c>synchronous = FULL</c>, <c>foreign_keys = ON</c>, and <c>busy_timeout</c>.
/// </summary>
public sealed class SqliteMigrationRunner
{
    /// <summary>Gets the identifier of the initial V001 schema migration.</summary>
    public const string InitialSchemaVersion = "V001_InitialSchema";

    /// <summary>Gets the identifier of the additive V002 scheduling, quota authority, and trigger occurrence migration.</summary>
    public const string SchedulingSchemaVersion = "V002_SchedulingQuotaAndTriggers";

    /// <summary>Gets the identifier of the additive V003 open control plane, idempotency, run events, and subscription delivery migration.</summary>
    public const string ControlPlaneSchemaVersion = "V003_OpenControlPlane";

    /// <summary>Gets the identifier of the additive V004 asset catalog, CAS dedup, resume checkpoints, and URL validator migration.</summary>
    public const string AssetCatalogSchemaVersion = "V004_AssetCatalogAndCheckpoints";

    /// <summary>Gets the identifier of the additive V005 L3 cold segment manifests, task blocks, overrides, and block-ordinal task lineage migration.</summary>
    public const string ColdStorageSchemaVersion = "V005_ColdSegmentsAndTaskBlocks";

    /// <summary>Gets the identifier of the additive V006 four-layer incremental state and outbox/inbox delivery migration.</summary>
    public const string IncrementalAndDeliverySchemaVersion = "V006_IncrementalAndDelivery";

    /// <summary>Gets the identifier of the additive V007 cluster membership, versioned routing manifests, rebalance journal, and atomic placement reservation migration.</summary>
    public const string ClusterCoordinationSchemaVersion = "V007_ClusterCoordinationAndRebalance";

    private readonly SqlitePersistenceOptions _options;
    private readonly SqliteConnectionContext? _sharedContext;

    /// <summary>
    /// Initializes a standalone <see cref="SqliteMigrationRunner"/> for <paramref name="options"/>.
    /// </summary>
    public SqliteMigrationRunner(SqlitePersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
    }

    internal SqliteMigrationRunner(SqliteConnectionContext sharedContext)
    {
        ArgumentNullException.ThrowIfNull(sharedContext);
        _sharedContext = sharedContext;
        _options = sharedContext.Options;
    }

    /// <summary>
    /// Configures SQLite WAL durability PRAGMAs and applies all pending versioned migrations idempotently.
    /// </summary>
    /// <returns>The list of migration versions applied during this invocation (empty when already up-to-date).</returns>
    public async ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default)
    {
        if (_sharedContext is not null)
        {
            return await RunWithContextAsync(_sharedContext, ct).ConfigureAwait(false);
        }

        using var localContext = new SqliteConnectionContext(_options);
        return await RunWithContextAsync(localContext, ct).ConfigureAwait(false);
    }

    private static async ValueTask<IReadOnlyList<string>> RunWithContextAsync(
        SqliteConnectionContext context,
        CancellationToken ct)
    {
        var applied = new List<string>();

        // WAL mode must be set outside an active transaction.
        await context.ExecuteExclusiveAsync(
            async (conn, token) =>
            {
                await using var walCmd = conn.CreateCommand();
                walCmd.CommandText = "PRAGMA journal_mode = WAL;";
                _ = await walCmd.ExecuteScalarAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);

        await context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await ExecuteSqlAsync(
                    conn,
                    tx,
                    """
                    CREATE TABLE IF NOT EXISTS schema_migrations (
                        version TEXT PRIMARY KEY,
                        description TEXT NOT NULL,
                        applied_at_utc INTEGER NOT NULL
                    );
                    """,
                    token).ConfigureAwait(false);

                var alreadyApplied = await IsMigrationAppliedAsync(conn, tx, InitialSchemaVersion, token)
                    .ConfigureAwait(false);
                if (!alreadyApplied)
                {
                    await ExecuteSqlAsync(conn, tx, V001InitialSchemaSql, token).ConfigureAwait(false);

                    await using var insertMigration = conn.CreateCommand();
                    insertMigration.Transaction = tx;
                    insertMigration.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertMigration.Parameters.AddWithValue("@v", InitialSchemaVersion);
                    insertMigration.Parameters.AddWithValue("@d", "Initial V7 §13.2 Frontier/Runtime/Cluster/Assets/Events schema");
                    insertMigration.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertMigration.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(InitialSchemaVersion);
                }

                var v002Applied = await IsMigrationAppliedAsync(conn, tx, SchedulingSchemaVersion, token)
                    .ConfigureAwait(false);
                if (!v002Applied)
                {
                    await ExecuteSqlAsync(conn, tx, V002SchedulingSchemaSql, token).ConfigureAwait(false);

                    await using var insertV002 = conn.CreateCommand();
                    insertV002.Transaction = tx;
                    insertV002.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertV002.Parameters.AddWithValue("@v", SchedulingSchemaVersion);
                    insertV002.Parameters.AddWithValue("@d", "Additive V002 cluster_resource_policy, quota_grant extensions, runtime_plan extensions, and runtime_trigger_occurrence");
                    insertV002.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertV002.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(SchedulingSchemaVersion);
                }

                var v003Applied = await IsMigrationAppliedAsync(conn, tx, ControlPlaneSchemaVersion, token)
                    .ConfigureAwait(false);
                if (!v003Applied)
                {
                    await ApplyV003ControlPlaneMigrationAsync(conn, tx, token).ConfigureAwait(false);

                    await using var insertV003 = conn.CreateCommand();
                    insertV003.Transaction = tx;
                    insertV003.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertV003.Parameters.AddWithValue("@v", ControlPlaneSchemaVersion);
                    insertV003.Parameters.AddWithValue("@d", "Additive V003 open control plane: idempotency, control operations, run events/horizon, subscriptions/deliveries, and task/invocation query indexes");
                    insertV003.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertV003.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(ControlPlaneSchemaVersion);
                }

                var v004Applied = await IsMigrationAppliedAsync(conn, tx, AssetCatalogSchemaVersion, token)
                    .ConfigureAwait(false);
                if (!v004Applied)
                {
                    await ApplyV004AssetCatalogMigrationAsync(conn, tx, token).ConfigureAwait(false);

                    await using var insertV004 = conn.CreateCommand();
                    insertV004.Transaction = tx;
                    insertV004.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertV004.Parameters.AddWithValue("@v", AssetCatalogSchemaVersion);
                    insertV004.Parameters.AddWithValue("@d", "Additive V004 asset catalog CAS dedup, references, resumable checkpoints, and URL validators");
                    insertV004.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertV004.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(AssetCatalogSchemaVersion);
                }

                var v005Applied = await IsMigrationAppliedAsync(conn, tx, ColdStorageSchemaVersion, token)
                    .ConfigureAwait(false);
                if (!v005Applied)
                {
                    await ApplyV005ColdStorageMigrationAsync(conn, tx, token).ConfigureAwait(false);

                    await using var insertV005 = conn.CreateCommand();
                    insertV005.Transaction = tx;
                    insertV005.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertV005.Parameters.AddWithValue("@v", ColdStorageSchemaVersion);
                    insertV005.Parameters.AddWithValue("@d", "Additive V005 L3 cold segment manifests, task block manifests, block ordinal overrides, and runtime_task block lineage");
                    insertV005.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertV005.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(ColdStorageSchemaVersion);
                }

                var v006Applied = await IsMigrationAppliedAsync(conn, tx, IncrementalAndDeliverySchemaVersion, token)
                    .ConfigureAwait(false);
                if (!v006Applied)
                {
                    await ApplyV006IncrementalAndDeliveryMigrationAsync(conn, tx, token).ConfigureAwait(false);

                    await using var insertV006 = conn.CreateCommand();
                    insertV006.Transaction = tx;
                    insertV006.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertV006.Parameters.AddWithValue("@v", IncrementalAndDeliverySchemaVersion);
                    insertV006.Parameters.AddWithValue("@d", "Additive V006 events_outbox lease/dead-letter extensions, runtime_incremental_refresh, runtime_incremental_validator, runtime_business_entity, and runtime_business_entity_history");
                    insertV006.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertV006.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(IncrementalAndDeliverySchemaVersion);
                }

                var v007Applied = await IsMigrationAppliedAsync(conn, tx, ClusterCoordinationSchemaVersion, token)
                    .ConfigureAwait(false);
                if (!v007Applied)
                {
                    await ApplyV007ClusterCoordinationMigrationAsync(conn, tx, token).ConfigureAwait(false);

                    await using var insertV007 = conn.CreateCommand();
                    insertV007.Transaction = tx;
                    insertV007.CommandText =
                        "INSERT INTO schema_migrations (version, description, applied_at_utc) VALUES (@v, @d, @t);";
                    insertV007.Parameters.AddWithValue("@v", ClusterCoordinationSchemaVersion);
                    insertV007.Parameters.AddWithValue("@d", "Additive V007 cluster_worker/partition extensions, cluster_routing_manifest, cluster_rebalance, and cluster_placement_reservation");
                    insertV007.Parameters.AddWithValue("@t", DateTimeOffset.UtcNow.UtcTicks);
                    await insertV007.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    applied.Add(ClusterCoordinationSchemaVersion);
                }
            },
            ct).ConfigureAwait(false);

        return applied;
    }

    private static async ValueTask<bool> IsMigrationAppliedAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string version,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT 1 FROM schema_migrations WHERE version = @v LIMIT 1;";
        cmd.Parameters.AddWithValue("@v", version);
        var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is not null;
    }

    private static async ValueTask ExecuteSqlAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string sql,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask ApplyV003ControlPlaneMigrationAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CancellationToken ct)
    {
        await EnsureColumnExistsAsync(conn, tx, "runtime_run", "package_schema_hash", "TEXT NOT NULL DEFAULT ''", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_task", "operation_name", "TEXT NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_task", "handler_name", "TEXT NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_invocation", "tenant_id", "TEXT NOT NULL DEFAULT ''", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_invocation", "spider_version", "TEXT NOT NULL DEFAULT ''", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_invocation", "package_content_hash", "TEXT NOT NULL DEFAULT ''", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_invocation", "business_key", "TEXT NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "cluster_worker", "role", "TEXT NOT NULL DEFAULT 'all'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_plan", "entry_operation_name", "TEXT NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_plan", "entry_input_json", "TEXT NULL", ct)
            .ConfigureAwait(false);

        await ExecuteSqlAsync(conn, tx, V003ControlPlaneTablesAndIndexesSql, ct).ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "events_subscription_delivery", "event_type", "TEXT NOT NULL DEFAULT ''", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "events_subscription_delivery", "payload_json", "TEXT NOT NULL DEFAULT '{}'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "events_subscription_delivery", "next_attempt_at_utc", "INTEGER NOT NULL DEFAULT 0", ct)
            .ConfigureAwait(false);
    }

    private static async ValueTask ApplyV004AssetCatalogMigrationAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CancellationToken ct)
    {
        await EnsureColumnExistsAsync(conn, tx, "assets_object", "content_sha256", "TEXT NOT NULL DEFAULT ''", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "assets_object", "size_bytes", "INTEGER NOT NULL DEFAULT 0", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "assets_object", "media_type", "TEXT NOT NULL DEFAULT 'application/octet-stream'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "assets_object", "durability_class", "INTEGER NOT NULL DEFAULT 1", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "assets_object", "etag", "TEXT NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "assets_object", "retention_until_utc", "INTEGER NULL", ct)
            .ConfigureAwait(false);

        await ExecuteSqlAsync(conn, tx, V004AssetCatalogTablesAndIndexesSql, ct).ConfigureAwait(false);
    }

    private static async ValueTask ApplyV005ColdStorageMigrationAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CancellationToken ct)
    {
        await EnsureColumnExistsAsync(conn, tx, "runtime_task", "block_id", "TEXT NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_task", "block_ordinal", "INTEGER NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "runtime_run", "skipped_cancelled_count", "INTEGER NOT NULL DEFAULT 0", ct)
            .ConfigureAwait(false);

        await ExecuteSqlAsync(conn, tx, V005ColdStorageTablesAndIndexesSql, ct).ConfigureAwait(false);
    }

    private static async ValueTask ApplyV006IncrementalAndDeliveryMigrationAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CancellationToken ct)
    {
        await EnsureColumnExistsAsync(conn, tx, "events_inbox", "status", "INTEGER NOT NULL DEFAULT 1", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "events_inbox", "processing_lease_until_utc", "INTEGER NULL", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "events_inbox", "processing_epoch", "INTEGER NOT NULL DEFAULT 0", ct)
            .ConfigureAwait(false);

        await ExecuteSqlAsync(conn, tx, V006IncrementalAndDeliveryTablesAndIndexesSql, ct).ConfigureAwait(false);
    }

    private static async ValueTask ApplyV007ClusterCoordinationMigrationAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CancellationToken ct)
    {
        await EnsureColumnExistsAsync(conn, tx, "cluster_worker", "pool_id", "TEXT NOT NULL DEFAULT 'default'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "cluster_worker", "labels_json", "TEXT NOT NULL DEFAULT '{}'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "cluster_worker", "protocol_versions_json", "TEXT NOT NULL DEFAULT '[\"v1\"]'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "cluster_partition", "status", "TEXT NOT NULL DEFAULT 'Active'", ct)
            .ConfigureAwait(false);
        await EnsureColumnExistsAsync(conn, tx, "cluster_partition", "updated_at_utc", "INTEGER NOT NULL DEFAULT 0", ct)
            .ConfigureAwait(false);

        await ExecuteSqlAsync(conn, tx, V007ClusterCoordinationTablesAndIndexesSql, ct).ConfigureAwait(false);
    }

    private static async ValueTask EnsureColumnExistsAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string tableName,
        string columnName,
        string columnDefinition,
        CancellationToken ct)
    {
        var exists = false;
        await using (var pragmaCmd = conn.CreateCommand())
        {
            pragmaCmd.Transaction = tx;
            pragmaCmd.CommandText = $"PRAGMA table_info({tableName});";
            await using var reader = await pragmaCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                if (string.Equals(reader.GetString(1), columnName, StringComparison.OrdinalIgnoreCase))
                {
                    exists = true;
                    break;
                }
            }
        }

        if (!exists)
        {
            await ExecuteSqlAsync(
                conn,
                tx,
                $"ALTER TABLE {tableName} ADD COLUMN {columnName} {columnDefinition};",
                ct).ConfigureAwait(false);
        }
    }

    private const string V001InitialSchemaSql =
        """
        CREATE TABLE IF NOT EXISTS runtime_id_allocator (
            namespace TEXT PRIMARY KEY,
            next_id INTEGER NOT NULL CHECK (next_id >= 1),
            updated_at_utc INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS runtime_run (
            run_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            solution_id TEXT NOT NULL,
            spider_id TEXT NOT NULL,
            package_id TEXT NOT NULL,
            package_version TEXT NOT NULL,
            package_content_hash TEXT NOT NULL,
            idempotency_key TEXT NOT NULL UNIQUE,
            state INTEGER NOT NULL,
            pause_mode INTEGER NULL,
            revision INTEGER NOT NULL DEFAULT 0,
            is_continuous INTEGER NOT NULL DEFAULT 0,
            discovered_count INTEGER NOT NULL DEFAULT 0,
            admitted_count INTEGER NOT NULL DEFAULT 0,
            duplicate_count INTEGER NOT NULL DEFAULT 0,
            unexpanded_count INTEGER NOT NULL DEFAULT 0,
            transfer_pending_count INTEGER NOT NULL DEFAULT 0,
            created_at_utc INTEGER NOT NULL,
            started_at_utc INTEGER NULL,
            completed_at_utc INTEGER NULL,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_run_state_updated
            ON runtime_run (state, updated_at_utc);

        CREATE TABLE IF NOT EXISTS runtime_task (
            task_id INTEGER PRIMARY KEY CHECK (task_id > 0),
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            partition_id INTEGER NOT NULL,
            source_id TEXT NOT NULL,
            task_kind INTEGER NOT NULL,
            state INTEGER NOT NULL,
            priority_bucket INTEGER NOT NULL,
            available_at_utc INTEGER NOT NULL,
            deadline_utc INTEGER NULL,
            lease_owner TEXT NULL,
            lease_epoch INTEGER NOT NULL DEFAULT 0,
            lease_until_utc INTEGER NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 3,
            parent_task_id INTEGER NULL,
            child_ordinal INTEGER NULL,
            business_key TEXT NULL,
            spec_json BLOB NOT NULL,
            created_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_task_parent_child
            ON runtime_task (parent_task_id, child_ordinal)
            WHERE parent_task_id IS NOT NULL AND child_ordinal IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_ready
            ON runtime_task (partition_id, priority_bucket DESC, available_at_utc, task_id)
            WHERE state = 1;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_lease_expiry
            ON runtime_task (partition_id, lease_until_utc, task_id)
            WHERE state IN (2, 3);

        CREATE INDEX IF NOT EXISTS ix_runtime_task_retry_due
            ON runtime_task (partition_id, available_at_utc, task_id)
            WHERE state = 5;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_run_state
            ON runtime_task (run_id, state, task_id);

        CREATE TABLE IF NOT EXISTS runtime_attempt (
            task_id INTEGER NOT NULL REFERENCES runtime_task(task_id),
            lease_epoch INTEGER NOT NULL,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            worker_id TEXT NOT NULL,
            resulting_state INTEGER NOT NULL,
            error_category INTEGER NOT NULL DEFAULT 0,
            error_summary TEXT NULL,
            commit_idempotency_key TEXT NULL,
            started_at_utc INTEGER NOT NULL,
            completed_at_utc INTEGER NULL,
            PRIMARY KEY (task_id, lease_epoch)
        );

        CREATE TABLE IF NOT EXISTS runtime_checkpoint (
            task_id INTEGER NOT NULL REFERENCES runtime_task(task_id),
            checkpoint_kind TEXT NOT NULL,
            version INTEGER NOT NULL,
            payload_utf8 BLOB NOT NULL,
            cursor_value TEXT NULL,
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (task_id, checkpoint_kind)
        );

        CREATE TABLE IF NOT EXISTS runtime_result (
            result_seq INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            task_id INTEGER NOT NULL REFERENCES runtime_task(task_id),
            result_key TEXT NOT NULL,
            schema_name TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            payload_utf8 BLOB NOT NULL,
            business_key TEXT NULL,
            content_hash TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            UNIQUE (task_id, result_key, schema_version)
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_result_run_seq
            ON runtime_result (run_id, result_seq);

        CREATE TABLE IF NOT EXISTS frontier_key_index (
            tenant_id TEXT NOT NULL,
            dedup_scope TEXT NOT NULL,
            source_id TEXT NOT NULL,
            auth_scope TEXT NOT NULL,
            task_kind INTEGER NOT NULL,
            normalizer_version INTEGER NOT NULL,
            fingerprint_hi INTEGER NOT NULL,
            fingerprint_lo INTEGER NOT NULL,
            collision_ordinal INTEGER NOT NULL,
            canonical_key_bytes BLOB NOT NULL,
            task_id INTEGER NOT NULL REFERENCES runtime_task(task_id),
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            created_at_utc INTEGER NOT NULL,
            PRIMARY KEY (
                tenant_id,
                dedup_scope,
                source_id,
                auth_scope,
                task_kind,
                normalizer_version,
                fingerprint_hi,
                fingerprint_lo,
                collision_ordinal
            )
        );

        CREATE TABLE IF NOT EXISTS frontier_producer (
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            producer_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            is_sealed INTEGER NOT NULL DEFAULT 0,
            sealed_at_utc INTEGER NULL,
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (run_id, producer_id)
        );

        CREATE TABLE IF NOT EXISTS events_outbox (
            event_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            task_id INTEGER NULL,
            topic TEXT NOT NULL,
            event_type TEXT NOT NULL,
            schema_version INTEGER NOT NULL DEFAULT 1,
            payload_utf8 BLOB NOT NULL,
            partition_key TEXT NULL,
            status INTEGER NOT NULL DEFAULT 0,
            delivery_attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at_utc INTEGER NOT NULL,
            last_error TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            delivered_at_utc INTEGER NULL
        );

        CREATE INDEX IF NOT EXISTS ix_events_outbox_pending
            ON events_outbox (status, next_attempt_at_utc);

        CREATE TABLE IF NOT EXISTS events_inbox (
            event_id TEXT NOT NULL,
            consumer_id TEXT NOT NULL,
            processed_at_utc INTEGER NOT NULL,
            PRIMARY KEY (event_id, consumer_id)
        );

        CREATE TABLE IF NOT EXISTS assets_object (
            object_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            store_id TEXT NOT NULL,
            object_key TEXT NOT NULL,
            sha256_hex TEXT NOT NULL,
            byte_length INTEGER NOT NULL,
            content_type TEXT NOT NULL,
            version_tag TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            UNIQUE (tenant_id, store_id, object_key)
        );

        CREATE TABLE IF NOT EXISTS assets_reference (
            ref_id TEXT PRIMARY KEY,
            object_id TEXT NOT NULL REFERENCES assets_object(object_id),
            tenant_id TEXT NOT NULL,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            task_id INTEGER NULL,
            business_key TEXT NULL,
            created_at_utc INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cluster_worker (
            worker_id TEXT PRIMARY KEY,
            incarnation INTEGER NOT NULL,
            zone TEXT NOT NULL,
            capabilities_json TEXT NOT NULL,
            plugin_versions_json TEXT NOT NULL,
            capacity_json TEXT NOT NULL,
            state INTEGER NOT NULL,
            last_seen_utc INTEGER NOT NULL,
            telemetry_seq INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cluster_partition (
            partition_id INTEGER PRIMARY KEY,
            route_version INTEGER NOT NULL,
            shard_id TEXT NOT NULL,
            owner_id TEXT NULL,
            owner_epoch INTEGER NOT NULL DEFAULT 0,
            lease_until_utc INTEGER NULL,
            phase INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS cluster_quota_grant (
            grant_id TEXT PRIMARY KEY,
            resource_kind INTEGER NOT NULL,
            scope_vector_ref TEXT NOT NULL,
            window_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            worker_incarnation INTEGER NOT NULL,
            policy_revision INTEGER NOT NULL,
            quota_epoch INTEGER NOT NULL,
            granted INTEGER NOT NULL,
            consumed_or_returned INTEGER NOT NULL DEFAULT 0,
            expires_at_utc INTEGER NOT NULL,
            safe_reclaim_state INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS runtime_plan (
            plan_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            spider_id TEXT NOT NULL,
            cron_expression TEXT NULL,
            interval_ticks INTEGER NULL,
            time_zone_id TEXT NOT NULL,
            enabled INTEGER NOT NULL,
            misfire_policy INTEGER NOT NULL,
            overlap_policy INTEGER NOT NULL,
            max_catchup_count INTEGER NOT NULL,
            revision INTEGER NOT NULL,
            next_fire_at_utc INTEGER NULL,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS runtime_invocation (
            invocation_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            root_task_id INTEGER NOT NULL REFERENCES runtime_task(task_id),
            spider_id TEXT NOT NULL,
            operation_id TEXT NOT NULL,
            state INTEGER NOT NULL,
            result_payload_utf8 BLOB NOT NULL,
            error_summary TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            completed_at_utc INTEGER NULL
        );
        """;

    private const string V002SchedulingSchemaSql =
        """
        CREATE TABLE IF NOT EXISTS cluster_resource_policy (
            scope_kind INTEGER NOT NULL,
            scope_id TEXT NOT NULL,
            resource_kind INTEGER NOT NULL,
            limit_value INTEGER NOT NULL CHECK (limit_value >= 0),
            burst_capacity INTEGER NOT NULL DEFAULT 0 CHECK (burst_capacity >= 0),
            window_seconds INTEGER NOT NULL DEFAULT 1 CHECK (window_seconds >= 0),
            revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
            enforcement_state INTEGER NOT NULL DEFAULT 0,
            is_inherited_default INTEGER NOT NULL DEFAULT 0,
            in_flight INTEGER NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
            frozen_in_flight INTEGER NOT NULL DEFAULT 0 CHECK (frozen_in_flight >= 0),
            total_granted INTEGER NOT NULL DEFAULT 0 CHECK (total_granted >= 0),
            tokens REAL NOT NULL DEFAULT 0,
            last_refill_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (scope_kind, scope_id, resource_kind)
        );

        CREATE TABLE IF NOT EXISTS cluster_resource_policy_meta (
            meta_key INTEGER PRIMARY KEY CHECK (meta_key = 1),
            catalog_version INTEGER NOT NULL DEFAULT 0 CHECK (catalog_version >= 0),
            updated_at_utc INTEGER NOT NULL DEFAULT 0
        );

        INSERT OR IGNORE INTO cluster_resource_policy_meta (meta_key, catalog_version, updated_at_utc)
        VALUES (1, 0, 0);

        ALTER TABLE cluster_quota_grant ADD COLUMN scope_keys_json TEXT NOT NULL DEFAULT '[]';
        ALTER TABLE cluster_quota_grant ADD COLUMN granted_qty INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE cluster_quota_grant ADD COLUMN returned_qty INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE cluster_quota_grant ADD COLUMN state INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE cluster_quota_grant ADD COLUMN created_at_utc INTEGER NOT NULL DEFAULT 0;

        CREATE INDEX IF NOT EXISTS ix_cluster_quota_grant_worker_state
            ON cluster_quota_grant (worker_id, worker_incarnation, state);

        ALTER TABLE runtime_plan ADD COLUMN schedule_kind INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE runtime_plan ADD COLUMN interval_seconds REAL NULL;
        ALTER TABLE runtime_plan ADD COLUMN solution_id TEXT NOT NULL DEFAULT 'default';
        ALTER TABLE runtime_plan ADD COLUMN spider_version_hash TEXT NOT NULL DEFAULT '';
        ALTER TABLE runtime_plan ADD COLUMN package_id TEXT NOT NULL DEFAULT '';
        ALTER TABLE runtime_plan ADD COLUMN package_version TEXT NOT NULL DEFAULT '1.0.0';
        ALTER TABLE runtime_plan ADD COLUMN excluded_dates_json TEXT NOT NULL DEFAULT '[]';
        ALTER TABLE runtime_plan ADD COLUMN next_fire_utc INTEGER NULL;
        ALTER TABLE runtime_plan ADD COLUMN last_fire_utc INTEGER NULL;
        ALTER TABLE runtime_plan ADD COLUMN one_shot_at_utc INTEGER NULL;
        ALTER TABLE runtime_plan ADD COLUMN active_run_id TEXT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_plan_due
            ON runtime_plan (enabled, next_fire_utc)
            WHERE enabled = 1 AND next_fire_utc IS NOT NULL;

        CREATE TABLE IF NOT EXISTS runtime_trigger_occurrence (
            plan_id TEXT NOT NULL REFERENCES runtime_plan(plan_id),
            scheduled_fire_utc INTEGER NOT NULL,
            occurrence_seq INTEGER NOT NULL DEFAULT 0,
            run_id TEXT NULL REFERENCES runtime_run(run_id),
            schedule_revision INTEGER NOT NULL,
            claimed_by TEXT NOT NULL,
            claimed_at_utc INTEGER NOT NULL,
            PRIMARY KEY (plan_id, scheduled_fire_utc)
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_trigger_occurrence_run
            ON runtime_trigger_occurrence (run_id)
            WHERE run_id IS NOT NULL;

        CREATE INDEX IF NOT EXISTS idx_runtime_trigger_occurrence_plan_seq
            ON runtime_trigger_occurrence (plan_id, occurrence_seq);
        """;

    private const string V003ControlPlaneTablesAndIndexesSql =
        """
        CREATE INDEX IF NOT EXISTS ix_runtime_run_tenant_created
            ON runtime_run (tenant_id, created_at_utc DESC);

        CREATE INDEX IF NOT EXISTS ix_runtime_task_run_bkey
            ON runtime_task (run_id, business_key, task_id)
            WHERE business_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_bkey
            ON runtime_task (business_key, task_id)
            WHERE business_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_run_source_op
            ON runtime_task (run_id, source_id, operation_name, task_id);

        CREATE INDEX IF NOT EXISTS ix_runtime_result_run_bkey
            ON runtime_result (run_id, business_key, result_seq)
            WHERE business_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_invocation_tenant_created
            ON runtime_invocation (tenant_id, created_at_utc DESC);

        CREATE TABLE IF NOT EXISTS runtime_idempotency_key (
            tenant_id TEXT NOT NULL,
            scope_key TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            request_body_sha256 TEXT NOT NULL,
            status_code INTEGER NOT NULL DEFAULT 0,
            response_json TEXT NULL,
            completed INTEGER NOT NULL DEFAULT 0,
            created_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (tenant_id, scope_key, idempotency_key)
        );

        CREATE TABLE IF NOT EXISTS runtime_control_operation (
            operation_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            target_id TEXT NOT NULL,
            state INTEGER NOT NULL,
            expected_revision INTEGER NULL,
            applied_revision INTEGER NULL,
            summary TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL,
            completed_at_utc INTEGER NULL
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_control_operation_tenant
            ON runtime_control_operation (tenant_id, created_at_utc DESC);

        CREATE TABLE IF NOT EXISTS events_run_event (
            event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            tenant_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            occurred_at_utc INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_events_run_event_run_seq
            ON events_run_event (run_id, event_seq);

        CREATE TABLE IF NOT EXISTS events_run_event_horizon (
            run_id TEXT PRIMARY KEY REFERENCES runtime_run(run_id),
            min_retained_seq INTEGER NOT NULL DEFAULT 1,
            latest_seq INTEGER NOT NULL DEFAULT 0,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS events_subscription (
            subscription_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            target_kind INTEGER NOT NULL,
            endpoint_ref TEXT NOT NULL,
            filter_json TEXT NOT NULL,
            secret_ref TEXT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_events_subscription_tenant
            ON events_subscription (tenant_id, enabled);

        CREATE TABLE IF NOT EXISTS events_subscription_delivery (
            delivery_id TEXT PRIMARY KEY,
            subscription_id TEXT NOT NULL REFERENCES events_subscription(subscription_id),
            tenant_id TEXT NOT NULL,
            event_seq INTEGER NOT NULL,
            event_type TEXT NOT NULL DEFAULT '',
            payload_json TEXT NOT NULL DEFAULT '{}',
            attempt_count INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL DEFAULT 0,
            last_status_code INTEGER NULL,
            last_error TEXT NULL,
            next_attempt_at_utc INTEGER NOT NULL DEFAULT 0,
            created_at_utc INTEGER NOT NULL,
            delivered_at_utc INTEGER NULL
        );

        CREATE INDEX IF NOT EXISTS ix_events_subscription_delivery_sub_id
            ON events_subscription_delivery (subscription_id, delivery_id);

        CREATE INDEX IF NOT EXISTS ix_events_subscription_delivery_pending
            ON events_subscription_delivery (status, next_attempt_at_utc);
        """;

    private const string V004AssetCatalogTablesAndIndexesSql =
        """
        UPDATE assets_object
        SET content_sha256 = sha256_hex,
            size_bytes = byte_length,
            media_type = content_type,
            etag = version_tag
        WHERE content_sha256 = '';

        CREATE UNIQUE INDEX IF NOT EXISTS ux_assets_object_tenant_sha256
            ON assets_object (tenant_id, content_sha256);

        CREATE INDEX IF NOT EXISTS ix_assets_object_store_key
            ON assets_object (store_id, object_key);

        CREATE INDEX IF NOT EXISTS ix_assets_object_retention
            ON assets_object (retention_until_utc)
            WHERE retention_until_utc IS NOT NULL;

        CREATE TABLE IF NOT EXISTS assets_reference_v4 (
            reference_id TEXT PRIMARY KEY,
            ref_id TEXT NOT NULL UNIQUE,
            object_id TEXT NOT NULL REFERENCES assets_object(object_id),
            tenant_id TEXT NOT NULL,
            run_id TEXT NULL,
            task_id INTEGER NULL,
            source_id TEXT NOT NULL DEFAULT '',
            canonical_url TEXT NOT NULL DEFAULT '',
            business_key TEXT NULL,
            created_at_utc INTEGER NOT NULL
        );

        INSERT OR IGNORE INTO assets_reference_v4 (
            reference_id, ref_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, business_key, created_at_utc
        )
        SELECT ref_id, ref_id, object_id, tenant_id, run_id, task_id, '', '', business_key, created_at_utc
        FROM assets_reference;

        DROP TABLE assets_reference;
        ALTER TABLE assets_reference_v4 RENAME TO assets_reference;

        CREATE INDEX IF NOT EXISTS ix_assets_reference_object_id
            ON assets_reference (object_id);

        CREATE INDEX IF NOT EXISTS ix_assets_reference_tenant_run_task
            ON assets_reference (tenant_id, run_id, task_id);

        CREATE TABLE IF NOT EXISTS assets_checkpoint (
            tenant_id TEXT NOT NULL,
            asset_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            strong_etag TEXT NULL,
            last_modified_utc INTEGER NULL,
            total_bytes INTEGER NULL,
            flushed_bytes INTEGER NOT NULL DEFAULT 0 CHECK (flushed_bytes >= 0),
            staging_key TEXT NULL,
            staging_file_path TEXT NULL,
            multipart_upload_id TEXT NULL,
            uploaded_parts_json TEXT NOT NULL DEFAULT '[]',
            chunk_digests_json TEXT NOT NULL DEFAULT '[]',
            version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (tenant_id, asset_id)
        );

        CREATE INDEX IF NOT EXISTS ix_assets_checkpoint_tenant_updated
            ON assets_checkpoint (tenant_id, updated_at_utc);

        CREATE INDEX IF NOT EXISTS ix_assets_checkpoint_staging_key
            ON assets_checkpoint (staging_key)
            WHERE staging_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_assets_checkpoint_multipart_upload_id
            ON assets_checkpoint (multipart_upload_id)
            WHERE multipart_upload_id IS NOT NULL;

        CREATE TABLE IF NOT EXISTS assets_pending_delete (
            store_id TEXT NOT NULL,
            object_key TEXT NOT NULL,
            deleted_at_utc INTEGER NOT NULL,
            PRIMARY KEY (store_id, object_key)
        );

        CREATE INDEX IF NOT EXISTS ix_assets_pending_delete_store_time
            ON assets_pending_delete (store_id, deleted_at_utc);

        CREATE TABLE IF NOT EXISTS assets_url_validator (
            tenant_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            auth_scope TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            etag TEXT NULL,
            last_modified_utc INTEGER NULL,
            object_id TEXT NULL REFERENCES assets_object(object_id) ON DELETE SET NULL,
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (tenant_id, source_id, auth_scope, canonical_url)
        );
        """;

    private const string V005ColdStorageTablesAndIndexesSql =
        """
        CREATE TABLE IF NOT EXISTS frontier_segment_manifest (
            segment_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL DEFAULT '',
            partition_id INTEGER NOT NULL,
            store_id TEXT NOT NULL,
            object_key TEXT NOT NULL,
            format_version INTEGER NOT NULL,
            record_count INTEGER NOT NULL,
            total_bytes INTEGER NOT NULL,
            sha256_hex TEXT NOT NULL,
            generation INTEGER NOT NULL,
            status INTEGER NOT NULL DEFAULT 0,
            sealed_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_frontier_segment_manifest_part_status
            ON frontier_segment_manifest (partition_id, status, segment_id);

        CREATE INDEX IF NOT EXISTS ix_frontier_segment_manifest_tenant_status
            ON frontier_segment_manifest (tenant_id, status, segment_id);

        CREATE TABLE IF NOT EXISTS frontier_block (
            block_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime_run(run_id),
            tenant_id TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            source_id TEXT NOT NULL,
            layout INTEGER NOT NULL,
            segment_id TEXT NOT NULL,
            store_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            total_ordinals INTEGER NOT NULL,
            cursor_ordinal INTEGER NOT NULL DEFAULT 0,
            priority_class INTEGER NOT NULL DEFAULT 1,
            default_due_at_utc INTEGER NULL,
            sha256_hex TEXT NOT NULL,
            schema_hash TEXT NOT NULL,
            status INTEGER NOT NULL DEFAULT 1,
            created_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_frontier_block_run_expandable
            ON frontier_block (run_id, status, priority_class DESC, default_due_at_utc, block_id);

        CREATE TABLE IF NOT EXISTS frontier_block_override (
            block_id TEXT NOT NULL REFERENCES frontier_block(block_id),
            tenant_id TEXT NOT NULL,
            ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
            override_kind INTEGER NOT NULL,
            new_priority INTEGER NULL,
            new_due_at_utc INTEGER NULL,
            revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
            created_at_utc INTEGER NOT NULL,
            PRIMARY KEY (block_id, ordinal)
        );

        CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_task_block_ordinal
            ON runtime_task (block_id, block_ordinal)
            WHERE block_id IS NOT NULL;
        """;

    private const string V006IncrementalAndDeliveryTablesAndIndexesSql =
        """
        CREATE TABLE IF NOT EXISTS events_outbox_v6 (
            event_id TEXT PRIMARY KEY,
            run_id TEXT NULL,
            tenant_id TEXT NULL,
            task_id INTEGER NULL,
            topic TEXT NOT NULL,
            event_type TEXT NOT NULL,
            schema_version INTEGER NOT NULL DEFAULT 1,
            payload_utf8 BLOB NOT NULL,
            partition_key TEXT NULL,
            status INTEGER NOT NULL DEFAULT 0,
            delivery_attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at_utc INTEGER NOT NULL,
            claimed_until_utc INTEGER NULL,
            claim_epoch INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            delivered_at_utc INTEGER NULL,
            dead_lettered_at_utc INTEGER NULL
        );

        INSERT OR IGNORE INTO events_outbox_v6 (
            event_id, run_id, tenant_id, task_id, topic, event_type, schema_version,
            payload_utf8, partition_key, status, delivery_attempts, next_attempt_at_utc,
            claimed_until_utc, claim_epoch, last_error, created_at_utc, delivered_at_utc, dead_lettered_at_utc
        )
        SELECT event_id, run_id, NULL, task_id, topic, event_type, schema_version,
               payload_utf8, partition_key, status, delivery_attempts, next_attempt_at_utc,
               NULL, 0, last_error, created_at_utc, delivered_at_utc, NULL
        FROM events_outbox;

        DROP TABLE events_outbox;
        ALTER TABLE events_outbox_v6 RENAME TO events_outbox;

        CREATE INDEX IF NOT EXISTS ix_events_outbox_pending
            ON events_outbox (status, next_attempt_at_utc);

        CREATE INDEX IF NOT EXISTS ix_events_outbox_claimable
            ON events_outbox (next_attempt_at_utc, created_at_utc, event_id)
            WHERE status = 0;

        CREATE INDEX IF NOT EXISTS ix_events_inbox_consumer_event
            ON events_inbox (consumer_id, event_id);

        CREATE TABLE IF NOT EXISTS runtime_incremental_refresh (
            tenant_id TEXT NOT NULL,
            group_id TEXT NOT NULL,
            entity_key TEXT NOT NULL,
            last_checked_at_utc INTEGER NOT NULL,
            last_changed_at_utc INTEGER NULL,
            consecutive_unchanged INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_unchanged >= 0),
            observed_change_rate REAL NOT NULL DEFAULT 0.0 CHECK (observed_change_rate >= 0.0 AND observed_change_rate <= 1.0),
            current_interval_ticks INTEGER NOT NULL CHECK (current_interval_ticks > 0),
            next_check_at_utc INTEGER NOT NULL,
            last_full_rescan_at_utc INTEGER NULL,
            last_cursor TEXT NULL,
            version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (tenant_id, group_id, entity_key)
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_incremental_refresh_due
            ON runtime_incremental_refresh (tenant_id, group_id, next_check_at_utc, entity_key);

        CREATE TABLE IF NOT EXISTS runtime_incremental_validator (
            tenant_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            auth_scope TEXT NOT NULL,
            vary_key TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            etag TEXT NULL,
            last_modified_utc INTEGER NULL,
            api_version_or_cursor TEXT NULL,
            parser_version TEXT NOT NULL,
            schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
            cached_content_sha256 TEXT NULL,
            cached_payload_ref TEXT NULL,
            updated_at_utc INTEGER NOT NULL,
            PRIMARY KEY (tenant_id, source_id, auth_scope, vary_key, canonical_url)
        );

        CREATE TABLE IF NOT EXISTS runtime_business_entity (
            tenant_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_key TEXT NOT NULL,
            business_hash_sha256 TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
            parser_version TEXT NOT NULL,
            schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
            canonical_payload_json TEXT NOT NULL,
            source_id TEXT NOT NULL,
            last_checked_at_utc INTEGER NOT NULL,
            last_changed_at_utc INTEGER NOT NULL,
            last_run_id TEXT NULL,
            last_task_id INTEGER NULL,
            PRIMARY KEY (tenant_id, entity_type, entity_key)
        );

        CREATE TABLE IF NOT EXISTS runtime_business_entity_history (
            tenant_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_key TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1),
            business_hash_sha256 TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
            canonical_payload_json TEXT NOT NULL,
            source_id TEXT NOT NULL,
            run_id TEXT NULL,
            task_id INTEGER NULL,
            changed_at_utc INTEGER NOT NULL,
            PRIMARY KEY (tenant_id, entity_type, entity_key, version),
            FOREIGN KEY (tenant_id, entity_type, entity_key)
                REFERENCES runtime_business_entity (tenant_id, entity_type, entity_key)
        );
        """;

    private const string V007ClusterCoordinationTablesAndIndexesSql =
        """
        UPDATE cluster_partition
        SET status = CASE phase
            WHEN 1 THEN 'Draining'
            WHEN 2 THEN 'Checkpointed'
            WHEN 3 THEN 'OwnerTransferred'
            WHEN 4 THEN 'Expired'
            WHEN 5 THEN 'Fenced'
            WHEN 6 THEN 'Recovering'
            ELSE 'Active'
        END
        WHERE phase <> 0 AND status = 'Active';

        CREATE INDEX IF NOT EXISTS ix_cluster_worker_pool_state
            ON cluster_worker (pool_id, state, last_seen_utc);

        CREATE INDEX IF NOT EXISTS ix_cluster_partition_lease_until
            ON cluster_partition (lease_until_utc);

        CREATE TABLE IF NOT EXISTS cluster_routing_manifest (
            route_version INTEGER PRIMARY KEY CHECK (route_version >= 1),
            virtual_partition_count INTEGER NOT NULL CHECK (virtual_partition_count > 0),
            shards_json TEXT NOT NULL,
            bucket_to_shard_json TEXT NOT NULL,
            hot_source_split_json TEXT NOT NULL,
            created_at_utc INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cluster_rebalance (
            operation_id TEXT PRIMARY KEY,
            partition_id INTEGER NOT NULL,
            old_owner TEXT NULL,
            new_owner TEXT NULL,
            old_epoch INTEGER NOT NULL,
            new_epoch INTEGER NOT NULL,
            phase INTEGER NOT NULL,
            is_forced INTEGER NOT NULL DEFAULT 0,
            checkpoint_json TEXT NULL,
            created_at_utc INTEGER NOT NULL,
            updated_at_utc INTEGER NOT NULL,
            completed_at_utc INTEGER NULL
        );

        CREATE UNIQUE INDEX IF NOT EXISTS ux_cluster_rebalance_active_partition
            ON cluster_rebalance (partition_id)
            WHERE completed_at_utc IS NULL;

        CREATE INDEX IF NOT EXISTS ix_cluster_rebalance_partition_updated
            ON cluster_rebalance (partition_id, updated_at_utc DESC);

        CREATE TABLE IF NOT EXISTS cluster_placement_reservation (
            reservation_id TEXT PRIMARY KEY,
            request_id TEXT NOT NULL UNIQUE,
            worker_id TEXT NOT NULL,
            worker_incarnation INTEGER NOT NULL,
            pool_id TEXT NOT NULL,
            reserved_memory_bytes INTEGER NOT NULL DEFAULT 0 CHECK (reserved_memory_bytes >= 0),
            reserved_disk_bytes INTEGER NOT NULL DEFAULT 0 CHECK (reserved_disk_bytes >= 0),
            reserved_bandwidth_bps INTEGER NOT NULL DEFAULT 0 CHECK (reserved_bandwidth_bps >= 0),
            reserved_cpu_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_cpu_slots >= 0),
            reserved_http_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_http_slots >= 0),
            reserved_asset_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_asset_slots >= 0),
            reserved_browser_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_browser_slots >= 0),
            policy_revision INTEGER NOT NULL DEFAULT 0,
            expires_at_utc INTEGER NOT NULL,
            bound INTEGER NOT NULL DEFAULT 0,
            bound_at_utc INTEGER NULL,
            created_at_utc INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_cluster_placement_reservation_worker_expiry
            ON cluster_placement_reservation (worker_id, worker_incarnation, expires_at_utc);
        """;
}
