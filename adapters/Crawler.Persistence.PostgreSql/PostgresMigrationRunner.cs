using Npgsql;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Advisory-lock guarded idempotent PostgreSQL migration runner creating all §13.2 schemas
/// (<c>runtime</c>, <c>frontier</c>, <c>cluster</c>, <c>assets</c>, <c>events</c>), tables, and indexes.
/// Safe to execute concurrently across multiple starting cluster nodes.
/// </summary>
public sealed class PostgresMigrationRunner
{
    /// <summary>Gets the version identifier of the initial V001 migration.</summary>
    public const string InitialSchemaVersion = "V001_InitialSchema";

    /// <summary>Gets the version identifier of the additive V002 scheduling, quota authority, and trigger occurrence migration.</summary>
    public const string SchedulingSchemaVersion = "V002_SchedulingQuotaAndTriggers";

    /// <summary>Gets the version identifier of the additive V003 open control plane, idempotency, run events, and subscription delivery migration.</summary>
    public const string ControlPlaneSchemaVersion = "V003_OpenControlPlane";

    /// <summary>Gets the version identifier of the additive V004 asset catalog, CAS dedup, resume checkpoints, and URL validator migration.</summary>
    public const string AssetCatalogSchemaVersion = "V004_AssetCatalogAndCheckpoints";

    /// <summary>Gets the version identifier of the additive V005 L3 cold segment manifests, task blocks, overrides, and block-ordinal task lineage migration.</summary>
    public const string ColdStorageSchemaVersion = "V005_ColdSegmentsAndTaskBlocks";

    /// <summary>Gets the version identifier of the additive V006 four-layer incremental state and outbox/inbox delivery migration.</summary>
    public const string IncrementalAndDeliverySchemaVersion = "V006_IncrementalAndDelivery";

    /// <summary>Gets the version identifier of the additive V007 cluster membership, versioned routing manifests, rebalance journal, and atomic placement reservation migration.</summary>
    public const string ClusterCoordinationSchemaVersion = "V007_ClusterCoordinationAndRebalance";

    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource? _sharedDataSource;

    /// <summary>
    /// Initializes a standalone <see cref="PostgresMigrationRunner"/>.
    /// </summary>
    public PostgresMigrationRunner(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
    }

    internal PostgresMigrationRunner(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _sharedDataSource = sharedDataSource;
    }

    /// <summary>
    /// Acquires the PostgreSQL migration <c>pg_advisory_lock</c>, creates all §13.2 schemas and tables idempotently,
    /// records applied versions in <c>runtime.schema_migrations</c>, and releases the advisory lock.
    /// </summary>
    /// <returns>The list of newly applied migration version identifiers (empty when already up-to-date).</returns>
    public async ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default)
    {
        if (_sharedDataSource is not null)
        {
            await using var conn = await _sharedDataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
            return await ExecuteMigrationsOnConnectionAsync(conn, ct).ConfigureAwait(false);
        }

        await using var dataSource = NpgsqlDataSource.Create(_options.ConnectionString);
        await using var ownedConn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ExecuteMigrationsOnConnectionAsync(ownedConn, ct).ConfigureAwait(false);
    }

    private async ValueTask<IReadOnlyList<string>> ExecuteMigrationsOnConnectionAsync(
        NpgsqlConnection conn,
        CancellationToken ct)
    {
        var applied = new List<string>();

        await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_lock(@key);", conn))
        {
            lockCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            lockCmd.Parameters.AddWithValue("@key", _options.MigrationAdvisoryLockKey);
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        try
        {
            await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
            try
            {
                await ExecuteSqlAsync(
                    conn,
                    tx,
                    """
                    CREATE SCHEMA IF NOT EXISTS runtime;
                    CREATE SCHEMA IF NOT EXISTS frontier;
                    CREATE SCHEMA IF NOT EXISTS cluster;
                    CREATE SCHEMA IF NOT EXISTS assets;
                    CREATE SCHEMA IF NOT EXISTS events;

                    CREATE TABLE IF NOT EXISTS runtime.schema_migrations (
                        version TEXT PRIMARY KEY,
                        description TEXT NOT NULL,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                    );
                    """,
                    ct).ConfigureAwait(false);

                var exists = await IsMigrationAppliedAsync(conn, tx, InitialSchemaVersion, ct).ConfigureAwait(false);
                if (!exists)
                {
                    await ExecuteSqlAsync(conn, tx, V001InitialSchemaSql, ct).ConfigureAwait(false);

                    await using var recordCmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordCmd.Parameters.AddWithValue("@v", InitialSchemaVersion);
                    recordCmd.Parameters.AddWithValue("@d", "Initial V7 §13.2 runtime/frontier/cluster/assets/events schema");
                    await recordCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(InitialSchemaVersion);
                }

                var v002Exists = await IsMigrationAppliedAsync(conn, tx, SchedulingSchemaVersion, ct).ConfigureAwait(false);
                if (!v002Exists)
                {
                    await ExecuteSqlAsync(conn, tx, V002SchedulingSchemaSql, ct).ConfigureAwait(false);

                    await using var recordV002Cmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordV002Cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordV002Cmd.Parameters.AddWithValue("@v", SchedulingSchemaVersion);
                    recordV002Cmd.Parameters.AddWithValue("@d", "Additive V002 cluster.resource_policy, quota_grant extensions, runtime.plan extensions, and runtime.trigger_occurrence");
                    await recordV002Cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(SchedulingSchemaVersion);
                }

                var v003Exists = await IsMigrationAppliedAsync(conn, tx, ControlPlaneSchemaVersion, ct).ConfigureAwait(false);
                if (!v003Exists)
                {
                    await ExecuteSqlAsync(conn, tx, V003ControlPlaneSchemaSql, ct).ConfigureAwait(false);

                    await using var recordV003Cmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordV003Cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordV003Cmd.Parameters.AddWithValue("@v", ControlPlaneSchemaVersion);
                    recordV003Cmd.Parameters.AddWithValue("@d", "Additive V003 open control plane: idempotency, control operations, run events/horizon, subscriptions/deliveries, and task/invocation query indexes");
                    await recordV003Cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(ControlPlaneSchemaVersion);
                }

                var v004Exists = await IsMigrationAppliedAsync(conn, tx, AssetCatalogSchemaVersion, ct).ConfigureAwait(false);
                if (!v004Exists)
                {
                    await ExecuteSqlAsync(conn, tx, V004AssetCatalogSchemaSql, ct).ConfigureAwait(false);

                    await using var recordV004Cmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordV004Cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordV004Cmd.Parameters.AddWithValue("@v", AssetCatalogSchemaVersion);
                    recordV004Cmd.Parameters.AddWithValue("@d", "Additive V004 asset catalog CAS dedup, references, resumable checkpoints, and URL validators");
                    await recordV004Cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(AssetCatalogSchemaVersion);
                }

                var v005Exists = await IsMigrationAppliedAsync(conn, tx, ColdStorageSchemaVersion, ct).ConfigureAwait(false);
                if (!v005Exists)
                {
                    await ExecuteSqlAsync(conn, tx, V005ColdStorageSchemaSql, ct).ConfigureAwait(false);

                    await using var recordV005Cmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordV005Cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordV005Cmd.Parameters.AddWithValue("@v", ColdStorageSchemaVersion);
                    recordV005Cmd.Parameters.AddWithValue("@d", "Additive V005 L3 cold segment manifests, task block manifests, block ordinal overrides, and runtime.task block lineage");
                    await recordV005Cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(ColdStorageSchemaVersion);
                }

                var v006Exists = await IsMigrationAppliedAsync(conn, tx, IncrementalAndDeliverySchemaVersion, ct).ConfigureAwait(false);
                if (!v006Exists)
                {
                    await ExecuteSqlAsync(conn, tx, V006IncrementalAndDeliverySchemaSql, ct).ConfigureAwait(false);

                    await using var recordV006Cmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordV006Cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordV006Cmd.Parameters.AddWithValue("@v", IncrementalAndDeliverySchemaVersion);
                    recordV006Cmd.Parameters.AddWithValue("@d", "Additive V006 events.outbox lease/dead-letter extensions, runtime.incremental_refresh, runtime.incremental_validator, runtime.business_entity, and runtime.business_entity_history");
                    await recordV006Cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(IncrementalAndDeliverySchemaVersion);
                }

                var v007Exists = await IsMigrationAppliedAsync(conn, tx, ClusterCoordinationSchemaVersion, ct).ConfigureAwait(false);
                if (!v007Exists)
                {
                    await ExecuteSqlAsync(conn, tx, V007ClusterCoordinationSchemaSql, ct).ConfigureAwait(false);

                    await using var recordV007Cmd = new NpgsqlCommand(
                        "INSERT INTO runtime.schema_migrations (version, description, applied_at) VALUES (@v, @d, clock_timestamp());",
                        conn,
                        tx);
                    recordV007Cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    recordV007Cmd.Parameters.AddWithValue("@v", ClusterCoordinationSchemaVersion);
                    recordV007Cmd.Parameters.AddWithValue("@d", "Additive V007 cluster.worker/partition/rebalance extensions, cluster.routing_manifest, and cluster.placement_reservation");
                    await recordV007Cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    applied.Add(ClusterCoordinationSchemaVersion);
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                try
                {
                    await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // Never mask original migration exception on broken connection (WP02-F18).
                }

                throw;
            }
        }
        finally
        {
            try
            {
                await using var unlockCmd = new NpgsqlCommand("SELECT pg_advisory_unlock(@key);", conn);
                unlockCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                unlockCmd.Parameters.AddWithValue("@key", _options.MigrationAdvisoryLockKey);
                await unlockCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort advisory unlock; PG automatically releases session locks when connection closes (WP02-F18).
            }
        }

        return applied;
    }

    private async ValueTask<bool> IsMigrationAppliedAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string version,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT 1 FROM runtime.schema_migrations WHERE version = @v LIMIT 1;",
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@v", version);
        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is not null;
    }

    private async ValueTask ExecuteSqlAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string sql,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private const string V001InitialSchemaSql =
        """
        CREATE TABLE IF NOT EXISTS runtime.id_allocator (
            namespace TEXT PRIMARY KEY,
            next_id BIGINT NOT NULL CHECK (next_id >= 1),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS runtime.run (
            run_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            solution_id TEXT NOT NULL,
            spider_id TEXT NOT NULL,
            package_id TEXT NOT NULL,
            package_version TEXT NOT NULL,
            package_content_hash TEXT NOT NULL,
            idempotency_key TEXT NOT NULL UNIQUE,
            state SMALLINT NOT NULL,
            pause_mode SMALLINT NULL,
            revision BIGINT NOT NULL DEFAULT 0,
            is_continuous BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            started_at TIMESTAMPTZ NULL,
            completed_at TIMESTAMPTZ NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_run_state_updated
            ON runtime.run (state, updated_at);

        CREATE TABLE IF NOT EXISTS runtime.run_partition_counters (
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            partition_id INTEGER NOT NULL,
            discovered_count BIGINT NOT NULL DEFAULT 0,
            admitted_count BIGINT NOT NULL DEFAULT 0,
            duplicate_count BIGINT NOT NULL DEFAULT 0,
            unexpanded_count BIGINT NOT NULL DEFAULT 0,
            transfer_pending_count BIGINT NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (run_id, partition_id)
        );

        CREATE TABLE IF NOT EXISTS runtime.task (
            task_id BIGINT PRIMARY KEY CHECK (task_id > 0),
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            partition_id INTEGER NOT NULL,
            source_id TEXT NOT NULL,
            task_kind SMALLINT NOT NULL,
            state SMALLINT NOT NULL,
            priority_bucket SMALLINT NOT NULL,
            available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            deadline_at TIMESTAMPTZ NULL,
            lease_owner TEXT NULL,
            lease_epoch BIGINT NOT NULL DEFAULT 0,
            lease_until TIMESTAMPTZ NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 3,
            parent_task_id BIGINT NULL,
            child_ordinal BIGINT NULL,
            business_key TEXT NULL,
            spec_json BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_task_parent_child
            ON runtime.task (parent_task_id, child_ordinal)
            WHERE parent_task_id IS NOT NULL AND child_ordinal IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_ready
            ON runtime.task (partition_id, priority_bucket DESC, available_at, task_id)
            WHERE state = 1;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_lease_expiry
            ON runtime.task (partition_id, lease_until, task_id)
            WHERE state IN (2, 3);

        CREATE INDEX IF NOT EXISTS ix_runtime_task_retry_due
            ON runtime.task (partition_id, available_at, task_id)
            WHERE state = 5;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_run_state
            ON runtime.task (run_id, state, task_id);

        CREATE TABLE IF NOT EXISTS runtime.attempt (
            task_id BIGINT NOT NULL REFERENCES runtime.task(task_id),
            lease_epoch BIGINT NOT NULL,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            worker_id TEXT NOT NULL,
            resulting_state SMALLINT NOT NULL,
            error_category SMALLINT NOT NULL DEFAULT 0,
            error_summary TEXT NULL,
            commit_idempotency_key TEXT NULL,
            started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            completed_at TIMESTAMPTZ NULL,
            PRIMARY KEY (task_id, lease_epoch)
        );

        CREATE TABLE IF NOT EXISTS runtime.plan (
            plan_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            spider_id TEXT NOT NULL,
            cron_expression TEXT NULL,
            interval_ms BIGINT NULL,
            time_zone_id TEXT NOT NULL,
            enabled BOOLEAN NOT NULL,
            misfire_policy SMALLINT NOT NULL,
            overlap_policy SMALLINT NOT NULL,
            max_catchup_count INTEGER NOT NULL,
            revision BIGINT NOT NULL,
            next_fire_at TIMESTAMPTZ NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS runtime.checkpoint (
            task_id BIGINT NOT NULL REFERENCES runtime.task(task_id),
            checkpoint_kind TEXT NOT NULL,
            version BIGINT NOT NULL,
            payload_utf8 BYTEA NOT NULL,
            cursor_value TEXT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (task_id, checkpoint_kind)
        );

        CREATE TABLE IF NOT EXISTS runtime.result (
            result_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            task_id BIGINT NOT NULL REFERENCES runtime.task(task_id),
            result_key TEXT NOT NULL,
            schema_name TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            payload_utf8 BYTEA NOT NULL,
            business_key TEXT NULL,
            content_hash TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            UNIQUE (task_id, result_key, schema_version)
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_result_run_seq
            ON runtime.result (run_id, result_seq);

        CREATE TABLE IF NOT EXISTS runtime.invocation (
            invocation_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            root_task_id BIGINT NOT NULL REFERENCES runtime.task(task_id),
            spider_id TEXT NOT NULL,
            operation_id TEXT NOT NULL,
            state SMALLINT NOT NULL,
            result_payload_utf8 BYTEA NOT NULL,
            error_summary TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            completed_at TIMESTAMPTZ NULL
        );

        CREATE TABLE IF NOT EXISTS frontier.key_index (
            tenant_id TEXT NOT NULL,
            dedup_scope TEXT NOT NULL,
            source_id TEXT NOT NULL,
            auth_scope TEXT NOT NULL,
            task_kind SMALLINT NOT NULL,
            normalizer_version INTEGER NOT NULL,
            fingerprint_hi BIGINT NOT NULL,
            fingerprint_lo BIGINT NOT NULL,
            collision_ordinal INTEGER NOT NULL,
            canonical_key_bytes BYTEA NOT NULL,
            task_id BIGINT NOT NULL REFERENCES runtime.task(task_id),
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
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

        CREATE TABLE IF NOT EXISTS frontier.segment_manifest (
            segment_id TEXT PRIMARY KEY,
            partition_id INTEGER NOT NULL,
            format_version INTEGER NOT NULL,
            generation BIGINT NOT NULL,
            record_count BIGINT NOT NULL,
            byte_length BIGINT NOT NULL,
            digest_sha256 TEXT NOT NULL,
            store_uri TEXT NOT NULL,
            state SMALLINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS frontier.block (
            block_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            partition_id INTEGER NOT NULL,
            segment_id TEXT NULL REFERENCES frontier.segment_manifest(segment_id),
            layout_kind SMALLINT NOT NULL,
            generation BIGINT NOT NULL,
            start_ordinal BIGINT NOT NULL,
            end_ordinal BIGINT NOT NULL,
            expanded_cursor BIGINT NOT NULL DEFAULT 0,
            expected_count BIGINT NOT NULL,
            digest_sha256 TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS frontier.override (
            block_id TEXT NOT NULL REFERENCES frontier.block(block_id),
            local_ordinal BIGINT NOT NULL,
            override_kind SMALLINT NOT NULL,
            payload_utf8 BYTEA NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (block_id, local_ordinal)
        );

        CREATE TABLE IF NOT EXISTS frontier.producer (
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            producer_id TEXT NOT NULL,
            generation BIGINT NOT NULL,
            is_sealed BOOLEAN NOT NULL DEFAULT FALSE,
            sealed_at TIMESTAMPTZ NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (run_id, producer_id)
        );

        CREATE TABLE IF NOT EXISTS cluster.worker (
            worker_id TEXT PRIMARY KEY,
            incarnation BIGINT NOT NULL,
            zone TEXT NOT NULL,
            capabilities_json TEXT NOT NULL,
            plugin_versions_json TEXT NOT NULL,
            capacity_json TEXT NOT NULL,
            state SMALLINT NOT NULL,
            last_seen TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            telemetry_seq BIGINT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cluster.partition (
            partition_id INTEGER PRIMARY KEY,
            route_version BIGINT NOT NULL,
            shard_id TEXT NOT NULL,
            owner_id TEXT NULL,
            owner_epoch BIGINT NOT NULL DEFAULT 0,
            lease_until TIMESTAMPTZ NULL,
            status TEXT NOT NULL DEFAULT 'inactive'
        );

        CREATE TABLE IF NOT EXISTS cluster.quota_grant (
            grant_id TEXT PRIMARY KEY,
            resource_kind SMALLINT NOT NULL,
            scope_vector_ref TEXT NOT NULL,
            window_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            worker_incarnation BIGINT NOT NULL,
            policy_revision BIGINT NOT NULL,
            quota_epoch BIGINT NOT NULL,
            granted BIGINT NOT NULL,
            consumed_or_returned BIGINT NOT NULL DEFAULT 0,
            expires_at TIMESTAMPTZ NOT NULL,
            safe_reclaim_state SMALLINT NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS cluster.rebalance (
            operation_id TEXT PRIMARY KEY,
            partition_id INTEGER NOT NULL,
            old_owner TEXT NULL,
            new_owner TEXT NULL,
            old_epoch BIGINT NOT NULL,
            new_epoch BIGINT NOT NULL,
            phase SMALLINT NOT NULL,
            checkpoint_json TEXT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS cluster.placement (
            pool_id TEXT PRIMARY KEY,
            node_labels_json TEXT NOT NULL,
            policy_revision BIGINT NOT NULL,
            capacity_reservation_json TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS assets.object (
            object_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            store_id TEXT NOT NULL,
            object_key TEXT NOT NULL,
            sha256_hex TEXT NOT NULL,
            byte_length BIGINT NOT NULL,
            content_type TEXT NOT NULL,
            version_tag TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            UNIQUE (tenant_id, store_id, object_key)
        );

        CREATE TABLE IF NOT EXISTS assets.reference (
            ref_id TEXT PRIMARY KEY,
            object_id TEXT NOT NULL REFERENCES assets.object(object_id),
            tenant_id TEXT NOT NULL,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            task_id BIGINT NULL,
            business_key TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS assets.upload_checkpoint (
            upload_id TEXT PRIMARY KEY,
            asset_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            store_id TEXT NOT NULL,
            validator_etag TEXT NULL,
            total_length BIGINT NULL,
            committed_bytes BIGINT NOT NULL DEFAULT 0,
            parts_json TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS events.outbox (
            event_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            task_id BIGINT NULL,
            topic TEXT NOT NULL,
            event_type TEXT NOT NULL,
            schema_version INTEGER NOT NULL DEFAULT 1,
            payload_utf8 BYTEA NOT NULL,
            partition_key TEXT NULL,
            status SMALLINT NOT NULL DEFAULT 0,
            delivery_attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            last_error TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            delivered_at TIMESTAMPTZ NULL
        );

        CREATE INDEX IF NOT EXISTS ix_events_outbox_pending
            ON events.outbox (status, next_attempt_at);

        CREATE TABLE IF NOT EXISTS events.delivery (
            delivery_id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL REFERENCES events.outbox(event_id),
            subscription_id TEXT NOT NULL,
            status SMALLINT NOT NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS events.inbox (
            event_id TEXT NOT NULL,
            consumer_id TEXT NOT NULL,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (event_id, consumer_id)
        );

        CREATE TABLE IF NOT EXISTS events.subscription (
            subscription_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            target_kind SMALLINT NOT NULL,
            endpoint_ref TEXT NOT NULL,
            filter_json TEXT NOT NULL,
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );
        """;

    private const string V002SchedulingSchemaSql =
        """
        CREATE TABLE IF NOT EXISTS cluster.resource_policy (
            scope_kind SMALLINT NOT NULL,
            scope_id TEXT NOT NULL,
            resource_kind SMALLINT NOT NULL,
            limit_value BIGINT NOT NULL CHECK (limit_value >= 0),
            burst_capacity BIGINT NOT NULL DEFAULT 0 CHECK (burst_capacity >= 0),
            window_seconds INTEGER NOT NULL DEFAULT 1 CHECK (window_seconds >= 0),
            revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
            enforcement_state SMALLINT NOT NULL DEFAULT 0,
            is_inherited_default BOOLEAN NOT NULL DEFAULT FALSE,
            in_flight BIGINT NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
            frozen_in_flight BIGINT NOT NULL DEFAULT 0 CHECK (frozen_in_flight >= 0),
            total_granted BIGINT NOT NULL DEFAULT 0 CHECK (total_granted >= 0),
            tokens DOUBLE PRECISION NOT NULL DEFAULT 0,
            last_refill_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (scope_kind, scope_id, resource_kind)
        );

        CREATE TABLE IF NOT EXISTS cluster.resource_policy_meta (
            meta_key SMALLINT PRIMARY KEY CHECK (meta_key = 1),
            catalog_version BIGINT NOT NULL DEFAULT 0 CHECK (catalog_version >= 0),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        INSERT INTO cluster.resource_policy_meta (meta_key, catalog_version, updated_at)
        VALUES (1, 0, clock_timestamp())
        ON CONFLICT (meta_key) DO NOTHING;

        ALTER TABLE cluster.quota_grant
            ADD COLUMN IF NOT EXISTS scope_keys_json JSONB NOT NULL DEFAULT '[]'::jsonb,
            ADD COLUMN IF NOT EXISTS granted_qty BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS returned_qty BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS state SMALLINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

        CREATE INDEX IF NOT EXISTS ix_cluster_quota_grant_worker_state
            ON cluster.quota_grant (worker_id, worker_incarnation, state);

        ALTER TABLE runtime.plan
            ADD COLUMN IF NOT EXISTS schedule_kind SMALLINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS interval_seconds DOUBLE PRECISION NULL,
            ADD COLUMN IF NOT EXISTS solution_id TEXT NOT NULL DEFAULT 'default',
            ADD COLUMN IF NOT EXISTS spider_version_hash TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS package_id TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS package_version TEXT NOT NULL DEFAULT '1.0.0',
            ADD COLUMN IF NOT EXISTS excluded_dates_json JSONB NOT NULL DEFAULT '[]'::jsonb,
            ADD COLUMN IF NOT EXISTS next_fire_utc TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS last_fire_utc TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS one_shot_at_utc TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS active_run_id TEXT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_plan_due
            ON runtime.plan (enabled, next_fire_utc)
            WHERE enabled = TRUE AND next_fire_utc IS NOT NULL;

        CREATE TABLE IF NOT EXISTS runtime.trigger_occurrence (
            plan_id TEXT NOT NULL REFERENCES runtime.plan(plan_id),
            scheduled_fire_utc TIMESTAMPTZ NOT NULL,
            occurrence_seq BIGINT GENERATED ALWAYS AS IDENTITY,
            run_id TEXT NULL REFERENCES runtime.run(run_id),
            schedule_revision BIGINT NOT NULL,
            claimed_by TEXT NOT NULL,
            claimed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (plan_id, scheduled_fire_utc)
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_trigger_occurrence_run
            ON runtime.trigger_occurrence (run_id)
            WHERE run_id IS NOT NULL;

        CREATE INDEX IF NOT EXISTS idx_runtime_trigger_occurrence_plan_seq
            ON runtime.trigger_occurrence (plan_id, occurrence_seq);
        """;

    private const string V003ControlPlaneSchemaSql =
        """
        ALTER TABLE runtime.run
            ADD COLUMN IF NOT EXISTS package_schema_hash TEXT NOT NULL DEFAULT '';

        CREATE INDEX IF NOT EXISTS ix_runtime_run_tenant_created
            ON runtime.run (tenant_id, created_at DESC);

        ALTER TABLE runtime.task
            ADD COLUMN IF NOT EXISTS operation_name TEXT NULL,
            ADD COLUMN IF NOT EXISTS handler_name TEXT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_run_bkey
            ON runtime.task (run_id, business_key, task_id)
            WHERE business_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_bkey
            ON runtime.task (business_key, task_id)
            WHERE business_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_task_run_source_op
            ON runtime.task (run_id, source_id, operation_name, task_id);

        CREATE INDEX IF NOT EXISTS ix_runtime_result_run_bkey
            ON runtime.result (run_id, business_key, result_seq)
            WHERE business_key IS NOT NULL;

        ALTER TABLE runtime.invocation
            ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS spider_version TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS package_content_hash TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS business_key TEXT NULL;

        CREATE INDEX IF NOT EXISTS ix_runtime_invocation_tenant_created
            ON runtime.invocation (tenant_id, created_at DESC);

        CREATE TABLE IF NOT EXISTS runtime.idempotency_key (
            tenant_id TEXT NOT NULL,
            scope_key TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            request_body_sha256 TEXT NOT NULL,
            status_code INTEGER NOT NULL DEFAULT 0,
            response_json TEXT NULL,
            completed BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant_id, scope_key, idempotency_key)
        );

        CREATE TABLE IF NOT EXISTS runtime.control_operation (
            operation_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            target_id TEXT NOT NULL,
            state SMALLINT NOT NULL,
            expected_revision BIGINT NULL,
            applied_revision BIGINT NULL,
            summary TEXT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            completed_at TIMESTAMPTZ NULL
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_control_operation_tenant
            ON runtime.control_operation (tenant_id, created_at DESC);

        CREATE TABLE IF NOT EXISTS events.run_event (
            event_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runtime.run(run_id),
            tenant_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE INDEX IF NOT EXISTS ix_events_run_event_run_seq
            ON events.run_event (run_id, event_seq);

        CREATE TABLE IF NOT EXISTS events.run_event_horizon (
            run_id TEXT PRIMARY KEY REFERENCES runtime.run(run_id),
            min_retained_seq BIGINT NOT NULL DEFAULT 1,
            latest_seq BIGINT NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        ALTER TABLE events.subscription
            ADD COLUMN IF NOT EXISTS secret_ref TEXT NULL,
            ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

        CREATE INDEX IF NOT EXISTS ix_events_subscription_tenant
            ON events.subscription (tenant_id, enabled);

        CREATE TABLE IF NOT EXISTS events.subscription_delivery (
            delivery_id TEXT PRIMARY KEY,
            subscription_id TEXT NOT NULL REFERENCES events.subscription(subscription_id),
            tenant_id TEXT NOT NULL,
            event_seq BIGINT NOT NULL,
            event_type TEXT NOT NULL DEFAULT '',
            payload_json TEXT NOT NULL DEFAULT '{}',
            attempt_count INTEGER NOT NULL DEFAULT 0,
            status SMALLINT NOT NULL DEFAULT 0,
            last_status_code INTEGER NULL,
            last_error TEXT NULL,
            next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            delivered_at TIMESTAMPTZ NULL
        );

        ALTER TABLE events.subscription_delivery
            ADD COLUMN IF NOT EXISTS event_type TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS payload_json TEXT NOT NULL DEFAULT '{}',
            ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

        CREATE INDEX IF NOT EXISTS ix_events_subscription_delivery_sub_id
            ON events.subscription_delivery (subscription_id, delivery_id);

        CREATE INDEX IF NOT EXISTS ix_events_subscription_delivery_pending
            ON events.subscription_delivery (status, next_attempt_at)
            WHERE status IN (0, 2);

        ALTER TABLE runtime.plan
            ADD COLUMN IF NOT EXISTS entry_operation_name TEXT NULL,
            ADD COLUMN IF NOT EXISTS entry_input_json TEXT NULL;

        ALTER TABLE cluster.worker
            ADD COLUMN IF NOT EXISTS role TEXT NOT NULL DEFAULT 'all';
        """;

    private const string V004AssetCatalogSchemaSql =
        """
        ALTER TABLE assets.object
            ADD COLUMN IF NOT EXISTS content_sha256 TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS size_bytes BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS media_type TEXT NOT NULL DEFAULT 'application/octet-stream',
            ADD COLUMN IF NOT EXISTS durability_class SMALLINT NOT NULL DEFAULT 1,
            ADD COLUMN IF NOT EXISTS etag TEXT NULL,
            ADD COLUMN IF NOT EXISTS retention_until TIMESTAMPTZ NULL;

        UPDATE assets.object
        SET content_sha256 = sha256_hex,
            size_bytes = byte_length,
            media_type = content_type,
            etag = version_tag
        WHERE content_sha256 = '';

        CREATE UNIQUE INDEX IF NOT EXISTS ux_assets_object_tenant_sha256
            ON assets.object (tenant_id, content_sha256);

        CREATE INDEX IF NOT EXISTS ix_assets_object_store_key
            ON assets.object (store_id, object_key);

        CREATE INDEX IF NOT EXISTS ix_assets_object_retention
            ON assets.object (retention_until)
            WHERE retention_until IS NOT NULL;

        DO $$
        DECLARE fk_name TEXT;
        BEGIN
            FOR fk_name IN
                SELECT tc.constraint_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.constraint_column_usage ccu
                  ON tc.constraint_name = ccu.constraint_name
                 AND tc.constraint_schema = ccu.constraint_schema
                WHERE tc.table_schema = 'assets'
                  AND tc.table_name = 'reference'
                  AND tc.constraint_type = 'FOREIGN KEY'
                  AND ccu.table_schema = 'runtime'
                  AND ccu.table_name = 'run'
            LOOP
                EXECUTE format('ALTER TABLE assets.reference DROP CONSTRAINT %I', fk_name);
            END LOOP;
        END $$;

        ALTER TABLE assets.reference
            ALTER COLUMN run_id DROP NOT NULL,
            ADD COLUMN IF NOT EXISTS reference_id TEXT NULL,
            ADD COLUMN IF NOT EXISTS source_id TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS canonical_url TEXT NOT NULL DEFAULT '';

        UPDATE assets.reference
        SET reference_id = ref_id
        WHERE reference_id IS NULL;

        CREATE UNIQUE INDEX IF NOT EXISTS ux_assets_reference_reference_id
            ON assets.reference (reference_id)
            WHERE reference_id IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_assets_reference_object_id
            ON assets.reference (object_id);

        CREATE INDEX IF NOT EXISTS ix_assets_reference_tenant_run_task
            ON assets.reference (tenant_id, run_id, task_id);

        CREATE TABLE IF NOT EXISTS assets.checkpoint (
            tenant_id TEXT NOT NULL,
            asset_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            strong_etag TEXT NULL,
            last_modified TIMESTAMPTZ NULL,
            total_bytes BIGINT NULL,
            flushed_bytes BIGINT NOT NULL DEFAULT 0 CHECK (flushed_bytes >= 0),
            staging_key TEXT NULL,
            staging_file_path TEXT NULL,
            multipart_upload_id TEXT NULL,
            uploaded_parts_json TEXT NOT NULL DEFAULT '[]',
            chunk_digests_json TEXT NOT NULL DEFAULT '[]',
            version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant_id, asset_id)
        );

        CREATE INDEX IF NOT EXISTS ix_assets_checkpoint_tenant_updated
            ON assets.checkpoint (tenant_id, updated_at);

        CREATE INDEX IF NOT EXISTS ix_assets_checkpoint_staging_key
            ON assets.checkpoint (staging_key)
            WHERE staging_key IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_assets_checkpoint_multipart_upload_id
            ON assets.checkpoint (multipart_upload_id)
            WHERE multipart_upload_id IS NOT NULL;

        CREATE TABLE IF NOT EXISTS assets.pending_delete (
            store_id TEXT NOT NULL,
            object_key TEXT NOT NULL,
            deleted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (store_id, object_key)
        );

        CREATE INDEX IF NOT EXISTS ix_assets_pending_delete_store_time
            ON assets.pending_delete (store_id, deleted_at);

        CREATE TABLE IF NOT EXISTS assets.url_validator (
            tenant_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            auth_scope TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            etag TEXT NULL,
            last_modified TIMESTAMPTZ NULL,
            object_id TEXT NULL REFERENCES assets.object(object_id) ON DELETE SET NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant_id, source_id, auth_scope, canonical_url)
        );
        """;

    private const string V005ColdStorageSchemaSql =
        """
        ALTER TABLE frontier.segment_manifest
            ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS store_id TEXT NOT NULL DEFAULT 'local',
            ADD COLUMN IF NOT EXISTS object_key TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS total_bytes BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS sha256_hex TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS status SMALLINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS sealed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

        UPDATE frontier.segment_manifest
        SET total_bytes = byte_length,
            sha256_hex = digest_sha256,
            object_key = store_uri,
            status = state,
            sealed_at = created_at
        WHERE sha256_hex = '' AND digest_sha256 <> '';

        CREATE INDEX IF NOT EXISTS ix_frontier_segment_manifest_part_status
            ON frontier.segment_manifest (partition_id, status, segment_id);

        CREATE INDEX IF NOT EXISTS ix_frontier_segment_manifest_tenant_status
            ON frontier.segment_manifest (tenant_id, status, segment_id);

        DO $$
        DECLARE fk_name TEXT;
        BEGIN
            FOR fk_name IN
                SELECT tc.constraint_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.constraint_column_usage ccu
                  ON tc.constraint_name = ccu.constraint_name
                 AND tc.constraint_schema = ccu.constraint_schema
                WHERE tc.table_schema = 'frontier'
                  AND tc.table_name = 'block'
                  AND tc.constraint_type = 'FOREIGN KEY'
                  AND ccu.table_schema = 'frontier'
                  AND ccu.table_name = 'segment_manifest'
            LOOP
                EXECUTE format('ALTER TABLE frontier.block DROP CONSTRAINT %I', fk_name);
            END LOOP;
        END $$;

        ALTER TABLE frontier.block
            ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS source_id TEXT NOT NULL DEFAULT 'default',
            ADD COLUMN IF NOT EXISTS layout SMALLINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS store_id TEXT NOT NULL DEFAULT 'local',
            ADD COLUMN IF NOT EXISTS total_ordinals BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS cursor_ordinal BIGINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS priority_class SMALLINT NOT NULL DEFAULT 1,
            ADD COLUMN IF NOT EXISTS default_due_at TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS sha256_hex TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS schema_hash TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS status SMALLINT NOT NULL DEFAULT 1;

        CREATE INDEX IF NOT EXISTS ix_frontier_block_run_expandable
            ON frontier.block (run_id, status, priority_class DESC, default_due_at, block_id);

        CREATE TABLE IF NOT EXISTS frontier.block_override (
            block_id TEXT NOT NULL REFERENCES frontier.block(block_id),
            tenant_id TEXT NOT NULL,
            ordinal BIGINT NOT NULL CHECK (ordinal >= 0),
            override_kind SMALLINT NOT NULL,
            new_priority SMALLINT NULL,
            new_due_at TIMESTAMPTZ NULL,
            revision BIGINT NOT NULL DEFAULT 1 CHECK (revision >= 1),
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (block_id, ordinal)
        );

        ALTER TABLE runtime.task
            ADD COLUMN IF NOT EXISTS block_id TEXT NULL,
            ADD COLUMN IF NOT EXISTS block_ordinal BIGINT NULL;

        CREATE UNIQUE INDEX IF NOT EXISTS ux_runtime_task_block_ordinal
            ON runtime.task (block_id, block_ordinal)
            WHERE block_id IS NOT NULL;

        ALTER TABLE runtime.run_partition_counters
            ADD COLUMN IF NOT EXISTS skipped_cancelled_count BIGINT NOT NULL DEFAULT 0;
        """;

    private const string V006IncrementalAndDeliverySchemaSql =
        """
        DO $$
        DECLARE fk_name TEXT;
        BEGIN
            FOR fk_name IN
                SELECT tc.constraint_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.constraint_column_usage ccu
                  ON tc.constraint_name = ccu.constraint_name
                 AND tc.constraint_schema = ccu.constraint_schema
                WHERE tc.table_schema = 'events'
                  AND tc.table_name = 'outbox'
                  AND tc.constraint_type = 'FOREIGN KEY'
                  AND ccu.table_schema = 'runtime'
                  AND ccu.table_name = 'run'
            LOOP
                EXECUTE format('ALTER TABLE events.outbox DROP CONSTRAINT %I', fk_name);
            END LOOP;
        END $$;

        ALTER TABLE events.outbox
            ALTER COLUMN run_id DROP NOT NULL,
            ADD COLUMN IF NOT EXISTS tenant_id TEXT NULL,
            ADD COLUMN IF NOT EXISTS claimed_until TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS dead_lettered_at TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS claim_epoch BIGINT NOT NULL DEFAULT 0;

        CREATE INDEX IF NOT EXISTS ix_events_outbox_claimable
            ON events.outbox (next_attempt_at, created_at, event_id)
            WHERE status = 0;

        ALTER TABLE events.inbox
            ADD COLUMN IF NOT EXISTS status SMALLINT NOT NULL DEFAULT 1,
            ADD COLUMN IF NOT EXISTS processing_lease_until TIMESTAMPTZ NULL,
            ADD COLUMN IF NOT EXISTS processing_epoch BIGINT NOT NULL DEFAULT 0;

        CREATE INDEX IF NOT EXISTS ix_events_inbox_consumer_event
            ON events.inbox (consumer_id, event_id);

        CREATE TABLE IF NOT EXISTS runtime.incremental_refresh (
            tenant_id TEXT NOT NULL,
            group_id TEXT NOT NULL,
            entity_key TEXT NOT NULL,
            last_checked_at TIMESTAMPTZ NOT NULL,
            last_changed_at TIMESTAMPTZ NULL,
            consecutive_unchanged INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_unchanged >= 0),
            observed_change_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0 CHECK (observed_change_rate >= 0.0 AND observed_change_rate <= 1.0),
            current_interval_ms BIGINT NOT NULL CHECK (current_interval_ms > 0),
            next_check_at TIMESTAMPTZ NOT NULL,
            last_full_rescan_at TIMESTAMPTZ NULL,
            last_cursor TEXT NULL,
            version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant_id, group_id, entity_key)
        );

        CREATE INDEX IF NOT EXISTS ix_runtime_incremental_refresh_due
            ON runtime.incremental_refresh (tenant_id, group_id, next_check_at, entity_key);

        CREATE TABLE IF NOT EXISTS runtime.incremental_validator (
            tenant_id TEXT NOT NULL,
            source_id TEXT NOT NULL,
            auth_scope TEXT NOT NULL,
            vary_key TEXT NOT NULL,
            canonical_url TEXT NOT NULL,
            etag TEXT NULL,
            last_modified TIMESTAMPTZ NULL,
            api_version_or_cursor TEXT NULL,
            parser_version TEXT NOT NULL,
            schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
            cached_content_sha256 TEXT NULL,
            cached_payload_ref TEXT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant_id, source_id, auth_scope, vary_key, canonical_url)
        );

        CREATE TABLE IF NOT EXISTS runtime.business_entity (
            tenant_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_key TEXT NOT NULL,
            business_hash_sha256 TEXT NOT NULL,
            version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
            parser_version TEXT NOT NULL,
            schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
            canonical_payload_json TEXT NOT NULL,
            source_id TEXT NOT NULL,
            last_checked_at TIMESTAMPTZ NOT NULL,
            last_changed_at TIMESTAMPTZ NOT NULL,
            last_run_id TEXT NULL,
            last_task_id BIGINT NULL,
            PRIMARY KEY (tenant_id, entity_type, entity_key)
        );

        CREATE TABLE IF NOT EXISTS runtime.business_entity_history (
            tenant_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_key TEXT NOT NULL,
            version BIGINT NOT NULL CHECK (version >= 1),
            business_hash_sha256 TEXT NOT NULL,
            parser_version TEXT NOT NULL,
            schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
            canonical_payload_json TEXT NOT NULL,
            source_id TEXT NOT NULL,
            run_id TEXT NULL,
            task_id BIGINT NULL,
            changed_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (tenant_id, entity_type, entity_key, version),
            FOREIGN KEY (tenant_id, entity_type, entity_key)
                REFERENCES runtime.business_entity (tenant_id, entity_type, entity_key)
        );
        """;

    private const string V007ClusterCoordinationSchemaSql =
        """
        ALTER TABLE cluster.worker
            ADD COLUMN IF NOT EXISTS pool_id TEXT NOT NULL DEFAULT 'default',
            ADD COLUMN IF NOT EXISTS labels_json TEXT NOT NULL DEFAULT '{}',
            ADD COLUMN IF NOT EXISTS protocol_versions_json TEXT NOT NULL DEFAULT '["v1"]';

        CREATE INDEX IF NOT EXISTS ix_cluster_worker_pool_state
            ON cluster.worker (pool_id, state, last_seen);

        ALTER TABLE cluster.partition
            ADD COLUMN IF NOT EXISTS phase SMALLINT NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

        UPDATE cluster.partition
        SET phase = CASE LOWER(status)
            WHEN 'draining' THEN 1
            WHEN 'checkpointed' THEN 2
            WHEN 'ownertransferred' THEN 3
            WHEN 'expired' THEN 4
            WHEN 'fenced' THEN 5
            WHEN 'recovering' THEN 6
            ELSE phase
        END
        WHERE phase = 0
          AND LOWER(status) NOT IN ('active', 'inactive');

        CREATE INDEX IF NOT EXISTS ix_cluster_partition_lease_until
            ON cluster.partition (lease_until);

        ALTER TABLE cluster.rebalance
            ADD COLUMN IF NOT EXISTS is_forced BOOLEAN NOT NULL DEFAULT FALSE,
            ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            ADD COLUMN IF NOT EXISTS completed_at TIMESTAMPTZ NULL;

        CREATE UNIQUE INDEX IF NOT EXISTS ux_cluster_rebalance_active_partition
            ON cluster.rebalance (partition_id)
            WHERE completed_at IS NULL;

        CREATE INDEX IF NOT EXISTS ix_cluster_rebalance_partition_updated
            ON cluster.rebalance (partition_id, updated_at DESC);

        CREATE TABLE IF NOT EXISTS cluster.routing_manifest (
            route_version BIGINT PRIMARY KEY CHECK (route_version >= 1),
            virtual_partition_count INTEGER NOT NULL CHECK (virtual_partition_count > 0),
            shards_json TEXT NOT NULL,
            bucket_to_shard_json TEXT NOT NULL,
            hot_source_split_json TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE IF NOT EXISTS cluster.placement_reservation (
            reservation_id TEXT PRIMARY KEY,
            request_id TEXT NOT NULL UNIQUE,
            worker_id TEXT NOT NULL,
            worker_incarnation BIGINT NOT NULL,
            pool_id TEXT NOT NULL,
            reserved_memory_bytes BIGINT NOT NULL DEFAULT 0 CHECK (reserved_memory_bytes >= 0),
            reserved_disk_bytes BIGINT NOT NULL DEFAULT 0 CHECK (reserved_disk_bytes >= 0),
            reserved_bandwidth_bps BIGINT NOT NULL DEFAULT 0 CHECK (reserved_bandwidth_bps >= 0),
            reserved_cpu_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_cpu_slots >= 0),
            reserved_http_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_http_slots >= 0),
            reserved_asset_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_asset_slots >= 0),
            reserved_browser_slots INTEGER NOT NULL DEFAULT 0 CHECK (reserved_browser_slots >= 0),
            policy_revision BIGINT NOT NULL DEFAULT 0,
            expires_at TIMESTAMPTZ NOT NULL,
            bound BOOLEAN NOT NULL DEFAULT FALSE,
            bound_at TIMESTAMPTZ NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        );

        CREATE INDEX IF NOT EXISTS ix_cluster_placement_reservation_worker_expiry
            ON cluster.placement_reservation (worker_id, worker_incarnation, expires_at);
        """;
}
