using System.Globalization;
using System.Text.Json;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="IClusterStateStore"/> using server-side <c>clock_timestamp()</c>,
/// <c>FOR UPDATE</c> row locking, <see cref="WorkerStateMachine"/> and <see cref="RebalanceStateMachine"/> enforcement,
/// monotonic incarnation/epoch fencing, durable rebalance journals, and atomic capacity reservations
/// (TECHNICAL-SPEC.md §12.3–§12.6, R07, R15, W15, W16).
/// </summary>
public sealed class PostgresClusterStateStore : IClusterStateStore, IAsyncDisposable, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>Initializes a standalone <see cref="PostgresClusterStateStore"/>.</summary>
    public PostgresClusterStateStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresClusterStateStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Applies PostgreSQL V001–V007 schema migrations idempotently.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<WorkerRegistration> RegisterWorkerAsync(
        WorkerRegistration registration,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(registration);
        var descriptor = new WorkerNodeDescriptor(
            registration,
            PoolId: "default",
            Capacity: WorkerCapacitySnapshot.Empty with { TelemetryObservedAtUtc = registration.LastSeenUtc },
            Labels: new Dictionary<string, string>(StringComparer.Ordinal),
            ProtocolVersions: ["v1"]);
        var stored = await RegisterWorkerNodeAsync(descriptor, ct).ConfigureAwait(false);
        return stored.Registration;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeDescriptor> RegisterWorkerNodeAsync(
        WorkerNodeDescriptor descriptor,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ArgumentNullException.ThrowIfNull(descriptor.Registration);
        if (!descriptor.Registration.WorkerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(descriptor));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(descriptor.Registration.Incarnation);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.PoolId);
        ArgumentNullException.ThrowIfNull(descriptor.Capacity);
        descriptor.Capacity.Validate();

        var reg = descriptor.Registration;
        var capsJson = JsonSerializer.Serialize(reg.Capabilities ?? [], JsonOptions);
        var pluginsJson = JsonSerializer.Serialize(reg.PluginVersions ?? [], JsonOptions);
        var labelsJson = JsonSerializer.Serialize(descriptor.Labels ?? new Dictionary<string, string>(), JsonOptions);
        var protosJson = JsonSerializer.Serialize(
            descriptor.ProtocolVersions is { Count: > 0 } ? descriptor.ProtocolVersions : ["v1"],
            JsonOptions);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var existing = await ReadWorkerRowAsync(conn, tx, reg.WorkerId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                if (reg.Incarnation < existing.Registration.Incarnation)
                {
                    throw new StaleIncarnationException(reg.WorkerId, reg.Incarnation, existing.Registration.Incarnation);
                }

                if (reg.Incarnation == existing.Registration.Incarnation &&
                    WorkerStateMachine.IsTerminal(existing.Registration.State))
                {
                    throw new StaleIncarnationException(
                        $"Worker '{reg.WorkerId}' incarnation {reg.Incarnation} is terminal ({existing.Registration.State}); register with a higher incarnation.");
                }

                if (reg.Incarnation == existing.Registration.Incarnation &&
                    reg.State != existing.Registration.State)
                {
                    _ = WorkerStateMachine.Transition(existing.Registration.State, reg.State);
                }
            }

            var dbNow = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);
            var effectiveCapacity = descriptor.Capacity with
            {
                TelemetryObservedAtUtc = descriptor.Capacity.TelemetryObservedAtUtc == DateTimeOffset.UnixEpoch
                    ? dbNow
                    : descriptor.Capacity.TelemetryObservedAtUtc,
            };
            var capacityJson = JsonSerializer.Serialize(effectiveCapacity, JsonOptions);

            await using var upsertCmd = new NpgsqlCommand(
                """
                INSERT INTO cluster.worker (
                    worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                    capacity_json, labels_json, protocol_versions_json, state, last_seen, telemetry_seq
                ) VALUES (
                    @workerId, @inc, @zone, @poolId, @caps, @plugins,
                    @cap, @labels, @protos, @state, clock_timestamp(), @seq
                )
                ON CONFLICT (worker_id) DO UPDATE SET
                    incarnation = EXCLUDED.incarnation,
                    zone = EXCLUDED.zone,
                    pool_id = EXCLUDED.pool_id,
                    capabilities_json = EXCLUDED.capabilities_json,
                    plugin_versions_json = EXCLUDED.plugin_versions_json,
                    capacity_json = EXCLUDED.capacity_json,
                    labels_json = EXCLUDED.labels_json,
                    protocol_versions_json = EXCLUDED.protocol_versions_json,
                    state = EXCLUDED.state,
                    last_seen = clock_timestamp(),
                    telemetry_seq = EXCLUDED.telemetry_seq
                RETURNING worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                          capacity_json, labels_json, protocol_versions_json, state, last_seen, telemetry_seq;
                """,
                conn,
                tx);
            upsertCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            upsertCmd.Parameters.AddWithValue("@workerId", reg.WorkerId.Value);
            upsertCmd.Parameters.AddWithValue("@inc", reg.Incarnation);
            upsertCmd.Parameters.AddWithValue("@zone", string.IsNullOrWhiteSpace(reg.Zone) ? "default" : reg.Zone);
            upsertCmd.Parameters.AddWithValue("@poolId", descriptor.PoolId);
            upsertCmd.Parameters.AddWithValue("@caps", capsJson);
            upsertCmd.Parameters.AddWithValue("@plugins", pluginsJson);
            upsertCmd.Parameters.AddWithValue("@cap", capacityJson);
            upsertCmd.Parameters.AddWithValue("@labels", labelsJson);
            upsertCmd.Parameters.AddWithValue("@protos", protosJson);
            upsertCmd.Parameters.AddWithValue("@state", (short)reg.State);
            upsertCmd.Parameters.AddWithValue("@seq", reg.TelemetrySequence);

            WorkerNodeDescriptor saved;
            await using (var reader = await upsertCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                saved = ReadWorkerDescriptor(reader);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return saved;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> HeartbeatAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var existing = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existing is null ||
                existing.Registration.Incarnation != incarnation ||
                telemetrySequence <= existing.Registration.TelemetrySequence ||
                WorkerStateMachine.IsTerminal(existing.Registration.State))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            // Atomically preserve control-plane Draining when a routine Active heartbeat arrives (WP08-03).
            var effectiveState = existing.Registration.State == WorkerState.Draining && state == WorkerState.Active
                ? WorkerState.Draining
                : state;

            if (effectiveState != existing.Registration.State &&
                !WorkerStateMachine.CanTransition(existing.Registration.State, effectiveState))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            await using var cmd = new NpgsqlCommand(
                """
                UPDATE cluster.worker
                SET state = @state,
                    telemetry_seq = @seq,
                    last_seen = clock_timestamp()
                WHERE worker_id = @workerId
                  AND incarnation = @inc
                  AND telemetry_seq < @seq;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@state", (short)effectiveState);
            cmd.Parameters.AddWithValue("@seq", telemetrySequence);
            cmd.Parameters.AddWithValue("@workerId", workerId.Value);
            cmd.Parameters.AddWithValue("@inc", incarnation);

            var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return rows == 1;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> HeartbeatNodeAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        WorkerCapacitySnapshot capacity,
        CancellationToken ct = default)
    {
        var res = await HeartbeatNodeWithStateAsync(workerId, incarnation, telemetrySequence, state, capacity, ct)
            .ConfigureAwait(false);
        return res.Accepted;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerHeartbeatResult> HeartbeatNodeWithStateAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        WorkerCapacitySnapshot capacity,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentNullException.ThrowIfNull(capacity);
        capacity.Validate();

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var existing = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existing is null)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new WorkerHeartbeatResult(false, WorkerState.Expired);
            }

            if (existing.Registration.Incarnation != incarnation ||
                telemetrySequence <= existing.Registration.TelemetrySequence ||
                WorkerStateMachine.IsTerminal(existing.Registration.State))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new WorkerHeartbeatResult(false, existing.Registration.State);
            }

            // Atomically preserve control-plane Draining when a routine Active heartbeat arrives (WP08-03).
            var effectiveState = existing.Registration.State == WorkerState.Draining && state == WorkerState.Active
                ? WorkerState.Draining
                : state;

            if (effectiveState != existing.Registration.State &&
                !WorkerStateMachine.CanTransition(existing.Registration.State, effectiveState))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new WorkerHeartbeatResult(false, existing.Registration.State);
            }

            var capacityJson = JsonSerializer.Serialize(capacity, JsonOptions);

            await using var cmd = new NpgsqlCommand(
                """
                UPDATE cluster.worker
                SET state = @state,
                    capacity_json = @cap,
                    telemetry_seq = @seq,
                    last_seen = clock_timestamp()
                WHERE worker_id = @workerId
                  AND incarnation = @inc
                  AND telemetry_seq < @seq;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@state", (short)effectiveState);
            cmd.Parameters.AddWithValue("@cap", capacityJson);
            cmd.Parameters.AddWithValue("@seq", telemetrySequence);
            cmd.Parameters.AddWithValue("@workerId", workerId.Value);
            cmd.Parameters.AddWithValue("@inc", incarnation);

            var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new WorkerHeartbeatResult(rows == 1, rows == 1 ? effectiveState : existing.Registration.State);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> RecordWorkerCheckpointAsync(
        WorkerId workerId,
        long expectedIncarnation,
        string checkpointJson,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentNullException.ThrowIfNull(checkpointJson);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var existing = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existing is null ||
                existing.Registration.Incarnation != expectedIncarnation ||
                WorkerStateMachine.IsTerminal(existing.Registration.State))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            var updatedLabels = new Dictionary<string, string>(existing.Labels, StringComparer.Ordinal)
            {
                ["drain_checkpoint"] = checkpointJson,
            };
            var labelsJson = JsonSerializer.Serialize(updatedLabels, JsonOptions);

            await using var cmd = new NpgsqlCommand(
                """
                UPDATE cluster.worker
                SET labels_json = @labels
                WHERE worker_id = @workerId
                  AND incarnation = @inc;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@labels", labelsJson);
            cmd.Parameters.AddWithValue("@workerId", workerId.Value);
            cmd.Parameters.AddWithValue("@inc", expectedIncarnation);

            var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return rows == 1;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeDescriptor?> TransitionWorkerStateAsync(
        WorkerId workerId,
        long expectedIncarnation,
        WorkerState targetState,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var existing = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existing is null || existing.Registration.Incarnation != expectedIncarnation)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            if (existing.Registration.State == targetState)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing;
            }

            _ = WorkerStateMachine.Transition(existing.Registration.State, targetState);

            await using var cmd = new NpgsqlCommand(
                """
                UPDATE cluster.worker
                SET state = @state
                WHERE worker_id = @workerId
                  AND incarnation = @inc
                RETURNING worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                          capacity_json, labels_json, protocol_versions_json, state, last_seen, telemetry_seq;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@state", (short)targetState);
            cmd.Parameters.AddWithValue("@workerId", workerId.Value);
            cmd.Parameters.AddWithValue("@inc", expectedIncarnation);

            WorkerNodeDescriptor? updated = null;
            await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    updated = ReadWorkerDescriptor(reader);
                }
            }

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
    public async ValueTask<int> ExpireStaleWorkersAsync(TimeSpan heartbeatTimeout, CancellationToken ct = default)
    {
        if (heartbeatTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(heartbeatTimeout), heartbeatTimeout, "HeartbeatTimeout must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE cluster.worker
            SET state = @expired
            WHERE state IN (0, 1, 2)
              AND last_seen <= clock_timestamp() - make_interval(secs => @timeoutSecs);
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@expired", (short)WorkerState.Expired);
        cmd.Parameters.AddWithValue("@timeoutSecs", heartbeatTimeout.TotalSeconds);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkerRegistration>> ListWorkersAsync(CancellationToken ct = default)
    {
        var nodes = await ListWorkerNodesAsync(ct).ConfigureAwait(false);
        var list = new WorkerRegistration[nodes.Count];
        for (var i = 0; i < nodes.Count; i++)
        {
            list[i] = nodes[i].Registration;
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkerNodeDescriptor>> ListWorkerNodesAsync(CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                   capacity_json, labels_json, protocol_versions_json, state, last_seen, telemetry_seq
            FROM cluster.worker
            ORDER BY worker_id ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;

        var list = new List<WorkerNodeDescriptor>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadWorkerDescriptor(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeDescriptor?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadWorkerRowAsync(conn, tx: null, workerId, lockForUpdate: false, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> SaveRoutingManifestAsync(RoutingManifest manifest, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.RouteVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.VirtualPartitionCount);

        var shardsJson = JsonSerializer.Serialize(manifest.Shards, JsonOptions);
        var bucketMapJson = JsonSerializer.Serialize(
            manifest.BucketToShardMap.ToDictionary(static kv => kv.Key.ToString(CultureInfo.InvariantCulture), static kv => kv.Value.Value, StringComparer.Ordinal),
            JsonOptions);
        var hotSplitJson = JsonSerializer.Serialize(manifest.HotSourceSplitMap, JsonOptions);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await using (var lockCmd = new NpgsqlCommand(
                "SELECT pg_advisory_xact_lock(hashtextextended('cluster:routing_manifest', 0));",
                conn,
                tx))
            {
                lockCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            long maxVersion = 0;
            await using (var maxCmd = new NpgsqlCommand(
                "SELECT COALESCE(MAX(route_version), 0) FROM cluster.routing_manifest;",
                conn,
                tx))
            {
                maxCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                maxVersion = Convert.ToInt64(await maxCmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            if (manifest.RouteVersion <= maxVersion)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            await using (var insCmd = new NpgsqlCommand(
                """
                INSERT INTO cluster.routing_manifest (
                    route_version, virtual_partition_count, shards_json, bucket_to_shard_json, hot_source_split_json, created_at
                ) VALUES (
                    @ver, @vpCount, @shards, @buckets, @hot, @createdAt
                );
                """,
                conn,
                tx))
            {
                insCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insCmd.Parameters.AddWithValue("@ver", manifest.RouteVersion);
                insCmd.Parameters.AddWithValue("@vpCount", manifest.VirtualPartitionCount);
                insCmd.Parameters.AddWithValue("@shards", shardsJson);
                insCmd.Parameters.AddWithValue("@buckets", bucketMapJson);
                insCmd.Parameters.AddWithValue("@hot", hotSplitJson);
                insCmd.Parameters.AddWithValue("@createdAt", manifest.CreatedAtUtc);
                await insCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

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
    public async ValueTask<RoutingManifest?> GetLatestRoutingManifestAsync(CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT route_version, virtual_partition_count, shards_json, bucket_to_shard_json, hot_source_split_json, created_at
            FROM cluster.routing_manifest
            ORDER BY route_version DESC
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        var routeVersion = reader.GetInt64(0);
        var vpCount = reader.GetInt32(1);
        var shards = JsonSerializer.Deserialize<List<ShardDescriptor>>(reader.GetString(2), JsonOptions) ?? [];
        var rawBuckets = JsonSerializer.Deserialize<Dictionary<string, string>>(reader.GetString(3), JsonOptions) ?? [];
        var buckets = new Dictionary<int, ShardId>(rawBuckets.Count);
        foreach (var (k, v) in rawBuckets)
        {
            buckets[int.Parse(k, CultureInfo.InvariantCulture)] = new ShardId(v);
        }

        var rawHot = JsonSerializer.Deserialize<Dictionary<string, List<int>>>(reader.GetString(4), JsonOptions) ?? [];
        var hotSplits = new Dictionary<string, IReadOnlyList<int>>(rawHot.Count, StringComparer.Ordinal);
        foreach (var (k, v) in rawHot)
        {
            hotSplits[k] = v;
        }

        var createdAt = reader.GetFieldValue<DateTimeOffset>(5);
        return new RoutingManifest(routeVersion, vpCount, shards, buckets, hotSplits, createdAt);
    }

    /// <inheritdoc />
    public async ValueTask<PartitionLease> UpsertPartitionAsync(PartitionLease partition, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(partition);
        if (!partition.ShardId.IsValid)
        {
            throw new ArgumentException("ShardId must be initialized.", nameof(partition));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO cluster.partition (
                partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until, phase, status, updated_at
            ) VALUES (
                @partId, @routeVer, @shardId, @ownerId, @epoch, @leaseUntil, @phase, @status, clock_timestamp()
            )
            ON CONFLICT (partition_id) DO UPDATE SET
                route_version = EXCLUDED.route_version,
                shard_id = EXCLUDED.shard_id,
                owner_id = EXCLUDED.owner_id,
                owner_epoch = EXCLUDED.owner_epoch,
                lease_until = EXCLUDED.lease_until,
                phase = EXCLUDED.phase,
                status = EXCLUDED.status,
                updated_at = clock_timestamp()
            RETURNING partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@partId", partition.PartitionId.Value);
        cmd.Parameters.AddWithValue("@routeVer", partition.RouteVersion);
        cmd.Parameters.AddWithValue("@shardId", partition.ShardId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@ownerId", NpgsqlDbType.Text)
        {
            Value = partition.OwnerId is { IsValid: true } oid ? oid.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@epoch", partition.OwnerEpoch);
        cmd.Parameters.AddWithValue("@leaseUntil", partition.LeaseUntilUtc);
        cmd.Parameters.AddWithValue("@phase", (short)partition.Phase);
        cmd.Parameters.AddWithValue("@status", partition.Phase.ToString());

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        return ReadPartitionLease(reader);
    }

    /// <inheritdoc />
    public async ValueTask<PartitionLease?> GetPartitionAsync(PartitionId partitionId, CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase
            FROM cluster.partition
            WHERE partition_id = @partId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPartitionLease(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<PartitionLease?> TryAcquirePartitionAsync(
        PartitionId partitionId,
        WorkerId ownerId,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        if (!ownerId.IsValid)
        {
            throw new ArgumentException("OwnerId must be initialized.", nameof(ownerId));
        }

        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "LeaseDuration must be positive.");
        }

        // Explicit transaction locking cluster.partition (FOR UPDATE) -> cluster.rebalance so we NEVER steal a
        // mid-rebalance partition or leave orphan active rebalance rows behind (WP08-04).
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Fast path when partition row does not exist yet (concurrency-safe via ON CONFLICT DO NOTHING).
            await using (var insCmd = new NpgsqlCommand(
                """
                INSERT INTO cluster.partition (
                    partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until, phase, status, updated_at
                ) VALUES (
                    @partId, 1, 'shard-0', @ownerId, 1, clock_timestamp() + make_interval(secs => @leaseSecs), 0, 'Active', clock_timestamp()
                )
                ON CONFLICT (partition_id) DO NOTHING
                RETURNING partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase;
                """,
                conn,
                tx))
            {
                insCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                insCmd.Parameters.AddWithValue("@partId", partitionId.Value);
                insCmd.Parameters.AddWithValue("@ownerId", ownerId.Value);
                insCmd.Parameters.AddWithValue("@leaseSecs", leaseDuration.TotalSeconds);

                await using var insReader = await insCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await insReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    var created = ReadPartitionLease(insReader);
                    await insReader.CloseAsync().ConfigureAwait(false);
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return created;
                }
            }

            // Row already exists: lock cluster.partition FOR UPDATE and inspect phase + expiry atomically.
            var existing = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false);
            if (existing is null)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            var (lease, leaseExpired) = existing.Value;

            // Refuse to steal partitions currently in any in-flight rebalance phase; callers must use forced takeover/resume.
            if (lease.Phase is RebalancePhase.Draining or RebalancePhase.Checkpointed or
                RebalancePhase.OwnerTransferred or RebalancePhase.Fenced or RebalancePhase.Recovering)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            // Refuse if partition is Active with an unexpired owner lease.
            if (lease.Phase == RebalancePhase.Active && lease.OwnerId is not null && !leaseExpired)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            // Supersede any stale incomplete rebalance rows inside the SAME transaction before re-acquiring (WP08-04).
            await SupersedeIncompleteRebalancesAsync(conn, tx, partitionId, ct).ConfigureAwait(false);

            PartitionLease? acquired = null;
            await using (var updCmd = new NpgsqlCommand(
                """
                UPDATE cluster.partition
                SET owner_id = @ownerId,
                    owner_epoch = owner_epoch + 1,
                    lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                    phase = 0,
                    status = 'Active',
                    updated_at = clock_timestamp()
                WHERE partition_id = @partId
                RETURNING partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase;
                """,
                conn,
                tx))
            {
                updCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                updCmd.Parameters.AddWithValue("@ownerId", ownerId.Value);
                updCmd.Parameters.AddWithValue("@leaseSecs", leaseDuration.TotalSeconds);
                updCmd.Parameters.AddWithValue("@partId", partitionId.Value);

                await using var reader = await updCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    acquired = ReadPartitionLease(reader);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return acquired;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> RenewPartitionAsync(
        PartitionId partitionId,
        WorkerId ownerId,
        long ownerEpoch,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        if (!ownerId.IsValid)
        {
            throw new ArgumentException("OwnerId must be initialized.", nameof(ownerId));
        }

        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "LeaseDuration must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE cluster.partition
            SET lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                updated_at = clock_timestamp()
            WHERE partition_id = @partId
              AND owner_id = @ownerId
              AND owner_epoch = @epoch
              AND lease_until IS NOT NULL
              AND lease_until > clock_timestamp()
              AND phase NOT IN (4, 5);
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@leaseSecs", leaseDuration.TotalSeconds);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        cmd.Parameters.AddWithValue("@ownerId", ownerId.Value);
        cmd.Parameters.AddWithValue("@epoch", ownerEpoch);

        var updated = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return updated == 1;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PartitionLease>> ListPartitionsAsync(CancellationToken ct = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase
            FROM cluster.partition
            ORDER BY partition_id ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;

        var list = new List<PartitionLease>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadPartitionLease(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord> BeginGracefulRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId expectedOldOwner,
        long expectedOldEpoch,
        WorkerId targetNewOwner,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        if (!expectedOldOwner.IsValid)
        {
            throw new ArgumentException("ExpectedOldOwner must be initialized.", nameof(expectedOldOwner));
        }

        if (!targetNewOwner.IsValid)
        {
            throw new ArgumentException("TargetNewOwner must be initialized.", nameof(targetNewOwner));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var locked = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            var (part, leaseExpired) = locked;

            var existingOp = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existingOp is not null)
            {
                if (existingOp.PartitionId != partitionId ||
                    existingOp.OldOwnerId != expectedOldOwner ||
                    existingOp.NewOwnerId != targetNewOwner ||
                    existingOp.OldEpoch != expectedOldEpoch ||
                    existingOp.IsForced)
                {
                    throw new InvalidOperationException(
                        $"Rebalance operation '{operationId}' already exists with mismatched parameters.");
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existingOp;
            }

            if (part.OwnerId != expectedOldOwner || part.OwnerEpoch != expectedOldEpoch)
            {
                throw new InvalidOperationException(
                    $"Partition '{partitionId}' ownership mismatch: expected ({expectedOldOwner}, epoch {expectedOldEpoch}), actual ({part.OwnerId}, epoch {part.OwnerEpoch}).");
            }

            if (leaseExpired)
            {
                throw new InvalidOperationException(
                    $"Partition '{partitionId}' lease is expired; use forced takeover instead of graceful rebalance.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Draining);

            await UpdatePartitionPhaseAsync(conn, tx, partitionId, nextPhase, ct).ConfigureAwait(false);

            var op = await InsertRebalanceRowAsync(
                conn,
                tx,
                operationId,
                partitionId,
                expectedOldOwner,
                targetNewOwner,
                expectedOldEpoch,
                newEpoch: expectedOldEpoch,
                nextPhase,
                isForced: false,
                checkpointJson: null,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return op;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord> CheckpointRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedEpoch,
        string checkpointJson,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        ArgumentNullException.ThrowIfNull(checkpointJson);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var locked = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            var (part, leaseExpired) = locked;
            var op = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");

            if (op.PartitionId != partitionId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets partition {op.PartitionId}, not {partitionId}.");
            }

            if (op.Phase is RebalancePhase.Checkpointed or RebalancePhase.OwnerTransferred or RebalancePhase.Active)
            {
                if (op.OldEpoch != expectedEpoch)
                {
                    throw new InvalidOperationException($"Stale epoch for checkpoint replay on partition '{partitionId}': expected {expectedEpoch}, recorded {op.OldEpoch}.");
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return op;
            }

            if (leaseExpired)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease expired before checkpoint.");
            }

            if (part.OwnerEpoch != expectedEpoch || op.OldEpoch != expectedEpoch || part.OwnerId != op.OldOwnerId)
            {
                throw new InvalidOperationException($"Stale epoch or owner mismatch for checkpointing partition '{partitionId}': expected {expectedEpoch}, actual {part.OwnerEpoch}.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Checkpointed);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Checkpointed);

            await UpdatePartitionPhaseAsync(conn, tx, partitionId, nextPhase, ct).ConfigureAwait(false);

            await using var cmd = new NpgsqlCommand(
                """
                UPDATE cluster.rebalance
                SET phase = @phase,
                    checkpoint_json = @cp,
                    updated_at = clock_timestamp()
                WHERE operation_id = @opId
                RETURNING operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                          phase, is_forced, checkpoint_json, created_at, updated_at, completed_at;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@phase", (short)nextPhase);
            cmd.Parameters.AddWithValue("@cp", checkpointJson);
            cmd.Parameters.AddWithValue("@opId", operationId);

            RebalanceOperationRecord updated;
            await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                updated = ReadRebalanceRecord(reader);
            }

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
    public async ValueTask<RebalanceOperationRecord> TransferPartitionOwnerAsync(
        string operationId,
        PartitionId partitionId,
        long expectedOldEpoch,
        WorkerId newOwnerId,
        TimeSpan newLeaseDuration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        if (!newOwnerId.IsValid)
        {
            throw new ArgumentException("NewOwnerId must be initialized.", nameof(newOwnerId));
        }

        if (newLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(newLeaseDuration), newLeaseDuration, "NewLeaseDuration must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var locked = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            var (part, leaseExpired) = locked;
            var op = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");

            if (op.PartitionId != partitionId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets partition {op.PartitionId}, not {partitionId}.");
            }

            if (op.NewOwnerId is { IsValid: true } plannedNewOwner && plannedNewOwner != newOwnerId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets new owner '{plannedNewOwner}', not '{newOwnerId}'.");
            }

            if (op.Phase is RebalancePhase.OwnerTransferred or RebalancePhase.Active)
            {
                if (op.OldEpoch != expectedOldEpoch || op.NewEpoch != expectedOldEpoch + 1)
                {
                    throw new InvalidOperationException($"Stale epoch for transfer replay on partition '{partitionId}'.");
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return op;
            }

            if (leaseExpired)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease expired before owner transfer.");
            }

            if (part.OwnerEpoch != expectedOldEpoch || op.OldEpoch != expectedOldEpoch || part.OwnerId != op.OldOwnerId)
            {
                throw new InvalidOperationException($"Stale old epoch or owner mismatch for transfer on partition '{partitionId}': expected {expectedOldEpoch}, actual {part.OwnerEpoch}.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.OwnerTransferred);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.OwnerTransferred);

            long bumpedEpoch;
            await using (var updPart = new NpgsqlCommand(
                """
                UPDATE cluster.partition
                SET owner_id = @newOwner,
                    owner_epoch = owner_epoch + 1,
                    lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                    phase = @phase,
                    status = @status,
                    updated_at = clock_timestamp()
                WHERE partition_id = @partId
                  AND owner_epoch = @oldEpoch
                RETURNING owner_epoch;
                """,
                conn,
                tx))
            {
                updPart.CommandTimeout = _options.CommandTimeoutSeconds;
                updPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                updPart.Parameters.AddWithValue("@leaseSecs", newLeaseDuration.TotalSeconds);
                updPart.Parameters.AddWithValue("@phase", (short)nextPhase);
                updPart.Parameters.AddWithValue("@status", nextPhase.ToString());
                updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                updPart.Parameters.AddWithValue("@oldEpoch", expectedOldEpoch);
                bumpedEpoch = Convert.ToInt64(await updPart.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            await using var updOp = new NpgsqlCommand(
                """
                UPDATE cluster.rebalance
                SET new_owner = @newOwner,
                    new_epoch = @newEpoch,
                    phase = @phase,
                    updated_at = clock_timestamp()
                WHERE operation_id = @opId
                RETURNING operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                          phase, is_forced, checkpoint_json, created_at, updated_at, completed_at;
                """,
                conn,
                tx);
            updOp.CommandTimeout = _options.CommandTimeoutSeconds;
            updOp.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
            updOp.Parameters.AddWithValue("@newEpoch", bumpedEpoch);
            updOp.Parameters.AddWithValue("@phase", (short)nextPhase);
            updOp.Parameters.AddWithValue("@opId", operationId);

            RebalanceOperationRecord updated;
            await using (var reader = await updOp.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                updated = ReadRebalanceRecord(reader);
            }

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
    public async ValueTask<RebalanceOperationRecord> CompleteRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedNewEpoch,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var locked = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            var (part, leaseExpired) = locked;
            var op = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");

            if (op.PartitionId != partitionId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets partition {op.PartitionId}, not {partitionId}.");
            }

            if (op.Phase == RebalancePhase.Active && op.CompletedAtUtc.HasValue)
            {
                if (op.NewEpoch != expectedNewEpoch)
                {
                    throw new InvalidOperationException($"Stale epoch completing rebalance replay on partition '{partitionId}': expected {expectedNewEpoch}, recorded {op.NewEpoch}.");
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return op;
            }

            if (leaseExpired)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease expired before rebalance completion.");
            }

            if (part.OwnerEpoch != expectedNewEpoch || op.NewEpoch != expectedNewEpoch || part.OwnerId != op.NewOwnerId)
            {
                throw new InvalidOperationException($"Stale epoch or owner mismatch completing rebalance on partition '{partitionId}': expected {expectedNewEpoch}, actual {part.OwnerEpoch}.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Active);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Active);

            await UpdatePartitionPhaseAsync(conn, tx, partitionId, nextPhase, ct).ConfigureAwait(false);

            await using var updOp = new NpgsqlCommand(
                """
                UPDATE cluster.rebalance
                SET phase = @phase,
                    updated_at = clock_timestamp(),
                    completed_at = clock_timestamp()
                WHERE operation_id = @opId
                RETURNING operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                          phase, is_forced, checkpoint_json, created_at, updated_at, completed_at;
                """,
                conn,
                tx);
            updOp.CommandTimeout = _options.CommandTimeoutSeconds;
            updOp.Parameters.AddWithValue("@phase", (short)nextPhase);
            updOp.Parameters.AddWithValue("@opId", operationId);

            RebalanceOperationRecord completed;
            await using (var reader = await updOp.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                completed = ReadRebalanceRecord(reader);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return completed;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord> FenceExpiredPartitionAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId targetNewOwner,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        if (!targetNewOwner.IsValid)
        {
            throw new ArgumentException("TargetNewOwner must be initialized.", nameof(targetNewOwner));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var part = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");

            var existingOp = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existingOp is not null)
            {
                if (existingOp.PartitionId != partitionId ||
                    existingOp.NewOwnerId != targetNewOwner ||
                    existingOp.Phase is not (RebalancePhase.Fenced or RebalancePhase.Recovering or RebalancePhase.Active))
                {
                    throw new InvalidOperationException(
                        $"Rebalance operation '{operationId}' already exists in incompatible phase '{existingOp.Phase}' or with mismatched target.");
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existingOp;
            }

            if (!part.LeaseExpired && part.Lease.Phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
            {
                throw new InvalidOperationException(
                    $"Cannot force-fence partition '{partitionId}' while lease is still active (owner={part.Lease.OwnerId}, epoch={part.Lease.OwnerEpoch}, phase={part.Lease.Phase}).");
            }

            // Close any superseded unfinished rebalance row for this expired partition before recording the forced fence.
            await SupersedeIncompleteRebalancesAsync(conn, tx, partitionId, ct).ConfigureAwait(false);

            var phase = part.Lease.Phase;
            if (phase != RebalancePhase.Expired && phase != RebalancePhase.Fenced)
            {
                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Expired);
            }

            if (phase == RebalancePhase.Expired)
            {
                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Fenced);
            }

            var oldEpoch = part.Lease.OwnerEpoch;
            long newEpoch;
            await using (var fencePart = new NpgsqlCommand(
                """
                UPDATE cluster.partition
                SET owner_id = NULL,
                    owner_epoch = owner_epoch + 1,
                    lease_until = NULL,
                    phase = @phase,
                    status = @status,
                    updated_at = clock_timestamp()
                WHERE partition_id = @partId
                RETURNING owner_epoch;
                """,
                conn,
                tx))
            {
                fencePart.CommandTimeout = _options.CommandTimeoutSeconds;
                fencePart.Parameters.AddWithValue("@phase", (short)RebalancePhase.Fenced);
                fencePart.Parameters.AddWithValue("@status", RebalancePhase.Fenced.ToString());
                fencePart.Parameters.AddWithValue("@partId", partitionId.Value);
                newEpoch = Convert.ToInt64(await fencePart.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            var op = await InsertRebalanceRowAsync(
                conn,
                tx,
                operationId,
                partitionId,
                part.Lease.OwnerId,
                targetNewOwner,
                oldEpoch,
                newEpoch,
                RebalancePhase.Fenced,
                isForced: true,
                checkpointJson: null,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return op;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord> BeginRecoveryPhaseAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId newOwnerId,
        TimeSpan newLeaseDuration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        if (!newOwnerId.IsValid)
        {
            throw new ArgumentException("NewOwnerId must be initialized.", nameof(newOwnerId));
        }

        if (newLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(newLeaseDuration), newLeaseDuration, "NewLeaseDuration must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var part = await LockPartitionForUpdateAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            var op = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");

            if (op.PartitionId != partitionId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets partition {op.PartitionId}, not {partitionId}.");
            }

            if (op.NewOwnerId is { IsValid: true } planned && planned != newOwnerId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets new owner '{planned}', not '{newOwnerId}'.");
            }

            if (op.Phase is RebalancePhase.Recovering or RebalancePhase.Active)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return op;
            }

            if (part.OwnerEpoch != op.NewEpoch)
            {
                throw new InvalidOperationException($"Stale epoch entering recovery for partition '{partitionId}': expected {op.NewEpoch}, actual {part.OwnerEpoch}.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Recovering);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Recovering);

            await using (var updPart = new NpgsqlCommand(
                """
                UPDATE cluster.partition
                SET owner_id = @newOwner,
                    lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                    phase = @phase,
                    status = @status,
                    updated_at = clock_timestamp()
                WHERE partition_id = @partId;
                """,
                conn,
                tx))
            {
                updPart.CommandTimeout = _options.CommandTimeoutSeconds;
                updPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                updPart.Parameters.AddWithValue("@leaseSecs", newLeaseDuration.TotalSeconds);
                updPart.Parameters.AddWithValue("@phase", (short)nextPhase);
                updPart.Parameters.AddWithValue("@status", nextPhase.ToString());
                updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                await updPart.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using var updOp = new NpgsqlCommand(
                """
                UPDATE cluster.rebalance
                SET new_owner = @newOwner,
                    phase = @phase,
                    updated_at = clock_timestamp()
                WHERE operation_id = @opId
                RETURNING operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                          phase, is_forced, checkpoint_json, created_at, updated_at, completed_at;
                """,
                conn,
                tx);
            updOp.CommandTimeout = _options.CommandTimeoutSeconds;
            updOp.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
            updOp.Parameters.AddWithValue("@phase", (short)nextPhase);
            updOp.Parameters.AddWithValue("@opId", operationId);

            RebalanceOperationRecord updated;
            await using (var reader = await updOp.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                await reader.ReadAsync(ct).ConfigureAwait(false);
                updated = ReadRebalanceRecord(reader);
            }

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
    public async ValueTask<RebalanceOperationRecord> ForceFenceExpiredPartitionAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId newOwnerId,
        TimeSpan newLeaseDuration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        if (!newOwnerId.IsValid)
        {
            throw new ArgumentException("NewOwnerId must be initialized.", nameof(newOwnerId));
        }

        if (newLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(newLeaseDuration), newLeaseDuration, "NewLeaseDuration must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var part = await LockPartitionWithExpiryCheckAsync(conn, tx, partitionId, ct).ConfigureAwait(false)
                ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");

            var existingOp = await ReadRebalanceByIdAsync(conn, tx, operationId, lockForUpdate: true, ct).ConfigureAwait(false);
            if (existingOp is not null)
            {
                if (existingOp.PartitionId != partitionId ||
                    (existingOp.NewOwnerId is { IsValid: true } existingNew && existingNew != newOwnerId))
                {
                    throw new InvalidOperationException($"Rebalance operation '{operationId}' already exists with mismatched target.");
                }

                if (existingOp.Phase is RebalancePhase.Recovering or RebalancePhase.Active)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return existingOp;
                }

                if (existingOp.Phase == RebalancePhase.Fenced)
                {
                    if (part.Lease.OwnerEpoch != existingOp.NewEpoch)
                    {
                        throw new InvalidOperationException($"Stale epoch resuming fenced operation '{operationId}'.");
                    }

                    _ = RebalanceStateMachine.Transition(part.Lease.Phase, RebalancePhase.Recovering);
                    await using (var recPart = new NpgsqlCommand(
                        """
                        UPDATE cluster.partition
                        SET owner_id = @newOwner,
                            lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                            phase = @phase,
                            status = @status,
                            updated_at = clock_timestamp()
                        WHERE partition_id = @partId;
                        """,
                        conn,
                        tx))
                    {
                        recPart.CommandTimeout = _options.CommandTimeoutSeconds;
                        recPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                        recPart.Parameters.AddWithValue("@leaseSecs", newLeaseDuration.TotalSeconds);
                        recPart.Parameters.AddWithValue("@phase", (short)RebalancePhase.Recovering);
                        recPart.Parameters.AddWithValue("@status", RebalancePhase.Recovering.ToString());
                        recPart.Parameters.AddWithValue("@partId", partitionId.Value);
                        await recPart.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }

                    await using var recOp = new NpgsqlCommand(
                        """
                        UPDATE cluster.rebalance
                        SET new_owner = @newOwner,
                            phase = @phase,
                            updated_at = clock_timestamp()
                        WHERE operation_id = @opId
                        RETURNING operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                                  phase, is_forced, checkpoint_json, created_at, updated_at, completed_at;
                        """,
                        conn,
                        tx);
                    recOp.CommandTimeout = _options.CommandTimeoutSeconds;
                    recOp.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                    recOp.Parameters.AddWithValue("@phase", (short)RebalancePhase.Recovering);
                    recOp.Parameters.AddWithValue("@opId", operationId);

                    RebalanceOperationRecord resumed;
                    await using (var r = await recOp.ExecuteReaderAsync(ct).ConfigureAwait(false))
                    {
                        await r.ReadAsync(ct).ConfigureAwait(false);
                        resumed = ReadRebalanceRecord(r);
                    }

                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return resumed;
                }

                throw new InvalidOperationException(
                    $"Rebalance operation '{operationId}' already exists in phase '{existingOp.Phase}' and cannot be reused for forced fencing.");
            }

            if (!part.LeaseExpired && part.Lease.Phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
            {
                throw new InvalidOperationException(
                    $"Cannot force-fence partition '{partitionId}' while lease is still active (owner={part.Lease.OwnerId}, epoch={part.Lease.OwnerEpoch}, phase={part.Lease.Phase}).");
            }

            await SupersedeIncompleteRebalancesAsync(conn, tx, partitionId, ct).ConfigureAwait(false);

            var phase = part.Lease.Phase;
            if (phase != RebalancePhase.Expired && phase != RebalancePhase.Fenced)
            {
                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Expired);
            }

            if (phase == RebalancePhase.Expired)
            {
                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Fenced);
            }

            phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Recovering);

            var oldEpoch = part.Lease.OwnerEpoch;
            long newEpoch;
            await using (var updPart = new NpgsqlCommand(
                """
                UPDATE cluster.partition
                SET owner_id = @newOwner,
                    owner_epoch = owner_epoch + 1,
                    lease_until = clock_timestamp() + make_interval(secs => @leaseSecs),
                    phase = @phase,
                    status = @status,
                    updated_at = clock_timestamp()
                WHERE partition_id = @partId
                RETURNING owner_epoch;
                """,
                conn,
                tx))
            {
                updPart.CommandTimeout = _options.CommandTimeoutSeconds;
                updPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                updPart.Parameters.AddWithValue("@leaseSecs", newLeaseDuration.TotalSeconds);
                updPart.Parameters.AddWithValue("@phase", (short)phase);
                updPart.Parameters.AddWithValue("@status", phase.ToString());
                updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                newEpoch = Convert.ToInt64(await updPart.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            var op = await InsertRebalanceRowAsync(
                conn,
                tx,
                operationId,
                partitionId,
                part.Lease.OwnerId,
                newOwnerId,
                oldEpoch,
                newEpoch,
                phase,
                isForced: true,
                checkpointJson: null,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return op;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord?> GetRebalanceOperationAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadRebalanceByIdAsync(conn, tx: null, operationId, lockForUpdate: false, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RebalanceOperationRecord>> ListRebalanceOperationsAsync(
        PartitionId? partitionId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        var sql = partitionId.HasValue
            ? """
              SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                     phase, is_forced, checkpoint_json, created_at, updated_at, completed_at
              FROM cluster.rebalance
              WHERE partition_id = @partId
              ORDER BY updated_at DESC, operation_id DESC
              LIMIT @limit;
              """
            : """
              SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                     phase, is_forced, checkpoint_json, created_at, updated_at, completed_at
              FROM cluster.rebalance
              ORDER BY updated_at DESC, operation_id DESC
              LIMIT @limit;
              """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        if (partitionId.HasValue)
        {
            cmd.Parameters.AddWithValue("@partId", partitionId.Value.Value);
        }

        cmd.Parameters.AddWithValue("@limit", limit);

        var list = new List<RebalanceOperationRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadRebalanceRecord(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> TryReserveCapacityAsync(
        PlacementRequest request,
        WorkerId workerId,
        long workerIncarnation,
        PolicyRevision policyRevision,
        TimeSpan staleTelemetryThreshold,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.RequestId);
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        if (request.ReservationTtl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "ReservationTtl must be positive.");
        }

        if (staleTelemetryThreshold <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(staleTelemetryThreshold), staleTelemetryThreshold, "StaleTelemetryThreshold must be positive.");
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Global Lock DAG (WP08-R2-01):
            //   Level 0: advisory lock on RequestId -> Level 1: cluster.worker (ascending Ordinal FOR UPDATE) -> Level 2: cluster.placement_reservation.
            // Zero lock-order inversions with pruneCmd or BindReservationAsync (eliminates 40P01 AB-BA deadlocks).
            await using (var reqLockCmd = new NpgsqlCommand(
                "SELECT pg_advisory_xact_lock(hashtextextended('crawler:resv:' || @reqId, 0));",
                conn,
                tx))
            {
                reqLockCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                reqLockCmd.Parameters.AddWithValue("@reqId", request.RequestId);
                await reqLockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            // Unlocked idempotency pre-check by RequestId (NO FOR UPDATE, NO DELETE before Level 1!).
            var preExisting = await ReadReservationByRequestIdAsync(conn, tx, request.RequestId, ct).ConfigureAwait(false);
            var dbNow = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);
            if (preExisting is not null && (preExisting.Bound || preExisting.ExpiresAtUtc > dbNow))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return preExisting;
            }

            // Level 1 lock(s): acquire cluster.worker FOR UPDATE strictly in ascending StringComparer.Ordinal order
            // BEFORE touching cluster.placement_reservation (WP08-R2-01).
            WorkerNodeDescriptor? worker;
            if (preExisting is not null && preExisting.WorkerId != workerId)
            {
                if (string.CompareOrdinal(preExisting.WorkerId.Value, workerId.Value) < 0)
                {
                    _ = await ReadWorkerRowAsync(conn, tx, preExisting.WorkerId, lockForUpdate: true, ct).ConfigureAwait(false);
                    worker = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
                }
                else
                {
                    worker = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
                    _ = await ReadWorkerRowAsync(conn, tx, preExisting.WorkerId, lockForUpdate: true, ct).ConfigureAwait(false);
                }
            }
            else
            {
                worker = await ReadWorkerRowAsync(conn, tx, workerId, lockForUpdate: true, ct).ConfigureAwait(false);
            }

            // Re-read authoritative DB clock AFTER Level-1 lock acquisition.
            dbNow = await ReadDbClockAsync(conn, tx, ct).ConfigureAwait(false);

            // Level 2: safe to re-check & delete expired RequestId row now that Level-1 worker lock(s) are held!
            var existing = await ReadReservationByRequestIdAsync(conn, tx, request.RequestId, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                if (existing.Bound || existing.ExpiresAtUtc > dbNow)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return existing;
                }

                await using var delExpired = new NpgsqlCommand(
                    """
                    DELETE FROM cluster.placement_reservation
                    WHERE reservation_id = @id
                      AND bound = FALSE
                      AND expires_at <= clock_timestamp();
                    """,
                    conn,
                    tx);
                delExpired.CommandTimeout = _options.CommandTimeoutSeconds;
                delExpired.Parameters.AddWithValue("@id", existing.ReservationId);
                await delExpired.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (worker is null ||
                worker.Registration.Incarnation != workerIncarnation ||
                worker.Registration.State != WorkerState.Active)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            if ((dbNow - worker.Registration.LastSeenUtc) > staleTelemetryThreshold ||
                (dbNow - worker.Capacity.TelemetryObservedAtUtc) > staleTelemetryThreshold)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            // Prune expired unbound reservations for this worker so table size stays bounded over 72h runs (WP08-06, P18).
            await using (var pruneCmd = new NpgsqlCommand(
                """
                DELETE FROM cluster.placement_reservation
                WHERE worker_id = @workerId
                  AND bound = FALSE
                  AND expires_at <= clock_timestamp();
                """,
                conn,
                tx))
            {
                pruneCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                pruneCmd.Parameters.AddWithValue("@workerId", workerId.Value);
                await pruneCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            // Sum all active reservations (both bound and unexpired unbound) for this worker incarnation (WP08-06).
            long usedMem = 0;
            long usedDisk = 0;
            long usedBw = 0;
            int usedCpu = 0;
            int usedHttp = 0;
            int usedAsset = 0;
            int usedBrowser = 0;

            await using (var sumCmd = new NpgsqlCommand(
                """
                SELECT COALESCE(SUM(reserved_memory_bytes), 0),
                       COALESCE(SUM(reserved_disk_bytes), 0),
                       COALESCE(SUM(reserved_bandwidth_bps), 0),
                       COALESCE(SUM(reserved_cpu_slots), 0),
                       COALESCE(SUM(reserved_http_slots), 0),
                       COALESCE(SUM(reserved_asset_slots), 0),
                       COALESCE(SUM(reserved_browser_slots), 0)
                FROM cluster.placement_reservation
                WHERE worker_id = @workerId
                  AND worker_incarnation = @inc
                  AND (bound = TRUE OR expires_at > clock_timestamp());
                """,
                conn,
                tx))
            {
                sumCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                sumCmd.Parameters.AddWithValue("@workerId", workerId.Value);
                sumCmd.Parameters.AddWithValue("@inc", workerIncarnation);

                await using var reader = await sumCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    usedMem = reader.GetInt64(0);
                    usedDisk = reader.GetInt64(1);
                    usedBw = reader.GetInt64(2);
                    usedCpu = Convert.ToInt32(reader.GetInt64(3), CultureInfo.InvariantCulture);
                    usedHttp = Convert.ToInt32(reader.GetInt64(4), CultureInfo.InvariantCulture);
                    usedAsset = Convert.ToInt32(reader.GetInt64(5), CultureInfo.InvariantCulture);
                    usedBrowser = Convert.ToInt32(reader.GetInt64(6), CultureInfo.InvariantCulture);
                }
            }

            var cap = worker.Capacity;
            if (cap.MemoryAvailableBytes - usedMem < request.MinMemoryBytes ||
                cap.DiskAvailableBytes - usedDisk < request.MinDiskBytes ||
                cap.BandwidthAvailableBytesPerSec - usedBw < request.MinBandwidthBytesPerSec ||
                cap.CpuSlotsAvailable - usedCpu < request.RequiredCpuSlots ||
                cap.HttpSlotsAvailable - usedHttp < request.RequiredHttpSlots ||
                cap.AssetSlotsAvailable - usedAsset < request.RequiredAssetSlots ||
                cap.BrowserSlotsAvailable - usedBrowser < request.RequiredBrowserSlots)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            var reservationId = $"res-{Guid.NewGuid():N}";
            await using var insCmd = new NpgsqlCommand(
                """
                INSERT INTO cluster.placement_reservation (
                    reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                    reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                    reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                    policy_revision, expires_at, bound, bound_at, created_at
                ) VALUES (
                    @resId, @reqId, @workerId, @inc, @poolId,
                    @mem, @disk, @bw,
                    @cpu, @http, @asset, @browser,
                    @rev, clock_timestamp() + make_interval(secs => @ttlSecs), FALSE, NULL, clock_timestamp()
                )
                ON CONFLICT (request_id) DO NOTHING
                RETURNING reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                          reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                          reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                          policy_revision, expires_at, bound, bound_at;
                """,
                conn,
                tx);
            insCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            insCmd.Parameters.AddWithValue("@resId", reservationId);
            insCmd.Parameters.AddWithValue("@reqId", request.RequestId);
            insCmd.Parameters.AddWithValue("@workerId", workerId.Value);
            insCmd.Parameters.AddWithValue("@inc", workerIncarnation);
            insCmd.Parameters.AddWithValue("@poolId", request.PoolId);
            insCmd.Parameters.AddWithValue("@mem", request.MinMemoryBytes);
            insCmd.Parameters.AddWithValue("@disk", request.MinDiskBytes);
            insCmd.Parameters.AddWithValue("@bw", request.MinBandwidthBytesPerSec);
            insCmd.Parameters.AddWithValue("@cpu", request.RequiredCpuSlots);
            insCmd.Parameters.AddWithValue("@http", request.RequiredHttpSlots);
            insCmd.Parameters.AddWithValue("@asset", request.RequiredAssetSlots);
            insCmd.Parameters.AddWithValue("@browser", request.RequiredBrowserSlots);
            insCmd.Parameters.AddWithValue("@rev", policyRevision.Value);
            insCmd.Parameters.AddWithValue("@ttlSecs", request.ReservationTtl.TotalSeconds);

            PlacementReservation? created = null;
            await using (var reader = await insCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    created = ReadReservation(reader);
                }
            }

            if (created is null)
            {
                created = await ReadReservationByRequestIdAsync(conn, tx, request.RequestId, ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return created;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            // Unlocked pre-read to discover worker_id so we lock cluster.worker (Level 1) BEFORE placement_reservation (Level 2),
            // strictly matching TryReserveCapacityAsync's lock order to guarantee zero deadlocks (WP08-06).
            string? targetWorkerId = null;
            long targetIncarnation = 0;
            bool alreadyBound = false;
            await using (var lookupCmd = new NpgsqlCommand(
                """
                SELECT worker_id, worker_incarnation, bound
                FROM cluster.placement_reservation
                WHERE reservation_id = @resId;
                """,
                conn,
                tx))
            {
                lookupCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                lookupCmd.Parameters.AddWithValue("@resId", reservationId);
                await using var lr = await lookupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await lr.ReadAsync(ct).ConfigureAwait(false))
                {
                    await lr.CloseAsync().ConfigureAwait(false);
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return null;
                }

                targetWorkerId = lr.GetString(0);
                targetIncarnation = lr.GetInt64(1);
                alreadyBound = lr.GetBoolean(2);
            }

            if (!alreadyBound)
            {
                // Verify worker is still alive, Active, and on the exact reserved incarnation under FOR SHARE (WP08-06).
                await using var workerCmd = new NpgsqlCommand(
                    """
                    SELECT incarnation, state
                    FROM cluster.worker
                    WHERE worker_id = @workerId
                    FOR SHARE;
                    """,
                    conn,
                    tx);
                workerCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                workerCmd.Parameters.AddWithValue("@workerId", targetWorkerId);
                await using var wr = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await wr.ReadAsync(ct).ConfigureAwait(false) ||
                    wr.GetInt64(0) != targetIncarnation ||
                    (WorkerState)wr.GetInt16(1) != WorkerState.Active)
                {
                    await wr.CloseAsync().ConfigureAwait(false);
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return null;
                }
            }

            await using var cmd = new NpgsqlCommand(
                """
                UPDATE cluster.placement_reservation
                SET bound = TRUE,
                    bound_at = COALESCE(bound_at, clock_timestamp())
                WHERE reservation_id = @resId
                  AND (bound = TRUE OR expires_at > clock_timestamp())
                RETURNING reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                          reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                          reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                          policy_revision, expires_at, bound, bound_at;
                """,
                conn,
                tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@resId", reservationId);

            PlacementReservation? bound = null;
            await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    bound = ReadReservation(reader);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return bound;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReleaseReservationAsync(string reservationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM cluster.placement_reservation WHERE reservation_id = @resId;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@resId", reservationId);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        if (_ownsDataSource)
        {
            return _dataSource.DisposeAsync();
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsDataSource)
        {
            _dataSource.Dispose();
        }
    }

    private async ValueTask<WorkerNodeDescriptor?> ReadWorkerRowAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        WorkerId workerId,
        bool lockForUpdate,
        CancellationToken ct)
    {
        var sql =
            $"""
            SELECT worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                   capacity_json, labels_json, protocol_versions_json, state, last_seen, telemetry_seq
            FROM cluster.worker
            WHERE worker_id = @workerId
            {(lockForUpdate ? "FOR UPDATE" : string.Empty)};
            """;

        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@workerId", workerId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadWorkerDescriptor(reader) : null;
    }

    private async ValueTask<PartitionLease?> LockPartitionForUpdateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase
            FROM cluster.partition
            WHERE partition_id = @partId
            FOR UPDATE;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPartitionLease(reader) : null;
    }

    private async ValueTask<(PartitionLease Lease, bool LeaseExpired)?> LockPartitionWithExpiryCheckAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until, phase,
                   (lease_until IS NULL OR lease_until <= clock_timestamp()) AS lease_expired
            FROM cluster.partition
            WHERE partition_id = @partId
            FOR UPDATE;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        var lease = ReadPartitionLease(reader);
        var expired = reader.GetBoolean(7);
        return (lease, expired);
    }

    private async ValueTask UpdatePartitionPhaseAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        RebalancePhase phase,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE cluster.partition
            SET phase = @phase,
                status = @status,
                updated_at = clock_timestamp()
            WHERE partition_id = @partId;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@phase", (short)phase);
        cmd.Parameters.AddWithValue("@status", phase.ToString());
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask SupersedeIncompleteRebalancesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE cluster.rebalance
            SET phase = @expired,
                updated_at = clock_timestamp(),
                completed_at = clock_timestamp()
            WHERE partition_id = @partId
              AND completed_at IS NULL;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@expired", (short)RebalancePhase.Expired);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async ValueTask<RebalanceOperationRecord> InsertRebalanceRowAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string operationId,
        PartitionId partitionId,
        WorkerId? oldOwner,
        WorkerId? newOwner,
        long oldEpoch,
        long newEpoch,
        RebalancePhase phase,
        bool isForced,
        string? checkpointJson,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO cluster.rebalance (
                operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                phase, is_forced, checkpoint_json, created_at, updated_at, completed_at
            ) VALUES (
                @opId, @partId, @oldOwner, @newOwner, @oldEpoch, @newEpoch,
                @phase, @isForced, @cp, clock_timestamp(), clock_timestamp(), NULL
            )
            RETURNING operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                      phase, is_forced, checkpoint_json, created_at, updated_at, completed_at;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@opId", operationId);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@oldOwner", NpgsqlDbType.Text)
        {
            Value = oldOwner is { IsValid: true } oo ? oo.Value : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@newOwner", NpgsqlDbType.Text)
        {
            Value = newOwner is { IsValid: true } no ? no.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@oldEpoch", oldEpoch);
        cmd.Parameters.AddWithValue("@newEpoch", newEpoch);
        cmd.Parameters.AddWithValue("@phase", (short)phase);
        cmd.Parameters.AddWithValue("@isForced", isForced);
        cmd.Parameters.Add(new NpgsqlParameter("@cp", NpgsqlDbType.Text)
        {
            Value = checkpointJson is not null ? checkpointJson : DBNull.Value,
        });

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        return ReadRebalanceRecord(reader);
    }

    private async ValueTask<RebalanceOperationRecord?> ReadRebalanceByIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string operationId,
        bool lockForUpdate,
        CancellationToken ct)
    {
        var sql =
            $"""
            SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                   phase, is_forced, checkpoint_json, created_at, updated_at, completed_at
            FROM cluster.rebalance
            WHERE operation_id = @opId
            {(lockForUpdate ? "FOR UPDATE" : string.Empty)};
            """;

        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@opId", operationId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRebalanceRecord(reader) : null;
    }

    private async ValueTask<PlacementReservation?> ReadReservationByRequestIdAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string requestId,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                   reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                   reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                   policy_revision, expires_at, bound, bound_at
            FROM cluster.placement_reservation
            WHERE request_id = @reqId;
            """,
            conn,
            tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@reqId", requestId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadReservation(reader) : null;
    }

    private async ValueTask<DateTimeOffset> ReadDbClockAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT clock_timestamp();", conn, tx);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar switch
        {
            DateTimeOffset dto => dto.ToUniversalTime(),
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc), TimeSpan.Zero),
            _ => throw new InvalidCastException($"Unexpected clock_timestamp() type '{scalar?.GetType().FullName}'."),
        };
    }

    private static WorkerNodeDescriptor ReadWorkerDescriptor(NpgsqlDataReader reader)
    {
        var workerId = new WorkerId(reader.GetString(0));
        var incarnation = reader.GetInt64(1);
        var zone = reader.GetString(2);
        var poolId = reader.GetString(3);
        var caps = JsonSerializer.Deserialize<List<string>>(reader.GetString(4), JsonOptions) ?? [];
        var plugins = DeserializePlugins(reader.GetString(5));
        var capRaw = reader.GetString(6);
        var capacity = string.IsNullOrWhiteSpace(capRaw) || capRaw == "{}"
            ? WorkerCapacitySnapshot.Empty
            : JsonSerializer.Deserialize<WorkerCapacitySnapshot>(capRaw, JsonOptions) ?? WorkerCapacitySnapshot.Empty;
        var labels = JsonSerializer.Deserialize<Dictionary<string, string>>(reader.GetString(7), JsonOptions) ?? [];
        var protos = JsonSerializer.Deserialize<List<string>>(reader.GetString(8), JsonOptions) ?? ["v1"];
        var state = (WorkerState)reader.GetInt16(9);
        var lastSeen = reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime();
        var telemetrySeq = reader.GetInt64(11);

        var registration = new WorkerRegistration(
            workerId,
            incarnation,
            state,
            zone,
            caps,
            plugins,
            lastSeen,
            telemetrySeq);

        return new WorkerNodeDescriptor(registration, poolId, capacity, labels, protos);
    }

    private static List<PackageVersionKey> DeserializePlugins(string json)
    {
        if (string.IsNullOrWhiteSpace(json) || json == "[]")
        {
            return [];
        }

        try
        {
            using var doc = JsonDocument.Parse(json);
            if (doc.RootElement.ValueKind != JsonValueKind.Array)
            {
                return [];
            }

            var list = new List<PackageVersionKey>();
            foreach (var elem in doc.RootElement.EnumerateArray())
            {
                if (elem.ValueKind == JsonValueKind.Object)
                {
                    var pkg = TryGetStringProp(elem, "packageId", "PackageId");
                    var ver = TryGetStringProp(elem, "version", "Version");
                    var hash = TryGetStringProp(elem, "contentHash", "ContentHash");
                    if (!string.IsNullOrWhiteSpace(pkg) && !string.IsNullOrWhiteSpace(ver))
                    {
                        list.Add(new PackageVersionKey(
                            pkg,
                            ver,
                            string.IsNullOrWhiteSpace(hash) ? "unspecified" : hash));
                    }
                }
                else if (elem.ValueKind == JsonValueKind.String)
                {
                    var raw = elem.GetString();
                    if (string.IsNullOrWhiteSpace(raw))
                    {
                        continue;
                    }

                    var atIdx = raw.IndexOf('@', StringComparison.Ordinal);
                    if (atIdx > 0 && atIdx < raw.Length - 1)
                    {
                        var pkg = raw[..atIdx];
                        var rest = raw[(atIdx + 1)..];
                        var hashIdx = rest.IndexOf('#', StringComparison.Ordinal);
                        if (hashIdx > 0 && hashIdx < rest.Length - 1)
                        {
                            list.Add(new PackageVersionKey(pkg, rest[..hashIdx], rest[(hashIdx + 1)..]));
                        }
                        else
                        {
                            list.Add(new PackageVersionKey(pkg, rest, "unspecified"));
                        }
                    }
                    else
                    {
                        list.Add(new PackageVersionKey(raw, "0.0.0", "unspecified"));
                    }
                }
            }

            return list;
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException)
        {
            return [];
        }
    }

    private static string? TryGetStringProp(JsonElement obj, string camelName, string pascalName)
    {
        if (obj.TryGetProperty(camelName, out var p) && p.ValueKind == JsonValueKind.String)
        {
            return p.GetString();
        }

        if (obj.TryGetProperty(pascalName, out p) && p.ValueKind == JsonValueKind.String)
        {
            return p.GetString();
        }

        return null;
    }

    private static PartitionLease ReadPartitionLease(NpgsqlDataReader reader) => new(
        new PartitionId(reader.GetInt32(0)),
        new ShardId(reader.GetString(1)),
        reader.GetInt64(2),
        reader.IsDBNull(3) ? null : new WorkerId(reader.GetString(3)),
        reader.GetInt64(4),
        reader.IsDBNull(5) ? DateTimeOffset.UnixEpoch : reader.GetFieldValue<DateTimeOffset>(5).ToUniversalTime(),
        (RebalancePhase)reader.GetInt16(6));

    private static RebalanceOperationRecord ReadRebalanceRecord(NpgsqlDataReader reader) => new(
        reader.GetString(0),
        new PartitionId(reader.GetInt32(1)),
        reader.IsDBNull(2) ? null : new WorkerId(reader.GetString(2)),
        reader.IsDBNull(3) ? null : new WorkerId(reader.GetString(3)),
        reader.GetInt64(4),
        reader.GetInt64(5),
        (RebalancePhase)reader.GetInt16(6),
        reader.GetBoolean(7),
        reader.IsDBNull(8) ? null : reader.GetString(8),
        reader.GetFieldValue<DateTimeOffset>(9).ToUniversalTime(),
        reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime(),
        reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11).ToUniversalTime());

    private static PlacementReservation ReadReservation(NpgsqlDataReader reader) => new(
        reader.GetString(0),
        reader.GetString(1),
        new WorkerId(reader.GetString(2)),
        reader.GetInt64(3),
        reader.GetString(4),
        reader.GetInt64(5),
        reader.GetInt64(6),
        reader.GetInt64(7),
        reader.GetInt32(8),
        reader.GetInt32(9),
        reader.GetInt32(10),
        reader.GetInt32(11),
        new PolicyRevision(reader.GetInt64(12)),
        reader.GetFieldValue<DateTimeOffset>(13).ToUniversalTime(),
        reader.GetBoolean(14),
        reader.IsDBNull(15) ? null : reader.GetFieldValue<DateTimeOffset>(15).ToUniversalTime());

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask original database exception on broken connection.
        }
    }
}
