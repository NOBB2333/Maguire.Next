using System.Globalization;
using System.Text.Json;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="IClusterStateStore"/> using single-writer <c>BEGIN IMMEDIATE</c>
/// transactions, <see cref="WorkerStateMachine"/> and <see cref="RebalanceStateMachine"/> enforcement,
/// monotonic incarnation/epoch fencing, durable rebalance journals, and atomic capacity reservations
/// (TECHNICAL-SPEC.md §12.3–§12.6, R07, R15, W15, W16).
/// </summary>
public sealed class SqliteClusterStateStore : IClusterStateStore, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a standalone <see cref="SqliteClusterStateStore"/>.</summary>
    public SqliteClusterStateStore(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
        : this(new SqliteConnectionContext(options), ownsContext: true, timeProvider ?? TimeProvider.System)
    {
    }

    internal SqliteClusterStateStore(
        SqliteConnectionContext sharedContext,
        bool ownsContext,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(sharedContext);
        ArgumentNullException.ThrowIfNull(timeProvider);
        _context = sharedContext;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider;
    }

    /// <summary>Applies SQLite WAL V001–V007 schema migrations idempotently.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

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
    public ValueTask<WorkerNodeDescriptor> RegisterWorkerNodeAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var now = _timeProvider.GetUtcNow();
                var nowTicks = now.UtcTicks;

                var existing = await ReadWorkerRowAsync(conn, tx, reg.WorkerId, token).ConfigureAwait(false);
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

                var effectiveCapacity = descriptor.Capacity with
                {
                    TelemetryObservedAtUtc = descriptor.Capacity.TelemetryObservedAtUtc == DateTimeOffset.UnixEpoch
                        ? now
                        : descriptor.Capacity.TelemetryObservedAtUtc,
                };
                var capacityJson = JsonSerializer.Serialize(effectiveCapacity, JsonOptions);

                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        INSERT INTO cluster_worker (
                            worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                            capacity_json, labels_json, protocol_versions_json, state, last_seen_utc, telemetry_seq
                        ) VALUES (
                            @workerId, @inc, @zone, @poolId, @caps, @plugins,
                            @cap, @labels, @protos, @state, @now, @seq
                        )
                        ON CONFLICT (worker_id) DO UPDATE SET
                            incarnation = excluded.incarnation,
                            zone = excluded.zone,
                            pool_id = excluded.pool_id,
                            capabilities_json = excluded.capabilities_json,
                            plugin_versions_json = excluded.plugin_versions_json,
                            capacity_json = excluded.capacity_json,
                            labels_json = excluded.labels_json,
                            protocol_versions_json = excluded.protocol_versions_json,
                            state = excluded.state,
                            last_seen_utc = excluded.last_seen_utc,
                            telemetry_seq = excluded.telemetry_seq;
                        """;
                    cmd.Parameters.AddWithValue("@workerId", reg.WorkerId.Value);
                    cmd.Parameters.AddWithValue("@inc", reg.Incarnation);
                    cmd.Parameters.AddWithValue("@zone", string.IsNullOrWhiteSpace(reg.Zone) ? "default" : reg.Zone);
                    cmd.Parameters.AddWithValue("@poolId", descriptor.PoolId);
                    cmd.Parameters.AddWithValue("@caps", capsJson);
                    cmd.Parameters.AddWithValue("@plugins", pluginsJson);
                    cmd.Parameters.AddWithValue("@cap", capacityJson);
                    cmd.Parameters.AddWithValue("@labels", labelsJson);
                    cmd.Parameters.AddWithValue("@protos", protosJson);
                    cmd.Parameters.AddWithValue("@state", (int)reg.State);
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    cmd.Parameters.AddWithValue("@seq", reg.TelemetrySequence);
                    await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return (await ReadWorkerRowAsync(conn, tx, reg.WorkerId, token).ConfigureAwait(false))!;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<bool> HeartbeatAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var existing = await ReadWorkerRowAsync(conn, tx, workerId, token).ConfigureAwait(false);
                if (existing is null ||
                    existing.Registration.Incarnation != incarnation ||
                    telemetrySequence <= existing.Registration.TelemetrySequence ||
                    WorkerStateMachine.IsTerminal(existing.Registration.State))
                {
                    return false;
                }

                // Atomically preserve control-plane Draining when a routine Active heartbeat arrives (WP08-03).
                var effectiveState = existing.Registration.State == WorkerState.Draining && state == WorkerState.Active
                    ? WorkerState.Draining
                    : state;

                if (effectiveState != existing.Registration.State &&
                    !WorkerStateMachine.CanTransition(existing.Registration.State, effectiveState))
                {
                    return false;
                }

                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE cluster_worker
                    SET state = @state,
                        telemetry_seq = @seq,
                        last_seen_utc = @now
                    WHERE worker_id = @workerId
                      AND incarnation = @inc
                      AND telemetry_seq < @seq;
                    """;
                cmd.Parameters.AddWithValue("@state", (int)effectiveState);
                cmd.Parameters.AddWithValue("@seq", telemetrySequence);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                cmd.Parameters.AddWithValue("@inc", incarnation);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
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
        var result = await HeartbeatNodeWithStateAsync(workerId, incarnation, telemetrySequence, state, capacity, ct)
            .ConfigureAwait(false);
        return result.Accepted;
    }

    /// <inheritdoc />
    public ValueTask<WorkerHeartbeatResult> HeartbeatNodeWithStateAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var existing = await ReadWorkerRowAsync(conn, tx, workerId, token).ConfigureAwait(false);
                if (existing is null)
                {
                    return new WorkerHeartbeatResult(false, WorkerState.Expired);
                }

                if (existing.Registration.Incarnation != incarnation ||
                    telemetrySequence <= existing.Registration.TelemetrySequence ||
                    WorkerStateMachine.IsTerminal(existing.Registration.State))
                {
                    return new WorkerHeartbeatResult(false, existing.Registration.State);
                }

                // Atomically preserve control-plane Draining when a routine Active heartbeat arrives (WP08-03).
                var effectiveState = existing.Registration.State == WorkerState.Draining && state == WorkerState.Active
                    ? WorkerState.Draining
                    : state;

                if (effectiveState != existing.Registration.State &&
                    !WorkerStateMachine.CanTransition(existing.Registration.State, effectiveState))
                {
                    return new WorkerHeartbeatResult(false, existing.Registration.State);
                }

                var capJson = JsonSerializer.Serialize(capacity, JsonOptions);
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE cluster_worker
                    SET state = @state,
                        capacity_json = @cap,
                        telemetry_seq = @seq,
                        last_seen_utc = @now
                    WHERE worker_id = @workerId
                      AND incarnation = @inc
                      AND telemetry_seq < @seq;
                    """;
                cmd.Parameters.AddWithValue("@state", (int)effectiveState);
                cmd.Parameters.AddWithValue("@cap", capJson);
                cmd.Parameters.AddWithValue("@seq", telemetrySequence);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                cmd.Parameters.AddWithValue("@inc", incarnation);
                var updated = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
                return new WorkerHeartbeatResult(updated, updated ? effectiveState : existing.Registration.State);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<bool> RecordWorkerCheckpointAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var existing = await ReadWorkerRowAsync(conn, tx, workerId, token).ConfigureAwait(false);
                if (existing is null ||
                    existing.Registration.Incarnation != expectedIncarnation ||
                    WorkerStateMachine.IsTerminal(existing.Registration.State))
                {
                    return false;
                }

                var updatedLabels = new Dictionary<string, string>(existing.Labels, StringComparer.Ordinal)
                {
                    ["drain_checkpoint"] = checkpointJson,
                };
                var labelsJson = JsonSerializer.Serialize(updatedLabels, JsonOptions);

                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE cluster_worker
                    SET labels_json = @labels
                    WHERE worker_id = @workerId
                      AND incarnation = @inc;
                    """;
                cmd.Parameters.AddWithValue("@labels", labelsJson);
                cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                cmd.Parameters.AddWithValue("@inc", expectedIncarnation);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<WorkerNodeDescriptor?> TransitionWorkerStateAsync(
        WorkerId workerId,
        long expectedIncarnation,
        WorkerState targetState,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var existing = await ReadWorkerRowAsync(conn, tx, workerId, token).ConfigureAwait(false);
                if (existing is null || existing.Registration.Incarnation != expectedIncarnation)
                {
                    return (WorkerNodeDescriptor?)null;
                }

                if (existing.Registration.State == targetState)
                {
                    return existing;
                }

                _ = WorkerStateMachine.Transition(existing.Registration.State, targetState);

                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        UPDATE cluster_worker
                        SET state = @state
                        WHERE worker_id = @workerId
                          AND incarnation = @inc;
                        """;
                    cmd.Parameters.AddWithValue("@state", (int)targetState);
                    cmd.Parameters.AddWithValue("@workerId", workerId.Value);
                    cmd.Parameters.AddWithValue("@inc", expectedIncarnation);
                    await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return await ReadWorkerRowAsync(conn, tx, workerId, token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<int> ExpireStaleWorkersAsync(TimeSpan heartbeatTimeout, CancellationToken ct = default)
    {
        if (heartbeatTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(heartbeatTimeout), heartbeatTimeout, "HeartbeatTimeout must be positive.");
        }

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var cutoffTicks = checked(_timeProvider.GetUtcNow().UtcTicks - heartbeatTimeout.Ticks);
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE cluster_worker
                    SET state = @expired
                    WHERE state IN (0, 1, 2)
                      AND last_seen_utc <= @cutoff;
                    """;
                cmd.Parameters.AddWithValue("@expired", (int)WorkerState.Expired);
                cmd.Parameters.AddWithValue("@cutoff", cutoffTicks);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct);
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
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                   capacity_json, labels_json, protocol_versions_json, state, last_seen_utc, telemetry_seq
            FROM cluster_worker
            ORDER BY worker_id ASC;
            """;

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

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadWorkerRowAsync(conn, tx: null, workerId, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask<bool> SaveRoutingManifestAsync(RoutingManifest manifest, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.RouteVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.VirtualPartitionCount);

        var shardsJson = JsonSerializer.Serialize(manifest.Shards, JsonOptions);
        var bucketMapJson = JsonSerializer.Serialize(
            manifest.BucketToShardMap.ToDictionary(static kv => kv.Key.ToString(CultureInfo.InvariantCulture), static kv => kv.Value.Value, StringComparer.Ordinal),
            JsonOptions);
        var hotSplitJson = JsonSerializer.Serialize(manifest.HotSourceSplitMap, JsonOptions);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                long maxVersion;
                await using (var maxCmd = conn.CreateCommand())
                {
                    maxCmd.Transaction = tx;
                    maxCmd.CommandText = "SELECT COALESCE(MAX(route_version), 0) FROM cluster_routing_manifest;";
                    maxVersion = Convert.ToInt64(await maxCmd.ExecuteScalarAsync(token).ConfigureAwait(false), CultureInfo.InvariantCulture);
                }

                if (manifest.RouteVersion <= maxVersion)
                {
                    return false;
                }

                await using var insCmd = conn.CreateCommand();
                insCmd.Transaction = tx;
                insCmd.CommandText =
                    """
                    INSERT INTO cluster_routing_manifest (
                        route_version, virtual_partition_count, shards_json, bucket_to_shard_json, hot_source_split_json, created_at_utc
                    ) VALUES (
                        @ver, @vpCount, @shards, @buckets, @hot, @createdAt
                    );
                    """;
                insCmd.Parameters.AddWithValue("@ver", manifest.RouteVersion);
                insCmd.Parameters.AddWithValue("@vpCount", manifest.VirtualPartitionCount);
                insCmd.Parameters.AddWithValue("@shards", shardsJson);
                insCmd.Parameters.AddWithValue("@buckets", bucketMapJson);
                insCmd.Parameters.AddWithValue("@hot", hotSplitJson);
                insCmd.Parameters.AddWithValue("@createdAt", manifest.CreatedAtUtc.UtcTicks);
                await insCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return true;
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<RoutingManifest?> GetLatestRoutingManifestAsync(CancellationToken ct = default)
    {
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT route_version, virtual_partition_count, shards_json, bucket_to_shard_json, hot_source_split_json, created_at_utc
            FROM cluster_routing_manifest
            ORDER BY route_version DESC
            LIMIT 1;
            """;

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

        var createdAt = new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero);
        return new RoutingManifest(routeVersion, vpCount, shards, buckets, hotSplits, createdAt);
    }

    /// <inheritdoc />
    public ValueTask<PartitionLease> UpsertPartitionAsync(PartitionLease partition, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(partition);
        if (!partition.ShardId.IsValid)
        {
            throw new ArgumentException("ShardId must be initialized.", nameof(partition));
        }

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        INSERT INTO cluster_partition (
                            partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until_utc, phase, status, updated_at_utc
                        ) VALUES (
                            @partId, @routeVer, @shardId, @ownerId, @epoch, @leaseUntil, @phase, @status, @now
                        )
                        ON CONFLICT (partition_id) DO UPDATE SET
                            route_version = excluded.route_version,
                            shard_id = excluded.shard_id,
                            owner_id = excluded.owner_id,
                            owner_epoch = excluded.owner_epoch,
                            lease_until_utc = excluded.lease_until_utc,
                            phase = excluded.phase,
                            status = excluded.status,
                            updated_at_utc = excluded.updated_at_utc;
                        """;
                    cmd.Parameters.AddWithValue("@partId", partition.PartitionId.Value);
                    cmd.Parameters.AddWithValue("@routeVer", partition.RouteVersion);
                    cmd.Parameters.AddWithValue("@shardId", partition.ShardId.Value);
                    cmd.Parameters.AddWithValue("@ownerId", partition.OwnerId is { IsValid: true } oid ? oid.Value : DBNull.Value);
                    cmd.Parameters.AddWithValue("@epoch", partition.OwnerEpoch);
                    cmd.Parameters.AddWithValue("@leaseUntil", partition.LeaseUntilUtc.UtcTicks);
                    cmd.Parameters.AddWithValue("@phase", (int)partition.Phase);
                    cmd.Parameters.AddWithValue("@status", partition.Phase.ToString());
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return (await ReadPartitionRowAsync(conn, tx, partition.PartitionId, token).ConfigureAwait(false))!;
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<PartitionLease?> GetPartitionAsync(PartitionId partitionId, CancellationToken ct = default)
    {
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadPartitionRowAsync(conn, tx: null, partitionId, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask<PartitionLease?> TryAcquirePartitionAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var leaseUntilTicks = checked(nowTicks + leaseDuration.Ticks);

                var existing = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false);
                if (existing is null)
                {
                    await using var insCmd = conn.CreateCommand();
                    insCmd.Transaction = tx;
                    insCmd.CommandText =
                        """
                        INSERT INTO cluster_partition (
                            partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until_utc, phase, status, updated_at_utc
                        ) VALUES (
                            @partId, 1, 'shard-0', @ownerId, 1, @leaseUntil, 0, 'Active', @now
                        );
                        """;
                    insCmd.Parameters.AddWithValue("@partId", partitionId.Value);
                    insCmd.Parameters.AddWithValue("@ownerId", ownerId.Value);
                    insCmd.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                    insCmd.Parameters.AddWithValue("@now", nowTicks);
                    await insCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);

                    return await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false);
                }

                // Refuse to steal partitions in any active rebalance phase (WP08-04).
                if (existing.Phase is RebalancePhase.Draining or RebalancePhase.Checkpointed or
                    RebalancePhase.OwnerTransferred or RebalancePhase.Fenced or RebalancePhase.Recovering)
                {
                    return (PartitionLease?)null;
                }

                var isExpired = existing.OwnerId is null ||
                                existing.LeaseUntilUtc.UtcTicks <= nowTicks ||
                                existing.Phase == RebalancePhase.Expired;
                if (!isExpired)
                {
                    return (PartitionLease?)null;
                }

                // Atomically supersede any stale incomplete rebalance rows before re-acquiring (WP08-04).
                await SupersedeIncompleteRebalancesAsync(conn, tx, partitionId, nowTicks, token).ConfigureAwait(false);

                await using (var updCmd = conn.CreateCommand())
                {
                    updCmd.Transaction = tx;
                    updCmd.CommandText =
                        """
                        UPDATE cluster_partition
                        SET owner_id = @ownerId,
                            owner_epoch = owner_epoch + 1,
                            lease_until_utc = @leaseUntil,
                            phase = 0,
                            status = 'Active',
                            updated_at_utc = @now
                        WHERE partition_id = @partId;
                        """;
                    updCmd.Parameters.AddWithValue("@ownerId", ownerId.Value);
                    updCmd.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                    updCmd.Parameters.AddWithValue("@now", nowTicks);
                    updCmd.Parameters.AddWithValue("@partId", partitionId.Value);
                    await updCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<bool> RenewPartitionAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var newLeaseUntil = checked(nowTicks + leaseDuration.Ticks);

                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE cluster_partition
                    SET lease_until_utc = @newUntil,
                        updated_at_utc = @now
                    WHERE partition_id = @partId
                      AND owner_id = @ownerId
                      AND owner_epoch = @epoch
                      AND lease_until_utc IS NOT NULL
                      AND lease_until_utc > @now
                      AND phase NOT IN (4, 5);
                    """;
                cmd.Parameters.AddWithValue("@newUntil", newLeaseUntil);
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@partId", partitionId.Value);
                cmd.Parameters.AddWithValue("@ownerId", ownerId.Value);
                cmd.Parameters.AddWithValue("@epoch", ownerEpoch);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PartitionLease>> ListPartitionsAsync(CancellationToken ct = default)
    {
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText =
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until_utc, phase
            FROM cluster_partition
            ORDER BY partition_id ASC;
            """;

        var list = new List<PartitionLease>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadPartitionLease(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> BeginGracefulRebalanceAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");

                var existingOp = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false);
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

                    return existingOp;
                }

                if (part.OwnerId != expectedOldOwner || part.OwnerEpoch != expectedOldEpoch)
                {
                    throw new InvalidOperationException(
                        $"Partition '{partitionId}' ownership mismatch: expected ({expectedOldOwner}, epoch {expectedOldEpoch}), actual ({part.OwnerId}, epoch {part.OwnerEpoch}).");
                }

                if (part.LeaseUntilUtc.UtcTicks <= nowTicks)
                {
                    throw new InvalidOperationException(
                        $"Partition '{partitionId}' lease is expired; use forced takeover instead of graceful rebalance.");
                }

                var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Draining);
                await UpdatePartitionPhaseAsync(conn, tx, partitionId, nextPhase, nowTicks, token).ConfigureAwait(false);

                return await InsertRebalanceRowAsync(
                    conn,
                    tx,
                    operationId,
                    partitionId,
                    expectedOldOwner,
                    targetNewOwner,
                    expectedOldEpoch,
                    expectedOldEpoch,
                    nextPhase,
                    isForced: false,
                    checkpointJson: null,
                    nowTicks,
                    token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> CheckpointRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedEpoch,
        string checkpointJson,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        ArgumentNullException.ThrowIfNull(checkpointJson);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
                var op = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false)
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

                    return op;
                }

                if (part.LeaseUntilUtc.UtcTicks <= nowTicks)
                {
                    throw new InvalidOperationException($"Partition '{partitionId}' lease expired before checkpoint.");
                }

                if (part.OwnerEpoch != expectedEpoch || op.OldEpoch != expectedEpoch || part.OwnerId != op.OldOwnerId)
                {
                    throw new InvalidOperationException($"Stale epoch or owner mismatch for checkpointing partition '{partitionId}': expected {expectedEpoch}, actual {part.OwnerEpoch}.");
                }

                var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Checkpointed);
                _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Checkpointed);

                await UpdatePartitionPhaseAsync(conn, tx, partitionId, nextPhase, nowTicks, token).ConfigureAwait(false);

                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        UPDATE cluster_rebalance
                        SET phase = @phase,
                            checkpoint_json = @cp,
                            updated_at_utc = @now
                        WHERE operation_id = @opId;
                        """;
                    cmd.Parameters.AddWithValue("@phase", (int)nextPhase);
                    cmd.Parameters.AddWithValue("@cp", checkpointJson);
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    cmd.Parameters.AddWithValue("@opId", operationId);
                    await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return (await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false))!;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> TransferPartitionOwnerAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var leaseUntilTicks = checked(nowTicks + newLeaseDuration.Ticks);

                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
                var op = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false)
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

                    return op;
                }

                if (part.LeaseUntilUtc.UtcTicks <= nowTicks)
                {
                    throw new InvalidOperationException($"Partition '{partitionId}' lease expired before owner transfer.");
                }

                if (part.OwnerEpoch != expectedOldEpoch || op.OldEpoch != expectedOldEpoch || part.OwnerId != op.OldOwnerId)
                {
                    throw new InvalidOperationException($"Stale old epoch or owner mismatch for transfer on partition '{partitionId}': expected {expectedOldEpoch}, actual {part.OwnerEpoch}.");
                }

                var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.OwnerTransferred);
                _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.OwnerTransferred);
                var bumpedEpoch = expectedOldEpoch + 1;

                await using (var updPart = conn.CreateCommand())
                {
                    updPart.Transaction = tx;
                    updPart.CommandText =
                        """
                        UPDATE cluster_partition
                        SET owner_id = @newOwner,
                            owner_epoch = @newEpoch,
                            lease_until_utc = @leaseUntil,
                            phase = @phase,
                            status = @status,
                            updated_at_utc = @now
                        WHERE partition_id = @partId
                          AND owner_epoch = @oldEpoch;
                        """;
                    updPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                    updPart.Parameters.AddWithValue("@newEpoch", bumpedEpoch);
                    updPart.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                    updPart.Parameters.AddWithValue("@phase", (int)nextPhase);
                    updPart.Parameters.AddWithValue("@status", nextPhase.ToString());
                    updPart.Parameters.AddWithValue("@now", nowTicks);
                    updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                    updPart.Parameters.AddWithValue("@oldEpoch", expectedOldEpoch);
                    await updPart.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using (var updOp = conn.CreateCommand())
                {
                    updOp.Transaction = tx;
                    updOp.CommandText =
                        """
                        UPDATE cluster_rebalance
                        SET new_owner = @newOwner,
                            new_epoch = @newEpoch,
                            phase = @phase,
                            updated_at_utc = @now
                        WHERE operation_id = @opId;
                        """;
                    updOp.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                    updOp.Parameters.AddWithValue("@newEpoch", bumpedEpoch);
                    updOp.Parameters.AddWithValue("@phase", (int)nextPhase);
                    updOp.Parameters.AddWithValue("@now", nowTicks);
                    updOp.Parameters.AddWithValue("@opId", operationId);
                    await updOp.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return (await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false))!;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> CompleteRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedNewEpoch,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
                var op = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false)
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

                    return op;
                }

                if (part.LeaseUntilUtc.UtcTicks <= nowTicks)
                {
                    throw new InvalidOperationException($"Partition '{partitionId}' lease expired before rebalance completion.");
                }

                if (part.OwnerEpoch != expectedNewEpoch || op.NewEpoch != expectedNewEpoch || part.OwnerId != op.NewOwnerId)
                {
                    throw new InvalidOperationException($"Stale epoch or owner mismatch completing rebalance on partition '{partitionId}': expected {expectedNewEpoch}, actual {part.OwnerEpoch}.");
                }

                var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Active);
                _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Active);

                await UpdatePartitionPhaseAsync(conn, tx, partitionId, nextPhase, nowTicks, token).ConfigureAwait(false);

                await using (var updOp = conn.CreateCommand())
                {
                    updOp.Transaction = tx;
                    updOp.CommandText =
                        """
                        UPDATE cluster_rebalance
                        SET phase = @phase,
                            updated_at_utc = @now,
                            completed_at_utc = @now
                        WHERE operation_id = @opId;
                        """;
                    updOp.Parameters.AddWithValue("@phase", (int)nextPhase);
                    updOp.Parameters.AddWithValue("@now", nowTicks);
                    updOp.Parameters.AddWithValue("@opId", operationId);
                    await updOp.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return (await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false))!;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> FenceExpiredPartitionAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");

                var existingOp = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false);
                if (existingOp is not null)
                {
                    if (existingOp.PartitionId != partitionId ||
                        existingOp.NewOwnerId != targetNewOwner ||
                        existingOp.Phase is not (RebalancePhase.Fenced or RebalancePhase.Recovering or RebalancePhase.Active))
                    {
                        throw new InvalidOperationException(
                            $"Rebalance operation '{operationId}' already exists in incompatible phase '{existingOp.Phase}' or with mismatched target.");
                    }

                    return existingOp;
                }

                var isExpired = part.OwnerId is null || part.LeaseUntilUtc.UtcTicks <= nowTicks;
                if (!isExpired && part.Phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
                {
                    throw new InvalidOperationException(
                        $"Cannot force-fence partition '{partitionId}' while lease is still active (owner={part.OwnerId}, epoch={part.OwnerEpoch}, phase={part.Phase}).");
                }

                await SupersedeIncompleteRebalancesAsync(conn, tx, partitionId, nowTicks, token).ConfigureAwait(false);

                var phase = part.Phase;
                if (phase != RebalancePhase.Expired && phase != RebalancePhase.Fenced)
                {
                    phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Expired);
                }

                if (phase == RebalancePhase.Expired)
                {
                    phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Fenced);
                }

                var oldEpoch = part.OwnerEpoch;
                var newEpoch = oldEpoch + 1;

                await using (var updPart = conn.CreateCommand())
                {
                    updPart.Transaction = tx;
                    updPart.CommandText =
                        """
                        UPDATE cluster_partition
                        SET owner_id = NULL,
                            owner_epoch = @newEpoch,
                            lease_until_utc = NULL,
                            phase = @phase,
                            status = @status,
                            updated_at_utc = @now
                        WHERE partition_id = @partId;
                        """;
                    updPart.Parameters.AddWithValue("@newEpoch", newEpoch);
                    updPart.Parameters.AddWithValue("@phase", (int)RebalancePhase.Fenced);
                    updPart.Parameters.AddWithValue("@status", RebalancePhase.Fenced.ToString());
                    updPart.Parameters.AddWithValue("@now", nowTicks);
                    updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                    await updPart.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return await InsertRebalanceRowAsync(
                    conn,
                    tx,
                    operationId,
                    partitionId,
                    part.OwnerId,
                    targetNewOwner,
                    oldEpoch,
                    newEpoch,
                    RebalancePhase.Fenced,
                    isForced: true,
                    checkpointJson: null,
                    nowTicks,
                    token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> BeginRecoveryPhaseAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var leaseUntilTicks = checked(nowTicks + newLeaseDuration.Ticks);

                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
                var op = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false)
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
                    return op;
                }

                if (part.OwnerEpoch != op.NewEpoch)
                {
                    throw new InvalidOperationException($"Stale epoch entering recovery for partition '{partitionId}': expected {op.NewEpoch}, actual {part.OwnerEpoch}.");
                }

                var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Recovering);
                _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Recovering);

                await using (var updPart = conn.CreateCommand())
                {
                    updPart.Transaction = tx;
                    updPart.CommandText =
                        """
                        UPDATE cluster_partition
                        SET owner_id = @newOwner,
                            lease_until_utc = @leaseUntil,
                            phase = @phase,
                            status = @status,
                            updated_at_utc = @now
                        WHERE partition_id = @partId;
                        """;
                    updPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                    updPart.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                    updPart.Parameters.AddWithValue("@phase", (int)nextPhase);
                    updPart.Parameters.AddWithValue("@status", nextPhase.ToString());
                    updPart.Parameters.AddWithValue("@now", nowTicks);
                    updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                    await updPart.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using (var updOp = conn.CreateCommand())
                {
                    updOp.Transaction = tx;
                    updOp.CommandText =
                        """
                        UPDATE cluster_rebalance
                        SET new_owner = @newOwner,
                            phase = @phase,
                            updated_at_utc = @now
                        WHERE operation_id = @opId;
                        """;
                    updOp.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                    updOp.Parameters.AddWithValue("@phase", (int)nextPhase);
                    updOp.Parameters.AddWithValue("@now", nowTicks);
                    updOp.Parameters.AddWithValue("@opId", operationId);
                    await updOp.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return (await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false))!;
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> ForceFenceExpiredPartitionAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var leaseUntilTicks = checked(nowTicks + newLeaseDuration.Ticks);

                var part = await ReadPartitionRowAsync(conn, tx, partitionId, token).ConfigureAwait(false)
                    ?? throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");

                var existingOp = await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false);
                if (existingOp is not null)
                {
                    if (existingOp.PartitionId != partitionId ||
                        (existingOp.NewOwnerId is { IsValid: true } existingNew && existingNew != newOwnerId))
                    {
                        throw new InvalidOperationException($"Rebalance operation '{operationId}' already exists with mismatched target.");
                    }

                    if (existingOp.Phase is RebalancePhase.Recovering or RebalancePhase.Active)
                    {
                        return existingOp;
                    }

                    if (existingOp.Phase == RebalancePhase.Fenced)
                    {
                        if (part.OwnerEpoch != existingOp.NewEpoch)
                        {
                            throw new InvalidOperationException($"Stale epoch resuming fenced operation '{operationId}'.");
                        }

                        _ = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Recovering);
                        await using (var recPart = conn.CreateCommand())
                        {
                            recPart.Transaction = tx;
                            recPart.CommandText =
                                """
                                UPDATE cluster_partition
                                SET owner_id = @newOwner,
                                    lease_until_utc = @leaseUntil,
                                    phase = @phase,
                                    status = @status,
                                    updated_at_utc = @now
                                WHERE partition_id = @partId;
                                """;
                            recPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                            recPart.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                            recPart.Parameters.AddWithValue("@phase", (int)RebalancePhase.Recovering);
                            recPart.Parameters.AddWithValue("@status", RebalancePhase.Recovering.ToString());
                            recPart.Parameters.AddWithValue("@now", nowTicks);
                            recPart.Parameters.AddWithValue("@partId", partitionId.Value);
                            await recPart.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                        }

                        await using (var recOp = conn.CreateCommand())
                        {
                            recOp.Transaction = tx;
                            recOp.CommandText =
                                """
                                UPDATE cluster_rebalance
                                SET new_owner = @newOwner,
                                    phase = @phase,
                                    updated_at_utc = @now
                                WHERE operation_id = @opId;
                                """;
                            recOp.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                            recOp.Parameters.AddWithValue("@phase", (int)RebalancePhase.Recovering);
                            recOp.Parameters.AddWithValue("@now", nowTicks);
                            recOp.Parameters.AddWithValue("@opId", operationId);
                            await recOp.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                        }

                        return (await ReadRebalanceByIdAsync(conn, tx, operationId, token).ConfigureAwait(false))!;
                    }

                    throw new InvalidOperationException(
                        $"Rebalance operation '{operationId}' already exists in phase '{existingOp.Phase}' and cannot be reused for forced fencing.");
                }

                var isExpired = part.OwnerId is null || part.LeaseUntilUtc.UtcTicks <= nowTicks;
                if (!isExpired && part.Phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
                {
                    throw new InvalidOperationException(
                        $"Cannot force-fence partition '{partitionId}' while lease is still active (owner={part.OwnerId}, epoch={part.OwnerEpoch}, phase={part.Phase}).");
                }

                await SupersedeIncompleteRebalancesAsync(conn, tx, partitionId, nowTicks, token).ConfigureAwait(false);

                var phase = part.Phase;
                if (phase != RebalancePhase.Expired && phase != RebalancePhase.Fenced)
                {
                    phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Expired);
                }

                if (phase == RebalancePhase.Expired)
                {
                    phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Fenced);
                }

                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Recovering);

                var oldEpoch = part.OwnerEpoch;
                var newEpoch = oldEpoch + 1;

                await using (var updPart = conn.CreateCommand())
                {
                    updPart.Transaction = tx;
                    updPart.CommandText =
                        """
                        UPDATE cluster_partition
                        SET owner_id = @newOwner,
                            owner_epoch = @newEpoch,
                            lease_until_utc = @leaseUntil,
                            phase = @phase,
                            status = @status,
                            updated_at_utc = @now
                        WHERE partition_id = @partId;
                        """;
                    updPart.Parameters.AddWithValue("@newOwner", newOwnerId.Value);
                    updPart.Parameters.AddWithValue("@newEpoch", newEpoch);
                    updPart.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                    updPart.Parameters.AddWithValue("@phase", (int)phase);
                    updPart.Parameters.AddWithValue("@status", phase.ToString());
                    updPart.Parameters.AddWithValue("@now", nowTicks);
                    updPart.Parameters.AddWithValue("@partId", partitionId.Value);
                    await updPart.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return await InsertRebalanceRowAsync(
                    conn,
                    tx,
                    operationId,
                    partitionId,
                    part.OwnerId,
                    newOwnerId,
                    oldEpoch,
                    newEpoch,
                    phase,
                    isForced: true,
                    checkpointJson: null,
                    nowTicks,
                    token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord?> GetRebalanceOperationAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadRebalanceByIdAsync(conn, tx: null, operationId, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RebalanceOperationRecord>> ListRebalanceOperationsAsync(
        PartitionId? partitionId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using var conn = await _context.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = partitionId.HasValue
            ? """
              SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                     phase, is_forced, checkpoint_json, created_at_utc, updated_at_utc, completed_at_utc
              FROM cluster_rebalance
              WHERE partition_id = @partId
              ORDER BY updated_at_utc DESC, operation_id DESC
              LIMIT @limit;
              """
            : """
              SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                     phase, is_forced, checkpoint_json, created_at_utc, updated_at_utc, completed_at_utc
              FROM cluster_rebalance
              ORDER BY updated_at_utc DESC, operation_id DESC
              LIMIT @limit;
              """;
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
    public ValueTask<PlacementReservation?> TryReserveCapacityAsync(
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

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var now = _timeProvider.GetUtcNow();
                var nowTicks = now.UtcTicks;

                var existing = await ReadReservationByRequestIdAsync(conn, tx, request.RequestId, token).ConfigureAwait(false);
                if (existing is not null)
                {
                    if (existing.Bound || existing.ExpiresAtUtc > now)
                    {
                        return (PlacementReservation?)existing;
                    }

                    await using var delExpired = conn.CreateCommand();
                    delExpired.Transaction = tx;
                    delExpired.CommandText = "DELETE FROM cluster_placement_reservation WHERE reservation_id = @id;";
                    delExpired.Parameters.AddWithValue("@id", existing.ReservationId);
                    await delExpired.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                var worker = await ReadWorkerRowAsync(conn, tx, workerId, token).ConfigureAwait(false);
                if (worker is null ||
                    worker.Registration.Incarnation != workerIncarnation ||
                    worker.Registration.State != WorkerState.Active)
                {
                    return (PlacementReservation?)null;
                }

                if ((now - worker.Registration.LastSeenUtc) > staleTelemetryThreshold ||
                    (now - worker.Capacity.TelemetryObservedAtUtc) > staleTelemetryThreshold)
                {
                    return (PlacementReservation?)null;
                }

                // Prune expired unbound reservations for this worker so table size stays bounded (WP08-06).
                await using (var pruneCmd = conn.CreateCommand())
                {
                    pruneCmd.Transaction = tx;
                    pruneCmd.CommandText =
                        """
                        DELETE FROM cluster_placement_reservation
                        WHERE worker_id = @workerId
                          AND bound = 0
                          AND expires_at_utc <= @now;
                        """;
                    pruneCmd.Parameters.AddWithValue("@workerId", workerId.Value);
                    pruneCmd.Parameters.AddWithValue("@now", nowTicks);
                    await pruneCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                long usedMem = 0;
                long usedDisk = 0;
                long usedBw = 0;
                int usedCpu = 0;
                int usedHttp = 0;
                int usedAsset = 0;
                int usedBrowser = 0;

                await using (var sumCmd = conn.CreateCommand())
                {
                    sumCmd.Transaction = tx;
                    sumCmd.CommandText =
                        """
                        SELECT COALESCE(SUM(reserved_memory_bytes), 0),
                               COALESCE(SUM(reserved_disk_bytes), 0),
                               COALESCE(SUM(reserved_bandwidth_bps), 0),
                               COALESCE(SUM(reserved_cpu_slots), 0),
                               COALESCE(SUM(reserved_http_slots), 0),
                               COALESCE(SUM(reserved_asset_slots), 0),
                               COALESCE(SUM(reserved_browser_slots), 0)
                        FROM cluster_placement_reservation
                        WHERE worker_id = @workerId
                          AND worker_incarnation = @inc
                          AND (bound = 1 OR expires_at_utc > @now);
                        """;
                    sumCmd.Parameters.AddWithValue("@workerId", workerId.Value);
                    sumCmd.Parameters.AddWithValue("@inc", workerIncarnation);
                    sumCmd.Parameters.AddWithValue("@now", nowTicks);

                    await using var reader = await sumCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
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
                    return (PlacementReservation?)null;
                }

                var reservationId = $"res-{Guid.NewGuid():N}";
                var expiresTicks = checked(nowTicks + request.ReservationTtl.Ticks);

                await using (var insCmd = conn.CreateCommand())
                {
                    insCmd.Transaction = tx;
                    insCmd.CommandText =
                        """
                        INSERT INTO cluster_placement_reservation (
                            reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                            reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                            reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                            policy_revision, expires_at_utc, bound, bound_at_utc, created_at_utc
                        ) VALUES (
                            @resId, @reqId, @workerId, @inc, @poolId,
                            @mem, @disk, @bw,
                            @cpu, @http, @asset, @browser,
                            @rev, @exp, 0, NULL, @now
                        );
                        """;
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
                    insCmd.Parameters.AddWithValue("@exp", expiresTicks);
                    insCmd.Parameters.AddWithValue("@now", nowTicks);
                    await insCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return await ReadReservationByIdAsync(conn, tx, reservationId, token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<PlacementReservation?> BindReservationAsync(string reservationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                var existing = await ReadReservationByIdAsync(conn, tx, reservationId, token).ConfigureAwait(false);
                if (existing is null)
                {
                    return (PlacementReservation?)null;
                }

                if (existing.Bound)
                {
                    return existing;
                }

                if (existing.ExpiresAtUtc.UtcTicks <= nowTicks)
                {
                    return (PlacementReservation?)null;
                }

                // Verify worker is still alive, Active, and on the exact reserved incarnation before binding (WP08-06).
                var worker = await ReadWorkerRowAsync(conn, tx, existing.WorkerId, token).ConfigureAwait(false);
                if (worker is null ||
                    worker.Registration.Incarnation != existing.WorkerIncarnation ||
                    worker.Registration.State != WorkerState.Active)
                {
                    return (PlacementReservation?)null;
                }

                await using (var cmd = conn.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        UPDATE cluster_placement_reservation
                        SET bound = 1,
                            bound_at_utc = COALESCE(bound_at_utc, @now)
                        WHERE reservation_id = @resId
                          AND (bound = 1 OR expires_at_utc > @now);
                        """;
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    cmd.Parameters.AddWithValue("@resId", reservationId);
                    var updated = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                    if (updated == 0)
                    {
                        return (PlacementReservation?)null;
                    }
                }

                return await ReadReservationByIdAsync(conn, tx, reservationId, token).ConfigureAwait(false);
            },
            ct);
    }

    /// <inheritdoc />
    public ValueTask<bool> ReleaseReservationAsync(string reservationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);

        return _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM cluster_placement_reservation WHERE reservation_id = @resId;";
                cmd.Parameters.AddWithValue("@resId", reservationId);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }

    private static async ValueTask<WorkerNodeDescriptor?> ReadWorkerRowAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        WorkerId workerId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT worker_id, incarnation, zone, pool_id, capabilities_json, plugin_versions_json,
                   capacity_json, labels_json, protocol_versions_json, state, last_seen_utc, telemetry_seq
            FROM cluster_worker
            WHERE worker_id = @workerId;
            """;
        cmd.Parameters.AddWithValue("@workerId", workerId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadWorkerDescriptor(reader) : null;
    }

    private static async ValueTask<PartitionLease?> ReadPartitionRowAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        PartitionId partitionId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT partition_id, shard_id, route_version, owner_id, owner_epoch, lease_until_utc, phase
            FROM cluster_partition
            WHERE partition_id = @partId;
            """;
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPartitionLease(reader) : null;
    }

    private static async ValueTask UpdatePartitionPhaseAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PartitionId partitionId,
        RebalancePhase phase,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            UPDATE cluster_partition
            SET phase = @phase,
                status = @status,
                updated_at_utc = @now
            WHERE partition_id = @partId;
            """;
        cmd.Parameters.AddWithValue("@phase", (int)phase);
        cmd.Parameters.AddWithValue("@status", phase.ToString());
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask SupersedeIncompleteRebalancesAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        PartitionId partitionId,
        long nowTicks,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            UPDATE cluster_rebalance
            SET phase = @expired,
                updated_at_utc = @now,
                completed_at_utc = @now
            WHERE partition_id = @partId
              AND completed_at_utc IS NULL;
            """;
        cmd.Parameters.AddWithValue("@expired", (int)RebalancePhase.Expired);
        cmd.Parameters.AddWithValue("@now", nowTicks);
        cmd.Parameters.AddWithValue("@partId", partitionId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<RebalanceOperationRecord> InsertRebalanceRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string operationId,
        PartitionId partitionId,
        WorkerId? oldOwner,
        WorkerId? newOwner,
        long oldEpoch,
        long newEpoch,
        RebalancePhase phase,
        bool isForced,
        string? checkpointJson,
        long nowTicks,
        CancellationToken ct)
    {
        await using (var cmd = conn.CreateCommand())
        {
            cmd.Transaction = tx;
            cmd.CommandText =
                """
                INSERT INTO cluster_rebalance (
                    operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                    phase, is_forced, checkpoint_json, created_at_utc, updated_at_utc, completed_at_utc
                ) VALUES (
                    @opId, @partId, @oldOwner, @newOwner, @oldEpoch, @newEpoch,
                    @phase, @isForced, @cp, @now, @now, NULL
                );
                """;
            cmd.Parameters.AddWithValue("@opId", operationId);
            cmd.Parameters.AddWithValue("@partId", partitionId.Value);
            cmd.Parameters.AddWithValue("@oldOwner", oldOwner is { IsValid: true } oo ? oo.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@newOwner", newOwner is { IsValid: true } no ? no.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@oldEpoch", oldEpoch);
            cmd.Parameters.AddWithValue("@newEpoch", newEpoch);
            cmd.Parameters.AddWithValue("@phase", (int)phase);
            cmd.Parameters.AddWithValue("@isForced", isForced ? 1 : 0);
            cmd.Parameters.AddWithValue("@cp", checkpointJson is not null ? checkpointJson : DBNull.Value);
            cmd.Parameters.AddWithValue("@now", nowTicks);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        return (await ReadRebalanceByIdAsync(conn, tx, operationId, ct).ConfigureAwait(false))!;
    }

    private static async ValueTask<RebalanceOperationRecord?> ReadRebalanceByIdAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        string operationId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch,
                   phase, is_forced, checkpoint_json, created_at_utc, updated_at_utc, completed_at_utc
            FROM cluster_rebalance
            WHERE operation_id = @opId;
            """;
        cmd.Parameters.AddWithValue("@opId", operationId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadRebalanceRecord(reader) : null;
    }

    private static async ValueTask<PlacementReservation?> ReadReservationByRequestIdAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string requestId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                   reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                   reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                   policy_revision, expires_at_utc, bound, bound_at_utc
            FROM cluster_placement_reservation
            WHERE request_id = @reqId;
            """;
        cmd.Parameters.AddWithValue("@reqId", requestId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadReservation(reader) : null;
    }

    private static async ValueTask<PlacementReservation?> ReadReservationByIdAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string reservationId,
        CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText =
            """
            SELECT reservation_id, request_id, worker_id, worker_incarnation, pool_id,
                   reserved_memory_bytes, reserved_disk_bytes, reserved_bandwidth_bps,
                   reserved_cpu_slots, reserved_http_slots, reserved_asset_slots, reserved_browser_slots,
                   policy_revision, expires_at_utc, bound, bound_at_utc
            FROM cluster_placement_reservation
            WHERE reservation_id = @resId;
            """;
        cmd.Parameters.AddWithValue("@resId", reservationId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadReservation(reader) : null;
    }

    private static WorkerNodeDescriptor ReadWorkerDescriptor(SqliteDataReader reader)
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
        var state = (WorkerState)reader.GetInt32(9);
        var lastSeen = new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero);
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

    private static PartitionLease ReadPartitionLease(SqliteDataReader reader) => new(
        new PartitionId(reader.GetInt32(0)),
        new ShardId(reader.GetString(1)),
        reader.GetInt64(2),
        reader.IsDBNull(3) ? null : new WorkerId(reader.GetString(3)),
        reader.GetInt64(4),
        reader.IsDBNull(5) ? DateTimeOffset.UnixEpoch : new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
        (RebalancePhase)reader.GetInt32(6));

    private static RebalanceOperationRecord ReadRebalanceRecord(SqliteDataReader reader) => new(
        reader.GetString(0),
        new PartitionId(reader.GetInt32(1)),
        reader.IsDBNull(2) ? null : new WorkerId(reader.GetString(2)),
        reader.IsDBNull(3) ? null : new WorkerId(reader.GetString(3)),
        reader.GetInt64(4),
        reader.GetInt64(5),
        (RebalancePhase)reader.GetInt32(6),
        reader.GetInt32(7) != 0,
        reader.IsDBNull(8) ? null : reader.GetString(8),
        new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
        new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero),
        reader.IsDBNull(11) ? null : new DateTimeOffset(reader.GetInt64(11), TimeSpan.Zero));

    private static PlacementReservation ReadReservation(SqliteDataReader reader) => new(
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
        new DateTimeOffset(reader.GetInt64(13), TimeSpan.Zero),
        reader.GetInt32(14) != 0,
        reader.IsDBNull(15) ? null : new DateTimeOffset(reader.GetInt64(15), TimeSpan.Zero));
}
