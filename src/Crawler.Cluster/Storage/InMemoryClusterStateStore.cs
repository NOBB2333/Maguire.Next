using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Cluster.Storage;

/// <summary>
/// Thread-safe in-memory reference implementation of <see cref="IClusterStateStore"/> enforcing exact
/// <see cref="WorkerStateMachine"/>, <see cref="RebalanceStateMachine"/>, monotonic incarnation/epoch,
/// monotonic routing manifest CAS, and atomic capacity reservation headroom invariants.
/// </summary>
public sealed class InMemoryClusterStateStore : IClusterStateStore
{
    private readonly Lock _gate = new();
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<string, WorkerNodeDescriptor> _workers = new(StringComparer.Ordinal);
    private readonly Dictionary<int, PartitionLease> _partitions = [];
    private readonly SortedDictionary<long, RoutingManifest> _manifests = [];
    private readonly Dictionary<string, RebalanceOperationRecord> _rebalances = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PlacementReservation> _reservations = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _requestToReservationId = new(StringComparer.Ordinal);

    /// <summary>Initializes a new <see cref="InMemoryClusterStateStore"/>.</summary>
    public InMemoryClusterStateStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerRegistration> RegisterWorkerAsync(
        WorkerRegistration registration,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(registration);
        var desc = new WorkerNodeDescriptor(
            registration,
            PoolId: "default",
            Capacity: WorkerCapacitySnapshot.Empty with { TelemetryObservedAtUtc = registration.LastSeenUtc },
            Labels: new Dictionary<string, string>(StringComparer.Ordinal),
            ProtocolVersions: ["v1"]);
        var stored = await RegisterWorkerNodeAsync(desc, ct).ConfigureAwait(false);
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

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            var reg = descriptor.Registration;
            if (_workers.TryGetValue(reg.WorkerId.Value, out var existing))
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

            var cap = descriptor.Capacity with
            {
                TelemetryObservedAtUtc = descriptor.Capacity.TelemetryObservedAtUtc == DateTimeOffset.UnixEpoch
                    ? now
                    : descriptor.Capacity.TelemetryObservedAtUtc,
            };
            var storedReg = reg with
            {
                LastSeenUtc = reg.LastSeenUtc == DateTimeOffset.UnixEpoch ? now : reg.LastSeenUtc,
            };
            var stored = descriptor with
            {
                Registration = storedReg,
                Capacity = cap,
            };

            _workers[reg.WorkerId.Value] = stored;
            return ValueTask.FromResult(stored);
        }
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

        lock (_gate)
        {
            if (!_workers.TryGetValue(workerId.Value, out var existing) ||
                existing.Registration.Incarnation != incarnation ||
                telemetrySequence <= existing.Registration.TelemetrySequence ||
                WorkerStateMachine.IsTerminal(existing.Registration.State))
            {
                return ValueTask.FromResult(false);
            }

            // Atomically preserve control-plane Draining when a routine Active heartbeat arrives (WP08-03).
            var effectiveState = existing.Registration.State == WorkerState.Draining && state == WorkerState.Active
                ? WorkerState.Draining
                : state;

            if (effectiveState != existing.Registration.State &&
                !WorkerStateMachine.CanTransition(existing.Registration.State, effectiveState))
            {
                return ValueTask.FromResult(false);
            }

            var now = _timeProvider.GetUtcNow();
            _workers[workerId.Value] = existing with
            {
                Registration = existing.Registration with
                {
                    State = effectiveState,
                    TelemetrySequence = telemetrySequence,
                    LastSeenUtc = now,
                },
            };
            return ValueTask.FromResult(true);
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

        lock (_gate)
        {
            if (!_workers.TryGetValue(workerId.Value, out var existing))
            {
                return ValueTask.FromResult(new WorkerHeartbeatResult(false, WorkerState.Expired));
            }

            if (existing.Registration.Incarnation != incarnation ||
                telemetrySequence <= existing.Registration.TelemetrySequence ||
                WorkerStateMachine.IsTerminal(existing.Registration.State))
            {
                return ValueTask.FromResult(new WorkerHeartbeatResult(false, existing.Registration.State));
            }

            // Atomically preserve control-plane Draining when a routine Active heartbeat arrives (WP08-03).
            var effectiveState = existing.Registration.State == WorkerState.Draining && state == WorkerState.Active
                ? WorkerState.Draining
                : state;

            if (effectiveState != existing.Registration.State &&
                !WorkerStateMachine.CanTransition(existing.Registration.State, effectiveState))
            {
                return ValueTask.FromResult(new WorkerHeartbeatResult(false, existing.Registration.State));
            }

            var now = _timeProvider.GetUtcNow();
            _workers[workerId.Value] = existing with
            {
                Registration = existing.Registration with
                {
                    State = effectiveState,
                    TelemetrySequence = telemetrySequence,
                    LastSeenUtc = now,
                },
                Capacity = capacity,
            };
            return ValueTask.FromResult(new WorkerHeartbeatResult(true, effectiveState));
        }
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

        lock (_gate)
        {
            if (!_workers.TryGetValue(workerId.Value, out var existing) ||
                existing.Registration.Incarnation != expectedIncarnation ||
                WorkerStateMachine.IsTerminal(existing.Registration.State))
            {
                return ValueTask.FromResult(false);
            }

            var updatedLabels = new Dictionary<string, string>(existing.Labels, StringComparer.Ordinal)
            {
                ["drain_checkpoint"] = checkpointJson,
            };
            _workers[workerId.Value] = existing with { Labels = updatedLabels };
            return ValueTask.FromResult(true);
        }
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

        lock (_gate)
        {
            if (!_workers.TryGetValue(workerId.Value, out var existing) ||
                existing.Registration.Incarnation != expectedIncarnation)
            {
                return ValueTask.FromResult<WorkerNodeDescriptor?>(null);
            }

            if (existing.Registration.State == targetState)
            {
                return ValueTask.FromResult<WorkerNodeDescriptor?>(existing);
            }

            _ = WorkerStateMachine.Transition(existing.Registration.State, targetState);
            var updated = existing with
            {
                Registration = existing.Registration with { State = targetState },
            };
            _workers[workerId.Value] = updated;
            return ValueTask.FromResult<WorkerNodeDescriptor?>(updated);
        }
    }

    /// <inheritdoc />
    public ValueTask<int> ExpireStaleWorkersAsync(TimeSpan heartbeatTimeout, CancellationToken ct = default)
    {
        if (heartbeatTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(heartbeatTimeout), heartbeatTimeout, "HeartbeatTimeout must be positive.");
        }

        lock (_gate)
        {
            var cutoff = _timeProvider.GetUtcNow() - heartbeatTimeout;
            var expired = 0;
            foreach (var key in _workers.Keys.ToArray())
            {
                var w = _workers[key];
                if (!WorkerStateMachine.IsTerminal(w.Registration.State) && w.Registration.LastSeenUtc <= cutoff)
                {
                    var nextState = WorkerStateMachine.Transition(w.Registration.State, WorkerState.Expired);
                    _workers[key] = w with { Registration = w.Registration with { State = nextState } };
                    expired++;
                }
            }

            return ValueTask.FromResult(expired);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<WorkerRegistration>> ListWorkersAsync(CancellationToken ct = default)
    {
        lock (_gate)
        {
            var list = _workers.Values
                .OrderBy(static w => w.Registration.WorkerId.Value, StringComparer.Ordinal)
                .Select(static w => w.Registration)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<WorkerRegistration>>(list);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<WorkerNodeDescriptor>> ListWorkerNodesAsync(CancellationToken ct = default)
    {
        lock (_gate)
        {
            var list = _workers.Values
                .OrderBy(static w => w.Registration.WorkerId.Value, StringComparer.Ordinal)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<WorkerNodeDescriptor>>(list);
        }
    }

    /// <inheritdoc />
    public ValueTask<WorkerNodeDescriptor?> GetWorkerNodeAsync(WorkerId workerId, CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        lock (_gate)
        {
            _workers.TryGetValue(workerId.Value, out var desc);
            return ValueTask.FromResult(desc);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> SaveRoutingManifestAsync(RoutingManifest manifest, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.RouteVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.VirtualPartitionCount);

        lock (_gate)
        {
            var max = _manifests.Count == 0 ? 0L : _manifests.Keys.Max();
            if (manifest.RouteVersion <= max)
            {
                return ValueTask.FromResult(false);
            }

            _manifests[manifest.RouteVersion] = manifest;
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<RoutingManifest?> GetLatestRoutingManifestAsync(CancellationToken ct = default)
    {
        lock (_gate)
        {
            if (_manifests.Count == 0)
            {
                return ValueTask.FromResult<RoutingManifest?>(null);
            }

            var maxKey = _manifests.Keys.Max();
            return ValueTask.FromResult<RoutingManifest?>(_manifests[maxKey]);
        }
    }

    /// <inheritdoc />
    public ValueTask<PartitionLease> UpsertPartitionAsync(PartitionLease partition, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(partition);
        lock (_gate)
        {
            _partitions[partition.PartitionId.Value] = partition;
            return ValueTask.FromResult(partition);
        }
    }

    /// <inheritdoc />
    public ValueTask<PartitionLease?> GetPartitionAsync(PartitionId partitionId, CancellationToken ct = default)
    {
        lock (_gate)
        {
            _partitions.TryGetValue(partitionId.Value, out var lease);
            return ValueTask.FromResult(lease);
        }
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

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (!_partitions.TryGetValue(partitionId.Value, out var existing))
            {
                var created = new PartitionLease(
                    partitionId,
                    new ShardId("shard-0"),
                    RouteVersion: 1,
                    ownerId,
                    OwnerEpoch: 1,
                    now + leaseDuration,
                    RebalancePhase.Active);
                _partitions[partitionId.Value] = created;
                return ValueTask.FromResult<PartitionLease?>(created);
            }

            // Never steal a partition currently undergoing a durable rebalance (WP08-04).
            if (existing.Phase is RebalancePhase.Draining or RebalancePhase.Checkpointed or
                RebalancePhase.OwnerTransferred or RebalancePhase.Fenced or RebalancePhase.Recovering)
            {
                return ValueTask.FromResult<PartitionLease?>(null);
            }

            var isExpired = existing.OwnerId is null || existing.LeaseUntilUtc <= now || existing.Phase == RebalancePhase.Expired;
            if (!isExpired)
            {
                return ValueTask.FromResult<PartitionLease?>(null);
            }

            // Atomically supersede any stale incomplete rebalance row before re-acquiring (WP08-04).
            SupersedeIncompleteRebalancesLocked(partitionId, now);

            var acquired = existing with
            {
                OwnerId = ownerId,
                OwnerEpoch = existing.OwnerEpoch + 1,
                LeaseUntilUtc = now + leaseDuration,
                Phase = RebalancePhase.Active,
            };
            _partitions[partitionId.Value] = acquired;
            return ValueTask.FromResult<PartitionLease?>(acquired);
        }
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

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (!_partitions.TryGetValue(partitionId.Value, out var existing) ||
                existing.OwnerId != ownerId ||
                existing.OwnerEpoch != ownerEpoch ||
                existing.LeaseUntilUtc <= now ||
                existing.Phase is RebalancePhase.Expired or RebalancePhase.Fenced)
            {
                return ValueTask.FromResult(false);
            }

            _partitions[partitionId.Value] = existing with { LeaseUntilUtc = now + leaseDuration };
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<PartitionLease>> ListPartitionsAsync(CancellationToken ct = default)
    {
        lock (_gate)
        {
            var list = _partitions.Values
                .OrderBy(static p => p.PartitionId.Value)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<PartitionLease>>(list);
        }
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
        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (_rebalances.TryGetValue(operationId, out var existingOp))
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

                return ValueTask.FromResult(existingOp);
            }

            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            if (_rebalances.Values.Any(r => r.PartitionId == partitionId && r.CompletedAtUtc is null))
            {
                throw new InvalidOperationException($"Partition '{partitionId}' already has an active rebalance operation.");
            }

            if (part.OwnerId != expectedOldOwner || part.OwnerEpoch != expectedOldEpoch)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' ownership mismatch.");
            }

            if (part.LeaseUntilUtc <= now)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease is expired; use forced takeover instead of graceful rebalance.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Draining);
            _partitions[partitionId.Value] = part with { Phase = nextPhase };

            var record = new RebalanceOperationRecord(
                operationId,
                partitionId,
                expectedOldOwner,
                targetNewOwner,
                expectedOldEpoch,
                expectedOldEpoch,
                nextPhase,
                IsForced: false,
                CheckpointJson: null,
                now,
                now,
                CompletedAtUtc: null);
            _rebalances[operationId] = record;
            return ValueTask.FromResult(record);
        }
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

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            if (!_rebalances.TryGetValue(operationId, out var op))
            {
                throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");
            }

            if (op.PartitionId != partitionId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets partition {op.PartitionId}, not {partitionId}.");
            }

            if (op.Phase is RebalancePhase.Checkpointed or RebalancePhase.OwnerTransferred or RebalancePhase.Active)
            {
                if (op.OldEpoch != expectedEpoch)
                {
                    throw new InvalidOperationException($"Stale epoch for checkpoint replay on partition '{partitionId}'.");
                }

                return ValueTask.FromResult(op);
            }

            if (part.LeaseUntilUtc <= now)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease expired before checkpoint.");
            }

            if (part.OwnerEpoch != expectedEpoch || op.OldEpoch != expectedEpoch || part.OwnerId != op.OldOwnerId)
            {
                throw new InvalidOperationException($"Stale epoch or owner mismatch for partition '{partitionId}'.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Checkpointed);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Checkpointed);

            _partitions[partitionId.Value] = part with { Phase = nextPhase };
            var updated = op with { Phase = nextPhase, CheckpointJson = checkpointJson, UpdatedAtUtc = now };
            _rebalances[operationId] = updated;
            return ValueTask.FromResult(updated);
        }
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
        if (newLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(newLeaseDuration));
        }

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            if (!_rebalances.TryGetValue(operationId, out var op))
            {
                throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");
            }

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

                return ValueTask.FromResult(op);
            }

            if (part.LeaseUntilUtc <= now)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease expired before owner transfer.");
            }

            if (part.OwnerEpoch != expectedOldEpoch || op.OldEpoch != expectedOldEpoch || part.OwnerId != op.OldOwnerId)
            {
                throw new InvalidOperationException($"Stale epoch or owner mismatch for partition '{partitionId}'.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.OwnerTransferred);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.OwnerTransferred);
            var newEpoch = expectedOldEpoch + 1;

            _partitions[partitionId.Value] = part with
            {
                OwnerId = newOwnerId,
                OwnerEpoch = newEpoch,
                LeaseUntilUtc = now + newLeaseDuration,
                Phase = nextPhase,
            };

            var updated = op with
            {
                NewOwnerId = newOwnerId,
                NewEpoch = newEpoch,
                Phase = nextPhase,
                UpdatedAtUtc = now,
            };
            _rebalances[operationId] = updated;
            return ValueTask.FromResult(updated);
        }
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> CompleteRebalanceAsync(
        string operationId,
        PartitionId partitionId,
        long expectedNewEpoch,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            if (!_rebalances.TryGetValue(operationId, out var op))
            {
                throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");
            }

            if (op.PartitionId != partitionId)
            {
                throw new InvalidOperationException($"Rebalance operation '{operationId}' targets partition {op.PartitionId}, not {partitionId}.");
            }

            if (op.Phase == RebalancePhase.Active && op.CompletedAtUtc.HasValue)
            {
                if (op.NewEpoch != expectedNewEpoch)
                {
                    throw new InvalidOperationException($"Stale epoch completing rebalance replay on partition '{partitionId}'.");
                }

                return ValueTask.FromResult(op);
            }

            if (part.LeaseUntilUtc <= now)
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease expired before rebalance completion.");
            }

            if (part.OwnerEpoch != expectedNewEpoch || op.NewEpoch != expectedNewEpoch || part.OwnerId != op.NewOwnerId)
            {
                throw new InvalidOperationException($"Stale epoch or owner mismatch completing rebalance on partition '{partitionId}'.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Active);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Active);

            _partitions[partitionId.Value] = part with { Phase = nextPhase };
            var completed = op with { Phase = nextPhase, UpdatedAtUtc = now, CompletedAtUtc = now };
            _rebalances[operationId] = completed;
            return ValueTask.FromResult(completed);
        }
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord> FenceExpiredPartitionAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId targetNewOwner,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        lock (_gate)
        {
            if (_rebalances.TryGetValue(operationId, out var existingOp))
            {
                if (existingOp.PartitionId != partitionId ||
                    existingOp.NewOwnerId != targetNewOwner ||
                    existingOp.Phase is not (RebalancePhase.Fenced or RebalancePhase.Recovering or RebalancePhase.Active))
                {
                    throw new InvalidOperationException(
                        $"Rebalance operation '{operationId}' already exists in incompatible phase '{existingOp.Phase}' or with mismatched target.");
                }

                return ValueTask.FromResult(existingOp);
            }

            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            var now = _timeProvider.GetUtcNow();
            var isExpired = part.OwnerId is null || part.LeaseUntilUtc <= now;
            if (!isExpired && part.Phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease is still active.");
            }

            SupersedeIncompleteRebalancesLocked(partitionId, now);

            var phase = part.Phase;
            if (phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
            {
                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Expired);
            }

            if (phase == RebalancePhase.Expired)
            {
                phase = RebalanceStateMachine.Transition(phase, RebalancePhase.Fenced);
            }

            var oldEpoch = part.OwnerEpoch;
            var newEpoch = oldEpoch + 1;
            _partitions[partitionId.Value] = part with
            {
                OwnerId = null,
                OwnerEpoch = newEpoch,
                LeaseUntilUtc = DateTimeOffset.UnixEpoch,
                Phase = RebalancePhase.Fenced,
            };

            var record = new RebalanceOperationRecord(
                operationId,
                partitionId,
                part.OwnerId,
                targetNewOwner,
                oldEpoch,
                newEpoch,
                RebalancePhase.Fenced,
                IsForced: true,
                CheckpointJson: null,
                now,
                now,
                CompletedAtUtc: null);
            _rebalances[operationId] = record;
            return ValueTask.FromResult(record);
        }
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
        if (newLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(newLeaseDuration));
        }

        lock (_gate)
        {
            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            if (!_rebalances.TryGetValue(operationId, out var op))
            {
                throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");
            }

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
                return ValueTask.FromResult(op);
            }

            if (part.OwnerEpoch != op.NewEpoch)
            {
                throw new InvalidOperationException($"Stale epoch entering recovery for partition '{partitionId}'.");
            }

            var nextPhase = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Recovering);
            _ = RebalanceStateMachine.Transition(op.Phase, RebalancePhase.Recovering);
            var now = _timeProvider.GetUtcNow();

            _partitions[partitionId.Value] = part with
            {
                OwnerId = newOwnerId,
                LeaseUntilUtc = now + newLeaseDuration,
                Phase = nextPhase,
            };
            var updated = op with { NewOwnerId = newOwnerId, Phase = nextPhase, UpdatedAtUtc = now };
            _rebalances[operationId] = updated;
            return ValueTask.FromResult(updated);
        }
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
        if (newLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(newLeaseDuration));
        }

        lock (_gate)
        {
            if (!_partitions.TryGetValue(partitionId.Value, out var part))
            {
                throw new KeyNotFoundException($"Partition '{partitionId}' was not found.");
            }

            var now = _timeProvider.GetUtcNow();
            if (_rebalances.TryGetValue(operationId, out var existingOp))
            {
                if (existingOp.PartitionId != partitionId ||
                    (existingOp.NewOwnerId is { IsValid: true } existingNew && existingNew != newOwnerId))
                {
                    throw new InvalidOperationException($"Rebalance operation '{operationId}' already exists with mismatched target.");
                }

                if (existingOp.Phase is RebalancePhase.Recovering or RebalancePhase.Active)
                {
                    return ValueTask.FromResult(existingOp);
                }

                if (existingOp.Phase == RebalancePhase.Fenced)
                {
                    if (part.OwnerEpoch != existingOp.NewEpoch)
                    {
                        throw new InvalidOperationException($"Stale epoch resuming fenced operation '{operationId}'.");
                    }

                    _ = RebalanceStateMachine.Transition(part.Phase, RebalancePhase.Recovering);
                    _partitions[partitionId.Value] = part with
                    {
                        OwnerId = newOwnerId,
                        LeaseUntilUtc = now + newLeaseDuration,
                        Phase = RebalancePhase.Recovering,
                    };
                    var resumed = existingOp with
                    {
                        NewOwnerId = newOwnerId,
                        Phase = RebalancePhase.Recovering,
                        UpdatedAtUtc = now,
                    };
                    _rebalances[operationId] = resumed;
                    return ValueTask.FromResult(resumed);
                }

                throw new InvalidOperationException(
                    $"Rebalance operation '{operationId}' already exists in phase '{existingOp.Phase}' and cannot be reused for forced fencing.");
            }

            var isExpired = part.OwnerId is null || part.LeaseUntilUtc <= now;
            if (!isExpired && part.Phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
            {
                throw new InvalidOperationException($"Partition '{partitionId}' lease is still active.");
            }

            SupersedeIncompleteRebalancesLocked(partitionId, now);

            var phase = part.Phase;
            if (phase is not (RebalancePhase.Expired or RebalancePhase.Fenced))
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
            _partitions[partitionId.Value] = part with
            {
                OwnerId = newOwnerId,
                OwnerEpoch = newEpoch,
                LeaseUntilUtc = now + newLeaseDuration,
                Phase = phase,
            };

            var record = new RebalanceOperationRecord(
                operationId,
                partitionId,
                part.OwnerId,
                newOwnerId,
                oldEpoch,
                newEpoch,
                phase,
                IsForced: true,
                CheckpointJson: null,
                now,
                now,
                CompletedAtUtc: null);
            _rebalances[operationId] = record;
            return ValueTask.FromResult(record);
        }
    }

    /// <inheritdoc />
    public ValueTask<RebalanceOperationRecord?> GetRebalanceOperationAsync(string operationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        lock (_gate)
        {
            _rebalances.TryGetValue(operationId, out var op);
            return ValueTask.FromResult(op);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<RebalanceOperationRecord>> ListRebalanceOperationsAsync(
        PartitionId? partitionId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        lock (_gate)
        {
            IEnumerable<RebalanceOperationRecord> query = _rebalances.Values;
            if (partitionId.HasValue)
            {
                query = query.Where(r => r.PartitionId == partitionId.Value);
            }

            var list = query
                .OrderByDescending(static r => r.UpdatedAtUtc)
                .ThenByDescending(static r => r.OperationId, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<RebalanceOperationRecord>>(list);
        }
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

        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();

            if (_requestToReservationId.TryGetValue(request.RequestId, out var existingId) &&
                _reservations.TryGetValue(existingId, out var existing))
            {
                if (existing.Bound || existing.ExpiresAtUtc > now)
                {
                    return ValueTask.FromResult<PlacementReservation?>(existing);
                }

                _reservations.Remove(existingId);
                _requestToReservationId.Remove(request.RequestId);
            }

            if (!_workers.TryGetValue(workerId.Value, out var worker) ||
                worker.Registration.Incarnation != workerIncarnation ||
                worker.Registration.State != WorkerState.Active)
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            if ((now - worker.Registration.LastSeenUtc) > staleTelemetryThreshold ||
                (now - worker.Capacity.TelemetryObservedAtUtc) > staleTelemetryThreshold)
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            // Prune expired unbound reservations for this worker so memory stays bounded (WP08-06).
            foreach (var expiredRes in _reservations.Values
                         .Where(r => r.WorkerId == workerId && !r.Bound && r.ExpiresAtUtc <= now)
                         .ToArray())
            {
                _reservations.Remove(expiredRes.ReservationId);
                _requestToReservationId.Remove(expiredRes.RequestId);
            }

            long usedMem = 0;
            long usedDisk = 0;
            long usedBw = 0;
            int usedCpu = 0;
            int usedHttp = 0;
            int usedAsset = 0;
            int usedBrowser = 0;

            foreach (var r in _reservations.Values)
            {
                if (r.WorkerId == workerId && r.WorkerIncarnation == workerIncarnation && (r.Bound || r.ExpiresAtUtc > now))
                {
                    usedMem += r.ReservedMemoryBytes;
                    usedDisk += r.ReservedDiskBytes;
                    usedBw += r.ReservedBandwidthBytesPerSec;
                    usedCpu += r.ReservedCpuSlots;
                    usedHttp += r.ReservedHttpSlots;
                    usedAsset += r.ReservedAssetSlots;
                    usedBrowser += r.ReservedBrowserSlots;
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
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            var res = new PlacementReservation(
                ReservationId: $"res-{Guid.NewGuid():N}",
                RequestId: request.RequestId,
                WorkerId: workerId,
                WorkerIncarnation: workerIncarnation,
                PoolId: request.PoolId,
                ReservedMemoryBytes: request.MinMemoryBytes,
                ReservedDiskBytes: request.MinDiskBytes,
                ReservedBandwidthBytesPerSec: request.MinBandwidthBytesPerSec,
                ReservedCpuSlots: request.RequiredCpuSlots,
                ReservedHttpSlots: request.RequiredHttpSlots,
                ReservedAssetSlots: request.RequiredAssetSlots,
                ReservedBrowserSlots: request.RequiredBrowserSlots,
                PolicyRevision: policyRevision,
                ExpiresAtUtc: now + request.ReservationTtl,
                Bound: false,
                BoundAtUtc: null);

            _reservations[res.ReservationId] = res;
            _requestToReservationId[request.RequestId] = res.ReservationId;
            return ValueTask.FromResult<PlacementReservation?>(res);
        }
    }

    /// <inheritdoc />
    public ValueTask<PlacementReservation?> BindReservationAsync(string reservationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        lock (_gate)
        {
            var now = _timeProvider.GetUtcNow();
            if (!_reservations.TryGetValue(reservationId, out var res))
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            if (res.Bound)
            {
                return ValueTask.FromResult<PlacementReservation?>(res);
            }

            if (res.ExpiresAtUtc <= now)
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            // Verify worker liveness & matching incarnation before binding (WP08-06).
            if (!_workers.TryGetValue(res.WorkerId.Value, out var worker) ||
                worker.Registration.Incarnation != res.WorkerIncarnation ||
                worker.Registration.State != WorkerState.Active)
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            var bound = res with { Bound = true, BoundAtUtc = now };
            _reservations[reservationId] = bound;
            return ValueTask.FromResult<PlacementReservation?>(bound);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> ReleaseReservationAsync(string reservationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        lock (_gate)
        {
            if (!_reservations.Remove(reservationId, out var removed))
            {
                return ValueTask.FromResult(false);
            }

            _requestToReservationId.Remove(removed.RequestId);
            return ValueTask.FromResult(true);
        }
    }

    private void SupersedeIncompleteRebalancesLocked(PartitionId partitionId, DateTimeOffset now)
    {
        foreach (var key in _rebalances.Keys.ToArray())
        {
            var op = _rebalances[key];
            if (op.PartitionId == partitionId && op.CompletedAtUtc is null)
            {
                _rebalances[key] = op with
                {
                    Phase = RebalancePhase.Expired,
                    UpdatedAtUtc = now,
                    CompletedAtUtc = now,
                };
            }
        }
    }
}
