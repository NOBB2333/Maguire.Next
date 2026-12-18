using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Cluster.Rebalance;

/// <summary>
/// Orchestrates durable graceful (<c>Active -&gt; Draining -&gt; Checkpointed -&gt; OwnerTransferred -&gt; Active</c>)
/// and forced (<c>Expired -&gt; Fenced -&gt; Recovering -&gt; Active</c>) partition ownership transfers with crash-safe
/// journal replay (TECHNICAL-SPEC.md §12.4, R15).
/// </summary>
public sealed class PartitionRebalanceCoordinator
{
    private readonly IClusterStateStore _stateStore;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a <see cref="PartitionRebalanceCoordinator"/>.</summary>
    public PartitionRebalanceCoordinator(IClusterStateStore stateStore, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(stateStore);
        _stateStore = stateStore;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Executes a durable graceful partition ownership transfer through every <see cref="RebalanceStateMachine"/> phase,
    /// invoking optional <paramref name="faultHook"/> stages (<c>after_draining</c>, <c>after_checkpointed</c>,
    /// <c>after_owner_transferred</c>) for deterministic fault-injection verification (R15).
    /// </summary>
    public async ValueTask<RebalanceOperationRecord> ExecuteGracefulTransferAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId oldOwner,
        long oldEpoch,
        WorkerId newOwner,
        TimeSpan leaseDuration,
        Func<PartitionId, CancellationToken, ValueTask<string>>? checkpointCallback = null,
        Func<string, CancellationToken, ValueTask>? faultHook = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        // Phase 1: Active -> Draining (stops new claims on old owner immediately).
        _ = await _stateStore.BeginGracefulRebalanceAsync(
            operationId,
            partitionId,
            oldOwner,
            oldEpoch,
            newOwner,
            ct).ConfigureAwait(false);

        await InvokeFaultHookAsync(faultHook, "after_draining", ct).ConfigureAwait(false);

        // Phase 2: Draining -> Checkpointed.
        var checkpointJson = checkpointCallback is not null
            ? await checkpointCallback(partitionId, ct).ConfigureAwait(false)
            : "{}";

        _ = await _stateStore.CheckpointRebalanceAsync(
            operationId,
            partitionId,
            oldEpoch,
            checkpointJson,
            ct).ConfigureAwait(false);

        await InvokeFaultHookAsync(faultHook, "after_checkpointed", ct).ConfigureAwait(false);

        // Phase 3: Checkpointed -> OwnerTransferred (atomically bumps owner_epoch = oldEpoch + 1 and assigns newOwner).
        var transferred = await _stateStore.TransferPartitionOwnerAsync(
            operationId,
            partitionId,
            oldEpoch,
            newOwner,
            leaseDuration,
            ct).ConfigureAwait(false);

        await InvokeFaultHookAsync(faultHook, "after_owner_transferred", ct).ConfigureAwait(false);

        // Phase 4: OwnerTransferred -> Active.
        return await _stateStore.CompleteRebalanceAsync(
            operationId,
            partitionId,
            transferred.NewEpoch,
            ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a durable forced partition takeover after lease expiry (<c>Expired -&gt; Fenced -&gt; Recovering -&gt; Active</c>),
    /// reclaiming expired task leases via <paramref name="frontierStore"/> before activating the new owner and invoking
    /// optional <paramref name="faultHook"/> stages (<c>after_fenced</c>, <c>after_recovering</c>) (R15, W16).
    /// </summary>
    public async ValueTask<RebalanceOperationRecord> ExecuteForcedTakeoverAsync(
        string operationId,
        PartitionId partitionId,
        WorkerId newOwner,
        TimeSpan leaseDuration,
        IFrontierStore frontierStore,
        Func<string, CancellationToken, ValueTask>? faultHook = null,
        int maxRecoverBatch = 256,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRecoverBatch);

        // Phase 1: Expired -> Fenced (atomically bumps owner_epoch, immediately fencing old owner!).
        var fenced = await _stateStore.FenceExpiredPartitionAsync(
            operationId,
            partitionId,
            newOwner,
            ct).ConfigureAwait(false);

        await InvokeFaultHookAsync(faultHook, "after_fenced", ct).ConfigureAwait(false);

        // Phase 2: Fenced -> Recovering (grants newOwner lease while claims stay blocked until recovery completes).
        var recovering = await _stateStore.BeginRecoveryPhaseAsync(
            operationId,
            partitionId,
            newOwner,
            leaseDuration,
            ct).ConfigureAwait(false);

        await InvokeFaultHookAsync(faultHook, "after_recovering", ct).ConfigureAwait(false);

        // Phase 3: Reclaim all expired task leases on this partition before opening claims.
        await RecoverAllExpiredTaskLeasesAsync(frontierStore, partitionId, maxRecoverBatch, ct).ConfigureAwait(false);

        // Phase 4: Recovering -> Active.
        return await _stateStore.CompleteRebalanceAsync(
            operationId,
            partitionId,
            recovering.NewEpoch > 0 ? recovering.NewEpoch : fenced.NewEpoch,
            ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Replays any incomplete crashed rebalance journal entry cleanly from its persisted <see cref="RebalancePhase"/>
    /// to <see cref="RebalancePhase.Active"/> (R15).
    /// </summary>
    public async ValueTask<RebalanceOperationRecord> ResumeIncompleteRebalanceAsync(
        string operationId,
        TimeSpan leaseDuration,
        IFrontierStore frontierStore,
        Func<PartitionId, CancellationToken, ValueTask<string>>? checkpointCallback = null,
        int maxRecoverBatch = 256,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxRecoverBatch);

        var op = await _stateStore.GetRebalanceOperationAsync(operationId, ct).ConfigureAwait(false)
            ?? throw new KeyNotFoundException($"Rebalance operation '{operationId}' was not found.");

        if (op.CompletedAtUtc.HasValue)
        {
            if (op.Phase == RebalancePhase.Active)
            {
                return op;
            }

            // Never reuse a superseded/closed operationId (WP08-08).
            throw new InvalidOperationException(
                $"Rebalance operation '{operationId}' is already closed in superseded phase '{op.Phase}' and cannot be resumed.");
        }

        if (op.NewOwnerId is not { IsValid: true } targetNewOwner)
        {
            throw new InvalidOperationException(
                $"Rebalance operation '{operationId}' has no target NewOwnerId and cannot be resumed automatically.");
        }

        var forcedOperationId = $"{operationId}:forced";

        switch (op.Phase)
        {
            case RebalancePhase.Draining:
            {
                var part = await _stateStore.GetPartitionAsync(op.PartitionId, ct).ConfigureAwait(false);
                if (part is not null && (part.OwnerId is null || part.LeaseUntilUtc <= _timeProvider.GetUtcNow()))
                {
                    return await ExecuteForcedTakeoverAsync(
                        forcedOperationId,
                        op.PartitionId,
                        targetNewOwner,
                        leaseDuration,
                        frontierStore,
                        faultHook: null,
                        maxRecoverBatch,
                        ct).ConfigureAwait(false);
                }

                var cpJson = checkpointCallback is not null
                    ? await checkpointCallback(op.PartitionId, ct).ConfigureAwait(false)
                    : (op.CheckpointJson ?? "{}");
                _ = await _stateStore.CheckpointRebalanceAsync(operationId, op.PartitionId, op.OldEpoch, cpJson, ct)
                    .ConfigureAwait(false);
                var transferred = await _stateStore.TransferPartitionOwnerAsync(
                    operationId,
                    op.PartitionId,
                    op.OldEpoch,
                    targetNewOwner,
                    leaseDuration,
                    ct).ConfigureAwait(false);
                return await _stateStore.CompleteRebalanceAsync(operationId, op.PartitionId, transferred.NewEpoch, ct)
                    .ConfigureAwait(false);
            }

            case RebalancePhase.Checkpointed:
            {
                var part = await _stateStore.GetPartitionAsync(op.PartitionId, ct).ConfigureAwait(false);
                if (part is not null && (part.OwnerId is null || part.LeaseUntilUtc <= _timeProvider.GetUtcNow()))
                {
                    return await ExecuteForcedTakeoverAsync(
                        forcedOperationId,
                        op.PartitionId,
                        targetNewOwner,
                        leaseDuration,
                        frontierStore,
                        faultHook: null,
                        maxRecoverBatch,
                        ct).ConfigureAwait(false);
                }

                var transferred = await _stateStore.TransferPartitionOwnerAsync(
                    operationId,
                    op.PartitionId,
                    op.OldEpoch,
                    targetNewOwner,
                    leaseDuration,
                    ct).ConfigureAwait(false);
                return await _stateStore.CompleteRebalanceAsync(operationId, op.PartitionId, transferred.NewEpoch, ct)
                    .ConfigureAwait(false);
            }

            case RebalancePhase.OwnerTransferred:
                return await _stateStore.CompleteRebalanceAsync(operationId, op.PartitionId, op.NewEpoch, ct)
                    .ConfigureAwait(false);

            case RebalancePhase.Expired:
            {
                // Derive a distinct forced operationId to avoid PK collision on the existing Expired row (WP08-08).
                return await ExecuteForcedTakeoverAsync(
                    forcedOperationId,
                    op.PartitionId,
                    targetNewOwner,
                    leaseDuration,
                    frontierStore,
                    faultHook: null,
                    maxRecoverBatch,
                    ct).ConfigureAwait(false);
            }

            case RebalancePhase.Fenced:
            {
                var recovering = await _stateStore.BeginRecoveryPhaseAsync(
                    operationId,
                    op.PartitionId,
                    targetNewOwner,
                    leaseDuration,
                    ct).ConfigureAwait(false);
                await RecoverAllExpiredTaskLeasesAsync(frontierStore, op.PartitionId, maxRecoverBatch, ct).ConfigureAwait(false);
                return await _stateStore.CompleteRebalanceAsync(operationId, op.PartitionId, recovering.NewEpoch, ct)
                    .ConfigureAwait(false);
            }

            case RebalancePhase.Recovering:
                await RecoverAllExpiredTaskLeasesAsync(frontierStore, op.PartitionId, maxRecoverBatch, ct).ConfigureAwait(false);
                return await _stateStore.CompleteRebalanceAsync(operationId, op.PartitionId, op.NewEpoch, ct)
                    .ConfigureAwait(false);

            default:
                throw new InvalidOperationException(
                    $"Rebalance operation '{operationId}' is in unsupported phase '{op.Phase}'.");
        }
    }

    private static async ValueTask RecoverAllExpiredTaskLeasesAsync(
        IFrontierStore frontierStore,
        PartitionId partitionId,
        int maxRecoverBatch,
        CancellationToken ct)
    {
        while (true)
        {
            var recovered = await frontierStore.RecoverExpiredLeasesAsync(partitionId, maxRecoverBatch, ct)
                .ConfigureAwait(false);
            if (recovered < maxRecoverBatch)
            {
                break;
            }
        }
    }

    private static ValueTask InvokeFaultHookAsync(
        Func<string, CancellationToken, ValueTask>? hook,
        string stage,
        CancellationToken ct) =>
        hook is not null ? hook(stage, ct) : ValueTask.CompletedTask;
}
