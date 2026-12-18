using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Cluster.Drain;

/// <summary>
/// Result of executing a graceful/timeout worker drain workflow (TECHNICAL-SPEC.md §12.4, R07).
/// </summary>
public sealed record WorkerDrainResult(
    WorkerId WorkerId,
    long Incarnation,
    bool CompletedGracefully,
    int ReleasedLeaseCount,
    int RemainingActiveLeaseCount,
    WorkerState FinalState,
    TimeSpan Elapsed);

/// <summary>
/// Coordinates graceful and timeout-bounded Worker draining: transitions <c>Active -&gt; Draining</c> to stop new claims,
/// lets in-flight tasks commit up to <c>maxDrainTimeout</c>, and safely releases remaining unstarted/abortable task leases
/// via <see cref="IFrontierStore.ReleaseAsync"/> before marking the Worker incarnation <c>Offline</c> (R07).
/// </summary>
public sealed class WorkerDrainCoordinator
{
    private readonly IClusterStateStore _stateStore;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a <see cref="WorkerDrainCoordinator"/>.</summary>
    public WorkerDrainCoordinator(IClusterStateStore stateStore, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(stateStore);
        _stateStore = stateStore;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Drains <paramref name="workerId"/> at <paramref name="incarnation"/>, polling <paramref name="getActiveLeasesAsync"/>
    /// until zero active leases remain or <paramref name="maxDrainTimeout"/> elapses, then safely releasing any remaining leases
    /// and transitioning the worker incarnation to <see cref="WorkerState.Offline"/>.
    /// </summary>
    public async ValueTask<WorkerDrainResult> DrainWorkerAsync(
        WorkerId workerId,
        long incarnation,
        TimeSpan maxDrainTimeout,
        Func<CancellationToken, ValueTask<IReadOnlyList<LeaseRenewalItem>>> getActiveLeasesAsync,
        IFrontierStore frontierStore,
        TimeSpan? pollInterval = null,
        CancellationToken ct = default)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(incarnation);
        if (maxDrainTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(maxDrainTimeout), maxDrainTimeout, "MaxDrainTimeout must be non-negative.");
        }

        ArgumentNullException.ThrowIfNull(getActiveLeasesAsync);
        ArgumentNullException.ThrowIfNull(frontierStore);

        var interval = pollInterval ?? TimeSpan.FromMilliseconds(25);
        if (interval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(pollInterval), interval, "PollInterval must be positive.");
        }

        var startTimestamp = _timeProvider.GetTimestamp();

        // Step 1: Transition Active -> Draining (stops new claims immediately).
        var draining = await _stateStore.TransitionWorkerStateAsync(
            workerId,
            incarnation,
            WorkerState.Draining,
            ct).ConfigureAwait(false);
        if (draining is null)
        {
            throw new InvalidOperationException(
                $"Worker '{workerId}' at incarnation {incarnation} was not found or incarnation is stale.");
        }

        // Step 2: Poll active in-flight leases up to maxDrainTimeout so fast tasks finish & commit cleanly.
        IReadOnlyList<LeaseRenewalItem> activeLeases = await getActiveLeasesAsync(ct).ConfigureAwait(false);
        while (activeLeases.Count > 0 && _timeProvider.GetElapsedTime(startTimestamp) < maxDrainTimeout)
        {
            var remainingBudget = maxDrainTimeout - _timeProvider.GetElapsedTime(startTimestamp);
            if (remainingBudget <= TimeSpan.Zero)
            {
                break;
            }

            var delay = remainingBudget < interval ? remainingBudget : interval;
            await Task.Delay(delay, _timeProvider, ct).ConfigureAwait(false);
            activeLeases = await getActiveLeasesAsync(ct).ConfigureAwait(false);
        }

        var completedGracefully = activeLeases.Count == 0;
        var releasedCount = 0;

        // Step 3: On timeout, release remaining leases back to Ready for another Worker to claim with zero task loss!
        if (!completedGracefully)
        {
            releasedCount = await frontierStore.ReleaseAsync(workerId, activeLeases, ct).ConfigureAwait(false);
        }

        // Step 4: Transition Draining -> Offline (never fabricate Offline when transition returns null; WP08-14).
        var offline = await _stateStore.TransitionWorkerStateAsync(
            workerId,
            incarnation,
            WorkerState.Offline,
            ct).ConfigureAwait(false);

        WorkerState finalState;
        if (offline is not null)
        {
            finalState = offline.Registration.State;
        }
        else
        {
            var authoritative = await _stateStore.GetWorkerNodeAsync(workerId, ct).ConfigureAwait(false);
            finalState = authoritative?.Registration.State ?? WorkerState.Expired;
            completedGracefully = false;
        }

        var remainingAfterRelease = Math.Max(0, activeLeases.Count - releasedCount);

        return new WorkerDrainResult(
            workerId,
            incarnation,
            completedGracefully,
            releasedCount,
            remainingAfterRelease,
            finalState,
            _timeProvider.GetElapsedTime(startTimestamp));
    }
}
