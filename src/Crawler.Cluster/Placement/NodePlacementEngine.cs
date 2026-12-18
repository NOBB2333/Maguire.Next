using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Cluster.Placement;

/// <summary>
/// Configuration parameters governing Filter -&gt; Score -&gt; Reserve -&gt; Bind node placement (TECHNICAL-SPEC.md §12.3.3).
/// </summary>
public sealed class NodePlacementOptions
{
    /// <summary>Gets or sets the maximum age of worker heartbeat/capacity telemetry before conservative rejection.</summary>
    public TimeSpan StaleTelemetryThreshold { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the Rendezvous Top-K candidate shortlist size evaluated during Score.</summary>
    public int TopKCandidates { get; set; } = 8;

    /// <summary>Gets or sets the weight applied to spare capacity headroom ratio.</summary>
    public double CapacityWeight { get; set; } = 40.0;

    /// <summary>Gets or sets the score bonus when a candidate resides in <see cref="PlacementRequest.PreferredZone"/>.</summary>
    public double ZoneAffinityBonus { get; set; } = 25.0;

    /// <summary>Gets or sets the score bonus proportional to rendezvous affinity match for <see cref="PlacementRequest.PreferredAffinityKey"/>.</summary>
    public double AffinityHashBonus { get; set; } = 15.0;

    /// <summary>Gets or sets the penalty multiplier applied to observed <see cref="WorkerCapacitySnapshot.FailureRate"/>.</summary>
    public double FailureRatePenaltyWeight { get; set; } = 50.0;

    /// <summary>Gets or sets the penalty multiplier per active lease to balance load across healthy candidates.</summary>
    public double ActiveLeasePenaltyWeight { get; set; } = 0.25;

    /// <summary>Gets or sets the bonus for preferring less-populated fault domains/zones when spreading placements.</summary>
    public double FaultDomainSpreadWeight { get; set; } = 10.0;
}

/// <summary>
/// Scored placement candidate pairing a filtered <see cref="WorkerNodeDescriptor"/> with its deterministic score.
/// </summary>
public sealed record ScoredPlacementCandidate(
    WorkerNodeDescriptor Worker,
    double Score);

/// <summary>
/// Outcome of executing Filter -&gt; Score -&gt; Reserve -&gt; Bind placement (TECHNICAL-SPEC.md §12.3.3).
/// </summary>
public sealed record PlacementResult(
    bool Placed,
    PlacementReservation? Reservation,
    int EligibleCandidateCount,
    int ReservationAttempts,
    string? FailureReason = null);

/// <summary>
/// Cluster node placement engine implementing Filter -&gt; Score -&gt; Reserve -&gt; Bind with Rendezvous Top-K
/// candidate selection, zone/affinity locality, failure-rate penalty, fault-domain spread, and atomic TTL reservation
/// fallback against concurrent Coordinators (TECHNICAL-SPEC.md §12.3.3).
/// </summary>
public sealed class NodePlacementEngine
{
    private readonly IClusterStateStore _stateStore;
    private readonly NodePlacementOptions _options;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a <see cref="NodePlacementEngine"/>.</summary>
    public NodePlacementEngine(
        IClusterStateStore stateStore,
        NodePlacementOptions? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(stateStore);
        _stateStore = stateStore;
        _options = options ?? new NodePlacementOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;

        if (_options.StaleTelemetryThreshold <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "StaleTelemetryThreshold must be positive.");
        }

        if (_options.TopKCandidates <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "TopKCandidates must be positive.");
        }
    }

    /// <summary>
    /// Stage 1 (Filter): conservatively retains ONLY <see cref="WorkerState.Active"/> workers matching pool,
    /// fresh telemetry, capabilities, protocol version, pinned plugin version, and sufficient resource headroom.
    /// </summary>
    public IReadOnlyList<WorkerNodeDescriptor> FilterCandidates(
        IReadOnlyList<WorkerNodeDescriptor> workers,
        PlacementRequest request,
        DateTimeOffset nowUtc)
    {
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(request);

        var eligible = new List<WorkerNodeDescriptor>(workers.Count);
        foreach (var worker in workers)
        {
            if (IsEligible(worker, request, nowUtc))
            {
                eligible.Add(worker);
            }
        }

        return eligible;
    }

    /// <summary>
    /// Stage 2 (Score): selects Rendezvous Top-K candidates (or all eligible when below K) and scores by spare capacity,
    /// zone/affinity locality, failure-rate penalty, active-lease load, and fault-domain spread.
    /// </summary>
    public IReadOnlyList<ScoredPlacementCandidate> ScoreCandidates(
        IReadOnlyList<WorkerNodeDescriptor> eligible,
        PlacementRequest request,
        IReadOnlyDictionary<string, int>? activePlacementsPerZone = null)
    {
        ArgumentNullException.ThrowIfNull(eligible);
        ArgumentNullException.ThrowIfNull(request);

        if (eligible.Count == 0)
        {
            return [];
        }

        // Rendezvous Top-K shortlist avoids full-cluster O(N) deep scoring when clusters grow large (§12.3.3).
        IReadOnlyList<WorkerNodeDescriptor> shortlist = eligible;
        if (eligible.Count > _options.TopKCandidates)
        {
            var rendezvousKey = !string.IsNullOrWhiteSpace(request.PreferredAffinityKey)
                ? request.PreferredAffinityKey
                : request.RequestId;
            shortlist = eligible
                .OrderByDescending(w => ComputeRendezvousUnit(rendezvousKey, w.Registration.WorkerId.Value))
                .ThenBy(static w => w.Registration.WorkerId.Value, StringComparer.Ordinal)
                .Take(_options.TopKCandidates)
                .ToArray();
        }

        var maxZoneCount = 0;
        if (activePlacementsPerZone is { Count: > 0 })
        {
            foreach (var count in activePlacementsPerZone.Values)
            {
                if (count > maxZoneCount)
                {
                    maxZoneCount = count;
                }
            }
        }

        var scored = new List<ScoredPlacementCandidate>(shortlist.Count);
        foreach (var worker in shortlist)
        {
            var score = ComputeCandidateScore(worker, request, activePlacementsPerZone, maxZoneCount);
            scored.Add(new ScoredPlacementCandidate(worker, score));
        }

        scored.Sort(static (a, b) =>
        {
            var cmp = b.Score.CompareTo(a.Score);
            return cmp != 0
                ? cmp
                : string.CompareOrdinal(a.Worker.Registration.WorkerId.Value, b.Worker.Registration.WorkerId.Value);
        });

        return scored;
    }

    /// <summary>
    /// Executes the full Filter -&gt; Score -&gt; Reserve -&gt; Bind pipeline against <see cref="IClusterStateStore"/>.
    /// When a concurrent Coordinator consumes a top candidate's headroom, reservation cleanly falls through to the next candidate.
    /// </summary>
    public async ValueTask<PlacementResult> PlaceAndBindAsync(
        PlacementRequest request,
        PolicyRevision policyRevision,
        IReadOnlyDictionary<string, int>? activePlacementsPerZone = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.RequestId);

        var now = _timeProvider.GetUtcNow();
        var workers = await _stateStore.ListWorkerNodesAsync(ct).ConfigureAwait(false);
        var eligible = FilterCandidates(workers, request, now);
        if (eligible.Count == 0)
        {
            return new PlacementResult(
                Placed: false,
                Reservation: null,
                EligibleCandidateCount: 0,
                ReservationAttempts: 0,
                FailureReason: $"No eligible active workers in pool '{request.PoolId}' satisfied Filter constraints.");
        }

        var ranked = ScoreCandidates(eligible, request, activePlacementsPerZone);
        var attempts = 0;

        foreach (var candidate in ranked)
        {
            attempts++;
            var worker = candidate.Worker;
            var reservation = await _stateStore.TryReserveCapacityAsync(
                request,
                worker.Registration.WorkerId,
                worker.Registration.Incarnation,
                policyRevision,
                _options.StaleTelemetryThreshold,
                ct).ConfigureAwait(false);

            if (reservation is null)
            {
                // Concurrent Coordinator consumed headroom or worker telemetry went stale -> try next ranked candidate!
                continue;
            }

            if (reservation.Bound)
            {
                return new PlacementResult(true, reservation, eligible.Count, attempts);
            }

            var bound = await _stateStore.BindReservationAsync(reservation.ReservationId, ct).ConfigureAwait(false);
            if (bound is not null && bound.Bound)
            {
                return new PlacementResult(true, bound, eligible.Count, attempts);
            }

            await _stateStore.ReleaseReservationAsync(reservation.ReservationId, ct).ConfigureAwait(false);
        }

        return new PlacementResult(
            Placed: false,
            Reservation: null,
            EligibleCandidateCount: eligible.Count,
            ReservationAttempts: attempts,
            FailureReason: "All ranked candidates exhausted available capacity during atomic Reserve -> Bind.");
    }

    private bool IsEligible(WorkerNodeDescriptor worker, PlacementRequest request, DateTimeOffset nowUtc)
    {
        if (worker.Registration.State != WorkerState.Active)
        {
            return false;
        }

        if (!string.IsNullOrWhiteSpace(request.PoolId) &&
            !string.Equals(worker.PoolId, request.PoolId, StringComparison.Ordinal))
        {
            return false;
        }

        // Conservative stale telemetry rejection (§12.3.3).
        if ((nowUtc - worker.Registration.LastSeenUtc) > _options.StaleTelemetryThreshold ||
            (nowUtc - worker.Capacity.TelemetryObservedAtUtc) > _options.StaleTelemetryThreshold)
        {
            return false;
        }

        // Protocol version compatibility check.
        if (!string.IsNullOrWhiteSpace(request.RequiredProtocolVersion) &&
            !worker.ProtocolVersions.Contains(request.RequiredProtocolVersion, StringComparer.Ordinal))
        {
            return false;
        }

        // Capabilities check.
        if (request.RequiredCapabilities is { Count: > 0 })
        {
            foreach (var cap in request.RequiredCapabilities)
            {
                if (!worker.Registration.Capabilities.Contains(cap, StringComparer.OrdinalIgnoreCase))
                {
                    return false;
                }
            }
        }

        // Exact pinned Spider package version check (PackageId + Version + ContentHash).
        if (request.RequiredPluginVersion is not null)
        {
            var matchedPlugin = false;
            foreach (var installed in worker.Registration.PluginVersions)
            {
                if (installed == request.RequiredPluginVersion)
                {
                    matchedPlugin = true;
                    break;
                }
            }

            if (!matchedPlugin)
            {
                return false;
            }
        }

        // Strict resource headroom check across memory, disk, bandwidth, and all typed slot pools.
        var c = worker.Capacity;
        return c.MemoryAvailableBytes >= request.MinMemoryBytes &&
               c.DiskAvailableBytes >= request.MinDiskBytes &&
               c.BandwidthAvailableBytesPerSec >= request.MinBandwidthBytesPerSec &&
               c.CpuSlotsAvailable >= request.RequiredCpuSlots &&
               c.HttpSlotsAvailable >= request.RequiredHttpSlots &&
               c.AssetSlotsAvailable >= request.RequiredAssetSlots &&
               c.BrowserSlotsAvailable >= request.RequiredBrowserSlots;
    }

    private double ComputeCandidateScore(
        WorkerNodeDescriptor worker,
        PlacementRequest request,
        IReadOnlyDictionary<string, int>? activePlacementsPerZone,
        int maxZoneCount)
    {
        var cap = worker.Capacity;
        var score = 0.0;

        // 1. Normalized spare capacity headroom ratio across demanded dimensions.
        var ratios = 0.0;
        var dims = 0;

        AddRatio(cap.MemoryAvailableBytes, request.MinMemoryBytes, ref ratios, ref dims);
        AddRatio(cap.DiskAvailableBytes, request.MinDiskBytes, ref ratios, ref dims);
        AddRatio(cap.BandwidthAvailableBytesPerSec, request.MinBandwidthBytesPerSec, ref ratios, ref dims);
        AddRatio(cap.CpuSlotsAvailable, request.RequiredCpuSlots, ref ratios, ref dims);
        AddRatio(cap.HttpSlotsAvailable, request.RequiredHttpSlots, ref ratios, ref dims);
        AddRatio(cap.AssetSlotsAvailable, request.RequiredAssetSlots, ref ratios, ref dims);
        AddRatio(cap.BrowserSlotsAvailable, request.RequiredBrowserSlots, ref ratios, ref dims);

        var headroomRatio = dims > 0 ? ratios / dims : 0.5;
        score += headroomRatio * _options.CapacityWeight;

        // 2. Zone locality bonus.
        if (!string.IsNullOrWhiteSpace(request.PreferredZone) &&
            string.Equals(worker.Registration.Zone, request.PreferredZone, StringComparison.OrdinalIgnoreCase))
        {
            score += _options.ZoneAffinityBonus;
        }

        // 3. Explicit affinity locality bonus via deterministic Rendezvous score.
        if (!string.IsNullOrWhiteSpace(request.PreferredAffinityKey))
        {
            score += ComputeRendezvousUnit(request.PreferredAffinityKey, worker.Registration.WorkerId.Value) *
                     _options.AffinityHashBonus;
        }

        // 4. Failure rate penalty.
        score -= cap.FailureRate * _options.FailureRatePenaltyWeight;

        // 5. Active lease pressure penalty.
        score -= cap.ActiveLeases * _options.ActiveLeasePenaltyWeight;

        // 6. Fault-domain spread bonus when distributing across zones.
        if (activePlacementsPerZone is { Count: > 0 } && maxZoneCount > 0)
        {
            var zoneCount = activePlacementsPerZone.GetValueOrDefault(worker.Registration.Zone, 0);
            var spreadRatio = 1.0 - ((double)zoneCount / (maxZoneCount + 1.0));
            score += spreadRatio * _options.FaultDomainSpreadWeight;
        }

        return score;
    }

    private static void AddRatio(long available, long required, ref double sum, ref int count)
    {
        if (required <= 0)
        {
            return;
        }

        // Maps [required, +inf) smoothly onto [0.0, 1.0): 1 - required / (available + required) -> 0.5 at 1x, 0.8 at 4x.
        var spare = (double)Math.Max(0, available - required);
        var ratio = spare / (spare + required);
        sum += ratio;
        count++;
    }

    private static double ComputeRendezvousUnit(string key, string workerId)
    {
        var input = Encoding.UTF8.GetBytes($"{key}\u001f{workerId}");
        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(input, digest);
        var u64 = BinaryPrimitives.ReadUInt64BigEndian(digest[..8]);
        // Exact 53-bit representable IEEE-754 open-interval mapping strictly in [2^-53, 1 - 2^-53] (WP08-11).
        return ((u64 >> 12) + 0.5) / (1UL << 52);
    }
}
