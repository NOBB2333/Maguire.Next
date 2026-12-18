using System.Globalization;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Scheduling.Fairness;

/// <summary>
/// Hierarchical fair-scheduling queue identity combining Tenant, Solution, Spider, Run, TaskClass, and optional Source
/// (TECHNICAL-SPEC.md §8.2, §8.4, Design 08 §4.3).
/// </summary>
public readonly record struct FairQueueKey(
    TenantId? TenantId = null,
    SolutionId? SolutionId = null,
    SpiderId? SpiderId = null,
    RunId? RunId = null,
    string? TaskClass = null,
    string? SourceId = null)
{
    /// <summary>Creates a stable 32-bit route key derived deterministically from this queue identity.</summary>
    public int ToRouteKey()
    {
        unchecked
        {
            var h = 2166136261u;
            h = Mix(h, TenantId?.Value);
            h = Mix(h, SolutionId?.Value);
            h = Mix(h, SpiderId?.Value);
            h = Mix(h, RunId?.Value);
            h = Mix(h, TaskClass);
            h = Mix(h, SourceId);
            return (int)h;
        }
    }

    private static uint Mix(uint hash, string? value)
    {
        hash ^= 0xFFu;
        hash *= 16777619u;
        if (string.IsNullOrEmpty(value))
        {
            return hash;
        }

        for (var i = 0; i < value.Length; i++)
        {
            hash ^= value[i];
            hash *= 16777619u;
        }

        return hash;
    }
}

/// <summary>
/// Configuration options for <see cref="DrrFairScheduler"/> (TECHNICAL-SPEC.md §8.2, §8.4, P02, P14, P18).
/// </summary>
public sealed class DrrFairSchedulerOptions
{
    /// <summary>Gets or sets the base cost quantum awarded per DRR round to a weight-1.0 queue (default 10).</summary>
    public double BaseQuantum { get; init; } = 10.0;

    /// <summary>Gets or sets the maximum deficit cap as a multiple of a queue's per-round quantum (default 4.0).</summary>
    public double MaxDeficitMultiplier { get; init; } = 4.0;

    /// <summary>
    /// Gets or sets the number of selections a lower-priority non-empty queue waits before receiving an ageing priority boost
    /// (prevents starvation of Background/Normal tasks under continuous High/Realtime load; default 16).
    /// </summary>
    public long AgingThresholdSelections { get; init; } = 16;

    /// <summary>
    /// Gets or sets the monotonic wait duration after which a lower-priority queue receives an ageing priority boost (default 500ms).
    /// </summary>
    public TimeSpan AgingThresholdDuration { get; init; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Gets or sets the maximum consecutive <see cref="PriorityClass.Realtime"/> selections before yielding one turn
    /// to waiting batch work so realtime bursts never starve batch jobs (default 4; Design 08 §4.3).
    /// </summary>
    public int MaxConsecutiveRealtimeSelections { get; init; } = 4;

    /// <summary>Gets or sets the hard maximum total queued descriptors across all queues (bounded memory protection; default 1,000,000).</summary>
    public int MaxTotalQueued { get; init; } = 1_000_000;

    /// <summary>Gets or sets the soft cap on registered queue buckets triggering automatic idle empty bucket pruning (default 65,536; P18).</summary>
    public int MaxRegisteredQueues { get; init; } = 65_536;

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        if (BaseQuantum <= 0.0 || double.IsNaN(BaseQuantum) || double.IsInfinity(BaseQuantum))
        {
            throw new ArgumentOutOfRangeException(nameof(BaseQuantum), "BaseQuantum must be a finite positive number.");
        }

        if (MaxDeficitMultiplier < 1.0 || double.IsNaN(MaxDeficitMultiplier) || double.IsInfinity(MaxDeficitMultiplier))
        {
            throw new ArgumentOutOfRangeException(nameof(MaxDeficitMultiplier), "MaxDeficitMultiplier must be >= 1.0.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(AgingThresholdSelections);
        if (AgingThresholdDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(AgingThresholdDuration), "AgingThresholdDuration must be positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxConsecutiveRealtimeSelections);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxTotalQueued);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxRegisteredQueues);
    }
}

/// <summary>
/// Diagnostic snapshot of a single fair scheduling queue managed by <see cref="DrrFairScheduler"/>.
/// </summary>
public readonly record struct FairQueueStats(
    FairQueueKey Key,
    int RouteKey,
    PriorityClass Priority,
    double Weight,
    int QueuedCount,
    long DeliveredCount,
    long DeliveredCost,
    double CurrentDeficit);

/// <summary>
/// Pure in-memory, low-allocation Hierarchical Deficit Round-Robin (DRR) fair scheduler supporting:
/// <list type="bullet">
/// <item>Hierarchical queue keys <c>(TenantId, SolutionId, SpiderId, RunId, TaskClass, SourceId)</c> and fast integer <c>RouteKey</c> indexing.</item>
/// <item>Cost-normalized DRR quanta so mixed large-file and small-JSON workloads maintain balanced cost share without head-of-line blocking (P14).</item>
/// <item>Single-evaluation eligibility predicates so congested or rate-limited sources never block unrelated sibling queues.</item>
/// <item>Priority tiers with deterministic ageing boost (anti-starvation even when Realtime is blocked) and bounded realtime reserved share (Design 08 §4.3).</item>
/// <item>Queue lifecycle cleanup (<see cref="RemoveQueue(FairQueueKey)"/> and automatic idle empty bucket pruning) for 72h stability (P18).</item>
/// </list>
/// </summary>
public sealed class DrrFairScheduler : IScheduler
{
    private readonly DrrFairSchedulerOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _lock = new();

    private readonly Dictionary<int, QueueBucket> _bucketsByRoute = [];
    private readonly Dictionary<FairQueueKey, int> _routeByKey = [];
    private readonly List<QueueBucket>[] _activeTiers =
    [
        [], // Background (0)
        [], // Normal (1)
        [], // High (2)
        [], // Realtime (3)
    ];

    private readonly int[] _tierCursors = new int[4];
    private int _nextSyntheticRouteId = 1;
    private int _totalQueued;
    private long _selectionSequence;
    private long _selectionEvalStamp;
    private int _consecutiveRealtimeSelections;

    /// <summary>Initializes a new <see cref="DrrFairScheduler"/>.</summary>
    public DrrFairScheduler(DrrFairSchedulerOptions? options = null, TimeProvider? timeProvider = null)
    {
        _options = options ?? new DrrFairSchedulerOptions();
        _options.Validate();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the active scheduler options.</summary>
    public DrrFairSchedulerOptions Options => _options;

    /// <summary>Gets the total number of queued descriptors across all active queues.</summary>
    public int TotalQueuedCount
    {
        get
        {
            lock (_lock)
            {
                return _totalQueued;
            }
        }
    }

    /// <summary>Gets the number of non-empty active scheduling queues.</summary>
    public int ActiveQueueCount
    {
        get
        {
            lock (_lock)
            {
                return _activeTiers[0].Count + _activeTiers[1].Count + _activeTiers[2].Count + _activeTiers[3].Count;
            }
        }
    }

    /// <summary>Gets the total number of currently registered queue buckets (active plus idle empty).</summary>
    public int RegisteredQueueCount
    {
        get
        {
            lock (_lock)
            {
                return _bucketsByRoute.Count;
            }
        }
    }

    /// <summary>
    /// Registers or configures a hierarchical <see cref="FairQueueKey"/> with weight and default priority,
    /// returning its stable <c>RouteKey</c>. Rejects colliding explicit route keys bound to a different queue identity.
    /// </summary>
    public int RegisterQueue(
        FairQueueKey key,
        double weight = 1.0,
        PriorityClass priority = PriorityClass.Normal,
        int? explicitRouteKey = null)
    {
        ValidateWeight(weight);
        lock (_lock)
        {
            var bucket = GetOrCreateBucketLocked(key, explicitRouteKey, priority);
            bucket.Weight = weight;
            MoveBucketPriorityLocked(bucket, priority);
            return bucket.RouteKey;
        }
    }

    /// <summary>Removes a registered queue by <see cref="FairQueueKey"/>, reclaiming bucket memory cleanly (P18).</summary>
    public bool RemoveQueue(FairQueueKey key)
    {
        lock (_lock)
        {
            if (!_routeByKey.TryGetValue(key, out var routeKey))
            {
                return false;
            }

            return RemoveQueueByRouteLocked(routeKey);
        }
    }

    /// <summary>Removes a registered queue by integer <paramref name="routeKey"/>, reclaiming bucket memory cleanly (P18).</summary>
    public bool RemoveQueue(int routeKey)
    {
        lock (_lock)
        {
            return RemoveQueueByRouteLocked(routeKey);
        }
    }

    /// <summary>Removes all idle empty queue buckets, returning the count removed (P18).</summary>
    public int PruneIdleQueues()
    {
        lock (_lock)
        {
            return PruneIdleEmptyBucketsLocked();
        }
    }

    /// <summary>Enqueues a compact <see cref="TaskDescriptor"/> into the specified hierarchical queue.</summary>
    public bool Enqueue(FairQueueKey key, in TaskDescriptor descriptor, long estimatedCost = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(estimatedCost);
        var nowTs = _timeProvider.GetTimestamp();

        lock (_lock)
        {
            if (_totalQueued >= _options.MaxTotalQueued)
            {
                return false;
            }

            var bucket = GetOrCreateBucketLocked(key, explicitRouteKey: null, descriptor.Priority);
            EnqueueIntoBucketLocked(bucket, in descriptor, estimatedCost, nowTs);
            return true;
        }
    }

    /// <summary>Enqueues a compact <see cref="TaskDescriptor"/> directly by its <see cref="TaskDescriptor.RouteKey"/>.</summary>
    public bool Enqueue(in TaskDescriptor descriptor, long estimatedCost = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(estimatedCost);
        var nowTs = _timeProvider.GetTimestamp();

        lock (_lock)
        {
            if (_totalQueued >= _options.MaxTotalQueued)
            {
                return false;
            }

            var bucket = GetOrCreateBucketByRouteLocked(descriptor.RouteKey, descriptor.Priority);
            EnqueueIntoBucketLocked(bucket, in descriptor, estimatedCost, nowTs);
            return true;
        }
    }

    /// <summary>Updates the DRR scheduling weight of the queue identified by <paramref name="key"/> in O(1).</summary>
    public void UpdateWeight(FairQueueKey key, double weight)
    {
        ValidateWeight(weight);
        lock (_lock)
        {
            var bucket = GetOrCreateBucketLocked(key, explicitRouteKey: null, PriorityClass.Normal);
            bucket.Weight = weight;
        }
    }

    /// <summary>Updates the DRR scheduling weight of the queue identified by <paramref name="routeKey"/> in O(1).</summary>
    public void UpdateWeight(int routeKey, double weight)
    {
        ValidateWeight(weight);
        lock (_lock)
        {
            var bucket = GetOrCreateBucketByRouteLocked(routeKey, PriorityClass.Normal);
            bucket.Weight = weight;
        }
    }

    /// <summary>
    /// Selects and dequeues the next eligible descriptor honoring hierarchical DRR weights, estimated cost normalization,
    /// non-HoL-blocking single-evaluation eligibility checks, priority ageing, and realtime reserved share.
    /// </summary>
    public bool TrySelectNext(
        Func<FairQueueKey, TaskDescriptor, bool>? isEligible,
        out TaskDescriptor descriptor,
        out FairQueueKey selectedKey)
    {
        lock (_lock)
        {
            return TrySelectNextCoreLocked(isEligible, routePredicate: null, out descriptor, out selectedKey);
        }
    }

    /// <summary>
    /// Low-allocation hot-path overload selecting the next eligible descriptor using an integer route-key predicate (P02).
    /// </summary>
    public bool TrySelectNext(
        Func<int, TaskDescriptor, bool>? isRouteEligible,
        out TaskDescriptor descriptor)
    {
        lock (_lock)
        {
            return TrySelectNextCoreLocked(keyPredicate: null, isRouteEligible, out descriptor, out _);
        }
    }

    /// <summary>Returns point-in-time scheduling stats for <paramref name="key"/>, or <see langword="null"/> if unregistered.</summary>
    public FairQueueStats? GetQueueStats(FairQueueKey key)
    {
        lock (_lock)
        {
            if (_routeByKey.TryGetValue(key, out var routeKey) &&
                _bucketsByRoute.TryGetValue(routeKey, out var bucket))
            {
                return bucket.ToStats();
            }

            return null;
        }
    }

    /// <summary>Returns point-in-time scheduling stats for all registered queues.</summary>
    public IReadOnlyList<FairQueueStats> GetAllQueueStats()
    {
        lock (_lock)
        {
            var arr = new FairQueueStats[_bucketsByRoute.Count];
            var idx = 0;
            foreach (var bucket in _bucketsByRoute.Values)
            {
                arr[idx++] = bucket.ToStats();
            }

            return Array.AsReadOnly(arr);
        }
    }

    /// <inheritdoc />
    public ValueTask ScheduleAsync(TaskDescriptor descriptor, long estimatedCost = 1, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!Enqueue(in descriptor, estimatedCost))
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"DrrFairScheduler reached bounded queue capacity ({_options.MaxTotalQueued})."));
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<TaskDescriptor?> TryDequeueNextAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return TrySelectNext(isRouteEligible: null, out var descriptor)
            ? ValueTask.FromResult<TaskDescriptor?>(descriptor)
            : ValueTask.FromResult<TaskDescriptor?>(null);
    }

    /// <inheritdoc />
    public ValueTask UpdatePriorityAsync(int routeKey, PriorityClass priorityClass, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            var bucket = GetOrCreateBucketByRouteLocked(routeKey, priorityClass);
            MoveBucketPriorityLocked(bucket, priorityClass);
        }

        return ValueTask.CompletedTask;
    }

    private bool TrySelectNextCoreLocked(
        Func<FairQueueKey, TaskDescriptor, bool>? keyPredicate,
        Func<int, TaskDescriptor, bool>? routePredicate,
        out TaskDescriptor descriptor,
        out FairQueueKey selectedKey)
    {
        descriptor = default;
        selectedKey = default;
        if (_totalQueued == 0)
        {
            return false;
        }

        // Advance per-call memoization stamp so isEligible is evaluated at most ONCE per bucket per selection call (WP03-08).
        if (keyPredicate is not null || routePredicate is not null)
        {
            _selectionEvalStamp++;
        }

        var hasBatchQueues = _activeTiers[2].Count > 0 || _activeTiers[1].Count > 0 || _activeTiers[0].Count > 0;
        var deferRealtimeForBatchShare =
            hasBatchQueues &&
            _consecutiveRealtimeSelections >= _options.MaxConsecutiveRealtimeSelections;

        // Step 1: Try eligible Realtime FIRST when not deferred for batch share.
        if (!deferRealtimeForBatchShare &&
            TrySelectFromTierLocked((int)PriorityClass.Realtime, keyPredicate, routePredicate, out descriptor, out selectedKey))
        {
            _consecutiveRealtimeSelections++;
            return true;
        }

        // Step 2: Realtime either empty, deferred, OR all Realtime queues currently blocked (ineligible).
        // Evaluate aged lower-priority candidates BEFORE High/Normal/Background so a blocked Realtime queue
        // can NEVER permanently suppress ageing (WP03-08)!
        var agedCandidate = FindOldestAgedEligibleBucketLocked(keyPredicate, routePredicate);
        if (agedCandidate is not null && TryDequeueFromBucketWithCreditAdvanceLocked(agedCandidate, out descriptor))
        {
            selectedKey = agedCandidate.Key;
            _consecutiveRealtimeSelections = 0;
            return true;
        }

        // Step 3: Walk batch tiers from High -> Normal -> Background.
        for (var tier = (int)PriorityClass.High; tier >= (int)PriorityClass.Background; tier--)
        {
            if (TrySelectFromTierLocked(tier, keyPredicate, routePredicate, out descriptor, out selectedKey))
            {
                _consecutiveRealtimeSelections = 0;
                return true;
            }
        }

        // Step 4: If batch tiers were all blocked while Realtime was deferred, serve Realtime immediately.
        if (deferRealtimeForBatchShare &&
            TrySelectFromTierLocked((int)PriorityClass.Realtime, keyPredicate, routePredicate, out descriptor, out selectedKey))
        {
            _consecutiveRealtimeSelections++;
            return true;
        }

        return false;
    }

    private QueueBucket? FindOldestAgedEligibleBucketLocked(
        Func<FairQueueKey, TaskDescriptor, bool>? keyPredicate,
        Func<int, TaskDescriptor, bool>? routePredicate)
    {
        QueueBucket? best = null;
        long bestAgeSelections = -1;
        long nowTs = 0;
        var hasNowTs = false;

        // Only lower tiers (Background, Normal, High) need ageing promotion, and ONLY when a strictly higher tier has backlog!
        for (var tier = (int)PriorityClass.Background; tier <= (int)PriorityClass.High; tier++)
        {
            var list = _activeTiers[tier];
            if (list.Count == 0 || !HasHigherTierBacklog(tier))
            {
                continue;
            }

            if (!hasNowTs)
            {
                nowTs = _timeProvider.GetTimestamp();
                hasNowTs = true;
            }

            for (var i = 0; i < list.Count; i++)
            {
                var bucket = list[i];
                if (bucket.Items.Count == 0)
                {
                    continue;
                }

                var waitSelections = _selectionSequence - bucket.LastServedSelectionSeq;
                var head = bucket.Items.Peek();
                var waitDuration = _timeProvider.GetElapsedTime(head.EnqueuedTimestamp, nowTs);
                var isAged = waitSelections >= _options.AgingThresholdSelections ||
                             waitDuration >= _options.AgingThresholdDuration;
                if (!isAged)
                {
                    continue;
                }

                if (!IsBucketEligibleLocked(bucket, head.Descriptor, keyPredicate, routePredicate))
                {
                    continue;
                }

                if (best is null || waitSelections > bestAgeSelections)
                {
                    best = bucket;
                    bestAgeSelections = waitSelections;
                }
            }
        }

        return best;
    }

    private bool HasHigherTierBacklog(int tier)
    {
        for (var t = tier + 1; t <= (int)PriorityClass.Realtime; t++)
        {
            if (_activeTiers[t].Count > 0)
            {
                return true;
            }
        }

        return false;
    }

    private bool TrySelectFromTierLocked(
        int tier,
        Func<FairQueueKey, TaskDescriptor, bool>? keyPredicate,
        Func<int, TaskDescriptor, bool>? routePredicate,
        out TaskDescriptor descriptor,
        out FairQueueKey selectedKey)
    {
        descriptor = default;
        selectedKey = default;

        var list = _activeTiers[tier];
        var count = list.Count;
        if (count == 0)
        {
            return false;
        }

        var cursor = _tierCursors[tier] % count;

        // Pass 0: Finish any remaining buckets in the CURRENT DRR round that already hold active round credit
        // (prevents unselected buckets from Pass 2 receiving a free double quantum, WP03-08).
        for (var checkedCount = 0; checkedCount < count; checkedCount++)
        {
            var bucket = list[cursor];
            if (!bucket.HasActiveRoundCredit)
            {
                break;
            }

            var head = bucket.Items.Peek();
            if (!IsBucketEligibleLocked(bucket, head.Descriptor, keyPredicate, routePredicate))
            {
                // Skip blocked bucket without consuming its credit; advance cursor to inspect sibling buckets.
                cursor = (cursor + 1) % count;
                continue;
            }

            if (bucket.Deficit + 1e-9 >= head.EstimatedCost)
            {
                DequeueHeadFromBucketLocked(bucket, tier, cursor, out descriptor);
                selectedKey = bucket.Key;
                return true;
            }

            // Finished its current round without enough deficit -> clear active credit and advance round cursor.
            bucket.HasActiveRoundCredit = false;
            cursor = (cursor + 1) % count;
        }

        // Pass 1: Standard DRR round starting at updated cursor (every eligible bucket receives 1 round of quantum).
        var anyEligible = false;
        var minAdditionalRounds = double.PositiveInfinity;

        for (var scanned = 0; scanned < count; scanned++)
        {
            var idx = (cursor + scanned) % count;
            var bucket = list[idx];
            var head = bucket.Items.Peek();

            if (!IsBucketEligibleLocked(bucket, head.Descriptor, keyPredicate, routePredicate))
            {
                continue;
            }

            anyEligible = true;
            var quantum = ComputeQuantum(bucket);
            if (!bucket.HasActiveRoundCredit)
            {
                var maxDeficit = Math.Max(head.EstimatedCost, quantum * _options.MaxDeficitMultiplier);
                bucket.Deficit = Math.Min(maxDeficit, bucket.Deficit + quantum);
                bucket.HasActiveRoundCredit = true;
            }

            if (bucket.Deficit + 1e-9 >= head.EstimatedCost)
            {
                DequeueHeadFromBucketLocked(bucket, tier, idx, out descriptor);
                selectedKey = bucket.Key;
                return true;
            }

            bucket.HasActiveRoundCredit = false;
            var roundsNeeded = Math.Ceiling((head.EstimatedCost - bucket.Deficit) / quantum);
            if (roundsNeeded < minAdditionalRounds)
            {
                minAdditionalRounds = roundsNeeded;
            }
        }

        if (!anyEligible)
        {
            return false;
        }

        // Pass 2: All eligible queues had head items larger than 1 quantum.
        // Fast-forward ALL eligible buckets by the exact minimum integer rounds so cost ratios remain exact (P14, WP03-08).
        // Unselected eligible buckets retain HasActiveRoundCredit = true so they do NOT get a duplicate quantum on the next call!
        var advanceRounds = Math.Max(1.0, minAdditionalRounds);
        for (var scanned = 0; scanned < count; scanned++)
        {
            var idx = (cursor + scanned) % count;
            var bucket = list[idx];
            var head = bucket.Items.Peek();
            if (!IsBucketEligibleLocked(bucket, head.Descriptor, keyPredicate, routePredicate))
            {
                continue;
            }

            var quantum = ComputeQuantum(bucket);
            bucket.Deficit += quantum * advanceRounds;
            bucket.HasActiveRoundCredit = true;
        }

        for (var scanned = 0; scanned < count; scanned++)
        {
            var idx = (cursor + scanned) % count;
            var bucket = list[idx];
            var head = bucket.Items.Peek();
            if (!IsBucketEligibleLocked(bucket, head.Descriptor, keyPredicate, routePredicate))
            {
                continue;
            }

            if (bucket.Deficit + 1e-9 >= head.EstimatedCost)
            {
                DequeueHeadFromBucketLocked(bucket, tier, idx, out descriptor);
                selectedKey = bucket.Key;
                return true;
            }

            // Visited in the fast-forwarded round and still below head cost -> its turn in this round is done.
            bucket.HasActiveRoundCredit = false;
        }

        return false;
    }

    private bool TryDequeueFromBucketWithCreditAdvanceLocked(QueueBucket bucket, out TaskDescriptor descriptor)
    {
        var tier = (int)bucket.Priority;
        var list = _activeTiers[tier];
        var idx = list.IndexOf(bucket);
        if (idx < 0 || bucket.Items.Count == 0)
        {
            descriptor = default;
            return false;
        }

        var head = bucket.Items.Peek();
        if (bucket.Deficit < head.EstimatedCost)
        {
            bucket.Deficit = head.EstimatedCost;
        }

        DequeueHeadFromBucketLocked(bucket, tier, idx, out descriptor);
        return true;
    }

    private void DequeueHeadFromBucketLocked(
        QueueBucket bucket,
        int tier,
        int tierIndex,
        out TaskDescriptor descriptor)
    {
        var item = bucket.Items.Dequeue();
        _totalQueued--;
        _selectionSequence++;

        bucket.Deficit = Math.Max(0.0, bucket.Deficit - item.EstimatedCost);
        bucket.DeliveredCount++;
        bucket.DeliveredCost += item.EstimatedCost;
        bucket.LastServedSelectionSeq = _selectionSequence;

        var list = _activeTiers[tier];
        if (bucket.Items.Count == 0)
        {
            bucket.Deficit = 0.0;
            bucket.HasActiveRoundCredit = false;
            bucket.IsActive = false;
            list.RemoveAt(tierIndex);
            _tierCursors[tier] = list.Count == 0 ? 0 : tierIndex % list.Count;
        }
        else
        {
            var nextHead = bucket.Items.Peek();
            if (bucket.Deficit + 1e-9 >= nextHead.EstimatedCost)
            {
                // Keep serving from this queue while its current DRR quantum still covers the next item.
                _tierCursors[tier] = tierIndex;
            }
            else
            {
                bucket.HasActiveRoundCredit = false;
                _tierCursors[tier] = (tierIndex + 1) % list.Count;
            }
        }

        descriptor = item.Descriptor;
    }

    private void EnqueueIntoBucketLocked(QueueBucket bucket, in TaskDescriptor descriptor, long estimatedCost, long nowTs)
    {
        var wasEmpty = bucket.Items.Count == 0;
        bucket.Items.Enqueue(new ScheduledItem(descriptor, estimatedCost, nowTs));
        _totalQueued++;

        if (wasEmpty)
        {
            bucket.LastServedSelectionSeq = _selectionSequence;
            if (!bucket.IsActive)
            {
                bucket.IsActive = true;
                _activeTiers[(int)bucket.Priority].Add(bucket);
            }
        }
    }

    private QueueBucket GetOrCreateBucketLocked(FairQueueKey key, int? explicitRouteKey, PriorityClass initialPriority)
    {
        if (_routeByKey.TryGetValue(key, out var existingRoute) &&
            _bucketsByRoute.TryGetValue(existingRoute, out var existingBucket))
        {
            if (explicitRouteKey.HasValue && explicitRouteKey.Value != existingRoute)
            {
                throw new ArgumentException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Queue key is already registered with routeKey {existingRoute} and cannot be rebound to explicit routeKey {explicitRouteKey.Value}."),
                    nameof(explicitRouteKey));
            }

            return existingBucket;
        }

        if (explicitRouteKey.HasValue && _bucketsByRoute.ContainsKey(explicitRouteKey.Value))
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Explicit routeKey {explicitRouteKey.Value} is already assigned to a different FairQueueKey."),
                nameof(explicitRouteKey));
        }

        if (_bucketsByRoute.Count >= _options.MaxRegisteredQueues)
        {
            _ = PruneIdleEmptyBucketsLocked();
        }

        var routeKey = explicitRouteKey ?? key.ToRouteKey();
        if (!explicitRouteKey.HasValue)
        {
            while (_bucketsByRoute.ContainsKey(routeKey))
            {
                routeKey = unchecked(routeKey + 1);
                if (routeKey == 0)
                {
                    routeKey = _nextSyntheticRouteId++;
                }
            }
        }

        var bucket = new QueueBucket(key, routeKey, initialPriority);
        _bucketsByRoute[routeKey] = bucket;
        _routeByKey[key] = routeKey;
        return bucket;
    }

    private QueueBucket GetOrCreateBucketByRouteLocked(int routeKey, PriorityClass initialPriority)
    {
        if (_bucketsByRoute.TryGetValue(routeKey, out var existing))
        {
            return existing;
        }

        if (_bucketsByRoute.Count >= _options.MaxRegisteredQueues)
        {
            _ = PruneIdleEmptyBucketsLocked();
        }

        var syntheticKey = new FairQueueKey(TaskClass: string.Create(CultureInfo.InvariantCulture, $"route-{routeKey}"));
        var bucket = new QueueBucket(syntheticKey, routeKey, initialPriority);
        _bucketsByRoute[routeKey] = bucket;
        _routeByKey[syntheticKey] = routeKey;
        return bucket;
    }

    private bool RemoveQueueByRouteLocked(int routeKey)
    {
        if (!_bucketsByRoute.Remove(routeKey, out var bucket))
        {
            return false;
        }

        _routeByKey.Remove(bucket.Key);
        if (bucket.Items.Count > 0)
        {
            _totalQueued = Math.Max(0, _totalQueued - bucket.Items.Count);
            bucket.Items.Clear();
        }

        if (bucket.IsActive)
        {
            var tier = (int)bucket.Priority;
            var list = _activeTiers[tier];
            var idx = list.IndexOf(bucket);
            if (idx >= 0)
            {
                list.RemoveAt(idx);
                AdjustCursorOnRemovalLocked(tier, idx, list.Count);
            }

            bucket.IsActive = false;
        }

        return true;
    }

    private int PruneIdleEmptyBucketsLocked()
    {
        List<QueueBucket>? idle = null;
        foreach (var bucket in _bucketsByRoute.Values)
        {
            if (!bucket.IsActive && bucket.Items.Count == 0)
            {
                idle ??= [];
                idle.Add(bucket);
            }
        }

        if (idle is null)
        {
            return 0;
        }

        for (var i = 0; i < idle.Count; i++)
        {
            var b = idle[i];
            _bucketsByRoute.Remove(b.RouteKey);
            _routeByKey.Remove(b.Key);
        }

        return idle.Count;
    }

    private void MoveBucketPriorityLocked(QueueBucket bucket, PriorityClass newPriority)
    {
        if (bucket.Priority == newPriority)
        {
            return;
        }

        if (bucket.IsActive)
        {
            var oldTier = (int)bucket.Priority;
            var oldList = _activeTiers[oldTier];
            var idx = oldList.IndexOf(bucket);
            if (idx >= 0)
            {
                oldList.RemoveAt(idx);
                AdjustCursorOnRemovalLocked(oldTier, idx, oldList.Count);
            }

            bucket.Priority = newPriority;
            _activeTiers[(int)newPriority].Add(bucket);
        }
        else
        {
            bucket.Priority = newPriority;
        }
    }

    private void AdjustCursorOnRemovalLocked(int tier, int removedIndex, int remainingCount)
    {
        if (remainingCount == 0)
        {
            _tierCursors[tier] = 0;
            return;
        }

        if (removedIndex < _tierCursors[tier])
        {
            _tierCursors[tier]--;
        }

        _tierCursors[tier] %= remainingCount;
    }

    private double ComputeQuantum(QueueBucket bucket) => Math.Max(1.0, _options.BaseQuantum * bucket.Weight);

    private bool IsBucketEligibleLocked(
        QueueBucket bucket,
        TaskDescriptor headDescriptor,
        Func<FairQueueKey, TaskDescriptor, bool>? keyPredicate,
        Func<int, TaskDescriptor, bool>? routePredicate)
    {
        if (keyPredicate is null && routePredicate is null)
        {
            return true;
        }

        if (bucket.EligibilityEvalStamp == _selectionEvalStamp)
        {
            return bucket.LastEligibilityResult;
        }

        var result = keyPredicate is not null
            ? keyPredicate(bucket.Key, headDescriptor)
            : routePredicate!(bucket.RouteKey, headDescriptor);
        bucket.EligibilityEvalStamp = _selectionEvalStamp;
        bucket.LastEligibilityResult = result;
        return result;
    }

    private static void ValidateWeight(double weight)
    {
        if (weight <= 0.0 || double.IsNaN(weight) || double.IsInfinity(weight))
        {
            throw new ArgumentOutOfRangeException(nameof(weight), weight, "Queue weight must be a finite positive number.");
        }
    }

    private readonly record struct ScheduledItem(TaskDescriptor Descriptor, long EstimatedCost, long EnqueuedTimestamp);

    private sealed class QueueBucket(FairQueueKey key, int routeKey, PriorityClass priority)
    {
        public FairQueueKey Key { get; } = key;

        public int RouteKey { get; } = routeKey;

        public PriorityClass Priority { get; set; } = priority;

        public double Weight { get; set; } = 1.0;

        public double Deficit { get; set; }

        public bool HasActiveRoundCredit { get; set; }

        public bool IsActive { get; set; }

        public long LastServedSelectionSeq { get; set; }

        public long DeliveredCount { get; set; }

        public long DeliveredCost { get; set; }

        public long EligibilityEvalStamp { get; set; }

        public bool LastEligibilityResult { get; set; }

        public Queue<ScheduledItem> Items { get; } = new();

        public FairQueueStats ToStats() => new(
            Key,
            RouteKey,
            Priority,
            Weight,
            Items.Count,
            DeliveredCount,
            DeliveredCost,
            Deficit);
    }
}
