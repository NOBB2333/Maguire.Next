using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Scheduling.Timing;

/// <summary>
/// Configuration options for <see cref="HierarchicalTimingWheel"/> (TECHNICAL-SPEC.md §8.3–§8.4, P17, P18).
/// </summary>
public sealed class HierarchicalTimingWheelOptions
{
    /// <summary>Gets or sets the base Level-0 tick duration in milliseconds (default 10ms; Level 0 = 10ms x 100 = 1s).</summary>
    public int BaseTickMilliseconds { get; init; } = 10;

    /// <summary>Gets or sets the number of buckets in Level 0 (default 100 -> 1s span at 10ms tick).</summary>
    public int Level0Buckets { get; init; } = 100;

    /// <summary>Gets or sets the number of buckets in Level 1 (default 60 -> 1m span at 1s tick).</summary>
    public int Level1Buckets { get; init; } = 60;

    /// <summary>Gets or sets the number of buckets in Level 2 (default 60 -> 1h span at 1m tick).</summary>
    public int Level2Buckets { get; init; } = 60;

    /// <summary>
    /// Gets or sets an optional maximum number of Level-0 ticks advanced in a single <see cref="HierarchicalTimingWheel.Advance(long, ICollection{DelayEntry}, int)"/> call
    /// for bounded catch-up when ticks lag (<c>0</c> = catch up fully up to <c>maxCount</c> output items; default <c>0</c>).
    /// </summary>
    public int MaxCatchUpTicksPerAdvance { get; init; }

    /// <summary>Gets or sets the maximum pooled node count retained for zero-churn scheduling (default 16,384).</summary>
    public int MaxPooledNodes { get; init; } = 16_384;

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(BaseTickMilliseconds);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Level0Buckets);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Level1Buckets);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Level2Buckets);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxCatchUpTicksPerAdvance);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxPooledNodes);
    }
}

/// <summary>
/// 3-level monotonic Hierarchical Timing Wheel with an exact sub-tick &amp; long-horizon <see cref="PriorityQueue{TElement, TPriority}"/>
/// implementing <see cref="IDelayQueue"/> with ZERO per-task <see cref="System.Threading.Timer"/> or <see cref="Task.Delay(TimeSpan)"/>
/// allocations (TECHNICAL-SPEC.md §8.3–§8.4, P17, P18):
/// <list type="bullet">
/// <item>Level 0: 10ms tick × 100 buckets (1s span)</item>
/// <item>Level 1: 1s tick × 60 buckets (1m span)</item>
/// <item>Level 2: 1m tick × 60 buckets (1h span)</item>
/// <item>Overflow &amp; exact sub-tick <see cref="PriorityQueue{TElement, TPriority}"/> with dead-ratio compaction</item>
/// <item>O(1) wheel insertion, O(1) lazy/intrusive cancellation via <see cref="DelayCancelToken"/>, and bounded batch catch-up on simultaneous-expiry bursts</item>
/// </list>
/// </summary>
public sealed class HierarchicalTimingWheel : IDelayQueue
{
    private const byte HeapNone = 0;
    private const byte HeapExact = 1;
    private const byte HeapOverflow = 2;
    private const int DeadHeapCompactionMinimum = 256;

    private readonly TimeProvider _timeProvider;
    private readonly HierarchicalTimingWheelOptions _options;
    private readonly Lock _lock = new();

    private readonly long _baseTimestamp;
    private readonly long _tick0Span;
    private readonly long _level0Size;
    private readonly long _level1TickSpan; // in tick0 units (default 100)
    private readonly long _level2TickSpan; // in tick0 units (default 6,000)
    private readonly long _wheelTotalTicks; // in tick0 units (default 360,000 = 1h)

    private readonly WheelBucket[] _level0;
    private readonly WheelBucket[] _level1;
    private readonly WheelBucket[] _level2;

    private readonly PriorityQueue<WheelNode, long> _overflowHeap = new();
    private readonly PriorityQueue<WheelNode, long> _exactReadyHeap = new();
    private readonly Dictionary<long, WheelNode> _activeNodes = [];
    private readonly Stack<WheelNode> _nodePool = new();

    private long _currentTick0;
    private long _nextEntryId;
    private int _count;
    private int _deadExactHeapCount;
    private int _deadOverflowHeapCount;

    /// <summary>
    /// Initializes a <see cref="HierarchicalTimingWheel"/> anchored to <paramref name="timeProvider"/>'s monotonic clock.
    /// </summary>
    public HierarchicalTimingWheel(
        TimeProvider? timeProvider = null,
        HierarchicalTimingWheelOptions? options = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _options = options ?? new HierarchicalTimingWheelOptions();
        _options.Validate();

        _baseTimestamp = _timeProvider.GetTimestamp();
        _tick0Span = Math.Max(1L, (long)Math.Round(_timeProvider.TimestampFrequency * (_options.BaseTickMilliseconds / 1000.0)));

        _level0Size = _options.Level0Buckets;
        _level1TickSpan = _level0Size;
        _level2TickSpan = checked(_level1TickSpan * _options.Level1Buckets);
        _wheelTotalTicks = checked(_level2TickSpan * _options.Level2Buckets);

        _level0 = CreateBuckets(_options.Level0Buckets);
        _level1 = CreateBuckets(_options.Level1Buckets);
        _level2 = CreateBuckets(_options.Level2Buckets);
    }

    /// <summary>Gets the active configuration options.</summary>
    public HierarchicalTimingWheelOptions Options => _options;

    /// <summary>Gets the current monotonic tick index (in Level-0 tick units since construction).</summary>
    public long CurrentTick0
    {
        get
        {
            lock (_lock)
            {
                return _currentTick0;
            }
        }
    }

    /// <summary>Gets the monotonic timestamp corresponding to the wheel's current tick cursor.</summary>
    public long CurrentTickTimestamp
    {
        get
        {
            lock (_lock)
            {
                return _baseTimestamp + (_currentTick0 * _tick0Span);
            }
        }
    }

    /// <inheritdoc />
    public int Count
    {
        get
        {
            lock (_lock)
            {
                return _count;
            }
        }
    }

    /// <summary>Gets the current internal entry count of the exact ready heap (diagnostic for dead-ratio compaction, P18).</summary>
    public int ExactHeapCount
    {
        get
        {
            lock (_lock)
            {
                return _exactReadyHeap.Count;
            }
        }
    }

    /// <summary>Gets the current internal entry count of the overflow heap (diagnostic for dead-ratio compaction, P18).</summary>
    public int OverflowHeapCount
    {
        get
        {
            lock (_lock)
            {
                return _overflowHeap.Count;
            }
        }
    }

    /// <inheritdoc />
    public DelayCancelToken Schedule(in TaskDescriptor descriptor, TimeSpan delay, long wallClockDueUtcTicks = 0)
    {
        var nowTs = _timeProvider.GetTimestamp();
        var clampedDelay = delay < TimeSpan.Zero ? TimeSpan.Zero : delay;
        long dueTimestamp;
        if (clampedDelay == TimeSpan.Zero)
        {
            dueTimestamp = nowTs;
        }
        else
        {
            // Guard against double->long overflow on extreme TimeSpan values such as TimeSpan.MaxValue (WP03-09).
            var rawTicks = clampedDelay.TotalSeconds * _timeProvider.TimestampFrequency;
            var maxDelta = long.MaxValue - nowTs;
            if (double.IsNaN(rawTicks) || double.IsInfinity(rawTicks) || rawTicks >= (double)maxDelta)
            {
                dueTimestamp = long.MaxValue;
            }
            else
            {
                var deltaTicks = (long)Math.Round(rawTicks);
                dueTimestamp = deltaTicks >= maxDelta ? long.MaxValue : nowTs + deltaTicks;
            }
        }

        return ScheduleAtTimestamp(in descriptor, dueTimestamp, wallClockDueUtcTicks);
    }

    /// <inheritdoc />
    public DelayCancelToken ScheduleAtTimestamp(in TaskDescriptor descriptor, long dueTimestamp, long wallClockDueUtcTicks = 0)
    {
        lock (_lock)
        {
            var entryId = ++_nextEntryId;
            var node = RentNode();
            node.EntryId = entryId;
            node.Descriptor = descriptor;
            node.DueTimestamp = dueTimestamp;
            node.WallClockDueUtcTicks = wallClockDueUtcTicks;
            node.Cancelled = false;
            node.HeapLocation = HeapNone;

            _activeNodes[entryId] = node;
            _count++;

            InsertNodeIntoWheelOrHeapLocked(node);
            return new DelayCancelToken(entryId);
        }
    }

    /// <inheritdoc />
    public bool Cancel(DelayCancelToken token)
    {
        if (!token.IsValid)
        {
            return false;
        }

        lock (_lock)
        {
            if (!_activeNodes.Remove(token.EntryId, out var node))
            {
                return false;
            }

            node.Cancelled = true;
            _count--;

            if (node.Bucket is not null)
            {
                node.Bucket.Remove(node);
                ReturnNode(node);
            }
            else if (node.HeapLocation == HeapExact)
            {
                _deadExactHeapCount++;
                if (_deadExactHeapCount >= DeadHeapCompactionMinimum &&
                    _deadExactHeapCount * 2 >= _exactReadyHeap.Count)
                {
                    CompactHeapLocked(_exactReadyHeap, HeapExact, ref _deadExactHeapCount);
                }
            }
            else if (node.HeapLocation == HeapOverflow)
            {
                _deadOverflowHeapCount++;
                if (_deadOverflowHeapCount >= DeadHeapCompactionMinimum &&
                    _deadOverflowHeapCount * 2 >= _overflowHeap.Count)
                {
                    CompactHeapLocked(_overflowHeap, HeapOverflow, ref _deadOverflowHeapCount);
                }
            }

            return true;
        }
    }

    /// <summary>
    /// Advances the wheel to the current monotonic timestamp of its configured <see cref="TimeProvider"/>.
    /// </summary>
    public int AdvanceNow(ICollection<DelayEntry> expiredOutput, int maxCount = int.MaxValue) =>
        Advance(_timeProvider.GetTimestamp(), expiredOutput, maxCount);

    /// <inheritdoc />
    public int Advance(long nowTimestamp, ICollection<DelayEntry> expiredOutput, int maxCount = int.MaxValue)
    {
        ArgumentNullException.ThrowIfNull(expiredOutput);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        lock (_lock)
        {
            return AdvanceCoreLocked(nowTimestamp, expiredOutput, spanOutput: default, useSpan: false, maxCount);
        }
    }

    /// <summary>
    /// Zero-allocation hot-path overload advancing the wheel and writing expired entries directly into <paramref name="expiredBuffer"/>.
    /// </summary>
    public int Advance(long nowTimestamp, Span<DelayEntry> expiredBuffer)
    {
        if (expiredBuffer.IsEmpty)
        {
            return 0;
        }

        lock (_lock)
        {
            return AdvanceCoreLocked(nowTimestamp, listOutput: null, expiredBuffer, useSpan: true, expiredBuffer.Length);
        }
    }

    /// <summary>
    /// Attempts to peek the true earliest pending deadline across the immediate ready heap, all wheel levels (L0/L1/L2),
    /// and the overflow heap (WP03-13).
    /// </summary>
    public bool TryPeekNextExactDueTimestamp(out long dueTimestamp)
    {
        lock (_lock)
        {
            if (_count == 0)
            {
                dueTimestamp = 0;
                return false;
            }

            var found = false;
            var earliest = long.MaxValue;

            DiscardCancelledFromHeapLocked(_exactReadyHeap, ref _deadExactHeapCount);
            if (_exactReadyHeap.TryPeek(out var readyNode, out _))
            {
                earliest = readyNode.DueTimestamp;
                found = true;
            }

            // Inspect ALL wheel levels (L0, L1, L2) because un-cascaded items in L1/L2 can precede newly inserted L0 items (WP03-R2-03).
            if (TryFindMinimumInLevelLocked(_level0, out var l0Min) && (!found || l0Min < earliest))
            {
                earliest = l0Min;
                found = true;
            }

            if (TryFindMinimumInLevelLocked(_level1, out var l1Min) && (!found || l1Min < earliest))
            {
                earliest = l1Min;
                found = true;
            }

            if (TryFindMinimumInLevelLocked(_level2, out var l2Min) && (!found || l2Min < earliest))
            {
                earliest = l2Min;
                found = true;
            }

            DiscardCancelledFromHeapLocked(_overflowHeap, ref _deadOverflowHeapCount);
            if (_overflowHeap.TryPeek(out var overflowNode, out _) && (!found || overflowNode.DueTimestamp < earliest))
            {
                earliest = overflowNode.DueTimestamp;
                found = true;
            }

            dueTimestamp = found ? earliest : 0;
            return found;
        }
    }

    private int AdvanceCoreLocked(
        long nowTimestamp,
        ICollection<DelayEntry>? listOutput,
        Span<DelayEntry> spanOutput,
        bool useSpan,
        int maxCount)
    {
        var emitted = 0;

        // Phase 1: Drain any already-ready exact entries whose DueTimestamp <= nowTimestamp (respecting maxCount).
        emitted += DrainExactReadyHeapLocked(nowTimestamp, listOutput, spanOutput, useSpan, maxCount, emitted);
        if (emitted >= maxCount)
        {
            return emitted;
        }

        var targetNowTick0 = FloorDiv(SafeSubtractBase(nowTimestamp), _tick0Span);
        if (targetNowTick0 <= _currentTick0)
        {
            return emitted;
        }

        var tickBudget = targetNowTick0 - _currentTick0;
        var hasBoundedCatchUp = _options.MaxCatchUpTicksPerAdvance > 0;

        // Fast full-horizon jump when unbounded catch-up leaps >= 1 full wheel rotation (1h):
        // every item inside L0/L1/L2 is strictly earlier than nowTimestamp!
        if (!hasBoundedCatchUp && tickBudget >= _wheelTotalTicks)
        {
            FlushAllWheelLevelsToExactHeapLocked();
            _currentTick0 = targetNowTick0;
            PromoteOverflowUpToHorizonLocked();
            emitted += DrainExactReadyHeapLocked(nowTimestamp, listOutput, spanOutput, useSpan, maxCount, emitted);
            return emitted;
        }

        var effectiveTargetTick0 = hasBoundedCatchUp && tickBudget > _options.MaxCatchUpTicksPerAdvance
            ? _currentTick0 + _options.MaxCatchUpTicksPerAdvance
            : targetNowTick0;

        // Phase 2: Advance tick-by-tick with cascading promotion (L2 -> L1 -> L0 -> exact/output).
        while (_currentTick0 < effectiveTargetTick0 && emitted < maxCount)
        {
            _currentTick0++;

            if (_currentTick0 % _level2TickSpan == 0)
            {
                var l2Idx = (int)((_currentTick0 / _level2TickSpan) % _options.Level2Buckets);
                CascadeBucketLocked(_level2[l2Idx]);
                PromoteOverflowUpToHorizonLocked();
            }

            if (_currentTick0 % _level1TickSpan == 0)
            {
                var l1Idx = (int)((_currentTick0 / _level1TickSpan) % _options.Level1Buckets);
                CascadeBucketLocked(_level1[l1Idx]);
            }

            var l0Idx = (int)(_currentTick0 % _level0Size);
            var bucket = _level0[l0Idx];
            var node = bucket.DetachAll();
            while (node is not null)
            {
                var next = node.Next;
                node.Prev = null;
                node.Next = null;
                node.Bucket = null;

                if (node.Cancelled)
                {
                    ReturnNode(node);
                }
                else if (node.DueTimestamp <= nowTimestamp && emitted < maxCount)
                {
                    EmitNodeLocked(node, listOutput, spanOutput, useSpan, emitted);
                    emitted++;
                }
                else
                {
                    EnqueueExactHeapLocked(node);
                }

                node = next;
            }
        }

        // Phase 3: Drain any due entries moved into _exactReadyHeap during cascade/promotion.
        if (emitted < maxCount)
        {
            emitted += DrainExactReadyHeapLocked(nowTimestamp, listOutput, spanOutput, useSpan, maxCount, emitted);
        }

        return emitted;
    }

    private void InsertNodeIntoWheelOrHeapLocked(WheelNode node)
    {
        var targetTick0 = FloorDiv(SafeSubtractBase(node.DueTimestamp), _tick0Span);
        if (targetTick0 <= _currentTick0)
        {
            EnqueueExactHeapLocked(node);
            return;
        }

        var ticksAhead = targetTick0 - _currentTick0;
        if (ticksAhead < _level0Size)
        {
            var idx = (int)(targetTick0 % _level0Size);
            node.HeapLocation = HeapNone;
            _level0[idx].AddLast(node);
            return;
        }

        var targetTick1 = targetTick0 / _level1TickSpan;
        var currentTick1 = _currentTick0 / _level1TickSpan;
        if (targetTick1 - currentTick1 < _options.Level1Buckets)
        {
            var idx = (int)(targetTick1 % _options.Level1Buckets);
            node.HeapLocation = HeapNone;
            _level1[idx].AddLast(node);
            return;
        }

        var targetTick2 = targetTick0 / _level2TickSpan;
        var currentTick2 = _currentTick0 / _level2TickSpan;
        if (targetTick2 - currentTick2 < _options.Level2Buckets)
        {
            var idx = (int)(targetTick2 % _options.Level2Buckets);
            node.HeapLocation = HeapNone;
            _level2[idx].AddLast(node);
            return;
        }

        EnqueueOverflowHeapLocked(node);
    }

    private void CascadeBucketLocked(WheelBucket bucket)
    {
        var node = bucket.DetachAll();
        while (node is not null)
        {
            var next = node.Next;
            node.Prev = null;
            node.Next = null;
            node.Bucket = null;

            if (node.Cancelled)
            {
                ReturnNode(node);
            }
            else
            {
                InsertNodeIntoWheelOrHeapLocked(node);
            }

            node = next;
        }
    }

    private void PromoteOverflowUpToHorizonLocked()
    {
        var horizonTick2 = (_currentTick0 / _level2TickSpan) + _options.Level2Buckets;
        var horizonDelta = horizonTick2 * _level2TickSpan * _tick0Span;
        var horizonTimestamp = horizonDelta >= long.MaxValue - _baseTimestamp
            ? long.MaxValue
            : _baseTimestamp + horizonDelta;

        while (_overflowHeap.TryPeek(out var node, out var dueTs))
        {
            if (node.Cancelled)
            {
                _overflowHeap.Dequeue();
                node.HeapLocation = HeapNone;
                if (_deadOverflowHeapCount > 0)
                {
                    _deadOverflowHeapCount--;
                }

                ReturnNode(node);
                continue;
            }

            if (dueTs >= horizonTimestamp)
            {
                break;
            }

            _overflowHeap.Dequeue();
            node.HeapLocation = HeapNone;
            InsertNodeIntoWheelOrHeapLocked(node);
        }
    }

    private void FlushAllWheelLevelsToExactHeapLocked()
    {
        FlushLevelToExactHeapLocked(_level0);
        FlushLevelToExactHeapLocked(_level1);
        FlushLevelToExactHeapLocked(_level2);
    }

    private void FlushLevelToExactHeapLocked(WheelBucket[] level)
    {
        for (var i = 0; i < level.Length; i++)
        {
            var node = level[i].DetachAll();
            while (node is not null)
            {
                var next = node.Next;
                node.Prev = null;
                node.Next = null;
                node.Bucket = null;

                if (node.Cancelled)
                {
                    ReturnNode(node);
                }
                else
                {
                    EnqueueExactHeapLocked(node);
                }

                node = next;
            }
        }
    }

    private int DrainExactReadyHeapLocked(
        long nowTimestamp,
        ICollection<DelayEntry>? listOutput,
        Span<DelayEntry> spanOutput,
        bool useSpan,
        int maxCount,
        int currentEmitted)
    {
        var added = 0;
        while ((currentEmitted + added) < maxCount && _exactReadyHeap.TryPeek(out var node, out var dueTs))
        {
            if (node.Cancelled)
            {
                _exactReadyHeap.Dequeue();
                node.HeapLocation = HeapNone;
                if (_deadExactHeapCount > 0)
                {
                    _deadExactHeapCount--;
                }

                ReturnNode(node);
                continue;
            }

            if (dueTs > nowTimestamp)
            {
                break;
            }

            _exactReadyHeap.Dequeue();
            node.HeapLocation = HeapNone;
            EmitNodeLocked(node, listOutput, spanOutput, useSpan, currentEmitted + added);
            added++;
        }

        return added;
    }

    private void EmitNodeLocked(
        WheelNode node,
        ICollection<DelayEntry>? listOutput,
        Span<DelayEntry> spanOutput,
        bool useSpan,
        int outputIndex)
    {
        _activeNodes.Remove(node.EntryId);
        _count--;

        var entry = new DelayEntry(
            node.EntryId,
            node.Descriptor,
            node.DueTimestamp,
            node.WallClockDueUtcTicks);

        if (useSpan)
        {
            spanOutput[outputIndex] = entry;
        }
        else
        {
            listOutput!.Add(entry);
        }

        ReturnNode(node);
    }

    private void EnqueueExactHeapLocked(WheelNode node)
    {
        node.HeapLocation = HeapExact;
        _exactReadyHeap.Enqueue(node, node.DueTimestamp);
    }

    private void EnqueueOverflowHeapLocked(WheelNode node)
    {
        node.HeapLocation = HeapOverflow;
        _overflowHeap.Enqueue(node, node.DueTimestamp);
    }

    private void DiscardCancelledFromHeapLocked(PriorityQueue<WheelNode, long> heap, ref int deadCount)
    {
        while (heap.TryPeek(out var node, out _) && node.Cancelled)
        {
            heap.Dequeue();
            node.HeapLocation = HeapNone;
            if (deadCount > 0)
            {
                deadCount--;
            }

            ReturnNode(node);
        }
    }

    private void CompactHeapLocked(PriorityQueue<WheelNode, long> heap, byte locationTag, ref int deadCount)
    {
        var live = new List<WheelNode>(Math.Max(0, heap.Count - deadCount));
        while (heap.TryDequeue(out var node, out _))
        {
            node.HeapLocation = HeapNone;
            if (node.Cancelled)
            {
                ReturnNode(node);
            }
            else
            {
                live.Add(node);
            }
        }

        deadCount = 0;
        for (var i = 0; i < live.Count; i++)
        {
            var n = live[i];
            n.HeapLocation = locationTag;
            heap.Enqueue(n, n.DueTimestamp);
        }
    }

    private static bool TryFindMinimumInLevelLocked(WheelBucket[] level, out long minTimestamp)
    {
        var found = false;
        minTimestamp = long.MaxValue;
        for (var i = 0; i < level.Length; i++)
        {
            var node = level[i].Head;
            while (node is not null)
            {
                if (!node.Cancelled && (!found || node.DueTimestamp < minTimestamp))
                {
                    minTimestamp = node.DueTimestamp;
                    found = true;
                }

                node = node.Next;
            }
        }

        return found;
    }

    private long SafeSubtractBase(long timestamp) =>
        _baseTimestamp < 0 && timestamp > long.MaxValue + _baseTimestamp
            ? long.MaxValue
            : timestamp - _baseTimestamp;

    private WheelNode RentNode() => _nodePool.Count > 0 ? _nodePool.Pop() : new WheelNode();

    private void ReturnNode(WheelNode node)
    {
        if (_nodePool.Count >= _options.MaxPooledNodes)
        {
            return;
        }

        node.Reset();
        _nodePool.Push(node);
    }

    private static WheelBucket[] CreateBuckets(int count)
    {
        var arr = new WheelBucket[count];
        for (var i = 0; i < count; i++)
        {
            arr[i] = new WheelBucket();
        }

        return arr;
    }

    private static long FloorDiv(long numerator, long denominator)
    {
        var q = numerator / denominator;
        var r = numerator % denominator;
        if (r != 0 && ((numerator < 0) != (denominator < 0)))
        {
            q--;
        }

        return q;
    }

    private sealed class WheelBucket
    {
        private WheelNode? _head;
        private WheelNode? _tail;

        public WheelNode? Head => _head;

        public void AddLast(WheelNode node)
        {
            node.Bucket = this;
            node.Prev = _tail;
            node.Next = null;

            if (_tail is not null)
            {
                _tail.Next = node;
            }
            else
            {
                _head = node;
            }

            _tail = node;
        }

        public void Remove(WheelNode node)
        {
            if (node.Prev is not null)
            {
                node.Prev.Next = node.Next;
            }
            else
            {
                _head = node.Next;
            }

            if (node.Next is not null)
            {
                node.Next.Prev = node.Prev;
            }
            else
            {
                _tail = node.Prev;
            }

            node.Prev = null;
            node.Next = null;
            node.Bucket = null;
        }

        public WheelNode? DetachAll()
        {
            var head = _head;
            _head = null;
            _tail = null;
            return head;
        }
    }

    private sealed class WheelNode
    {
        public long EntryId;
        public TaskDescriptor Descriptor;
        public long DueTimestamp;
        public long WallClockDueUtcTicks;
        public bool Cancelled;
        public byte HeapLocation;
        public WheelBucket? Bucket;
        public WheelNode? Prev;
        public WheelNode? Next;

        public void Reset()
        {
            EntryId = 0;
            Descriptor = default;
            DueTimestamp = 0;
            WallClockDueUtcTicks = 0;
            Cancelled = false;
            HeapLocation = HeapNone;
            Bucket = null;
            Prev = null;
            Next = null;
        }
    }
}
