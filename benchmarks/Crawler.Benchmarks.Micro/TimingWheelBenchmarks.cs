using BenchmarkDotNet.Attributes;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Scheduling.Timing;

namespace Crawler.Benchmarks.Micro;

/// <summary>
/// Microbenchmarks for P17 (delay queue &amp; timing wheel) comparing <see cref="HierarchicalTimingWheel"/>
/// against BCL <see cref="PriorityQueue{TElement, TPriority}"/> across 10k and 100k scheduled items
/// plus simultaneous expiry bursts with zero per-task timers.
/// </summary>
[MemoryDiagnoser]
public class TimingWheelBenchmarks
{
    private const long TicksPerMillisecond = 10_000L; // 10 MHz synthetic monotonic clock

    private TaskDescriptor[] _descriptors = null!;
    private long[] _distributedDueOffsetsMs = null!;
    private DelayEntry[] _drainBuffer = null!;

    [Params(10_000, 100_000)]
    public int ItemCount { get; set; } = 10_000;

    [GlobalSetup]
    public void Setup()
    {
        _descriptors = new TaskDescriptor[ItemCount];
        _distributedDueOffsetsMs = new long[ItemCount];
        _drainBuffer = new DelayEntry[4096];

        var rng = new Random(17_001);
        for (var i = 0; i < ItemCount; i++)
        {
            _descriptors[i] = new TaskDescriptor(
                taskId: new GlobalTaskId(i + 1L),
                leaseEpoch: AttemptEpoch.Initial,
                bodyRefOrOrdinal: i,
                dueTicks: 0,
                routeKey: i % 100,
                flags: TaskDescriptorFlags.None,
                priorityClass: PriorityClass.Normal,
                partitionId: new PartitionId(i % 16));
            // Spread deadlines across [10ms, 60_000ms] covering L0 (1s) and L1 (60s) cascading buckets.
            _distributedDueOffsetsMs[i] = rng.Next(10, 60_001);
        }
    }

    [Benchmark]
    public int HierarchicalTimingWheel_Distributed_ScheduleAndDrain()
    {
        var clock = new BenchmarkManualTimeProvider();
        var wheel = new HierarchicalTimingWheel(clock, new HierarchicalTimingWheelOptions
        {
            BaseTickMilliseconds = 10,
            MaxPooledNodes = 16_384,
        });

        var baseTs = clock.GetTimestamp();
        for (var i = 0; i < ItemCount; i++)
        {
            wheel.ScheduleAtTimestamp(in _descriptors[i], baseTs + (_distributedDueOffsetsMs[i] * TicksPerMillisecond));
        }

        // Advance in 50ms steps across 60s horizon so L1->L0 cascade and L0 bucket drain execute realistically.
        var totalDrained = 0;
        var span = _drainBuffer.AsSpan();
        var horizonMs = 60_050L;
        for (var ms = 50L; ms <= horizonMs && totalDrained < ItemCount; ms += 50L)
        {
            var nowTs = baseTs + (ms * TicksPerMillisecond);
            clock.SetTimestamp(nowTs);
            while (true)
            {
                var drained = wheel.Advance(nowTs, span);
                totalDrained += drained;
                if (drained < span.Length)
                {
                    break;
                }
            }
        }

        if (totalDrained != ItemCount)
        {
            throw new InvalidOperationException($"Expected {ItemCount} expired items, drained {totalDrained}.");
        }

        return totalDrained;
    }

    [Benchmark(Baseline = true)]
    public int BclPriorityQueue_Distributed_ScheduleAndDrain()
    {
        var pq = new PriorityQueue<TaskDescriptor, long>(ItemCount);
        for (var i = 0; i < ItemCount; i++)
        {
            pq.Enqueue(_descriptors[i], _distributedDueOffsetsMs[i]);
        }

        var totalDrained = 0;
        long checksum = 0;
        for (var ms = 50L; ms <= 60_050L && pq.Count > 0; ms += 50L)
        {
            while (pq.TryPeek(out _, out var dueMs) && dueMs <= ms)
            {
                var desc = pq.Dequeue();
                checksum ^= desc.TaskId;
                totalDrained++;
            }
        }

        if (totalDrained != ItemCount)
        {
            throw new InvalidOperationException($"Expected {ItemCount} drained PQ items, got {totalDrained}.");
        }

        return totalDrained ^ (int)(checksum & 1L);
    }

    [Benchmark]
    public int HierarchicalTimingWheel_SimultaneousExpiryBurst()
    {
        var clock = new BenchmarkManualTimeProvider();
        var wheel = new HierarchicalTimingWheel(clock, new HierarchicalTimingWheelOptions
        {
            BaseTickMilliseconds = 10,
            MaxPooledNodes = 16_384,
        });

        var baseTs = clock.GetTimestamp();
        var burstDueTs = baseTs + (500L * TicksPerMillisecond);
        for (var i = 0; i < ItemCount; i++)
        {
            wheel.ScheduleAtTimestamp(in _descriptors[i], burstDueTs);
        }

        clock.SetTimestamp(burstDueTs);
        var totalDrained = 0;
        var span = _drainBuffer.AsSpan();
        while (totalDrained < ItemCount)
        {
            var drained = wheel.Advance(burstDueTs, span);
            if (drained == 0)
            {
                break;
            }

            totalDrained += drained;
        }

        if (totalDrained != ItemCount)
        {
            throw new InvalidOperationException($"Expected {ItemCount} burst items, drained {totalDrained}.");
        }

        return totalDrained;
    }

    [Benchmark]
    public int BclPriorityQueue_SimultaneousExpiryBurst()
    {
        var pq = new PriorityQueue<TaskDescriptor, long>(ItemCount);
        const long burstDueMs = 500L;
        for (var i = 0; i < ItemCount; i++)
        {
            pq.Enqueue(_descriptors[i], burstDueMs);
        }

        var totalDrained = 0;
        long checksum = 0;
        while (pq.TryPeek(out _, out var dueMs) && dueMs <= burstDueMs)
        {
            var desc = pq.Dequeue();
            checksum ^= desc.TaskId;
            totalDrained++;
        }

        if (totalDrained != ItemCount)
        {
            throw new InvalidOperationException($"Expected {ItemCount} burst PQ items, drained {totalDrained}.");
        }

        return totalDrained ^ (int)(checksum & 1L);
    }

    private sealed class BenchmarkManualTimeProvider : TimeProvider
    {
        private long _timestamp = 1_000_000L;

        public override long TimestampFrequency => 10_000_000L; // 10 MHz

        public override long GetTimestamp() => _timestamp;

        public void SetTimestamp(long timestamp) => _timestamp = timestamp;
    }
}
