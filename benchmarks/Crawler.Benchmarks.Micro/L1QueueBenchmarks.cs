using System.Runtime.CompilerServices;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Frontier.Queues;

namespace Crawler.Benchmarks.Micro;

/// <summary>
/// Microbenchmarks for P01 (L1 memory queue throughput) and P05 (compact 48-byte <see cref="TaskDescriptor"/> layout)
/// comparing <see cref="BoundedL1TaskQueue"/> against BCL <see cref="Channel{T}"/> across 1P/1C and MPMC topologies.
/// </summary>
[MemoryDiagnoser]
public class L1QueueBenchmarks
{
    private const int TryBatchCount = 1024;
    private const int AsyncBatchCount = 4096;

    private BoundedL1TaskQueue _spscL1Queue = null!;
    private Channel<TaskDescriptor> _spscChannel = null!;
    private BoundedL1TaskQueue _mpmcL1Queue = null!;
    private Channel<TaskDescriptor> _mpmcChannel = null!;
    private TaskDescriptor[] _descriptors = null!;

    /// <summary>Gets the exact unmanaged byte size of <see cref="TaskDescriptor"/> (must be &lt;= 48 bytes per P05).</summary>
    public static int DescriptorByteSize => Unsafe.SizeOf<TaskDescriptor>();

    [GlobalSetup]
    public void Setup()
    {
        if (DescriptorByteSize > 48)
        {
            throw new InvalidOperationException($"P05 violation: TaskDescriptor size is {DescriptorByteSize} bytes (> 48 bytes).");
        }

        _spscL1Queue = new BoundedL1TaskQueue(
            maxDescriptors: 8192,
            maxAccountedBytes: 8192L * DescriptorByteSize,
            singleReader: true,
            singleWriter: true);
        _spscChannel = Channel.CreateBounded<TaskDescriptor>(new BoundedChannelOptions(8192)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true,
            AllowSynchronousContinuations = false,
        });

        _mpmcL1Queue = new BoundedL1TaskQueue(
            maxDescriptors: 8192,
            maxAccountedBytes: 8192L * DescriptorByteSize,
            singleReader: false,
            singleWriter: false);
        _mpmcChannel = Channel.CreateBounded<TaskDescriptor>(new BoundedChannelOptions(8192)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });

        _descriptors = new TaskDescriptor[AsyncBatchCount];
        for (var i = 0; i < _descriptors.Length; i++)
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
        }
    }

    [Benchmark(OperationsPerInvoke = TryBatchCount)]
    public long BoundedL1Queue_1P1C_TryPairs()
    {
        long checksum = 0;
        var q = _spscL1Queue;
        var items = _descriptors;
        for (var i = 0; i < TryBatchCount; i++)
        {
            if (!q.TryEnqueue(in items[i]))
            {
                throw new InvalidOperationException("Unexpected TryEnqueue failure on non-full L1 queue.");
            }

            if (!q.TryDequeue(out var d))
            {
                throw new InvalidOperationException("Unexpected TryDequeue failure on non-empty L1 queue.");
            }

            checksum += d.TaskId;
        }

        return checksum;
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = TryBatchCount)]
    public long BclChannel_1P1C_TryPairs()
    {
        long checksum = 0;
        var writer = _spscChannel.Writer;
        var reader = _spscChannel.Reader;
        var items = _descriptors;
        for (var i = 0; i < TryBatchCount; i++)
        {
            if (!writer.TryWrite(items[i]))
            {
                throw new InvalidOperationException("Unexpected TryWrite failure on non-full Channel.");
            }

            if (!reader.TryRead(out var d))
            {
                throw new InvalidOperationException("Unexpected TryRead failure on non-empty Channel.");
            }

            checksum += d.TaskId;
        }

        return checksum;
    }

    [Benchmark(OperationsPerInvoke = AsyncBatchCount)]
    public async Task<long> BoundedL1Queue_1P1C_ConcurrentAsync()
    {
        var q = _spscL1Queue;
        var items = _descriptors;

        var producer = Task.Run(async () =>
        {
            for (var i = 0; i < AsyncBatchCount; i++)
            {
                await q.EnqueueAsync(items[i]).ConfigureAwait(false);
            }
        });

        var consumer = Task.Run(async () =>
        {
            long sum = 0;
            for (var i = 0; i < AsyncBatchCount; i++)
            {
                var item = await q.DequeueAsync().ConfigureAwait(false);
                sum += item.TaskId;
            }

            return sum;
        });

        await producer.ConfigureAwait(false);
        return await consumer.ConfigureAwait(false);
    }

    [Benchmark(OperationsPerInvoke = AsyncBatchCount)]
    public async Task<long> BclChannel_1P1C_ConcurrentAsync()
    {
        var writer = _spscChannel.Writer;
        var reader = _spscChannel.Reader;
        var items = _descriptors;

        var producer = Task.Run(async () =>
        {
            for (var i = 0; i < AsyncBatchCount; i++)
            {
                await writer.WriteAsync(items[i]).ConfigureAwait(false);
            }
        });

        var consumer = Task.Run(async () =>
        {
            long sum = 0;
            for (var i = 0; i < AsyncBatchCount; i++)
            {
                var item = await reader.ReadAsync().ConfigureAwait(false);
                sum += item.TaskId;
            }

            return sum;
        });

        await producer.ConfigureAwait(false);
        return await consumer.ConfigureAwait(false);
    }

    [Benchmark(OperationsPerInvoke = AsyncBatchCount)]
    public async Task<long> BoundedL1Queue_MPMC_4P4C()
    {
        const int workers = 4;
        const int perWorker = AsyncBatchCount / workers;
        var q = _mpmcL1Queue;
        var items = _descriptors;

        var producers = new Task[workers];
        var consumers = new Task<long>[workers];

        for (var w = 0; w < workers; w++)
        {
            var start = w * perWorker;
            producers[w] = Task.Run(async () =>
            {
                for (var i = 0; i < perWorker; i++)
                {
                    await q.EnqueueAsync(items[start + i]).ConfigureAwait(false);
                }
            });

            consumers[w] = Task.Run(async () =>
            {
                long sum = 0;
                for (var i = 0; i < perWorker; i++)
                {
                    var item = await q.DequeueAsync().ConfigureAwait(false);
                    sum += item.TaskId;
                }

                return sum;
            });
        }

        await Task.WhenAll(producers).ConfigureAwait(false);
        var sums = await Task.WhenAll(consumers).ConfigureAwait(false);
        long total = 0;
        for (var i = 0; i < sums.Length; i++)
        {
            total += sums[i];
        }

        return total;
    }

    [Benchmark(OperationsPerInvoke = AsyncBatchCount)]
    public async Task<long> BclChannel_MPMC_4P4C()
    {
        const int workers = 4;
        const int perWorker = AsyncBatchCount / workers;
        var writer = _mpmcChannel.Writer;
        var reader = _mpmcChannel.Reader;
        var items = _descriptors;

        var producers = new Task[workers];
        var consumers = new Task<long>[workers];

        for (var w = 0; w < workers; w++)
        {
            var start = w * perWorker;
            producers[w] = Task.Run(async () =>
            {
                for (var i = 0; i < perWorker; i++)
                {
                    await writer.WriteAsync(items[start + i]).ConfigureAwait(false);
                }
            });

            consumers[w] = Task.Run(async () =>
            {
                long sum = 0;
                for (var i = 0; i < perWorker; i++)
                {
                    var item = await reader.ReadAsync().ConfigureAwait(false);
                    sum += item.TaskId;
                }

                return sum;
            });
        }

        await Task.WhenAll(producers).ConfigureAwait(false);
        var sums = await Task.WhenAll(consumers).ConfigureAwait(false);
        long total = 0;
        for (var i = 0; i < sums.Length; i++)
        {
            total += sums[i];
        }

        return total;
    }
}
