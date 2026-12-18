using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.Queues;

/// <summary>
/// Dual-bounded L1 ready queue backed by <see cref="Channel{T}"/> holding compact 48-byte <see cref="TaskDescriptor"/> values.
/// Strictly enforces BOTH <see cref="Capacity"/> (descriptor count) AND <see cref="MaxAccountedBytes"/> (memory budget),
/// releases slots and byte credits immediately upon dequeue, and never performs full-list shifting or deep cloning
/// (TECHNICAL-SPEC.md §7.1, §7.5, P01, P05).
/// </summary>
public sealed class BoundedL1TaskQueue : IReadyQueue
{
    private readonly Channel<QueuedDescriptor> _channel;
    private readonly Lock _budgetSync = new();
    private readonly LinkedList<ByteBudgetWaiter> _waiters = new();
    private long _accountedBytes;
    private bool _completed;

    /// <summary>
    /// Initializes a new dual-bounded <see cref="BoundedL1TaskQueue"/>.
    /// </summary>
    /// <param name="maxDescriptors">Hard maximum descriptor count (&gt; 0).</param>
    /// <param name="maxAccountedBytes">Hard maximum accounted bytes across queued items (defaults to <c>maxDescriptors * sizeof(TaskDescriptor)</c>).</param>
    /// <param name="singleReader">Optional channel optimization hint when a single consumer reads from the queue.</param>
    /// <param name="singleWriter">Optional channel optimization hint when a single producer writes to the queue.</param>
    public BoundedL1TaskQueue(
        int maxDescriptors,
        long? maxAccountedBytes = null,
        bool singleReader = false,
        bool singleWriter = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxDescriptors);

        var defaultBytes = checked((long)maxDescriptors * DescriptorByteSize);
        var resolvedMaxBytes = maxAccountedBytes ?? defaultBytes;
        if (resolvedMaxBytes < DescriptorByteSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxAccountedBytes),
                resolvedMaxBytes,
                $"MaxAccountedBytes must be at least {DescriptorByteSize} bytes.");
        }

        Capacity = maxDescriptors;
        MaxAccountedBytes = resolvedMaxBytes;
        _channel = Channel.CreateBounded<QueuedDescriptor>(new BoundedChannelOptions(maxDescriptors)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = singleReader,
            SingleWriter = singleWriter,
            AllowSynchronousContinuations = false,
        });
    }

    /// <summary>Gets the exact byte size of a single compact <see cref="TaskDescriptor"/>.</summary>
    public static int DescriptorByteSize => Unsafe.SizeOf<TaskDescriptor>();

    /// <inheritdoc />
    public int Capacity { get; }

    /// <summary>Gets the hard maximum accounted byte budget across queued descriptors.</summary>
    public long MaxAccountedBytes { get; }

    /// <inheritdoc />
    public int Count => _channel.Reader.Count;

    /// <summary>Gets the current accounted bytes held by queued descriptors and reserved in-flight writes.</summary>
    public long AccountedBytes => Volatile.Read(ref _accountedBytes);

    /// <summary>Gets a value indicating whether the queue has been marked complete for writes.</summary>
    public bool IsCompleted
    {
        get
        {
            using (_budgetSync.EnterScope())
            {
                return _completed;
            }
        }
    }

    /// <inheritdoc />
    public ValueTask EnqueueAsync(TaskDescriptor descriptor, CancellationToken ct = default) =>
        EnqueueAsync(descriptor, DescriptorByteSize, ct);

    /// <summary>
    /// Enqueues <paramref name="descriptor"/> with explicit sidecar byte accounting, applying backpressure until both
    /// descriptor slot and byte budget are available.
    /// </summary>
    public async ValueTask EnqueueAsync(TaskDescriptor descriptor, int accountedBytes, CancellationToken ct = default)
    {
        ValidateAccountedBytes(accountedBytes);

        await ReserveBytesAsync(accountedBytes, ct).ConfigureAwait(false);
        try
        {
            await _channel.Writer.WriteAsync(new QueuedDescriptor(descriptor, accountedBytes), ct).ConfigureAwait(false);
        }
        catch
        {
            ReleaseBytes(accountedBytes);
            throw;
        }
    }

    /// <inheritdoc />
    public bool TryEnqueue(in TaskDescriptor descriptor) =>
        TryEnqueue(in descriptor, DescriptorByteSize);

    /// <summary>
    /// Attempts to enqueue <paramref name="descriptor"/> with explicit sidecar byte accounting without blocking.
    /// </summary>
    public bool TryEnqueue(in TaskDescriptor descriptor, int accountedBytes)
    {
        ValidateAccountedBytes(accountedBytes);

        if (!TryReserveBytes(accountedBytes))
        {
            return false;
        }

        if (_channel.Writer.TryWrite(new QueuedDescriptor(descriptor, accountedBytes)))
        {
            return true;
        }

        ReleaseBytes(accountedBytes);
        return false;
    }

    /// <inheritdoc />
    public async ValueTask<TaskDescriptor> DequeueAsync(CancellationToken ct = default)
    {
        var item = await _channel.Reader.ReadAsync(ct).ConfigureAwait(false);
        ReleaseBytes(item.AccountedBytes);
        return item.Descriptor;
    }

    /// <inheritdoc />
    public bool TryDequeue(out TaskDescriptor descriptor)
    {
        if (_channel.Reader.TryRead(out var item))
        {
            ReleaseBytes(item.AccountedBytes);
            descriptor = item.Descriptor;
            return true;
        }

        descriptor = default;
        return false;
    }

    /// <summary>
    /// Marks the queue complete for writes, unblocking pending byte-budget writers with <see cref="ChannelClosedException"/>
    /// while allowing already queued items to drain cleanly.
    /// </summary>
    public bool TryComplete(Exception? error = null)
    {
        List<ByteBudgetWaiter>? toFail = null;
        using (_budgetSync.EnterScope())
        {
            if (_completed)
            {
                return false;
            }

            _completed = true;
            if (_waiters.Count > 0)
            {
                toFail = new List<ByteBudgetWaiter>(_waiters.Count);
                foreach (var waiter in _waiters)
                {
                    toFail.Add(waiter);
                }

                _waiters.Clear();
            }
        }

        var completed = _channel.Writer.TryComplete(error);
        if (toFail is not null)
        {
            var closedEx = error ?? new ChannelClosedException();
            foreach (var waiter in toFail)
            {
                waiter.Signal.TrySetException(closedEx);
            }
        }

        return completed;
    }

    private void ValidateAccountedBytes(int accountedBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(accountedBytes);
        if (accountedBytes > MaxAccountedBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(accountedBytes),
                accountedBytes,
                $"Single item accounted bytes ({accountedBytes}) exceeds MaxAccountedBytes ({MaxAccountedBytes}).");
        }
    }

    private bool TryReserveBytes(int bytes)
    {
        using (_budgetSync.EnterScope())
        {
            if (_completed || _waiters.Count > 0)
            {
                return false;
            }

            if (_accountedBytes + bytes > MaxAccountedBytes)
            {
                return false;
            }

            _accountedBytes += bytes;
            return true;
        }
    }

    private async ValueTask ReserveBytesAsync(int bytes, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        ByteBudgetWaiter waiter;
        LinkedListNode<ByteBudgetWaiter> node;

        using (_budgetSync.EnterScope())
        {
            if (_completed)
            {
                throw new ChannelClosedException();
            }

            if (_waiters.Count == 0 && _accountedBytes + bytes <= MaxAccountedBytes)
            {
                _accountedBytes += bytes;
                return;
            }

            waiter = new ByteBudgetWaiter(bytes);
            node = _waiters.AddLast(waiter);
        }

        using var registration = ct.Register(static state =>
        {
            var (queue, targetNode, token) = ((BoundedL1TaskQueue, LinkedListNode<ByteBudgetWaiter>, CancellationToken))state!;
            queue.CancelWaiter(targetNode, token);
        }, (this, node, ct));

        await waiter.Signal.Task.ConfigureAwait(false);
    }

    private void CancelWaiter(LinkedListNode<ByteBudgetWaiter> node, CancellationToken ct)
    {
        List<ByteBudgetWaiter>? woken = null;
        bool removed;

        using (_budgetSync.EnterScope())
        {
            if (node.List == _waiters)
            {
                _waiters.Remove(node);
                removed = true;
                woken = DrainSatisfiableWaitersLocked();
            }
            else
            {
                removed = false;
            }
        }

        // Only cancel the waiter signal when we actually removed it from _waiters (bytes were never reserved for it).
        // If WakeWaiters already dequeued it and reserved its bytes, let ReserveBytesAsync succeed so EnqueueAsync's
        // WriteAsync(..., ct) catch block cleanly releases the reserved bytes without leaking (WP02-F05).
        if (removed)
        {
            node.Value.Signal.TrySetCanceled(ct);
        }

        WakeWaiters(woken);
    }

    private void ReleaseBytes(int bytes)
    {
        List<ByteBudgetWaiter>? woken;
        using (_budgetSync.EnterScope())
        {
            _accountedBytes = Math.Max(0L, _accountedBytes - bytes);
            woken = DrainSatisfiableWaitersLocked();
        }

        WakeWaiters(woken);
    }

    private List<ByteBudgetWaiter>? DrainSatisfiableWaitersLocked()
    {
        List<ByteBudgetWaiter>? woken = null;
        while (_waiters.First is { } first)
        {
            if (_accountedBytes + first.Value.RequestedBytes > MaxAccountedBytes)
            {
                break;
            }

            _accountedBytes += first.Value.RequestedBytes;
            _waiters.RemoveFirst();
            woken ??= [];
            woken.Add(first.Value);
        }

        return woken;
    }

    private void WakeWaiters(List<ByteBudgetWaiter>? woken)
    {
        if (woken is null)
        {
            return;
        }

        var refundedBytes = 0;
        foreach (var waiter in woken)
        {
            if (!waiter.Signal.TrySetResult(true))
            {
                refundedBytes += waiter.RequestedBytes;
            }
        }

        if (refundedBytes > 0)
        {
            ReleaseBytes(refundedBytes);
        }
    }

    private readonly record struct QueuedDescriptor(TaskDescriptor Descriptor, int AccountedBytes);

    private sealed class ByteBudgetWaiter(int requestedBytes)
    {
        public int RequestedBytes { get; } = requestedBytes;

        public TaskCompletionSource<bool> Signal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
