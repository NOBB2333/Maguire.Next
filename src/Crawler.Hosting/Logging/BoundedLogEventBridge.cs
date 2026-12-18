using System.Globalization;
using System.Threading.Channels;
using Serilog.Core;
using Serilog.Events;

namespace Crawler.Hosting.Logging;

/// <summary>
/// Single bounded, non-blocking asynchronous log event bridge enforcing BOTH <see cref="CrawlerLoggingOptions.QueueCapacity"/>
/// (event count) AND <see cref="CrawlerLoggingOptions.MaxBufferedBytes"/> (exact UTF-8 byte budget) with isolated
/// background sink draining, drop accounting, rate-limited drop summaries, and safe deferred sink disposal (Design 11 §4).
/// </summary>
public sealed class BoundedLogEventBridge : IDisposable, IAsyncDisposable
{
    private readonly CrawlerLoggingOptions _options;
    private readonly ILogEventSink[] _innerSinks;
    private readonly bool _disposeInnerSinks;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _budgetLock = new();
    private readonly Channel<SanitizedLogRecord> _channel;
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly Task _drainTask;

    private long _currentBufferedBytes;
    private long _peakBufferedBytes;
    private long _currentQueuedCount;
    private long _peakQueuedCount;
    private long _enqueuedEventCount;
    private long _deliveredEventCount;
    private long _droppedEventCount;
    private long _droppedBytesCount;
    private long _sinkFaultCount;
    private long _lastReportedDroppedCount;
    private long _lastDropWarningTicks;
    private int _flushTimedOut;
    private int _innerSinksDisposed;
    private int _disposed;

    /// <summary>
    /// Initializes a <see cref="BoundedLogEventBridge"/> writing drained sanitized records to <paramref name="innerSinks"/>.
    /// </summary>
    public BoundedLogEventBridge(
        CrawlerLoggingOptions options,
        IEnumerable<ILogEventSink> innerSinks,
        bool disposeInnerSinks = true,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(innerSinks);
        options.Validate();

        _options = options;
        _innerSinks = innerSinks as ILogEventSink[] ?? [.. innerSinks];
        _disposeInnerSinks = disposeInnerSinks;
        _timeProvider = timeProvider ?? TimeProvider.System;

        // WP04B-01: FullMode.Wait guarantees TryWrite stays strictly non-blocking AND returns false when full
        // (unlike FullMode.DropWrite where TryWrite returns true even on drop, leaking byte/count reservations!).
        _channel = Channel.CreateBounded<SanitizedLogRecord>(new BoundedChannelOptions(_options.QueueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });

        _drainTask = Task.Run(() => DrainLoopAsync(_shutdownCts.Token));
    }

    /// <summary>Gets the active logging options.</summary>
    public CrawlerLoggingOptions Options => _options;

    /// <summary>Gets the current queued + in-flight sanitized UTF-8 byte count.</summary>
    public long CurrentBufferedBytes
    {
        get
        {
            lock (_budgetLock)
            {
                return _currentBufferedBytes;
            }
        }
    }

    /// <summary>Gets the peak observed buffered UTF-8 byte count (guaranteed &lt;= <see cref="CrawlerLoggingOptions.MaxBufferedBytes"/>).</summary>
    public long PeakBufferedBytes
    {
        get
        {
            lock (_budgetLock)
            {
                return _peakBufferedBytes;
            }
        }
    }

    /// <summary>Gets the current queued + in-flight sanitized event count.</summary>
    public long CurrentQueuedCount
    {
        get
        {
            lock (_budgetLock)
            {
                return _currentQueuedCount;
            }
        }
    }

    /// <summary>Gets the peak observed queued event count (guaranteed &lt;= <see cref="CrawlerLoggingOptions.QueueCapacity"/>).</summary>
    public long PeakQueuedCount
    {
        get
        {
            lock (_budgetLock)
            {
                return _peakQueuedCount;
            }
        }
    }

    /// <summary>Gets the total count of events accepted into the bounded queue.</summary>
    public long EnqueuedEventCount => Volatile.Read(ref _enqueuedEventCount);

    /// <summary>Gets the total count of events flushed to downstream sinks.</summary>
    public long DeliveredEventCount => Volatile.Read(ref _deliveredEventCount);

    /// <summary>Gets the total count of events dropped non-blocking due to queue or byte-budget saturation.</summary>
    public long DroppedEventCount => Volatile.Read(ref _droppedEventCount);

    /// <summary>Gets the total UTF-8 bytes dropped due to queue or byte-budget saturation.</summary>
    public long DroppedBytesCount => Volatile.Read(ref _droppedBytesCount);

    /// <summary>Gets the count of isolated exceptions caught from downstream sinks.</summary>
    public long SinkFaultCount => Volatile.Read(ref _sinkFaultCount);

    /// <summary>Gets a value indicating whether shutdown flush exceeded <see cref="CrawlerLoggingOptions.FlushTimeoutMs"/>.</summary>
    public bool FlushTimedOut => Volatile.Read(ref _flushTimedOut) != 0;

    /// <summary>
    /// Attempts to enqueue a pre-sanitized pure-BCL log record without ever blocking the caller thread.
    /// Atomically enforces both <see cref="CrawlerLoggingOptions.QueueCapacity"/> and <see cref="CrawlerLoggingOptions.MaxBufferedBytes"/>
    /// before writing, dropping non-blocking and incrementing drop counters when saturated (WP04B-01).
    /// </summary>
    public bool TryEnqueue(in SanitizedLogRecord record)
    {
        var bytes = record.AccountedUtf8Bytes;

        lock (_budgetLock)
        {
            if (Volatile.Read(ref _disposed) != 0 ||
                _currentQueuedCount >= _options.QueueCapacity ||
                (_currentBufferedBytes + bytes) > _options.MaxBufferedBytes)
            {
                Interlocked.Increment(ref _droppedEventCount);
                Interlocked.Add(ref _droppedBytesCount, bytes);
                return false;
            }

            if (!_channel.Writer.TryWrite(record))
            {
                Interlocked.Increment(ref _droppedEventCount);
                Interlocked.Add(ref _droppedBytesCount, bytes);
                return false;
            }

            _currentQueuedCount++;
            if (_currentQueuedCount > _peakQueuedCount)
            {
                _peakQueuedCount = _currentQueuedCount;
            }

            _currentBufferedBytes += bytes;
            if (_currentBufferedBytes > _peakBufferedBytes)
            {
                _peakBufferedBytes = _currentBufferedBytes;
            }

            Interlocked.Increment(ref _enqueuedEventCount);
            return true;
        }
    }

    /// <summary>
    /// Completes the queue and waits up to <see cref="CrawlerLoggingOptions.FlushTimeoutMs"/> for queued logs to drain.
    /// Safely defers inner sink disposal if a stalled sink has not yet returned from <c>Emit</c> (WP04B-16).
    /// </summary>
    public async ValueTask FlushAndStopAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _channel.Writer.TryComplete();

        var timeout = TimeSpan.FromMilliseconds(_options.FlushTimeoutMs);
        try
        {
            await _drainTask.WaitAsync(timeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            Interlocked.Exchange(ref _flushTimedOut, 1);
            await _shutdownCts.CancelAsync().ConfigureAwait(false);
            try
            {
                await _drainTask.WaitAsync(TimeSpan.FromMilliseconds(250)).ConfigureAwait(false);
            }
            catch
            {
                // Bounded shutdown guarantee: do not hang caller if inner sink ignores cancellation.
            }
        }
        catch (OperationCanceledException)
        {
            // Expected during cancellation.
        }
        finally
        {
            // WP04B-16: Only dispose inner sinks synchronously once _drainTask has exited;
            // otherwise defer disposal to _drainTask completion so Emit() never races with Dispose().
            if (_drainTask.IsCompleted)
            {
                DisposeInnerSinksSafe();
                _shutdownCts.Dispose();
            }
            else
            {
                _ = _drainTask.ContinueWith(
                    static (_, state) =>
                    {
                        var self = (BoundedLogEventBridge)state!;
                        self.DisposeInnerSinksSafe();
                        self._shutdownCts.Dispose();
                    },
                    this,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => FlushAndStopAsync();

    /// <inheritdoc />
    public void Dispose()
    {
        var vt = FlushAndStopAsync();
        if (vt.IsCompleted)
        {
            vt.GetAwaiter().GetResult();
        }
        else
        {
            vt.AsTask().GetAwaiter().GetResult();
        }
    }

    private async Task DrainLoopAsync(CancellationToken ct)
    {
        var reader = _channel.Reader;
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (reader.TryRead(out var record))
                {
                    try
                    {
                        EmitToInnerSinks(record);
                        Interlocked.Increment(ref _deliveredEventCount);
                        MaybeEmitDropWarning();
                    }
                    finally
                    {
                        ReleaseReservation(record.AccountedUtf8Bytes);
                    }
                }
            }

            EmitDropWarningIfPending(force: true);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Release reservations for any unread records abandoned on shutdown timeout.
            while (reader.TryRead(out var abandoned))
            {
                ReleaseReservation(abandoned.AccountedUtf8Bytes);
            }
        }
    }

    private void ReleaseReservation(int bytes)
    {
        lock (_budgetLock)
        {
            _currentQueuedCount = Math.Max(0, _currentQueuedCount - 1);
            _currentBufferedBytes = Math.Max(0, _currentBufferedBytes - bytes);
        }
    }

    private void EmitToInnerSinks(in SanitizedLogRecord record)
    {
        if (_innerSinks.Length == 0)
        {
            return;
        }

        var serilogEvent = record.ToSerilogLogEvent();
        for (var i = 0; i < _innerSinks.Length; i++)
        {
            try
            {
                _innerSinks[i].Emit(serilogEvent);
            }
            catch
            {
                Interlocked.Increment(ref _sinkFaultCount);
            }
        }
    }

    private void MaybeEmitDropWarning()
    {
        var totalDropped = Volatile.Read(ref _droppedEventCount);
        var lastReported = Volatile.Read(ref _lastReportedDroppedCount);
        if (totalDropped <= lastReported)
        {
            return;
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        var minIntervalTicks = TimeSpan.FromMilliseconds(_options.DropWarningIntervalMs).Ticks;
        var prevTicks = Volatile.Read(ref _lastDropWarningTicks);

        if (prevTicks == 0 || (nowTicks - prevTicks) >= minIntervalTicks)
        {
            EmitDropWarningIfPending(force: false);
        }
    }

    private void EmitDropWarningIfPending(bool force)
    {
        var totalDropped = Volatile.Read(ref _droppedEventCount);
        var prevReported = Volatile.Read(ref _lastReportedDroppedCount);
        if (totalDropped <= prevReported)
        {
            return;
        }

        var delta = totalDropped - prevReported;
        var nowUtc = _timeProvider.GetUtcNow();
        if (!force &&
            Volatile.Read(ref _lastDropWarningTicks) != 0 &&
            (nowUtc.UtcTicks - Volatile.Read(ref _lastDropWarningTicks)) < TimeSpan.FromMilliseconds(_options.DropWarningIntervalMs).Ticks)
        {
            return;
        }

        Interlocked.Exchange(ref _lastReportedDroppedCount, totalDropped);
        Interlocked.Exchange(ref _lastDropWarningTicks, nowUtc.UtcTicks);

        var droppedBytes = Volatile.Read(ref _droppedBytesCount);
        var msg = string.Create(
            CultureInfo.InvariantCulture,
            $"BoundedLogEventBridge dropped {delta} log event(s) (cumulative dropped={totalDropped}, dropped_bytes={droppedBytes}, queue_capacity={_options.QueueCapacity}, max_buffered_bytes={_options.MaxBufferedBytes}).");

        var warningRecord = new SanitizedLogRecord(
            TimestampUtc: nowUtc,
            Level: LogEventLevel.Warning,
            RenderedMessage: msg,
            SanitizedExceptionSummary: null,
            Properties:
            [
                new KeyValuePair<string, string>("dropped_delta", delta.ToString(CultureInfo.InvariantCulture)),
                new KeyValuePair<string, string>("dropped_total", totalDropped.ToString(CultureInfo.InvariantCulture)),
                new KeyValuePair<string, string>("dropped_bytes_total", droppedBytes.ToString(CultureInfo.InvariantCulture)),
            ],
            AccountedUtf8Bytes: msg.Length,
            WasTruncated: false);

        EmitToInnerSinks(in warningRecord);
    }

    private void DisposeInnerSinksSafe()
    {
        if (!_disposeInnerSinks || Interlocked.Exchange(ref _innerSinksDisposed, 1) != 0)
        {
            return;
        }

        for (var i = 0; i < _innerSinks.Length; i++)
        {
            try
            {
                if (_innerSinks[i] is IDisposable disposable)
                {
                    disposable.Dispose();
                }
            }
            catch
            {
                // Do not fail Host shutdown due to a broken downstream sink.
            }
        }
    }
}
