using Serilog.Core;
using Serilog.Events;

namespace Crawler.Hosting.Logging;

/// <summary>
/// Serilog <see cref="ILogEventSink"/> enforcing synchronous flattening, secret redaction, per-event byte capping
/// (<see cref="CrawlerLoggingOptions.MaxEventBytes"/>), and single non-blocking bounded queueing via <see cref="BoundedLogEventBridge"/>
/// (Design 11 §1, §4).
/// Guarantees zero plugin DTO/Type/Exception references cross the asynchronous logging boundary.
/// </summary>
public sealed class BoundedSerilogSink : ILogEventSink, IDisposable, IAsyncDisposable
{
    private readonly BoundedLogEventBridge _bridge;
    private readonly bool _ownsBridge;

    /// <summary>
    /// Initializes a <see cref="BoundedSerilogSink"/> backed by a new <see cref="BoundedLogEventBridge"/>.
    /// </summary>
    public BoundedSerilogSink(
        CrawlerLoggingOptions options,
        IEnumerable<ILogEventSink> innerSinks,
        bool disposeInnerSinks = true,
        TimeProvider? timeProvider = null)
        : this(new BoundedLogEventBridge(options, innerSinks, disposeInnerSinks, timeProvider), ownsBridge: true)
    {
    }

    /// <summary>
    /// Initializes a <see cref="BoundedSerilogSink"/> wrapping an existing <see cref="BoundedLogEventBridge"/>.
    /// </summary>
    public BoundedSerilogSink(BoundedLogEventBridge bridge, bool ownsBridge = false)
    {
        ArgumentNullException.ThrowIfNull(bridge);
        _bridge = bridge;
        _ownsBridge = ownsBridge;
    }

    /// <summary>Gets the underlying <see cref="BoundedLogEventBridge"/> exposing exact drop and byte-budget metrics.</summary>
    public BoundedLogEventBridge Bridge => _bridge;

    /// <inheritdoc />
    public void Emit(LogEvent logEvent)
    {
        if (logEvent is null || logEvent.Level < _bridge.Options.MinimumLevel)
        {
            return;
        }

        // Synchronously flatten, redact, and cap to MaxEventBytes on the calling thread BEFORE crossing async queue boundary.
        var record = SanitizedLogRecord.FromLogEvent(logEvent, _bridge.Options.MaxEventBytes);
        _ = _bridge.TryEnqueue(in record);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsBridge)
        {
            _bridge.Dispose();
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() =>
        _ownsBridge ? _bridge.DisposeAsync() : ValueTask.CompletedTask;
}
