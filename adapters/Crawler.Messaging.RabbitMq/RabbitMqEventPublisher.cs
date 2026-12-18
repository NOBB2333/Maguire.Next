using System.Globalization;
using System.Text;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Ports;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Crawler.Messaging.RabbitMq;

/// <summary>
/// Authoritative RabbitMQ <see cref="IEventPublisher"/> enabling broker publisher confirmations
/// (<c>publisherConfirmationsEnabled: true</c>, <c>publisherConfirmationTrackingEnabled: true</c>),
/// persistent delivery mode, <c>mandatory: true</c> unroutable detection via an O(1) active-publish return latch,
/// clean channel reset on publish timeout/startup error, and strict payload size enforcement
/// (TECHNICAL-SPEC.md §11.3, R08, WP07-09, WP07-13).
/// </summary>
public sealed class RabbitMqEventPublisher : IEventPublisher, IAsyncDisposable
{
    private const string PublishNonceHeader = "x-crawler-publish-nonce";
    private const string PartitionKeyHeader = "x-crawler-partition-key";
    private const string TopicHeader = "x-crawler-topic";
    private const string CreatedAtHeader = "x-crawler-created-at-utc";

    private readonly RabbitMqOptions _options;
    private readonly SemaphoreSlim _channelGate = new(1, 1);
    private readonly Lock _returnLatchGate = new();
    private string? _activePublishNonce;
    private ReturnedInfo? _activeReturnInfo;
    private IConnection? _connection;
    private IChannel? _channel;
    private int _disposed;

    /// <summary>Initializes a new <see cref="RabbitMqEventPublisher"/>.</summary>
    public RabbitMqEventPublisher(RabbitMqOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
    }

    /// <summary>Explicitly connects to RabbitMQ and declares configured durable topology.</summary>
    public async ValueTask InitializeAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _ = await EnsureChannelLockedAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask PublishAsync(OutboxMessage message, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        if (message.PayloadUtf8.Length > _options.MaxPayloadBytes)
        {
            throw new PayloadTooLargeException(message.PayloadUtf8.Length, _options.MaxPayloadBytes);
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(_options.PublishTimeout);
        var effectiveCt = timeoutCts.Token;

        await _channelGate.WaitAsync(effectiveCt).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var channel = await EnsureChannelLockedAsync(effectiveCt).ConfigureAwait(false);
            await PublishSingleLockedAsync(channel, message, effectiveCt, ct).ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask PublishBatchAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        for (var i = 0; i < messages.Count; i++)
        {
            ArgumentNullException.ThrowIfNull(messages[i]);
            if (messages[i].PayloadUtf8.Length > _options.MaxPayloadBytes)
            {
                throw new PayloadTooLargeException(messages[i].PayloadUtf8.Length, _options.MaxPayloadBytes);
            }
        }

        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var channel = await EnsureChannelLockedAsync(ct).ConfigureAwait(false);
            for (var i = 0; i < messages.Count; i++)
            {
                using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeoutCts.CancelAfter(_options.PublishTimeout);
                await PublishSingleLockedAsync(channel, messages[i], timeoutCts.Token, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            _channelGate.Release();
        }
    }

    private async ValueTask PublishSingleLockedAsync(
        IChannel channel,
        OutboxMessage message,
        CancellationToken effectiveCt,
        CancellationToken callerCt)
    {
        var publishNonce = Guid.NewGuid().ToString("N");
        var routingKey = message.Topic.Trim();

        lock (_returnLatchGate)
        {
            _activePublishNonce = publishNonce;
            _activeReturnInfo = null;
        }

        var props = new BasicProperties
        {
            Persistent = true,
            DeliveryMode = DeliveryModes.Persistent,
            ContentType = "application/json",
            MessageId = message.EventId.Value,
            Type = message.EventType,
            CorrelationId = publishNonce,
            Timestamp = new AmqpTimestamp(message.CreatedAtUtc.ToUnixTimeSeconds()),
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [PublishNonceHeader] = publishNonce,
                [TopicHeader] = routingKey,
                [CreatedAtHeader] = message.CreatedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            },
        };

        if (!string.IsNullOrWhiteSpace(message.PartitionKey))
        {
            props.Headers[PartitionKeyHeader] = message.PartitionKey.Trim();
        }

        try
        {
            await channel.BasicPublishAsync(
                exchange: _options.ExchangeName.Trim(),
                routingKey: routingKey,
                mandatory: _options.MandatoryRouting,
                basicProperties: props,
                body: message.PayloadUtf8,
                cancellationToken: effectiveCt).ConfigureAwait(false);
        }
        catch (PublishReturnException pex)
        {
            ClearReturnLatch();
            throw new UnroutableMessageException(
                message.EventId,
                routingKey,
                $"Broker returned unroutable message ({pex.ReplyCode} {pex.ReplyText}).",
                pex.ReplyCode);
        }
        catch (OperationCanceledException) when (effectiveCt.IsCancellationRequested && !callerCt.IsCancellationRequested)
        {
            // Publish confirmation timed out: reset channel even if channel.IsOpen still reports true (WP07-13)!
            ClearReturnLatch();
            await ResetConnectionLockedAsync().ConfigureAwait(false);
            throw new TimeoutException(
                $"RabbitMQ publish confirmation timed out after {_options.PublishTimeout} for event '{message.EventId.Value}'.");
        }
        catch
        {
            ClearReturnLatch();
            if (!channel.IsOpen)
            {
                await ResetConnectionLockedAsync().ConfigureAwait(false);
            }

            throw;
        }

        ReturnedInfo? returned;
        lock (_returnLatchGate)
        {
            returned = _activeReturnInfo;
            _activePublishNonce = null;
            _activeReturnInfo = null;
        }

        // AMQP 0-9-1 guarantees basic.return is delivered before basic.ack when mandatory:true + publisher confirms are active.
        if (returned.HasValue)
        {
            throw new UnroutableMessageException(
                message.EventId,
                returned.Value.RoutingKey,
                $"Broker returned unroutable message ({returned.Value.ReplyCode} {returned.Value.ReplyText}).",
                returned.Value.ReplyCode);
        }
    }

    private async ValueTask<IChannel> EnsureChannelLockedAsync(CancellationToken ct)
    {
        if (_connection is { IsOpen: true } && _channel is { IsOpen: true })
        {
            return _channel;
        }

        await ResetConnectionLockedAsync().ConfigureAwait(false);

        try
        {
            var factory = RabbitMqTopologyHelper.CreateFactory(_options);
            _connection = await factory.CreateConnectionAsync(ct).ConfigureAwait(false);

            var channelOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true);
            _channel = await _connection.CreateChannelAsync(channelOptions, ct).ConfigureAwait(false);

            _channel.BasicReturnAsync += (_, args) =>
            {
                var nonce = ExtractPublishNonce(args.BasicProperties);
                if (!string.IsNullOrEmpty(nonce))
                {
                    lock (_returnLatchGate)
                    {
                        if (string.Equals(_activePublishNonce, nonce, StringComparison.Ordinal))
                        {
                            _activeReturnInfo = new ReturnedInfo(args.ReplyCode, args.ReplyText, args.RoutingKey);
                        }
                    }
                }

                return Task.CompletedTask;
            };

            if (_options.DeclareTopology)
            {
                await RabbitMqTopologyHelper
                    .DeclareDurableTopologyAsync(_channel, _options, declareQueueAndBindings: true, ct)
                    .ConfigureAwait(false);
            }

            return _channel;
        }
        catch
        {
            await ResetConnectionLockedAsync().ConfigureAwait(false);
            throw;
        }
    }

    private void ClearReturnLatch()
    {
        lock (_returnLatchGate)
        {
            _activePublishNonce = null;
            _activeReturnInfo = null;
        }
    }

    private static string? ExtractPublishNonce(IReadOnlyBasicProperties? props)
    {
        if (props is null)
        {
            return null;
        }

        if (!string.IsNullOrWhiteSpace(props.CorrelationId))
        {
            return props.CorrelationId;
        }

        if (props.Headers is not null && props.Headers.TryGetValue(PublishNonceHeader, out var raw))
        {
            return raw switch
            {
                string s => s,
                byte[] b => Encoding.UTF8.GetString(b),
                _ => raw?.ToString(),
            };
        }

        return null;
    }

    private async ValueTask ResetConnectionLockedAsync()
    {
        ClearReturnLatch();

        if (_channel is not null)
        {
            try
            {
                await _channel.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignore cleanup error on broken channel.
            }

            _channel = null;
        }

        if (_connection is not null)
        {
            try
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignore cleanup error on broken connection.
            }

            _connection = null;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _channelGate.WaitAsync().ConfigureAwait(false);
        try
        {
            await ResetConnectionLockedAsync().ConfigureAwait(false);
        }
        finally
        {
            // Intentionally do NOT call _channelGate.Dispose() so concurrent callers unwinding finally never hit ObjectDisposedException (WP07-09).
            _channelGate.Release();
        }
    }

    private readonly record struct ReturnedInfo(ushort ReplyCode, string ReplyText, string RoutingKey);
}
