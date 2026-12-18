using System.Globalization;
using System.Text;
using System.Threading.Channels;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Crawler.Messaging.RabbitMq;

/// <summary>
/// Manual-acknowledgement RabbitMQ <see cref="IEventConsumer"/> configuring bounded QoS prefetch,
/// <c>autoAck: false</c>, monotonic channel-generation fencing on delivery tags (<c>"{generation}:{deliveryTag}"</c>),
/// explicit <c>BasicAckAsync</c> after business/inbox completion, and <c>BasicNackAsync(requeue: false)</c>
/// dead-letter routing into the configured DLX/DLQ (TECHNICAL-SPEC.md §11.3, R08, WP07-03, WP07-09).
/// </summary>
public sealed class RabbitMqEventConsumer : IEventConsumer
{
    private const string PartitionKeyHeader = "x-crawler-partition-key";
    private const string TopicHeader = "x-crawler-topic";

    private readonly RabbitMqOptions _options;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly Channel<ConsumedEventEnvelope> _buffer;
    private IConnection? _connection;
    private IChannel? _channel;
    private string? _consumerTag;
    private long _channelGeneration;
    private int _disposed;

    /// <summary>Initializes a new <see cref="RabbitMqEventConsumer"/>.</summary>
    public RabbitMqEventConsumer(RabbitMqOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;

        var capacity = Math.Max(4, _options.PrefetchCount * 2);
        _buffer = Channel.CreateBounded<ConsumedEventEnvelope>(new BoundedChannelOptions(capacity)
        {
            SingleReader = false,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    /// <summary>Gets the current active AMQP channel generation used to fence delivery-tag acknowledgements.</summary>
    public long CurrentChannelGeneration => Volatile.Read(ref _channelGeneration);

    /// <summary>Explicitly connects, declares topology (when enabled), configures QoS prefetch, and begins consuming.</summary>
    public async ValueTask StartAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await EnsureStartedLockedAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <summary>
    /// Cleanly tears down the active channel/connection, drains any stale buffered deliveries, increments
    /// <see cref="CurrentChannelGeneration"/>, and re-establishes consumption on a fresh channel (WP07-03).
    /// </summary>
    public async ValueTask ReconnectAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await ResetConnectionLockedAsync().ConfigureAwait(false);
            DrainStaleBufferedEnvelopes();
            await EnsureStartedLockedAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<ConsumedEventEnvelope?> ReceiveOneAsync(TimeSpan timeout, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (timeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout cannot be negative.");
        }

        await StartAsync(ct).ConfigureAwait(false);

        if (_buffer.Reader.TryRead(out var immediate))
        {
            return immediate;
        }

        if (timeout == TimeSpan.Zero)
        {
            return null;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(timeout);

        try
        {
            if (await _buffer.Reader.WaitToReadAsync(timeoutCts.Token).ConfigureAwait(false) &&
                _buffer.Reader.TryRead(out var next))
            {
                return next;
            }

            return null;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <inheritdoc />
    public async ValueTask AcknowledgeAsync(ConsumedEventEnvelope envelope, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(envelope);

        var (generation, deliveryTag) = ParseGenerationAndTag(envelope.DeliveryTagOrOffset);
        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var activeGeneration = Volatile.Read(ref _channelGeneration);
            if (generation != activeGeneration)
            {
                throw new InvalidOperationException(
                    $"Stale RabbitMQ delivery tag from channel generation {generation} rejected (active channel generation is {activeGeneration}).");
            }

            if (_channel is null || !_channel.IsOpen)
            {
                throw new InvalidOperationException("RabbitMQ consumer channel is closed; cannot acknowledge delivery.");
            }

            await _channel.BasicAckAsync(deliveryTag, multiple: false, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask RejectAsync(ConsumedEventEnvelope envelope, bool requeue, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(envelope);

        var (generation, deliveryTag) = ParseGenerationAndTag(envelope.DeliveryTagOrOffset);
        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var activeGeneration = Volatile.Read(ref _channelGeneration);
            if (generation != activeGeneration)
            {
                throw new InvalidOperationException(
                    $"Stale RabbitMQ delivery tag from channel generation {generation} rejected (active channel generation is {activeGeneration}).");
            }

            if (_channel is null || !_channel.IsOpen)
            {
                throw new InvalidOperationException("RabbitMQ consumer channel is closed; cannot reject delivery.");
            }

            await _channel
                .BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, cancellationToken: ct)
                .ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask SeekToBeginningAsync(CancellationToken ct = default) =>
        throw new NotSupportedException(
            "RabbitMQ queue consumers do not support arbitrary offset replay; use KafkaEventConsumer or Outbox replay.");

    private async ValueTask EnsureStartedLockedAsync(CancellationToken ct)
    {
        if (_connection is { IsOpen: true } && _channel is { IsOpen: true } && !string.IsNullOrEmpty(_consumerTag))
        {
            return;
        }

        // Cleanly tear down any broken previous channel/connection and discard stale buffered messages (WP07-03).
        await ResetConnectionLockedAsync().ConfigureAwait(false);
        DrainStaleBufferedEnvelopes();

        var generation = Interlocked.Increment(ref _channelGeneration);
        try
        {
            var factory = RabbitMqTopologyHelper.CreateFactory(_options);
            _connection = await factory.CreateConnectionAsync(ct).ConfigureAwait(false);
            _channel = await _connection.CreateChannelAsync(cancellationToken: ct).ConfigureAwait(false);

            if (_options.DeclareTopology)
            {
                await RabbitMqTopologyHelper
                    .DeclareDurableTopologyAsync(_channel, _options, declareQueueAndBindings: true, ct)
                    .ConfigureAwait(false);
            }

            await _channel
                .BasicQosAsync(prefetchSize: 0, prefetchCount: _options.PrefetchCount, global: false, cancellationToken: ct)
                .ConfigureAwait(false);

            var consumer = new AsyncEventingBasicConsumer(_channel);
            consumer.ReceivedAsync += async (_, ea) =>
            {
                if (Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _channelGeneration) != generation)
                {
                    return;
                }

                // Copy frame body bytes immediately because RabbitMQ.Client reuses its frame buffer after callback returns.
                var payloadCopy = ea.Body.ToArray();
                var eventIdRaw = !string.IsNullOrWhiteSpace(ea.BasicProperties?.MessageId)
                    ? ea.BasicProperties.MessageId!
                    : $"rmq-{generation}-{ea.DeliveryTag}";
                var eventType = !string.IsNullOrWhiteSpace(ea.BasicProperties?.Type)
                    ? ea.BasicProperties.Type!
                    : ea.RoutingKey;
                var topic = ExtractHeaderString(ea.BasicProperties, TopicHeader) ?? ea.RoutingKey;
                var partitionKey = ExtractHeaderString(ea.BasicProperties, PartitionKeyHeader);

                var envelope = new ConsumedEventEnvelope(
                    EventId: new EventId(eventIdRaw),
                    Topic: topic,
                    EventType: eventType,
                    PartitionKey: partitionKey,
                    PayloadUtf8: payloadCopy,
                    DeliveryTagOrOffset: string.Create(CultureInfo.InvariantCulture, $"{generation}:{ea.DeliveryTag}"),
                    Redelivered: ea.Redelivered,
                    ReceivedAtUtc: DateTimeOffset.UtcNow);

                try
                {
                    await _buffer.Writer.WriteAsync(envelope, ea.CancellationToken).ConfigureAwait(false);
                }
                catch (ChannelClosedException)
                {
                    // Consumer is disposing; ignore late frame cleanly.
                }
                catch (OperationCanceledException)
                {
                    // Consumer shutdown cancelled pending write cleanly.
                }
            };

            _consumerTag = await _channel
                .BasicConsumeAsync(
                    queue: _options.QueueName.Trim(),
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: ct)
                .ConfigureAwait(false);
        }
        catch
        {
            await ResetConnectionLockedAsync().ConfigureAwait(false);
            throw;
        }
    }

    private void DrainStaleBufferedEnvelopes()
    {
        while (_buffer.Reader.TryRead(out _))
        {
            // Discard undelivered envelopes bound to a defunct channel generation.
        }
    }

    private async ValueTask ResetConnectionLockedAsync()
    {
        if (_channel is not null)
        {
            if (!string.IsNullOrEmpty(_consumerTag) && _channel.IsOpen)
            {
                try
                {
                    await _channel.BasicCancelAsync(_consumerTag).ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort cancel.
                }
            }

            _consumerTag = null;

            try
            {
                await _channel.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort dispose.
            }

            _channel = null;
        }
        else
        {
            _consumerTag = null;
        }

        if (_connection is not null)
        {
            try
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort dispose.
            }

            _connection = null;
        }
    }

    private static (long Generation, ulong DeliveryTag) ParseGenerationAndTag(string deliveryTagOrOffset)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryTagOrOffset);
        var colon = deliveryTagOrOffset.IndexOf(':', StringComparison.Ordinal);
        if (colon <= 0 ||
            !long.TryParse(deliveryTagOrOffset.AsSpan(0, colon), NumberStyles.Integer, CultureInfo.InvariantCulture, out var generation) ||
            !ulong.TryParse(deliveryTagOrOffset.AsSpan(colon + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var tag))
        {
            throw new ArgumentException($"Invalid generation-fenced RabbitMQ delivery tag '{deliveryTagOrOffset}'.", nameof(deliveryTagOrOffset));
        }

        return (generation, tag);
    }

    private static string? ExtractHeaderString(IReadOnlyBasicProperties? props, string key)
    {
        if (props?.Headers is null || !props.Headers.TryGetValue(key, out var raw) || raw is null)
        {
            return null;
        }

        return raw switch
        {
            string s => s,
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            _ => raw.ToString(),
        };
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _lifecycleGate.WaitAsync().ConfigureAwait(false);
        try
        {
            // Cancel and dispose channel/connection BEFORE completing _buffer.Writer so in-flight callbacks stop cleanly (WP07-03).
            await ResetConnectionLockedAsync().ConfigureAwait(false);
            _buffer.Writer.TryComplete();
        }
        finally
        {
            // Intentionally do NOT call _lifecycleGate.Dispose() so concurrent callers unwinding finally never hit ObjectDisposedException (WP07-09).
            _lifecycleGate.Release();
        }
    }
}
