using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Ports;

namespace Crawler.Messaging.Kafka;

/// <summary>
/// Authoritative Kafka <see cref="IEventPublisher"/> configuring <c>Acks = Acks.All</c>, <c>EnableIdempotence = true</c>,
/// business-key partitioning (<c>PartitionKey ?? EventId</c>), persistence confirmation verification, and strict
/// <c>MaxPayloadBytes</c> enforcement (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class KafkaEventPublisher : IEventPublisher, IAsyncDisposable, IDisposable
{
    internal const string EventIdHeader = "x-crawler-event-id";
    internal const string EventTypeHeader = "x-crawler-event-type";
    internal const string TopicHeader = "x-crawler-topic";
    internal const string CreatedAtHeader = "x-crawler-created-at-utc";

    private readonly KafkaOptions _options;
    private readonly IProducer<string, byte[]> _producer;
    private int _disposed;

    /// <summary>Initializes a new <see cref="KafkaEventPublisher"/>.</summary>
    public KafkaEventPublisher(KafkaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;

        var config = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers.Trim(),
            ClientId = options.ClientId.Trim(),
            Acks = options.RequireAllAcks ? Acks.All : Acks.Leader,
            EnableIdempotence = options.EnableIdempotence,
            MessageTimeoutMs = options.MessageTimeoutMs,
            SocketTimeoutMs = options.SocketTimeoutMs,
            AllowAutoCreateTopics = true,
        };

        _producer = new ProducerBuilder<string, byte[]>(config).Build();
    }

    /// <summary>
    /// Idempotently creates a Kafka topic with explicit partition and replication settings via Kafka AdminClient.
    /// </summary>
    public static async ValueTask EnsureTopicExistsAsync(
        string bootstrapServers,
        string topic,
        int numPartitions = 3,
        short replicationFactor = 1,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bootstrapServers);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(numPartitions);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(replicationFactor);
        ct.ThrowIfCancellationRequested();

        using var admin = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = bootstrapServers.Trim(),
        }).Build();

        try
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = topic.Trim(),
                    NumPartitions = numPartitions,
                    ReplicationFactor = replicationFactor,
                },
            ]).ConfigureAwait(false);
        }
        catch (CreateTopicsException ex) when (ex.Results.All(static r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            // Topic already exists.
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

        var topic = string.IsNullOrWhiteSpace(message.Topic) ? _options.DefaultTopic.Trim() : message.Topic.Trim();
        var kafkaMessage = BuildKafkaMessage(message, topic);

        var deliveryResult = await _producer.ProduceAsync(topic, kafkaMessage, ct).ConfigureAwait(false);
        if (deliveryResult.Status != PersistenceStatus.Persisted)
        {
            throw new InvalidOperationException(
                $"Kafka did not confirm durability for event '{message.EventId.Value}' on topic '{topic}' (status: {deliveryResult.Status}).");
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

        var tasks = new Task<DeliveryResult<string, byte[]>>[messages.Count];
        for (var i = 0; i < messages.Count; i++)
        {
            var msg = messages[i];
            var topic = string.IsNullOrWhiteSpace(msg.Topic) ? _options.DefaultTopic.Trim() : msg.Topic.Trim();
            tasks[i] = _producer.ProduceAsync(topic, BuildKafkaMessage(msg, topic), ct);
        }

        var results = await Task.WhenAll(tasks).ConfigureAwait(false);
        for (var i = 0; i < results.Length; i++)
        {
            if (results[i].Status != PersistenceStatus.Persisted)
            {
                throw new InvalidOperationException(
                    $"Kafka batch publish did not confirm persistence for event '{messages[i].EventId.Value}' (status: {results[i].Status}).");
            }
        }
    }

    private static Message<string, byte[]> BuildKafkaMessage(OutboxMessage message, string topic)
    {
        var key = !string.IsNullOrWhiteSpace(message.PartitionKey)
            ? message.PartitionKey.Trim()
            : message.EventId.Value;

        var headers = new Headers
        {
            { EventIdHeader, Encoding.UTF8.GetBytes(message.EventId.Value) },
            { EventTypeHeader, Encoding.UTF8.GetBytes(message.EventType) },
            { TopicHeader, Encoding.UTF8.GetBytes(topic) },
            { CreatedAtHeader, Encoding.UTF8.GetBytes(message.CreatedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture)) },
        };

        return new Message<string, byte[]>
        {
            Key = key,
            Value = message.PayloadUtf8.ToArray(),
            Headers = headers,
            Timestamp = new Timestamp(message.CreatedAtUtc.ToUniversalTime()),
        };
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            try
            {
                _producer.Flush(TimeSpan.FromSeconds(5));
            }
            catch
            {
                // Ignore flush error on shutdown.
            }

            _producer.Dispose();
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
