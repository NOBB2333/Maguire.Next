namespace Crawler.Messaging.RabbitMq;

/// <summary>
/// Configuration options for the RabbitMQ messaging adapter (<c>RabbitMQ.Client</c> 7.x) enforcing durable exchanges,
/// durable queues, dead-letter exchange/queue routing, publisher confirmations, manual consumer acks, and strict
/// event payload caps (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class RabbitMqOptions
{
    /// <summary>Default strict maximum event payload size in bytes (256 KiB).</summary>
    public const int DefaultMaxPayloadBytes = 256 * 1024;

    /// <summary>Gets or sets an optional AMQP URI overriding host/port/vhost/credentials.</summary>
    public Uri? EndpointUri { get; init; }

    /// <summary>Gets or sets the RabbitMQ broker hostname (default <c>"127.0.0.1"</c>).</summary>
    public string HostName { get; init; } = "127.0.0.1";

    /// <summary>Gets or sets the RabbitMQ broker AMQP port (default <c>5672</c>).</summary>
    public int Port { get; init; } = 5672;

    /// <summary>Gets or sets the RabbitMQ virtual host (default <c>"/"</c>).</summary>
    public string VirtualHost { get; init; } = "/";

    /// <summary>Gets or sets the RabbitMQ username (default <c>"guest"</c>).</summary>
    public string UserName { get; init; } = "guest";

    /// <summary>Gets or sets the RabbitMQ password (default <c>"guest"</c>; never logged).</summary>
    public string Password { get; init; } = "guest";

    /// <summary>Gets or sets the durable primary topic exchange name (default <c>"crawler.events"</c>).</summary>
    public string ExchangeName { get; init; } = "crawler.events";

    /// <summary>Gets or sets the primary exchange type (default <c>"topic"</c>).</summary>
    public string ExchangeType { get; init; } = "topic";

    /// <summary>Gets or sets the durable consumer queue name (default <c>"crawler.events.queue"</c>).</summary>
    public string QueueName { get; init; } = "crawler.events.queue";

    /// <summary>Gets or sets the routing key pattern binding <see cref="QueueName"/> to <see cref="ExchangeName"/> (default <c>"#"</c>).</summary>
    public string BindingRoutingKey { get; init; } = "#";

    /// <summary>Gets or sets the durable dead-letter exchange name (defaults to <c>"{ExchangeName}.dlx"</c>).</summary>
    public string? DeadLetterExchangeName { get; init; }

    /// <summary>Gets or sets the durable dead-letter queue name (defaults to <c>"{QueueName}.dlq"</c>).</summary>
    public string? DeadLetterQueueName { get; init; }

    /// <summary>Gets or sets the routing key used when dead-lettering rejected messages (default <c>"dead-letter"</c>).</summary>
    public string DeadLetterRoutingKey { get; init; } = "dead-letter";

    /// <summary>Gets or sets the per-consumer QoS prefetch limit bounding in-flight unacknowledged messages (default 16).</summary>
    public ushort PrefetchCount { get; init; } = 16;

    /// <summary>Gets or sets the strict maximum UTF-8 event payload size in bytes (default 256 KiB).</summary>
    public int MaxPayloadBytes { get; init; } = DefaultMaxPayloadBytes;

    /// <summary>Gets or sets the publish confirmation timeout (default 15s).</summary>
    public TimeSpan PublishTimeout { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Gets or sets a value indicating whether publishes set AMQP <c>mandatory: true</c> so unroutable messages trigger
    /// <c>basic.return</c> and throw <see cref="Crawler.Abstractions.Delivery.UnroutableMessageException"/> instead of
    /// silently disappearing (default <see langword="true"/> per R08).
    /// </summary>
    public bool MandatoryRouting { get; init; } = true;

    /// <summary>Gets or sets a value indicating whether durable exchange/queue/DLX/DLQ topology is declared on connect (default <see langword="true"/>).</summary>
    public bool DeclareTopology { get; init; } = true;

    /// <summary>Gets the resolved dead-letter exchange name.</summary>
    public string EffectiveDeadLetterExchangeName =>
        string.IsNullOrWhiteSpace(DeadLetterExchangeName) ? $"{ExchangeName.Trim()}.dlx" : DeadLetterExchangeName.Trim();

    /// <summary>Gets the resolved dead-letter queue name.</summary>
    public string EffectiveDeadLetterQueueName =>
        string.IsNullOrWhiteSpace(DeadLetterQueueName) ? $"{QueueName.Trim()}.dlq" : DeadLetterQueueName.Trim();

    /// <summary>Validates RabbitMQ adapter options.</summary>
    public void Validate()
    {
        if (EndpointUri is null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(HostName);
            if (Port is <= 0 or > 65535)
            {
                throw new ArgumentOutOfRangeException(nameof(Port), "Port must be in [1, 65535].");
            }
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(ExchangeName);
        ArgumentException.ThrowIfNullOrWhiteSpace(ExchangeType);
        ArgumentException.ThrowIfNullOrWhiteSpace(QueueName);
        ArgumentException.ThrowIfNullOrWhiteSpace(BindingRoutingKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(DeadLetterRoutingKey);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(PrefetchCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxPayloadBytes);

        if (PublishTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(PublishTimeout), "PublishTimeout must be strictly positive.");
        }
    }
}
