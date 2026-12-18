namespace Crawler.Messaging.Kafka;

/// <summary>
/// Configuration options for the Kafka messaging adapter (<c>Confluent.Kafka</c>) enforcing <c>Acks.All</c>,
/// idempotent producer mode, business-key partitioning, manual offset commits, and strict event payload caps
/// (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class KafkaOptions
{
    /// <summary>Default strict maximum event payload size in bytes (256 KiB).</summary>
    public const int DefaultMaxPayloadBytes = 256 * 1024;

    /// <summary>Gets or sets the comma-separated Kafka bootstrap servers (e.g., <c>"127.0.0.1:9092"</c>).</summary>
    public string BootstrapServers { get; init; } = string.Empty;

    /// <summary>Gets or sets the fallback topic name when an outbox message does not specify one (default <c>"crawler.events"</c>).</summary>
    public string DefaultTopic { get; init; } = "crawler.events";

    /// <summary>Gets or sets the Kafka consumer group identifier (default <c>"crawler-v7-consumer"</c>).</summary>
    public string GroupId { get; init; } = "crawler-v7-consumer";

    /// <summary>Gets or sets the Kafka client identifier (default <c>"crawler-v7"</c>).</summary>
    public string ClientId { get; init; } = "crawler-v7";

    /// <summary>Gets or sets the topics subscribed by <see cref="KafkaEventConsumer"/> (defaults to <see cref="DefaultTopic"/> when empty).</summary>
    public IReadOnlyList<string> SubscribeTopics { get; init; } = [];

    /// <summary>Gets or sets a value indicating whether producer requires <c>Acks.All</c> durability confirmation (default <see langword="true"/>).</summary>
    public bool RequireAllAcks { get; init; } = true;

    /// <summary>Gets or sets a value indicating whether Kafka idempotent producer mode is enabled (default <see langword="true"/>).</summary>
    public bool EnableIdempotence { get; init; } = true;

    /// <summary>Gets or sets the strict maximum UTF-8 event payload size in bytes (default 256 KiB).</summary>
    public int MaxPayloadBytes { get; init; } = DefaultMaxPayloadBytes;

    /// <summary>Gets or sets the producer delivery timeout in milliseconds (default 15000ms).</summary>
    public int MessageTimeoutMs { get; init; } = 15_000;

    /// <summary>Gets or sets the socket timeout in milliseconds (default 10000ms).</summary>
    public int SocketTimeoutMs { get; init; } = 10_000;

    /// <summary>Gets or sets the consumer group session timeout in milliseconds (default 10000ms).</summary>
    public int SessionTimeoutMs { get; init; } = 10_000;

    /// <summary>Validates Kafka adapter options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(BootstrapServers);
        ArgumentException.ThrowIfNullOrWhiteSpace(DefaultTopic);
        ArgumentException.ThrowIfNullOrWhiteSpace(GroupId);
        ArgumentException.ThrowIfNullOrWhiteSpace(ClientId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxPayloadBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MessageTimeoutMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SocketTimeoutMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SessionTimeoutMs);

        if (EnableIdempotence && !RequireAllAcks)
        {
            throw new ArgumentException("EnableIdempotence requires RequireAllAcks = true.", nameof(EnableIdempotence));
        }
    }
}
