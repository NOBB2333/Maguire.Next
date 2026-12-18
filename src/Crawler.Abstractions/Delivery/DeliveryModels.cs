using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Abstractions.Delivery;

/// <summary>
/// Durable lifecycle state of a transactional Outbox event (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public enum OutboxStatus
{
    /// <summary>Pending delivery or scheduled for bounded backoff retry.</summary>
    Pending = 0,

    /// <summary>Durably confirmed delivered to the downstream broker or webhook subscriber.</summary>
    Delivered = 1,

    /// <summary>Exceeded retry budget or hit a non-retryable payload/routing violation; moved to dead-letter state.</summary>
    DeadLettered = 2,
}

/// <summary>
/// Full authoritative Outbox row including delivery lease, backoff schedule, dead-letter metadata, and sanitized error details
/// (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed record OutboxRecord(
    EventId EventId,
    TenantId? TenantId,
    string Topic,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8,
    string? PartitionKey,
    OutboxStatus Status,
    int DeliveryAttempts,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset NextAttemptAtUtc,
    DateTimeOffset? ClaimedUntilUtc,
    string? LastError,
    DateTimeOffset? DeliveredAtUtc,
    DateTimeOffset? DeadLetteredAtUtc,
    long ClaimEpoch = 0)
{
    /// <summary>Projects this authoritative record into a compact <see cref="OutboxMessage"/> for dispatch.</summary>
    public OutboxMessage ToMessage() => new(
        EventId,
        Topic,
        EventType,
        PayloadUtf8,
        PartitionKey,
        CreatedAtUtc,
        DeliveryAttempts);
}

/// <summary>
/// Atomically claimed <see cref="OutboxMessage"/> paired with its monotonic <see cref="ClaimEpoch"/> fencing token
/// preventing an expired dispatcher from clobbering or dead-lettering a newer dispatcher's active claim (R08).
/// </summary>
public sealed record ClaimedOutboxMessage(
    OutboxMessage Message,
    long ClaimEpoch);

/// <summary>
/// Outcome of attempting to acquire a crash-safe two-phase <c>events.inbox</c> processing lease (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public enum InboxClaimOutcome
{
    /// <summary>Processing lease acquired (either first time seen or reclaimed after a previous worker crashed and its lease expired).</summary>
    Acquired = 0,

    /// <summary>Event was already durably completed for this consumer and must be skipped with zero side effects.</summary>
    AlreadyCompleted = 1,

    /// <summary>Event is currently being processed under an active non-expired lease by another consumer attempt.</summary>
    CurrentlyInProgress = 2,
}

/// <summary>
/// Result of attempting to acquire a crash-safe two-phase <c>events.inbox</c> processing lease, pairing the
/// <see cref="InboxClaimOutcome"/> with its monotonic <see cref="ProcessingEpoch"/> fencing token (WP07-R2-01).
/// </summary>
public sealed record InboxClaimResult(
    InboxClaimOutcome Outcome,
    long ProcessingEpoch);

/// <summary>
/// Telemetry summary returned by a single <c>OutboxDispatcher</c> dispatch cycle (R08).
/// </summary>
public sealed record OutboxDispatchSummary(
    int ClaimedCount,
    int DeliveredCount,
    int FailedRetriedCount,
    int DeadLetteredCount,
    IReadOnlyList<TimeSpan> DeliveryLatencies);

/// <summary>
/// Idempotency result returned when processing a consumed event through <c>IdempotentInboxProcessor</c> (R08).
/// </summary>
public enum InboxProcessResult
{
    /// <summary>Event was observed for the first time for this consumer and its business handler executed.</summary>
    ProcessedFirstTime = 0,

    /// <summary>Event was already durably recorded in <c>events.inbox</c> and skipped with zero duplicate side effects.</summary>
    DuplicateSkipped = 1,
}

/// <summary>
/// Declarative routing rule mapping an event-type prefix to a normalized destination topic and named <see cref="IEventPublisher"/>.
/// </summary>
public sealed record EventRouteRule
{
    /// <summary>Initializes a validated <see cref="EventRouteRule"/>.</summary>
    public EventRouteRule(string eventTypePrefix, string topic, string targetPublisherName)
    {
        ArgumentNullException.ThrowIfNull(eventTypePrefix);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetPublisherName);

        EventTypePrefix = eventTypePrefix.Trim();
        Topic = topic.Trim();
        TargetPublisherName = targetPublisherName.Trim();
    }

    /// <summary>Gets the matched event-type prefix (empty string matches any event type as a fallback rule).</summary>
    public string EventTypePrefix { get; }

    /// <summary>Gets the target broker topic or routing key.</summary>
    public string Topic { get; }

    /// <summary>Gets the target registered publisher key (e.g., <c>"rabbitmq"</c>, <c>"kafka"</c>, <c>"webhook"</c>).</summary>
    public string TargetPublisherName { get; }
}

/// <summary>
/// Broker-neutral consumed event envelope produced by RabbitMQ and Kafka <see cref="IEventConsumer"/> implementations.
/// </summary>
public sealed record ConsumedEventEnvelope(
    EventId EventId,
    string Topic,
    string EventType,
    string? PartitionKey,
    ReadOnlyMemory<byte> PayloadUtf8,
    string DeliveryTagOrOffset,
    bool Redelivered,
    DateTimeOffset ReceivedAtUtc);

/// <summary>
/// Exception thrown when an outgoing event payload exceeds the configured <c>MaxPayloadBytes</c> guard,
/// preventing accidental full HTTP response forwarding over message brokers (TECHNICAL-SPEC.md §11.3).
/// </summary>
public sealed class PayloadTooLargeException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="PayloadTooLargeException"/>.</summary>
    public PayloadTooLargeException()
        : this(0, 0, "Event payload exceeded configured maximum size.")
    {
    }

    /// <summary>Initializes a new <see cref="PayloadTooLargeException"/> with a message.</summary>
    public PayloadTooLargeException(string message)
        : this(0, 0, message)
    {
    }

    /// <summary>Initializes a new <see cref="PayloadTooLargeException"/> with a message and inner exception.</summary>
    public PayloadTooLargeException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Initializes a <see cref="PayloadTooLargeException"/> detailing actual vs allowed payload byte lengths.</summary>
    public PayloadTooLargeException(int actualBytes, int maxAllowedBytes, string? message = null)
        : base(message ?? $"Event payload size ({actualBytes} bytes) exceeds MaxPayloadBytes ({maxAllowedBytes} bytes); forward compact metadata + object reference instead.")
    {
        ActualBytes = actualBytes;
        MaxAllowedBytes = maxAllowedBytes;
    }

    /// <summary>Gets the rejected payload size in bytes.</summary>
    public int ActualBytes { get; }

    /// <summary>Gets the configured maximum permitted payload size in bytes.</summary>
    public int MaxAllowedBytes { get; }

    /// <inheritdoc />
    public ErrorCategory Category => ErrorCategory.ParseSchemaError;

    /// <inheritdoc />
    public int? StatusCode => null;

    /// <inheritdoc />
    public TimeSpan? RetryAfter => null;
}

/// <summary>
/// Exception thrown when a message cannot be routed to any configured broker queue or target publisher
/// (e.g., RabbitMQ <c>mandatory: true</c> <c>basic.return</c>; R08).
/// </summary>
public sealed class UnroutableMessageException : Exception
{
    /// <summary>Initializes a new <see cref="UnroutableMessageException"/>.</summary>
    public UnroutableMessageException()
        : base("Message could not be routed to any destination queue or publisher.")
    {
    }

    /// <summary>Initializes a new <see cref="UnroutableMessageException"/> with a message.</summary>
    public UnroutableMessageException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new <see cref="UnroutableMessageException"/> with a message and inner exception.</summary>
    public UnroutableMessageException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Initializes an <see cref="UnroutableMessageException"/> capturing routing details.</summary>
    public UnroutableMessageException(
        EventId eventId,
        string routingKey,
        string reason,
        ushort? brokerReplyCode = null)
        : base($"Event '{eventId.Value}' could not be routed via '{routingKey}': {reason}")
    {
        EventId = eventId;
        RoutingKey = routingKey;
        BrokerReplyCode = brokerReplyCode;
    }

    /// <summary>Gets the unroutable event identifier.</summary>
    public EventId EventId { get; }

    /// <summary>Gets the unroutable topic or routing key.</summary>
    public string? RoutingKey { get; }

    /// <summary>Gets the optional broker reply code (e.g., AMQP 312 NO_ROUTE).</summary>
    public ushort? BrokerReplyCode { get; }
}
