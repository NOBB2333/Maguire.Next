using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Typed business result delivery branch contract (TECHNICAL-SPEC.md §4.2–§4.3).
/// </summary>
public interface IResultSink
{
    /// <summary>Gets the stable sink identifier.</summary>
    string SinkId { get; }

    /// <summary>Persists or delivers a batch of emitted results idempotently.</summary>
    ValueTask WriteBatchAsync(
        RunId runId,
        IReadOnlyList<ResultEmission> results,
        CancellationToken ct = default);
}

/// <summary>
/// Transactional outbox record awaiting reliable downstream delivery (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed record OutboxMessage(
    EventId EventId,
    string Topic,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8,
    string? PartitionKey,
    DateTimeOffset CreatedAtUtc,
    int DeliveryAttempts);

/// <summary>
/// Authoritative transactional Outbox store contract (TECHNICAL-SPEC.md §11.3).
/// </summary>
public interface IOutboxStore
{
    /// <summary>Enqueues outbox messages within the authoritative persistence boundary.</summary>
    ValueTask EnqueueAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default);

    /// <summary>Fetches a bounded batch of undelivered outbox messages ready for dispatch.</summary>
    ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int maxCount, CancellationToken ct = default);

    /// <summary>Marks an outbox message as durably confirmed by the broker/subscriber.</summary>
    ValueTask MarkDeliveredAsync(EventId eventId, CancellationToken ct = default);

    /// <summary>Records a delivery failure and schedules bounded backoff retry.</summary>
    ValueTask MarkFailedAsync(EventId eventId, string sanitizedReason, DateTimeOffset nextAttemptAtUtc, CancellationToken ct = default);
}

/// <summary>
/// Idempotent consumer Inbox contract preventing duplicate side effects on at-least-once redelivery (R08).
/// </summary>
public interface IInboxStore
{
    /// <summary>
    /// Atomically records (<paramref name="eventId"/>, <paramref name="consumerId"/>).
    /// Returns <see langword="true"/> if first time seen, or <see langword="false"/> if already processed.
    /// </summary>
    ValueTask<bool> TryRecordAsync(EventId eventId, string consumerId, CancellationToken ct = default);
}

/// <summary>
/// Messaging/event publishing port implemented by RabbitMQ, Kafka, or Webhook adapters (never forwarding full responses by default).
/// </summary>
public interface IEventPublisher
{
    /// <summary>Publishes a single outbox message and awaits broker publisher confirmation.</summary>
    ValueTask PublishAsync(OutboxMessage message, CancellationToken ct = default);

    /// <summary>Publishes a batch of outbox messages and awaits broker publisher confirmations.</summary>
    ValueTask PublishBatchAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default);
}

/// <summary>
/// Rebuildable distributed cache and coordination port (implemented by Redis/Garnet adapter; never authoritative task truth per §11.3).
/// </summary>
public interface ICacheCoordinator
{
    /// <summary>Reads a cached binary entry, or <see langword="null"/> on cache miss.</summary>
    ValueTask<ReadOnlyMemory<byte>?> GetAsync(string key, CancellationToken ct = default);

    /// <summary>Writes a cached binary entry with an explicit bounded time-to-live.</summary>
    ValueTask SetAsync(string key, ReadOnlyMemory<byte> value, TimeSpan ttl, CancellationToken ct = default);

    /// <summary>Removes a cached entry.</summary>
    ValueTask RemoveAsync(string key, CancellationToken ct = default);
}
