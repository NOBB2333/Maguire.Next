using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Abstractions.Delivery;

/// <summary>
/// Extended authoritative Outbox contract supporting atomic lease-based batch claiming
/// (<c>FOR UPDATE SKIP LOCKED</c> / SQLite <c>BEGIN IMMEDIATE</c>), dead-letter transitions, and inspection
/// so concurrent dispatchers never double-send the same pending event (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public interface IOutboxClaimStore : IOutboxStore
{
    /// <summary>
    /// Atomically claims up to <paramref name="maxCount"/> due pending outbox events for <paramref name="claimLease"/>,
    /// incrementing <c>claim_epoch</c> and hiding them from concurrent dispatchers until the lease expires or a terminal/retry transition is recorded.
    /// </summary>
    ValueTask<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically claims up to <paramref name="maxCount"/> due pending outbox events for <paramref name="claimLease"/>,
    /// returning each message paired with its monotonic <see cref="ClaimedOutboxMessage.ClaimEpoch"/> fencing token.
    /// </summary>
    ValueTask<IReadOnlyList<ClaimedOutboxMessage>> ClaimPendingBatchFencedAsync(
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically claims up to <paramref name="maxCount"/> due pending outbox events restricted to <paramref name="topic"/>
    /// for <paramref name="claimLease"/>, returning each message paired with its monotonic
    /// <see cref="ClaimedOutboxMessage.ClaimEpoch"/> fencing token without locking or starving unrelated topics.
    /// </summary>
    ValueTask<IReadOnlyList<ClaimedOutboxMessage>> ClaimPendingBatchFencedAsync(
        string topic,
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct = default);

    /// <summary>
    /// Records a delivery failure and schedules bounded backoff retry strictly when the stored <c>claim_epoch</c>
    /// still matches <paramref name="expectedClaimEpoch"/> (rejects stale/expired dispatchers).
    /// </summary>
    /// <returns><see langword="true"/> if applied; <see langword="false"/> if fenced by a newer claim epoch or already terminal.</returns>
    ValueTask<bool> TryMarkFailedAsync(
        EventId eventId,
        long expectedClaimEpoch,
        string sanitizedReason,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions an outbox event into <see cref="OutboxStatus.DeadLettered"/> strictly when the stored <c>claim_epoch</c>
    /// still matches <paramref name="expectedClaimEpoch"/> (rejects stale/expired dispatchers).
    /// </summary>
    /// <returns><see langword="true"/> if dead-lettered; <see langword="false"/> if fenced by a newer claim epoch or already terminal.</returns>
    ValueTask<bool> TryMarkDeadLetterAsync(
        EventId eventId,
        long expectedClaimEpoch,
        string sanitizedReason,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions an outbox event into <see cref="OutboxStatus.DeadLettered"/> after retry exhaustion or a
    /// non-retryable failure, storing only sanitized error diagnostics.
    /// </summary>
    ValueTask MarkDeadLetterAsync(
        EventId eventId,
        string sanitizedReason,
        CancellationToken ct = default);

    /// <summary>Retrieves the full authoritative <see cref="OutboxRecord"/> for <paramref name="eventId"/>, or <see langword="null"/> if absent.</summary>
    ValueTask<OutboxRecord?> GetOutboxRecordAsync(
        EventId eventId,
        CancellationToken ct = default);
}

/// <summary>
/// Optional rollback capability implemented by <see cref="IInboxStore"/> adapters so non-transactional consumer handlers
/// can release a recorded inbox entry if business processing throws before completion, allowing safe redelivery (R08).
/// </summary>
public interface IInboxRollbackStore : IInboxStore
{
    /// <summary>Removes an uncommitted inbox marker for <c>(eventId, consumerId)</c> after handler failure.</summary>
    ValueTask<bool> RemoveAsync(EventId eventId, string consumerId, CancellationToken ct = default);
}

/// <summary>
/// Crash-safe two-phase <c>events.inbox</c> contract separating leased in-flight processing (<c>status = Processing</c>)
/// from durably completed deduplication (<c>status = Completed</c>) so a mid-handler process crash never permanently
/// marks an uncompleted event as <see cref="InboxProcessResult.DuplicateSkipped"/> (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public interface ITwoPhaseInboxStore : IInboxRollbackStore
{
    /// <summary>
    /// Atomically attempts to acquire a bounded <paramref name="processingLease"/> for <c>(eventId, consumerId)</c>,
    /// incrementing <c>processing_epoch</c> on first insert or expired-lease reclaim and returning the fenced
    /// <see cref="InboxClaimResult"/>.
    /// </summary>
    ValueTask<InboxClaimResult> TryBeginProcessingAsync(
        EventId eventId,
        string consumerId,
        TimeSpan processingLease,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically aborts an uncommitted <c>Processing</c> entry strictly when <c>status == 0</c> AND
    /// <c>processing_epoch == expectedProcessingEpoch</c> so a stale failing worker can NEVER delete a newer
    /// worker's active processing lease or an already-completed inbox record (WP07-R2-01).
    /// </summary>
    /// <returns><see langword="true"/> if the matching incomplete processing entry was deleted; <see langword="false"/> if fenced or already completed.</returns>
    ValueTask<bool> TryAbortProcessingAsync(
        EventId eventId,
        string consumerId,
        long expectedProcessingEpoch,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically marks <c>(eventId, consumerId)</c> as durably completed strictly AFTER business side effects succeed.
    /// </summary>
    ValueTask CompleteProcessingAsync(
        EventId eventId,
        string consumerId,
        CancellationToken ct = default);
}

/// <summary>
/// Manual-acknowledgement event consumer contract implemented by RabbitMQ and Kafka messaging adapters
/// (never auto-acking before durable business/inbox completion; TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public interface IEventConsumer : IAsyncDisposable
{
    /// <summary>
    /// Receives the next available event envelope up to <paramref name="timeout"/>, or returns <see langword="null"/>
    /// if no message arrives within the timeout window.
    /// </summary>
    ValueTask<ConsumedEventEnvelope?> ReceiveOneAsync(TimeSpan timeout, CancellationToken ct = default);

    /// <summary>
    /// Explicitly acknowledges or commits the offset of <paramref name="envelope"/> strictly AFTER business and inbox
    /// processing have durably succeeded.
    /// </summary>
    ValueTask AcknowledgeAsync(ConsumedEventEnvelope envelope, CancellationToken ct = default);

    /// <summary>
    /// Rejects <paramref name="envelope"/>, either requeuing/rewinding for retry (<paramref name="requeue"/> == <see langword="true"/>)
    /// or dead-lettering/skipping (<paramref name="requeue"/> == <see langword="false"/>).
    /// </summary>
    ValueTask RejectAsync(ConsumedEventEnvelope envelope, bool requeue, CancellationToken ct = default);

    /// <summary>
    /// Rewinds assigned stream partitions to the earliest retained offset for replay verification
    /// (supported by log-based brokers such as Kafka).
    /// </summary>
    ValueTask SeekToBeginningAsync(CancellationToken ct = default);
}

/// <summary>
/// Lightweight, fire-and-forget cluster wakeup signal bus (implemented by Redis Pub/Sub; NEVER authoritative task state per §11.3).
/// </summary>
public interface IWakeupBus
{
    /// <summary>Publishes a lightweight wakeup notification payload on <paramref name="channel"/>.</summary>
    ValueTask PublishWakeupAsync(string channel, string payload, CancellationToken ct = default);

    /// <summary>
    /// Subscribes <paramref name="handler"/> to wakeup signals on <paramref name="channel"/> and returns a disposable
    /// subscription handle that cleanly unsubscribes on disposal.
    /// </summary>
    ValueTask<IAsyncDisposable> SubscribeWakeupAsync(
        string channel,
        Func<string, ValueTask> handler,
        CancellationToken ct = default);
}
