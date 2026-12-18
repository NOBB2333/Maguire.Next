using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Ports;

namespace Crawler.Delivery;

/// <summary>
/// Crash-safe idempotent event consumer processor backed by an authoritative <see cref="IInboxStore"/> (upgrading
/// automatically to two-phase <see cref="ITwoPhaseInboxStore"/> leases when supported) ensuring at-least-once broker
/// redeliveries or Kafka offset replays execute downstream business side effects at most once per
/// <c>(ConsumerId, EventId)</c> without skipping crashed incomplete attempts (TECHNICAL-SPEC.md §11.3, R08, WP07-02).
/// </summary>
public sealed class IdempotentInboxProcessor
{
    private readonly IInboxStore _inboxStore;
    private readonly string _consumerId;
    private readonly TimeSpan _processingLease;

    /// <summary>Initializes a new <see cref="IdempotentInboxProcessor"/>.</summary>
    public IdempotentInboxProcessor(
        IInboxStore inboxStore,
        string consumerId,
        TimeSpan? processingLease = null)
    {
        ArgumentNullException.ThrowIfNull(inboxStore);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        var lease = processingLease ?? TimeSpan.FromSeconds(30);
        if (lease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(processingLease), "ProcessingLease must be strictly positive.");
        }

        _inboxStore = inboxStore;
        _consumerId = consumerId.Trim();
        _processingLease = lease;
    }

    /// <summary>Gets the stable logical consumer identifier scoped in <c>events.inbox</c>.</summary>
    public string ConsumerId => _consumerId;

    /// <summary>Gets the configured two-phase in-progress processing lease duration.</summary>
    public TimeSpan ProcessingLease => _processingLease;

    /// <summary>
    /// Deduplicates <paramref name="envelope"/> safely:
    /// <list type="bullet">
    ///   <item>When backed by <see cref="ITwoPhaseInboxStore"/>: acquires a bounded <c>Processing</c> lease first, executes <paramref name="handler"/>, and transitions to <c>Completed</c> strictly AFTER <paramref name="handler"/> returns. If the process crashes mid-handler, the incomplete event is reclaimed on lease expiry rather than falsely skipped!</item>
    ///   <item>When backed by plain <see cref="IInboxStore"/>: calls <see cref="IInboxStore.TryRecordAsync"/> and rolls back on exception if <see cref="IInboxRollbackStore"/> is implemented.</item>
    /// </list>
    /// </summary>
    public async ValueTask<InboxProcessResult> ProcessAsync(
        ConsumedEventEnvelope envelope,
        Func<ConsumedEventEnvelope, CancellationToken, ValueTask> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(handler);

        if (_inboxStore is ITwoPhaseInboxStore twoPhase)
        {
            var claim = await twoPhase
                .TryBeginProcessingAsync(envelope.EventId, _consumerId, _processingLease, ct)
                .ConfigureAwait(false);

            if (claim.Outcome == InboxClaimOutcome.AlreadyCompleted)
            {
                return InboxProcessResult.DuplicateSkipped;
            }

            if (claim.Outcome == InboxClaimOutcome.CurrentlyInProgress)
            {
                throw new InvalidOperationException(
                    $"Event '{envelope.EventId.Value}' is currently being processed under an active lease for consumer '{_consumerId}'.");
            }

            try
            {
                await handler(envelope, ct).ConfigureAwait(false);
            }
            catch
            {
                try
                {
                    // Fenced abort (WP07-R2-01): NEVER deletes a newer worker's active Processing epoch or a Completed row!
                    _ = await twoPhase
                        .TryAbortProcessingAsync(envelope.EventId, _consumerId, claim.ProcessingEpoch, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                    // Never mask business handler failure; even if abort fails, the Processing lease expires safely.
                }

                throw;
            }

            // Strictly OUTSIDE the handler catch block so a CompleteProcessingAsync failure NEVER aborts a committed handler!
            await twoPhase.CompleteProcessingAsync(envelope.EventId, _consumerId, ct).ConfigureAwait(false);
            return InboxProcessResult.ProcessedFirstTime;
        }

        var firstTime = await _inboxStore.TryRecordAsync(envelope.EventId, _consumerId, ct).ConfigureAwait(false);
        if (!firstTime)
        {
            return InboxProcessResult.DuplicateSkipped;
        }

        try
        {
            await handler(envelope, ct).ConfigureAwait(false);
            return InboxProcessResult.ProcessedFirstTime;
        }
        catch
        {
            if (_inboxStore is IInboxRollbackStore rollbackStore)
            {
                try
                {
                    await rollbackStore
                        .RemoveAsync(envelope.EventId, _consumerId, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                    // Never mask original business handler exception.
                }
            }

            throw;
        }
    }

    /// <summary>
    /// Consumes a single message from <paramref name="consumer"/>, runs idempotent inbox processing, and calls
    /// <see cref="IEventConsumer.AcknowledgeAsync"/> strictly OUTSIDE the <see cref="ProcessAsync"/> failure handler
    /// so an acknowledgement error after durable commit NEVER rejects or dead-letters an already-committed event (WP07-02).
    /// </summary>
    public async ValueTask<(ConsumedEventEnvelope? Envelope, InboxProcessResult? Result)> ConsumeAndProcessOneAsync(
        IEventConsumer consumer,
        TimeSpan timeout,
        Func<ConsumedEventEnvelope, CancellationToken, ValueTask> handler,
        bool requeueOnFailure = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(handler);

        var envelope = await consumer.ReceiveOneAsync(timeout, ct).ConfigureAwait(false);
        if (envelope is null)
        {
            return (null, null);
        }

        InboxProcessResult result;
        try
        {
            result = await ProcessAsync(envelope, handler, ct).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await consumer.RejectAsync(envelope, requeueOnFailure, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort reject on broker disconnect must never mask the originating handler exception.
            }

            throw;
        }

        // Executed strictly AFTER durable business/inbox completion and OUTSIDE the RejectAsync catch block.
        await consumer.AcknowledgeAsync(envelope, ct).ConfigureAwait(false);
        return (envelope, result);
    }

    /// <summary>
    /// Consumes a single message from <paramref name="consumer"/> and executes a caller-supplied single-transaction
    /// inbox+business callback (e.g., <c>PostgresInboxStore.ExecuteIdempotentTransactionAsync</c>), acknowledging the
    /// broker message strictly AFTER the database transaction commits (TECHNICAL-SPEC.md §11.3, WP07-02).
    /// </summary>
    public async ValueTask<(ConsumedEventEnvelope? Envelope, InboxProcessResult? Result)> ConsumeAndProcessTransactionalAsync(
        IEventConsumer consumer,
        TimeSpan timeout,
        Func<ConsumedEventEnvelope, CancellationToken, ValueTask<InboxProcessResult>> transactionalHandler,
        bool requeueOnFailure = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(transactionalHandler);

        var envelope = await consumer.ReceiveOneAsync(timeout, ct).ConfigureAwait(false);
        if (envelope is null)
        {
            return (null, null);
        }

        InboxProcessResult result;
        try
        {
            result = await transactionalHandler(envelope, ct).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await consumer.RejectAsync(envelope, requeueOnFailure, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Never mask originating transaction exception.
            }

            throw;
        }

        await consumer.AcknowledgeAsync(envelope, ct).ConfigureAwait(false);
        return (envelope, result);
    }
}
