using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Delivery;

/// <summary>
/// Thread-safe in-memory implementation of <see cref="IOutboxClaimStore"/> enforcing atomic lease claiming with
/// monotonic <c>claim_epoch</c> fencing, idempotent enqueue, bounded backoff retry, and dead-letter transitions.
/// </summary>
public sealed class InMemoryOutboxStore : IOutboxClaimStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, OutboxRecord> _records = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new <see cref="InMemoryOutboxStore"/>.</summary>
    public InMemoryOutboxStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public ValueTask EnqueueAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            for (var i = 0; i < messages.Count; i++)
            {
                var msg = messages[i];
                ArgumentNullException.ThrowIfNull(msg);
                if (!msg.EventId.IsValid)
                {
                    throw new ArgumentException("OutboxMessage.EventId must be initialized.", nameof(messages));
                }

                ArgumentException.ThrowIfNullOrWhiteSpace(msg.Topic);
                ArgumentException.ThrowIfNullOrWhiteSpace(msg.EventType);

                if (_records.ContainsKey(msg.EventId.Value))
                {
                    continue;
                }

                _records[msg.EventId.Value] = new OutboxRecord(
                    EventId: msg.EventId,
                    TenantId: null,
                    Topic: msg.Topic.Trim(),
                    EventType: msg.EventType.Trim(),
                    PayloadUtf8: msg.PayloadUtf8.ToArray(),
                    PartitionKey: string.IsNullOrWhiteSpace(msg.PartitionKey) ? null : msg.PartitionKey.Trim(),
                    Status: OutboxStatus.Pending,
                    DeliveryAttempts: Math.Max(0, msg.DeliveryAttempts),
                    CreatedAtUtc: msg.CreatedAtUtc.ToUniversalTime(),
                    NextAttemptAtUtc: now,
                    ClaimedUntilUtc: null,
                    LastError: null,
                    DeliveredAtUtc: null,
                    DeadLetteredAtUtc: null,
                    ClaimEpoch: 0);
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int maxCount, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            var pending = _records.Values
                .Where(r => r.Status == OutboxStatus.Pending &&
                            r.NextAttemptAtUtc <= now &&
                            (!r.ClaimedUntilUtc.HasValue || r.ClaimedUntilUtc.Value <= now))
                .OrderBy(static r => r.NextAttemptAtUtc)
                .ThenBy(static r => r.CreatedAtUtc)
                .ThenBy(static r => r.EventId.Value, StringComparer.Ordinal)
                .Take(maxCount)
                .Select(static r => r.ToMessage())
                .ToArray();

            return ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(pending);
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct = default)
    {
        var fenced = await ClaimPendingBatchFencedAsync(claimLease, maxCount, ct).ConfigureAwait(false);
        if (fenced.Count == 0)
        {
            return [];
        }

        var msgs = new OutboxMessage[fenced.Count];
        for (var i = 0; i < fenced.Count; i++)
        {
            msgs[i] = fenced[i].Message;
        }

        return msgs;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ClaimedOutboxMessage>> ClaimPendingBatchFencedAsync(
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct = default) =>
        ClaimPendingBatchFencedCoreAsync(topic: null, claimLease, maxCount, ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<ClaimedOutboxMessage>> ClaimPendingBatchFencedAsync(
        string topic,
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        return ClaimPendingBatchFencedCoreAsync(topic, claimLease, maxCount, ct);
    }

    private ValueTask<IReadOnlyList<ClaimedOutboxMessage>> ClaimPendingBatchFencedCoreAsync(
        string? topic,
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (claimLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(claimLease), "ClaimLease must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        var now = _timeProvider.GetUtcNow();
        var claimUntil = now + claimLease;

        lock (_gate)
        {
            var due = _records.Values
                .Where(r => r.Status == OutboxStatus.Pending &&
                            (topic is null || string.Equals(r.Topic, topic, StringComparison.Ordinal)) &&
                            r.NextAttemptAtUtc <= now &&
                            (!r.ClaimedUntilUtc.HasValue || r.ClaimedUntilUtc.Value <= now))
                .OrderBy(static r => r.NextAttemptAtUtc)
                .ThenBy(static r => r.CreatedAtUtc)
                .ThenBy(static r => r.EventId.Value, StringComparer.Ordinal)
                .Take(maxCount)
                .ToArray();

            var claimed = new ClaimedOutboxMessage[due.Length];
            for (var i = 0; i < due.Length; i++)
            {
                var nextEpoch = due[i].ClaimEpoch + 1L;
                var updated = due[i] with
                {
                    ClaimedUntilUtc = claimUntil,
                    ClaimEpoch = nextEpoch,
                };
                _records[updated.EventId.Value] = updated;
                claimed[i] = new ClaimedOutboxMessage(updated.ToMessage(), nextEpoch);
            }

            return ValueTask.FromResult<IReadOnlyList<ClaimedOutboxMessage>>(claimed);
        }
    }

    /// <inheritdoc />
    public ValueTask MarkDeliveredAsync(EventId eventId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (_records.TryGetValue(eventId.Value, out var existing) && existing.Status != OutboxStatus.Delivered)
            {
                _records[eventId.Value] = existing with
                {
                    Status = OutboxStatus.Delivered,
                    DeliveredAtUtc = now,
                    ClaimedUntilUtc = null,
                    LastError = null,
                };
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask MarkFailedAsync(
        EventId eventId,
        string sanitizedReason,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        lock (_gate)
        {
            if (_records.TryGetValue(eventId.Value, out var existing) && existing.Status == OutboxStatus.Pending)
            {
                _records[eventId.Value] = existing with
                {
                    DeliveryAttempts = existing.DeliveryAttempts + 1,
                    NextAttemptAtUtc = nextAttemptAtUtc.ToUniversalTime(),
                    ClaimedUntilUtc = null,
                    LastError = sanitizedReason,
                };
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<bool> TryMarkFailedAsync(
        EventId eventId,
        long expectedClaimEpoch,
        string sanitizedReason,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        lock (_gate)
        {
            if (!_records.TryGetValue(eventId.Value, out var existing) ||
                existing.Status != OutboxStatus.Pending ||
                existing.ClaimEpoch != expectedClaimEpoch)
            {
                return ValueTask.FromResult(false);
            }

            _records[eventId.Value] = existing with
            {
                DeliveryAttempts = existing.DeliveryAttempts + 1,
                NextAttemptAtUtc = nextAttemptAtUtc.ToUniversalTime(),
                ClaimedUntilUtc = null,
                LastError = sanitizedReason,
            };
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask MarkDeadLetterAsync(EventId eventId, string sanitizedReason, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (_records.TryGetValue(eventId.Value, out var existing) && existing.Status == OutboxStatus.Pending)
            {
                _records[eventId.Value] = existing with
                {
                    Status = OutboxStatus.DeadLettered,
                    DeliveryAttempts = existing.DeliveryAttempts + 1,
                    DeadLetteredAtUtc = now,
                    ClaimedUntilUtc = null,
                    LastError = sanitizedReason,
                };
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<bool> TryMarkDeadLetterAsync(
        EventId eventId,
        long expectedClaimEpoch,
        string sanitizedReason,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (!_records.TryGetValue(eventId.Value, out var existing) ||
                existing.Status != OutboxStatus.Pending ||
                existing.ClaimEpoch != expectedClaimEpoch)
            {
                return ValueTask.FromResult(false);
            }

            _records[eventId.Value] = existing with
            {
                Status = OutboxStatus.DeadLettered,
                DeliveryAttempts = existing.DeliveryAttempts + 1,
                DeadLetteredAtUtc = now,
                ClaimedUntilUtc = null,
                LastError = sanitizedReason,
            };
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<OutboxRecord?> GetOutboxRecordAsync(EventId eventId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        lock (_gate)
        {
            return ValueTask.FromResult(_records.TryGetValue(eventId.Value, out var record) ? record : null);
        }
    }

    /// <summary>Returns a point-in-time snapshot of all stored outbox records.</summary>
    public IReadOnlyList<OutboxRecord> SnapshotAll()
    {
        lock (_gate)
        {
            return _records.Values
                .OrderBy(static r => r.CreatedAtUtc)
                .ThenBy(static r => r.EventId.Value, StringComparer.Ordinal)
                .ToArray();
        }
    }
}
