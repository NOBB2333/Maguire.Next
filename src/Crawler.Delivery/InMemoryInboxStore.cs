using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Delivery;

/// <summary>
/// Thread-safe in-memory implementation of <see cref="ITwoPhaseInboxStore"/> supporting single-phase
/// <see cref="TryRecordAsync"/> and epoch-fenced crash-safe two-phase <see cref="TryBeginProcessingAsync"/> /
/// <see cref="TryAbortProcessingAsync"/> / <see cref="CompleteProcessingAsync"/> (WP07-02, WP07-R2-01).
/// </summary>
public sealed class InMemoryInboxStore : ITwoPhaseInboxStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string ConsumerId, string EventId), InboxEntry> _entries = new();
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new <see cref="InMemoryInboxStore"/>.</summary>
    public InMemoryInboxStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the count of recorded (processing + completed) consumer-event entries.</summary>
    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>Gets the count of durably completed consumer-event entries.</summary>
    public int CompletedCount
    {
        get
        {
            lock (_gate)
            {
                return _entries.Values.Count(static e => e.Completed);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> TryRecordAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        var key = (consumerId.Trim(), eventId.Value);
        var now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            if (_entries.ContainsKey(key))
            {
                return ValueTask.FromResult(false);
            }

            _entries[key] = new InboxEntry(Completed: true, ProcessingLeaseUntilUtc: null, ProcessingEpoch: 1, UpdatedAtUtc: now);
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<InboxClaimResult> TryBeginProcessingAsync(
        EventId eventId,
        string consumerId,
        TimeSpan processingLease,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        if (processingLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(processingLease), "ProcessingLease must be strictly positive.");
        }

        var key = (consumerId.Trim(), eventId.Value);
        var now = _timeProvider.GetUtcNow();
        var leaseUntil = now + processingLease;

        lock (_gate)
        {
            if (!_entries.TryGetValue(key, out var existing))
            {
                _entries[key] = new InboxEntry(Completed: false, ProcessingLeaseUntilUtc: leaseUntil, ProcessingEpoch: 1, UpdatedAtUtc: now);
                return ValueTask.FromResult(new InboxClaimResult(InboxClaimOutcome.Acquired, 1));
            }

            if (existing.Completed)
            {
                return ValueTask.FromResult(new InboxClaimResult(InboxClaimOutcome.AlreadyCompleted, existing.ProcessingEpoch));
            }

            if (!existing.ProcessingLeaseUntilUtc.HasValue || existing.ProcessingLeaseUntilUtc.Value <= now)
            {
                var nextEpoch = existing.ProcessingEpoch + 1L;
                _entries[key] = new InboxEntry(Completed: false, ProcessingLeaseUntilUtc: leaseUntil, ProcessingEpoch: nextEpoch, UpdatedAtUtc: now);
                return ValueTask.FromResult(new InboxClaimResult(InboxClaimOutcome.Acquired, nextEpoch));
            }

            return ValueTask.FromResult(new InboxClaimResult(InboxClaimOutcome.CurrentlyInProgress, existing.ProcessingEpoch));
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> TryAbortProcessingAsync(
        EventId eventId,
        string consumerId,
        long expectedProcessingEpoch,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        var key = (consumerId.Trim(), eventId.Value);

        lock (_gate)
        {
            if (!_entries.TryGetValue(key, out var existing) ||
                existing.Completed ||
                existing.ProcessingEpoch != expectedProcessingEpoch)
            {
                return ValueTask.FromResult(false);
            }

            return ValueTask.FromResult(_entries.Remove(key));
        }
    }

    /// <inheritdoc />
    public ValueTask CompleteProcessingAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        var key = (consumerId.Trim(), eventId.Value);
        var now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            var epoch = _entries.TryGetValue(key, out var existing) ? existing.ProcessingEpoch : 1L;
            _entries[key] = new InboxEntry(Completed: true, ProcessingLeaseUntilUtc: null, ProcessingEpoch: epoch, UpdatedAtUtc: now);
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<bool> RemoveAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        var key = (consumerId.Trim(), eventId.Value);

        lock (_gate)
        {
            return ValueTask.FromResult(_entries.Remove(key));
        }
    }

    private readonly record struct InboxEntry(
        bool Completed,
        DateTimeOffset? ProcessingLeaseUntilUtc,
        long ProcessingEpoch,
        DateTimeOffset UpdatedAtUtc);
}
