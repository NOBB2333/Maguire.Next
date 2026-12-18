using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="IOutboxClaimStore"/> using serialized single-writer
/// <c>BEGIN IMMEDIATE</c> transactions for atomic batch claiming, bounded backoff retry, and dead-letter transitions
/// (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class SqliteOutboxStore : IOutboxClaimStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a standalone <see cref="SqliteOutboxStore"/> owning its SQLite WAL connection gate.</summary>
    public SqliteOutboxStore(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal SqliteOutboxStore(SqliteConnectionContext context, bool ownsContext, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(context);
        _context = context;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider;
    }

    /// <summary>Applies SQLite WAL PRAGMAs and idempotent schema migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask EnqueueAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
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

                    await using var cmd = conn.CreateCommand();
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        INSERT INTO events_outbox (
                            event_id, run_id, tenant_id, task_id, topic, event_type, schema_version,
                            payload_utf8, partition_key, status, delivery_attempts, next_attempt_at_utc,
                            claimed_until_utc, created_at_utc
                        ) VALUES (
                            @eventId, NULL, NULL, NULL, @topic, @eventType, 1,
                            @payload, @partKey, 0, @attempts, @now,
                            NULL, @createdAt
                        )
                        ON CONFLICT(event_id) DO NOTHING;
                        """;
                    cmd.Parameters.AddWithValue("@eventId", msg.EventId.Value);
                    cmd.Parameters.AddWithValue("@topic", msg.Topic.Trim());
                    cmd.Parameters.AddWithValue("@eventType", msg.EventType.Trim());
                    cmd.Parameters.AddWithValue("@payload", msg.PayloadUtf8.ToArray());
                    cmd.Parameters.AddWithValue("@partKey", string.IsNullOrWhiteSpace(msg.PartitionKey) ? DBNull.Value : msg.PartitionKey.Trim());
                    cmd.Parameters.AddWithValue("@attempts", Math.Max(0, msg.DeliveryAttempts));
                    cmd.Parameters.AddWithValue("@now", nowTicks);
                    cmd.Parameters.AddWithValue("@createdAt", msg.CreatedAtUtc.ToUniversalTime().UtcTicks);
                    await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int maxCount, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return await _context.ExecuteReadSnapshotAsync<IReadOnlyList<OutboxMessage>>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT event_id, topic, event_type, payload_utf8, partition_key, created_at_utc, delivery_attempts
                    FROM events_outbox
                    WHERE status = 0
                      AND next_attempt_at_utc <= @now
                      AND (claimed_until_utc IS NULL OR claimed_until_utc <= @now)
                    ORDER BY next_attempt_at_utc ASC, created_at_utc ASC, event_id ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@limit", maxCount);

                var rows = new List<OutboxMessage>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    rows.Add(ReadMessage(reader));
                }

                return rows;
            },
            ct).ConfigureAwait(false);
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

    private async ValueTask<IReadOnlyList<ClaimedOutboxMessage>> ClaimPendingBatchFencedCoreAsync(
        string? topic,
        TimeSpan claimLease,
        int maxCount,
        CancellationToken ct)
    {
        if (claimLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(claimLease), "ClaimLease must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        var now = _timeProvider.GetUtcNow();
        var nowTicks = now.UtcTicks;
        var claimUntilTicks = (now + claimLease).UtcTicks;

        return await _context.ExecuteWriteAsync<IReadOnlyList<ClaimedOutboxMessage>>(
            async (conn, tx, token) =>
            {
                var claimed = new List<ClaimedOutboxMessage>();
                await using (var selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText = topic is null
                        ? """
                          SELECT event_id, topic, event_type, payload_utf8, partition_key, created_at_utc, delivery_attempts, claim_epoch
                          FROM events_outbox
                          WHERE status = 0
                            AND next_attempt_at_utc <= @now
                            AND (claimed_until_utc IS NULL OR claimed_until_utc <= @now)
                          ORDER BY next_attempt_at_utc ASC, created_at_utc ASC, event_id ASC
                          LIMIT @limit;
                          """
                        : """
                          SELECT event_id, topic, event_type, payload_utf8, partition_key, created_at_utc, delivery_attempts, claim_epoch
                          FROM events_outbox
                          WHERE status = 0
                            AND topic = @topic
                            AND next_attempt_at_utc <= @now
                            AND (claimed_until_utc IS NULL OR claimed_until_utc <= @now)
                          ORDER BY next_attempt_at_utc ASC, created_at_utc ASC, event_id ASC
                          LIMIT @limit;
                          """;
                    selectCmd.Parameters.AddWithValue("@now", nowTicks);
                    selectCmd.Parameters.AddWithValue("@limit", maxCount);
                    if (topic is not null)
                    {
                        selectCmd.Parameters.AddWithValue("@topic", topic);
                    }

                    await using var reader = await selectCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    while (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        var nextEpoch = reader.GetInt64(7) + 1L;
                        claimed.Add(new ClaimedOutboxMessage(ReadMessage(reader), nextEpoch));
                    }
                }

                for (var i = 0; i < claimed.Count; i++)
                {
                    await using var updateCmd = conn.CreateCommand();
                    updateCmd.Transaction = tx;
                    updateCmd.CommandText =
                        "UPDATE events_outbox SET claimed_until_utc = @claimUntil, claim_epoch = @nextEpoch WHERE event_id = @eventId AND status = 0;";
                    updateCmd.Parameters.AddWithValue("@claimUntil", claimUntilTicks);
                    updateCmd.Parameters.AddWithValue("@nextEpoch", claimed[i].ClaimEpoch);
                    updateCmd.Parameters.AddWithValue("@eventId", claimed[i].Message.EventId.Value);
                    await updateCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return claimed;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask MarkDeliveredAsync(EventId eventId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE events_outbox
                    SET status = 1,
                        delivered_at_utc = @now,
                        claimed_until_utc = NULL,
                        last_error = NULL
                    WHERE event_id = @eventId
                      AND status <> 1;
                    """;
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask MarkFailedAsync(
        EventId eventId,
        string sanitizedReason,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE events_outbox
                    SET status = 0,
                        delivery_attempts = delivery_attempts + 1,
                        next_attempt_at_utc = @nextAttempt,
                        claimed_until_utc = NULL,
                        last_error = @reason
                    WHERE event_id = @eventId
                      AND status = 0;
                    """;
                cmd.Parameters.AddWithValue("@nextAttempt", nextAttemptAtUtc.ToUniversalTime().UtcTicks);
                cmd.Parameters.AddWithValue("@reason", sanitizedReason);
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryMarkFailedAsync(
        EventId eventId,
        long expectedClaimEpoch,
        string sanitizedReason,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE events_outbox
                    SET status = 0,
                        delivery_attempts = delivery_attempts + 1,
                        next_attempt_at_utc = @nextAttempt,
                        claimed_until_utc = NULL,
                        last_error = @reason
                    WHERE event_id = @eventId
                      AND status = 0
                      AND claim_epoch = @expectedClaimEpoch;
                    """;
                cmd.Parameters.AddWithValue("@nextAttempt", nextAttemptAtUtc.ToUniversalTime().UtcTicks);
                cmd.Parameters.AddWithValue("@reason", sanitizedReason);
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@expectedClaimEpoch", expectedClaimEpoch);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask MarkDeadLetterAsync(
        EventId eventId,
        string sanitizedReason,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE events_outbox
                    SET status = 2,
                        delivery_attempts = delivery_attempts + 1,
                        dead_lettered_at_utc = @now,
                        claimed_until_utc = NULL,
                        last_error = @reason
                    WHERE event_id = @eventId
                      AND status = 0;
                    """;
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@reason", sanitizedReason);
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryMarkDeadLetterAsync(
        EventId eventId,
        long expectedClaimEpoch,
        string sanitizedReason,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentNullException.ThrowIfNull(sanitizedReason);

        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    UPDATE events_outbox
                    SET status = 2,
                        delivery_attempts = delivery_attempts + 1,
                        dead_lettered_at_utc = @now,
                        claimed_until_utc = NULL,
                        last_error = @reason
                    WHERE event_id = @eventId
                      AND status = 0
                      AND claim_epoch = @expectedClaimEpoch;
                    """;
                cmd.Parameters.AddWithValue("@now", nowTicks);
                cmd.Parameters.AddWithValue("@reason", sanitizedReason);
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@expectedClaimEpoch", expectedClaimEpoch);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<OutboxRecord?> GetOutboxRecordAsync(EventId eventId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        return await _context.ExecuteReadSnapshotAsync<OutboxRecord?>(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT event_id, tenant_id, topic, event_type, payload_utf8, partition_key,
                           status, delivery_attempts, created_at_utc, next_attempt_at_utc, claimed_until_utc,
                           last_error, delivered_at_utc, dead_lettered_at_utc, claim_epoch
                    FROM events_outbox
                    WHERE event_id = @eventId;
                    """;
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                if (!await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    return null;
                }

                return new OutboxRecord(
                    EventId: new EventId(reader.GetString(0)),
                    TenantId: reader.IsDBNull(1) || string.IsNullOrWhiteSpace(reader.GetString(1)) ? null : new TenantId(reader.GetString(1)),
                    Topic: reader.GetString(2),
                    EventType: reader.GetString(3),
                    PayloadUtf8: (byte[])reader.GetValue(4),
                    PartitionKey: reader.IsDBNull(5) ? null : reader.GetString(5),
                    Status: (OutboxStatus)reader.GetInt32(6),
                    DeliveryAttempts: reader.GetInt32(7),
                    CreatedAtUtc: new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
                    NextAttemptAtUtc: new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
                    ClaimedUntilUtc: reader.IsDBNull(10) ? null : new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero),
                    LastError: reader.IsDBNull(11) ? null : reader.GetString(11),
                    DeliveredAtUtc: reader.IsDBNull(12) ? null : new DateTimeOffset(reader.GetInt64(12), TimeSpan.Zero),
                    DeadLetteredAtUtc: reader.IsDBNull(13) ? null : new DateTimeOffset(reader.GetInt64(13), TimeSpan.Zero),
                    ClaimEpoch: reader.GetInt64(14));
            },
            ct).ConfigureAwait(false);
    }

    private static OutboxMessage ReadMessage(SqliteDataReader reader) => new(
        new EventId(reader.GetString(0)),
        reader.GetString(1),
        reader.GetString(2),
        (byte[])reader.GetValue(3),
        reader.IsDBNull(4) ? null : reader.GetString(4),
        new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
        reader.GetInt32(6));

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }
}
