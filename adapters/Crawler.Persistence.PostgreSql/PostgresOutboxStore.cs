using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="IOutboxClaimStore"/> using atomic
/// <c>FOR UPDATE SKIP LOCKED</c> lease claiming, PostgreSQL <c>clock_timestamp()</c> authority,
/// bounded backoff retry scheduling, and dead-letter transitions (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class PostgresOutboxStore : IOutboxClaimStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>Initializes a standalone <see cref="PostgresOutboxStore"/> owning its connection pool.</summary>
    public PostgresOutboxStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresOutboxStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Applies advisory-lock guarded PostgreSQL schema migrations using this store's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask EnqueueAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            await using var batch = new NpgsqlBatch(conn, tx) { Timeout = _options.CommandTimeoutSeconds };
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

                var cmd = new NpgsqlBatchCommand(
                    """
                    INSERT INTO events.outbox (
                        event_id, run_id, tenant_id, task_id, topic, event_type, schema_version,
                        payload_utf8, partition_key, status, delivery_attempts, next_attempt_at, claimed_until, created_at
                    ) VALUES (
                        @eventId, NULL, NULL, NULL, @topic, @eventType, 1,
                        @payload, @partKey, 0, @attempts, clock_timestamp(), NULL, @createdAt
                    )
                    ON CONFLICT (event_id) DO NOTHING;
                    """);
                cmd.Parameters.AddWithValue("@eventId", msg.EventId.Value);
                cmd.Parameters.AddWithValue("@topic", msg.Topic.Trim());
                cmd.Parameters.AddWithValue("@eventType", msg.EventType.Trim());
                cmd.Parameters.AddWithValue("@payload", msg.PayloadUtf8.ToArray());
                cmd.Parameters.Add(new NpgsqlParameter("@partKey", NpgsqlDbType.Text)
                {
                    Value = string.IsNullOrWhiteSpace(msg.PartitionKey) ? DBNull.Value : msg.PartitionKey.Trim(),
                });
                cmd.Parameters.AddWithValue("@attempts", Math.Max(0, msg.DeliveryAttempts));
                cmd.Parameters.AddWithValue("@createdAt", msg.CreatedAtUtc.ToUniversalTime());
                batch.BatchCommands.Add(cmd);
            }

            await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int maxCount, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT event_id, topic, event_type, payload_utf8, partition_key, created_at, delivery_attempts
            FROM events.outbox
            WHERE status = 0
              AND next_attempt_at <= clock_timestamp()
              AND (claimed_until IS NULL OR claimed_until <= clock_timestamp())
            ORDER BY next_attempt_at ASC, created_at ASC, event_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@limit", maxCount);

        var rows = new List<OutboxMessage>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadMessage(reader));
        }

        return rows;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var leaseMs = Math.Max(1.0, claimLease.TotalMilliseconds);
            var sql = topic is null
                ? """
                  WITH claimed AS (
                      SELECT event_id
                      FROM events.outbox
                      WHERE status = 0
                        AND next_attempt_at <= clock_timestamp()
                        AND (claimed_until IS NULL OR claimed_until <= clock_timestamp())
                      ORDER BY next_attempt_at ASC, created_at ASC, event_id ASC
                      FOR UPDATE SKIP LOCKED
                      LIMIT @limit
                  )
                  UPDATE events.outbox o
                  SET claimed_until = clock_timestamp() + (@leaseMs * interval '1 millisecond'),
                      claim_epoch = o.claim_epoch + 1
                  FROM claimed
                  WHERE o.event_id = claimed.event_id
                  RETURNING o.event_id, o.topic, o.event_type, o.payload_utf8, o.partition_key, o.created_at, o.delivery_attempts, o.claim_epoch;
                  """
                : """
                  WITH claimed AS (
                      SELECT event_id
                      FROM events.outbox
                      WHERE status = 0
                        AND topic = @topic
                        AND next_attempt_at <= clock_timestamp()
                        AND (claimed_until IS NULL OR claimed_until <= clock_timestamp())
                      ORDER BY next_attempt_at ASC, created_at ASC, event_id ASC
                      FOR UPDATE SKIP LOCKED
                      LIMIT @limit
                  )
                  UPDATE events.outbox o
                  SET claimed_until = clock_timestamp() + (@leaseMs * interval '1 millisecond'),
                      claim_epoch = o.claim_epoch + 1
                  FROM claimed
                  WHERE o.event_id = claimed.event_id
                  RETURNING o.event_id, o.topic, o.event_type, o.payload_utf8, o.partition_key, o.created_at, o.delivery_attempts, o.claim_epoch;
                  """;

            await using var cmd = new NpgsqlCommand(sql, conn, tx);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("@limit", maxCount);
            cmd.Parameters.AddWithValue("@leaseMs", leaseMs);
            if (topic is not null)
            {
                cmd.Parameters.AddWithValue("@topic", topic);
            }

            var claimed = new List<ClaimedOutboxMessage>();
            await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
            {
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    claimed.Add(new ClaimedOutboxMessage(ReadMessage(reader), reader.GetInt64(7)));
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return claimed;
        }
        catch
        {
            await SafeRollbackAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask MarkDeliveredAsync(EventId eventId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE events.outbox
            SET status = 1,
                delivered_at = clock_timestamp(),
                claimed_until = NULL,
                last_error = NULL
            WHERE event_id = @eventId
              AND status <> 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE events.outbox
            SET status = 0,
                delivery_attempts = delivery_attempts + 1,
                next_attempt_at = @nextAttemptAt,
                claimed_until = NULL,
                last_error = @reason
            WHERE event_id = @eventId
              AND status = 0;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@nextAttemptAt", nextAttemptAtUtc.ToUniversalTime());
        cmd.Parameters.AddWithValue("@reason", sanitizedReason);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE events.outbox
            SET status = 0,
                delivery_attempts = delivery_attempts + 1,
                next_attempt_at = @nextAttemptAt,
                claimed_until = NULL,
                last_error = @reason
            WHERE event_id = @eventId
              AND status = 0
              AND claim_epoch = @expectedClaimEpoch;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@expectedClaimEpoch", expectedClaimEpoch);
        cmd.Parameters.AddWithValue("@nextAttemptAt", nextAttemptAtUtc.ToUniversalTime());
        cmd.Parameters.AddWithValue("@reason", sanitizedReason);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE events.outbox
            SET status = 2,
                delivery_attempts = delivery_attempts + 1,
                dead_lettered_at = clock_timestamp(),
                claimed_until = NULL,
                last_error = @reason
            WHERE event_id = @eventId
              AND status = 0;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@reason", sanitizedReason);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE events.outbox
            SET status = 2,
                delivery_attempts = delivery_attempts + 1,
                dead_lettered_at = clock_timestamp(),
                claimed_until = NULL,
                last_error = @reason
            WHERE event_id = @eventId
              AND status = 0
              AND claim_epoch = @expectedClaimEpoch;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@expectedClaimEpoch", expectedClaimEpoch);
        cmd.Parameters.AddWithValue("@reason", sanitizedReason);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }

    /// <inheritdoc />
    public async ValueTask<OutboxRecord?> GetOutboxRecordAsync(EventId eventId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT event_id, tenant_id, topic, event_type, payload_utf8, partition_key,
                   status, delivery_attempts, created_at, next_attempt_at, claimed_until,
                   last_error, delivered_at, dead_lettered_at, claim_epoch
            FROM events.outbox
            WHERE event_id = @eventId;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new OutboxRecord(
            EventId: new EventId(reader.GetString(0)),
            TenantId: reader.IsDBNull(1) || string.IsNullOrWhiteSpace(reader.GetString(1)) ? null : new TenantId(reader.GetString(1)),
            Topic: reader.GetString(2),
            EventType: reader.GetString(3),
            PayloadUtf8: reader.GetFieldValue<byte[]>(4),
            PartitionKey: reader.IsDBNull(5) ? null : reader.GetString(5),
            Status: (OutboxStatus)reader.GetInt16(6),
            DeliveryAttempts: reader.GetInt32(7),
            CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(8).ToUniversalTime(),
            NextAttemptAtUtc: reader.GetFieldValue<DateTimeOffset>(9).ToUniversalTime(),
            ClaimedUntilUtc: reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime(),
            LastError: reader.IsDBNull(11) ? null : reader.GetString(11),
            DeliveredAtUtc: reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12).ToUniversalTime(),
            DeadLetteredAtUtc: reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13).ToUniversalTime(),
            ClaimEpoch: reader.GetInt64(14));
    }

    private static OutboxMessage ReadMessage(NpgsqlDataReader reader) => new(
        new EventId(reader.GetString(0)),
        reader.GetString(1),
        reader.GetString(2),
        reader.GetFieldValue<byte[]>(3),
        reader.IsDBNull(4) ? null : reader.GetString(4),
        reader.GetFieldValue<DateTimeOffset>(5).ToUniversalTime(),
        reader.GetInt32(6));

    private static async ValueTask SafeRollbackAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask original exception on broken connection.
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsDataSource)
        {
            _dataSource.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }
}
