using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative SQLite WAL implementation of <see cref="ITwoPhaseInboxStore"/> supporting both crash-safe epoch-fenced
/// two-phase processing leases (<c>status = 0 [Processing]</c> -> <c>status = 1 [Completed]</c>) and single-transaction
/// <see cref="ExecuteIdempotentTransactionAsync"/> atomic inbox+business execution (TECHNICAL-SPEC.md §11.3, R08, WP07-02, WP07-R2-01, WP07-R2-02).
/// </summary>
public sealed class SqliteInboxStore : ITwoPhaseInboxStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a standalone <see cref="SqliteInboxStore"/> owning its SQLite WAL connection gate.</summary>
    public SqliteInboxStore(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal SqliteInboxStore(SqliteConnectionContext context, bool ownsContext, TimeProvider timeProvider)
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
    public async ValueTask<bool> TryRecordAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT OR IGNORE INTO events_inbox (event_id, consumer_id, processed_at_utc, status, processing_lease_until_utc, processing_epoch)
                    VALUES (@eventId, @consumerId, @now, 1, NULL, 1);
                    """;
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());
                cmd.Parameters.AddWithValue("@now", nowTicks);
                var rows = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return rows == 1;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<InboxClaimResult> TryBeginProcessingAsync(
        EventId eventId,
        string consumerId,
        TimeSpan processingLease,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        if (processingLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(processingLease), "ProcessingLease must be strictly positive.");
        }

        var trimmedConsumer = consumerId.Trim();
        var now = _timeProvider.GetUtcNow();
        var nowTicks = now.UtcTicks;
        var leaseUntilTicks = (now + processingLease).UtcTicks;

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                long nextEpoch = 1L;
                await using (var selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText =
                        "SELECT status, processing_lease_until_utc, processing_epoch FROM events_inbox WHERE event_id = @eventId AND consumer_id = @consumerId;";
                    selectCmd.Parameters.AddWithValue("@eventId", eventId.Value);
                    selectCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);

                    await using var reader = await selectCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        var status = reader.GetInt32(0);
                        var existingLease = reader.IsDBNull(1) ? (long?)null : reader.GetInt64(1);
                        var existingEpoch = reader.GetInt64(2);
                        if (status == 1)
                        {
                            return new InboxClaimResult(InboxClaimOutcome.AlreadyCompleted, existingEpoch);
                        }

                        if (existingLease.HasValue && existingLease.Value > nowTicks)
                        {
                            return new InboxClaimResult(InboxClaimOutcome.CurrentlyInProgress, existingEpoch);
                        }

                        nextEpoch = existingEpoch + 1L;
                    }
                }

                await using var upsertCmd = conn.CreateCommand();
                upsertCmd.Transaction = tx;
                upsertCmd.CommandText =
                    """
                    INSERT INTO events_inbox (event_id, consumer_id, processed_at_utc, status, processing_lease_until_utc, processing_epoch)
                    VALUES (@eventId, @consumerId, @now, 0, @leaseUntil, @nextEpoch)
                    ON CONFLICT(event_id, consumer_id) DO UPDATE SET
                        processed_at_utc = @now,
                        status = 0,
                        processing_lease_until_utc = @leaseUntil,
                        processing_epoch = @nextEpoch;
                    """;
                upsertCmd.Parameters.AddWithValue("@eventId", eventId.Value);
                upsertCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);
                upsertCmd.Parameters.AddWithValue("@now", nowTicks);
                upsertCmd.Parameters.AddWithValue("@leaseUntil", leaseUntilTicks);
                upsertCmd.Parameters.AddWithValue("@nextEpoch", nextEpoch);
                await upsertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return new InboxClaimResult(InboxClaimOutcome.Acquired, nextEpoch);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryAbortProcessingAsync(
        EventId eventId,
        string consumerId,
        long expectedProcessingEpoch,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    DELETE FROM events_inbox
                    WHERE event_id = @eventId
                      AND consumer_id = @consumerId
                      AND status = 0
                      AND processing_epoch = @expectedEpoch;
                    """;
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());
                cmd.Parameters.AddWithValue("@expectedEpoch", expectedProcessingEpoch);
                var rows = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return rows > 0;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask CompleteProcessingAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO events_inbox (event_id, consumer_id, processed_at_utc, status, processing_lease_until_utc, processing_epoch)
                    VALUES (@eventId, @consumerId, @now, 1, NULL, 1)
                    ON CONFLICT(event_id, consumer_id) DO UPDATE SET
                        status = 1,
                        processing_lease_until_utc = NULL,
                        processed_at_utc = @now;
                    """;
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());
                cmd.Parameters.AddWithValue("@now", nowTicks);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> RemoveAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM events_inbox WHERE event_id = @eventId AND consumer_id = @consumerId;";
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());
                var rows = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return rows > 0;
            },
            ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes atomic inbox completion and <paramref name="businessAction"/> inside the exact same
    /// SQLite WAL <c>BEGIN IMMEDIATE</c> transaction so any handler exception rolls back the inbox row cleanly.
    /// Returns <see cref="InboxProcessResult.DuplicateSkipped"/> ONLY when the existing row is already completed (<c>status = 1</c>),
    /// and throws <see cref="InvalidOperationException"/> when an active unexpired <c>Processing</c> lease holds the event
    /// so callers NACK/requeue rather than silently ACKing an uncompleted event (R08, WP07-R2-02).
    /// </summary>
    public async ValueTask<InboxProcessResult> ExecuteIdempotentTransactionAsync(
        EventId eventId,
        string consumerId,
        Func<SqliteConnection, SqliteTransaction, CancellationToken, ValueTask> businessAction,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentNullException.ThrowIfNull(businessAction);

        var trimmedConsumer = consumerId.Trim();
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                long nextEpoch = 1L;
                await using (var checkCmd = conn.CreateCommand())
                {
                    checkCmd.Transaction = tx;
                    checkCmd.CommandText =
                        "SELECT status, processing_lease_until_utc, processing_epoch FROM events_inbox WHERE event_id = @eventId AND consumer_id = @consumerId;";
                    checkCmd.Parameters.AddWithValue("@eventId", eventId.Value);
                    checkCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);

                    await using var reader = await checkCmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        var status = reader.GetInt32(0);
                        var lease = reader.IsDBNull(1) ? (long?)null : reader.GetInt64(1);
                        var existingEpoch = reader.GetInt64(2);
                        if (status == 1)
                        {
                            return InboxProcessResult.DuplicateSkipped;
                        }

                        if (lease.HasValue && lease.Value > nowTicks)
                        {
                            throw new InvalidOperationException(
                                $"Event '{eventId.Value}' is currently being processed under an active lease for consumer '{trimmedConsumer}'.");
                        }

                        nextEpoch = existingEpoch + 1L;
                    }
                }

                await using (var upsertCmd = conn.CreateCommand())
                {
                    upsertCmd.Transaction = tx;
                    upsertCmd.CommandText =
                        """
                        INSERT INTO events_inbox (event_id, consumer_id, processed_at_utc, status, processing_lease_until_utc, processing_epoch)
                        VALUES (@eventId, @consumerId, @now, 1, NULL, @nextEpoch)
                        ON CONFLICT(event_id, consumer_id) DO UPDATE SET
                            status = 1,
                            processing_lease_until_utc = NULL,
                            processed_at_utc = @now,
                            processing_epoch = @nextEpoch;
                        """;
                    upsertCmd.Parameters.AddWithValue("@eventId", eventId.Value);
                    upsertCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);
                    upsertCmd.Parameters.AddWithValue("@now", nowTicks);
                    upsertCmd.Parameters.AddWithValue("@nextEpoch", nextEpoch);
                    await upsertCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await businessAction(conn, tx, token).ConfigureAwait(false);
                return InboxProcessResult.ProcessedFirstTime;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }
}
