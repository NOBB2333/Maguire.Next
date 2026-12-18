using System.Globalization;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Npgsql;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="ITwoPhaseInboxStore"/> supporting both crash-safe epoch-fenced
/// two-phase processing leases (<c>status = 0 [Processing]</c> -> <c>status = 1 [Completed]</c>) and single-transaction
/// <see cref="ExecuteIdempotentTransactionAsync"/> atomic inbox+business execution (TECHNICAL-SPEC.md §11.3, R08, WP07-02, WP07-R2-01, WP07-R2-02).
/// </summary>
public sealed class PostgresInboxStore : ITwoPhaseInboxStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>Initializes a standalone <see cref="PostgresInboxStore"/> owning its connection pool.</summary>
    public PostgresInboxStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresInboxStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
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
    public async ValueTask<bool> TryRecordAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO events.inbox (event_id, consumer_id, processed_at, status, processing_lease_until, processing_epoch)
            VALUES (@eventId, @consumerId, clock_timestamp(), 1, NULL, 1)
            ON CONFLICT (event_id, consumer_id) DO NOTHING;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());

        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows == 1;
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
        var leaseMs = Math.Max(1.0, processingLease.TotalMilliseconds);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        for (var attempt = 0; attempt < 2; attempt++)
        {
            await using (var claimCmd = new NpgsqlCommand(
                """
                INSERT INTO events.inbox (event_id, consumer_id, processed_at, status, processing_lease_until, processing_epoch)
                VALUES (@eventId, @consumerId, clock_timestamp(), 0, clock_timestamp() + (@leaseMs * interval '1 millisecond'), 1)
                ON CONFLICT (event_id, consumer_id) DO UPDATE SET
                    processed_at = clock_timestamp(),
                    processing_lease_until = clock_timestamp() + (@leaseMs * interval '1 millisecond'),
                    processing_epoch = events.inbox.processing_epoch + 1
                WHERE events.inbox.status = 0
                  AND (events.inbox.processing_lease_until IS NULL OR events.inbox.processing_lease_until <= clock_timestamp())
                RETURNING processing_epoch;
                """,
                conn))
            {
                claimCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                claimCmd.Parameters.AddWithValue("@eventId", eventId.Value);
                claimCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);
                claimCmd.Parameters.AddWithValue("@leaseMs", leaseMs);

                var claimed = await claimCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (claimed is not null and not DBNull)
                {
                    var epoch = Convert.ToInt64(claimed, CultureInfo.InvariantCulture);
                    return new InboxClaimResult(InboxClaimOutcome.Acquired, epoch);
                }
            }

            await using var checkCmd = new NpgsqlCommand(
                "SELECT status, processing_epoch FROM events.inbox WHERE event_id = @eventId AND consumer_id = @consumerId;",
                conn);
            checkCmd.CommandTimeout = _options.CommandTimeoutSeconds;
            checkCmd.Parameters.AddWithValue("@eventId", eventId.Value);
            checkCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);

            await using var reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var status = reader.GetInt16(0);
                var existingEpoch = reader.GetInt64(1);
                return status == 1
                    ? new InboxClaimResult(InboxClaimOutcome.AlreadyCompleted, existingEpoch)
                    : new InboxClaimResult(InboxClaimOutcome.CurrentlyInProgress, existingEpoch);
            }
        }

        return new InboxClaimResult(InboxClaimOutcome.CurrentlyInProgress, 0);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            DELETE FROM events.inbox
            WHERE event_id = @eventId
              AND consumer_id = @consumerId
              AND status = 0
              AND processing_epoch = @expectedEpoch;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());
        cmd.Parameters.AddWithValue("@expectedEpoch", expectedProcessingEpoch);

        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    /// <inheritdoc />
    public async ValueTask CompleteProcessingAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO events.inbox (event_id, consumer_id, processed_at, status, processing_lease_until, processing_epoch)
            VALUES (@eventId, @consumerId, clock_timestamp(), 1, NULL, 1)
            ON CONFLICT (event_id, consumer_id) DO UPDATE SET
                status = 1,
                processing_lease_until = NULL,
                processed_at = clock_timestamp();
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> RemoveAsync(EventId eventId, string consumerId, CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM events.inbox WHERE event_id = @eventId AND consumer_id = @consumerId;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@eventId", eventId.Value);
        cmd.Parameters.AddWithValue("@consumerId", consumerId.Trim());

        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    /// <summary>
    /// Executes <c>INSERT INTO events.inbox (status = 1) ... ON CONFLICT DO NOTHING</c> (also safely upgrading expired
    /// incomplete rows while bumping <c>processing_epoch</c>) and <paramref name="businessAction"/> inside the exact same
    /// PostgreSQL ACID transaction so a failing handler rolls back the inbox entry automatically.
    /// Returns <see cref="InboxProcessResult.DuplicateSkipped"/> ONLY when the existing row is already completed (<c>status = 1</c>),
    /// and throws <see cref="InvalidOperationException"/> when an active unexpired <c>Processing</c> lease holds the event
    /// so callers NACK/requeue rather than silently ACKing an uncompleted event (TECHNICAL-SPEC.md §11.3, R08, WP07-R2-02).
    /// </summary>
    public async ValueTask<InboxProcessResult> ExecuteIdempotentTransactionAsync(
        EventId eventId,
        string consumerId,
        Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, ValueTask> businessAction,
        CancellationToken ct = default)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentNullException.ThrowIfNull(businessAction);

        var trimmedConsumer = consumerId.Trim();
        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            int claimedRows;
            await using (var cmd = new NpgsqlCommand(
                """
                INSERT INTO events.inbox (event_id, consumer_id, processed_at, status, processing_lease_until, processing_epoch)
                VALUES (@eventId, @consumerId, clock_timestamp(), 1, NULL, 1)
                ON CONFLICT (event_id, consumer_id) DO UPDATE SET
                    status = 1,
                    processing_lease_until = NULL,
                    processed_at = clock_timestamp(),
                    processing_epoch = events.inbox.processing_epoch + 1
                WHERE events.inbox.status = 0
                  AND (events.inbox.processing_lease_until IS NULL OR events.inbox.processing_lease_until <= clock_timestamp());
                """,
                conn,
                tx))
            {
                cmd.CommandTimeout = _options.CommandTimeoutSeconds;
                cmd.Parameters.AddWithValue("@eventId", eventId.Value);
                cmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);
                claimedRows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (claimedRows == 0)
            {
                short? existingStatus = null;
                await using (var checkCmd = new NpgsqlCommand(
                    "SELECT status FROM events.inbox WHERE event_id = @eventId AND consumer_id = @consumerId;",
                    conn,
                    tx))
                {
                    checkCmd.CommandTimeout = _options.CommandTimeoutSeconds;
                    checkCmd.Parameters.AddWithValue("@eventId", eventId.Value);
                    checkCmd.Parameters.AddWithValue("@consumerId", trimmedConsumer);
                    var scalar = await checkCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                    if (scalar is short s)
                    {
                        existingStatus = s;
                    }
                }

                if (existingStatus == 1)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return InboxProcessResult.DuplicateSkipped;
                }

                throw new InvalidOperationException(
                    $"Event '{eventId.Value}' is currently being processed under an active lease for consumer '{trimmedConsumer}'.");
            }

            await businessAction(conn, tx, ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return InboxProcessResult.ProcessedFirstTime;
        }
        catch
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Never mask original failure.
            }

            throw;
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
