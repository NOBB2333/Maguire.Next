using Crawler.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Durable SQLite WAL <see cref="IIdRangeAuthority"/> atomically advancing <c>runtime_id_allocator</c>
/// with <c>RETURNING</c> inside a serialized WAL transaction (TECHNICAL-SPEC.md §6.1.2).
/// </summary>
public sealed class SqliteIdRangeAuthority : IIdRangeAuthority, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a standalone <see cref="SqliteIdRangeAuthority"/>.
    /// </summary>
    public SqliteIdRangeAuthority(SqlitePersistenceOptions options, TimeProvider? timeProvider = null)
        : this(new SqliteConnectionContext(options), ownsContext: true, timeProvider)
    {
    }

    internal SqliteIdRangeAuthority(
        SqliteConnectionContext context,
        bool ownsContext,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(context);
        _context = context;
        _ownsContext = ownsContext;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public ValueTask<IdRange> AllocateRangeAsync(string idNamespace, long blockSize, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idNamespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);

        return _context.ExecuteWriteAsync(
            (conn, tx, token) => AllocateRangeInTransactionAsync(conn, tx, idNamespace, blockSize, _timeProvider.GetUtcNow().UtcTicks, token),
            ct);
    }

    internal static async ValueTask<IdRange> AllocateRangeInTransactionAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string idNamespace,
        long blockSize,
        long nowTicks,
        CancellationToken ct)
    {
        await using (var ensureCmd = conn.CreateCommand())
        {
            ensureCmd.Transaction = tx;
            ensureCmd.CommandText =
                """
                INSERT INTO runtime_id_allocator (namespace, next_id, updated_at_utc)
                VALUES (@ns, 1, @now)
                ON CONFLICT(namespace) DO NOTHING;
                """;
            ensureCmd.Parameters.AddWithValue("@ns", idNamespace);
            ensureCmd.Parameters.AddWithValue("@now", nowTicks);
            await ensureCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using var updateCmd = conn.CreateCommand();
        updateCmd.Transaction = tx;
        updateCmd.CommandText =
            """
            UPDATE runtime_id_allocator
            SET next_id = next_id + @block,
                updated_at_utc = @now
            WHERE namespace = @ns
            RETURNING next_id - @block, next_id;
            """;
        updateCmd.Parameters.AddWithValue("@ns", idNamespace);
        updateCmd.Parameters.AddWithValue("@block", blockSize);
        updateCmd.Parameters.AddWithValue("@now", nowTicks);

        await using var reader = await updateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException($"Failed to allocate ID range for namespace '{idNamespace}'.");
        }

        var startId = reader.GetInt64(0);
        var endExclusive = reader.GetInt64(1);
        return new IdRange(startId, endExclusive);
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
