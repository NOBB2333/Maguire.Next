using Crawler.Abstractions.Ports;
using Npgsql;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Durable PostgreSQL <see cref="IIdRangeAuthority"/> implementing exact §6.1.2 Hi/Lo block reservation:
/// <c>UPDATE runtime.id_allocator SET next_id = next_id + @block_size WHERE namespace = @namespace RETURNING next_id - @block_size, next_id;</c>.
/// </summary>
public sealed class PostgresIdRangeAuthority : IIdRangeAuthority, IAsyncDisposable, IDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly int _commandTimeoutSeconds;

    /// <summary>
    /// Initializes a standalone <see cref="PostgresIdRangeAuthority"/>.
    /// </summary>
    public PostgresIdRangeAuthority(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
        _commandTimeoutSeconds = options.CommandTimeoutSeconds;
    }

    internal PostgresIdRangeAuthority(NpgsqlDataSource sharedDataSource, int commandTimeoutSeconds)
    {
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
        _commandTimeoutSeconds = commandTimeoutSeconds;
    }

    /// <inheritdoc />
    public async ValueTask<IdRange> AllocateRangeAsync(string idNamespace, long blockSize, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idNamespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            var range = await AllocateRangeInTransactionAsync(conn, tx, idNamespace, blockSize, _commandTimeoutSeconds, ct)
                .ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return range;
        }
        catch
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Never mask original allocation exception on broken connection (WP02-F18).
            }

            throw;
        }
    }

    internal static async ValueTask<IdRange> AllocateRangeInTransactionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string idNamespace,
        long blockSize,
        int commandTimeoutSeconds,
        CancellationToken ct)
    {
        await using (var ensureCmd = new NpgsqlCommand(
            """
            INSERT INTO runtime.id_allocator (namespace, next_id, updated_at)
            VALUES (@namespace, 1, clock_timestamp())
            ON CONFLICT (namespace) DO NOTHING;
            """,
            conn,
            tx))
        {
            ensureCmd.CommandTimeout = commandTimeoutSeconds;
            ensureCmd.Parameters.AddWithValue("@namespace", idNamespace);
            await ensureCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using var updateCmd = new NpgsqlCommand(
            """
            UPDATE runtime.id_allocator
            SET next_id = next_id + @block_size,
                updated_at = clock_timestamp()
            WHERE namespace = @namespace
            RETURNING next_id - @block_size AS start_id, next_id AS end_exclusive;
            """,
            conn,
            tx);
        updateCmd.CommandTimeout = commandTimeoutSeconds;
        updateCmd.Parameters.AddWithValue("@namespace", idNamespace);
        updateCmd.Parameters.AddWithValue("@block_size", blockSize);

        await using var reader = await updateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException($"Failed to allocate PostgreSQL ID range for namespace '{idNamespace}'.");
        }

        return new IdRange(reader.GetInt64(0), reader.GetInt64(1));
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
    public ValueTask DisposeAsync() =>
        _ownsDataSource ? _dataSource.DisposeAsync() : ValueTask.CompletedTask;
}
