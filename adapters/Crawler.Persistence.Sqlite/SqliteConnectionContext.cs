using System.Data;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Serialized single-writer WAL gate and connection opener enforcing SQLite durability PRAGMAs
/// and <c>BEGIN IMMEDIATE</c> write transactions on every connection (TECHNICAL-SPEC.md §11.3, §13.4).
/// </summary>
internal sealed class SqliteConnectionContext : IDisposable
{
    private readonly SqlitePersistenceOptions _options;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private int _disposed;

    public SqliteConnectionContext(SqlitePersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
    }

    public SqlitePersistenceOptions Options => _options;

    public async ValueTask<SqliteConnection> OpenConnectionAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        var connection = new SqliteConnection(_options.ConnectionString);
        try
        {
            await connection.OpenAsync(ct).ConfigureAwait(false);
            await ApplySessionPragmasAsync(connection, ct).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async ValueTask<T> ExecuteWriteAsync<T>(
        Func<SqliteConnection, SqliteTransaction, CancellationToken, ValueTask<T>> action,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using var connection = await OpenConnectionAsync(ct).ConfigureAwait(false);
            // Use BEGIN IMMEDIATE (deferred: false) so WAL writers never upgrade mid-transaction into SQLITE_BUSY_SNAPSHOT (WP02-F10).
            await using var transaction = connection.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            try
            {
                var result = await action(connection, transaction, ct).ConfigureAwait(false);
                await transaction.CommitAsync(ct).ConfigureAwait(false);
                return result;
            }
            catch
            {
                await SafeRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _writeGate.Release();
        }
    }

    public async ValueTask ExecuteWriteAsync(
        Func<SqliteConnection, SqliteTransaction, CancellationToken, ValueTask> action,
        CancellationToken ct = default)
    {
        await ExecuteWriteAsync<int>(
            async (conn, tx, token) =>
            {
                await action(conn, tx, token).ConfigureAwait(false);
                return 0;
            },
            ct).ConfigureAwait(false);
    }

    public async ValueTask<T> ExecuteReadSnapshotAsync<T>(
        Func<SqliteConnection, SqliteTransaction, CancellationToken, ValueTask<T>> action,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await using var connection = await OpenConnectionAsync(ct).ConfigureAwait(false);
        // Single deferred WAL read transaction guarantees a consistent point-in-time snapshot across queries (WP02-F15).
        await using var transaction = connection.BeginTransaction(IsolationLevel.ReadCommitted, deferred: true);
        try
        {
            var result = await action(connection, transaction, ct).ConfigureAwait(false);
            await transaction.CommitAsync(ct).ConfigureAwait(false);
            return result;
        }
        catch
        {
            await SafeRollbackAsync(transaction).ConfigureAwait(false);
            throw;
        }
    }

    public async ValueTask ExecuteExclusiveAsync(
        Func<SqliteConnection, CancellationToken, ValueTask> action,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using var connection = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await action(connection, ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    public void ClearConnectionPool()
    {
        using var conn = new SqliteConnection(_options.ConnectionString);
        SqliteConnection.ClearPool(conn);
    }

    private async ValueTask ApplySessionPragmasAsync(SqliteConnection connection, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText =
            $"PRAGMA foreign_keys = ON; " +
            $"PRAGMA busy_timeout = {_options.BusyTimeoutMs}; " +
            $"PRAGMA synchronous = {_options.SynchronousMode.ToUpperInvariant()};";
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask SafeRollbackAsync(SqliteTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never mask the original failure if the connection/transaction is already torn down (WP02-F18).
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        ClearConnectionPool();
        _writeGate.Dispose();
    }
}
