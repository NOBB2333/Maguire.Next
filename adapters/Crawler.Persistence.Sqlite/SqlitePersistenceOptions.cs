using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Configuration options for the SQLite WAL authoritative L2 persistence adapter (TECHNICAL-SPEC.md §11.3, §13.4).
/// </summary>
public sealed class SqlitePersistenceOptions
{
    private static readonly HashSet<string> AllowedSynchronousModes = new(StringComparer.OrdinalIgnoreCase)
    {
        "FULL",
        "EXTRA",
        "NORMAL",
    };

    /// <summary>Gets or sets the SQLite connection string.</summary>
    public string ConnectionString { get; init; } = string.Empty;

    /// <summary>Gets or sets the SQLite busy timeout in milliseconds (default 5000).</summary>
    public int BusyTimeoutMs { get; init; } = 5000;

    /// <summary>Gets or sets the SQLite <c>PRAGMA synchronous</c> durability mode (default <c>"FULL"</c>).</summary>
    public string SynchronousMode { get; init; } = "FULL";

    /// <summary>Gets or sets the default task lease duration (default 60 seconds).</summary>
    public TimeSpan DefaultLeaseDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets or sets the Hi/Lo ID allocator block size when allocating task IDs internally (default 1024).</summary>
    public long IdAllocatorBlockSize { get; init; } = 1024;

    /// <summary>Gets or sets the durable ID allocator namespace (default <c>"tasks"</c>).</summary>
    public string IdNamespace { get; init; } = "tasks";

    /// <summary>
    /// Creates validated <see cref="SqlitePersistenceOptions"/> pointing at an on-disk SQLite database file path.
    /// </summary>
    public static SqlitePersistenceOptions FromDatabasePath(
        string databasePath,
        int busyTimeoutMs = 5000,
        string synchronousMode = "FULL")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        var fullPath = Path.GetFullPath(databasePath);
        var builder = new SqliteConnectionStringBuilder
        {
            DataSource = fullPath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Cache = SqliteCacheMode.Default,
            ForeignKeys = true,
            DefaultTimeout = Math.Max(1, (int)Math.Ceiling(busyTimeoutMs / 1000.0)),
        };

        return new SqlitePersistenceOptions
        {
            ConnectionString = builder.ToString(),
            BusyTimeoutMs = busyTimeoutMs,
            SynchronousMode = synchronousMode,
        };
    }

    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ConnectionString);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(BusyTimeoutMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(IdAllocatorBlockSize);
        ArgumentException.ThrowIfNullOrWhiteSpace(IdNamespace);

        if (DefaultLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(DefaultLeaseDuration),
                DefaultLeaseDuration,
                "DefaultLeaseDuration must be strictly positive.");
        }

        if (string.IsNullOrWhiteSpace(SynchronousMode) || !AllowedSynchronousModes.Contains(SynchronousMode))
        {
            throw new ArgumentException(
                $"Unsupported SQLite synchronous mode '{SynchronousMode}'. Allowed values: FULL, EXTRA, NORMAL.",
                nameof(SynchronousMode));
        }
    }
}
