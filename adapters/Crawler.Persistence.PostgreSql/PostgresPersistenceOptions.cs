namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Configuration options for the PostgreSQL authoritative L2 persistence adapter using Npgsql SQL/Batch/Binary COPY
/// (TECHNICAL-SPEC.md §5.2, §6.3, §8.1, §11.3, §13.2).
/// </summary>
public sealed class PostgresPersistenceOptions
{
    /// <summary>Gets or sets the PostgreSQL connection string.</summary>
    public string ConnectionString { get; init; } = string.Empty;

    /// <summary>Gets or sets the default SQL command timeout in seconds (default 30).</summary>
    public int CommandTimeoutSeconds { get; init; } = 30;

    /// <summary>Gets or sets the default task lease duration (default 60 seconds).</summary>
    public TimeSpan DefaultLeaseDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets or sets the accepted-item batch threshold at or above which <see cref="PostgresFrontierStore.SubmitAsync"/>
    /// switches from <c>NpgsqlBatch</c> to binary <c>COPY ... FROM STDIN (FORMAT BINARY)</c> staging + set-based merge (default 100, §11.3).
    /// </summary>
    public int BulkCopyThreshold { get; init; } = 100;

    /// <summary>Gets or sets the default Hi/Lo ID allocator block size when allocating task IDs internally (default 16,384).</summary>
    public long IdAllocatorBlockSize { get; init; } = 16_384;

    /// <summary>Gets or sets the durable ID allocator namespace (default <c>"tasks"</c>).</summary>
    public string IdNamespace { get; init; } = "tasks";

    /// <summary>Gets or sets the PostgreSQL <c>pg_advisory_lock</c> key serializing concurrent startup schema migrations.</summary>
    public long MigrationAdvisoryLockKey { get; init; } = 7_007_002_001L;

    internal void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ConnectionString);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(CommandTimeoutSeconds);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(BulkCopyThreshold);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(IdAllocatorBlockSize);
        ArgumentException.ThrowIfNullOrWhiteSpace(IdNamespace);

        if (DefaultLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(DefaultLeaseDuration),
                DefaultLeaseDuration,
                "DefaultLeaseDuration must be strictly positive.");
        }
    }
}
