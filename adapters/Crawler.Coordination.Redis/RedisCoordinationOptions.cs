namespace Crawler.Coordination.Redis;

/// <summary>
/// Configuration options for the Redis/Garnet coordination adapter (<c>StackExchange.Redis</c>).
/// Enforces strict tenant-scoped key prefixing, bounded TTLs, and single-hash-slot quota tags
/// (TECHNICAL-SPEC.md §11.3, §12.3.4).
/// </summary>
public sealed class RedisCoordinationOptions
{
    /// <summary>Gets or sets the StackExchange.Redis configuration string (e.g., <c>"127.0.0.1:6379,abortConnect=false"</c>).</summary>
    public string Configuration { get; init; } = string.Empty;

    /// <summary>Gets or sets the root key namespace prefix (default <c>"crawler"</c>).</summary>
    public string KeyPrefix { get; init; } = "crawler";

    /// <summary>Gets or sets the tenant namespace segment enforcing <c>crawler:{tenant}:{key}</c> isolation (default <c>"default"</c>).</summary>
    public string TenantId { get; init; } = "default";

    /// <summary>Gets or sets the strict upper bound on cache entry TTLs so unbounded/infinite cache keys are rejected (default 7 days).</summary>
    public TimeSpan MaxAllowedTtl { get; init; } = TimeSpan.FromDays(7);

    /// <summary>Gets or sets the Redis logical database index (default <c>-1</c> for connection default).</summary>
    public int Database { get; init; } = -1;

    /// <summary>
    /// Gets or sets the Redis Cluster single-hash-slot tag for <see cref="RedisSingleSlotQuotaAuthority"/>
    /// (<c>{crawler:quota:&lt;QuotaHashTag&gt;}</c>) guaranteeing zero CROSSSLOT multi-key failures.
    /// </summary>
    public string QuotaHashTag { get; init; } = "default";

    /// <summary>
    /// Gets or sets a value indicating whether rebuildable cache operations in <see cref="RedisCacheCoordinator"/>
    /// degrade gracefully (returning cache miss) on transient Redis connection/timeout errors rather than failing
    /// authoritative task execution (default <see langword="true"/> per §11.3).
    /// </summary>
    public bool FailOpenOnCacheError { get; init; } = true;

    /// <summary>Validates Redis coordination options.</summary>
    public void Validate(bool requireConfiguration = true)
    {
        if (requireConfiguration && string.IsNullOrWhiteSpace(Configuration))
        {
            throw new ArgumentException("Redis Configuration connection string must be specified.", nameof(Configuration));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(KeyPrefix);
        ArgumentException.ThrowIfNullOrWhiteSpace(TenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(QuotaHashTag);

        if (QuotaHashTag.Contains('{', StringComparison.Ordinal) || QuotaHashTag.Contains('}', StringComparison.Ordinal))
        {
            throw new ArgumentException("QuotaHashTag must not contain '{' or '}' braces.", nameof(QuotaHashTag));
        }

        if (MaxAllowedTtl <= TimeSpan.Zero || MaxAllowedTtl == TimeSpan.MaxValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxAllowedTtl),
                "MaxAllowedTtl must be strictly positive and finite.");
        }
    }
}
