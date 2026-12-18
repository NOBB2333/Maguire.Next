using System.Text.Json.Serialization;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Immutable retry policy governing bounded backoff and non-idempotent safety (TECHNICAL-SPEC.md §5.1, §9.1).
/// </summary>
public sealed record RetryPolicy
{
    /// <summary>
    /// Initializes a validated <see cref="RetryPolicy"/> with explicit durations.
    /// </summary>
    [JsonConstructor]
    public RetryPolicy(
        int maxAttempts,
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        bool useJitter = true,
        bool respectRetryAfter = true,
        bool retryNonIdempotent = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAttempts);

        if (baseDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(baseDelay), "BaseDelay must be non-negative.");
        }

        if (maxDelay < baseDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(maxDelay), "MaxDelay must be greater than or equal to BaseDelay.");
        }

        MaxAttempts = maxAttempts;
        BaseDelay = baseDelay;
        MaxDelay = maxDelay;
        UseJitter = useJitter;
        RespectRetryAfter = respectRetryAfter;
        RetryNonIdempotent = retryNonIdempotent;
    }

    /// <summary>
    /// Initializes a validated <see cref="RetryPolicy"/> with optional default durations.
    /// </summary>
    public RetryPolicy(
        int maxAttempts = 3,
        TimeSpan? baseDelay = null,
        TimeSpan? maxDelay = null,
        bool useJitter = true,
        bool respectRetryAfter = true,
        bool retryNonIdempotent = false)
        : this(
            maxAttempts,
            baseDelay ?? TimeSpan.FromMilliseconds(500),
            maxDelay ?? TimeSpan.FromSeconds(30),
            useJitter,
            respectRetryAfter,
            retryNonIdempotent)
    {
    }

    /// <summary>Gets the default retry policy (3 attempts, 500ms..30s with jitter, respects Retry-After, never blind-retries non-idempotent requests).</summary>
    public static RetryPolicy Default { get; } = new();

    /// <summary>Gets a no-retry policy (1 attempt maximum).</summary>
    public static RetryPolicy None { get; } = new(maxAttempts: 1, baseDelay: TimeSpan.Zero, maxDelay: TimeSpan.Zero, useJitter: false);

    /// <summary>Gets the maximum total number of execution attempts (&gt;= 1).</summary>
    public int MaxAttempts { get; }

    /// <summary>Gets the base delay for exponential backoff.</summary>
    public TimeSpan BaseDelay { get; }

    /// <summary>Gets the upper bound for retry backoff delay.</summary>
    public TimeSpan MaxDelay { get; }

    /// <summary>Gets a value indicating whether full jitter is applied to backoff delays.</summary>
    public bool UseJitter { get; }

    /// <summary>Gets a value indicating whether HTTP <c>Retry-After</c> hints are honored.</summary>
    public bool RespectRetryAfter { get; }

    /// <summary>Gets a value indicating whether non-idempotent operations may be retried automatically (default <see langword="false"/>).</summary>
    public bool RetryNonIdempotent { get; }
}
