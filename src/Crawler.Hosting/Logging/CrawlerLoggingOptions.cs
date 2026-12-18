using Serilog.Events;

namespace Crawler.Hosting.Logging;

/// <summary>
/// Validated bounded logging configuration for Crawler V7 Host composition (Design 11 §1, §4).
/// Enforces Serilog as the sole official production logging provider and strictly bounds event size,
/// queue item capacity, total buffered UTF-8 bytes, and shutdown flush timeout.
/// </summary>
public sealed class CrawlerLoggingOptions
{
    /// <summary>Gets the configured production logging provider name (must be <c>"Serilog"</c> per Design 11 §1).</summary>
    public string Provider { get; init; } = "Serilog";

    /// <summary>Gets the hard maximum queued log record count before non-blocking drop (default 8192).</summary>
    public int QueueCapacity { get; init; } = 8192;

    /// <summary>Gets the hard maximum UTF-8 byte size for any single sanitized log event (default 8192 bytes).</summary>
    public int MaxEventBytes { get; init; } = 8192;

    /// <summary>Gets the hard maximum total UTF-8 buffered bytes across all queued log records (default 64 MiB).</summary>
    public long MaxBufferedBytes { get; init; } = 67_108_864L;

    /// <summary>Gets the bounded graceful flush wait timeout in milliseconds during Host shutdown (default 3000 ms).</summary>
    public int FlushTimeoutMs { get; init; } = 3000;

    /// <summary>Gets a value indicating whether the standard Console sink is attached behind the bounded bridge (default <see langword="true"/>).</summary>
    public bool EnableConsole { get; init; } = true;

    /// <summary>Gets an optional rolling/file path sink attached behind the bounded bridge.</summary>
    public string? FilePath { get; init; }

    /// <summary>Gets the minimum Serilog event level accepted into the bounded bridge (default <see cref="LogEventLevel.Information"/>).</summary>
    public LogEventLevel MinimumLevel { get; init; } = LogEventLevel.Information;

    /// <summary>Gets the minimum interval in milliseconds between rate-limited drop summary warnings (default 10000 ms).</summary>
    public int DropWarningIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// Validates all logging constraints on startup, rejecting invalid/unbounded capacities or non-Serilog providers.
    /// </summary>
    public void Validate()
    {
        if (!string.Equals(Provider?.Trim(), "Serilog", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException(
                $"Unsupported production logging provider '{Provider}'. Serilog is the sole official provider in Crawler V7 (Design 11 §1).",
                nameof(Provider));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(QueueCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxEventBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxBufferedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(FlushTimeoutMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DropWarningIntervalMs);

        if (MaxEventBytes > MaxBufferedBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxEventBytes),
                MaxEventBytes,
                $"MaxEventBytes ({MaxEventBytes}) cannot exceed MaxBufferedBytes ({MaxBufferedBytes}).");
        }
    }
}
