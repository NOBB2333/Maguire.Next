namespace Crawler.Assets;

/// <summary>
/// Configuration options for <see cref="AssetDownloadEngine"/> governing small-file fast path thresholds,
/// flush/checkpoint cadence, multipart upload sizing, disk-full/staging-quota backpressure (R12), and limits (§9.2, §12.5).
/// </summary>
public sealed class AssetDownloadEngineOptions
{
    /// <summary>Gets or sets the local directory used for resumable disk-staged partial downloads.</summary>
    public string StagingDirectory { get; init; } = Path.Combine(Path.GetTempPath(), "crawler-v7-asset-staging");

    /// <summary>Gets or sets the threshold in bytes below which known-size files take the zero-HEAD single-stream fast path (default 4 MiB).</summary>
    public long SmallFileThresholdBytes { get; init; } = 4L * 1024 * 1024;

    /// <summary>Gets or sets the pooled streaming read/write chunk size in bytes (default 64 KiB).</summary>
    public int ChunkBufferBytes { get; init; } = 64 * 1024;

    /// <summary>Gets or sets how many written bytes accumulate before calling <c>FlushToDisk</c> and advancing durable checkpoints (default 256 KiB).</summary>
    public long CheckpointFlushIntervalBytes { get; init; } = 256 * 1024;

    /// <summary>Gets or sets the threshold above which staged files upload to <c>IObjectStore</c> via multipart upload (default 16 MiB).</summary>
    public long MultipartUploadThresholdBytes { get; init; } = 16L * 1024 * 1024;

    /// <summary>Gets or sets the byte length of each multipart upload part (default 5 MiB).</summary>
    public long MultipartPartSizeBytes { get; init; } = 5L * 1024 * 1024;

    /// <summary>Gets or sets the hard staging directory byte quota enforcing R12 disk backpressure (default 1 GiB).</summary>
    public long MaxStagingBytes { get; init; } = 1024L * 1024 * 1024;

    /// <summary>Gets or sets the minimum free disk space required before writing staging chunks (default 32 MiB; R12).</summary>
    public long MinFreeDiskBytes { get; init; } = 32L * 1024 * 1024;

    /// <summary>Gets or sets the default hard maximum single-asset byte cap when not overridden per request (default 2 GiB).</summary>
    public long DefaultMaxAssetBytes { get; init; } = 2L * 1024 * 1024 * 1024;

    /// <summary>Gets or sets the maximum number of validated HTTP redirect hops followed per asset download (default 5).</summary>
    public int MaxRedirects { get; init; } = 5;

    /// <summary>Gets or sets an optional default object retention period applied to published CAS objects.</summary>
    public TimeSpan? DefaultRetentionPeriod { get; init; }

    /// <summary>Gets or sets the clock provider.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Gets or sets an optional override returning available free disk bytes for deterministic R12 disk-full backpressure testing.
    /// </summary>
    public Func<long>? FreeDiskSpaceProvider { get; init; }

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(StagingDirectory);
        ArgumentOutOfRangeException.ThrowIfNegative(SmallFileThresholdBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ChunkBufferBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(CheckpointFlushIntervalBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MultipartUploadThresholdBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MultipartPartSizeBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxStagingBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(MinFreeDiskBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DefaultMaxAssetBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxRedirects);
        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}
