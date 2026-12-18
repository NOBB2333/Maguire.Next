using System.Net;

namespace Crawler.Transport.Downloader;

/// <summary>
/// Configuration options for <see cref="BezzadDownloaderTransportAdapter"/> constraining chunk parallelism,
/// memory buffering, timeouts, and redirects under <c>IResourceGovernor</c> (TECHNICAL-SPEC.md §9.2).
/// </summary>
public sealed class DownloaderAdapterOptions
{
    /// <summary>Gets or sets the adapter identifier (default <c>"downloader"</c>).</summary>
    public string AdapterId { get; init; } = "downloader";

    /// <summary>Gets or sets the default chunk count when not specified on the request (default 2).</summary>
    public int DefaultChunks { get; init; } = 2;

    /// <summary>Gets or sets the hard upper ceiling on concurrent chunks per download (default 4; prevents hidden nested concurrency).</summary>
    public int MaxChunks { get; init; } = 4;

    /// <summary>Gets or sets the per-read socket buffer block size in bytes (default 16 KiB).</summary>
    public int BufferBlockSizeBytes { get; init; } = 16 * 1024;

    /// <summary>Gets or sets the maximum memory buffer cap in bytes configured on Downloader (default 4 MiB).</summary>
    public long MaxMemoryBufferBytes { get; init; } = 4L * 1024 * 1024;

    /// <summary>Gets or sets the optional bandwidth cap in bytes/sec (0 = uncapped by Downloader).</summary>
    public long MaximumBytesPerSecond { get; init; }

    /// <summary>Gets or sets the minimum remote file size in bytes before Downloader splits into multiple chunks (default 32 KiB).</summary>
    public long MinimumSizeOfChunking { get; init; } = 32 * 1024;

    /// <summary>Gets or sets the minimum byte length per individual chunk (default 8 KiB).</summary>
    public long MinimumChunkSize { get; init; } = 8 * 1024;

    /// <summary>Gets or sets the per-chunk read block timeout (default 15s).</summary>
    public TimeSpan BlockTimeout { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>Gets or sets the maximum retry attempts per failed chunk (default 1).</summary>
    public int MaxRetries { get; init; } = 1;

    /// <summary>Gets or sets the maximum validated HTTP redirect hops (default 5).</summary>
    public int MaxRedirects { get; init; } = 5;

    /// <summary>
    /// Gets or sets an optional custom DNS resolver used inside the SSRF-validating <c>SocketsHttpHandler.ConnectCallback</c>
    /// (defaults to <see cref="Dns.GetHostAddressesAsync(string, CancellationToken)"/>).
    /// </summary>
    public Func<string, CancellationToken, ValueTask<IPAddress[]>>? DnsResolver { get; init; }

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(AdapterId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxChunks);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DefaultChunks);
        if (DefaultChunks > MaxChunks)
        {
            throw new ArgumentOutOfRangeException(nameof(DefaultChunks), "DefaultChunks cannot exceed MaxChunks.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(BufferBlockSizeBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxMemoryBufferBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(MaximumBytesPerSecond);
        ArgumentOutOfRangeException.ThrowIfNegative(MinimumSizeOfChunking);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MinimumChunkSize);
        if (BlockTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(BlockTimeout), "BlockTimeout must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegative(MaxRetries);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxRedirects);
    }
}
