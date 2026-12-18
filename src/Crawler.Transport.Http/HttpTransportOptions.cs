using System.Net;

namespace Crawler.Transport.Http;

/// <summary>
/// Configuration for <see cref="StandardHttpTransport"/> and <see cref="HttpConnectionGroupManager"/>
/// enforcing bounded connection groups, buffering caps, decompression-bomb guards, and SSRF validation (Design 02, §9.1).
/// </summary>
public sealed class HttpTransportOptions
{
    /// <summary>Gets the maximum number of cached <see cref="HttpMessageInvoker"/> connection groups (default 256).</summary>
    public int MaxConnectionGroups { get; init; } = 256;

    /// <summary>Gets the maximum concurrent TCP connections per origin server per connection group (default 32).</summary>
    public int MaxConnectionsPerServer { get; init; } = 32;

    /// <summary>Gets the default maximum response payload size eligible for pooled in-memory buffering (default 1 MiB).</summary>
    public long MaxBufferedResponseBytes { get; init; } = 1 * 1024 * 1024;

    /// <summary>Gets the hard upper bound on decompressed bytes produced from a compressed HTTP response (default 64 MiB).</summary>
    public long MaxDecompressedBytes { get; init; } = 64 * 1024 * 1024;

    /// <summary>
    /// Gets the maximum allowed decompressed-to-compressed expansion ratio before aborting as a decompression bomb (default 20x).
    /// </summary>
    public double MaxDecompressionRatio { get; init; } = 20.0;

    /// <summary>
    /// Gets the minimum decompressed byte threshold before enforcing <see cref="MaxDecompressionRatio"/> so tiny legitimate JSON
    /// responses are not false-flagged (default 16 KiB).
    /// </summary>
    public long MinDecompressionRatioCheckBytes { get; init; } = 16 * 1024;

    /// <summary>Gets the maximum number of validated HTTP redirects followed automatically (default 5).</summary>
    public int MaxRedirects { get; init; } = 5;

    /// <summary>
    /// Gets a value indicating whether signed requests (<c>PreparedRequest.IsSigned == true</c>) may follow 3xx redirects automatically.
    /// Defaults to <see langword="false"/> per Design 02 §3 so business logic can re-sign explicitly.
    /// </summary>
    public bool AllowSignedRequestRedirects { get; init; }

    /// <summary>Gets the maximum lifetime of a pooled TCP connection before graceful rotation (default 2 minutes).</summary>
    public TimeSpan PooledConnectionLifetime { get; init; } = TimeSpan.FromMinutes(2);

    /// <summary>Gets the maximum idle time before pooled connections and unused connection groups are evicted (default 60 seconds).</summary>
    public TimeSpan PooledConnectionIdleTimeout { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets the TCP connect timeout enforced by <see cref="SocketsHttpHandler"/> (default 10 seconds).</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Gets a value indicating whether buffered pooled memory arrays should be zeroed on disposal.</summary>
    public bool ClearSensitiveBuffersOnDispose { get; init; }

    /// <summary>Gets the active <see cref="SsrfPolicy"/> enforced on initial requests, redirects, and DNS resolutions.</summary>
    public SsrfPolicy SsrfPolicy { get; init; } = SsrfPolicy.Default;

    /// <summary>
    /// Gets an optional explicit <see cref="IWebProxy"/> for egress routing (never logged).
    /// </summary>
    /// <remarks>
    /// Security boundary: when <see cref="Proxy"/> is configured, <see cref="SsrfValidator"/> still enforces scheme,
    /// host allow/deny lists, port allowlists, and literal IP checks prior to dispatch and on every redirect hop;
    /// however, because TCP connects to the configured proxy endpoint rather than directly to the target host,
    /// DNS resolution and egress IP filtering for proxied hostnames must also be enforced by the trusted egress proxy.
    /// </remarks>
    public IWebProxy? Proxy { get; init; }

    /// <summary>Gets an optional non-secret proxy pool identity string used to partition connection groups.</summary>
    public string ProxyIdentity { get; init; } = "direct";

    /// <summary>Validates all configured limits and invariants.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxConnectionGroups);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxConnectionsPerServer);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxBufferedResponseBytes);
        if (MaxBufferedResponseBytes > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxBufferedResponseBytes),
                MaxBufferedResponseBytes,
                "MaxBufferedResponseBytes cannot exceed Int32.MaxValue.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxDecompressedBytes);
        if (double.IsNaN(MaxDecompressionRatio) || double.IsInfinity(MaxDecompressionRatio) || MaxDecompressionRatio < 1.0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxDecompressionRatio),
                MaxDecompressionRatio,
                "MaxDecompressionRatio must be finite and at least 1.0.");
        }

        ArgumentOutOfRangeException.ThrowIfNegative(MinDecompressionRatioCheckBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxRedirects);

        if (PooledConnectionLifetime <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(PooledConnectionLifetime), "PooledConnectionLifetime must be positive.");
        }

        if (PooledConnectionIdleTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(PooledConnectionIdleTimeout), "PooledConnectionIdleTimeout must be positive.");
        }

        if (ConnectTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ConnectTimeout), "ConnectTimeout must be positive.");
        }

        ArgumentNullException.ThrowIfNull(SsrfPolicy);
        SsrfPolicy.Validate();

        if (string.IsNullOrWhiteSpace(ProxyIdentity))
        {
            throw new ArgumentException("ProxyIdentity cannot be null or whitespace.", nameof(ProxyIdentity));
        }
    }
}
