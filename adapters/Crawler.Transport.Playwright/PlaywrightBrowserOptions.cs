using System.Net;

namespace Crawler.Transport.Playwright;

/// <summary>
/// Configuration options for <see cref="PlaywrightBrowserTransport"/> enforcing bounded browser context concurrency,
/// isolated memory budgets, explicit browser executable probing, and per-request timeouts (TECHNICAL-SPEC.md §9.2, §13.3).
/// </summary>
public sealed class PlaywrightBrowserOptions
{
    /// <summary>Gets or sets the stable transport identifier (default <c>"playwright"</c>).</summary>
    public string TransportId { get; init; } = "playwright";

    /// <summary>Gets or sets the bounded maximum concurrent browser contexts allowed on this worker (default 2).</summary>
    public int MaxConcurrentContexts { get; init; } = 2;

    /// <summary>Gets or sets the memory byte credit reserved per active browser context (default 128 MiB).</summary>
    public long PerContextMemoryBudgetBytes { get; init; } = 128L * 1024 * 1024;

    /// <summary>Gets or sets the browser launch timeout (default 30s).</summary>
    public TimeSpan LaunchTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the default navigation timeout when not specified per request (default 15s).</summary>
    public TimeSpan DefaultNavigationTimeout { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>Gets or sets the hard cap on captured response body bytes (default 8 MiB).</summary>
    public long DefaultMaxResponseBytes { get; init; } = 8L * 1024 * 1024;

    /// <summary>Gets or sets whether Chromium launches headless (default <see langword="true"/>).</summary>
    public bool Headless { get; init; } = true;

    /// <summary>
    /// Gets or sets an optional explicit Chromium executable path.
    /// When omitted, Playwright's managed Chromium binary path is probed explicitly via <c>ProbeBrowserAvailabilityAsync</c>.
    /// </summary>
    public string? ExecutablePath { get; init; }

    /// <summary>Gets or sets optional Chromium launch arguments.</summary>
    public IReadOnlyList<string> LaunchArgs { get; init; } = ["--disable-gpu", "--no-first-run"];

    /// <summary>
    /// Gets or sets an optional custom DNS resolver used by the embedded loopback validating egress proxy
    /// (defaults to <see cref="Dns.GetHostAddressesAsync(string, CancellationToken)"/>).
    /// </summary>
    public Func<string, CancellationToken, ValueTask<IPAddress[]>>? DnsResolver { get; init; }

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(TransportId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxConcurrentContexts);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(PerContextMemoryBudgetBytes);
        if (LaunchTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(LaunchTimeout), "LaunchTimeout must be strictly positive.");
        }

        if (DefaultNavigationTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(DefaultNavigationTimeout), "DefaultNavigationTimeout must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DefaultMaxResponseBytes);
    }
}
