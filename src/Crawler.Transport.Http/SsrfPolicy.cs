using System.Collections.ObjectModel;

namespace Crawler.Transport.Http;

/// <summary>
/// Declarative SSRF and egress target policy enforced before URI dispatch, on every redirect hop,
/// and on every DNS-resolved IP address prior to socket connection (TECHNICAL-SPEC.md §9.1, §13.3, R12).
/// </summary>
public sealed class SsrfPolicy
{
    private static readonly ReadOnlySet<string> DefaultSchemes =
        new(new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "http", "https" });

    private static readonly ReadOnlySet<int> DefaultPorts =
        new(new HashSet<int> { 80, 443 });

    private static readonly ReadOnlySet<string> EmptyHostSet =
        new(new HashSet<string>(StringComparer.OrdinalIgnoreCase));

    private static readonly ReadOnlySet<int> EmptyPortSet =
        new(new HashSet<int>());

    /// <summary>Gets the strict production default policy (HTTP/HTTPS, ports 80/443, all private/loopback/metadata blocked).</summary>
    public static SsrfPolicy Default { get; } = new();

    /// <summary>Gets the set of permitted URI schemes (defaults to <c>http</c> and <c>https</c>).</summary>
    public IReadOnlySet<string> AllowedSchemes { get; init; } = DefaultSchemes;

    /// <summary>Gets the set of permitted TCP ports for non-loopback targets (defaults to 80 and 443).</summary>
    public IReadOnlySet<int> AllowedPorts { get; init; } = DefaultPorts;

    /// <summary>
    /// Gets an optional host/domain allowlist. When non-empty, only exact host matches or <c>.suffix</c> subdomain matches are permitted.
    /// </summary>
    public IReadOnlySet<string> AllowedHosts { get; init; } = EmptyHostSet;

    /// <summary>
    /// Gets an optional host/domain denylist checked before any allowlist (supports exact host or <c>.suffix</c>).
    /// </summary>
    public IReadOnlySet<string> DeniedHosts { get; init; } = EmptyHostSet;

    /// <summary>
    /// Gets a value indicating whether loopback addresses (<c>127.0.0.0/8</c>, <c>::1</c>, <c>localhost</c>) are permitted.
    /// Must remain <see langword="false"/> in production; set <see langword="true"/> ONLY for authorized local test/mock servers.
    /// </summary>
    public bool AllowLoopback { get; init; }

    /// <summary>
    /// Gets the explicit allowlist of loopback ports permitted when <see cref="AllowLoopback"/> is <see langword="true"/>.
    /// When empty, loopback falls back to <see cref="AllowedPorts"/>.
    /// </summary>
    public IReadOnlySet<int> AllowedLoopbackPorts { get; init; } = EmptyPortSet;

    /// <summary>Gets a value indicating whether RFC1918 / RFC6598 / IPv6 ULA private networks are permitted (defaults to <see langword="false"/>).</summary>
    public bool AllowPrivateNetworks { get; init; }

    /// <summary>Gets a value indicating whether link-local / cloud metadata ranges (<c>169.254.0.0/16</c>, <c>fe80::/10</c>) are permitted (defaults to <see langword="false"/>).</summary>
    public bool AllowLinkLocal { get; init; }

    /// <summary>Gets a value indicating whether userinfo credentials in URLs (<c>user:pass@host</c>) are permitted (defaults to <see langword="false"/>).</summary>
    public bool AllowUserInfo { get; init; }

    /// <summary>Gets a value indicating whether known cloud metadata hostnames are always denied (defaults to <see langword="true"/>).</summary>
    public bool BlockCloudMetadataHosts { get; init; } = true;

    /// <summary>Creates a strict policy authorizing only explicit loopback port(s) for local synthetic workload servers.</summary>
    public static SsrfPolicy ForLocalTestServer(params int[] allowedLoopbackPorts)
    {
        ArgumentNullException.ThrowIfNull(allowedLoopbackPorts);
        if (allowedLoopbackPorts.Length == 0)
        {
            throw new ArgumentException("At least one explicit loopback port must be specified.", nameof(allowedLoopbackPorts));
        }

        var ports = new HashSet<int>();
        for (var i = 0; i < allowedLoopbackPorts.Length; i++)
        {
            var port = allowedLoopbackPorts[i];
            if (port is <= 0 or > 65535)
            {
                throw new ArgumentOutOfRangeException(nameof(allowedLoopbackPorts), port, "Port must be between 1 and 65535.");
            }

            ports.Add(port);
        }

        return new SsrfPolicy
        {
            AllowLoopback = true,
            AllowedLoopbackPorts = new ReadOnlySet<int>(ports),
        };
    }

    /// <summary>Validates that this policy configuration contains valid schemes and port numbers.</summary>
    public void Validate()
    {
        if (AllowedSchemes is null || AllowedSchemes.Count == 0)
        {
            throw new ArgumentException("SsrfPolicy.AllowedSchemes must contain at least one scheme.");
        }

        if (AllowedPorts is null || AllowedPorts.Count == 0)
        {
            throw new ArgumentException("SsrfPolicy.AllowedPorts must contain at least one port.");
        }

        foreach (var port in AllowedPorts)
        {
            if (port is <= 0 or > 65535)
            {
                throw new ArgumentOutOfRangeException(nameof(AllowedPorts), port, "Allowed port must be between 1 and 65535.");
            }
        }

        if (AllowedLoopbackPorts is not null)
        {
            foreach (var port in AllowedLoopbackPorts)
            {
                if (port is <= 0 or > 65535)
                {
                    throw new ArgumentOutOfRangeException(nameof(AllowedLoopbackPorts), port, "Allowed loopback port must be between 1 and 65535.");
                }
            }
        }
    }
}
