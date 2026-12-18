using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;

namespace Crawler.Transport.Http;

/// <summary>
/// Enforces <see cref="SsrfPolicy"/> rules against target URIs, hostnames, redirect hops, and DNS-resolved IP addresses
/// before any socket connection is established (TECHNICAL-SPEC.md §9.1, §13.3, R12).
/// </summary>
public sealed class SsrfValidator : IUriSafetyChecker
{
    private static readonly string[] DefaultCloudMetadataHosts =
    [
        "metadata.google.internal",
        "metadata.goog",
        "metadata",
        "instance-data",
        "instance-data.ec2.internal",
    ];

    private readonly SsrfPolicy _policy;

    /// <summary>Initializes a validator enforcing <paramref name="policy"/>.</summary>
    public SsrfValidator(SsrfPolicy? policy = null)
    {
        _policy = policy ?? SsrfPolicy.Default;
        _policy.Validate();
    }

    /// <summary>Gets the active <see cref="SsrfPolicy"/>.</summary>
    public SsrfPolicy Policy => _policy;

    /// <summary>
    /// Validates a target <see cref="Uri"/> (scheme, userinfo, protocol-relative guard, host allow/deny lists, port, and IP literals).
    /// Throws <see cref="HttpTransportException"/> with <see cref="ErrorCategory.SsrfBlocked"/> on any violation.
    /// </summary>
    public void ValidateUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);

        var original = uri.OriginalString.TrimStart();
        if (original.StartsWith("//", StringComparison.Ordinal) ||
            original.StartsWith(@"\\", StringComparison.Ordinal) ||
            original.StartsWith(@"/\", StringComparison.Ordinal) ||
            original.StartsWith(@"\/", StringComparison.Ordinal))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Protocol-relative URI is blocked by SSRF policy.");
        }

        if (!uri.IsAbsoluteUri)
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Non-absolute URI is blocked by SSRF policy.");
        }

        if (!_policy.AllowedSchemes.Contains(uri.Scheme))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                $"URI scheme '{uri.Scheme}' is not permitted by SSRF policy.",
                requestUri: uri);
        }

        if (!string.IsNullOrEmpty(uri.UserInfo) && !_policy.AllowUserInfo)
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Embedded URL userinfo credentials are blocked by SSRF policy.",
                requestUri: uri);
        }

        var host = NormalizeHost(uri.IdnHost);
        if (string.IsNullOrEmpty(host))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "URI host is missing or empty.",
                requestUri: uri);
        }

        var port = uri.Port;
        if (port is <= 0 or > 65535)
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                string.Create(CultureInfo.InvariantCulture, $"URI port {port} is invalid."),
                requestUri: uri);
        }

        ValidateHostRules(host, uri);

        if (IPAddress.TryParse(host, out var literalAddress))
        {
            ValidateAddress(literalAddress, port, uri);
            return;
        }

        if (IsLocalhostName(host))
        {
            if (!_policy.AllowLoopback)
            {
                throw new HttpTransportException(
                    ErrorCategory.SsrfBlocked,
                    $"Loopback host '{host}' is blocked by SSRF policy.",
                    requestUri: uri);
            }

            ValidateLoopbackPort(port, uri);
            return;
        }

        if (!_policy.AllowedPorts.Contains(port))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                string.Create(CultureInfo.InvariantCulture, $"Target port {port} is not permitted by SSRF policy."),
                requestUri: uri);
        }
    }

    /// <summary>
    /// Validates a DNS hostname and port prior to resolution in <see cref="SocketsHttpHandler.ConnectCallback"/>.
    /// </summary>
    public void ValidateHostName(string host, int port)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        var normalized = NormalizeHost(host);
        ValidateHostRules(normalized, requestUri: null);

        if (IsLocalhostName(normalized))
        {
            if (!_policy.AllowLoopback)
            {
                throw new HttpTransportException(
                    ErrorCategory.SsrfBlocked,
                    $"Loopback host '{normalized}' is blocked by SSRF policy.");
            }

            ValidateLoopbackPort(port, requestUri: null);
        }
    }

    /// <inheritdoc />
    void IUriSafetyChecker.ValidateAddress(IPAddress address, int port) =>
        ValidateAddress(address, port, requestUri: null);

    /// <summary>
    /// Validates a concrete <see cref="IPAddress"/> (including IPv4-mapped/translated IPv6, NAT64, 6to4, Teredo,
    /// loopback, RFC1918, link-local/metadata, documentation, benchmark, unspecified, multicast, and reserved ranges)
    /// and port BEFORE establishing a TCP socket connection.
    /// </summary>
    public void ValidateAddress(IPAddress address, int port, Uri? requestUri = null)
    {
        ArgumentNullException.ThrowIfNull(address);

        if (address.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (address.IsIPv4MappedToIPv6)
            {
                ValidateIPv4Address(address.MapToIPv4(), port, requestUri);
                return;
            }

            ValidateIPv6Address(address, port, requestUri);
            return;
        }

        if (address.AddressFamily == AddressFamily.InterNetwork)
        {
            ValidateIPv4Address(address, port, requestUri);
            return;
        }

        throw new HttpTransportException(
            ErrorCategory.SsrfBlocked,
            $"Unsupported IP address family '{address.AddressFamily}' blocked by SSRF policy.",
            requestUri: requestUri);
    }

    private void ValidateIPv4Address(IPAddress ipv4, int port, Uri? requestUri)
    {
        Span<byte> b = stackalloc byte[4];
        if (!ipv4.TryWriteBytes(b, out var written) || written != 4)
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Malformed IPv4 address blocked by SSRF policy.",
                requestUri: requestUri);
        }

        // 0.0.0.0/8 (unspecified / "this" network)
        if (b[0] == 0)
        {
            throw BlockedIp("Unspecified IPv4 range (0.0.0.0/8)", requestUri);
        }

        // 127.0.0.0/8 (loopback)
        if (b[0] == 127)
        {
            if (!_policy.AllowLoopback)
            {
                throw BlockedIp("Loopback IPv4 range (127.0.0.0/8)", requestUri);
            }

            ValidateLoopbackPort(port, requestUri);
            return;
        }

        // 169.254.0.0/16 (link-local & cloud instance metadata 169.254.169.254)
        if (b[0] == 169 && b[1] == 254)
        {
            if (!_policy.AllowLinkLocal)
            {
                throw BlockedIp("Link-local / cloud metadata IPv4 range (169.254.0.0/16)", requestUri);
            }
        }
        // 10.0.0.0/8 (RFC1918 private)
        else if (b[0] == 10)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("Private RFC1918 IPv4 range (10.0.0.0/8)", requestUri);
            }
        }
        // 172.16.0.0/12 (RFC1918 private)
        else if (b[0] == 172 && b[1] is >= 16 and <= 31)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("Private RFC1918 IPv4 range (172.16.0.0/12)", requestUri);
            }
        }
        // 192.168.0.0/16 (RFC1918 private)
        else if (b[0] == 192 && b[1] == 168)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("Private RFC1918 IPv4 range (192.168.0.0/16)", requestUri);
            }
        }
        // 100.64.0.0/10 (RFC6598 CGNAT / shared address space)
        else if (b[0] == 100 && b[1] is >= 64 and <= 127)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("Shared CGNAT IPv4 range (100.64.0.0/10)", requestUri);
            }
        }
        // 192.0.0.0/24 (IETF protocol assignments)
        else if (b[0] == 192 && b[1] == 0 && b[2] == 0)
        {
            throw BlockedIp("IETF protocol assignment IPv4 range (192.0.0.0/24)", requestUri);
        }
        // 192.0.2.0/24 (TEST-NET-1 documentation)
        else if (b[0] == 192 && b[1] == 0 && b[2] == 2)
        {
            throw BlockedIp("Documentation TEST-NET-1 IPv4 range (192.0.2.0/24)", requestUri);
        }
        // 192.88.99.0/24 (deprecated 6to4 relay anycast)
        else if (b[0] == 192 && b[1] == 88 && b[2] == 99)
        {
            throw BlockedIp("Deprecated 6to4 relay anycast IPv4 range (192.88.99.0/24)", requestUri);
        }
        // 198.18.0.0/15 (RFC2544 benchmarking)
        else if (b[0] == 198 && (b[1] == 18 || b[1] == 19))
        {
            throw BlockedIp("Benchmarking IPv4 range (198.18.0.0/15)", requestUri);
        }
        // 198.51.100.0/24 (TEST-NET-2 documentation)
        else if (b[0] == 198 && b[1] == 51 && b[2] == 100)
        {
            throw BlockedIp("Documentation TEST-NET-2 IPv4 range (198.51.100.0/24)", requestUri);
        }
        // 203.0.113.0/24 (TEST-NET-3 documentation)
        else if (b[0] == 203 && b[1] == 0 && b[2] == 113)
        {
            throw BlockedIp("Documentation TEST-NET-3 IPv4 range (203.0.113.0/24)", requestUri);
        }
        // 224.0.0.0/4 (multicast)
        else if (b[0] is >= 224 and <= 239)
        {
            throw BlockedIp("Multicast IPv4 range (224.0.0.0/4)", requestUri);
        }
        // 240.0.0.0/4 (reserved / broadcast 255.255.255.255)
        else if (b[0] >= 240)
        {
            throw BlockedIp("Reserved/broadcast IPv4 range (240.0.0.0/4)", requestUri);
        }

        if (!_policy.AllowedPorts.Contains(port))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                string.Create(CultureInfo.InvariantCulture, $"Target port {port} is not permitted by SSRF policy."),
                requestUri: requestUri);
        }
    }

    private void ValidateIPv6Address(IPAddress ipv6, int port, Uri? requestUri)
    {
        Span<byte> b = stackalloc byte[16];
        if (!ipv6.TryWriteBytes(b, out var written) || written != 16)
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Malformed IPv6 address blocked by SSRF policy.",
                requestUri: requestUri);
        }

        // Unspecified ::
        var allZero = true;
        for (var i = 0; i < 16; i++)
        {
            if (b[i] != 0)
            {
                allZero = false;
                break;
            }
        }

        if (allZero)
        {
            throw BlockedIp("Unspecified IPv6 address (::)", requestUri);
        }

        // Loopback ::1
        if (IPAddress.IsLoopback(ipv6))
        {
            if (!_policy.AllowLoopback)
            {
                throw BlockedIp("Loopback IPv6 address (::1)", requestUri);
            }

            ValidateLoopbackPort(port, requestUri);
            return;
        }

        // Deprecated IPv4-compatible IPv6 (::/96)
        if (IsAllZero(b[..12]))
        {
            ValidateIPv4Address(new IPAddress(b[12..]), port, requestUri);
            return;
        }

        // IPv4-translated SIIT prefix ::ffff:0:0:0/96 (00..00 ff ff 00 00 <ipv4>)
        if (IsAllZero(b[..8]) && b[8] == 0xFF && b[9] == 0xFF && b[10] == 0x00 && b[11] == 0x00)
        {
            ValidateIPv4Address(new IPAddress(b[12..]), port, requestUri);
            return;
        }

        // Well-known NAT64 prefix 64:ff9b::/96
        if (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xFF && b[3] == 0x9B && IsAllZero(b[4..12]))
        {
            ValidateIPv4Address(new IPAddress(b[12..]), port, requestUri);
            return;
        }

        // Local-use NAT64 prefix 64:ff9b:1::/48 (RFC8215)
        if (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xFF && b[3] == 0x9B && b[4] == 0x00 && b[5] == 0x01)
        {
            throw BlockedIp("Local-use NAT64 IPv6 range (64:ff9b:1::/48)", requestUri);
        }

        // Discard-only prefix 100::/64 (RFC6666)
        if (b[0] == 0x01 && b[1] == 0x00 && IsAllZero(b[2..8]))
        {
            throw BlockedIp("Discard-only IPv6 range (100::/64)", requestUri);
        }

        // Teredo tunneling prefix 2001::/32 (RFC4380)
        if (b[0] == 0x20 && b[1] == 0x01 && b[2] == 0x00 && b[3] == 0x00)
        {
            throw BlockedIp("Teredo tunneling IPv6 range (2001::/32)", requestUri);
        }

        // Documentation prefix 2001:db8::/32 (RFC3849)
        if (b[0] == 0x20 && b[1] == 0x01 && b[2] == 0x0D && b[3] == 0xB8)
        {
            throw BlockedIp("Documentation IPv6 range (2001:db8::/32)", requestUri);
        }

        // 6to4 prefix 2002::/16 (RFC3056) embeds an IPv4 address at bytes [2..6]
        if (b[0] == 0x20 && b[1] == 0x02)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("6to4 IPv6 transition range (2002::/16)", requestUri);
            }

            ValidateIPv4Address(new IPAddress(b[2..6]), port, requestUri);
            return;
        }

        // Link-local fe80::/10
        if (b[0] == 0xFE && (b[1] & 0xC0) == 0x80)
        {
            if (!_policy.AllowLinkLocal)
            {
                throw BlockedIp("Link-local IPv6 range (fe80::/10)", requestUri);
            }
        }
        // Deprecated site-local fec0::/10
        else if (b[0] == 0xFE && (b[1] & 0xC0) == 0xC0)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("Site-local IPv6 range (fec0::/10)", requestUri);
            }
        }
        // Unique Local Address (ULA) fc00::/7
        else if ((b[0] & 0xFE) == 0xFC)
        {
            if (!_policy.AllowPrivateNetworks)
            {
                throw BlockedIp("Unique Local IPv6 range (fc00::/7)", requestUri);
            }
        }
        // Multicast ff00::/8
        else if (b[0] == 0xFF)
        {
            throw BlockedIp("Multicast IPv6 range (ff00::/8)", requestUri);
        }

        if (!_policy.AllowedPorts.Contains(port))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                string.Create(CultureInfo.InvariantCulture, $"Target port {port} is not permitted by SSRF policy."),
                requestUri: requestUri);
        }
    }

    private static bool IsAllZero(ReadOnlySpan<byte> span)
    {
        for (var i = 0; i < span.Length; i++)
        {
            if (span[i] != 0)
            {
                return false;
            }
        }

        return true;
    }

    private void ValidateHostRules(string normalizedHost, Uri? requestUri)
    {
        if (_policy.BlockCloudMetadataHosts)
        {
            for (var i = 0; i < DefaultCloudMetadataHosts.Length; i++)
            {
                if (HostMatchesRule(normalizedHost, DefaultCloudMetadataHosts[i]))
                {
                    throw new HttpTransportException(
                        ErrorCategory.SsrfBlocked,
                        $"Cloud metadata host '{normalizedHost}' is blocked by SSRF policy.",
                        requestUri: requestUri);
                }
            }
        }

        foreach (var denied in _policy.DeniedHosts)
        {
            if (HostMatchesRule(normalizedHost, denied))
            {
                throw new HttpTransportException(
                    ErrorCategory.SsrfBlocked,
                    $"Host '{normalizedHost}' is explicitly denied by SSRF policy.",
                    requestUri: requestUri);
            }
        }

        if (_policy.AllowedHosts.Count > 0)
        {
            var matched = false;
            foreach (var allowed in _policy.AllowedHosts)
            {
                if (HostMatchesRule(normalizedHost, allowed))
                {
                    matched = true;
                    break;
                }
            }

            if (!matched)
            {
                throw new HttpTransportException(
                    ErrorCategory.SsrfBlocked,
                    $"Host '{normalizedHost}' is not in the configured SSRF allowlist.",
                    requestUri: requestUri);
            }
        }
    }

    private void ValidateLoopbackPort(int port, Uri? requestUri)
    {
        var permitted = _policy.AllowedLoopbackPorts.Count > 0
            ? _policy.AllowedLoopbackPorts.Contains(port)
            : _policy.AllowedPorts.Contains(port);

        if (!permitted)
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                string.Create(CultureInfo.InvariantCulture, $"Loopback port {port} is not authorized by SSRF policy."),
                requestUri: requestUri);
        }
    }

    private static bool HostMatchesRule(string host, string rule)
    {
        if (string.IsNullOrWhiteSpace(rule))
        {
            return false;
        }

        var normalizedRule = NormalizeHost(rule);
        if (normalizedRule.StartsWith('.'))
        {
            var suffix = normalizedRule;
            var root = normalizedRule[1..];
            return string.Equals(host, root, StringComparison.OrdinalIgnoreCase) ||
                   host.EndsWith(suffix, StringComparison.OrdinalIgnoreCase);
        }

        return string.Equals(host, normalizedRule, StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsLocalhostName(string normalizedHost) =>
        string.Equals(normalizedHost, "localhost", StringComparison.OrdinalIgnoreCase) ||
        normalizedHost.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase);

    private static string NormalizeHost(string host)
    {
        var trimmed = host.Trim();
        if (trimmed.Length >= 2 && trimmed[0] == '[' && trimmed[^1] == ']')
        {
            trimmed = trimmed[1..^1];
        }

        return trimmed.TrimEnd('.');
    }

    private static HttpTransportException BlockedIp(string rangeDescription, Uri? requestUri) =>
        new(
            ErrorCategory.SsrfBlocked,
            $"{rangeDescription} is blocked by SSRF policy.",
            requestUri: requestUri);
}
