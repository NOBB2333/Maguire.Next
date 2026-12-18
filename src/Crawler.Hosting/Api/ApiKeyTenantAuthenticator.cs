using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.ControlPlane;
using Crawler.Hosting.ControlPlane;

namespace Crawler.Hosting.Api;

/// <summary>
/// Constant-time API key and HMAC-SHA256 bearer token <see cref="ITenantAuthenticator"/> shared across
/// REST, SSE, and gRPC endpoints (TECHNICAL-SPEC.md §13.3). Never logs or embeds raw secret values in errors.
/// </summary>
public sealed class ApiKeyTenantAuthenticator : ITenantAuthenticator
{
    private readonly List<(byte[] TokenSha256, TenantPrincipal Principal)> _configuredTokens = [];
    private readonly byte[]? _hmacKeyBytes;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes an <see cref="ApiKeyTenantAuthenticator"/> from configured tokens and optional HMAC key.</summary>
    public ApiKeyTenantAuthenticator(ControlPlaneOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _timeProvider = timeProvider ?? TimeProvider.System;

        foreach (var entry in options.AuthTokens)
        {
            if (string.IsNullOrWhiteSpace(entry.Token) || string.IsNullOrWhiteSpace(entry.TenantId))
            {
                continue;
            }

            var scopes = entry.Scopes is { Count: > 0 }
                ? new HashSet<string>(entry.Scopes, StringComparer.OrdinalIgnoreCase)
                : new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "*" };

            var principal = new TenantPrincipal(
                entry.TenantId.Trim(),
                string.IsNullOrWhiteSpace(entry.Subject) ? entry.TenantId.Trim() : entry.Subject.Trim(),
                scopes,
                entry.IsOperator);

            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(entry.Token));
            _configuredTokens.Add((hash, principal));
        }

        if (!string.IsNullOrWhiteSpace(options.BearerHmacSigningKey))
        {
            _hmacKeyBytes = Encoding.UTF8.GetBytes(options.BearerHmacSigningKey);
        }
    }

    /// <summary>
    /// Creates a signed HMAC-SHA256 bearer token (<c>base64url(payload).base64url(hmac)</c>) for testing or operator tooling.
    /// Payload format: <c>{tenantId}|{subject}|{comma-scopes}|{0|1 isOperator}|{expUnixSeconds}</c>.
    /// </summary>
    public static string IssueSignedBearerToken(
        string hmacSigningKey,
        string tenantId,
        string subject,
        IEnumerable<string> scopes,
        bool isOperator,
        DateTimeOffset expiresAtUtc)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hmacSigningKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(subject);

        var scopeText = string.Join(',', scopes ?? ["*"]);
        var payload = string.Create(
            CultureInfo.InvariantCulture,
            $"{tenantId.Trim()}|{subject.Trim()}|{scopeText}|{(isOperator ? 1 : 0)}|{expiresAtUtc.ToUnixTimeSeconds()}");
        var payloadB64 = Base64UrlEncode(Encoding.UTF8.GetBytes(payload));
        var sigBytes = HMACSHA256.HashData(Encoding.UTF8.GetBytes(hmacSigningKey), Encoding.ASCII.GetBytes(payloadB64));
        var sigB64 = Base64UrlEncode(sigBytes);
        return $"{payloadB64}.{sigB64}";
    }

    /// <inheritdoc />
    public ValueTask<TenantPrincipal?> AuthenticateAsync(
        string? authorizationHeader,
        string? apiKeyHeader,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var rawToken = ExtractToken(authorizationHeader, apiKeyHeader);
        if (string.IsNullOrWhiteSpace(rawToken))
        {
            return ValueTask.FromResult<TenantPrincipal?>(null);
        }

        // 1. Constant-time SHA-256 comparison against configured static API keys.
        var candidateHash = SHA256.HashData(Encoding.UTF8.GetBytes(rawToken));
        for (var i = 0; i < _configuredTokens.Count; i++)
        {
            if (CryptographicOperations.FixedTimeEquals(candidateHash, _configuredTokens[i].TokenSha256))
            {
                return ValueTask.FromResult<TenantPrincipal?>(_configuredTokens[i].Principal);
            }
        }

        // 2. Optional stateless HMAC-SHA256 signed bearer token verification.
        if (_hmacKeyBytes is not null && TryVerifySignedBearerToken(rawToken, out var principal))
        {
            return ValueTask.FromResult<TenantPrincipal?>(principal);
        }

        return ValueTask.FromResult<TenantPrincipal?>(null);
    }

    private bool TryVerifySignedBearerToken(string rawToken, out TenantPrincipal? principal)
    {
        principal = null;
        var dotIdx = rawToken.IndexOf('.');
        if (dotIdx <= 0 || dotIdx == rawToken.Length - 1 || rawToken.IndexOf('.', dotIdx + 1) >= 0)
        {
            return false;
        }

        var payloadB64 = rawToken[..dotIdx];
        var sigB64 = rawToken[(dotIdx + 1)..];
        if (!TryBase64UrlDecode(sigB64, out var providedSig))
        {
            return false;
        }

        var expectedSig = HMACSHA256.HashData(_hmacKeyBytes!, Encoding.ASCII.GetBytes(payloadB64));
        if (!CryptographicOperations.FixedTimeEquals(providedSig, expectedSig))
        {
            return false;
        }

        if (!TryBase64UrlDecode(payloadB64, out var payloadBytes))
        {
            return false;
        }

        var payloadStr = Encoding.UTF8.GetString(payloadBytes);
        var parts = payloadStr.Split('|');
        if (parts.Length != 5)
        {
            return false;
        }

        if (!long.TryParse(parts[4], NumberStyles.Integer, CultureInfo.InvariantCulture, out var expUnix))
        {
            return false;
        }

        if (_timeProvider.GetUtcNow().ToUnixTimeSeconds() > expUnix)
        {
            return false;
        }

        var tenantId = parts[0].Trim();
        var subject = parts[1].Trim();
        if (string.IsNullOrWhiteSpace(tenantId) || string.IsNullOrWhiteSpace(subject))
        {
            return false;
        }

        var scopes = new HashSet<string>(
            parts[2].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
            StringComparer.OrdinalIgnoreCase);
        if (scopes.Count == 0)
        {
            scopes.Add("*");
        }

        var isOperator = string.Equals(parts[3], "1", StringComparison.Ordinal);
        principal = new TenantPrincipal(tenantId, subject, scopes, isOperator);
        return true;
    }

    private static string? ExtractToken(string? authorizationHeader, string? apiKeyHeader)
    {
        if (!string.IsNullOrWhiteSpace(apiKeyHeader))
        {
            return apiKeyHeader.Trim();
        }

        if (string.IsNullOrWhiteSpace(authorizationHeader))
        {
            return null;
        }

        var trimmed = authorizationHeader.Trim();
        const string bearerPrefix = "Bearer ";
        if (trimmed.StartsWith(bearerPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return trimmed[bearerPrefix.Length..].Trim();
        }

        const string apiKeyPrefix = "ApiKey ";
        if (trimmed.StartsWith(apiKeyPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return trimmed[apiKeyPrefix.Length..].Trim();
        }

        return null;
    }

    private static string Base64UrlEncode(byte[] bytes) =>
        Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static bool TryBase64UrlDecode(string input, out byte[] bytes)
    {
        var padded = input.Replace('-', '+').Replace('_', '/');
        switch (padded.Length % 4)
        {
            case 2:
                padded += "==";
                break;
            case 3:
                padded += "=";
                break;
            case 1:
                bytes = [];
                return false;
        }

        try
        {
            bytes = Convert.FromBase64String(padded);
            return true;
        }
        catch (FormatException)
        {
            bytes = [];
            return false;
        }
    }
}
