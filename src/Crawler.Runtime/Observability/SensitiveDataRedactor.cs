using System.Text;
using System.Text.RegularExpressions;

namespace Crawler.Runtime.Observability;

/// <summary>
/// Centralized secret redactor for headers, URIs, query parameters, JSON/quoted payloads, log properties, and bounded error summaries
/// (TECHNICAL-SPEC.md §13.3, Design 04 §2, Design 11 §3–§4).
/// Produces pure BCL strings and retains zero references to plugin types or raw exception instances.
/// </summary>
public static partial class SensitiveDataRedactor
{
    /// <summary>Canonical placeholder replacing redacted sensitive values.</summary>
    public const string RedactedValue = "[REDACTED]";

    /// <summary>Default hard upper bound for sanitized error summaries (256 characters).</summary>
    public const int DefaultMaxErrorSummaryLength = 256;

    private static readonly HashSet<string> ExactNormalizedSensitiveNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "authorization",
        "proxyauthorization",
        "cookie",
        "setcookie",
        "token",
        "sig",
        "signature",
        "key",
        "secret",
        "password",
        "passwd",
        "pwd",
        "auth",
        "accesstoken",
        "refreshtoken",
        "authtoken",
        "filetoken",
        "sessiontoken",
        "csrftoken",
        "xsrftoken",
        "apikey",
        "clientsecret",
        "signingsecret",
        "accesskey",
        "secretkey",
        "privatekey",
        "authkey",
        "bearer",
        "credential",
        "credentials",
        "sid",
        "session",
        "sessionid",
        "xapikey",
        "xauthtoken",
        "xaccesstoken",
        "xfiletoken",
        "xcsrftoken",
        "xxsrftoken",
    };

    private static readonly string[] NormalizedSensitivePrefixes =
    [
        "xsig",
        "xsignature",
        "xtoken",
        "xsecret",
        "xapikey",
        "xauth",
    ];

    private static readonly string[] NormalizedSensitiveSuffixes =
    [
        "token",
        "secret",
        "password",
        "passwd",
        "signature",
        "apikey",
        "credential",
        "credentials",
        "privatekey",
        "secretkey",
        "accesskey",
        "signingkey",
        "authkey",
    ];

    [GeneratedRegex(@"https?://[^\s""'<>]+", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex HttpUriRegex();

    [GeneratedRegex(@"\b(Bearer|Basic|Digest)\s+[A-Za-z0-9\-._~+/]+=*", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex AuthSchemeTokenRegex();

    // Matches JSON / quoted key-value secrets in strictly linear O(n) time (WP04B-R3 mutually exclusive branches):
    //   "token": "secret", 'password': 'hunter2', "accessToken":"eyJ...", "Cookie": "sid=abc"
    [GeneratedRegex(
        @"(?i)([""'])(Authorization|Proxy-Authorization|Set-Cookie|Cookie|X-Api-Key|X-File-Token|X-Sig-[A-Za-z0-9\-]+|X-Signature[A-Za-z0-9\-]*|X-Token[A-Za-z0-9\-]*|X-Secret[A-Za-z0-9\-]*|X-Auth-[A-Za-z0-9\-]+|[A-Za-z0-9_\-]*(?:token|secret|password|passwd|signature|apikey|api_key|credential)|sig|pwd|key|auth|sid)\1\s*([:=])\s*([""'])(?:\\.|(?!\\|\4).)*\4",
        RegexOptions.CultureInvariant)]
    private static partial Regex QuotedKeyAndValueSecretRegex();

    // Matches unquoted key with quoted value in strictly linear O(n) time (WP04B-R3 mutually exclusive branches):
    //   password="hunter2", Cookie: "sid=abc", key='val', accessToken="eyJ..."
    [GeneratedRegex(
        @"(?i)\b(Authorization|Proxy-Authorization|Set-Cookie|Cookie|X-Api-Key|X-File-Token|X-Sig-[A-Za-z0-9\-]+|X-Signature[A-Za-z0-9\-]*|X-Token[A-Za-z0-9\-]*|X-Secret[A-Za-z0-9\-]*|X-Auth-[A-Za-z0-9\-]+|[A-Za-z0-9_\-]*(?:token|secret|password|passwd|signature|apikey|api_key|credential)|sig|pwd|key|auth|sid)\s*([:=])\s*([""'])(?:\\.|(?!\\|\3).)*\3",
        RegexOptions.CultureInvariant)]
    private static partial Regex QuotedValueSecretRegex();

    // Matches unquoted key=value or key: value secrets such as:
    //   Authorization: tok123, Cookie: sid=abc, password=hunter2, accessToken=xyz
    [GeneratedRegex(
        @"(?i)\b(Authorization|Proxy-Authorization|Set-Cookie|Cookie|X-Api-Key|X-File-Token|X-Sig-[A-Za-z0-9\-]+|X-Signature[A-Za-z0-9\-]*|X-Token[A-Za-z0-9\-]*|X-Secret[A-Za-z0-9\-]*|X-Auth-[A-Za-z0-9\-]+|[A-Za-z0-9_\-]*(?:token|secret|password|passwd|signature|apikey|api_key|credential)|sig|pwd|sid)\s*([:=])\s*([^\s,;""'}\]]+)",
        RegexOptions.CultureInvariant)]
    private static partial Regex InlineSecretAssignmentRegex();

    /// <summary>Returns <see langword="true"/> when <paramref name="headerName"/> carries sensitive credentials or signatures.</summary>
    public static bool IsSensitiveHeader(string? headerName) => IsSensitiveNameCore(headerName, matchBareKey: false);

    /// <summary>Returns <see langword="true"/> when a query string parameter name carries credentials, tokens, or signatures.</summary>
    public static bool IsSensitiveQueryParameter(string? parameterName) => IsSensitiveNameCore(parameterName, matchBareKey: true);

    /// <summary>Returns <see langword="true"/> when a structured log property or object member key should have its value redacted.</summary>
    public static bool IsSensitivePropertyName(string? propertyName) => IsSensitiveNameCore(propertyName, matchBareKey: false);

    /// <summary>Redacts the value of a header if <paramref name="headerName"/> is sensitive.</summary>
    public static string RedactHeaderValue(string headerName, string? value)
    {
        if (IsSensitiveHeader(headerName))
        {
            return RedactedValue;
        }

        return value is null ? string.Empty : SanitizeInlineText(value, maxLength: 512);
    }

    /// <summary>
    /// Redacts a <see cref="Uri"/> by stripping any userinfo credentials, redacting sensitive query parameter values,
    /// stripping fragments, and neutralizing opaque non-HTTP(S) schemes.
    /// </summary>
    public static string RedactUri(Uri? uri)
    {
        if (uri is null)
        {
            return string.Empty;
        }

        if (!uri.IsAbsoluteUri)
        {
            return RedactRelativeUriString(uri.OriginalString);
        }

        if (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            return $"{uri.Scheme}:{RedactedValue}";
        }

        var sb = new StringBuilder(128);
        sb.Append(uri.Scheme);
        sb.Append("://");
        sb.Append(uri.IdnHost);
        if (!uri.IsDefaultPort)
        {
            sb.Append(':');
            sb.Append(uri.Port);
        }

        sb.Append(uri.AbsolutePath);

        if (!string.IsNullOrEmpty(uri.Query) && uri.Query.Length > 1)
        {
            sb.Append('?');
            AppendRedactedQuery(sb, uri.Query.AsSpan(1));
        }

        return sb.ToString();
    }

    /// <summary>
    /// Redacts a raw URI string (absolute or relative), stripping userinfo and redacting sensitive query parameters.
    /// </summary>
    public static string RedactUriString(string? rawUri)
    {
        if (string.IsNullOrWhiteSpace(rawUri))
        {
            return string.Empty;
        }

        if (Uri.TryCreate(rawUri, UriKind.Absolute, out var absolute))
        {
            return RedactUri(absolute);
        }

        return RedactRelativeUriString(rawUri);
    }

    /// <summary>
    /// Sanitizes an error or diagnostic message by removing control characters, redacting inline URIs/tokens/headers/JSON secrets,
    /// and enforcing a hard maximum length (<paramref name="maxLength"/>, default 256 characters).
    /// </summary>
    public static string SanitizeErrorSummary(string? message, int maxLength = DefaultMaxErrorSummaryLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLength);
        return SanitizeInlineText(message, maxLength);
    }

    /// <summary>
    /// Converts an <see cref="Exception"/> into a sanitized, bounded pure-BCL summary string
    /// without retaining any reference to the exception instance or plugin assembly types.
    /// </summary>
    public static string SanitizeExceptionSummary(Exception? exception, int maxLength = DefaultMaxErrorSummaryLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLength);
        if (exception is null)
        {
            return string.Empty;
        }

        var typeName = exception.GetType().Name;
        var rawMessage = exception.Message;
        var combined = string.IsNullOrWhiteSpace(rawMessage)
            ? typeName
            : $"{typeName}: {rawMessage}";

        return SanitizeInlineText(combined, maxLength);
    }

    /// <summary>
    /// Sanitizes arbitrary text by collapsing control characters, redacting embedded URIs/tokens/quoted/JSON/unquoted secrets,
    /// and truncating strictly to <paramref name="maxLength"/> characters.
    /// </summary>
    public static string SanitizeInlineText(string? text, int maxLength = DefaultMaxErrorSummaryLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLength);
        if (string.IsNullOrWhiteSpace(text))
        {
            return string.Empty;
        }

        var cleaned = CollapseControlChars(text);
        cleaned = HttpUriRegex().Replace(cleaned, static m => RedactUriString(m.Value));
        cleaned = AuthSchemeTokenRegex().Replace(cleaned, static m => $"{m.Groups[1].Value} {RedactedValue}");
        cleaned = QuotedKeyAndValueSecretRegex().Replace(
            cleaned,
            static m => $"{m.Groups[1].Value}{m.Groups[2].Value}{m.Groups[1].Value}{m.Groups[3].Value}{m.Groups[4].Value}{RedactedValue}{m.Groups[4].Value}");
        cleaned = QuotedValueSecretRegex().Replace(
            cleaned,
            static m => $"{m.Groups[1].Value}{m.Groups[2].Value}{m.Groups[3].Value}{RedactedValue}{m.Groups[3].Value}");
        cleaned = InlineSecretAssignmentRegex().Replace(
            cleaned,
            static m => $"{m.Groups[1].Value}{m.Groups[2].Value}{RedactedValue}");

        if (cleaned.Length <= maxLength)
        {
            return cleaned;
        }

        if (maxLength <= 3)
        {
            return cleaned[..maxLength];
        }

        return string.Concat(cleaned.AsSpan(0, maxLength - 3), "...");
    }

    private static bool IsSensitiveNameCore(string? rawName, bool matchBareKey)
    {
        if (string.IsNullOrWhiteSpace(rawName))
        {
            return false;
        }

        var normalized = NormalizeName(rawName);
        if (normalized.Length == 0)
        {
            return false;
        }

        if (!matchBareKey && string.Equals(normalized, "key", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (ExactNormalizedSensitiveNames.Contains(normalized))
        {
            return true;
        }

        for (var i = 0; i < NormalizedSensitivePrefixes.Length; i++)
        {
            if (normalized.StartsWith(NormalizedSensitivePrefixes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        for (var i = 0; i < NormalizedSensitiveSuffixes.Length; i++)
        {
            if (normalized.EndsWith(NormalizedSensitiveSuffixes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        if (rawName.Trim().EndsWith("_sig", StringComparison.OrdinalIgnoreCase) ||
            rawName.Trim().EndsWith("-sig", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        return false;
    }

    private static string NormalizeName(string raw)
    {
        var sb = new StringBuilder(raw.Length);
        for (var i = 0; i < raw.Length; i++)
        {
            var ch = raw[i];
            if (char.IsLetterOrDigit(ch))
            {
                sb.Append(char.ToLowerInvariant(ch));
            }
        }

        return sb.ToString();
    }

    private static string RedactRelativeUriString(string raw)
    {
        var hashIndex = raw.IndexOf('#');
        var withoutFragment = hashIndex >= 0 ? raw[..hashIndex] : raw;
        var queryIndex = withoutFragment.IndexOf('?');
        if (queryIndex < 0)
        {
            return withoutFragment;
        }

        var path = withoutFragment[..queryIndex];
        var query = withoutFragment.AsSpan(queryIndex + 1);
        if (query.IsEmpty)
        {
            return path;
        }

        var sb = new StringBuilder(withoutFragment.Length + 16);
        sb.Append(path);
        sb.Append('?');
        AppendRedactedQuery(sb, query);
        return sb.ToString();
    }

    private static void AppendRedactedQuery(StringBuilder sb, ReadOnlySpan<char> query)
    {
        var first = true;
        while (!query.IsEmpty)
        {
            var ampIdx = query.IndexOf('&');
            ReadOnlySpan<char> segment;
            if (ampIdx >= 0)
            {
                segment = query[..ampIdx];
                query = query[(ampIdx + 1)..];
            }
            else
            {
                segment = query;
                query = ReadOnlySpan<char>.Empty;
            }

            if (!first)
            {
                sb.Append('&');
            }

            first = false;

            var eqIdx = segment.IndexOf('=');
            if (eqIdx < 0)
            {
                sb.Append(segment);
                continue;
            }

            var rawKey = segment[..eqIdx];
            var rawVal = segment[(eqIdx + 1)..];
            var decodedKey = TryUnescape(rawKey);

            sb.Append(rawKey);
            sb.Append('=');
            if (IsSensitiveQueryParameter(decodedKey))
            {
                sb.Append(RedactedValue);
            }
            else
            {
                sb.Append(rawVal);
            }
        }
    }

    private static string TryUnescape(ReadOnlySpan<char> value)
    {
        var text = value.ToString();
        try
        {
            return Uri.UnescapeDataString(text);
        }
        catch (UriFormatException)
        {
            return text;
        }
    }

    private static string CollapseControlChars(string input)
    {
        var sb = new StringBuilder(input.Length);
        for (var i = 0; i < input.Length; i++)
        {
            var ch = input[i];
            if (ch is '\r' or '\n' or '\t')
            {
                sb.Append(' ');
            }
            else if (!char.IsControl(ch))
            {
                sb.Append(ch);
            }
        }

        return sb.ToString().Trim();
    }
}
