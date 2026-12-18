using System.Globalization;
using System.Net.Http.Headers;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;

namespace Crawler.Transport.Http;

/// <summary>
/// Typed transport failure carrying a normalized <see cref="ErrorCategory"/>, optional HTTP status code,
/// and optional <c>Retry-After</c> duration (Design 02 §3, TECHNICAL-SPEC.md §5.1, §9.1).
/// </summary>
public sealed class HttpTransportException : Exception, IClassifiedCrawlerException
{
    /// <summary>Maximum clamped <c>Retry-After</c> delay in seconds (24 hours) preventing <see cref="OverflowException"/>.</summary>
    public const long MaxRetryAfterSeconds = 86_400L;

    /// <summary>Initializes a new <see cref="HttpTransportException"/>.</summary>
    public HttpTransportException()
        : this(ErrorCategory.TransientNetwork, "HTTP transport operation failed.")
    {
    }

    /// <summary>Initializes a new <see cref="HttpTransportException"/> with a message.</summary>
    public HttpTransportException(string message)
        : this(ErrorCategory.TransientNetwork, message)
    {
    }

    /// <summary>Initializes a new <see cref="HttpTransportException"/> with a message and inner exception.</summary>
    public HttpTransportException(string message, Exception? innerException)
        : this(ErrorCategory.TransientNetwork, message, innerException: innerException)
    {
    }

    /// <summary>
    /// Initializes a classified <see cref="HttpTransportException"/> with sanitized request metadata.
    /// </summary>
    public HttpTransportException(
        ErrorCategory category,
        string message,
        int? statusCode = null,
        TimeSpan? retryAfter = null,
        Uri? requestUri = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        Category = category;
        StatusCode = statusCode;
        RetryAfter = retryAfter;
        RequestUri = requestUri is null ? null : SanitizeUri(requestUri);
    }

    /// <summary>Gets the normalized transport error classification.</summary>
    public ErrorCategory Category { get; }

    /// <summary>Gets the optional HTTP status code associated with this failure.</summary>
    public int? StatusCode { get; }

    /// <summary>Gets the optional server-requested retry delay parsed from <c>Retry-After</c>.</summary>
    public TimeSpan? RetryAfter { get; }

    /// <summary>Gets the sanitized request URI (without userinfo, query string, fragment, or opaque payloads).</summary>
    public Uri? RequestUri { get; }

    /// <summary>Gets a value indicating whether this error category is potentially eligible for safe retry.</summary>
    public bool IsRetryable => Category is
        ErrorCategory.TransientNetwork or
        ErrorCategory.RateLimited429 or
        ErrorCategory.ServerError5xx or
        ErrorCategory.Timeout;

    /// <summary>Classifies an HTTP status code into a normalized <see cref="ErrorCategory"/>.</summary>
    public static ErrorCategory ClassifyStatusCode(int statusCode) => statusCode switch
    {
        >= 200 and <= 399 => ErrorCategory.None,
        401 or 403 => ErrorCategory.Unauthorized,
        408 => ErrorCategory.Timeout,
        429 => ErrorCategory.RateLimited429,
        >= 400 and <= 499 => ErrorCategory.PermanentClient4xx,
        >= 500 and <= 599 => ErrorCategory.ServerError5xx,
        _ => ErrorCategory.TransientNetwork,
    };

    /// <summary>
    /// Creates a classified <see cref="HttpTransportException"/> from a non-success <see cref="TransportMetadata"/> response.
    /// </summary>
    public static HttpTransportException FromMetadata(TransportMetadata metadata, DateTimeOffset? nowUtc = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var category = ClassifyStatusCode(metadata.StatusCode);
        var retryAfter = ParseRetryAfterHeader(metadata.TryGetHeader("Retry-After"), nowUtc ?? DateTimeOffset.UtcNow);
        var sanitized = SanitizeUri(metadata.FinalUri);
        var message = string.Create(
            CultureInfo.InvariantCulture,
            $"HTTP {metadata.StatusCode} ({category}) for '{sanitized}'.");

        return new HttpTransportException(
            category,
            message,
            statusCode: metadata.StatusCode,
            retryAfter: retryAfter,
            requestUri: sanitized);
    }

    /// <summary>Parses a <see cref="RetryConditionHeaderValue"/> into a safely clamped non-negative delay.</summary>
    public static TimeSpan? ParseRetryAfter(RetryConditionHeaderValue? retryAfter, DateTimeOffset nowUtc)
    {
        if (retryAfter is null)
        {
            return null;
        }

        var maxDelay = TimeSpan.FromSeconds(MaxRetryAfterSeconds);
        if (retryAfter.Delta.HasValue)
        {
            var delta = retryAfter.Delta.Value;
            if (delta < TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            return delta > maxDelay ? maxDelay : delta;
        }

        if (retryAfter.Date.HasValue)
        {
            var delta = retryAfter.Date.Value.ToUniversalTime() - nowUtc.ToUniversalTime();
            if (delta < TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            return delta > maxDelay ? maxDelay : delta;
        }

        return null;
    }

    /// <summary>
    /// Parses a raw <c>Retry-After</c> header string (delta-seconds or HTTP-date) into a clamped non-negative delay
    /// without ever throwing <see cref="OverflowException"/> on huge integer headers.
    /// </summary>
    public static TimeSpan? ParseRetryAfterHeader(string? rawValue, DateTimeOffset nowUtc)
    {
        if (string.IsNullOrWhiteSpace(rawValue))
        {
            return null;
        }

        var trimmed = rawValue.Trim();
        if (long.TryParse(trimmed, NumberStyles.Integer, CultureInfo.InvariantCulture, out var seconds))
        {
            if (seconds <= 0)
            {
                return TimeSpan.Zero;
            }

            return TimeSpan.FromSeconds(Math.Min(seconds, MaxRetryAfterSeconds));
        }

        // Handle oversized all-digit positive integers exceeding Int64.MaxValue cleanly by clamping to MaxRetryAfterSeconds.
        if (IsAllAsciiDigits(trimmed))
        {
            return TimeSpan.FromSeconds(MaxRetryAfterSeconds);
        }

        if (DateTimeOffset.TryParse(
                trimmed,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                out var date))
        {
            var delta = date - nowUtc.ToUniversalTime();
            var maxDelay = TimeSpan.FromSeconds(MaxRetryAfterSeconds);
            if (delta < TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            return delta > maxDelay ? maxDelay : delta;
        }

        return null;
    }

    /// <summary>
    /// Strips userinfo, query parameters, fragments, and opaque non-HTTP(S) payloads from a URI so secrets never leak
    /// into logs or exceptions and non-HTTP/opaque schemes never throw <see cref="UriFormatException"/> (§13.3).
    /// </summary>
    public static Uri SanitizeUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        if (!uri.IsAbsoluteUri)
        {
            var raw = uri.OriginalString;
            var cut = raw.IndexOfAny(['?', '#']);
            var stripped = cut >= 0 ? raw[..cut] : raw;
            return Uri.TryCreate(stripped, UriKind.Relative, out var rel)
                ? rel
                : new Uri("/redacted", UriKind.Relative);
        }

        if (string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                var builder = new UriBuilder(uri)
                {
                    UserName = string.Empty,
                    Password = string.Empty,
                    Query = string.Empty,
                    Fragment = string.Empty,
                };
                return builder.Uri;
            }
            catch (UriFormatException)
            {
                return new Uri($"{uri.Scheme}:redacted", UriKind.Absolute);
            }
        }

        // Opaque or non-HTTP(S) schemes (e.g., data:, file:, javascript:, ftp:, mailto:) must never leak payloads or fail UriBuilder.
        return Uri.TryCreate($"{uri.Scheme}:redacted", UriKind.Absolute, out var opaqueRedacted)
            ? opaqueRedacted
            : new Uri("unknown:redacted", UriKind.Absolute);
    }

    private static bool IsAllAsciiDigits(string value)
    {
        if (value.Length == 0)
        {
            return false;
        }

        for (var i = 0; i < value.Length; i++)
        {
            if (!char.IsAsciiDigit(value[i]))
            {
                return false;
            }
        }

        return true;
    }
}
