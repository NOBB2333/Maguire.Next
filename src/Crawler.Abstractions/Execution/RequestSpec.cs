using System.Text.Json.Serialization;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Immutable, serializable HTTP request specification snapshot (TECHNICAL-SPEC.md §4.2, Design 01 §2, Design 02 §2).
/// Never stores live streams, closures, or <c>HttpRequestMessage</c> instances.
/// </summary>
public sealed class RequestSpec
{
    /// <summary>Default response headers timeout (15 seconds).</summary>
    public static readonly TimeSpan DefaultHeadersTimeout = TimeSpan.FromSeconds(15);

    /// <summary>Default body read idle timeout (30 seconds).</summary>
    public static readonly TimeSpan DefaultReadIdleTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Default overall request deadline (120 seconds).</summary>
    public static readonly TimeSpan DefaultOverallDeadline = TimeSpan.FromSeconds(120);

    /// <summary>
    /// Initializes a validated, immutable <see cref="RequestSpec"/> with explicit timeout durations (used for JSON deserialization).
    /// </summary>
    [JsonConstructor]
    public RequestSpec(
        string method,
        Uri uri,
        string sourceId,
        IReadOnlyList<KeyValuePair<string, string>>? headers,
        BodySpec? body,
        ResponseMode responseMode,
        SessionId? sessionId,
        string? transportId,
        TimeSpan headersTimeout,
        TimeSpan readIdleTimeout,
        TimeSpan overallDeadline,
        RetryPolicy? retryPolicy,
        IdempotencyClass idempotency,
        bool isSigned,
        IReadOnlyList<string>? signedHeaderNames)
    {
        Method = RequestTarget.ValidateHttpMethod(method);
        ArgumentNullException.ThrowIfNull(uri);
        Uri = uri;
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));

        if (sessionId is { IsValid: false })
        {
            throw new ArgumentException("SessionId, when specified, must be initialized.", nameof(sessionId));
        }

        Headers = CopyHeaders(headers);
        Body = body ?? EmptyBodySpec.Instance;
        ResponseMode = responseMode;
        SessionId = sessionId;
        TransportId = string.IsNullOrWhiteSpace(transportId) ? null : IdentifierValidation.ValidateStringId(transportId, nameof(transportId));

        HeadersTimeout = ValidatePositiveDuration(headersTimeout, nameof(headersTimeout));
        ReadIdleTimeout = ValidatePositiveDuration(readIdleTimeout, nameof(readIdleTimeout));
        OverallDeadline = ValidatePositiveDuration(overallDeadline, nameof(overallDeadline));

        RetryPolicy = retryPolicy ?? RetryPolicy.Default;
        Idempotency = idempotency;
        IsSigned = isSigned;
        SignedHeaderNames = CopySignedHeaders(signedHeaderNames);
    }

    /// <summary>
    /// Initializes a validated, immutable <see cref="RequestSpec"/> with optional default timeouts and policies.
    /// </summary>
    public RequestSpec(
        string method,
        Uri uri,
        string sourceId,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        BodySpec? body = null,
        ResponseMode responseMode = ResponseMode.Auto,
        SessionId? sessionId = null,
        string? transportId = null,
        TimeSpan? headersTimeout = null,
        TimeSpan? readIdleTimeout = null,
        TimeSpan? overallDeadline = null,
        RetryPolicy? retryPolicy = null,
        IdempotencyClass idempotency = IdempotencyClass.SafeIdempotent,
        bool isSigned = false,
        IReadOnlyList<string>? signedHeaderNames = null)
        : this(
            method,
            uri,
            sourceId,
            headers,
            body,
            responseMode,
            sessionId,
            transportId,
            headersTimeout ?? DefaultHeadersTimeout,
            readIdleTimeout ?? DefaultReadIdleTimeout,
            overallDeadline ?? DefaultOverallDeadline,
            retryPolicy,
            idempotency,
            isSigned,
            signedHeaderNames)
    {
    }

    /// <summary>Gets the uppercase HTTP method token.</summary>
    public string Method { get; }

    /// <summary>Gets the target relative or absolute URI.</summary>
    public Uri Uri { get; }

    /// <summary>Gets the immutable ordered request headers snapshot.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers { get; }

    /// <summary>Gets the immutable serializable request body specification.</summary>
    public BodySpec Body { get; }

    /// <summary>Gets the requested response consumption mode.</summary>
    public ResponseMode ResponseMode { get; }

    /// <summary>Gets the authorized logical data source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the optional authorization session identifier.</summary>
    public SessionId? SessionId { get; }

    /// <summary>Gets the optional explicit transport identifier.</summary>
    public string? TransportId { get; }

    /// <summary>Gets the maximum wait time for response headers.</summary>
    public TimeSpan HeadersTimeout { get; }

    /// <summary>Gets the maximum idle gap allowed between response body reads.</summary>
    public TimeSpan ReadIdleTimeout { get; }

    /// <summary>Gets the overall end-to-end deadline for the physical request.</summary>
    public TimeSpan OverallDeadline { get; }

    /// <summary>Gets the retry policy governing retries of this request.</summary>
    public RetryPolicy RetryPolicy { get; }

    /// <summary>Gets the idempotency classification of this request.</summary>
    public IdempotencyClass Idempotency { get; }

    /// <summary>Gets a value indicating whether the request carries an explicit business signature.</summary>
    public bool IsSigned { get; }

    /// <summary>Gets the immutable list of header names covered by the signature that the framework must never mutate.</summary>
    public IReadOnlyList<string> SignedHeaderNames { get; }

    /// <summary>Creates a <see cref="RequestTarget"/> projection of this request for admission checks.</summary>
    public RequestTarget ToTarget() => new(SourceId, Uri, Method, SessionId, TransportId, ResponseMode);

    private static IReadOnlyList<KeyValuePair<string, string>> CopyHeaders(IReadOnlyList<KeyValuePair<string, string>>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return Array.AsReadOnly(Array.Empty<KeyValuePair<string, string>>());
        }

        var copy = new KeyValuePair<string, string>[headers.Count];
        for (var i = 0; i < headers.Count; i++)
        {
            var kvp = headers[i];
            ArgumentException.ThrowIfNullOrWhiteSpace(kvp.Key, nameof(headers));
            copy[i] = new KeyValuePair<string, string>(kvp.Key.Trim(), kvp.Value ?? string.Empty);
        }

        return Array.AsReadOnly(copy);
    }

    private static IReadOnlyList<string> CopySignedHeaders(IReadOnlyList<string>? names)
    {
        if (names is null || names.Count == 0)
        {
            return Array.AsReadOnly(Array.Empty<string>());
        }

        var copy = new string[names.Count];
        for (var i = 0; i < names.Count; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(names[i], nameof(names));
            copy[i] = names[i].Trim();
        }

        return Array.AsReadOnly(copy);
    }

    private static TimeSpan ValidatePositiveDuration(TimeSpan value, string paramName)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(paramName, value, $"{paramName} must be strictly positive.");
        }

        return value;
    }
}
