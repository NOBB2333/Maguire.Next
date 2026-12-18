using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Attempt-local in-memory final HTTP request passed to <c>ITransport</c> after resource admission and optional signing (Design 02 §2–§3).
/// Never persisted to durable storage.
/// </summary>
public sealed class PreparedRequest : IDisposable, IAsyncDisposable
{
    private readonly byte[] _bodyBytes;
    private readonly bool _leaveStreamOpen;
    private int _disposed;

    /// <summary>
    /// Initializes an attempt-local <see cref="PreparedRequest"/> with optional buffered bytes or a body stream.
    /// </summary>
    public PreparedRequest(
        string method,
        Uri uri,
        string sourceId,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        ReadOnlyMemory<byte> bodyBytes = default,
        Stream? bodyStream = null,
        string? contentType = null,
        bool isSigned = false,
        IReadOnlyList<string>? signedHeaderNames = null,
        TimeSpan? headersTimeout = null,
        TimeSpan? readIdleTimeout = null,
        TimeSpan? overallDeadline = null,
        SessionId? sessionId = null,
        string? transportId = null,
        ResponseMode responseMode = ResponseMode.Auto,
        IdempotencyClass idempotency = IdempotencyClass.SafeIdempotent,
        bool leaveStreamOpen = false,
        RetryPolicy? retryPolicy = null)
    {
        Method = RequestTarget.ValidateHttpMethod(method);
        ArgumentNullException.ThrowIfNull(uri);
        Uri = uri;
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));

        if (!bodyBytes.IsEmpty && bodyStream is not null)
        {
            throw new ArgumentException("PreparedRequest cannot specify both BodyBytes and BodyStream simultaneously.");
        }

        if (sessionId is { IsValid: false })
        {
            throw new ArgumentException("SessionId, when specified, must be initialized.", nameof(sessionId));
        }

        var resolvedHeadersTimeout = headersTimeout ?? RequestSpec.DefaultHeadersTimeout;
        var resolvedReadIdleTimeout = readIdleTimeout ?? RequestSpec.DefaultReadIdleTimeout;
        var resolvedOverallDeadline = overallDeadline ?? RequestSpec.DefaultOverallDeadline;

        if (resolvedHeadersTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(headersTimeout), resolvedHeadersTimeout, "HeadersTimeout must be strictly positive.");
        }

        if (resolvedReadIdleTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(readIdleTimeout), resolvedReadIdleTimeout, "ReadIdleTimeout must be strictly positive.");
        }

        if (resolvedOverallDeadline <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(overallDeadline), resolvedOverallDeadline, "OverallDeadline must be strictly positive.");
        }

        Headers = CopyAndValidateHeaders(headers);
        _bodyBytes = bodyBytes.IsEmpty ? [] : bodyBytes.ToArray();
        BodyStream = bodyStream;
        ContentType = contentType;
        IsSigned = isSigned;
        SignedHeaderNames = CopyAndValidateSignedHeaders(signedHeaderNames);
        HeadersTimeout = resolvedHeadersTimeout;
        ReadIdleTimeout = resolvedReadIdleTimeout;
        OverallDeadline = resolvedOverallDeadline;
        SessionId = sessionId;
        TransportId = string.IsNullOrWhiteSpace(transportId) ? null : transportId.Trim();
        ResponseMode = responseMode;
        Idempotency = idempotency;
        _leaveStreamOpen = leaveStreamOpen;
        RetryPolicy = retryPolicy ?? RetryPolicy.Default;
    }

    private static IReadOnlyList<KeyValuePair<string, string>> CopyAndValidateHeaders(
        IReadOnlyList<KeyValuePair<string, string>>? headers)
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

    private static IReadOnlyList<string> CopyAndValidateSignedHeaders(IReadOnlyList<string>? names)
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

    /// <summary>Gets the uppercase HTTP method.</summary>
    public string Method { get; }

    /// <summary>Gets the final request URI.</summary>
    public Uri Uri { get; }

    /// <summary>Gets the final immutable request headers.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers { get; }

    /// <summary>Gets the final buffered request body bytes (when not streaming).</summary>
    public ReadOnlyMemory<byte> BodyBytes => _bodyBytes;

    /// <summary>Gets the optional streaming request body.</summary>
    public Stream? BodyStream { get; }

    /// <summary>Gets the optional content type header value for the body.</summary>
    public string? ContentType { get; }

    /// <summary>Gets a value indicating whether the body can be safely replayed on retry.</summary>
    public bool IsBodyReplayable => BodyStream is null || BodyStream.CanSeek;

    /// <summary>Gets a value indicating whether this request carries a business signature.</summary>
    public bool IsSigned { get; }

    /// <summary>Gets the header names covered by the business signature that must not be mutated.</summary>
    public IReadOnlyList<string> SignedHeaderNames { get; }

    /// <summary>Gets the response headers timeout.</summary>
    public TimeSpan HeadersTimeout { get; }

    /// <summary>Gets the response body read idle timeout.</summary>
    public TimeSpan ReadIdleTimeout { get; }

    /// <summary>Gets the overall request deadline.</summary>
    public TimeSpan OverallDeadline { get; }

    /// <summary>Gets the authorized logical source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the optional authorization session identifier.</summary>
    public SessionId? SessionId { get; }

    /// <summary>Gets the optional explicit transport identifier.</summary>
    public string? TransportId { get; }

    /// <summary>Gets the requested response body mode.</summary>
    public ResponseMode ResponseMode { get; }

    /// <summary>Gets the request idempotency class.</summary>
    public IdempotencyClass Idempotency { get; }

    /// <summary>Gets the retry policy governing safe automatic retries for this request.</summary>
    public RetryPolicy RetryPolicy { get; }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && !_leaveStreamOpen)
        {
            BodyStream?.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && !_leaveStreamOpen && BodyStream is not null)
        {
            await BodyStream.DisposeAsync().ConfigureAwait(false);
        }
    }
}
