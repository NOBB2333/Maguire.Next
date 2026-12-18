using System.Collections.ObjectModel;
using System.Text;
using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Sdk.Serialization;

namespace Crawler.Sdk.Http;

/// <summary>
/// Explicit ordinary C# HTTP request builder executed strictly in-memory within a single attempt after resource admission
/// (Design 01 §3, Design 02 §2–§3, D04). Never persisted to durable storage.
/// </summary>
public sealed class RequestBuilder
{
    private readonly List<KeyValuePair<string, string>> _headers = [];
    private readonly ReadOnlyCollection<KeyValuePair<string, string>> _readOnlyHeaders;
    private readonly List<KeyValuePair<string, string>> _queryParams = [];
    private readonly HashSet<string> _signedHeaders = new(StringComparer.OrdinalIgnoreCase);
    private readonly ReadOnlySet<string> _readOnlySignedHeaders;

    private string _method;
    private Uri _uri;
    private BodySpec _body = EmptyBodySpec.Instance;
    private TimeSpan _headersTimeout = RequestSpec.DefaultHeadersTimeout;
    private TimeSpan _readIdleTimeout = RequestSpec.DefaultReadIdleTimeout;
    private TimeSpan _overallDeadline = RequestSpec.DefaultOverallDeadline;
    private IdempotencyClass _idempotency = IdempotencyClass.SafeIdempotent;
    private bool _idempotencyExplicitlySet;
    private RetryPolicy _retryPolicy = RetryPolicy.Default;
    private bool _isSigned;

    /// <summary>
    /// Initializes a <see cref="RequestBuilder"/> anchored to an admitted <see cref="RequestTarget"/>.
    /// </summary>
    public RequestBuilder(RequestTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        Target = target;
        _readOnlyHeaders = _headers.AsReadOnly();
        _readOnlySignedHeaders = new ReadOnlySet<string>(_signedHeaders);
        _method = target.Method;
        _uri = target.Uri;
        _idempotency = string.Equals(_method, "GET", StringComparison.Ordinal) ||
                       string.Equals(_method, "HEAD", StringComparison.Ordinal)
            ? IdempotencyClass.SafeIdempotent
            : IdempotencyClass.NonIdempotent;
    }

    /// <summary>Gets the pre-admission <see cref="RequestTarget"/> bound to this builder.</summary>
    public RequestTarget Target { get; }

    /// <summary>Gets the authorized logical source identifier (immutable from <see cref="Target"/>).</summary>
    public string SourceId => Target.SourceId;

    /// <summary>Gets the optional session identifier (immutable from <see cref="Target"/>).</summary>
    public SessionId? SessionId => Target.SessionId;

    /// <summary>Gets the optional transport identifier (immutable from <see cref="Target"/>).</summary>
    public string? TransportId => Target.TransportId;

    /// <summary>Gets the current HTTP method.</summary>
    public string Method => _method;

    /// <summary>Gets the current URI (before appending queued query parameters).</summary>
    public Uri Uri => _uri;

    /// <summary>Gets the current request body specification.</summary>
    public BodySpec Body => _body;

    /// <summary>Gets the current ordered headers list (read-only wrapper).</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers => _readOnlyHeaders;

    /// <summary>Gets a value indicating whether signed headers have been sealed on this builder.</summary>
    public bool IsSigned => _isSigned;

    /// <summary>Gets the read-only set of header names covered by the business signature.</summary>
    public IReadOnlyCollection<string> SignedHeaderNames => _readOnlySignedHeaders;

    /// <summary>Sets and validates the HTTP method token.</summary>
    public RequestBuilder WithMethod(string method)
    {
        ThrowIfAlreadySigned("Cannot change HTTP method after marking request signed.");
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        var normalized = method.ToUpperInvariant();
        for (var i = 0; i < normalized.Length; i++)
        {
            var ch = normalized[i];
            if (!(ch is >= 'A' and <= 'Z' or >= '0' and <= '9' or '-' or '_'))
            {
                throw new ArgumentException($"Invalid HTTP method token '{method}'.", nameof(method));
            }
        }

        _method = normalized;
        if (!_idempotencyExplicitlySet)
        {
            _idempotency = string.Equals(_method, "GET", StringComparison.Ordinal) ||
                           string.Equals(_method, "HEAD", StringComparison.Ordinal)
                ? IdempotencyClass.SafeIdempotent
                : IdempotencyClass.NonIdempotent;
        }

        return this;
    }

    /// <summary>
    /// Sets the target URI while strictly enforcing the admitted <see cref="Target"/> origin boundary (Design 02 §3, §7).
    /// </summary>
    public RequestBuilder WithUri(Uri uri)
    {
        ThrowIfAlreadySigned("Cannot change request URI after marking request signed.");
        ArgumentNullException.ThrowIfNull(uri);

        var rawOriginal = uri.OriginalString.TrimStart();
        if (rawOriginal.StartsWith("//", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"\\", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"/\", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"\/", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Protocol-relative or backslash-prefixed URI is forbidden post-admission because it can escape the admitted target origin.");
        }

        if (Target.Uri.IsAbsoluteUri)
        {
            Uri effectiveUri;
            if (uri.IsAbsoluteUri)
            {
                effectiveUri = uri;
            }
            else if (!Uri.TryCreate(Target.Uri, uri, out var resolved) || !resolved.IsAbsoluteUri)
            {
                throw new InvalidOperationException(
                    $"Failed to resolve relative URI against admitted target origin '{FormatOrigin(Target.Uri)}'.");
            }
            else
            {
                effectiveUri = resolved;
            }

            if (!string.Equals(effectiveUri.Scheme, Target.Uri.Scheme, StringComparison.OrdinalIgnoreCase) ||
                !string.Equals(effectiveUri.IdnHost, Target.Uri.IdnHost, StringComparison.OrdinalIgnoreCase) ||
                effectiveUri.Port != Target.Uri.Port)
            {
                throw new InvalidOperationException(
                    $"Post-admission URI '{SanitizeUriForError(effectiveUri)}' escapes admitted target origin '{FormatOrigin(Target.Uri)}'.");
            }

            _uri = effectiveUri;
        }
        else
        {
            if (uri.IsAbsoluteUri)
            {
                throw new InvalidOperationException(
                    $"Cannot replace relative admitted target '{SanitizeUriForError(Target.Uri)}' with absolute URI '{SanitizeUriForError(uri)}' post-admission.");
            }

            _uri = uri;
        }

        return this;
    }

    /// <summary>Sets the target URI from a relative or absolute path string.</summary>
    public RequestBuilder WithPath(string relativeOrAbsoluteUri)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(relativeOrAbsoluteUri);
        return WithUri(new Uri(relativeOrAbsoluteUri, UriKind.RelativeOrAbsolute));
    }

    /// <summary>Appends a URL-encoded query parameter to the request URI.</summary>
    public RequestBuilder AddQuery(string name, string value)
    {
        ThrowIfAlreadySigned("Cannot add query parameters after marking request signed.");
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _queryParams.Add(new KeyValuePair<string, string>(name, value ?? string.Empty));
        return this;
    }

    /// <summary>Sets or replaces a request header (case-insensitive name match).</summary>
    public RequestBuilder SetHeader(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var normalizedName = name.Trim();
        ThrowIfHeaderSigned(normalizedName);

        for (var i = _headers.Count - 1; i >= 0; i--)
        {
            if (string.Equals(_headers[i].Key, normalizedName, StringComparison.OrdinalIgnoreCase))
            {
                _headers.RemoveAt(i);
            }
        }

        _headers.Add(new KeyValuePair<string, string>(normalizedName, value ?? string.Empty));
        return this;
    }

    /// <summary>Appends a request header without removing existing values for the same name.</summary>
    public RequestBuilder AddHeader(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var normalizedName = name.Trim();
        ThrowIfHeaderSigned(normalizedName);

        _headers.Add(new KeyValuePair<string, string>(normalizedName, value ?? string.Empty));
        return this;
    }

    /// <summary>Sets a UTF-8 JSON request body serialized from <paramref name="value"/>.</summary>
    public RequestBuilder WithJsonBody<T>(T value, JsonTypeInfo<T>? typeInfo = null)
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        var utf8 = SpiderJsonSerializer.SerializeToUtf8Bytes(value, typeInfo);
        _body = new JsonUtf8BodySpec(utf8);
        return this;
    }

    /// <summary>Sets a pre-encoded UTF-8 JSON request body.</summary>
    public RequestBuilder WithJsonUtf8Body(
        ReadOnlyMemory<byte> utf8Json,
        string contentType = "application/json; charset=utf-8")
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        _body = new JsonUtf8BodySpec(utf8Json, contentType);
        return this;
    }

    /// <summary>Sets an <c>application/x-www-form-urlencoded</c> form request body.</summary>
    public RequestBuilder WithFormBody(IEnumerable<KeyValuePair<string, string>> fields)
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        ArgumentNullException.ThrowIfNull(fields);
        _body = new FormBodySpec(fields is IReadOnlyList<KeyValuePair<string, string>> list ? list : [.. fields]);
        return this;
    }

    /// <summary>Sets a raw binary request body.</summary>
    public RequestBuilder WithBytesBody(
        ReadOnlyMemory<byte> content,
        string contentType = "application/octet-stream")
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        _body = new BytesBodySpec(content, contentType);
        return this;
    }

    /// <summary>Configures request timeouts.</summary>
    public RequestBuilder WithTimeouts(
        TimeSpan? headersTimeout = null,
        TimeSpan? readIdleTimeout = null,
        TimeSpan? overallDeadline = null)
    {
        if (headersTimeout.HasValue)
        {
            if (headersTimeout.Value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(headersTimeout));
            }

            _headersTimeout = headersTimeout.Value;
        }

        if (readIdleTimeout.HasValue)
        {
            if (readIdleTimeout.Value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(readIdleTimeout));
            }

            _readIdleTimeout = readIdleTimeout.Value;
        }

        if (overallDeadline.HasValue)
        {
            if (overallDeadline.Value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(overallDeadline));
            }

            _overallDeadline = overallDeadline.Value;
        }

        return this;
    }

    /// <summary>Configures idempotency semantics for retries.</summary>
    public RequestBuilder WithIdempotency(IdempotencyClass idempotency)
    {
        _idempotency = idempotency;
        _idempotencyExplicitlySet = true;
        return this;
    }

    /// <summary>Configures the retry policy for this request.</summary>
    public RequestBuilder WithRetryPolicy(RetryPolicy retryPolicy)
    {
        ArgumentNullException.ThrowIfNull(retryPolicy);
        _retryPolicy = retryPolicy;
        return this;
    }

    /// <summary>
    /// Marks the specified header names as covered by the business signature and freezes signed fields against further mutation
    /// (Design 02 §3, D04).
    /// </summary>
    public RequestBuilder MarkSignedHeaders(params string[] headerNames)
    {
        ArgumentNullException.ThrowIfNull(headerNames);
        if (headerNames.Length == 0)
        {
            throw new ArgumentException("At least one signed header name must be specified.", nameof(headerNames));
        }

        for (var i = 0; i < headerNames.Length; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(headerNames[i], nameof(headerNames));
            _signedHeaders.Add(headerNames[i].Trim());
        }

        _isSigned = true;
        return this;
    }

    /// <summary>
    /// Builds an immutable serializable <see cref="RequestSpec"/> snapshot from this builder.
    /// </summary>
    public RequestSpec BuildRequestSpec() => new(
        method: _method,
        uri: BuildEffectiveUri(),
        sourceId: SourceId,
        headers: _headers,
        body: _body,
        responseMode: Target.ExpectedResponseMode,
        sessionId: SessionId,
        transportId: TransportId,
        headersTimeout: _headersTimeout,
        readIdleTimeout: _readIdleTimeout,
        overallDeadline: _overallDeadline,
        retryPolicy: _retryPolicy,
        idempotency: _idempotency,
        isSigned: _isSigned,
        signedHeaderNames: _signedHeaders.Count == 0 ? null : [.. _signedHeaders]);

    /// <summary>
    /// Builds an attempt-local <see cref="PreparedRequest"/> ready for <c>ITransport.SendAsync</c>.
    /// </summary>
    public PreparedRequest BuildPreparedRequest()
    {
        var (bodyBytes, contentType) = EncodeBody(_body);
        return new PreparedRequest(
            method: _method,
            uri: BuildEffectiveUri(),
            sourceId: SourceId,
            headers: _headers,
            bodyBytes: bodyBytes,
            bodyStream: null,
            contentType: contentType,
            isSigned: _isSigned,
            signedHeaderNames: _signedHeaders.Count == 0 ? null : [.. _signedHeaders],
            headersTimeout: _headersTimeout,
            readIdleTimeout: _readIdleTimeout,
            overallDeadline: _overallDeadline,
            sessionId: SessionId,
            transportId: TransportId,
            responseMode: Target.ExpectedResponseMode,
            idempotency: _idempotency,
            retryPolicy: _retryPolicy);
    }

    /// <summary>
    /// Returns the canonical byte representation of the currently configured body so business signing code can hash exact wire bytes.
    /// </summary>
    public ReadOnlyMemory<byte> GetCanonicalBodyBytes() => EncodeBody(_body).Bytes;

    /// <summary>
    /// Returns the effective URI with any added query parameters applied.
    /// </summary>
    public Uri BuildEffectiveUri()
    {
        if (_queryParams.Count == 0)
        {
            return _uri;
        }

        var raw = _uri.OriginalString;
        var sb = new StringBuilder(raw.Length + (_queryParams.Count * 24));
        var fragmentIndex = raw.IndexOf('#');
        string? fragment = null;

        if (fragmentIndex >= 0)
        {
            fragment = raw[fragmentIndex..];
            raw = raw[..fragmentIndex];
        }

        sb.Append(raw);
        var hasQuery = raw.Contains('?', StringComparison.Ordinal);
        var endsWithSeparator = raw.Length > 0 && (raw[^1] == '?' || raw[^1] == '&');

        for (var i = 0; i < _queryParams.Count; i++)
        {
            if (!hasQuery)
            {
                sb.Append('?');
                hasQuery = true;
            }
            else if (!endsWithSeparator)
            {
                sb.Append('&');
            }

            endsWithSeparator = false;
            sb.Append(Uri.EscapeDataString(_queryParams[i].Key));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(_queryParams[i].Value));
        }

        if (fragment is not null)
        {
            sb.Append(fragment);
        }

        return new Uri(sb.ToString(), _uri.IsAbsoluteUri ? UriKind.Absolute : UriKind.Relative);
    }

    private static (ReadOnlyMemory<byte> Bytes, string? ContentType) EncodeBody(BodySpec body) => body switch
    {
        EmptyBodySpec => (ReadOnlyMemory<byte>.Empty, null),
        JsonUtf8BodySpec json => (json.Utf8Json, json.ContentType),
        BytesBodySpec bytes => (bytes.Content, bytes.ContentType),
        FormBodySpec form => (EncodeForm(form.Fields), form.ContentType),
        StoredAssetBodySpec => throw new InvalidOperationException(
            "StoredAssetBodySpec must be streamed by the transport/asset runtime rather than materialized into memory."),
        _ => throw new InvalidOperationException($"Unsupported BodySpec type '{body.GetType().Name}'."),
    };

    private static byte[] EncodeForm(IReadOnlyList<KeyValuePair<string, string>> fields)
    {
        if (fields.Count == 0)
        {
            return [];
        }

        var sb = new StringBuilder(fields.Count * 24);
        for (var i = 0; i < fields.Count; i++)
        {
            if (i > 0)
            {
                sb.Append('&');
            }

            sb.Append(Uri.EscapeDataString(fields[i].Key));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(fields[i].Value));
        }

        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    private void ThrowIfHeaderSigned(string headerName)
    {
        if (_signedHeaders.Contains(headerName))
        {
            throw new InvalidOperationException(
                $"Cannot modify signed header '{headerName}' after MarkSignedHeaders has been called.");
        }
    }

    private void ThrowIfAlreadySigned(string message)
    {
        if (_isSigned)
        {
            throw new InvalidOperationException(message);
        }
    }

    private static string FormatOrigin(Uri absoluteUri) =>
        $"{absoluteUri.Scheme}://{absoluteUri.IdnHost}:{absoluteUri.Port}";

    private static string SanitizeUriForError(Uri uri)
    {
        if (!uri.IsAbsoluteUri)
        {
            var raw = uri.OriginalString;
            var cut = raw.IndexOfAny(['?', '#']);
            return cut >= 0 ? raw[..cut] : raw;
        }

        if (string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            return $"{uri.Scheme}://{uri.IdnHost}:{uri.Port}{uri.AbsolutePath}";
        }

        return $"{uri.Scheme}:<redacted>";
    }
}
