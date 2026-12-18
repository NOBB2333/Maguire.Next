using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;
using Crawler.Transport.Http.Internal;

namespace Crawler.Transport.Http;

/// <summary>
/// Standard V7 HTTP transport built strictly on native <see cref="HttpMessageInvoker"/> and <see cref="SocketsHttpHandler"/>
/// (Design 02, TECHNICAL-SPEC.md §9.1). Enforces header-first streaming, separated headers/read-idle/overall timeouts,
/// hop-by-hop SSRF validation, signed-request redirect protection, bounded decompression, and single-owner response bodies.
/// </summary>
public sealed class StandardHttpTransport : ITransport, IDisposable
{
    /// <summary>Canonical transport identifier (<c>"http"</c>).</summary>
    public const string DefaultTransportId = "http";

    private static readonly HashSet<string> SensitiveRedirectHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Authorization",
        "Cookie",
        "Proxy-Authorization",
        "Host",
    };

    private static readonly HashSet<string> ContentHeaderNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "Content-Disposition",
        "Content-Encoding",
        "Content-Language",
        "Content-Length",
        "Content-Location",
        "Content-MD5",
        "Content-Range",
        "Content-Type",
        "Expires",
        "Last-Modified",
    };

    private readonly HttpTransportOptions _options;
    private readonly SsrfValidator _ssrfValidator;
    private readonly HttpConnectionGroupManager _connectionGroupManager;
    private readonly bool _ownsGroupManager;
    private int _disposed;

    /// <summary>
    /// Initializes a <see cref="StandardHttpTransport"/> with optional configuration, group manager, and DNS resolver.
    /// </summary>
    public StandardHttpTransport(
        HttpTransportOptions? options = null,
        HttpConnectionGroupManager? connectionGroupManager = null,
        IDnsResolver? dnsResolver = null)
    {
        _options = options ?? new HttpTransportOptions();
        _options.Validate();
        _ssrfValidator = new SsrfValidator(_options.SsrfPolicy);

        if (connectionGroupManager is not null)
        {
            _connectionGroupManager = connectionGroupManager;
            _ownsGroupManager = false;
        }
        else
        {
            _connectionGroupManager = new HttpConnectionGroupManager(_options, _ssrfValidator, dnsResolver);
            _ownsGroupManager = true;
        }
    }

    /// <inheritdoc />
    public string TransportId => DefaultTransportId;

    /// <inheritdoc />
    public TransportCapabilities Capabilities =>
        TransportCapabilities.Http11 |
        TransportCapabilities.Http2 |
        TransportCapabilities.Streaming |
        TransportCapabilities.RangeRequests |
        TransportCapabilities.MultipartUpload |
        TransportCapabilities.ProxySupport |
        TransportCapabilities.SessionCookies;

    /// <summary>Gets the connection group manager backing this transport.</summary>
    public HttpConnectionGroupManager ConnectionGroupManager => _connectionGroupManager;

    /// <inheritdoc />
    /// <remarks>
    /// Dispatches via <see cref="HttpMessageInvoker.SendAsync(HttpRequestMessage, CancellationToken)"/>, which invokes
    /// <see cref="SocketsHttpHandler"/> directly and completes as soon as response headers are read (equivalent to
    /// <c>HttpClient.SendAsync(..., HttpCompletionOption.ResponseHeadersRead)</c>) without pre-buffering response bodies.
    /// </remarks>
    public async ValueTask<CrawlResponse> SendAsync(
        PreparedRequest request,
        TransportContext context,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        ct.ThrowIfCancellationRequested();

        // Validate initial URI before acquiring connection group resources.
        _ssrfValidator.ValidateUri(request.Uri);

        var startTs = Stopwatch.GetTimestamp();
        var overallCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        overallCts.CancelAfter(request.OverallDeadline);

        var currentUri = request.Uri;
        var currentMethod = request.Method;
        var currentHeaders = request.Headers;
        var sendBody = true;
        var redirectCount = 0;

        // Capture initial position of seekable BodyStream so redirect hops rewind accurately (WP04A-01).
        long? initialBodyStreamPosition = request.BodyStream is { CanSeek: true } seekableBody
            ? seekableBody.Position
            : null;

        HttpConnectionGroupLease? lease = null;
        HttpResponseMessage? httpResponse = null;
        Stream? payloadStream = null;
        byte[]? rentedBuffer = null;
        var transferOwnershipToResponse = false;

        try
        {
            while (true)
            {
                _ssrfValidator.ValidateUri(currentUri);

                var groupKey = BuildGroupKey(currentUri, request, context);
                lease = _connectionGroupManager.Acquire(groupKey);

                using var httpRequest = BuildHttpRequestMessage(
                    currentMethod,
                    currentUri,
                    currentHeaders,
                    request,
                    sendBody);

                httpResponse = await SendHeadersAsync(
                    lease.Invoker,
                    httpRequest,
                    currentUri,
                    request.HeadersTimeout,
                    request.OverallDeadline,
                    overallCts.Token,
                    ct).ConfigureAwait(false);

                var statusCode = (int)httpResponse.StatusCode;
                if (IsRedirectStatusCode(statusCode) && TryGetLocationHeader(httpResponse, out var rawLocation))
                {
                    // WP04A-18 / WP04B-07: Honor DisableAutoRedirects (used by FixedRequestExecutor to meter each physical hop)
                    // and MaxRedirects == 0. Signed requests must NOT be silently auto-redirected by default (Design 02 §3).
                    if (context.DisableAutoRedirects || _options.MaxRedirects == 0 || (request.IsSigned && !_options.AllowSignedRequestRedirects))
                    {
                        break;
                    }

                    redirectCount++;
                    if (redirectCount > _options.MaxRedirects)
                    {
                        throw new HttpTransportException(
                            ErrorCategory.PermanentClient4xx,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Maximum redirect count ({_options.MaxRedirects}) exceeded for '{HttpTransportException.SanitizeUri(currentUri)}'."),
                            statusCode: statusCode,
                            requestUri: currentUri);
                    }

                    var nextUri = ResolveRedirectUri(currentUri, rawLocation);
                    _ssrfValidator.ValidateUri(nextUri);

                    // Compute next method & body policy before rewinding/discarding stream (WP04A-01).
                    var nextMethod = currentMethod;
                    var nextSendBody = sendBody;
                    if (statusCode == 303 ||
                        ((statusCode is 301 or 302) && string.Equals(currentMethod, "POST", StringComparison.OrdinalIgnoreCase)))
                    {
                        nextMethod = "GET";
                        nextSendBody = false;
                    }

                    // On ANY redirect preserving a streaming body (307/308 or PUT/PATCH/DELETE on 301/302),
                    // verify seekability and rewind to initialPosition; if non-seekable, return 3xx response cleanly.
                    if (nextSendBody && request.BodyStream is not null)
                    {
                        if (!request.BodyStream.CanSeek || !initialBodyStreamPosition.HasValue)
                        {
                            break;
                        }

                        request.BodyStream.Position = initialBodyStreamPosition.Value;
                    }

                    // Strip sensitive, Host, and signed headers on every redirect hop (WP04A-13).
                    currentHeaders = StripHeadersForRedirect(currentHeaders, request.SignedHeaderNames);
                    currentMethod = nextMethod;
                    sendBody = nextSendBody;
                    currentUri = nextUri;

                    httpResponse.Dispose();
                    httpResponse = null;
                    lease.Dispose();
                    lease = null;
                    continue;
                }

                break;
            }

            var headersElapsed = Stopwatch.GetElapsedTime(startTs);
            var statusCodeFinal = (int)httpResponse.StatusCode;
            var contentEncodings = ExtractContentEncodings(httpResponse);
            var contentLength = httpResponse.Content.Headers.ContentLength;
            var isEmpty = statusCodeFinal is 204 or 304 ||
                          string.Equals(currentMethod, "HEAD", StringComparison.OrdinalIgnoreCase) ||
                          (contentLength == 0 && contentEncodings.Count == 0);

            if (isEmpty)
            {
                var emptyMeta = BuildMetadata(
                    httpResponse,
                    currentUri,
                    new TransportTimings(TimeSpan.Zero, headersElapsed, TimeSpan.Zero, Stopwatch.GetElapsedTime(startTs)));
                return new CrawlResponse(emptyMeta, new EmptyResponseBody());
            }

            var sanitizedUri = HttpTransportException.SanitizeUri(currentUri);
            var maxBufferedBytes = ResolveMaxBufferedBytes(context.MaxBufferedBytes);

            Stream rawStream;
            try
            {
                rawStream = await httpResponse.Content.ReadAsStreamAsync(overallCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (!ct.IsCancellationRequested)
            {
                throw new HttpTransportException(
                    ErrorCategory.Timeout,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Overall request deadline ({request.OverallDeadline.TotalMilliseconds:F0} ms) exceeded opening response stream for '{sanitizedUri}'."),
                    requestUri: sanitizedUri,
                    innerException: ex);
            }

            var idleStream = new IdleTimeoutStream(
                rawStream,
                request.ReadIdleTimeout,
                request.OverallDeadline,
                ct,
                overallCts.Token,
                sanitizedUri,
                _options.ClearSensitiveBuffersOnDispose);
            payloadStream = BoundedDecompressionStream.WrapIfCompressed(
                idleStream,
                contentEncodings,
                _options,
                sanitizedUri);

            var shouldStreamDirectly =
                request.ResponseMode is ResponseMode.Stream or ResponseMode.Asset ||
                (request.ResponseMode == ResponseMode.Auto &&
                 contentLength.HasValue &&
                 contentLength.Value > maxBufferedBytes);

            if (shouldStreamDirectly)
            {
                var owningStream = new OwningResponseStream(
                    payloadStream,
                    httpResponse,
                    lease,
                    overallCts,
                    clearPrefixOnReturn: _options.ClearSensitiveBuffersOnDispose);
                var streamingBody = new StreamingResponseBody(owningStream);
                var streamMeta = BuildMetadata(
                    httpResponse,
                    currentUri,
                    new TransportTimings(TimeSpan.Zero, headersElapsed, TimeSpan.Zero, Stopwatch.GetElapsedTime(startTs)));
                transferOwnershipToResponse = true;
                return new CrawlResponse(streamMeta, streamingBody);
            }

            var bodyReadStartTs = Stopwatch.GetTimestamp();
            var strictCap = request.ResponseMode == ResponseMode.Buffer;
            var readOutcome = await ReadBoundedIntoPoolAsync(
                payloadStream,
                maxBufferedBytes,
                contentEncodings.Count == 0 ? contentLength : null,
                strictCap,
                sanitizedUri,
                ct).ConfigureAwait(false);

            // Track rentedBuffer ownership until explicitly transferred (WP04A-07).
            rentedBuffer = readOutcome.Buffer;

            if (readOutcome.OverflowedToStream)
            {
                // Compute spill metadata BEFORE transferring ownership so any failure still cleanly releases rentedBuffer & handles.
                var spillMeta = BuildMetadata(
                    httpResponse,
                    currentUri,
                    new TransportTimings(
                        TimeSpan.Zero,
                        headersElapsed,
                        Stopwatch.GetElapsedTime(bodyReadStartTs),
                        Stopwatch.GetElapsedTime(startTs)));

                // Auto mode encountered a chunked/compressed body larger than maxBufferedBytes:
                // pass rentedBuffer + single OverflowByte directly (zero 2x buffer re-rent/copy per WP04A-07).
                var prefixBuffer = rentedBuffer;
                rentedBuffer = null;

                var owningStream = new OwningResponseStream(
                    payloadStream,
                    httpResponse,
                    lease,
                    overallCts,
                    prefixBuffer: prefixBuffer,
                    prefixLength: readOutcome.Length,
                    overflowByte: readOutcome.OverflowByte,
                    clearPrefixOnReturn: _options.ClearSensitiveBuffersOnDispose);
                var streamingBody = new StreamingResponseBody(owningStream, accountedBytes: readOutcome.RentedCapacityBytes);
                transferOwnershipToResponse = true;
                return new CrawlResponse(spillMeta, streamingBody);
            }

            await payloadStream.DisposeAsync().ConfigureAwait(false);
            payloadStream = null;

            var bodyElapsed = Stopwatch.GetElapsedTime(bodyReadStartTs);
            var totalElapsed = Stopwatch.GetElapsedTime(startTs);
            var bufferedMeta = BuildMetadata(
                httpResponse,
                currentUri,
                new TransportTimings(TimeSpan.Zero, headersElapsed, bodyElapsed, totalElapsed));

            if (readOutcome.Length == 0 || rentedBuffer is null)
            {
                return new CrawlResponse(bufferedMeta, new EmptyResponseBody());
            }

            var finalBuffer = rentedBuffer;
            rentedBuffer = null;

            var memoryOwner = new ArrayPoolMemoryOwner(finalBuffer);
            var bufferedBody = new BufferedResponseBody(
                memoryOwner,
                readOutcome.Length,
                memoryOwner.RentedCapacityBytes,
                _options.ClearSensitiveBuffersOnDispose);

            return new CrawlResponse(bufferedMeta, bufferedBody);
        }
        finally
        {
            if (rentedBuffer is not null)
            {
                ArrayPool<byte>.Shared.Return(rentedBuffer, clearArray: _options.ClearSensitiveBuffersOnDispose);
            }

            if (!transferOwnershipToResponse)
            {
                try
                {
                    payloadStream?.Dispose();
                }
                finally
                {
                    try
                    {
                        httpResponse?.Dispose();
                    }
                    finally
                    {
                        try
                        {
                            lease?.Dispose();
                        }
                        finally
                        {
                            overallCts.Dispose();
                        }
                    }
                }
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsGroupManager)
        {
            _connectionGroupManager.Dispose();
        }
    }

    private HttpConnectionGroupKey BuildGroupKey(Uri uri, PreparedRequest request, TransportContext context)
    {
        var origin = HttpConnectionGroupKey.BuildOrigin(uri);
        var effectiveSession = request.SessionId ?? context.SessionId;
        var authScope = effectiveSession.HasValue
            ? $"{context.TenantId.Value}:{effectiveSession.Value.Value}"
            : context.TenantId.Value;
        return new HttpConnectionGroupKey(origin, authScope, _options.ProxyIdentity, request.SourceId);
    }

    private int ResolveMaxBufferedBytes(long contextMaxBufferedBytes)
    {
        var effective = contextMaxBufferedBytes > 0
            ? Math.Min(contextMaxBufferedBytes, _options.MaxBufferedResponseBytes)
            : _options.MaxBufferedResponseBytes;
        return (int)Math.Min(effective, int.MaxValue);
    }

    private static HttpRequestMessage BuildHttpRequestMessage(
        string method,
        Uri uri,
        IReadOnlyList<KeyValuePair<string, string>> headers,
        PreparedRequest request,
        bool sendBody)
    {
        var message = new HttpRequestMessage(new HttpMethod(method), uri);

        HttpContent? content = null;
        if (sendBody)
        {
            if (!request.BodyBytes.IsEmpty)
            {
                content = new ReadOnlyMemoryContent(request.BodyBytes);
            }
            else if (request.BodyStream is not null)
            {
                // Non-disposing wrapper prevents HttpRequestMessage.Dispose() from closing PreparedRequest.BodyStream (WP04A-01).
                content = new StreamContent(new NonDisposingReadStream(request.BodyStream));
            }
            else if (!string.IsNullOrWhiteSpace(request.ContentType))
            {
                content = new ByteArrayContent([]);
            }

            if (content is not null && !string.IsNullOrWhiteSpace(request.ContentType))
            {
                content.Headers.TryAddWithoutValidation("Content-Type", request.ContentType);
            }
        }

        message.Content = content;

        var hasAcceptEncoding = false;
        var hasRangeHeader = false;

        for (var i = 0; i < headers.Count; i++)
        {
            var name = headers[i].Key;
            var value = headers[i].Value;

            if (ContainsCrLf(name) || ContainsCrLf(value))
            {
                message.Dispose();
                throw new ArgumentException($"Header '{name}' contains illegal CR/LF characters.");
            }

            if (string.Equals(name, "Accept-Encoding", StringComparison.OrdinalIgnoreCase))
            {
                hasAcceptEncoding = true;
            }
            else if (string.Equals(name, "Range", StringComparison.OrdinalIgnoreCase))
            {
                hasRangeHeader = true;
            }

            if (ContentHeaderNames.Contains(name))
            {
                if (message.Content is not null)
                {
                    if (string.Equals(name, "Content-Type", StringComparison.OrdinalIgnoreCase))
                    {
                        message.Content.Headers.Remove("Content-Type");
                    }

                    message.Content.Headers.TryAddWithoutValidation(name, value);
                }
            }
            else
            {
                message.Headers.TryAddWithoutValidation(name, value);
            }
        }

        // Advertise standard compression automatically EXCEPT when issuing Range requests (RFC 9110 §14 / TECHNICAL-SPEC.md §9.2).
        if (!hasAcceptEncoding && !hasRangeHeader)
        {
            message.Headers.TryAddWithoutValidation("Accept-Encoding", "gzip, deflate, br");
        }

        return message;
    }

    private static async ValueTask<HttpResponseMessage> SendHeadersAsync(
        HttpMessageInvoker invoker,
        HttpRequestMessage requestMessage,
        Uri currentUri,
        TimeSpan headersTimeout,
        TimeSpan overallDeadline,
        CancellationToken overallToken,
        CancellationToken callerToken)
    {
        using var headersCts = CancellationTokenSource.CreateLinkedTokenSource(overallToken);
        headersCts.CancelAfter(headersTimeout);

        try
        {
            // HttpMessageInvoker.SendAsync calls SocketsHttpHandler directly and returns as soon as
            // response headers are received (no automatic body buffering).
            return await invoker.SendAsync(requestMessage, headersCts.Token).ConfigureAwait(false);
        }
        catch (HttpTransportException)
        {
            throw;
        }
        catch (OperationCanceledException ex)
        {
            if (callerToken.IsCancellationRequested)
            {
                throw;
            }

            var sanitized = HttpTransportException.SanitizeUri(currentUri);
            if (overallToken.IsCancellationRequested)
            {
                throw new HttpTransportException(
                    ErrorCategory.Timeout,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Overall request deadline ({overallDeadline.TotalMilliseconds:F0} ms) exceeded awaiting headers from '{sanitized}'."),
                    requestUri: sanitized,
                    innerException: ex);
            }

            throw new HttpTransportException(
                ErrorCategory.Timeout,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Response headers timeout ({headersTimeout.TotalMilliseconds:F0} ms) exceeded for '{sanitized}'."),
                requestUri: sanitized,
                innerException: ex);
        }
        catch (HttpRequestException ex)
        {
            if (TryFindInnerTransportException(ex) is { } innerTransport)
            {
                throw innerTransport;
            }

            var sanitized = HttpTransportException.SanitizeUri(currentUri);
            throw new HttpTransportException(
                ErrorCategory.TransientNetwork,
                $"HTTP network failure sending request to '{sanitized}': {ex.Message}",
                statusCode: ex.StatusCode is { } sc ? (int)sc : null,
                requestUri: sanitized,
                innerException: ex);
        }
        catch (Exception ex) when (ex is IOException or System.Net.Sockets.SocketException)
        {
            var sanitized = HttpTransportException.SanitizeUri(currentUri);
            throw new HttpTransportException(
                ErrorCategory.TransientNetwork,
                $"Socket/IO failure sending request to '{sanitized}': {ex.Message}",
                requestUri: sanitized,
                innerException: ex);
        }
    }

    private async ValueTask<PooledReadOutcome> ReadBoundedIntoPoolAsync(
        Stream stream,
        int maxBufferedBytes,
        long? knownUncompressedLength,
        bool throwOnOverflow,
        Uri sanitizedUri,
        CancellationToken ct)
    {
        var initialCapacity = knownUncompressedLength is > 0 and <= int.MaxValue
            ? (int)Math.Min(knownUncompressedLength.Value, maxBufferedBytes)
            : Math.Min(16 * 1024, maxBufferedBytes);
        initialCapacity = Math.Max(initialCapacity, 1);

        var buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
        var totalRead = 0;

        try
        {
            while (true)
            {
                if (totalRead == maxBufferedBytes)
                {
                    // Probe 1 byte to check whether stream ended exactly at maxBufferedBytes or overflows.
                    var probe = new byte[1];
                    var probeRead = await stream.ReadAsync(probe.AsMemory(0, 1), ct).ConfigureAwait(false);
                    if (probeRead == 0)
                    {
                        return new PooledReadOutcome(buffer, totalRead, buffer.Length, OverflowedToStream: false, OverflowByte: null);
                    }

                    if (throwOnOverflow)
                    {
                        ArrayPool<byte>.Shared.Return(buffer, clearArray: _options.ClearSensitiveBuffersOnDispose);
                        buffer = null;
                        throw new HttpTransportException(
                            ErrorCategory.ResourceExhausted,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Buffered response body exceeded MaxBufferedResponseBytes ({maxBufferedBytes}) for '{sanitizedUri}'."),
                            requestUri: sanitizedUri);
                    }

                    // Auto mode spill: pass existing buffer + single probed byte directly (no 2x copy per WP04A-07).
                    return new PooledReadOutcome(buffer, totalRead, buffer.Length, OverflowedToStream: true, OverflowByte: probe[0]);
                }

                if (totalRead == buffer.Length)
                {
                    var nextSize = (int)Math.Min((long)buffer.Length * 2, maxBufferedBytes);
                    var grown = ArrayPool<byte>.Shared.Rent(nextSize);
                    buffer.AsSpan(0, totalRead).CopyTo(grown);
                    ArrayPool<byte>.Shared.Return(buffer, clearArray: _options.ClearSensitiveBuffersOnDispose);
                    buffer = grown;
                }

                var maxSlice = Math.Min(buffer.Length - totalRead, maxBufferedBytes - totalRead);
                var read = await stream.ReadAsync(buffer.AsMemory(totalRead, maxSlice), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    return new PooledReadOutcome(buffer, totalRead, buffer.Length, OverflowedToStream: false, OverflowByte: null);
                }

                totalRead += read;
            }
        }
        catch
        {
            if (buffer is not null)
            {
                ArrayPool<byte>.Shared.Return(buffer, clearArray: _options.ClearSensitiveBuffersOnDispose);
            }

            throw;
        }
    }

    private static TransportMetadata BuildMetadata(
        HttpResponseMessage response,
        Uri finalUri,
        TransportTimings timings)
    {
        var headers = new List<KeyValuePair<string, string>>(16);
        foreach (var header in response.Headers)
        {
            foreach (var value in header.Value)
            {
                headers.Add(new KeyValuePair<string, string>(header.Key, value));
            }
        }

        foreach (var header in response.Content.Headers)
        {
            foreach (var value in header.Value)
            {
                headers.Add(new KeyValuePair<string, string>(header.Key, value));
            }
        }

        var protocolVersion = string.Create(
            CultureInfo.InvariantCulture,
            $"{response.Version.Major}.{response.Version.Minor}");
        var contentType = response.Content.Headers.ContentType;
        var supportsRange = false;
        foreach (var rangeUnit in response.Headers.AcceptRanges)
        {
            if (string.Equals(rangeUnit, "bytes", StringComparison.OrdinalIgnoreCase))
            {
                supportsRange = true;
                break;
            }
        }

        return new TransportMetadata(
            statusCode: (int)response.StatusCode,
            finalUri: finalUri,
            protocolVersion: protocolVersion,
            mediaType: contentType?.MediaType,
            characterSet: contentType?.CharSet,
            contentLength: response.Content.Headers.ContentLength,
            headers: headers,
            timings: timings,
            supportsRange: supportsRange,
            eTag: response.Headers.ETag?.ToString(),
            lastModified: response.Content.Headers.LastModified);
    }

    private static List<string> ExtractContentEncodings(HttpResponseMessage response)
    {
        var result = new List<string>();
        foreach (var encoding in response.Content.Headers.ContentEncoding)
        {
            if (!string.IsNullOrWhiteSpace(encoding))
            {
                result.Add(encoding.Trim());
            }
        }

        return result;
    }

    private static bool IsRedirectStatusCode(int statusCode) =>
        statusCode is 301 or 302 or 303 or 307 or 308;

    private static bool TryGetLocationHeader(HttpResponseMessage response, out string rawLocation)
    {
        if (response.Headers.TryGetValues("Location", out var values))
        {
            foreach (var value in values)
            {
                if (!string.IsNullOrWhiteSpace(value))
                {
                    rawLocation = value.Trim();
                    return true;
                }
            }
        }

        rawLocation = string.Empty;
        return false;
    }

    private static Uri ResolveRedirectUri(Uri baseUri, string rawLocation)
    {
        var candidate = rawLocation.StartsWith("//", StringComparison.Ordinal)
            ? string.Concat(baseUri.Scheme, ":", rawLocation)
            : rawLocation;

        if (!Uri.TryCreate(candidate, UriKind.RelativeOrAbsolute, out var parsed))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Malformed redirect Location header blocked by transport policy.",
                requestUri: baseUri);
        }

        if (parsed.IsAbsoluteUri)
        {
            return parsed;
        }

        if (!Uri.TryCreate(baseUri, parsed, out var resolved))
        {
            throw new HttpTransportException(
                ErrorCategory.SsrfBlocked,
                "Unable to resolve relative redirect Location header.",
                requestUri: baseUri);
        }

        return resolved;
    }

    private static IReadOnlyList<KeyValuePair<string, string>> StripHeadersForRedirect(
        IReadOnlyList<KeyValuePair<string, string>> headers,
        IReadOnlyList<string> signedHeaderNames)
    {
        if (headers.Count == 0)
        {
            return headers;
        }

        HashSet<string>? signedSet = null;
        if (signedHeaderNames.Count > 0)
        {
            signedSet = new HashSet<string>(signedHeaderNames, StringComparer.OrdinalIgnoreCase);
        }

        var filtered = new List<KeyValuePair<string, string>>(headers.Count);
        for (var i = 0; i < headers.Count; i++)
        {
            var key = headers[i].Key;
            if (SensitiveRedirectHeaders.Contains(key))
            {
                continue;
            }

            if (signedSet is not null && signedSet.Contains(key))
            {
                continue;
            }

            filtered.Add(headers[i]);
        }

        return filtered;
    }

    private static HttpTransportException? TryFindInnerTransportException(Exception ex)
    {
        var current = ex.InnerException;
        while (current is not null)
        {
            if (current is HttpTransportException transportEx)
            {
                return transportEx;
            }

            current = current.InnerException;
        }

        return null;
    }

    private static bool ContainsCrLf(string value) =>
        value.AsSpan().ContainsAny('\r', '\n');

    private readonly record struct PooledReadOutcome(
        byte[]? Buffer,
        int Length,
        int RentedCapacityBytes,
        bool OverflowedToStream,
        byte? OverflowByte);
}
