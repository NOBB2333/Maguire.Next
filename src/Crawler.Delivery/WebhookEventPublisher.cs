using System.Buffers;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Delivery;

/// <summary>
/// Configuration options for <see cref="WebhookEventPublisher"/> enforcing SSRF egress checks, HMAC-SHA256 payload
/// signing, strict payload caps, and bounded delivery timeouts (TECHNICAL-SPEC.md §11.3, §13.3, R08, R12).
/// </summary>
public sealed class WebhookPublisherOptions
{
    /// <summary>Gets or sets the target webhook HTTP(S) endpoint URI.</summary>
    public required Uri EndpointUri { get; init; }

    /// <summary>Gets or sets the shared HMAC-SHA256 signing secret (never logged or echoed in errors).</summary>
    public required string SigningSecret { get; init; }

    /// <summary>Gets or sets the per-request HTTP timeout (default 10s).</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Gets or sets the strict maximum payload size in bytes (default 256 KiB).</summary>
    public int MaxPayloadBytes { get; init; } = EventRouterOptions.DefaultMaxPayloadBytes;

    /// <summary>Gets or sets an optional DNS resolver override (primarily for deterministic DNS-rebinding tests).</summary>
    public Func<string, CancellationToken, ValueTask<IPAddress[]>>? DnsResolver { get; init; }

    /// <summary>Gets or sets an optional clock provider for deterministic signature timestamps.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Validates webhook publisher options.</summary>
    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(EndpointUri);
        if (!EndpointUri.IsAbsoluteUri)
        {
            throw new ArgumentException("EndpointUri must be an absolute HTTP or HTTPS URI.", nameof(EndpointUri));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(SigningSecret);
        if (RequestTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RequestTimeout), "RequestTimeout must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxPayloadBytes);
        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}

/// <summary>
/// Classified exception thrown when a webhook endpoint returns a non-2xx HTTP status code so
/// <see cref="OutboxDispatcher"/> retries with backoff and dead-letters cleanly without leaking secrets.
/// </summary>
public sealed class WebhookDeliveryException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="WebhookDeliveryException"/>.</summary>
    public WebhookDeliveryException()
        : this(500, "Webhook delivery failed.")
    {
    }

    /// <summary>Initializes a new <see cref="WebhookDeliveryException"/> with a message.</summary>
    public WebhookDeliveryException(string message)
        : this(500, message)
    {
    }

    /// <summary>Initializes a new <see cref="WebhookDeliveryException"/> with a message and inner exception.</summary>
    public WebhookDeliveryException(string message, Exception? innerException)
        : base(message, innerException)
    {
        StatusCode = 500;
    }

    /// <summary>Initializes a <see cref="WebhookDeliveryException"/> for a concrete HTTP status code.</summary>
    public WebhookDeliveryException(int statusCode, string message, Exception? innerException = null)
        : base(message, innerException)
    {
        StatusCode = statusCode;
    }

    /// <inheritdoc />
    public int? StatusCode { get; }

    /// <inheritdoc />
    public ErrorCategory Category => StatusCode switch
    {
        429 => ErrorCategory.RateLimited429,
        401 or 403 => ErrorCategory.Unauthorized,
        >= 500 => ErrorCategory.ServerError5xx,
        _ => ErrorCategory.PermanentClient4xx,
    };

    /// <inheritdoc />
    public TimeSpan? RetryAfter => null;
}

/// <summary>
/// SSRF-hardened, HMAC-SHA256 signing <see cref="IEventPublisher"/> delivering compact event payloads to webhook endpoints.
/// Enforces <see cref="IUriSafetyChecker"/> both prior to dispatch AND on every DNS-resolved IP inside
/// <see cref="SocketsHttpHandler.ConnectCallback"/> with <see cref="SocketsHttpHandler.AllowAutoRedirect"/> disabled
/// (TECHNICAL-SPEC.md §11.3, §13.3, R08, R12).
/// </summary>
public sealed class WebhookEventPublisher : IEventPublisher, IDisposable
{
    /// <summary>Signature header carrying <c>sha256=&lt;lowercase-hex&gt;</c>.</summary>
    public const string SignatureHeaderName = "X-Crawler-Signature";

    /// <summary>Event identifier header carrying <see cref="EventId.Value"/>.</summary>
    public const string EventIdHeaderName = "X-Crawler-Event-Id";

    /// <summary>Unix timestamp seconds header bound into the HMAC-SHA256 signature.</summary>
    public const string TimestampHeaderName = "X-Crawler-Timestamp";

    /// <summary>Event type header carrying <see cref="OutboxMessage.EventType"/>.</summary>
    public const string EventTypeHeaderName = "X-Crawler-Event-Type";

    /// <summary>Topic header carrying <see cref="OutboxMessage.Topic"/>.</summary>
    public const string TopicHeaderName = "X-Crawler-Topic";

    /// <summary>Maximum response body bytes drained on 2xx webhook responses to reuse HTTP/1.1 keep-alive safely (WP07-11).</summary>
    public const int MaxResponseDrainBytes = 4096;

    private readonly WebhookPublisherOptions _options;
    private readonly IUriSafetyChecker _uriSafetyChecker;
    private readonly HttpClient _httpClient;
    private int _disposed;

    /// <summary>Initializes a new <see cref="WebhookEventPublisher"/>.</summary>
    public WebhookEventPublisher(WebhookPublisherOptions options, IUriSafetyChecker uriSafetyChecker)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(uriSafetyChecker);
        options.Validate();

        // Fail fast on blocked SSRF targets (e.g., 169.254.169.254, RFC1918, unauthorized ports).
        uriSafetyChecker.ValidateUri(options.EndpointUri);

        _options = options;
        _uriSafetyChecker = uriSafetyChecker;

        var handler = new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            UseCookies = false,
            UseProxy = false,
            Proxy = null,
            AutomaticDecompression = DecompressionMethods.None,
            PooledConnectionLifetime = TimeSpan.FromMinutes(2),
            ConnectTimeout = options.RequestTimeout,
            ConnectCallback = ConnectValidatedAsync,
        };

        _httpClient = new HttpClient(handler, disposeHandler: true)
        {
            Timeout = options.RequestTimeout,
        };
    }

    /// <summary>
    /// Computes the canonical <c>X-Crawler-Signature</c> header value (<c>sha256=&lt;lowercase-hex&gt;</c>)
    /// over <c>"{timestamp}.{eventId}."</c> concatenated with <paramref name="payloadUtf8"/>.
    /// </summary>
    public static string ComputeSignatureHeader(
        string signingSecret,
        string timestamp,
        EventId eventId,
        ReadOnlySpan<byte> payloadUtf8)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(signingSecret);
        ArgumentException.ThrowIfNullOrWhiteSpace(timestamp);
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        var keyBytes = Encoding.UTF8.GetBytes(signingSecret);
        var prefixBytes = Encoding.UTF8.GetBytes($"{timestamp.Trim()}.{eventId.Value}.");

        using var hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, keyBytes);
        hmac.AppendData(prefixBytes);
        hmac.AppendData(payloadUtf8);
        Span<byte> digest = stackalloc byte[32];
        _ = hmac.GetHashAndReset(digest);
        return $"sha256={Convert.ToHexStringLower(digest)}";
    }

    /// <summary>
    /// Performs constant-time verification of a received <c>X-Crawler-Signature</c> header against the expected
    /// HMAC-SHA256 digest.
    /// </summary>
    public static bool VerifySignature(
        string signingSecret,
        string timestamp,
        EventId eventId,
        ReadOnlySpan<byte> payloadUtf8,
        string? signatureHeader)
    {
        if (string.IsNullOrWhiteSpace(signatureHeader))
        {
            return false;
        }

        var expected = ComputeSignatureHeader(signingSecret, timestamp, eventId, payloadUtf8);
        var expectedBytes = Encoding.ASCII.GetBytes(expected);
        var actualBytes = Encoding.ASCII.GetBytes(signatureHeader.Trim());
        return expectedBytes.Length == actualBytes.Length &&
               CryptographicOperations.FixedTimeEquals(expectedBytes, actualBytes);
    }

    /// <inheritdoc />
    public async ValueTask PublishAsync(OutboxMessage message, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        if (message.PayloadUtf8.Length > _options.MaxPayloadBytes)
        {
            throw new PayloadTooLargeException(message.PayloadUtf8.Length, _options.MaxPayloadBytes);
        }

        // Re-validate URI prior to every dispatch in case policy changed dynamically.
        _uriSafetyChecker.ValidateUri(_options.EndpointUri);

        var timestamp = _options.TimeProvider.GetUtcNow().ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var signature = ComputeSignatureHeader(_options.SigningSecret, timestamp, message.EventId, message.PayloadUtf8.Span);

        using var request = new HttpRequestMessage(HttpMethod.Post, _options.EndpointUri);
        request.Headers.TryAddWithoutValidation(SignatureHeaderName, signature);
        request.Headers.TryAddWithoutValidation(EventIdHeaderName, message.EventId.Value);
        request.Headers.TryAddWithoutValidation(TimestampHeaderName, timestamp);
        request.Headers.TryAddWithoutValidation(EventTypeHeaderName, message.EventType);
        request.Headers.TryAddWithoutValidation(TopicHeaderName, message.Topic);

        var bodyBytes = message.PayloadUtf8.ToArray();
        var content = new ByteArrayContent(bodyBytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json") { CharSet = "utf-8" };
        request.Content = content;

        HttpResponseMessage response;
        try
        {
            response = await _httpClient
                .SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct)
                .ConfigureAwait(false);
        }
        catch (HttpRequestException ex) when (ex.InnerException is IClassifiedCrawlerException)
        {
            ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
            throw;
        }

        using (response)
        {
            var statusCode = (int)response.StatusCode;
            if (statusCode is < 200 or >= 300)
            {
                throw new WebhookDeliveryException(
                    statusCode,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Webhook delivery to '{_options.EndpointUri.Host}' returned non-2xx HTTP status {statusCode}."));
            }

            // Drain up to a strict 4 KiB cap so normal small webhook ACK bodies reuse HTTP/1.1 keep-alive connections
            // while hostile/oversized response streams stop immediately and close the socket on Dispose (WP07-11).
            using var drainTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            drainTimeoutCts.CancelAfter(_options.RequestTimeout);
            await DrainBoundedResponseBodyAsync(response.Content, drainTimeoutCts.Token).ConfigureAwait(false);
        }
    }

    private static async ValueTask DrainBoundedResponseBodyAsync(HttpContent? content, CancellationToken ct)
    {
        if (content is null)
        {
            return;
        }

        await using var stream = await content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        var buffer = ArrayPool<byte>.Shared.Rent(MaxResponseDrainBytes);
        try
        {
            var totalRead = 0;
            while (totalRead < MaxResponseDrainBytes)
            {
                var remaining = MaxResponseDrainBytes - totalRead;
                var read = await stream.ReadAsync(buffer.AsMemory(0, remaining), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    return;
                }

                totalRead += read;
            }

            // Probe 1 more byte to see if EOF has been reached right at the 4 KiB boundary; if more data exists,
            // stop draining immediately so HttpResponseMessage.Dispose() closes the oversized stream safely.
            _ = await stream.ReadAsync(buffer.AsMemory(0, 1), ct).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <inheritdoc />
    public async ValueTask PublishBatchAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        for (var i = 0; i < messages.Count; i++)
        {
            await PublishAsync(messages[i], ct).ConfigureAwait(false);
        }
    }

    private async ValueTask<Stream> ConnectValidatedAsync(
        SocketsHttpConnectionContext context,
        CancellationToken ct)
    {
        var host = context.DnsEndPoint.Host;
        var port = context.DnsEndPoint.Port;

        _uriSafetyChecker.ValidateHostName(host, port);

        IPAddress[] addresses;
        if (IPAddress.TryParse(host, out var literalIp))
        {
            addresses = [literalIp];
        }
        else if (_options.DnsResolver is not null)
        {
            addresses = await _options.DnsResolver(host, ct).ConfigureAwait(false);
        }
        else
        {
            addresses = await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
        }

        if (addresses is null || addresses.Length == 0)
        {
            throw new HttpRequestException($"DNS resolution returned no addresses for webhook host '{host}'.");
        }

        // Validate EVERY resolved address BEFORE opening any socket to eliminate DNS rebinding TOCTOU.
        for (var i = 0; i < addresses.Length; i++)
        {
            _uriSafetyChecker.ValidateAddress(addresses[i], port);
        }

        Exception? lastConnectError = null;
        for (var i = 0; i < addresses.Length; i++)
        {
            var address = addresses[i];
            var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
            };
            try
            {
                await socket.ConnectAsync(new IPEndPoint(address, port), ct).ConfigureAwait(false);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                socket.Dispose();
                lastConnectError = ex;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }

        throw new HttpRequestException(
            $"Unable to connect to validated webhook endpoint '{host}:{port}'.",
            lastConnectError);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _httpClient.Dispose();
        }
    }
}
