using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;

namespace Crawler.Transport.Playwright;

/// <summary>
/// Per-browser-context credentials and cleanup lease registered on <see cref="PlaywrightEgressProxy"/>.
/// </summary>
public sealed class PlaywrightProxySessionLease : IDisposable
{
    private readonly Action _onDispose;
    private int _disposed;

    internal PlaywrightProxySessionLease(
        Uri proxyUri,
        string username,
        string password,
        Action onDispose)
    {
        ProxyUri = proxyUri;
        Username = username;
        Password = password;
        _onDispose = onDispose;
    }

    /// <summary>Gets the loopback HTTP proxy endpoint URI (<c>http://127.0.0.1:&lt;port&gt;</c>).</summary>
    public Uri ProxyUri { get; }

    /// <summary>Gets the cryptographic per-context proxy username.</summary>
    public string Username { get; }

    /// <summary>Gets the cryptographic per-context proxy password.</summary>
    public string Password { get; }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _onDispose();
        }
    }
}

/// <summary>
/// Embedded pure-BCL loopback validating HTTP/CONNECT egress proxy (<c>127.0.0.1:0</c>) gating ALL browser network
/// egress from <see cref="PlaywrightBrowserTransport"/> (WP05-03, WP05-17). Enforces constant-time per-context proxy
/// auth, per-session cancellation &amp; ref-counted invoker lifetime (immediately aborting active <c>CONNECT</c> tunnels on
/// lease dispose), graceful drain of active client handlers before shutdown CTS disposal, DNS-rebinding-safe
/// <see cref="SocketsHttpHandler.ConnectCallback"/> IP validation, hop-by-hop redirect multi-<c>Location</c>/SSRF
/// blocking before outbound connection, <c>Transfer-Encoding</c>/conflicting <c>Content-Length</c> smuggling rejection,
/// fail-closed WebSocket upgrade blocking, per-request <c>OverallDeadline</c> &amp; <c>MaxResponseBytes</c> enforcement,
/// and exact per-physical-request <see cref="IResourceGovernor"/> <see cref="ResourceKind.RequestRate"/> metering.
/// </summary>
public sealed class PlaywrightEgressProxy : IAsyncDisposable
{
    private const int MaxRequestHeaderBytes = 64 * 1024;
    private const long MaxRequestBodyBytes = 8L * 1024 * 1024;
    private const int CopyBufferBytes = 32 * 1024;

    private static readonly HashSet<string> HopByHopRequestHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Proxy-Authorization",
        "Proxy-Connection",
        "Connection",
        "Keep-Alive",
        "TE",
        "Trailer",
        "Transfer-Encoding",
        "Upgrade",
        "Host",
    };

    private static readonly HashSet<string> HopByHopResponseHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Connection",
        "Keep-Alive",
        "Proxy-Authenticate",
        "Proxy-Authorization",
        "TE",
        "Trailer",
        "Transfer-Encoding",
        "Upgrade",
    };

    private static readonly HashSet<string> ContentHeaderNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "Content-Type",
        "Content-Length",
        "Content-Encoding",
        "Content-Language",
        "Content-Disposition",
        "Content-Location",
        "Content-MD5",
        "Content-Range",
        "Expires",
        "Last-Modified",
    };

    private readonly IResourceGovernor _resourceGovernor;
    private readonly Func<string, CancellationToken, ValueTask<IPAddress[]>>? _dnsResolver;
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly ConcurrentDictionary<string, ProxySessionEntry> _sessions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<long, Task> _activeClientTasks = new();
    private readonly Task _acceptLoopTask;

    private long _nextClientId;
    private long _blockedRequestCount;
    private long _forwardedRequestCount;
    private int _disposed;

    /// <summary>Starts a loopback validating HTTP/CONNECT egress proxy bound to <c>127.0.0.1:0</c>.</summary>
    public PlaywrightEgressProxy(
        IResourceGovernor resourceGovernor,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver = null)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        _resourceGovernor = resourceGovernor;
        _dnsResolver = dnsResolver;

        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        var ep = (IPEndPoint)_listener.LocalEndpoint;
        ProxyUri = new Uri(string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{ep.Port}"), UriKind.Absolute);
        _acceptLoopTask = Task.Run(() => AcceptLoopAsync(_shutdownCts.Token));
    }

    /// <summary>Gets the bound loopback proxy URI (<c>http://127.0.0.1:&lt;port&gt;</c>).</summary>
    public Uri ProxyUri { get; }

    /// <summary>Gets the cumulative count of requests, redirects, WebSockets, or CONNECT tunnels blocked by policy.</summary>
    public long BlockedRequestCount => Volatile.Read(ref _blockedRequestCount);

    /// <summary>Gets the cumulative count of physical outbound HTTP requests and CONNECT tunnels forwarded.</summary>
    public long ForwardedRequestCount => Volatile.Read(ref _forwardedRequestCount);

    /// <summary>
    /// Registers an isolated per-context session with fresh random credentials bound to <paramref name="checker"/>,
    /// <paramref name="options"/>, and <paramref name="resourceScope"/>.
    /// </summary>
    public PlaywrightProxySessionLease RegisterSession(
        IUriSafetyChecker checker,
        BrowserFetchOptions options,
        ResourceScopeVector resourceScope,
        Action<string>? onBlocked = null)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(checker);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(resourceScope);

        var username = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16));
        var password = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(24));
        var entry = new ProxySessionEntry(
            username,
            Encoding.UTF8.GetBytes(password),
            checker,
            options,
            resourceScope,
            onBlocked,
            CreateOutboundInvoker(checker, _dnsResolver));

        _sessions[username] = entry;
        return new PlaywrightProxySessionLease(
            ProxyUri,
            username,
            password,
            () =>
            {
                if (_sessions.TryRemove(username, out var removed))
                {
                    // WP05-17: Immediately cancel active CONNECT tunnels / HTTP ops and defer invoker disposal until in-flight == 0!
                    removed.BeginClose();
                }
            });
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            await _shutdownCts.CancelAsync().ConfigureAwait(false);
        }
        catch
        {
            // Ignore shutdown cancel races.
        }

        foreach (var kvp in _sessions)
        {
            if (_sessions.TryRemove(kvp.Key, out var entry))
            {
                entry.BeginClose();
            }
        }

        try
        {
            _listener.Stop();
        }
        catch
        {
            // Ignore listener stop errors.
        }

        try
        {
            await _acceptLoopTask.ConfigureAwait(false);
        }
        catch
        {
            // Accept loop exited cleanly via cancellation/stop.
        }

        // WP05-17: Drain ALL active client handlers BEFORE disposing _shutdownCts (prevents ObjectDisposedException)!
        var remainingClients = _activeClientTasks.Values.ToArray();
        if (remainingClients.Length > 0)
        {
            try
            {
                await Task.WhenAll(remainingClients).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort bounded drain on shutdown.
            }
        }

        _shutdownCts.Dispose();
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (SocketException)
            {
                break;
            }
            catch (ObjectDisposedException)
            {
                break;
            }

            var clientId = Interlocked.Increment(ref _nextClientId);
            var handlerTask = Task.Run(() => HandleClientTrackedAsync(client, clientId, ct), CancellationToken.None);
            _activeClientTasks[clientId] = handlerTask;
        }
    }

    private async Task HandleClientTrackedAsync(TcpClient client, long clientId, CancellationToken ct)
    {
        try
        {
            await HandleClientAsync(client, ct).ConfigureAwait(false);
        }
        finally
        {
            _activeClientTasks.TryRemove(clientId, out _);
        }
    }

    private async Task HandleClientAsync(TcpClient client, CancellationToken ct)
    {
        using (client)
        {
            client.NoDelay = true;
            using var clientStream = client.GetStream();

            ProxySessionEntry? enteredSession = null;
            try
            {
                using var readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                readCts.CancelAfter(TimeSpan.FromSeconds(30));

                var parsed = await ReadHttpRequestHeadAsync(clientStream, readCts.Token).ConfigureAwait(false);
                if (parsed is null)
                {
                    return;
                }

                // 1. Authenticate Proxy-Authorization: Basic <user:pass> in constant time AND acquire session ref-count!
                if (!TryAuthenticateAndEnterSession(parsed.Headers, out enteredSession))
                {
                    await WriteSimpleResponseAsync(
                        clientStream,
                        407,
                        "Proxy Authentication Required",
                        extraHeaders: [("Proxy-Authenticate", "Basic realm=\"crawler-v7\"")],
                        ct).ConfigureAwait(false);
                    return;
                }

                // 2. Link proxy shutdown token + per-session cancel token + per-request OverallDeadline across ALL I/O (WP05-17)!
                using var opCts = CancellationTokenSource.CreateLinkedTokenSource(ct, enteredSession.CancellationToken);
                opCts.CancelAfter(enteredSession.Options.OverallDeadline);

                // 3. Dispatch CONNECT vs standard HTTP proxy forwarding.
                if (string.Equals(parsed.Method, "CONNECT", StringComparison.OrdinalIgnoreCase))
                {
                    await HandleConnectTunnelAsync(clientStream, parsed, enteredSession, opCts.Token).ConfigureAwait(false);
                }
                else
                {
                    await HandleHttpForwardAsync(client, clientStream, parsed, enteredSession, opCts.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                // Proxy shutting down, session lease disposed, or OverallDeadline elapsed.
            }
            catch (IOException)
            {
                // Client disconnected.
            }
            catch (SocketException)
            {
                // Client or upstream socket reset.
            }
            catch
            {
                try
                {
                    await WriteSimpleResponseAsync(clientStream, 502, "Bad Gateway", extraHeaders: null, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                    // Ignore write errors on broken pipe.
                }
            }
            finally
            {
                enteredSession?.Exit();
            }
        }
    }

    private async Task HandleConnectTunnelAsync(
        NetworkStream clientStream,
        ParsedProxyRequest request,
        ProxySessionEntry session,
        CancellationToken ct)
    {
        if (!TryParseHostPort(request.Target, out var host, out var port))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        // Validate hostname, port, AllowedOrigins, and ALL DNS-resolved IPs BEFORE opening outbound socket!
        IPAddress[] addresses;
        try
        {
            session.Checker.ValidateHostName(host, port);
            ValidateConnectAllowedOrigins(host, port, session.Options);

            addresses = await ResolveAndValidateAddressesAsync(host, port, session.Checker, _dnsResolver, ct)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IClassifiedCrawlerException)
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        // Meter every CONNECT tunnel via RequestRate(1).
        var hopScope = WithDomain(session.ResourceScope, host);
        await using (await _resourceGovernor.AcquireAsync(
            new ResourceReservationRequest(hopScope, ResourceKind.RequestRate, quantity: 1, timeout: session.Options.OverallDeadline),
            ct).ConfigureAwait(false))
        {
        }

        Socket? upstreamSocket = null;
        try
        {
            upstreamSocket = await ConnectValidatedSocketAsync(addresses, port, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        catch
        {
            await WriteSimpleResponseAsync(clientStream, 502, "Bad Gateway", extraHeaders: null, CancellationToken.None)
                .ConfigureAwait(false);
            return;
        }

        Interlocked.Increment(ref _forwardedRequestCount);
        using (upstreamSocket)
        using (var upstreamStream = new NetworkStream(upstreamSocket, ownsSocket: false))
        {
            var established = "HTTP/1.1 200 Connection Established\r\n\r\n"u8.ToArray();
            await clientStream.WriteAsync(established, ct).ConfigureAwait(false);
            await clientStream.FlushAsync(ct).ConfigureAwait(false);

            // If client pipelined bytes after CONNECT headers, forward them immediately.
            if (request.BufferedBodyPrefix.Length > 0)
            {
                await upstreamStream.WriteAsync(request.BufferedBodyPrefix, ct).ConfigureAwait(false);
            }

            using var tunnelCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            using var abortSocketReg = tunnelCts.Token.Register(() =>
            {
                // Force immediate unblock of pending socket I/O when session lease disposes or deadline expires!
                try
                {
                    upstreamSocket.Dispose();
                }
                catch
                {
                    // Ignore already-closed socket.
                }
            });

            var c2u = CopyUntilEofAsync(clientStream, upstreamStream, tunnelCts.Token);
            var u2c = CopyUntilEofAsync(upstreamStream, clientStream, tunnelCts.Token);
            await Task.WhenAny(c2u, u2c).ConfigureAwait(false);
            await tunnelCts.CancelAsync().ConfigureAwait(false);
            try
            {
                await Task.WhenAll(c2u, u2c).ConfigureAwait(false);
            }
            catch
            {
                // Expected on half-close or session-lease cancellation.
            }
        }
    }

    private async Task HandleHttpForwardAsync(
        TcpClient client,
        NetworkStream clientStream,
        ParsedProxyRequest request,
        ProxySessionEntry session,
        CancellationToken ct)
    {
        // WP05-17: Reject Transfer-Encoding (chunked request smuggling) with 501 Not Implemented!
        if (HasHeader(request.Headers, "Transfer-Encoding"))
        {
            await WriteSimpleResponseAsync(clientStream, 501, "Not Implemented", extraHeaders: null, ct)
                .ConfigureAwait(false);
            return;
        }

        // WP05-17: Validate Content-Length strictly (reject multiple / conflicting / malformed Content-Length with 400 Bad Request)!
        if (!TryParseSingleContentLength(request.Headers, out var contentLength))
        {
            await WriteSimpleResponseAsync(clientStream, 400, "Bad Request", extraHeaders: null, ct)
                .ConfigureAwait(false);
            return;
        }

        // Fail-closed WebSocket upgrade rejection (WP05-03)!
        if (IsWebSocketUpgradeRequest(request.Headers))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "websocket")], ct)
                .ConfigureAwait(false);
            return;
        }

        if (!Uri.TryCreate(request.Target, UriKind.Absolute, out var targetUri) ||
            (!string.Equals(targetUri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
             !string.Equals(targetUri.Scheme, "https", StringComparison.OrdinalIgnoreCase)))
        {
            RecordBlocked(session, request.Target);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        try
        {
            ValidateTargetUriAndOrigins(targetUri, session.Checker, session.Options);
        }
        catch (Exception ex) when (ex is IClassifiedCrawlerException)
        {
            RecordBlocked(session, targetUri.AbsoluteUri);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "1")], ct)
                .ConfigureAwait(false);
            return;
        }

        // Read optional fixed-length request body under linked op deadline.
        byte[]? requestBody = null;
        if (contentLength > 0)
        {
            if (contentLength > MaxRequestBodyBytes)
            {
                await WriteSimpleResponseAsync(clientStream, 413, "Payload Too Large", extraHeaders: null, ct)
                    .ConfigureAwait(false);
                return;
            }

            requestBody = new byte[contentLength];
            var copied = Math.Min(request.BufferedBodyPrefix.Length, (int)contentLength);
            if (copied > 0)
            {
                Buffer.BlockCopy(request.BufferedBodyPrefix, 0, requestBody, 0, copied);
            }

            while (copied < requestBody.Length)
            {
                var read = await clientStream.ReadAsync(requestBody.AsMemory(copied, requestBody.Length - copied), ct)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    return;
                }

                copied += read;
            }
        }

        // WP05-03: Meter EVERY physical HTTP request / subresource via IResourceGovernor RequestRate(1)!
        var hopScope = WithDomain(session.ResourceScope, targetUri.IdnHost);
        await using (await _resourceGovernor.AcquireAsync(
            new ResourceReservationRequest(hopScope, ResourceKind.RequestRate, quantity: 1, timeout: session.Options.OverallDeadline),
            ct).ConfigureAwait(false))
        {
        }

        using var outbound = new HttpRequestMessage(new HttpMethod(request.Method), targetUri);
        if (requestBody is not null)
        {
            outbound.Content = new ByteArrayContent(requestBody);
        }

        for (var i = 0; i < request.Headers.Count; i++)
        {
            var (name, value) = request.Headers[i];
            if (HopByHopRequestHeaders.Contains(name))
            {
                continue;
            }

            if (ContentHeaderNames.Contains(name))
            {
                outbound.Content?.Headers.TryAddWithoutValidation(name, value);
            }
            else
            {
                outbound.Headers.TryAddWithoutValidation(name, value);
            }
        }

        HttpResponseMessage upstreamResponse;
        try
        {
            Interlocked.Increment(ref _forwardedRequestCount);
            upstreamResponse = await session.OutboundInvoker.SendAsync(outbound, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (HasClassifiedSsrfException(ex))
        {
            RecordBlocked(session, targetUri.AbsoluteUri);
            await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "dns")], ct)
                .ConfigureAwait(false);
            return;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return;
        }
        catch
        {
            await WriteSimpleResponseAsync(clientStream, 502, "Bad Gateway", extraHeaders: null, CancellationToken.None)
                .ConfigureAwait(false);
            return;
        }

        using (upstreamResponse)
        {
            var statusCode = (int)upstreamResponse.StatusCode;

            // WP05-03 & WP05-17: Reject multi-Location 3xx responses AND validate EVERY Location value via IUriSafetyChecker!
            if (statusCode is 301 or 302 or 303 or 307 or 308 &&
                upstreamResponse.Headers.TryGetValues("Location", out var locValues))
            {
                var locations = locValues.Where(static v => !string.IsNullOrWhiteSpace(v)).ToList();
                if (locations.Count > 1)
                {
                    RecordBlocked(session, string.Join(", ", locations));
                    await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "redirect-multi")], ct)
                        .ConfigureAwait(false);
                    return;
                }

                for (var i = 0; i < locations.Count; i++)
                {
                    var rawLocation = locations[i];
                    try
                    {
                        var nextUri = ResolveRedirectUri(targetUri, rawLocation);
                        ValidateTargetUriAndOrigins(nextUri, session.Checker, session.Options);
                    }
                    catch (Exception ex) when (ex is IClassifiedCrawlerException)
                    {
                        RecordBlocked(session, rawLocation);
                        await WriteSimpleResponseAsync(clientStream, 403, "Forbidden", [("X-Crawler-Ssrf-Blocked", "redirect")], ct)
                            .ConfigureAwait(false);
                        return;
                    }
                }
            }

            // WP05-17: Enforce hard MaxResponseBytes cap BEFORE forwarding response headers when Content-Length is known!
            var maxForwardBytes = session.Options.MaxResponseBytes;
            if (upstreamResponse.Content.Headers.ContentLength is { } declaredRespLen &&
                declaredRespLen > maxForwardBytes)
            {
                RecordBlocked(session, targetUri.AbsoluteUri);
                await WriteSimpleResponseAsync(
                    clientStream,
                    502,
                    "Bad Gateway",
                    [("X-Crawler-MaxBytes-Exceeded", "1")],
                    ct).ConfigureAwait(false);
                return;
            }

            var sb = new StringBuilder(512);
            sb.Append("HTTP/1.1 ")
                .Append(statusCode.ToString(CultureInfo.InvariantCulture))
                .Append(' ')
                .Append(string.IsNullOrWhiteSpace(upstreamResponse.ReasonPhrase) ? "OK" : upstreamResponse.ReasonPhrase)
                .Append("\r\n");

            foreach (var h in upstreamResponse.Headers)
            {
                if (HopByHopResponseHeaders.Contains(h.Key))
                {
                    continue;
                }

                foreach (var v in h.Value)
                {
                    sb.Append(h.Key).Append(": ").Append(v).Append("\r\n");
                }
            }

            foreach (var h in upstreamResponse.Content.Headers)
            {
                if (HopByHopResponseHeaders.Contains(h.Key))
                {
                    continue;
                }

                foreach (var v in h.Value)
                {
                    sb.Append(h.Key).Append(": ").Append(v).Append("\r\n");
                }
            }

            sb.Append("Connection: close\r\n\r\n");
            var headerBytes = Encoding.ASCII.GetBytes(sb.ToString());
            await clientStream.WriteAsync(headerBytes, ct).ConfigureAwait(false);

            if (!string.Equals(request.Method, "HEAD", StringComparison.OrdinalIgnoreCase) &&
                statusCode is not (204 or 304))
            {
                await using var bodyStream = await upstreamResponse.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                var buf = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
                long forwardedBytes = 0;
                try
                {
                    while (true)
                    {
                        var read = await bodyStream.ReadAsync(buf.AsMemory(0, buf.Length), ct).ConfigureAwait(false);
                        if (read == 0)
                        {
                            break;
                        }

                        forwardedBytes += read;
                        if (forwardedBytes > maxForwardBytes)
                        {
                            // WP05-17: Hard response byte cap exceeded on streaming/chunked response -> abort TCP immediately!
                            RecordBlocked(session, targetUri.AbsoluteUri);
                            client.Close();
                            return;
                        }

                        await clientStream.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buf);
                }
            }

            await clientStream.FlushAsync(ct).ConfigureAwait(false);
        }
    }

    private void RecordBlocked(ProxySessionEntry session, string target)
    {
        Interlocked.Increment(ref _blockedRequestCount);
        session.OnBlocked?.Invoke(target);
    }

    private bool TryAuthenticateAndEnterSession(
        IReadOnlyList<(string Name, string Value)> headers,
        [NotNullWhen(true)] out ProxySessionEntry? session)
    {
        session = null;
        if (!TryGetHeader(headers, "Proxy-Authorization", out var authHeader) ||
            !authHeader.StartsWith("Basic ", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var encoded = authHeader["Basic ".Length..].Trim();
        byte[] decodedBytes;
        try
        {
            decodedBytes = Convert.FromBase64String(encoded);
        }
        catch (FormatException)
        {
            return false;
        }

        var decoded = Encoding.UTF8.GetString(decodedBytes);
        var colon = decoded.IndexOf(':');
        if (colon <= 0)
        {
            return false;
        }

        var user = decoded[..colon];
        var passBytes = Encoding.UTF8.GetBytes(decoded[(colon + 1)..]);
        if (!_sessions.TryGetValue(user, out var candidate))
        {
            return false;
        }

        if (passBytes.Length != candidate.PasswordUtf8.Length ||
            !CryptographicOperations.FixedTimeEquals(passBytes, candidate.PasswordUtf8))
        {
            return false;
        }

        if (!candidate.TryEnter())
        {
            return false;
        }

        session = candidate;
        return true;
    }

    private static HttpMessageInvoker CreateOutboundInvoker(
        IUriSafetyChecker checker,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver)
    {
        var handler = new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            UseProxy = false,
            AutomaticDecompression = DecompressionMethods.None,
            PooledConnectionLifetime = TimeSpan.FromMinutes(1),
            ConnectCallback = async (context, token) =>
            {
                var host = context.DnsEndPoint.Host;
                var port = context.DnsEndPoint.Port;
                checker.ValidateHostName(host, port);
                var addresses = await ResolveAndValidateAddressesAsync(host, port, checker, dnsResolver, token)
                    .ConfigureAwait(false);
                var socket = await ConnectValidatedSocketAsync(addresses, port, token).ConfigureAwait(false);
                return new NetworkStream(socket, ownsSocket: true);
            },
        };

        return new HttpMessageInvoker(handler, disposeHandler: true);
    }

    private static async ValueTask<IPAddress[]> ResolveAndValidateAddressesAsync(
        string host,
        int port,
        IUriSafetyChecker checker,
        Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver,
        CancellationToken ct)
    {
        IPAddress[] addresses;
        if (IPAddress.TryParse(host, out var literalIp))
        {
            addresses = [literalIp];
        }
        else
        {
            addresses = dnsResolver is not null
                ? await dnsResolver(host, ct).ConfigureAwait(false)
                : await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
        }

        if (addresses.Length == 0)
        {
            throw new UriSafetyException($"DNS resolution returned zero addresses for host '{host}'.");
        }

        for (var i = 0; i < addresses.Length; i++)
        {
            checker.ValidateAddress(addresses[i], port);
        }

        return addresses;
    }

    private static async ValueTask<Socket> ConnectValidatedSocketAsync(
        IPAddress[] addresses,
        int port,
        CancellationToken ct)
    {
        Exception? lastError = null;
        for (var i = 0; i < addresses.Length; i++)
        {
            var socket = new Socket(addresses[i].AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
            };
            try
            {
                await socket.ConnectAsync(new IPEndPoint(addresses[i], port), ct).ConfigureAwait(false);
                return socket;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                socket.Dispose();
                lastError = ex;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }

        throw lastError ?? new SocketException((int)SocketError.HostUnreachable);
    }

    private static async Task<ParsedProxyRequest?> ReadHttpRequestHeadAsync(Stream stream, CancellationToken ct)
    {
        var buffer = new byte[MaxRequestHeaderBytes];
        var total = 0;
        var headerEnd = -1;

        while (total < buffer.Length)
        {
            var read = await stream.ReadAsync(buffer.AsMemory(total, buffer.Length - total), ct).ConfigureAwait(false);
            if (read == 0)
            {
                return null;
            }

            total += read;
            headerEnd = FindHeaderTerminator(buffer.AsSpan(0, total));
            if (headerEnd >= 0)
            {
                break;
            }
        }

        if (headerEnd < 0)
        {
            return null;
        }

        var headText = Encoding.ASCII.GetString(buffer, 0, headerEnd);
        var lines = headText.Split("\r\n", StringSplitOptions.None);
        if (lines.Length == 0 || string.IsNullOrWhiteSpace(lines[0]))
        {
            return null;
        }

        var requestParts = lines[0].Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (requestParts.Length < 3)
        {
            return null;
        }

        var headers = new List<(string Name, string Value)>(lines.Length);
        for (var i = 1; i < lines.Length; i++)
        {
            var line = lines[i];
            if (line.Length == 0)
            {
                continue;
            }

            var colon = line.IndexOf(':');
            if (colon <= 0)
            {
                continue;
            }

            headers.Add((line[..colon].Trim(), line[(colon + 1)..].Trim()));
        }

        var bodyStart = headerEnd + 4;
        var prefixLen = total - bodyStart;
        var prefix = prefixLen > 0 ? buffer.AsSpan(bodyStart, prefixLen).ToArray() : [];
        return new ParsedProxyRequest(requestParts[0], requestParts[1], headers, prefix);
    }

    private static int FindHeaderTerminator(ReadOnlySpan<byte> span)
    {
        for (var i = 0; i <= span.Length - 4; i++)
        {
            if (span[i] == '\r' && span[i + 1] == '\n' && span[i + 2] == '\r' && span[i + 3] == '\n')
            {
                return i;
            }
        }

        return -1;
    }

    private static async Task WriteSimpleResponseAsync(
        Stream stream,
        int statusCode,
        string reason,
        IReadOnlyList<(string Name, string Value)>? extraHeaders,
        CancellationToken ct)
    {
        var sb = new StringBuilder(128);
        sb.Append("HTTP/1.1 ")
            .Append(statusCode.ToString(CultureInfo.InvariantCulture))
            .Append(' ')
            .Append(reason)
            .Append("\r\n");

        if (extraHeaders is not null)
        {
            for (var i = 0; i < extraHeaders.Count; i++)
            {
                sb.Append(extraHeaders[i].Name).Append(": ").Append(extraHeaders[i].Value).Append("\r\n");
            }
        }

        sb.Append("Content-Length: 0\r\nConnection: close\r\n\r\n");
        var bytes = Encoding.ASCII.GetBytes(sb.ToString());
        await stream.WriteAsync(bytes, ct).ConfigureAwait(false);
        await stream.FlushAsync(ct).ConfigureAwait(false);
    }

    private static async Task CopyUntilEofAsync(Stream source, Stream destination, CancellationToken ct)
    {
        var buf = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
        try
        {
            while (true)
            {
                var read = await source.ReadAsync(buf.AsMemory(0, buf.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                await destination.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
    }

    private static bool IsWebSocketUpgradeRequest(IReadOnlyList<(string Name, string Value)> headers)
    {
        for (var i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Name, "Upgrade", StringComparison.OrdinalIgnoreCase) &&
                headers[i].Value.Contains("websocket", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (string.Equals(headers[i].Name, "Sec-WebSocket-Key", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasHeader(IReadOnlyList<(string Name, string Value)> headers, string name)
    {
        for (var i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Name, name, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool TryParseSingleContentLength(IReadOnlyList<(string Name, string Value)> headers, out long contentLength)
    {
        contentLength = 0;
        long? seen = null;

        for (var i = 0; i < headers.Count; i++)
        {
            if (!string.Equals(headers[i].Name, "Content-Length", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var rawParts = headers[i].Value.Split(',', StringSplitOptions.TrimEntries);
            if (rawParts.Length == 0)
            {
                return false;
            }

            for (var j = 0; j < rawParts.Length; j++)
            {
                if (!long.TryParse(rawParts[j], NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) ||
                    parsed < 0)
                {
                    return false;
                }

                if (seen.HasValue && seen.Value != parsed)
                {
                    return false;
                }

                seen = parsed;
            }
        }

        contentLength = seen ?? 0;
        return true;
    }

    private static bool TryGetHeader(IReadOnlyList<(string Name, string Value)> headers, string name, out string value)
    {
        for (var i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Name, name, StringComparison.OrdinalIgnoreCase))
            {
                value = headers[i].Value;
                return true;
            }
        }

        value = string.Empty;
        return false;
    }

    private static bool TryParseHostPort(string target, out string host, out int port)
    {
        host = string.Empty;
        port = 0;
        if (string.IsNullOrWhiteSpace(target))
        {
            return false;
        }

        var trimmed = target.Trim();
        if (trimmed.StartsWith('['))
        {
            var close = trimmed.IndexOf(']');
            if (close <= 1 || close + 2 >= trimmed.Length || trimmed[close + 1] != ':')
            {
                return false;
            }

            host = trimmed[1..close];
            return int.TryParse(trimmed[(close + 2)..], NumberStyles.None, CultureInfo.InvariantCulture, out port) &&
                   port is > 0 and <= 65535;
        }

        var colon = trimmed.LastIndexOf(':');
        if (colon <= 0 || colon == trimmed.Length - 1)
        {
            return false;
        }

        host = trimmed[..colon];
        return int.TryParse(trimmed[(colon + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out port) &&
               port is > 0 and <= 65535;
    }

    private static void ValidateTargetUriAndOrigins(Uri uri, IUriSafetyChecker checker, BrowserFetchOptions options)
    {
        checker.ValidateUri(uri);
        if (options.AllowedOrigins.Count > 0)
        {
            var origin = uri.GetLeftPart(UriPartial.Authority);
            var matched = false;
            for (var i = 0; i < options.AllowedOrigins.Count; i++)
            {
                if (string.Equals(origin, options.AllowedOrigins[i].TrimEnd('/'), StringComparison.OrdinalIgnoreCase))
                {
                    matched = true;
                    break;
                }
            }

            if (!matched)
            {
                throw new BrowserTransportException(
                    ErrorCategory.SsrfBlocked,
                    $"Target origin '{origin}' is not in BrowserFetchOptions.AllowedOrigins.");
            }
        }
    }

    private static void ValidateConnectAllowedOrigins(string host, int port, BrowserFetchOptions options)
    {
        if (options.AllowedOrigins.Count == 0)
        {
            return;
        }

        var formattedHost = host.Contains(':', StringComparison.Ordinal) ? $"[{host}]" : host;
        var originWithPort = string.Create(CultureInfo.InvariantCulture, $"https://{formattedHost}:{port}");
        var originDefault = port == 443 ? $"https://{formattedHost}" : originWithPort;

        for (var i = 0; i < options.AllowedOrigins.Count; i++)
        {
            var allowed = options.AllowedOrigins[i].TrimEnd('/');
            if (string.Equals(allowed, originWithPort, StringComparison.OrdinalIgnoreCase) ||
                string.Equals(allowed, originDefault, StringComparison.OrdinalIgnoreCase))
            {
                return;
            }
        }

        throw new BrowserTransportException(
            ErrorCategory.SsrfBlocked,
            $"CONNECT target '{originWithPort}' is not in BrowserFetchOptions.AllowedOrigins.");
    }

    private static Uri ResolveRedirectUri(Uri baseUri, string rawLocation)
    {
        var trimmed = rawLocation.Trim();
        if (trimmed.StartsWith("//", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\/", StringComparison.Ordinal))
        {
            throw new UriSafetyException("Protocol-relative redirect Location header is blocked by SSRF policy.");
        }

        if (Uri.TryCreate(trimmed, UriKind.Absolute, out var absolute))
        {
            return absolute;
        }

        if (Uri.TryCreate(baseUri, trimmed, out var relative))
        {
            return relative;
        }

        throw new UriSafetyException($"Malformed redirect Location '{trimmed}' is blocked by SSRF policy.");
    }

    private static bool HasClassifiedSsrfException(Exception ex)
    {
        Exception? cur = ex;
        while (cur is not null)
        {
            if (cur is IClassifiedCrawlerException { Category: ErrorCategory.SsrfBlocked })
            {
                return true;
            }

            cur = cur.InnerException;
        }

        return false;
    }

    private static ResourceScopeVector WithDomain(ResourceScopeVector baseScope, string host)
    {
        if (string.Equals(host, baseScope.Domain, StringComparison.OrdinalIgnoreCase))
        {
            return baseScope;
        }

        return new ResourceScopeVector(
            tenantId: baseScope.TenantId,
            solutionId: baseScope.SolutionId,
            spiderId: baseScope.SpiderId,
            runId: baseScope.RunId,
            sourceId: baseScope.SourceId,
            domain: host,
            ipAddress: baseScope.IpAddress,
            workerId: baseScope.WorkerId,
            taskClass: baseScope.TaskClass);
    }

    private sealed record ParsedProxyRequest(
        string Method,
        string Target,
        IReadOnlyList<(string Name, string Value)> Headers,
        byte[] BufferedBodyPrefix);

    private sealed class ProxySessionEntry(
        string username,
        byte[] passwordUtf8,
        IUriSafetyChecker checker,
        BrowserFetchOptions options,
        ResourceScopeVector resourceScope,
        Action<string>? onBlocked,
        HttpMessageInvoker outboundInvoker)
    {
        private readonly CancellationTokenSource _sessionCts = new();
        private int _inFlight;
        private int _closing;
        private int _resourcesDisposed;

        public string Username => username;
        public byte[] PasswordUtf8 => passwordUtf8;
        public IUriSafetyChecker Checker => checker;
        public BrowserFetchOptions Options => options;
        public ResourceScopeVector ResourceScope => resourceScope;
        public Action<string>? OnBlocked => onBlocked;
        public HttpMessageInvoker OutboundInvoker => outboundInvoker;
        public CancellationToken CancellationToken => _sessionCts.Token;

        public bool TryEnter()
        {
            if (Volatile.Read(ref _closing) != 0)
            {
                return false;
            }

            Interlocked.Increment(ref _inFlight);
            if (Volatile.Read(ref _closing) != 0)
            {
                Exit();
                return false;
            }

            return true;
        }

        public void Exit()
        {
            if (Interlocked.Decrement(ref _inFlight) == 0 && Volatile.Read(ref _closing) != 0)
            {
                TryDisposeResources();
            }
        }

        public void BeginClose()
        {
            if (Interlocked.Exchange(ref _closing, 1) != 0)
            {
                return;
            }

            try
            {
                _sessionCts.Cancel();
            }
            catch
            {
                // Ignore cancel races.
            }

            if (Volatile.Read(ref _inFlight) == 0)
            {
                TryDisposeResources();
            }
        }

        private void TryDisposeResources()
        {
            if (Interlocked.CompareExchange(ref _resourcesDisposed, 1, 0) == 0)
            {
                outboundInvoker.Dispose();
                _sessionCts.Dispose();
            }
        }
    }
}
