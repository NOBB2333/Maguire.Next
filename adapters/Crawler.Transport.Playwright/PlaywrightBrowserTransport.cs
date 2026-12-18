using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Microsoft.Playwright;

namespace Crawler.Transport.Playwright;

/// <summary>
/// Diagnostic probe result returned by <see cref="PlaywrightBrowserTransport.ProbeBrowserAvailabilityAsync"/>.
/// </summary>
public sealed record BrowserAvailabilityProbeResult(
    bool IsAvailable,
    string? ExecutablePath,
    string Reason);

/// <summary>
/// Explicit, actionable exception thrown when Playwright Chromium binaries are not installed or configured
/// (TECHNICAL-SPEC.md §2.1, §9.2 — never fakes a browser execution).
/// </summary>
public sealed class BrowserBinaryUnavailableException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="BrowserBinaryUnavailableException"/>.</summary>
    public BrowserBinaryUnavailableException()
        : this("Playwright Chromium browser binary is not installed. Run 'pwsh bin/.../playwright.ps1 install chromium' or configure PlaywrightBrowserOptions.ExecutablePath.")
    {
    }

    /// <summary>Initializes a new <see cref="BrowserBinaryUnavailableException"/> with a message.</summary>
    public BrowserBinaryUnavailableException(string message)
        : this(message, executablePath: null, innerException: null)
    {
    }

    /// <summary>Initializes a new <see cref="BrowserBinaryUnavailableException"/> with a message and inner exception.</summary>
    public BrowserBinaryUnavailableException(string message, Exception? innerException)
        : this(message, executablePath: null, innerException: innerException)
    {
    }

    /// <summary>Initializes a <see cref="BrowserBinaryUnavailableException"/> carrying the missing executable path.</summary>
    public BrowserBinaryUnavailableException(string message, string? executablePath, Exception? innerException = null)
        : base(message, innerException)
    {
        ExecutablePath = executablePath;
    }

    /// <summary>Gets the probed executable path that was missing or unexecutable, if known.</summary>
    public string? ExecutablePath { get; }

    /// <inheritdoc />
    public ErrorCategory Category => ErrorCategory.ResourceExhausted;

    /// <inheritdoc />
    public int? StatusCode => null;

    /// <inheritdoc />
    public TimeSpan? RetryAfter => null;
}

/// <summary>
/// Classified transport failure thrown by <see cref="PlaywrightBrowserTransport"/>.
/// </summary>
public sealed class BrowserTransportException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="BrowserTransportException"/>.</summary>
    public BrowserTransportException()
        : this(ErrorCategory.TransientNetwork, "Browser transport operation failed.")
    {
    }

    /// <summary>Initializes a new <see cref="BrowserTransportException"/> with a message.</summary>
    public BrowserTransportException(string message)
        : this(ErrorCategory.TransientNetwork, message)
    {
    }

    /// <summary>Initializes a new <see cref="BrowserTransportException"/> with a message and inner exception.</summary>
    public BrowserTransportException(string message, Exception? innerException)
        : this(ErrorCategory.TransientNetwork, message, innerException: innerException)
    {
    }

    /// <summary>Initializes a classified <see cref="BrowserTransportException"/>.</summary>
    public BrowserTransportException(
        ErrorCategory category,
        string message,
        int? statusCode = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        Category = category;
        StatusCode = statusCode;
    }

    /// <inheritdoc />
    public ErrorCategory Category { get; }

    /// <inheritdoc />
    public int? StatusCode { get; }

    /// <inheritdoc />
    public TimeSpan? RetryAfter => null;
}

/// <summary>
/// Isolated headless browser transport built on <c>Microsoft.Playwright</c> enforcing bounded context pooling
/// (<see cref="PlaywrightBrowserOptions.MaxConcurrentContexts"/>), <see cref="IResourceGovernor"/> admission
/// (<see cref="ResourceKind.BrowserSlot"/> + <see cref="ResourceKind.BufferedBytes"/> + per-request
/// <see cref="ResourceKind.RequestRate"/> via <see cref="PlaywrightEgressProxy"/>), explicit Chromium availability
/// probing, embedded loopback DNS-rebinding &amp; redirect-validating HTTP/CONNECT proxy, blocked ServiceWorkers &amp;
/// WebSockets, per-request <c>RouteAsync</c> SSRF interception, navigation + overall deadlines, hard
/// <c>MaxResponseBytes</c> cap (with pre-body <c>Content-Length</c> check), and unified single-owner
/// <see cref="CrawlResponse"/> output (TECHNICAL-SPEC.md §9.2, §13.3, R12).
/// </summary>
public sealed class PlaywrightBrowserTransport : IBrowserTransport, ITransport
{
    private readonly IResourceGovernor _resourceGovernor;
    private readonly IUriSafetyChecker _uriSafetyChecker;
    private readonly PlaywrightBrowserOptions _options;
    private readonly SemaphoreSlim _contextPool;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);

    private IPlaywright? _playwright;
    private IBrowser? _browser;
    private PlaywrightEgressProxy? _egressProxy;
    private long _activeContexts;
    private long _peakConcurrentContexts;
    private long _blockedSubresourceCount;
    private int _inFlightPoolUsers;
    private int _contextPoolDisposed;
    private int _disposed;

    /// <summary>Initializes a <see cref="PlaywrightBrowserTransport"/>.</summary>
    public PlaywrightBrowserTransport(
        IResourceGovernor resourceGovernor,
        IUriSafetyChecker? uriSafetyChecker = null,
        PlaywrightBrowserOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        _resourceGovernor = resourceGovernor;
        _uriSafetyChecker = uriSafetyChecker ?? StrictDefaultUriSafetyChecker.Instance;
        _options = options ?? new PlaywrightBrowserOptions();
        _options.Validate();
        _contextPool = new SemaphoreSlim(_options.MaxConcurrentContexts, _options.MaxConcurrentContexts);
    }

    /// <inheritdoc />
    public string TransportId => _options.TransportId;

    /// <inheritdoc />
    public TransportCapabilities Capabilities =>
        TransportCapabilities.BrowserRendering |
        TransportCapabilities.Http11 |
        TransportCapabilities.Http2;

    /// <summary>Gets the current number of active in-flight browser contexts.</summary>
    public long ActiveContexts => Volatile.Read(ref _activeContexts);

    /// <summary>Gets the peak observed concurrent browser contexts.</summary>
    public long PeakConcurrentContexts => Volatile.Read(ref _peakConcurrentContexts);

    /// <summary>Gets the cumulative count of subresource, WebSocket, or redirect requests blocked by SSRF policy.</summary>
    public long BlockedSubresourceCount => Volatile.Read(ref _blockedSubresourceCount);

    /// <summary>
    /// Lazily starts and returns the embedded loopback validating egress proxy backing browser contexts (WP05-03).
    /// </summary>
    public async ValueTask<PlaywrightEgressProxy> GetOrStartEgressProxyAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Volatile.Read(ref _egressProxy) is { } existing)
        {
            return existing;
        }

        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (Volatile.Read(ref _egressProxy) is { } alreadyStarted)
            {
                return alreadyStarted;
            }

            var proxy = new PlaywrightEgressProxy(_resourceGovernor, _options.DnsResolver);
            Volatile.Write(ref _egressProxy, proxy);
            return proxy;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <summary>
    /// Probes whether the Chromium browser executable is installed and available on disk without launching a fake run.
    /// </summary>
    public async ValueTask<BrowserAvailabilityProbeResult> ProbeBrowserAvailabilityAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        if (!string.IsNullOrWhiteSpace(_options.ExecutablePath))
        {
            var fullPath = Path.GetFullPath(_options.ExecutablePath);
            if (File.Exists(fullPath))
            {
                return new BrowserAvailabilityProbeResult(
                    IsAvailable: true,
                    ExecutablePath: fullPath,
                    Reason: "Configured Chromium executable path exists.");
            }

            return new BrowserAvailabilityProbeResult(
                IsAvailable: false,
                ExecutablePath: fullPath,
                Reason: $"Configured Playwright Chromium executable was not found at '{fullPath}'. Install Chromium via 'playwright install chromium' or set a valid ExecutablePath.");
        }

        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                _playwright ??= await Microsoft.Playwright.Playwright.CreateAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                return new BrowserAvailabilityProbeResult(
                    IsAvailable: false,
                    ExecutablePath: null,
                    Reason: $"Failed to initialize Playwright driver: {ex.Message}. Run 'playwright install chromium'.");
            }

            var execPath = _playwright.Chromium.ExecutablePath;
            if (!string.IsNullOrWhiteSpace(execPath) && File.Exists(execPath))
            {
                return new BrowserAvailabilityProbeResult(
                    IsAvailable: true,
                    ExecutablePath: execPath,
                    Reason: "Playwright managed Chromium binary is installed.");
            }

            return new BrowserAvailabilityProbeResult(
                IsAvailable: false,
                ExecutablePath: execPath,
                Reason: $"Playwright Chromium binary is not installed at '{execPath ?? "<unknown>"}'. Run 'playwright install chromium' before enabling browser transport.");
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <summary>
    /// Verifies that the Chromium browser binary is available, throwing <see cref="BrowserBinaryUnavailableException"/> if missing.
    /// </summary>
    public async ValueTask EnsureBrowserInstalledAsync(CancellationToken ct = default)
    {
        var probe = await ProbeBrowserAvailabilityAsync(ct).ConfigureAwait(false);
        if (!probe.IsAvailable)
        {
            throw new BrowserBinaryUnavailableException(probe.Reason, probe.ExecutablePath);
        }
    }

    /// <inheritdoc />
    public async ValueTask<CrawlResponse> FetchAsync(BrowserFetchRequest request, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        var effectiveChecker = request.SsrfCheck ?? _uriSafetyChecker;
        var startTs = Stopwatch.GetTimestamp();

        // 1. Validate initial navigation URI & AllowedOrigins BEFORE acquiring browser slots or launching Chromium!
        ValidateNavigationUri(request.Uri, effectiveChecker, request.Options);

        using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadlineCts.CancelAfter(request.Options.OverallDeadline);

        // 2. Atomically acquire governed BrowserSlot + BufferedBytes permits;
        //    RequestRate(1) is metered strictly per physical outbound request/subresource inside PlaywrightEgressProxy (WP05-03)!
        var admissionStartTs = Stopwatch.GetTimestamp();
        var reservationRequests = new ResourceReservationRequest[]
        {
            new(request.ResourceScope, ResourceKind.BrowserSlot, quantity: 1, timeout: request.Options.OverallDeadline),
            new(request.ResourceScope, ResourceKind.BufferedBytes, quantity: _options.PerContextMemoryBudgetBytes, timeout: request.Options.OverallDeadline),
        };

        var permits = await _resourceGovernor.AcquireAllAsync(reservationRequests, ct).ConfigureAwait(false);
        var contextPoolAcquired = false;
        var poolUserRegistered = TryRegisterPoolUser();
        if (!poolUserRegistered)
        {
            await ReleasePermitsQuietlyAsync(permits).ConfigureAwait(false);
            throw new ObjectDisposedException(nameof(PlaywrightBrowserTransport));
        }

        try
        {
            try
            {
                await _contextPool.WaitAsync(deadlineCts.Token).ConfigureAwait(false);
                contextPoolAcquired = true;
            }
            catch (OperationCanceledException ex) when (!ct.IsCancellationRequested)
            {
                throw new BrowserTransportException(
                    ErrorCategory.Timeout,
                    $"Overall deadline ({request.Options.OverallDeadline.TotalMilliseconds:F0} ms) exceeded waiting for bounded browser context pool.",
                    innerException: ex);
            }

            var currentActive = Interlocked.Increment(ref _activeContexts);
            UpdatePeak(ref _peakConcurrentContexts, currentActive);

            try
            {
                var admissionWait = Stopwatch.GetElapsedTime(admissionStartTs);
                var browser = await GetOrLaunchBrowserAsync(deadlineCts.Token).ConfigureAwait(false);
                var egressProxy = await GetOrStartEgressProxyAsync(deadlineCts.Token).ConfigureAwait(false);

                var mainFrameSsrfBlocked = 0;
                var blockedSubresources = new ConcurrentQueue<string>();

                // WP05-03: Register isolated per-context loopback proxy credentials + policy!
                using var proxySession = egressProxy.RegisterSession(
                    effectiveChecker,
                    request.Options,
                    request.ResourceScope,
                    onBlocked: blockedUrl =>
                    {
                        Interlocked.Increment(ref _blockedSubresourceCount);
                        blockedSubresources.Enqueue(blockedUrl);
                    });

                var contextOptions = new BrowserNewContextOptions
                {
                    IgnoreHTTPSErrors = false,
                    ServiceWorkers = ServiceWorkerPolicy.Block,
                    Proxy = new Proxy
                    {
                        Server = proxySession.ProxyUri.AbsoluteUri,
                        Username = proxySession.Username,
                        Password = proxySession.Password,
                    },
                };

                if (request.ExtraHeaders.Count > 0)
                {
                    var hdrs = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                    for (var i = 0; i < request.ExtraHeaders.Count; i++)
                    {
                        hdrs[request.ExtraHeaders[i].Key] = request.ExtraHeaders[i].Value;
                    }

                    contextOptions.ExtraHTTPHeaders = hdrs;
                }

                IBrowserContext? context = null;
                IPage? page = null;

                try
                {
                    context = await browser.NewContextAsync(contextOptions).ConfigureAwait(false);

                    // 3a. Fail-closed WebSocket interception (WP05-03): block unauthorized WebSockets before handshake!
                    await context.RouteWebSocketAsync("**/*", ws =>
                    {
                        Interlocked.Increment(ref _blockedSubresourceCount);
                        blockedSubresources.Enqueue(ws.Url);
                        _ = ws.CloseAsync();
                    }).ConfigureAwait(false);

                    // 3b. Per-context SSRF RouteAsync interceptor covering navigations and subresources (defense-in-depth with egress proxy)!
                    await context.RouteAsync("**/*", async route =>
                    {
                        var reqUrl = route.Request.Url;
                        if (!TryValidateRouteUrl(reqUrl, effectiveChecker, request.Options, out var denyReason))
                        {
                            Interlocked.Increment(ref _blockedSubresourceCount);
                            blockedSubresources.Enqueue(reqUrl);
                            if (route.Request.IsNavigationRequest && route.Request.Frame == page?.MainFrame)
                            {
                                Volatile.Write(ref mainFrameSsrfBlocked, 1);
                            }

                            try
                            {
                                await route.AbortAsync("blockedbyclient").ConfigureAwait(false);
                            }
                            catch (PlaywrightException)
                            {
                                // Route or context may already be closing.
                            }

                            _ = denyReason;
                            return;
                        }

                        try
                        {
                            await route.ContinueAsync().ConfigureAwait(false);
                        }
                        catch (PlaywrightException)
                        {
                            // Page/context closed concurrently.
                        }
                    }).ConfigureAwait(false);

                    page = await context.NewPageAsync().ConfigureAwait(false);

                    var navStartTs = Stopwatch.GetTimestamp();
                    IResponse? navResponse;
                    try
                    {
                        var navTimeoutMs = (float)Math.Min(
                            request.Options.NavigationTimeout.TotalMilliseconds,
                            request.Options.OverallDeadline.TotalMilliseconds);

                        var gotoTask = page.GotoAsync(
                            request.Uri.AbsoluteUri,
                            new PageGotoOptions
                            {
                                Timeout = navTimeoutMs,
                                WaitUntil = MapWaitUntil(request.Options.WaitUntil),
                            });

                        navResponse = await gotoTask.WaitAsync(deadlineCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (OperationCanceledException ex)
                    {
                        throw new BrowserTransportException(
                            ErrorCategory.Timeout,
                            $"Browser overall deadline ({request.Options.OverallDeadline.TotalMilliseconds:F0} ms) exceeded during navigation.",
                            innerException: ex);
                    }
                    catch (TimeoutException ex)
                    {
                        throw new BrowserTransportException(
                            ErrorCategory.Timeout,
                            $"Browser navigation timeout ({request.Options.NavigationTimeout.TotalMilliseconds:F0} ms) exceeded.",
                            innerException: ex);
                    }
                    catch (PlaywrightException ex)
                    {
                        if (Volatile.Read(ref mainFrameSsrfBlocked) != 0)
                        {
                            throw new BrowserTransportException(
                                ErrorCategory.SsrfBlocked,
                                "Browser navigation or redirect target was blocked by SSRF policy.",
                                innerException: ex);
                        }

                        throw new BrowserTransportException(
                            ErrorCategory.TransientNetwork,
                            $"Browser navigation failed: {ex.Message}",
                            innerException: ex);
                    }

                    if (Volatile.Read(ref mainFrameSsrfBlocked) != 0)
                    {
                        throw new BrowserTransportException(
                            ErrorCategory.SsrfBlocked,
                            "Browser navigation or redirect target was blocked by SSRF policy.");
                    }

                    // If our embedded egress proxy blocked a main-frame redirect/DNS-rebinding hop with X-Crawler-Ssrf-Blocked, classify as SsrfBlocked!
                    Dictionary<string, string>? allHeaders = null;
                    if (navResponse is not null)
                    {
                        allHeaders = await navResponse.AllHeadersAsync().WaitAsync(deadlineCts.Token).ConfigureAwait(false);
                        if (navResponse.Status == 403 &&
                            HasHeaderIgnoreCase(allHeaders, "x-crawler-ssrf-blocked"))
                        {
                            throw new BrowserTransportException(
                                ErrorCategory.SsrfBlocked,
                                "Browser navigation redirect or resolved address was blocked by egress proxy SSRF policy.");
                        }

                        // WP05-13: Enforce Content-Length <= MaxResponseBytes BEFORE calling BodyAsync()!
                        if (TryGetHeaderIgnoreCase(allHeaders, "content-length", out var rawCl) &&
                            long.TryParse(rawCl, NumberStyles.None, CultureInfo.InvariantCulture, out var declaredLen) &&
                            declaredLen > request.Options.MaxResponseBytes)
                        {
                            throw new BrowserTransportException(
                                ErrorCategory.ResourceExhausted,
                                string.Create(
                                    CultureInfo.InvariantCulture,
                                    $"Browser response Content-Length ({declaredLen} bytes) exceeded MaxResponseBytes ({request.Options.MaxResponseBytes} bytes)."));
                        }
                    }

                    var connectAndHeaders = Stopwatch.GetElapsedTime(navStartTs);
                    var bodyStartTs = Stopwatch.GetTimestamp();

                    var finalUrlString = !string.IsNullOrWhiteSpace(page.Url) ? page.Url : request.Uri.AbsoluteUri;
                    var finalUri = Uri.TryCreate(finalUrlString, UriKind.Absolute, out var parsedFinal)
                        ? parsedFinal
                        : request.Uri;

                    // Re-verify final landed URL against SSRF & AllowedOrigins!
                    ValidateNavigationUri(finalUri, effectiveChecker, request.Options);

                    byte[] payloadBytes;
                    string mediaType;
                    if (request.Options.CaptureRenderedHtml)
                    {
                        var html = await page.ContentAsync().WaitAsync(deadlineCts.Token).ConfigureAwait(false);
                        payloadBytes = Encoding.UTF8.GetBytes(html);
                        mediaType = "text/html";
                    }
                    else if (navResponse is not null)
                    {
                        payloadBytes = await navResponse.BodyAsync().WaitAsync(deadlineCts.Token).ConfigureAwait(false);
                        mediaType = "application/octet-stream";
                    }
                    else
                    {
                        payloadBytes = [];
                        mediaType = "text/html";
                    }

                    if (payloadBytes.Length > request.Options.MaxResponseBytes)
                    {
                        throw new BrowserTransportException(
                            ErrorCategory.ResourceExhausted,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Browser response size ({payloadBytes.Length} bytes) exceeded MaxResponseBytes ({request.Options.MaxResponseBytes} bytes)."));
                    }

                    var responseHeaders = new List<KeyValuePair<string, string>>();
                    if (allHeaders is not null)
                    {
                        foreach (var kvp in allHeaders)
                        {
                            responseHeaders.Add(new KeyValuePair<string, string>(kvp.Key, kvp.Value));
                            if (string.Equals(kvp.Key, "content-type", StringComparison.OrdinalIgnoreCase))
                            {
                                var semi = kvp.Value.IndexOf(';');
                                var parsedMedia = semi >= 0 ? kvp.Value[..semi].Trim() : kvp.Value.Trim();
                                if (!string.IsNullOrWhiteSpace(parsedMedia))
                                {
                                    mediaType = parsedMedia;
                                }
                            }
                        }
                    }

                    if (!blockedSubresources.IsEmpty)
                    {
                        responseHeaders.Add(new KeyValuePair<string, string>(
                            "X-Crawler-Blocked-Subresources",
                            blockedSubresources.Count.ToString(CultureInfo.InvariantCulture)));
                    }

                    var statusCode = navResponse?.Status is >= 100 and <= 599 ? navResponse.Status : 200;
                    var timings = new TransportTimings(
                        admissionWait,
                        connectAndHeaders,
                        Stopwatch.GetElapsedTime(bodyStartTs),
                        Stopwatch.GetElapsedTime(startTs));

                    var metadata = new TransportMetadata(
                        statusCode: statusCode,
                        finalUri: finalUri,
                        protocolVersion: "1.1",
                        mediaType: mediaType,
                        characterSet: "utf-8",
                        contentLength: payloadBytes.Length,
                        headers: responseHeaders,
                        timings: timings);

                    ResponseBody body;
                    if (payloadBytes.Length == 0)
                    {
                        body = new EmptyResponseBody();
                    }
                    else
                    {
                        var rented = ArrayPool<byte>.Shared.Rent(payloadBytes.Length);
                        payloadBytes.CopyTo(rented, 0);
                        var owner = new PooledByteOwner(rented);
                        body = new BufferedResponseBody(owner, payloadBytes.Length, rented.Length, clearOnDispose: false);
                    }

                    return new CrawlResponse(metadata, body);
                }
                finally
                {
                    if (page is not null)
                    {
                        try
                        {
                            await page.CloseAsync().ConfigureAwait(false);
                        }
                        catch
                        {
                            // Best-effort page teardown.
                        }
                    }

                    if (context is not null)
                    {
                        try
                        {
                            await context.CloseAsync().ConfigureAwait(false);
                        }
                        catch
                        {
                            // Best-effort context teardown.
                        }
                    }
                }
            }
            finally
            {
                Interlocked.Decrement(ref _activeContexts);
            }
        }
        finally
        {
            if (contextPoolAcquired)
            {
                _contextPool.Release();
            }

            UnregisterPoolUser();
            await ReleasePermitsQuietlyAsync(permits).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public ValueTask<CrawlResponse> SendAsync(
        PreparedRequest request,
        TransportContext context,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // WP05-13: Reject non-GET or body-bearing requests cleanly — headless navigation supports GET only!
        if (!string.Equals(request.Method, "GET", StringComparison.OrdinalIgnoreCase))
        {
            throw new BrowserTransportException(
                ErrorCategory.PermanentClient4xx,
                $"PlaywrightBrowserTransport supports only HTTP GET navigations; received method '{request.Method}'.");
        }

        if (!request.BodyBytes.IsEmpty || request.BodyStream is not null)
        {
            throw new BrowserTransportException(
                ErrorCategory.PermanentClient4xx,
                "PlaywrightBrowserTransport does not support request bodies on browser navigation requests.");
        }

        var maxBytes = context.MaxBufferedBytes > 0
            ? Math.Min(context.MaxBufferedBytes, _options.DefaultMaxResponseBytes)
            : _options.DefaultMaxResponseBytes;

        var fetchRequest = new BrowserFetchRequest(
            uri: request.Uri,
            tenantId: context.TenantId,
            sourceId: request.SourceId,
            resourceScope: new ResourceScopeVector(
                tenantId: context.TenantId,
                runId: context.RunId,
                sourceId: request.SourceId,
                domain: request.Uri.IsAbsoluteUri ? request.Uri.IdnHost : null,
                taskClass: "browser"),
            options: new BrowserFetchOptions(
                navigationTimeout: request.HeadersTimeout > _options.DefaultNavigationTimeout ? _options.DefaultNavigationTimeout : request.HeadersTimeout,
                overallDeadline: request.OverallDeadline,
                maxResponseBytes: maxBytes),
            extraHeaders: request.Headers);

        return FetchAsync(fetchRequest, ct);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _lifecycleGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var proxy = Interlocked.Exchange(ref _egressProxy, null);
            if (proxy is not null)
            {
                try
                {
                    await proxy.DisposeAsync().ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort egress proxy shutdown.
                }
            }

            var browser = Interlocked.Exchange(ref _browser, null);
            if (browser is not null)
            {
                try
                {
                    await browser.CloseAsync().ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort browser shutdown.
                }
            }

            if (_playwright is not null)
            {
                _playwright.Dispose();
                _playwright = null;
            }
        }
        finally
        {
            _lifecycleGate.Release();

            // WP05-21: Do NOT manually dispose _lifecycleGate while concurrent callers may still be waiting on it
            // (AvailableWaitHandle is never accessed, so SemaphoreSlim holds zero kernel wait handles).
            // WP05-13: Only dispose _contextPool when zero active callers remain (last active caller disposes it safely!).
            TryDisposeContextPoolIfIdle();
        }
    }

    private bool TryRegisterPoolUser()
    {
        Interlocked.Increment(ref _inFlightPoolUsers);
        if (Volatile.Read(ref _disposed) != 0)
        {
            UnregisterPoolUser();
            return false;
        }

        return true;
    }

    private void UnregisterPoolUser()
    {
        if (Interlocked.Decrement(ref _inFlightPoolUsers) == 0 && Volatile.Read(ref _disposed) != 0)
        {
            TryDisposeContextPoolIfIdle();
        }
    }

    private void TryDisposeContextPoolIfIdle()
    {
        if (Volatile.Read(ref _inFlightPoolUsers) == 0 &&
            Interlocked.CompareExchange(ref _contextPoolDisposed, 1, 0) == 0)
        {
            _contextPool.Dispose();
        }
    }

    private async ValueTask<IBrowser> GetOrLaunchBrowserAsync(CancellationToken ct)
    {
        // WP05-13: Volatile read prevents torn/stale visibility across threads.
        if (Volatile.Read(ref _browser) is { IsConnected: true } existing)
        {
            return existing;
        }

        await EnsureBrowserInstalledAsync(ct).ConfigureAwait(false);

        await _lifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (Volatile.Read(ref _browser) is { IsConnected: true } alreadyLaunched)
            {
                return alreadyLaunched;
            }

            _playwright ??= await Microsoft.Playwright.Playwright.CreateAsync().ConfigureAwait(false);

            var launchOptions = BuildChromiumLaunchOptions(_options);

            try
            {
                var launched = await _playwright.Chromium.LaunchAsync(launchOptions).WaitAsync(ct).ConfigureAwait(false);
                Volatile.Write(ref _browser, launched);
                return launched;
            }
            catch (PlaywrightException ex) when (IsMissingBrowserError(ex))
            {
                throw new BrowserBinaryUnavailableException(
                    $"Playwright Chromium binary is unavailable: {ex.Message}",
                    _options.ExecutablePath ?? _playwright.Chromium.ExecutablePath,
                    ex);
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <summary>
    /// Builds <see cref="BrowserTypeLaunchOptions"/> for Chromium with the required <c>"per-context"</c> proxy sentinel
    /// so Windows Chromium honors per-context <see cref="BrowserNewContextOptions.Proxy"/> (WP05-16).
    /// </summary>
    internal static BrowserTypeLaunchOptions BuildChromiumLaunchOptions(PlaywrightBrowserOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var launchOptions = new BrowserTypeLaunchOptions
        {
            Headless = options.Headless,
            Timeout = (float)options.LaunchTimeout.TotalMilliseconds,
            Args = options.LaunchArgs,
            Proxy = new Proxy { Server = "per-context" },
        };

        if (!string.IsNullOrWhiteSpace(options.ExecutablePath))
        {
            launchOptions.ExecutablePath = Path.GetFullPath(options.ExecutablePath);
        }

        return launchOptions;
    }

    private static async ValueTask ReleasePermitsQuietlyAsync(IReadOnlyList<IResourcePermit> permits)
    {
        for (var i = permits.Count - 1; i >= 0; i--)
        {
            try
            {
                await permits[i].DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Never mask original exception while releasing remaining permits.
            }
        }
    }

    private static bool HasHeaderIgnoreCase(IDictionary<string, string> headers, string name) =>
        TryGetHeaderIgnoreCase(headers, name, out _);

    private static bool TryGetHeaderIgnoreCase(IDictionary<string, string> headers, string name, out string value)
    {
        foreach (var kvp in headers)
        {
            if (string.Equals(kvp.Key, name, StringComparison.OrdinalIgnoreCase))
            {
                value = kvp.Value;
                return true;
            }
        }

        value = string.Empty;
        return false;
    }

    private static void ValidateNavigationUri(
        Uri uri,
        IUriSafetyChecker checker,
        BrowserFetchOptions options)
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

    private static bool TryValidateRouteUrl(
        string rawUrl,
        IUriSafetyChecker checker,
        BrowserFetchOptions options,
        out string? reason)
    {
        reason = null;
        if (string.IsNullOrWhiteSpace(rawUrl))
        {
            reason = "Empty route URL.";
            return false;
        }

        if (string.Equals(rawUrl, "about:blank", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (!Uri.TryCreate(rawUrl, UriKind.Absolute, out var uri))
        {
            reason = "Malformed route URI.";
            return false;
        }

        if (options.BlockNonHttpSubresources &&
            !string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            reason = $"Non-HTTP(S) scheme '{uri.Scheme}' blocked.";
            return false;
        }

        try
        {
            ValidateNavigationUri(uri, checker, options);
            return true;
        }
        catch (Exception ex)
        {
            reason = ex.Message;
            return false;
        }
    }

    private static WaitUntilState MapWaitUntil(BrowserWaitUntil waitUntil) => waitUntil switch
    {
        BrowserWaitUntil.DomContentLoaded => WaitUntilState.DOMContentLoaded,
        BrowserWaitUntil.Load => WaitUntilState.Load,
        BrowserWaitUntil.NetworkIdle => WaitUntilState.NetworkIdle,
        BrowserWaitUntil.Commit => WaitUntilState.Commit,
        _ => WaitUntilState.Load,
    };

    private static bool IsMissingBrowserError(PlaywrightException ex) =>
        ex.Message.Contains("Executable doesn't exist", StringComparison.OrdinalIgnoreCase) ||
        ex.Message.Contains("playwright install", StringComparison.OrdinalIgnoreCase) ||
        ex.Message.Contains("Failed to launch", StringComparison.OrdinalIgnoreCase);

    private static void UpdatePeak(ref long peakLocation, long candidate)
    {
        while (true)
        {
            var current = Volatile.Read(ref peakLocation);
            if (candidate <= current)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref peakLocation, candidate, current) == current)
            {
                return;
            }
        }
    }

    private sealed class PooledByteOwner(byte[] buffer) : IMemoryOwner<byte>
    {
        private byte[]? _buffer = buffer;

        public Memory<byte> Memory => _buffer ?? throw new ObjectDisposedException(nameof(PooledByteOwner));

        public void Dispose()
        {
            var buf = Interlocked.Exchange(ref _buffer, null);
            if (buf is not null)
            {
                ArrayPool<byte>.Shared.Return(buf, clearArray: false);
            }
        }
    }
}
