using System.Buffers;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Security.Cryptography;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Downloader;

namespace Crawler.Transport.Downloader;

/// <summary>
/// Typed failure thrown by <see cref="BezzadDownloaderTransportAdapter"/> implementing <see cref="IClassifiedCrawlerException"/>.
/// </summary>
public sealed class DownloaderAdapterException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="DownloaderAdapterException"/>.</summary>
    public DownloaderAdapterException()
        : this(ErrorCategory.TransientNetwork, "Downloader adapter failed.")
    {
    }

    /// <summary>Initializes a new <see cref="DownloaderAdapterException"/> with a message.</summary>
    public DownloaderAdapterException(string message)
        : this(ErrorCategory.TransientNetwork, message)
    {
    }

    /// <summary>Initializes a new <see cref="DownloaderAdapterException"/> with a message and inner exception.</summary>
    public DownloaderAdapterException(string message, Exception? innerException)
        : this(ErrorCategory.TransientNetwork, message, innerException: innerException)
    {
    }

    /// <summary>Initializes a classified <see cref="DownloaderAdapterException"/>.</summary>
    public DownloaderAdapterException(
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
/// Optional chunked download transport adapter wrapping <c>bezzad/Downloader</c> (<see cref="DownloadService"/>)
/// strictly under <see cref="IResourceGovernor"/> and <see cref="IUriSafetyChecker"/> (TECHNICAL-SPEC.md §9.2).
/// Enforces DNS-rebinding-safe <see cref="SocketsHttpHandler.ConnectCallback"/> IP validation, hop-by-hop redirect SSRF
/// validation with sensitive header stripping (<c>Authorization</c>/<c>Cookie</c>/<c>Proxy-Authorization</c>),
/// exact per-physical-request <see cref="ResourceKind.RequestRate"/> metering (1:1 with outbound HTTP calls),
/// <c>Accept-Encoding: identity</c> enforcement, cumulative streaming <c>MaxBytes</c> protection, strong ETag consistency
/// across <c>206</c> chunks, bounded chunk parallelism, cancellation propagation, and guaranteed permit release in <c>finally</c>.
/// </summary>
public sealed class BezzadDownloaderTransportAdapter : IAssetDownloadTransport
{
    private readonly IResourceGovernor _resourceGovernor;
    private readonly IUriSafetyChecker _uriSafetyChecker;
    private readonly DownloaderAdapterOptions _options;

    /// <summary>Initializes a <see cref="BezzadDownloaderTransportAdapter"/>.</summary>
    public BezzadDownloaderTransportAdapter(
        IResourceGovernor resourceGovernor,
        IUriSafetyChecker? uriSafetyChecker = null,
        DownloaderAdapterOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        _resourceGovernor = resourceGovernor;
        _uriSafetyChecker = uriSafetyChecker ?? StrictDefaultUriSafetyChecker.Instance;
        _options = options ?? new DownloaderAdapterOptions();
        _options.Validate();
    }

    /// <inheritdoc />
    public string AdapterId => _options.AdapterId;

    /// <summary>Computes the clamped chunk count for a requested value (pure helper exposed for deterministic testing).</summary>
    public int ClampChunkCount(int? requestedChunks) =>
        Math.Clamp(requestedChunks ?? _options.DefaultChunks, 1, _options.MaxChunks);

    /// <inheritdoc />
    public async ValueTask<AssetDownloadTransportResult> DownloadToFileAsync(
        AssetDownloadTransportRequest request,
        string destinationFilePath,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(destinationFilePath);
        ct.ThrowIfCancellationRequested();

        // 1. Fail-closed SSRF validation BEFORE reserving permits or launching Downloader!
        _uriSafetyChecker.ValidateUri(request.Uri);

        var effectiveChunks = ClampChunkCount(request.RequestedChunks);
        var reservedMemoryBytes = Math.Min(
            _options.MaxMemoryBufferBytes,
            Math.Max((long)_options.BufferBlockSizeBytes, effectiveChunks * (long)_options.BufferBlockSizeBytes * 4));

        // 2. Atomically reserve bounded FileSlot + RequestConcurrency + BufferedBytes up front;
        //    RequestRate(1) is metered strictly per physical HTTP request inside SsrfValidatingRedirectHandler (WP05-04)!
        var reservationRequests = new ResourceReservationRequest[]
        {
            new(request.ResourceScope, ResourceKind.FileSlot, quantity: 1, timeout: request.Timeout),
            new(request.ResourceScope, ResourceKind.RequestConcurrency, quantity: effectiveChunks, timeout: request.Timeout),
            new(request.ResourceScope, ResourceKind.BufferedBytes, quantity: reservedMemoryBytes, timeout: request.Timeout),
        };

        var permits = await _resourceGovernor.AcquireAllAsync(reservationRequests, ct).ConfigureAwait(false);
        var succeeded = false;

        try
        {
            var destDir = Path.GetDirectoryName(Path.GetFullPath(destinationFilePath));
            if (!string.IsNullOrEmpty(destDir))
            {
                Directory.CreateDirectory(destDir);
            }

            var requestHeaders = new WebHeaderCollection();
            for (var i = 0; i < request.Headers.Count; i++)
            {
                if (string.Equals(request.Headers[i].Key, "Accept-Encoding", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                requestHeaders[request.Headers[i].Key] = request.Headers[i].Value;
            }

            requestHeaders["Accept-Encoding"] = "identity";

            var timeoutMs = (int)Math.Clamp(request.Timeout.TotalMilliseconds, 1_000, int.MaxValue);
            var blockTimeoutMs = (int)Math.Clamp(_options.BlockTimeout.TotalMilliseconds, 1_000, timeoutMs);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(request.Timeout);

            var consistencyState = new DownloadConsistencyState(request.Uri);
            DownloadService? activeService = null;
            consistencyState.OnFatalErrorRecorded += () =>
            {
                try
                {
                    var svc = Volatile.Read(ref activeService);
                    if (svc is not null)
                    {
                        _ = svc.CancelTaskAsync();
                    }
                }
                catch
                {
                    // Best-effort abort of remaining chunk workers upon fatal violation.
                }
            };

            var config = new DownloadConfiguration
            {
                ChunkCount = effectiveChunks,
                ParallelDownload = effectiveChunks > 1,
                ParallelCount = effectiveChunks,
                BufferBlockSize = _options.BufferBlockSizeBytes,
                MaximumMemoryBufferBytes = reservedMemoryBytes,
                MaximumBytesPerSecond = _options.MaximumBytesPerSecond,
                MinimumSizeOfChunking = _options.MinimumSizeOfChunking,
                MinimumChunkSize = _options.MinimumChunkSize,
                BlockTimeout = blockTimeoutMs,
                HttpClientTimeout = timeoutMs,
                MaxTryAgainOnFailure = _options.MaxRetries,
                ClearPackageOnCompletionWithFailure = true,
                FileExistPolicy = FileExistPolicy.Delete,
                CheckDiskSizeBeforeDownload = false,
                EnableAutoResumeDownload = false,
                RequestConfiguration = new RequestConfiguration
                {
                    Headers = requestHeaders,
                    AllowAutoRedirect = false,
                    AutomaticDecompression = DecompressionMethods.None,
                    KeepAlive = true,
                    ConnectTimeout = timeoutMs,
                },
                CustomHttpMessageHandlerFactory = () =>
                    new SsrfValidatingRedirectHandler(
                        _uriSafetyChecker,
                        _resourceGovernor,
                        request.ResourceScope,
                        request.Timeout,
                        _options.MaxRedirects,
                        request.MaxBytes,
                        _options.DnsResolver,
                        consistencyState),
            };

            Exception? completedError = null;
            var completedCancelled = false;

            await using var service = new DownloadService(config);
            Volatile.Write(ref activeService, service);

            service.DownloadFileCompleted += (_, args) =>
            {
                if (args.Error is not null)
                {
                    Volatile.Write(ref completedError, args.Error);
                }

                if (args.Cancelled)
                {
                    Volatile.Write(ref completedCancelled, true);
                }
            };

            using var cancelReg = timeoutCts.Token.Register(() =>
            {
                try
                {
                    _ = service.CancelTaskAsync();
                }
                catch
                {
                    // Best-effort cancellation dispatch into Downloader.
                }
            });

            try
            {
                await service.DownloadFileTaskAsync(request.Uri.AbsoluteUri, destinationFilePath, timeoutCts.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested)
            {
                consistencyState.ThrowIfFatal();
                throw new DownloaderAdapterException(
                    ErrorCategory.Timeout,
                    $"Downloader adapter exceeded timeout ({request.Timeout.TotalMilliseconds:F0} ms).",
                    innerException: ex);
            }
            catch (Exception ex)
            {
                consistencyState.ThrowIfFatal();
                if (TryFindClassifiedException(ex) is { } classified)
                {
                    throw classified;
                }

                throw new DownloaderAdapterException(
                    ErrorCategory.TransientNetwork,
                    $"Downloader adapter failed: {ex.Message}",
                    innerException: ex);
            }

            // Surface any fatal SSRF / MaxBytes / Content-Encoding / Rotating-ETag violation BEFORE checking cancellation!
            consistencyState.ThrowIfFatal();

            if (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }

            if (timeoutCts.IsCancellationRequested)
            {
                throw new DownloaderAdapterException(
                    ErrorCategory.Timeout,
                    $"Downloader adapter exceeded timeout ({request.Timeout.TotalMilliseconds:F0} ms).");
            }

            var capturedError = Volatile.Read(ref completedError);
            if (capturedError is not null)
            {
                if (TryFindClassifiedException(capturedError) is { } classified)
                {
                    throw classified;
                }

                throw new DownloaderAdapterException(
                    ErrorCategory.TransientNetwork,
                    $"Downloader adapter completed with error: {capturedError.Message}",
                    innerException: capturedError);
            }

            if (Volatile.Read(ref completedCancelled) || service.IsCancelled)
            {
                throw new OperationCanceledException("Downloader adapter task was cancelled.");
            }

            if (service.Status != DownloadStatus.Completed || !File.Exists(destinationFilePath))
            {
                throw new DownloaderAdapterException(
                    ErrorCategory.TransientNetwork,
                    $"Downloader adapter ended in non-completed status '{service.Status}'.");
            }

            // 3. Verify exact byte length, enforce MaxBytes cap, and compute SHA-256 over the committed file.
            var (sizeBytes, sha256Hex) = await HashAndVerifyFileAsync(destinationFilePath, request.MaxBytes, ct)
                .ConfigureAwait(false);

            DateTimeOffset? lastModified = null;
            if (!string.IsNullOrWhiteSpace(service.Package?.LastModified) &&
                DateTimeOffset.TryParse(
                    service.Package.LastModified,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                    out var parsedLastMod))
            {
                lastModified = parsedLastMod;
            }

            succeeded = true;
            return new AssetDownloadTransportResult(
                FilePath: destinationFilePath,
                SizeBytes: sizeBytes,
                Sha256Hex: sha256Hex,
                ETag: string.IsNullOrWhiteSpace(service.Package?.ETag) ? consistencyState.LockedStrongETag : service.Package.ETag.Trim(),
                LastModified: lastModified,
                MediaType: "application/octet-stream",
                SupportsRange: service.Package?.IsSupportDownloadInRange ?? false,
                EffectiveChunks: effectiveChunks);
        }
        finally
        {
            if (!succeeded)
            {
                TryDeleteQuietly(destinationFilePath);
            }

            // ALWAYS release all reserved permits (FileSlot, RequestConcurrency, BufferedBytes) on success, error, or cancellation!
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
    }

    private static async ValueTask<(long SizeBytes, string Sha256Hex)> HashAndVerifyFileAsync(
        string filePath,
        long? maxBytes,
        CancellationToken ct)
    {
        using var fs = new FileStream(
            filePath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            64 * 1024,
            FileOptions.Asynchronous | FileOptions.SequentialScan);

        if (maxBytes.HasValue && fs.Length > maxBytes.Value)
        {
            throw new DownloaderAdapterException(
                ErrorCategory.ResourceExhausted,
                string.Create(CultureInfo.InvariantCulture, $"Downloaded asset size ({fs.Length} bytes) exceeded MaxBytes ({maxBytes.Value} bytes)."));
        }

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
        long total = 0;
        try
        {
            while (true)
            {
                var read = await fs.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
                if (maxBytes.HasValue && total > maxBytes.Value)
                {
                    throw new DownloaderAdapterException(
                        ErrorCategory.ResourceExhausted,
                        string.Create(CultureInfo.InvariantCulture, $"Downloaded asset size ({total} bytes) exceeded MaxBytes ({maxBytes.Value} bytes)."));
                }

                hasher.AppendData(buffer, 0, read);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        return (total, Convert.ToHexStringLower(hasher.GetHashAndReset()));
    }

    private static Exception? TryFindClassifiedException(Exception ex)
    {
        Exception? cur = ex;
        while (cur is not null)
        {
            if (cur is IClassifiedCrawlerException)
            {
                return cur;
            }

            cur = cur.InnerException;
        }

        return null;
    }

    private static void TryDeleteQuietly(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup.
        }
    }

    private static bool IsStrongETag(string? etag)
    {
        if (string.IsNullOrWhiteSpace(etag))
        {
            return false;
        }

        var trimmed = etag.Trim();
        if (trimmed.StartsWith("W/", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return trimmed.Length >= 2 && trimmed[0] == '"' && trimmed[^1] == '"';
    }

    private sealed class DownloadConsistencyState(Uri initialUri)
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<(long From, long To), long> _maxBytesPerRangeSlice = new();
        private string? _lockedStrongETag;
        private long _dedupedCumulativeRangeBytes;
        private long _unrangedFallbackBytes;
        private Exception? _fatalError;
        private int _hasRedirected;

        public event Action? OnFatalErrorRecorded;

        public Uri InitialUri => initialUri;
        public bool HasRedirected => Volatile.Read(ref _hasRedirected) != 0;

        public void MarkRedirected() => Volatile.Write(ref _hasRedirected, 1);

        public string? LockedStrongETag
        {
            get
            {
                lock (_gate)
                {
                    return _lockedStrongETag;
                }
            }
        }

        public Exception RecordFatalError(Exception ex)
        {
            if (Interlocked.CompareExchange(ref _fatalError, ex, null) is null)
            {
                OnFatalErrorRecorded?.Invoke();
            }

            return Volatile.Read(ref _fatalError) ?? ex;
        }

        public void ThrowIfFatal()
        {
            var err = Volatile.Read(ref _fatalError);
            if (err is not null)
            {
                throw err;
            }
        }

        public void ObserveInitialETag(string? rawETag)
        {
            if (!IsStrongETag(rawETag))
            {
                return;
            }

            var trimmed = rawETag!.Trim();
            lock (_gate)
            {
                _lockedStrongETag ??= trimmed;
            }
        }

        public void ValidateAndLock206ETag(string? rawETag)
        {
            if (!IsStrongETag(rawETag))
            {
                var ex = new DownloaderAdapterException(
                    ErrorCategory.ParseSchemaError,
                    $"Downloader 206 Partial Content response carried missing or weak ETag ('{rawETag ?? "<missing>"}').");
                throw RecordFatalError(ex);
            }

            var trimmed = rawETag!.Trim();
            lock (_gate)
            {
                if (_lockedStrongETag is null)
                {
                    _lockedStrongETag = trimmed;
                    return;
                }

                if (!string.Equals(_lockedStrongETag, trimmed, StringComparison.Ordinal))
                {
                    var ex = new DownloaderAdapterException(
                        ErrorCategory.ParseSchemaError,
                        $"Rotating ETag detected across chunked 206 responses (expected '{_lockedStrongETag}', received '{trimmed}').");
                    throw RecordFatalError(ex);
                }
            }
        }

        public void RecordRangeSliceProgress(
            long? rangeFrom,
            long? rangeTo,
            long responseBytesSoFar,
            long deltaBytes,
            long maxBytes)
        {
            long effectiveTotal;
            lock (_gate)
            {
                if (rangeFrom.HasValue && rangeTo.HasValue)
                {
                    // WP05-20: Deduplicate retried 206 slices by (From, To) so retries never double-count against MaxBytes!
                    var key = (rangeFrom.Value, rangeTo.Value);
                    var prevMax = _maxBytesPerRangeSlice.GetValueOrDefault(key, 0L);
                    if (responseBytesSoFar > prevMax)
                    {
                        _maxBytesPerRangeSlice[key] = responseBytesSoFar;
                        _dedupedCumulativeRangeBytes += responseBytesSoFar - prevMax;
                    }
                }
                else
                {
                    _unrangedFallbackBytes += deltaBytes;
                }

                effectiveTotal = _dedupedCumulativeRangeBytes + _unrangedFallbackBytes;
            }

            if (effectiveTotal > maxBytes)
            {
                var ex = new DownloaderAdapterException(
                    ErrorCategory.ResourceExhausted,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Cumulative streamed asset bytes ({effectiveTotal}) exceeded MaxBytes ({maxBytes})."));
                throw RecordFatalError(ex);
            }
        }
    }

    /// <summary>
    /// Enforces DNS-rebinding-safe IP validation in <see cref="SocketsHttpHandler.ConnectCallback"/>,
    /// per-physical-request <see cref="ResourceKind.RequestRate"/> metering, hop-by-hop SSRF redirect validation
    /// with sensitive header stripping, <c>Accept-Encoding: identity</c> enforcement, non-identity response rejection,
    /// strong ETag consistency on 206 chunks, and streaming <c>MaxBytes</c> enforcement (WP05-04).
    /// </summary>
    private sealed class SsrfValidatingRedirectHandler : DelegatingHandler
    {
        private readonly IUriSafetyChecker _checker;
        private readonly IResourceGovernor _resourceGovernor;
        private readonly ResourceScopeVector _baseScope;
        private readonly TimeSpan _timeout;
        private readonly int _maxRedirects;
        private readonly long? _maxBytes;
        private readonly DownloadConsistencyState _state;

        public SsrfValidatingRedirectHandler(
            IUriSafetyChecker checker,
            IResourceGovernor resourceGovernor,
            ResourceScopeVector baseScope,
            TimeSpan timeout,
            int maxRedirects,
            long? maxBytes,
            Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver,
            DownloadConsistencyState state)
            : base(CreateSocketsHandler(checker, dnsResolver, state))
        {
            _checker = checker;
            _resourceGovernor = resourceGovernor;
            _baseScope = baseScope;
            _timeout = timeout;
            _maxRedirects = maxRedirects;
            _maxBytes = maxBytes;
            _state = state;
        }

        private static SocketsHttpHandler CreateSocketsHandler(
            IUriSafetyChecker checker,
            Func<string, CancellationToken, ValueTask<IPAddress[]>>? dnsResolver,
            DownloadConsistencyState state)
        {
            return new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                AutomaticDecompression = DecompressionMethods.None,
                PooledConnectionLifetime = TimeSpan.FromMinutes(2),
                ConnectCallback = async (context, cancellationToken) =>
                {
                    state.ThrowIfFatal();

                    var host = context.DnsEndPoint.Host;
                    var port = context.DnsEndPoint.Port;

                    try
                    {
                        checker.ValidateHostName(host, port);
                    }
                    catch (Exception ex) when (ex is IClassifiedCrawlerException)
                    {
                        throw state.RecordFatalError(ex);
                    }

                    IPAddress[] addresses;
                    if (IPAddress.TryParse(host, out var literalIp))
                    {
                        addresses = [literalIp];
                    }
                    else
                    {
                        addresses = dnsResolver is not null
                            ? await dnsResolver(host, cancellationToken).ConfigureAwait(false)
                            : await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
                    }

                    if (addresses.Length == 0)
                    {
                        throw new DownloaderAdapterException(
                            ErrorCategory.TransientNetwork,
                            $"DNS resolution returned no addresses for host '{host}'.");
                    }

                    // Validate EVERY resolved IP address BEFORE establishing any TCP connection (eliminates DNS rebinding)!
                    for (var i = 0; i < addresses.Length; i++)
                    {
                        try
                        {
                            checker.ValidateAddress(addresses[i], port);
                        }
                        catch (Exception ex) when (ex is IClassifiedCrawlerException)
                        {
                            throw state.RecordFatalError(ex);
                        }
                    }

                    Exception? lastError = null;
                    for (var i = 0; i < addresses.Length; i++)
                    {
                        var socket = new Socket(addresses[i].AddressFamily, SocketType.Stream, ProtocolType.Tcp)
                        {
                            NoDelay = true,
                        };
                        try
                        {
                            await socket.ConnectAsync(new IPEndPoint(addresses[i], port), cancellationToken).ConfigureAwait(false);
                            return new NetworkStream(socket, ownsSocket: true);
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
                },
            };
        }

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            _state.ThrowIfFatal();

            if (request.RequestUri is null)
            {
                throw _state.RecordFatalError(new UriSafetyException("Downloader request URI was null."));
            }

            try
            {
                _checker.ValidateUri(request.RequestUri);
            }
            catch (Exception ex) when (ex is IClassifiedCrawlerException)
            {
                throw _state.RecordFatalError(ex);
            }

            var currentRequest = request;
            var ownedRequest = false;
            var redirects = 0;

            while (true)
            {
                _state.ThrowIfFatal();
                EnforceIdentityAcceptEncoding(currentRequest);

                // WP05-04: If an earlier probe/request redirected, strip sensitive credentials even if Downloader
                // replays RequestConfiguration.Headers directly against the redirected target URI!
                if (_state.HasRedirected &&
                    currentRequest.RequestUri is not null &&
                    !Uri.Equals(currentRequest.RequestUri, _state.InitialUri))
                {
                    StripSensitiveHeaders(currentRequest.Headers);
                }

                // WP05-04: Meter EVERY physical outbound HTTP request (probe, chunk, retry, redirect) 1:1 via RequestRate(1)!
                var hopScope = WithDomain(_baseScope, currentRequest.RequestUri!);
                await using (await _resourceGovernor.AcquireAsync(
                    new ResourceReservationRequest(hopScope, ResourceKind.RequestRate, quantity: 1, timeout: _timeout),
                    cancellationToken).ConfigureAwait(false))
                {
                }

                var response = await base.SendAsync(currentRequest, cancellationToken).ConfigureAwait(false);
                var status = (int)response.StatusCode;

                if (status is 301 or 302 or 303 or 307 or 308 &&
                    response.Headers.Location is { } location)
                {
                    if (redirects >= _maxRedirects)
                    {
                        response.Dispose();
                        if (ownedRequest)
                        {
                            currentRequest.Dispose();
                        }

                        var err = new DownloaderAdapterException(
                            ErrorCategory.PermanentClient4xx,
                            string.Create(CultureInfo.InvariantCulture, $"Downloader exceeded maximum redirect count ({_maxRedirects})."),
                            statusCode: status);
                        throw _state.RecordFatalError(err);
                    }

                    var nextUri = location.IsAbsoluteUri
                        ? location
                        : new Uri(currentRequest.RequestUri!, location);
                    try
                    {
                        _checker.ValidateUri(nextUri);
                    }
                    catch (Exception ex) when (ex is IClassifiedCrawlerException)
                    {
                        response.Dispose();
                        if (ownedRequest)
                        {
                            currentRequest.Dispose();
                        }

                        throw _state.RecordFatalError(ex);
                    }

                    _state.MarkRedirected();
                    response.Dispose();
                    var nextRequest = new HttpRequestMessage(
                        status == 303 || ((status is 301 or 302) && currentRequest.Method == HttpMethod.Post)
                            ? HttpMethod.Get
                            : currentRequest.Method,
                        nextUri);

                    foreach (var header in currentRequest.Headers)
                    {
                        if (!string.Equals(header.Key, "Authorization", StringComparison.OrdinalIgnoreCase) &&
                            !string.Equals(header.Key, "Cookie", StringComparison.OrdinalIgnoreCase) &&
                            !string.Equals(header.Key, "Proxy-Authorization", StringComparison.OrdinalIgnoreCase) &&
                            !string.Equals(header.Key, "Host", StringComparison.OrdinalIgnoreCase))
                        {
                            nextRequest.Headers.TryAddWithoutValidation(header.Key, header.Value);
                        }
                    }

                    if (ownedRequest)
                    {
                        currentRequest.Dispose();
                    }

                    currentRequest = nextRequest;
                    ownedRequest = true;
                    redirects++;
                    continue;
                }

                var isHead = currentRequest.Method == HttpMethod.Head;
                if (ownedRequest)
                {
                    currentRequest.Dispose();
                }

                // WP05-04: Reject non-identity Content-Encoding responses!
                if (HasNonIdentityContentEncoding(response))
                {
                    response.Dispose();
                    var encErr = new DownloaderAdapterException(
                        ErrorCategory.ParseSchemaError,
                        "Remote server returned non-identity Content-Encoding despite 'Accept-Encoding: identity'.");
                    throw _state.RecordFatalError(encErr);
                }

                // WP05-04: Enforce ETag consistency across 206 chunks (rejecting missing/weak/rotating ETags)!
                var responseETag = response.Headers.ETag?.ToString();
                if (status == 206)
                {
                    try
                    {
                        _state.ValidateAndLock206ETag(responseETag);
                    }
                    catch
                    {
                        response.Dispose();
                        throw;
                    }
                }
                else if (status == 200)
                {
                    _state.ObserveInitialETag(responseETag);
                }

                if (_maxBytes.HasValue)
                {
                    if (response.Content.Headers.ContentLength is { } contentLen &&
                        contentLen > _maxBytes.Value)
                    {
                        response.Dispose();
                        var sizeErr = new DownloaderAdapterException(
                            ErrorCategory.ResourceExhausted,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Remote asset Content-Length ({contentLen} bytes) exceeded MaxBytes ({_maxBytes.Value} bytes)."));
                        throw _state.RecordFatalError(sizeErr);
                    }

                    if (status == 206 &&
                        response.Content.Headers.ContentRange is { HasLength: true, Length: > 0 } contentRange &&
                        contentRange.Length.Value > _maxBytes.Value)
                    {
                        response.Dispose();
                        var rangeSizeErr = new DownloaderAdapterException(
                            ErrorCategory.ResourceExhausted,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Remote asset Content-Range total ({contentRange.Length.Value} bytes) exceeded MaxBytes ({_maxBytes.Value} bytes)."));
                        throw _state.RecordFatalError(rangeSizeErr);
                    }

                    if (!isHead && response.Content is not null)
                    {
                        var isSingleByteRangeProbe = status == 206 &&
                            response.Content.Headers.ContentRange is { From: 0, To: 0, HasLength: true, Length: > 1 };

                        long? rangeFrom = null;
                        long? rangeTo = null;
                        long? exactSliceCap = null;
                        if (status == 206 &&
                            response.Content.Headers.ContentRange is { HasRange: true, From: { } from, To: { } to } &&
                            to >= from)
                        {
                            rangeFrom = from;
                            rangeTo = to;
                            exactSliceCap = checked(to - from + 1);
                        }

                        var originalContent = response.Content;
                        response.Content = new BoundedCountingHttpContent(
                            originalContent,
                            _maxBytes.Value,
                            exactSliceCap,
                            rangeFrom,
                            rangeTo,
                            countTowardCumulativeRange: status == 206 && !isSingleByteRangeProbe,
                            _state);
                    }
                }

                return response;
            }
        }

        private static void EnforceIdentityAcceptEncoding(HttpRequestMessage request)
        {
            request.Headers.AcceptEncoding.Clear();
            request.Headers.TryAddWithoutValidation("Accept-Encoding", "identity");
        }

        private static void StripSensitiveHeaders(HttpRequestHeaders headers)
        {
            headers.Remove("Authorization");
            headers.Remove("Proxy-Authorization");
            headers.Remove("Cookie");
            headers.Remove("Host");
        }

        private static bool HasNonIdentityContentEncoding(HttpResponseMessage response)
        {
            foreach (var encoding in response.Content.Headers.ContentEncoding)
            {
                if (string.IsNullOrWhiteSpace(encoding))
                {
                    continue;
                }

                foreach (var token in encoding.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    if (!string.Equals(token, "identity", StringComparison.OrdinalIgnoreCase))
                    {
                        return true;
                    }
                }
            }

            return false;
        }

        private static ResourceScopeVector WithDomain(ResourceScopeVector baseScope, Uri targetUri)
        {
            var host = targetUri.IsAbsoluteUri ? targetUri.IdnHost : baseScope.Domain;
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
    }

    private sealed class BoundedCountingHttpContent : HttpContent
    {
        private readonly HttpContent _inner;
        private readonly long _maxBytes;
        private readonly long? _sliceCap;
        private readonly long? _rangeFrom;
        private readonly long? _rangeTo;
        private readonly bool _countTowardCumulativeRange;
        private readonly DownloadConsistencyState _state;

        public BoundedCountingHttpContent(
            HttpContent inner,
            long maxBytes,
            long? sliceCap,
            long? rangeFrom,
            long? rangeTo,
            bool countTowardCumulativeRange,
            DownloadConsistencyState state)
        {
            _inner = inner;
            _maxBytes = maxBytes;
            _sliceCap = sliceCap;
            _rangeFrom = rangeFrom;
            _rangeTo = rangeTo;
            _countTowardCumulativeRange = countTowardCumulativeRange;
            _state = state;

            foreach (var header in inner.Headers)
            {
                Headers.TryAddWithoutValidation(header.Key, header.Value);
            }
        }

        protected override async Task<Stream> CreateContentReadStreamAsync(CancellationToken cancellationToken)
        {
            var innerStream = await _inner.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
            return new BoundedCountingStream(innerStream, _maxBytes, _sliceCap, _rangeFrom, _rangeTo, _countTowardCumulativeRange, _state);
        }

        protected override Task<Stream> CreateContentReadStreamAsync() =>
            CreateContentReadStreamAsync(CancellationToken.None);

        protected override async Task SerializeToStreamAsync(Stream stream, System.Net.TransportContext? context, CancellationToken cancellationToken)
        {
            await using var bounded = await CreateContentReadStreamAsync(cancellationToken).ConfigureAwait(false);
            await bounded.CopyToAsync(stream, cancellationToken).ConfigureAwait(false);
        }

        protected override Task SerializeToStreamAsync(Stream stream, System.Net.TransportContext? context) =>
            SerializeToStreamAsync(stream, context, CancellationToken.None);

        protected override bool TryComputeLength(out long length)
        {
            if (_inner.Headers.ContentLength.HasValue)
            {
                length = _inner.Headers.ContentLength.Value;
                return true;
            }

            length = 0;
            return false;
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                _inner.Dispose();
            }

            base.Dispose(disposing);
        }
    }

    private sealed class BoundedCountingStream(
        Stream inner,
        long maxBytes,
        long? sliceCap,
        long? rangeFrom,
        long? rangeTo,
        bool countTowardCumulativeRange,
        DownloadConsistencyState state) : Stream
    {
        private long _responseBytesRead;

        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => inner.Length;
        public override long Position
        {
            get => _responseBytesRead;
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            state.ThrowIfFatal();
            var read = inner.Read(buffer, offset, count);
            if (read > 0)
            {
                AccountBytes(read);
            }

            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            state.ThrowIfFatal();
            var read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (read > 0)
            {
                AccountBytes(read);
            }

            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        private void AccountBytes(int read)
        {
            _responseBytesRead += read;
            if (_responseBytesRead > maxBytes || (sliceCap.HasValue && _responseBytesRead > sliceCap.Value))
            {
                var ex = new DownloaderAdapterException(
                    ErrorCategory.ResourceExhausted,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Streamed asset response ({_responseBytesRead} bytes) exceeded MaxBytes ({maxBytes} bytes)."));
                throw state.RecordFatalError(ex);
            }

            if (countTowardCumulativeRange)
            {
                state.RecordRangeSliceProgress(rangeFrom, rangeTo, _responseBytesRead, read, maxBytes);
            }
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                inner.Dispose();
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            await inner.DisposeAsync().ConfigureAwait(false);
            await base.DisposeAsync().ConfigureAwait(false);
        }
    }
}
