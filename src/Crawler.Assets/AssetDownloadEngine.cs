using System.Buffers;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Microsoft.Win32.SafeHandles;

namespace Crawler.Assets;

/// <summary>
/// Core V7 Asset Engine implementing single-stream fast path, strict RFC 9110 resumable Range downloads with
/// flush-before-checkpoint ordering (R09), hop-by-hop SSRF-validated redirects, per-tenant CAS deduplication
/// (§11.2, §12.5.2), disk-full &amp; staging-quota backpressure (R12), optional <see cref="IAssetDownloadTransport"/>
/// delegation, staged resource release, and full <see cref="IResourceGovernor"/> admission across
/// <see cref="ResourceKind.FileSlot"/>, <see cref="ResourceKind.RequestConcurrency"/>,
/// <see cref="ResourceKind.RequestRate"/>, <see cref="ResourceKind.BufferedBytes"/>, and
/// <see cref="ResourceKind.DiskStagingBytes"/>.
/// </summary>
public sealed class AssetDownloadEngine : IAssetEngine
{
    private const int WinErrorDiskFull = unchecked((int)0x80070070);
    private const int WinErrorHandleDiskFull = unchecked((int)0x80070027);
    private const int PosixEnospc = 28;
    private const int PosixEdquot = 122;
    private const int MaxMultipartPartCount = 10_000;

    private static readonly StringComparison PathComparison = OperatingSystem.IsWindows()
        ? StringComparison.OrdinalIgnoreCase
        : StringComparison.Ordinal;

    private static readonly HashSet<string> SensitiveRedirectHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Authorization",
        "Cookie",
        "Proxy-Authorization",
        "Host",
    };

    private readonly ITransport _httpTransport;
    private readonly IObjectStore _objectStore;
    private readonly IAssetCatalogStore _catalogStore;
    private readonly IResourceGovernor _resourceGovernor;
    private readonly IUriSafetyChecker _uriSafetyChecker;
    private readonly IAssetDownloadTransport? _downloaderAdapter;
    private readonly AssetDownloadEngineOptions _options;
    private readonly string _stagingRoot;
    private readonly string _stagingRootWithSeparator;
    private long _trackedStagingBytes;
    private int _lastSmallFileSegmentCount;

    /// <summary>Gets the number of pooled buffer segments used by the most recent small-file fast-path download (diagnostic for unit tests).</summary>
    internal int LastSmallFileSegmentCount => Volatile.Read(ref _lastSmallFileSegmentCount);

    /// <summary>Initializes an <see cref="AssetDownloadEngine"/>.</summary>
    public AssetDownloadEngine(
        ITransport httpTransport,
        IObjectStore objectStore,
        IAssetCatalogStore catalogStore,
        IResourceGovernor resourceGovernor,
        IUriSafetyChecker? uriSafetyChecker = null,
        IAssetDownloadTransport? downloaderAdapter = null,
        AssetDownloadEngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(httpTransport);
        ArgumentNullException.ThrowIfNull(objectStore);
        ArgumentNullException.ThrowIfNull(catalogStore);
        ArgumentNullException.ThrowIfNull(resourceGovernor);

        _httpTransport = httpTransport;
        _objectStore = objectStore;
        _catalogStore = catalogStore;
        _resourceGovernor = resourceGovernor;
        _uriSafetyChecker = uriSafetyChecker ?? StrictDefaultUriSafetyChecker.Instance;
        _downloaderAdapter = downloaderAdapter;
        _options = options ?? new AssetDownloadEngineOptions();
        _options.Validate();

        _stagingRoot = Path.GetFullPath(_options.StagingDirectory).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        if (Directory.Exists(_stagingRoot) && IsReparsePoint(_stagingRoot))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.PathViolation,
                "Configured AssetDownloadEngine StagingDirectory must not be a symbolic link or NTFS junction reparse point.");
        }

        Directory.CreateDirectory(_stagingRoot);
        _stagingRootWithSeparator = _stagingRoot + Path.DirectorySeparatorChar;
        _trackedStagingBytes = ComputeDirectoryBytes(_stagingRoot);
    }

    /// <summary>
    /// Downloads, verifies, stores, and catalogs a remote binary asset according to RFC 9110 (R09), CAS (§11.2), and R12 constraints.
    /// </summary>
    public async ValueTask<AssetDownloadOutcome> DownloadAsync(
        AssetDownloadRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        // Fail-closed SSRF check BEFORE touching any resource slot or disk path.
        _uriSafetyChecker.ValidateUri(request.Uri);

        var effectiveMaxBytes = request.ExpectedMaxBytes.HasValue
            ? Math.Min(request.ExpectedMaxBytes.Value, _options.DefaultMaxAssetBytes)
            : _options.DefaultMaxAssetBytes;

        // Route directly to optional Downloader adapter when explicitly requested & wired
        // (Downloader adapter reserves its own FileSlot/RequestConcurrency/RequestRate/BufferedBytes atomically to avoid deadlock).
        if (request.PreferredStrategy == AssetDownloadStrategy.DownloaderAdapter && _downloaderAdapter is not null)
        {
            return await ExecuteViaDownloaderAdapterAsync(request, effectiveMaxBytes, ct).ConfigureAwait(false);
        }

        // Acquire FileSlot FIRST before RequestConcurrency so slow large downloads cannot starve short JSON tasks!
        await using var fileSlotPermit = await _resourceGovernor.AcquireAsync(
            new ResourceReservationRequest(
                request.ResourceScope,
                ResourceKind.FileSlot,
                quantity: 1,
                timeout: request.OverallDeadline),
            ct).ConfigureAwait(false);

        return await ExecuteHttpAssetDownloadAsync(request, effectiveMaxBytes, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AssetReference> AcquireRemoteAssetAsync(
        TenantId tenantId,
        AssetRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var assetId = new AssetId($"asset-{Guid.NewGuid():N}");
        var downloadReq = new AssetDownloadRequest(
            assetId: assetId,
            tenantId: tenantId,
            sourceId: request.Request.SourceId,
            uri: request.Request.Uri,
            method: request.Request.Method,
            headers: request.Request.Headers,
            expectedSha256: request.ExpectedSha256,
            expectedMaxBytes: request.MaxBytes,
            sessionId: request.Request.SessionId);

        var outcome = await DownloadAsync(downloadReq, ct).ConfigureAwait(false);
        if (outcome.Object is null ||
            outcome.Status is AssetDownloadStatus.Failed or AssetDownloadStatus.DiskFullBackpressure)
        {
            if (outcome.ErrorCategory == ErrorCategory.SsrfBlocked)
            {
                throw new UriSafetyException(outcome.ErrorMessage ?? "Remote asset target blocked by SSRF policy.");
            }

            // WP05-12: Preserve error categorization faithfully across ChecksumMismatch, SizeLimitExceeded, Throttled, DiskFull.
            var errorKind = outcome.Status == AssetDownloadStatus.DiskFullBackpressure
                ? ObjectStoreErrorKind.DiskFull
                : outcome.ErrorCategory switch
                {
                    ErrorCategory.ParseSchemaError => ObjectStoreErrorKind.ChecksumMismatch,
                    ErrorCategory.ResourceExhausted => ObjectStoreErrorKind.SizeLimitExceeded,
                    ErrorCategory.RateLimited429 => ObjectStoreErrorKind.Throttled,
                    ErrorCategory.PermanentClient4xx or ErrorCategory.Unauthorized => ObjectStoreErrorKind.NotFound,
                    _ => ObjectStoreErrorKind.TransientIo,
                };

            throw new ObjectStoreException(
                errorKind,
                outcome.ErrorMessage ?? $"Remote asset acquisition failed with status '{outcome.Status}'.");
        }

        return ToAssetReference(request.LogicalName is not null ? assetId : new AssetId(outcome.Object.ObjectId), outcome.Object);
    }

    /// <inheritdoc />
    public async ValueTask<AssetReference> StoreContentAssetAsync(
        TenantId tenantId,
        AssetContent content,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentNullException.ThrowIfNull(content);
        ct.ThrowIfCancellationRequested();

        if (content.ExistingReference is not null)
        {
            if (content.ExistingReference.TenantId != tenantId)
            {
                throw new ArgumentException("ExistingReference belongs to a different tenant.", nameof(content));
            }

            return content.ExistingReference;
        }

        var bytes = content.ContentBytes;

        // WP05-12: Enforce DefaultMaxAssetBytes BEFORE hashing or copying memory.
        if (bytes.Length > _options.DefaultMaxAssetBytes)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.SizeLimitExceeded,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Inline asset payload ({bytes.Length} bytes) exceeds DefaultMaxAssetBytes ({_options.DefaultMaxAssetBytes} bytes)."));
        }

        var sha256Hex = Convert.ToHexStringLower(SHA256.HashData(bytes.Span));

        // WP05-05: Publish committed CAS objects under the "assets" namespace (keeping "staging" strictly for transient uploads).
        var targetKey = BuildCommittedAssetKey(tenantId, sha256Hex);

        // WP05-12: Avoid copying array-backed ReadOnlyMemory<byte> via MemoryMarshal.TryGetArray.
        using var mem = MemoryMarshal.TryGetArray(bytes, out var arraySegment) && arraySegment.Array is not null
            ? new MemoryStream(arraySegment.Array, arraySegment.Offset, arraySegment.Count, writable: false)
            : new MemoryStream(bytes.ToArray(), writable: false);

        var receipt = await _objectStore.PutAsync(
            targetKey,
            mem,
            new ObjectWriteOptions(
                conditionalCreate: false,
                contentType: content.ContentType,
                expectedSha256: sha256Hex,
                maxBytes: _options.DefaultMaxAssetBytes),
            ct).ConfigureAwait(false);

        var head = await _objectStore.HeadAsync(targetKey, ct).ConfigureAwait(false);
        if (head is null || head.SizeBytes != bytes.Length)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.TransientIo,
                $"Durability verification HeadAsync failed for asset object '{targetKey.FullObjectPath}'.");
        }

        var nowUtc = _options.TimeProvider.GetUtcNow();
        var retentionUntil = _options.DefaultRetentionPeriod.HasValue
            ? nowUtc + _options.DefaultRetentionPeriod.Value
            : (DateTimeOffset?)null;
        var candidateObj = new AssetObjectRecord(
            ObjectId: $"obj-{Guid.NewGuid():N}",
            TenantId: tenantId,
            ContentSha256: sha256Hex,
            SizeBytes: receipt.SizeBytes,
            MediaType: content.ContentType,
            StoreId: _objectStore.StoreId,
            ObjectKey: targetKey.FullObjectPath,
            DurabilityClass: receipt.DurabilityClass,
            ETag: receipt.ETag,
            CreatedAtUtc: nowUtc,
            RetentionUntilUtc: retentionUntil);

        var reference = new AssetReferenceRecord(
            ReferenceId: $"ref-{Guid.NewGuid():N}",
            ObjectId: candidateObj.ObjectId,
            TenantId: tenantId,
            RunId: null,
            TaskId: null,
            SourceId: "inline-content",
            CanonicalUrl: content.LogicalName,
            CreatedAtUtc: nowUtc);

        var publish = await _catalogStore.PublishObjectAndReferenceAsync(candidateObj, reference, ct)
            .ConfigureAwait(false);
        if (!publish.CreatedNewObject)
        {
            // WP05-12: Best-effort duplicate cleanup — never fail an already-committed CAS publish on transient delete error.
            try
            {
                await _objectStore.DeleteAsync(targetKey, ct).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup of duplicate object key.
            }
        }

        return ToAssetReference(new AssetId(publish.Object.ObjectId), publish.Object);
    }

    /// <inheritdoc />
    public async ValueTask<AssetReference?> TryFindByHashAsync(
        TenantId tenantId,
        string sha256Hex,
        CancellationToken ct = default)
    {
        var obj = await _catalogStore.FindObjectByHashAsync(tenantId, sha256Hex, ct).ConfigureAwait(false);
        return obj is null ? null : ToAssetReference(new AssetId(obj.ObjectId), obj);
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="etag"/> is a valid RFC 9110 strong ETag
    /// (quoted string, NOT prefixed with weak indicator <c>W/</c>).
    /// </summary>
    public static bool IsStrongETag(string? etag)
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

    /// <summary>
    /// Strictly parses an RFC 9110 <c>Content-Range: bytes &lt;start&gt;-&lt;end&gt;/&lt;total&gt;</c> header.
    /// Rejects unknown total length (<c>*</c>) and malformed intervals for resumable splice verification.
    /// </summary>
    public static bool TryParseContentRange(
        string? headerValue,
        out long start,
        out long end,
        out long total)
    {
        start = 0;
        end = 0;
        total = 0;

        if (string.IsNullOrWhiteSpace(headerValue))
        {
            return false;
        }

        var trimmed = headerValue.Trim();
        if (!trimmed.StartsWith("bytes ", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var rest = trimmed["bytes ".Length..].Trim();
        var slash = rest.IndexOf('/');
        if (slash <= 0 || slash == rest.Length - 1)
        {
            return false;
        }

        var rangePart = rest[..slash].Trim();
        var totalPart = rest[(slash + 1)..].Trim();
        if (string.Equals(totalPart, "*", StringComparison.Ordinal))
        {
            return false;
        }

        var dash = rangePart.IndexOf('-');
        if (dash <= 0 || dash == rangePart.Length - 1)
        {
            return false;
        }

        if (!long.TryParse(rangePart[..dash].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out start) ||
            !long.TryParse(rangePart[(dash + 1)..].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out end) ||
            !long.TryParse(totalPart, NumberStyles.None, CultureInfo.InvariantCulture, out total))
        {
            return false;
        }

        return start >= 0 && end >= start && total > 0 && end < total;
    }

    private static ObjectKey BuildCommittedAssetKey(TenantId tenantId, string sha256Hex)
    {
        var prefix = sha256Hex.Length >= 2 ? sha256Hex[..2] : "00";
        return new ObjectKey(tenantId, "assets", $"{prefix}/{sha256Hex}-{Guid.NewGuid():N}");
    }

    private async ValueTask<AssetDownloadOutcome> ExecuteViaDownloaderAdapterAsync(
        AssetDownloadRequest request,
        long effectiveMaxBytes,
        CancellationToken ct)
    {
        if (!HasSufficientDiskAndStagingCapacity(additionalBytes: 0, checkFreeDiskSpace: true, out var diskReason))
        {
            return DiskFullOutcome(AssetDownloadStrategy.DownloaderAdapter, diskReason);
        }

        var stagingFilePath = BuildStagingFilePath(request.TenantId, request.AssetId);
        var diskPermits = new List<IResourcePermit>(2);
        long initialDiskReserved = Math.Min(effectiveMaxBytes, _options.ChunkBufferBytes);
        long stagedDeltaAdded = 0;

        try
        {
            if (initialDiskReserved > 0)
            {
                diskPermits.Add(await _resourceGovernor.AcquireAsync(
                    new ResourceReservationRequest(
                        request.ResourceScope,
                        ResourceKind.DiskStagingBytes,
                        quantity: initialDiskReserved,
                        timeout: request.OverallDeadline),
                    ct).ConfigureAwait(false));
            }

            var transportRequest = new AssetDownloadTransportRequest(
                request.Uri,
                request.TenantId,
                request.SourceId,
                request.ResourceScope,
                request.Headers,
                effectiveMaxBytes,
                request.RequestedChunks,
                request.OverallDeadline);

            var downloaded = await _downloaderAdapter!.DownloadToFileAsync(transportRequest, stagingFilePath, ct)
                .ConfigureAwait(false);

            stagedDeltaAdded = downloaded.SizeBytes;
            AdjustTrackedStagingBytes(stagedDeltaAdded);

            // WP05-07: Account remaining DiskStagingBytes proportional to actual staged file length.
            var remainingDiskBytes = downloaded.SizeBytes - initialDiskReserved;
            if (remainingDiskBytes > 0)
            {
                diskPermits.Add(await _resourceGovernor.AcquireAsync(
                    new ResourceReservationRequest(
                        request.ResourceScope,
                        ResourceKind.DiskStagingBytes,
                        quantity: remainingDiskBytes,
                        timeout: request.OverallDeadline),
                    ct).ConfigureAwait(false));
            }

            if (!string.IsNullOrEmpty(request.ExpectedSha256) &&
                !FixedTimeEqualsAscii(request.ExpectedSha256, downloaded.Sha256Hex))
            {
                return new AssetDownloadOutcome(
                    AssetDownloadStatus.Failed,
                    Object: null,
                    Reference: null,
                    BytesTransferred: downloaded.SizeBytes,
                    ContentSha256: downloaded.Sha256Hex,
                    UsedRangeResume: false,
                    ResumedFromOffset: 0,
                    RestartedFromScratch: false,
                    ExecutedStrategy: AssetDownloadStrategy.DownloaderAdapter,
                    ErrorCategory: ErrorCategory.ParseSchemaError,
                    ErrorMessage: $"Asset SHA-256 mismatch: expected '{request.ExpectedSha256}', computed '{downloaded.Sha256Hex}'.");
            }

            var published = await UploadAndCommitStagedFileAsync(
                request,
                stagingFilePath,
                downloaded.SizeBytes,
                downloaded.Sha256Hex,
                downloaded.MediaType ?? "application/octet-stream",
                downloaded.ETag,
                downloaded.LastModified,
                effectiveMaxBytes,
                existingCheckpoint: null,
                currentCheckpointVersion: 0,
                ct).ConfigureAwait(false);

            // WP05-19: Delete any multipart checkpoint written during UploadFileMultipartAsync after atomic commit!
            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);

            return new AssetDownloadOutcome(
                published.CreatedNewObject ? AssetDownloadStatus.Completed : AssetDownloadStatus.DeduplicatedCas,
                published.Object,
                published.Reference,
                BytesTransferred: downloaded.SizeBytes,
                ContentSha256: downloaded.Sha256Hex,
                UsedRangeResume: false,
                ResumedFromOffset: 0,
                RestartedFromScratch: false,
                ExecutedStrategy: AssetDownloadStrategy.DownloaderAdapter);
        }
        catch (StaleCheckpointConflictException)
        {
            return StaleCheckpointConflictOutcome(
                AssetDownloadStrategy.DownloaderAdapter,
                stagedDeltaAdded,
                usedRangeResume: false,
                resumedFromOffset: 0,
                restartedFromScratch: false);
        }
        catch (ObjectStoreException ex) when (ex.ErrorKind == ObjectStoreErrorKind.DiskFull)
        {
            return DiskFullOutcome(AssetDownloadStrategy.DownloaderAdapter, ex.Message);
        }
        catch (IOException ex) when (IsDiskFullException(ex))
        {
            return DiskFullOutcome(AssetDownloadStrategy.DownloaderAdapter, ex.Message);
        }
        finally
        {
            // WP05-19: Only decrement _trackedStagingBytes when bytes were actually added; otherwise delete temp file cleanly!
            if (stagedDeltaAdded > 0)
            {
                DeleteStagingFileAndAdjustCounter(stagingFilePath, fallbackTrackedSize: stagedDeltaAdded);
            }
            else
            {
                TryDeleteFileQuietly(stagingFilePath);
            }

            await ReleasePermitsQuietlyAsync(diskPermits).ConfigureAwait(false);
        }
    }

    private async ValueTask<AssetDownloadOutcome> ExecuteHttpAssetDownloadAsync(
        AssetDownloadRequest request,
        long effectiveMaxBytes,
        CancellationToken ct)
    {
        AssetCheckpointRecord? checkpoint = null;
        if (request.PreferredStrategy != AssetDownloadStrategy.SingleStream)
        {
            checkpoint = await _catalogStore.GetCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
        }

        // Validate whether checkpoint + on-disk staging file qualify for strict RFC 9110 Range resume.
        var canAttemptResume = false;
        long resumeOffset = 0;
        var checkpointVersion = checkpoint?.Version ?? 0;
        string? stagingFilePath = checkpoint?.StagingFilePath;

        // WP05-06: Reject any checkpoint StagingFilePath that escapes _stagingRoot or traverses a reparse point!
        if (!string.IsNullOrWhiteSpace(stagingFilePath) && !IsSafeStagingPath(stagingFilePath))
        {
            stagingFilePath = null;
        }

        if (checkpoint is not null &&
            checkpoint.TenantId == request.TenantId &&
            checkpoint.FlushedBytes > 0 &&
            checkpoint.TotalBytes.HasValue &&
            checkpoint.FlushedBytes < checkpoint.TotalBytes.Value &&
            IsStrongETag(checkpoint.StrongETag) &&
            !string.IsNullOrWhiteSpace(stagingFilePath) &&
            File.Exists(stagingFilePath))
        {
            var diskLen = new FileInfo(stagingFilePath).Length;
            if (diskLen >= checkpoint.FlushedBytes)
            {
                if (diskLen > checkpoint.FlushedBytes)
                {
                    // Never trust bytes written after the last durable flush+checkpoint!
                    using var truncHandle = File.OpenHandle(stagingFilePath, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
                    RandomAccess.SetLength(truncHandle, checkpoint.FlushedBytes);
                    RandomAccess.FlushToDisk(truncHandle);
                    AdjustTrackedStagingBytes(-(diskLen - checkpoint.FlushedBytes));
                }

                if (await VerifyChunkDigestsPrefixAsync(stagingFilePath, checkpoint, ct).ConfigureAwait(false))
                {
                    canAttemptResume = true;
                    resumeOffset = checkpoint.FlushedBytes;
                }
            }
        }

        // Check conditional URL validator only when starting fresh (never mix If-None-Match with Range resume).
        AssetUrlValidatorRecord? urlValidator = null;
        AssetObjectRecord? validatorCachedObject = null;
        if (!canAttemptResume && request.UseConditionalValidators)
        {
            urlValidator = await _catalogStore.GetUrlValidatorAsync(
                request.TenantId,
                request.SourceId,
                request.AuthScope,
                request.CanonicalUrl,
                ct).ConfigureAwait(false);

            if (urlValidator is { ObjectId: not null })
            {
                var cachedObj = await _catalogStore.GetObjectAsync(urlValidator.ObjectId, ct).ConfigureAwait(false);
                // WP05-01: Verify StoreId matches current _objectStore BEFORE trusting cached object for 304!
                if (cachedObj is not null &&
                    cachedObj.TenantId == request.TenantId &&
                    string.Equals(cachedObj.StoreId, _objectStore.StoreId, StringComparison.Ordinal) &&
                    ObjectKey.TryParseFullPath(cachedObj.ObjectKey, out var cachedKey) &&
                    cachedKey is not null)
                {
                    var headCheck = await _objectStore.HeadAsync(cachedKey, ct).ConfigureAwait(false);
                    if (headCheck is not null)
                    {
                        validatorCachedObject = cachedObj;
                    }
                }
            }

            if (validatorCachedObject is null)
            {
                urlValidator = null;
            }
        }

        var attemptResume = canAttemptResume;
        var restartedFromScratch = false;
        var usedRangeResume = false;
        long resumedFromOffset = 0;
        var useConditional = urlValidator is not null;

        // Up to 3 passes: pass 0 may attempt Range resume or conditional GET; pass 1/2 restarts cleanly on 304-miss/416/206-mismatch.
        for (var pass = 0; pass < 3; pass++)
        {
            var currentUri = request.Uri;
            var currentMethod = request.Method;
            var baseHeaders = request.Headers;
            var redirects = 0;

            while (true)
            {
                _uriSafetyChecker.ValidateUri(currentUri);

                var hopScope = WithDomain(request.ResourceScope, currentUri);
                var requestHeaders = BuildRequestHeaders(baseHeaders, attemptResume, resumeOffset, checkpoint, useConditional ? urlValidator : null);

                // WP05-06 & WP05-07: Meter every physical HTTP hop individually and release HTTP permits BEFORE upload/commit!
                var hopPermits = await _resourceGovernor.AcquireAllAsync(
                    [
                        new ResourceReservationRequest(hopScope, ResourceKind.RequestConcurrency, 1, timeout: request.OverallDeadline),
                        new ResourceReservationRequest(hopScope, ResourceKind.RequestRate, 1, timeout: request.OverallDeadline),
                        new ResourceReservationRequest(hopScope, ResourceKind.BufferedBytes, _options.ChunkBufferBytes, timeout: request.OverallDeadline),
                    ],
                    ct).ConfigureAwait(false);

                CrawlResponse? response = null;
                var httpReleased = 0;

                async ValueTask ReleaseHttpResourcesAsync()
                {
                    if (Interlocked.Exchange(ref httpReleased, 1) != 0)
                    {
                        return;
                    }

                    if (response is not null)
                    {
                        try
                        {
                            await response.DisposeAsync().ConfigureAwait(false);
                        }
                        catch
                        {
                            // Best-effort response disposal.
                        }
                    }

                    await ReleasePermitsQuietlyAsync(hopPermits).ConfigureAwait(false);
                }

                try
                {
                    using var prepared = new PreparedRequest(
                        method: currentMethod,
                        uri: currentUri,
                        sourceId: request.SourceId,
                        headers: requestHeaders,
                        headersTimeout: request.HeadersTimeout,
                        readIdleTimeout: request.ReadIdleTimeout,
                        overallDeadline: request.OverallDeadline,
                        sessionId: request.SessionId,
                        responseMode: ResponseMode.Stream);

                    // WP05-06: DisableAutoRedirects=true so AssetDownloadEngine validates SSRF, strips credentials,
                    // updates Domain scope, and meters RequestConcurrency+RequestRate on EVERY redirect hop!
                    var transportContext = new TransportContext(
                        RunId: request.RunId ?? new RunId("asset-standalone"),
                        TaskId: request.TaskId ?? new GlobalTaskId(1),
                        Attempt: AttemptEpoch.Initial,
                        TenantId: request.TenantId,
                        SourceId: request.SourceId,
                        SessionId: request.SessionId,
                        MaxBufferedBytes: _options.ChunkBufferBytes,
                        DisableAutoRedirects: true);

                    response = await _httpTransport.SendAsync(prepared, transportContext, ct).ConfigureAwait(false);
                    var statusCode = response.StatusCode;

                    // 0. Hop-by-hop redirect handling (301/302/303/307/308).
                    if (statusCode is 301 or 302 or 303 or 307 or 308 &&
                        response.Metadata.TryGetHeader("Location") is { Length: > 0 } rawLocation)
                    {
                        await ReleaseHttpResourcesAsync().ConfigureAwait(false);

                        if (redirects >= _options.MaxRedirects)
                        {
                            return new AssetDownloadOutcome(
                                AssetDownloadStatus.Failed,
                                Object: null,
                                Reference: null,
                                BytesTransferred: 0,
                                ContentSha256: null,
                                UsedRangeResume: false,
                                ResumedFromOffset: 0,
                                RestartedFromScratch: restartedFromScratch,
                                ExecutedStrategy: attemptResume ? AssetDownloadStrategy.ResumableRange : AssetDownloadStrategy.SingleStream,
                                ErrorCategory: ErrorCategory.PermanentClient4xx,
                                ErrorMessage: string.Create(
                                    CultureInfo.InvariantCulture,
                                    $"Asset download exceeded maximum redirect hops ({_options.MaxRedirects})."));
                        }

                        var nextUri = ResolveRedirectUri(currentUri, rawLocation);
                        _uriSafetyChecker.ValidateUri(nextUri);

                        baseHeaders = StripSensitiveRedirectHeaders(baseHeaders);
                        if (statusCode == 303 ||
                            ((statusCode is 301 or 302) && string.Equals(currentMethod, "POST", StringComparison.OrdinalIgnoreCase)))
                        {
                            currentMethod = "GET";
                        }

                        currentUri = nextUri;
                        redirects++;
                        continue;
                    }

                    // 1. Handle HTTP 304 Not Modified (WP05-01: NEVER resurrect GC-deleted CAS objects!).
                    if (statusCode == 304)
                    {
                        await ReleaseHttpResourcesAsync().ConfigureAwait(false);

                        if (validatorCachedObject is not null)
                        {
                            var nowUtc = _options.TimeProvider.GetUtcNow();
                            var refRecord = new AssetReferenceRecord(
                                ReferenceId: $"ref-{Guid.NewGuid():N}",
                                ObjectId: validatorCachedObject.ObjectId,
                                TenantId: request.TenantId,
                                RunId: request.RunId,
                                TaskId: request.TaskId,
                                SourceId: request.SourceId,
                                CanonicalUrl: request.CanonicalUrl,
                                CreatedAtUtc: nowUtc);

                            var existingObj = await _catalogStore.TryAddReferenceToExistingObjectAsync(
                                validatorCachedObject.ObjectId,
                                request.TenantId,
                                refRecord,
                                ct).ConfigureAwait(false);

                            if (existingObj is not null)
                            {
                                return new AssetDownloadOutcome(
                                    AssetDownloadStatus.NotModified,
                                    existingObj,
                                    refRecord with { ObjectId = existingObj.ObjectId },
                                    BytesTransferred: 0,
                                    ContentSha256: existingObj.ContentSha256,
                                    UsedRangeResume: false,
                                    ResumedFromOffset: 0,
                                    RestartedFromScratch: false,
                                    ExecutedStrategy: AssetDownloadStrategy.SingleStream);
                            }
                        }

                        // Cached object was concurrently GC-deleted (or absent): retry unconditionally!
                        useConditional = false;
                        validatorCachedObject = null;
                        urlValidator = null;
                        attemptResume = false;
                        break;
                    }

                    // 2. Handle HTTP 416 Range Not Satisfiable -> delete checkpoint + staging and restart from scratch.
                    if (statusCode == 416 && attemptResume)
                    {
                        await ReleaseHttpResourcesAsync().ConfigureAwait(false);
                        await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
                        ResetStagingPath(ref stagingFilePath);
                        checkpoint = null;
                        checkpointVersion = 0;
                        attemptResume = false;
                        resumeOffset = 0;
                        restartedFromScratch = true;
                        break;
                    }

                    // 3. Handle non-200/206 status codes cleanly.
                    if (statusCode is not (200 or 206))
                    {
                        await ReleaseHttpResourcesAsync().ConfigureAwait(false);
                        var errCat = statusCode switch
                        {
                            401 or 403 => ErrorCategory.Unauthorized,
                            408 => ErrorCategory.Timeout,
                            429 => ErrorCategory.RateLimited429,
                            >= 400 and <= 499 => ErrorCategory.PermanentClient4xx,
                            >= 500 and <= 599 => ErrorCategory.ServerError5xx,
                            _ => ErrorCategory.TransientNetwork,
                        };

                        return new AssetDownloadOutcome(
                            AssetDownloadStatus.Failed,
                            Object: null,
                            Reference: null,
                            BytesTransferred: 0,
                            ContentSha256: null,
                            UsedRangeResume: false,
                            ResumedFromOffset: 0,
                            RestartedFromScratch: restartedFromScratch,
                            ExecutedStrategy: attemptResume ? AssetDownloadStrategy.ResumableRange : AssetDownloadStrategy.SingleStream,
                            ErrorCategory: errCat,
                            ErrorMessage: string.Create(CultureInfo.InvariantCulture, $"Remote asset source returned HTTP {statusCode}."));
                    }

                    // 4. Inspect ALL Content-Encoding header values and validate 206 vs 200 strictly (WP05-06, R09).
                    var isCompressed = HasNonIdentityContentEncoding(response.Metadata);
                    long? expectedTotalBytes = null;
                    long writeStartOffset = 0;

                    if (statusCode == 206)
                    {
                        long rangeStart = 0;
                        long rangeEnd = 0;
                        long rangeTotal = 0;
                        var contentRangeHeader = response.Metadata.TryGetHeader("Content-Range");
                        var validRange = attemptResume &&
                                         checkpoint is not null &&
                                         !isCompressed &&
                                         TryParseContentRange(contentRangeHeader, out rangeStart, out rangeEnd, out rangeTotal) &&
                                         rangeStart == resumeOffset &&
                                         checkpoint.TotalBytes.HasValue &&
                                         rangeTotal == checkpoint.TotalBytes.Value &&
                                         rangeEnd == rangeTotal - 1;

                        // WP05-06: Verify Content-Length matches exact Content-Range slice length when present.
                        if (validRange && response.Metadata.ContentLength.HasValue)
                        {
                            var expectedSliceLength = checked(rangeEnd - rangeStart + 1);
                            if (response.Metadata.ContentLength.Value != expectedSliceLength)
                            {
                                validRange = false;
                            }
                        }

                        // WP05-06: Require strong ETag present & equal to checkpoint.StrongETag whenever checkpoint has one!
                        if (validRange && !string.IsNullOrWhiteSpace(checkpoint!.StrongETag))
                        {
                            validRange = IsStrongETag(response.Metadata.ETag) &&
                                         string.Equals(response.Metadata.ETag!.Trim(), checkpoint.StrongETag.Trim(), StringComparison.Ordinal);
                        }

                        if (!validRange)
                        {
                            // Mismatched 206 / missing or rotated ETag / compressed Range: NEVER splice!
                            await ReleaseHttpResourcesAsync().ConfigureAwait(false);
                            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
                            ResetStagingPath(ref stagingFilePath);
                            checkpoint = null;
                            checkpointVersion = 0;
                            attemptResume = false;
                            resumeOffset = 0;
                            restartedFromScratch = true;
                            break;
                        }

                        expectedTotalBytes = rangeTotal;
                        writeStartOffset = resumeOffset;
                        usedRangeResume = true;
                        resumedFromOffset = resumeOffset;
                    }
                    else
                    {
                        // HTTP 200 OK!
                        if (attemptResume || checkpoint is not null)
                        {
                            // WP05-06: Delete stale checkpoint BEFORE truncating staging file on 200 OK fallback!
                            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
                            checkpoint = null;
                            checkpointVersion = 0;
                        }

                        if (attemptResume)
                        {
                            // Server ignored Range (no-Range server) OR If-Range failed (version rotated):
                            // NEVER append 200 OK onto partial bytes — restart cleanly at offset 0!
                            restartedFromScratch = true;
                            usedRangeResume = false;
                            resumedFromOffset = 0;
                        }

                        writeStartOffset = 0;
                        // WP05-06: On non-identity compressed 200 OK, do NOT trust Content-Length against decompressed bytes!
                        expectedTotalBytes = isCompressed ? null : response.Metadata.ContentLength;
                    }

                    // 5. Enforce known Content-Length against effectiveMaxBytes BEFORE reading body.
                    if (expectedTotalBytes.HasValue && expectedTotalBytes.Value > effectiveMaxBytes)
                    {
                        await ReleaseHttpResourcesAsync().ConfigureAwait(false);
                        return new AssetDownloadOutcome(
                            AssetDownloadStatus.Failed,
                            Object: null,
                            Reference: null,
                            BytesTransferred: 0,
                            ContentSha256: null,
                            UsedRangeResume: usedRangeResume,
                            ResumedFromOffset: resumedFromOffset,
                            RestartedFromScratch: restartedFromScratch,
                            ExecutedStrategy: usedRangeResume ? AssetDownloadStrategy.ResumableRange : AssetDownloadStrategy.SingleStream,
                            ErrorCategory: ErrorCategory.ResourceExhausted,
                            ErrorMessage: string.Create(
                                CultureInfo.InvariantCulture,
                                $"Remote asset size ({expectedTotalBytes.Value} bytes) exceeds ExpectedMaxBytes ({effectiveMaxBytes} bytes)."));
                    }

                    var mediaType = string.IsNullOrWhiteSpace(response.Metadata.MediaType)
                        ? "application/octet-stream"
                        : response.Metadata.MediaType;

                    // 6. Small-file fast path: single GET -> pooled chunk buffers + BufferedBytes permit -> release HTTP -> PutAsync -> Head -> CAS commit!
                    if (statusCode == 200 &&
                        !usedRangeResume &&
                        !isCompressed &&
                        request.PreferredStrategy is AssetDownloadStrategy.Auto or AssetDownloadStrategy.SingleStream &&
                        request.OnCheckpointSavedAsync is null &&
                        expectedTotalBytes is { } smallKnownLength &&
                        smallKnownLength <= _options.SmallFileThresholdBytes)
                    {
                        return await ExecuteSmallFileFastPathAsync(
                            request,
                            response,
                            hopScope,
                            mediaType,
                            smallKnownLength,
                            effectiveMaxBytes,
                            restartedFromScratch,
                            staleStagingFilePath: stagingFilePath,
                            releaseHttpResourcesAsync: ReleaseHttpResourcesAsync,
                            ct).ConfigureAwait(false);
                    }

                    // 7. Large / Resumable Disk-Staged Path (RandomAccess.WriteAsync -> FlushToDisk -> SaveCheckpointAsync -> release HTTP -> SHA-256 -> upload -> commit).
                    return await ExecuteDiskStagedResumablePathAsync(
                        request,
                        response,
                        hopScope,
                        mediaType,
                        stagingFilePath,
                        writeStartOffset,
                        expectedTotalBytes,
                        effectiveMaxBytes,
                        isCompressed,
                        checkpoint,
                        checkpointVersion,
                        usedRangeResume,
                        resumedFromOffset,
                        restartedFromScratch,
                        releaseHttpResourcesAsync: ReleaseHttpResourcesAsync,
                        ct).ConfigureAwait(false);
                }
                finally
                {
                    await ReleaseHttpResourcesAsync().ConfigureAwait(false);
                }
            }
        }

        return new AssetDownloadOutcome(
            AssetDownloadStatus.Failed,
            Object: null,
            Reference: null,
            BytesTransferred: 0,
            ContentSha256: null,
            UsedRangeResume: false,
            ResumedFromOffset: 0,
            RestartedFromScratch: restartedFromScratch,
            ExecutedStrategy: AssetDownloadStrategy.ResumableRange,
            ErrorCategory: ErrorCategory.TransientNetwork,
            ErrorMessage: "Asset download exceeded maximum restart attempts after Range or conditional negotiation mismatch.");
    }

    private async ValueTask<AssetDownloadOutcome> ExecuteSmallFileFastPathAsync(
        AssetDownloadRequest request,
        CrawlResponse response,
        ResourceScopeVector hopScope,
        string mediaType,
        long expectedLength,
        long effectiveMaxBytes,
        bool restartedFromScratch,
        string? staleStagingFilePath,
        Func<ValueTask> releaseHttpResourcesAsync,
        CancellationToken ct)
    {
        // WP05-15: Delete any stale local staging file when falling back into the small-file fast path.
        if (!string.IsNullOrWhiteSpace(staleStagingFilePath) && IsSafeStagingPath(staleStagingFilePath))
        {
            DeleteStagingFileAndAdjustCounter(staleStagingFilePath);
        }

        var remoteETag = response.Metadata.ETag;
        var remoteLastModified = response.Metadata.LastModified;

        // WP05-18: Reserve FULL expectedLength BufferedBytes BEFORE calling releaseHttpResourcesAsync() so files <= 64 KiB
        // remain fully accounted in IResourceGovernor throughout PutAsync until AFTER ReturnPooledSegments!
        var payloadMemoryPermits = new List<IResourcePermit>();
        var segments = new List<(byte[] Buffer, int Count)>();

        try
        {
            if (expectedLength > 0)
            {
                payloadMemoryPermits.Add(await _resourceGovernor.AcquireAsync(
                    new ResourceReservationRequest(
                        hopScope,
                        ResourceKind.BufferedBytes,
                        quantity: expectedLength,
                        timeout: request.OverallDeadline),
                    ct).ConfigureAwait(false));
            }

            using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            long transferred = 0;

            if (response.Body is BufferedResponseBody buffered)
            {
                var payload = buffered.Payload;
                if (payload.Length > effectiveMaxBytes)
                {
                    return SizeCapExceededOutcome(AssetDownloadStrategy.SingleStream, payload.Length, effectiveMaxBytes, restartedFromScratch);
                }

                hasher.AppendData(payload.Span);
                if (payload.Length > 0)
                {
                    var rented = ArrayPool<byte>.Shared.Rent(payload.Length);
                    payload.Span.CopyTo(rented);
                    segments.Add((rented, payload.Length));
                }

                transferred = payload.Length;
            }
            else if (response.Body is StreamingResponseBody streaming)
            {
                // WP05-18: Pack each rented ArrayPool<byte> buffer completely across consecutive short ReadAsync calls!
                byte[]? activeBuf = null;
                var activeOffset = 0;
                try
                {
                    while (true)
                    {
                        activeBuf ??= ArrayPool<byte>.Shared.Rent(_options.ChunkBufferBytes);
                        var remainingInBuf = _options.ChunkBufferBytes - activeOffset;
                        var read = await streaming.Stream.ReadAsync(activeBuf.AsMemory(activeOffset, remainingInBuf), ct)
                            .ConfigureAwait(false);
                        if (read == 0)
                        {
                            if (activeOffset > 0)
                            {
                                segments.Add((activeBuf, activeOffset));
                                activeBuf = null;
                                activeOffset = 0;
                            }

                            break;
                        }

                        transferred += read;
                        if (transferred > effectiveMaxBytes)
                        {
                            return SizeCapExceededOutcome(AssetDownloadStrategy.SingleStream, transferred, effectiveMaxBytes, restartedFromScratch);
                        }

                        hasher.AppendData(activeBuf, activeOffset, read);
                        activeOffset += read;

                        if (activeOffset == _options.ChunkBufferBytes)
                        {
                            segments.Add((activeBuf, activeOffset));
                            activeBuf = null;
                            activeOffset = 0;
                        }
                    }
                }
                finally
                {
                    if (activeBuf is not null)
                    {
                        ArrayPool<byte>.Shared.Return(activeBuf);
                    }
                }
            }

            Volatile.Write(ref _lastSmallFileSegmentCount, segments.Count);

            // WP05-07: Release HTTP CrawlResponse, connection lease, and RequestConcurrency IMMEDIATELY after reading body —
            // BEFORE SHA-256 verification, IObjectStore.PutAsync, HeadAsync, and DB catalog commit!
            await releaseHttpResourcesAsync().ConfigureAwait(false);

            if (transferred != expectedLength)
            {
                return new AssetDownloadOutcome(
                    AssetDownloadStatus.Failed,
                    Object: null,
                    Reference: null,
                    BytesTransferred: transferred,
                    ContentSha256: null,
                    UsedRangeResume: false,
                    ResumedFromOffset: 0,
                    RestartedFromScratch: restartedFromScratch,
                    ExecutedStrategy: AssetDownloadStrategy.SingleStream,
                    ErrorCategory: ErrorCategory.TransientNetwork,
                    ErrorMessage: string.Create(
                        CultureInfo.InvariantCulture,
                        $"Truncated asset stream: expected {expectedLength} bytes, received {transferred} bytes."));
            }

            var sha256Hex = Convert.ToHexStringLower(hasher.GetHashAndReset());
            if (!string.IsNullOrEmpty(request.ExpectedSha256) &&
                !FixedTimeEqualsAscii(request.ExpectedSha256, sha256Hex))
            {
                return new AssetDownloadOutcome(
                    AssetDownloadStatus.Failed,
                    Object: null,
                    Reference: null,
                    BytesTransferred: transferred,
                    ContentSha256: sha256Hex,
                    UsedRangeResume: false,
                    ResumedFromOffset: 0,
                    RestartedFromScratch: restartedFromScratch,
                    ExecutedStrategy: AssetDownloadStrategy.SingleStream,
                    ErrorCategory: ErrorCategory.ParseSchemaError,
                    ErrorMessage: $"Asset SHA-256 mismatch: expected '{request.ExpectedSha256}', computed '{sha256Hex}'.");
            }

            // WP05-05: Publish committed CAS object under "assets" namespace!
            var targetKey = BuildCommittedAssetKey(request.TenantId, sha256Hex);
            using var uploadStream = new SegmentedBufferReadStream(segments, transferred);
            ObjectWriteReceipt receipt;
            try
            {
                receipt = await _objectStore.PutAsync(
                    targetKey,
                    uploadStream,
                    new ObjectWriteOptions(
                        conditionalCreate: false,
                        contentType: mediaType,
                        expectedSha256: sha256Hex,
                        maxBytes: effectiveMaxBytes),
                    ct).ConfigureAwait(false);
            }
            catch (ObjectStoreException ex) when (ex.ErrorKind == ObjectStoreErrorKind.DiskFull)
            {
                return DiskFullOutcome(AssetDownloadStrategy.SingleStream, ex.Message);
            }

            // Release pooled buffers & payload BufferedBytes permit as soon as PutAsync finishes!
            ReturnPooledSegments(segments);
            await ReleasePermitsQuietlyAsync(payloadMemoryPermits).ConfigureAwait(false);

            var head = await _objectStore.HeadAsync(targetKey, ct).ConfigureAwait(false);
            if (head is null || head.SizeBytes != transferred)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.TransientIo,
                    $"Durability HeadAsync verification failed for '{targetKey.FullObjectPath}'.");
            }

            var publish = await CommitCatalogAndValidatorAsync(
                request,
                targetKey,
                receipt,
                transferred,
                sha256Hex,
                mediaType,
                remoteETag,
                remoteLastModified,
                ct).ConfigureAwait(false);

            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);

            return new AssetDownloadOutcome(
                publish.CreatedNewObject ? AssetDownloadStatus.Completed : AssetDownloadStatus.DeduplicatedCas,
                publish.Object,
                publish.Reference,
                BytesTransferred: transferred,
                ContentSha256: sha256Hex,
                UsedRangeResume: false,
                ResumedFromOffset: 0,
                RestartedFromScratch: restartedFromScratch,
                ExecutedStrategy: AssetDownloadStrategy.SingleStream);
        }
        finally
        {
            ReturnPooledSegments(segments);
            await ReleasePermitsQuietlyAsync(payloadMemoryPermits).ConfigureAwait(false);
        }
    }

    private async ValueTask<AssetDownloadOutcome> ExecuteDiskStagedResumablePathAsync(
        AssetDownloadRequest request,
        CrawlResponse response,
        ResourceScopeVector hopScope,
        string mediaType,
        string? existingStagingPath,
        long writeStartOffset,
        long? expectedTotalBytes,
        long effectiveMaxBytes,
        bool isCompressed,
        AssetCheckpointRecord? existingCheckpoint,
        long currentCheckpointVersion,
        bool usedRangeResume,
        long resumedFromOffset,
        bool restartedFromScratch,
        Func<ValueTask> releaseHttpResourcesAsync,
        CancellationToken ct)
    {
        var executedStrategy = request.PreferredStrategy == AssetDownloadStrategy.SingleStream
            ? AssetDownloadStrategy.SingleStream
            : AssetDownloadStrategy.ResumableRange;

        if (!HasSufficientDiskAndStagingCapacity(additionalBytes: _options.ChunkBufferBytes, checkFreeDiskSpace: true, out var precheckReason))
        {
            return DiskFullOutcome(executedStrategy, precheckReason);
        }

        Directory.CreateDirectory(_stagingRoot);
        var stagingFilePath = !string.IsNullOrWhiteSpace(existingStagingPath) && usedRangeResume && IsSafeStagingPath(existingStagingPath)
            ? existingStagingPath
            : BuildStagingFilePath(request.TenantId, request.AssetId);

        // WP05-06: On compressed 200 OK, never persist a StrongETag for Range resume over decompressed bytes!
        var responseETag = response.Metadata.ETag;
        var strongETag = isCompressed
            ? null
            : IsStrongETag(responseETag)
                ? responseETag!.Trim()
                : (usedRangeResume ? existingCheckpoint?.StrongETag : null);
        var lastModified = response.Metadata.LastModified ?? (usedRangeResume ? existingCheckpoint?.LastModified : null);

        var chunkDigests = usedRangeResume &&
                           existingCheckpoint is not null &&
                           TryDeserializeChunkDigests(existingCheckpoint.RunningHashOrChunkDigestsJson, out var parsedDigests)
            ? parsedDigests
            : new List<ChunkDigestEntry>();

        long bytesTransferredThisCall = 0;
        long currentOffset = writeStartOffset;
        long lastFlushedOffset = writeStartOffset;
        var deleteStagingOnExit = false;
        AssetCheckpointRecord? latestCheckpoint = existingCheckpoint;

        // WP05-07: Track DiskStagingBytes permits accurately proportional to staged file size (all released in finally).
        var diskPermits = new List<IResourcePermit>();
        long reservedDiskBytes = 0;

        async ValueTask EnsureDiskStagingPermitAsync(long requiredTotalBytes, CancellationToken token)
        {
            if (requiredTotalBytes <= reservedDiskBytes)
            {
                return;
            }

            var deficit = Math.Max(_options.ChunkBufferBytes, requiredTotalBytes - reservedDiskBytes);
            diskPermits.Add(await _resourceGovernor.AcquireAsync(
                new ResourceReservationRequest(
                    hopScope,
                    ResourceKind.DiskStagingBytes,
                    quantity: deficit,
                    timeout: request.OverallDeadline),
                token).ConfigureAwait(false));
            reservedDiskBytes += deficit;
        }

        try
        {
            await EnsureDiskStagingPermitAsync(Math.Max(writeStartOffset, _options.ChunkBufferBytes), ct).ConfigureAwait(false);

            using (var handle = File.OpenHandle(
                stagingFilePath,
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.None,
                FileOptions.Asynchronous))
            {
                var priorDiskLength = RandomAccess.GetLength(handle);
                if (writeStartOffset == 0)
                {
                    // Critical R09 guard: truncate to 0 whenever starting fresh or falling back from 206 -> 200 OK!
                    if (priorDiskLength > 0)
                    {
                        RandomAccess.SetLength(handle, 0);
                        AdjustTrackedStagingBytes(-priorDiskLength);
                    }
                }
                else if (priorDiskLength != writeStartOffset)
                {
                    RandomAccess.SetLength(handle, writeStartOffset);
                    AdjustTrackedStagingBytes(writeStartOffset - priorDiskLength);
                }

                var chunkBuffer = ArrayPool<byte>.Shared.Rent(_options.ChunkBufferBytes);
                using var intervalHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                long intervalStartOffset = currentOffset;
                long bytesSinceFlush = 0;

                try
                {
                    if (response.Body is BufferedResponseBody buffered)
                    {
                        var payload = buffered.Payload;
                        if (currentOffset + payload.Length > effectiveMaxBytes)
                        {
                            deleteStagingOnExit = true;
                            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
                            return SizeCapExceededOutcome(executedStrategy, currentOffset + payload.Length, effectiveMaxBytes, restartedFromScratch);
                        }

                        if (!HasSufficientDiskAndStagingCapacity(payload.Length, checkFreeDiskSpace: true, out var diskErr))
                        {
                            return DiskFullOutcome(executedStrategy, diskErr);
                        }

                        await EnsureDiskStagingPermitAsync(currentOffset + payload.Length, ct).ConfigureAwait(false);
                        await RandomAccess.WriteAsync(handle, payload, currentOffset, ct).ConfigureAwait(false);
                        AdjustTrackedStagingBytes(payload.Length);
                        intervalHasher.AppendData(payload.Span);
                        currentOffset += payload.Length;
                        bytesTransferredThisCall += payload.Length;
                        bytesSinceFlush += payload.Length;
                    }
                    else if (response.Body is StreamingResponseBody streaming)
                    {
                        while (true)
                        {
                            var read = await streaming.Stream.ReadAsync(chunkBuffer.AsMemory(0, chunkBuffer.Length), ct).ConfigureAwait(false);
                            if (read == 0)
                            {
                                break;
                            }

                            if (currentOffset + read > effectiveMaxBytes)
                            {
                                deleteStagingOnExit = true;
                                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
                                return SizeCapExceededOutcome(executedStrategy, currentOffset + read, effectiveMaxBytes, restartedFromScratch);
                            }

                            // WP05-07: O(1) atomic staging-quota check per chunk; check DriveInfo only at pre-check & flush cadence!
                            if (!HasSufficientDiskAndStagingCapacity(read, checkFreeDiskSpace: false, out var diskErr))
                            {
                                var droppedBytes = currentOffset - lastFlushedOffset;
                                RandomAccess.SetLength(handle, lastFlushedOffset);
                                if (droppedBytes > 0)
                                {
                                    AdjustTrackedStagingBytes(-droppedBytes);
                                }

                                if (lastFlushedOffset == 0)
                                {
                                    deleteStagingOnExit = true;
                                }

                                return DiskFullOutcome(executedStrategy, diskErr);
                            }

                            await EnsureDiskStagingPermitAsync(currentOffset + read, ct).ConfigureAwait(false);
                            await RandomAccess.WriteAsync(handle, chunkBuffer.AsMemory(0, read), currentOffset, ct).ConfigureAwait(false);
                            AdjustTrackedStagingBytes(read);
                            intervalHasher.AppendData(chunkBuffer, 0, read);
                            currentOffset += read;
                            bytesTransferredThisCall += read;
                            bytesSinceFlush += read;

                            if (bytesSinceFlush >= _options.CheckpointFlushIntervalBytes)
                            {
                                // WP05-07: Check physical DriveInfo free space at checkpoint-flush cadence!
                                if (!HasSufficientDiskAndStagingCapacity(additionalBytes: 0, checkFreeDiskSpace: true, out var freeErr))
                                {
                                    var droppedBytes = currentOffset - lastFlushedOffset;
                                    RandomAccess.SetLength(handle, lastFlushedOffset);
                                    if (droppedBytes > 0)
                                    {
                                        AdjustTrackedStagingBytes(-droppedBytes);
                                    }

                                    if (lastFlushedOffset == 0)
                                    {
                                        deleteStagingOnExit = true;
                                    }

                                    return DiskFullOutcome(executedStrategy, freeErr);
                                }

                                // STRICT R09 DURABLE ORDER: FlushToDisk FIRST, ONLY THEN SaveCheckpointAsync!
                                RandomAccess.FlushToDisk(handle);
                                lastFlushedOffset = currentOffset;

                                var intervalSha = Convert.ToHexStringLower(intervalHasher.GetHashAndReset());
                                chunkDigests.Add(new ChunkDigestEntry(intervalStartOffset, bytesSinceFlush, intervalSha));
                                intervalStartOffset = currentOffset;
                                bytesSinceFlush = 0;

                                if (!isCompressed)
                                {
                                    currentCheckpointVersion++;
                                    var cp = new AssetCheckpointRecord(
                                        AssetId: request.AssetId,
                                        TenantId: request.TenantId,
                                        SourceId: request.SourceId,
                                        CanonicalUrl: request.CanonicalUrl,
                                        StrongETag: strongETag,
                                        LastModified: lastModified,
                                        TotalBytes: expectedTotalBytes,
                                        FlushedBytes: currentOffset,
                                        StagingKey: null,
                                        StagingFilePath: stagingFilePath,
                                        MultipartUploadId: null,
                                        UploadedPartsJson: "[]",
                                        RunningHashOrChunkDigestsJson: JsonSerializer.Serialize(chunkDigests),
                                        Version: currentCheckpointVersion,
                                        UpdatedAtUtc: _options.TimeProvider.GetUtcNow());

                                    // WP05-06: Inspect CAS return from SaveCheckpointAsync and abort cleanly on version conflict!
                                    var saved = await _catalogStore.SaveCheckpointAsync(cp, ct).ConfigureAwait(false);
                                    if (!saved)
                                    {
                                        return StaleCheckpointConflictOutcome(executedStrategy, bytesTransferredThisCall, usedRangeResume, resumedFromOffset, restartedFromScratch);
                                    }

                                    latestCheckpoint = cp;

                                    if (request.OnCheckpointSavedAsync is not null)
                                    {
                                        await request.OnCheckpointSavedAsync(cp, ct).ConfigureAwait(false);
                                    }
                                }
                            }
                        }
                    }

                    // Final flush before closing handle and releasing HTTP resources!
                    RandomAccess.FlushToDisk(handle);
                    if (bytesSinceFlush > 0 && !isCompressed)
                    {
                        var tailSha = Convert.ToHexStringLower(intervalHasher.GetHashAndReset());
                        chunkDigests.Add(new ChunkDigestEntry(intervalStartOffset, bytesSinceFlush, tailSha));
                        currentCheckpointVersion++;
                        var finalCp = new AssetCheckpointRecord(
                            AssetId: request.AssetId,
                            TenantId: request.TenantId,
                            SourceId: request.SourceId,
                            CanonicalUrl: request.CanonicalUrl,
                            StrongETag: strongETag,
                            LastModified: lastModified,
                            TotalBytes: expectedTotalBytes ?? currentOffset,
                            FlushedBytes: currentOffset,
                            StagingKey: null,
                            StagingFilePath: stagingFilePath,
                            MultipartUploadId: null,
                            UploadedPartsJson: "[]",
                            RunningHashOrChunkDigestsJson: JsonSerializer.Serialize(chunkDigests),
                            Version: currentCheckpointVersion,
                            UpdatedAtUtc: _options.TimeProvider.GetUtcNow());

                        var saved = await _catalogStore.SaveCheckpointAsync(finalCp, ct).ConfigureAwait(false);
                        if (!saved)
                        {
                            return StaleCheckpointConflictOutcome(executedStrategy, bytesTransferredThisCall, usedRangeResume, resumedFromOffset, restartedFromScratch);
                        }

                        latestCheckpoint = finalCp;
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(chunkBuffer);
                }
            }

            // WP05-07: Dispose CrawlResponse & release RequestConcurrency + HTTP connection + download BufferedBytes
            // IMMEDIATELY once body reading finishes — BEFORE full-file SHA-256 verification, IObjectStore upload, and catalog commit!
            await releaseHttpResourcesAsync().ConfigureAwait(false);

            if (expectedTotalBytes.HasValue && currentOffset != expectedTotalBytes.Value)
            {
                return new AssetDownloadOutcome(
                    AssetDownloadStatus.Failed,
                    Object: null,
                    Reference: null,
                    BytesTransferred: bytesTransferredThisCall,
                    ContentSha256: null,
                    UsedRangeResume: usedRangeResume,
                    ResumedFromOffset: resumedFromOffset,
                    RestartedFromScratch: restartedFromScratch,
                    ExecutedStrategy: executedStrategy,
                    ErrorCategory: ErrorCategory.TransientNetwork,
                    ErrorMessage: string.Create(
                        CultureInfo.InvariantCulture,
                        $"Truncated staged download: expected {expectedTotalBytes.Value} total bytes, staged {currentOffset} bytes."));
            }

            // Full-file SHA-256 verification before atomic publication to IObjectStore!
            var (verifiedSize, fullSha256) = await ComputeFileSha256Async(stagingFilePath, ct).ConfigureAwait(false);
            if (verifiedSize != currentOffset)
            {
                throw new IOException($"Staged file length ({verifiedSize}) disagreed with flushed offset ({currentOffset}).");
            }

            if (!string.IsNullOrEmpty(request.ExpectedSha256) &&
                !FixedTimeEqualsAscii(request.ExpectedSha256, fullSha256))
            {
                deleteStagingOnExit = true;
                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
                return new AssetDownloadOutcome(
                    AssetDownloadStatus.Failed,
                    Object: null,
                    Reference: null,
                    BytesTransferred: bytesTransferredThisCall,
                    ContentSha256: fullSha256,
                    UsedRangeResume: usedRangeResume,
                    ResumedFromOffset: resumedFromOffset,
                    RestartedFromScratch: restartedFromScratch,
                    ExecutedStrategy: executedStrategy,
                    ErrorCategory: ErrorCategory.ParseSchemaError,
                    ErrorMessage: $"Asset SHA-256 mismatch: expected '{request.ExpectedSha256}', computed '{fullSha256}'.");
            }

            var publish = await UploadAndCommitStagedFileAsync(
                request,
                stagingFilePath,
                verifiedSize,
                fullSha256,
                mediaType,
                strongETag ?? (isCompressed ? null : responseETag),
                lastModified,
                effectiveMaxBytes,
                latestCheckpoint,
                currentCheckpointVersion,
                ct).ConfigureAwait(false);

            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetId, ct).ConfigureAwait(false);
            deleteStagingOnExit = true;

            return new AssetDownloadOutcome(
                publish.CreatedNewObject ? AssetDownloadStatus.Completed : AssetDownloadStatus.DeduplicatedCas,
                publish.Object,
                publish.Reference,
                BytesTransferred: bytesTransferredThisCall,
                ContentSha256: fullSha256,
                UsedRangeResume: usedRangeResume,
                ResumedFromOffset: resumedFromOffset,
                RestartedFromScratch: restartedFromScratch,
                ExecutedStrategy: executedStrategy);
        }
        catch (StaleCheckpointConflictException)
        {
            return StaleCheckpointConflictOutcome(
                executedStrategy,
                bytesTransferredThisCall,
                usedRangeResume,
                resumedFromOffset,
                restartedFromScratch);
        }
        catch (ObjectStoreException ex) when (ex.ErrorKind == ObjectStoreErrorKind.DiskFull)
        {
            return DiskFullOutcome(executedStrategy, ex.Message);
        }
        catch (IOException ex) when (IsDiskFullException(ex))
        {
            return DiskFullOutcome(executedStrategy, ex.Message);
        }
        finally
        {
            if (deleteStagingOnExit)
            {
                DeleteStagingFileAndAdjustCounter(stagingFilePath);
            }

            await ReleasePermitsQuietlyAsync(diskPermits).ConfigureAwait(false);
        }
    }

    private async ValueTask<AssetPublishResult> UploadAndCommitStagedFileAsync(
        AssetDownloadRequest request,
        string stagingFilePath,
        long verifiedSize,
        string fullSha256,
        string mediaType,
        string? etag,
        DateTimeOffset? lastModified,
        long effectiveMaxBytes,
        AssetCheckpointRecord? existingCheckpoint,
        long currentCheckpointVersion,
        CancellationToken ct)
    {
        // WP05-05: Publish committed CAS object under "assets" namespace!
        var targetKey = BuildCommittedAssetKey(request.TenantId, fullSha256);
        ObjectWriteReceipt receipt;

        if (verifiedSize >= _options.MultipartUploadThresholdBytes &&
            _objectStore.Capabilities.HasFlag(ObjectStoreCapabilities.Multipart))
        {
            receipt = await UploadFileMultipartAsync(
                request,
                targetKey,
                stagingFilePath,
                verifiedSize,
                mediaType,
                existingCheckpoint,
                currentCheckpointVersion,
                ct).ConfigureAwait(false);
        }
        else
        {
            using var fs = new FileStream(
                stagingFilePath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                _options.ChunkBufferBytes,
                FileOptions.Asynchronous | FileOptions.SequentialScan);

            receipt = await _objectStore.PutAsync(
                targetKey,
                fs,
                new ObjectWriteOptions(
                    conditionalCreate: false,
                    contentType: mediaType,
                    expectedSha256: fullSha256,
                    maxBytes: effectiveMaxBytes),
                ct).ConfigureAwait(false);
        }

        var head = await _objectStore.HeadAsync(targetKey, ct).ConfigureAwait(false);
        if (head is null || head.SizeBytes != verifiedSize)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.TransientIo,
                $"Durability verification HeadAsync failed for object '{targetKey.FullObjectPath}'.");
        }

        return await CommitCatalogAndValidatorAsync(
            request,
            targetKey,
            receipt,
            verifiedSize,
            fullSha256,
            mediaType,
            etag,
            lastModified,
            ct).ConfigureAwait(false);
    }

    private async ValueTask<ObjectWriteReceipt> UploadFileMultipartAsync(
        AssetDownloadRequest request,
        ObjectKey targetKey,
        string filePath,
        long totalSize,
        string mediaType,
        AssetCheckpointRecord? existingCheckpoint,
        long currentCheckpointVersion,
        CancellationToken ct)
    {
        // WP05-11: Auto-scale effectivePartSize so total part count NEVER exceeds S3's 10,000-part limit!
        var minPartSizeFor10kLimit = (totalSize + (MaxMultipartPartCount - 1L)) / MaxMultipartPartCount;
        var effectivePartSize = Math.Max(_options.MultipartPartSizeBytes, Math.Max(1L, minPartSizeFor10kLimit));

        var session = await _objectStore.BeginMultipartAsync(targetKey, mediaType, ct).ConfigureAwait(false);
        var uploadedParts = new List<UploadedPartInfo>();
        var cpVersion = Math.Max(currentCheckpointVersion, existingCheckpoint?.Version ?? 0);

        async ValueTask PersistMultipartCheckpointAsync(CancellationToken token)
        {
            cpVersion++;
            var cp = new AssetCheckpointRecord(
                AssetId: request.AssetId,
                TenantId: request.TenantId,
                SourceId: request.SourceId,
                CanonicalUrl: request.CanonicalUrl,
                StrongETag: existingCheckpoint?.StrongETag,
                LastModified: existingCheckpoint?.LastModified,
                TotalBytes: totalSize,
                FlushedBytes: totalSize,
                StagingKey: targetKey.FullObjectPath,
                StagingFilePath: filePath,
                MultipartUploadId: session.UploadId,
                UploadedPartsJson: JsonSerializer.Serialize(uploadedParts),
                RunningHashOrChunkDigestsJson: existingCheckpoint?.RunningHashOrChunkDigestsJson ?? "[]",
                Version: cpVersion,
                UpdatedAtUtc: _options.TimeProvider.GetUtcNow());

            // WP05-19: Honor CAS bool return of SaveCheckpointAsync so stale writers abort multipart cleanly!
            var saved = await _catalogStore.SaveCheckpointAsync(cp, token).ConfigureAwait(false);
            if (!saved)
            {
                throw new StaleCheckpointConflictException();
            }
        }

        try
        {
            // WP05-11: Persist MultipartUploadId immediately so orphan GC protects this active multipart upload!
            await PersistMultipartCheckpointAsync(ct).ConfigureAwait(false);

            var partNumber = 1;
            long offset = 0;

            using var handle = File.OpenHandle(filePath, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous);
            while (offset < totalSize)
            {
                var partLen = Math.Min(effectivePartSize, totalSize - offset);
                using var sliceStream = new FileSliceReadStream(handle, offset, partLen);
                var partInfo = await _objectStore.UploadPartAsync(session, partNumber, sliceStream, partLen, ct)
                    .ConfigureAwait(false);
                uploadedParts.Add(partInfo);
                offset += partLen;
                if (partNumber == 1 || (partNumber % 64) == 0 || offset >= totalSize)
                {
                    await PersistMultipartCheckpointAsync(ct).ConfigureAwait(false);
                }

                partNumber++;
            }

            return await _objectStore.CompleteMultipartAsync(session, uploadedParts, ct).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await _objectStore.AbortMultipartAsync(session, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Preserve original failure.
            }

            throw;
        }
    }

    private async ValueTask<AssetPublishResult> CommitCatalogAndValidatorAsync(
        AssetDownloadRequest request,
        ObjectKey targetKey,
        ObjectWriteReceipt receipt,
        long verifiedSize,
        string fullSha256,
        string mediaType,
        string? remoteETag,
        DateTimeOffset? remoteLastModified,
        CancellationToken ct)
    {
        var nowUtc = _options.TimeProvider.GetUtcNow();
        var retention = request.RetentionPeriod ?? _options.DefaultRetentionPeriod;
        var retentionUntil = retention.HasValue ? nowUtc + retention.Value : (DateTimeOffset?)null;

        var candidateObj = new AssetObjectRecord(
            ObjectId: $"obj-{Guid.NewGuid():N}",
            TenantId: request.TenantId,
            ContentSha256: fullSha256,
            SizeBytes: verifiedSize,
            MediaType: mediaType,
            StoreId: _objectStore.StoreId,
            ObjectKey: targetKey.FullObjectPath,
            DurabilityClass: receipt.DurabilityClass,
            ETag: receipt.ETag,
            CreatedAtUtc: nowUtc,
            RetentionUntilUtc: retentionUntil);

        var reference = new AssetReferenceRecord(
            ReferenceId: $"ref-{Guid.NewGuid():N}",
            ObjectId: candidateObj.ObjectId,
            TenantId: request.TenantId,
            RunId: request.RunId,
            TaskId: request.TaskId,
            SourceId: request.SourceId,
            CanonicalUrl: request.CanonicalUrl,
            CreatedAtUtc: nowUtc);

        var publish = await _catalogStore.PublishObjectAndReferenceAsync(candidateObj, reference, ct)
            .ConfigureAwait(false);

        // On per-tenant CAS hit, immediately remove the redundant newly uploaded physical object so ONLY 1 physical object remains!
        if (!publish.CreatedNewObject)
        {
            try
            {
                await _objectStore.DeleteAsync(targetKey, ct).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup of duplicate object key.
            }
        }

        if (request.UseConditionalValidators && (!string.IsNullOrWhiteSpace(remoteETag) || remoteLastModified.HasValue))
        {
            await _catalogStore.UpsertUrlValidatorAsync(
                new AssetUrlValidatorRecord(
                    request.TenantId,
                    request.SourceId,
                    request.AuthScope,
                    request.CanonicalUrl,
                    remoteETag,
                    remoteLastModified,
                    publish.Object.ObjectId,
                    nowUtc),
                ct).ConfigureAwait(false);
        }

        return publish;
    }

    private static IReadOnlyList<KeyValuePair<string, string>> BuildRequestHeaders(
        IReadOnlyList<KeyValuePair<string, string>> baseHeaders,
        bool attemptResume,
        long resumeOffset,
        AssetCheckpointRecord? checkpoint,
        AssetUrlValidatorRecord? urlValidator)
    {
        var headers = new List<KeyValuePair<string, string>>(baseHeaders.Count + 4);
        for (var i = 0; i < baseHeaders.Count; i++)
        {
            var key = baseHeaders[i].Key;
            if (string.Equals(key, "Accept-Encoding", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(key, "Range", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(key, "If-Range", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(key, "If-None-Match", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(key, "If-Modified-Since", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            headers.Add(baseHeaders[i]);
        }

        // Always request uncompressed identity representation for byte-exact asset storage & Range offsets (RFC 9110 §14 / §9.2).
        headers.Add(new KeyValuePair<string, string>("Accept-Encoding", "identity"));

        if (attemptResume && checkpoint is not null && IsStrongETag(checkpoint.StrongETag))
        {
            headers.Add(new KeyValuePair<string, string>(
                "Range",
                string.Create(CultureInfo.InvariantCulture, $"bytes={resumeOffset}-")));
            headers.Add(new KeyValuePair<string, string>("If-Range", checkpoint.StrongETag!.Trim()));
        }
        else if (urlValidator is not null)
        {
            if (!string.IsNullOrWhiteSpace(urlValidator.ETag))
            {
                headers.Add(new KeyValuePair<string, string>("If-None-Match", urlValidator.ETag.Trim()));
            }

            if (urlValidator.LastModified.HasValue)
            {
                headers.Add(new KeyValuePair<string, string>(
                    "If-Modified-Since",
                    urlValidator.LastModified.Value.ToUniversalTime().ToString("R", CultureInfo.InvariantCulture)));
            }
        }

        return headers;
    }

    private static IReadOnlyList<KeyValuePair<string, string>> StripSensitiveRedirectHeaders(
        IReadOnlyList<KeyValuePair<string, string>> headers)
    {
        if (headers.Count == 0)
        {
            return headers;
        }

        var filtered = new List<KeyValuePair<string, string>>(headers.Count);
        for (var i = 0; i < headers.Count; i++)
        {
            if (!SensitiveRedirectHeaders.Contains(headers[i].Key))
            {
                filtered.Add(headers[i]);
            }
        }

        return filtered;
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

    private static bool HasNonIdentityContentEncoding(TransportMetadata metadata)
    {
        for (var i = 0; i < metadata.Headers.Count; i++)
        {
            if (!string.Equals(metadata.Headers[i].Key, "Content-Encoding", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var value = metadata.Headers[i].Value;
            if (string.IsNullOrWhiteSpace(value))
            {
                continue;
            }

            foreach (var rawToken in value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                if (!string.Equals(rawToken, "identity", StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private bool HasSufficientDiskAndStagingCapacity(long additionalBytes, bool checkFreeDiskSpace, out string reason)
    {
        if (checkFreeDiskSpace && _options.MinFreeDiskBytes > 0)
        {
            long availableFree;
            if (_options.FreeDiskSpaceProvider is not null)
            {
                availableFree = _options.FreeDiskSpaceProvider();
            }
            else
            {
                var root = Path.GetPathRoot(_stagingRoot);
                availableFree = string.IsNullOrEmpty(root) ? long.MaxValue : new DriveInfo(root).AvailableFreeSpace;
            }

            if (availableFree - additionalBytes < _options.MinFreeDiskBytes)
            {
                reason = string.Create(
                    CultureInfo.InvariantCulture,
                    $"Disk-full backpressure: available free space ({availableFree} bytes) below MinFreeDiskBytes ({_options.MinFreeDiskBytes} bytes).");
                return false;
            }
        }

        var currentStagingBytes = Volatile.Read(ref _trackedStagingBytes);
        if (currentStagingBytes + additionalBytes > _options.MaxStagingBytes)
        {
            reason = string.Create(
                CultureInfo.InvariantCulture,
                $"Staging-quota backpressure: staged bytes ({currentStagingBytes} + {additionalBytes}) exceeds MaxStagingBytes ({_options.MaxStagingBytes} bytes).");
            return false;
        }

        reason = string.Empty;
        return true;
    }

    private void AdjustTrackedStagingBytes(long delta)
    {
        if (delta == 0)
        {
            return;
        }

        while (true)
        {
            var current = Volatile.Read(ref _trackedStagingBytes);
            var next = current + delta;
            if (next < 0)
            {
                next = 0;
            }

            if (Interlocked.CompareExchange(ref _trackedStagingBytes, next, current) == current)
            {
                return;
            }
        }
    }

    private static long ComputeDirectoryBytes(string directory)
    {
        if (!Directory.Exists(directory))
        {
            return 0;
        }

        long total = 0;
        foreach (var file in Directory.EnumerateFiles(directory, "*", SearchOption.TopDirectoryOnly))
        {
            try
            {
                var info = new FileInfo(file);
                if (info.Exists)
                {
                    total += info.Length;
                }
            }
            catch (IOException)
            {
                // Ignore concurrently deleted temp files.
            }
        }

        return total;
    }

    private string BuildStagingFilePath(TenantId tenantId, AssetId assetId)
    {
        // WP05-02: Isolate staging files strictly by (TenantId, AssetId) so cross-tenant identical AssetIds never collide!
        var hash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes($"{tenantId.Value}\0{assetId.Value}")));
        return Path.Combine(_stagingRoot, $"stage-{hash}.part");
    }

    private bool IsSafeStagingPath(string? candidatePath)
    {
        if (string.IsNullOrWhiteSpace(candidatePath))
        {
            return false;
        }

        try
        {
            if (IsReparsePoint(_stagingRoot))
            {
                return false;
            }

            var full = Path.GetFullPath(candidatePath);
            if (!full.StartsWith(_stagingRootWithSeparator, PathComparison))
            {
                return false;
            }

            var relative = Path.GetRelativePath(_stagingRoot, full);
            var current = _stagingRoot;
            foreach (var segment in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
            {
                current = Path.Combine(current, segment);
                if (!Path.Exists(current))
                {
                    break;
                }

                if (IsReparsePoint(current))
                {
                    return false;
                }
            }

            return true;
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException or IOException)
        {
            return false;
        }
    }

    private void ResetStagingPath(ref string? stagingFilePath)
    {
        if (!string.IsNullOrWhiteSpace(stagingFilePath))
        {
            if (IsSafeStagingPath(stagingFilePath))
            {
                DeleteStagingFileAndAdjustCounter(stagingFilePath);
            }

            stagingFilePath = null;
        }
    }

    private void DeleteStagingFileAndAdjustCounter(string path, long fallbackTrackedSize = 0)
    {
        long observedLength = fallbackTrackedSize;
        try
        {
            var info = new FileInfo(path);
            if (info.Exists)
            {
                observedLength = info.Length;
                info.Delete();
                if (observedLength > 0)
                {
                    AdjustTrackedStagingBytes(-observedLength);
                }
            }
            else if (fallbackTrackedSize > 0)
            {
                AdjustTrackedStagingBytes(-fallbackTrackedSize);
            }
        }
        catch (IOException)
        {
            // Best-effort cleanup.
        }
    }

    private static async ValueTask<bool> VerifyChunkDigestsPrefixAsync(
        string stagingFilePath,
        AssetCheckpointRecord checkpoint,
        CancellationToken ct)
    {
        // WP05-06: When FlushedBytes > 0, missing, empty, or corrupted chunk digests MUST fail verification and force fresh download!
        if (!TryDeserializeChunkDigests(checkpoint.RunningHashOrChunkDigestsJson, out var digests))
        {
            return checkpoint.FlushedBytes == 0;
        }

        if (digests.Count == 0)
        {
            return checkpoint.FlushedBytes == 0;
        }

        using var handle = File.OpenHandle(stagingFilePath, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous);
        var buf = ArrayPool<byte>.Shared.Rent(64 * 1024);
        try
        {
            long expectedOffset = 0;
            for (var i = 0; i < digests.Count; i++)
            {
                var d = digests[i];
                if (d is null || d.Offset != expectedOffset || d.Length <= 0 || string.IsNullOrWhiteSpace(d.Sha256Hex))
                {
                    return false;
                }

                using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                long remaining = d.Length;
                long pos = d.Offset;
                while (remaining > 0)
                {
                    var toRead = (int)Math.Min(buf.Length, remaining);
                    var read = await RandomAccess.ReadAsync(handle, buf.AsMemory(0, toRead), pos, ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        return false;
                    }

                    hasher.AppendData(buf, 0, read);
                    pos += read;
                    remaining -= read;
                }

                var actualSha = Convert.ToHexStringLower(hasher.GetHashAndReset());
                if (!FixedTimeEqualsAscii(d.Sha256Hex, actualSha))
                {
                    return false;
                }

                expectedOffset += d.Length;
            }

            return expectedOffset == checkpoint.FlushedBytes;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
    }

    private static bool TryDeserializeChunkDigests(string json, out List<ChunkDigestEntry> digests)
    {
        digests = [];
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        try
        {
            var parsed = JsonSerializer.Deserialize<List<ChunkDigestEntry>>(json);
            if (parsed is null)
            {
                return false;
            }

            digests = parsed;
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static async ValueTask<(long SizeBytes, string Sha256Hex)> ComputeFileSha256Async(
        string filePath,
        CancellationToken ct)
    {
        using var fs = new FileStream(
            filePath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            64 * 1024,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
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
                hasher.AppendData(buffer, 0, read);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        return (total, Convert.ToHexStringLower(hasher.GetHashAndReset()));
    }

    private static void ReturnPooledSegments(List<(byte[] Buffer, int Count)> segments)
    {
        for (var i = 0; i < segments.Count; i++)
        {
            ArrayPool<byte>.Shared.Return(segments[i].Buffer);
        }

        segments.Clear();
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
                // Never mask primary failure.
            }
        }
    }

    private static async ValueTask ReleasePermitsQuietlyAsync(List<IResourcePermit> permits)
    {
        for (var i = permits.Count - 1; i >= 0; i--)
        {
            try
            {
                await permits[i].DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Never mask primary failure.
            }
        }

        permits.Clear();
    }

    private static bool IsReparsePoint(string path)
    {
        try
        {
            return (File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return false;
        }
    }

    private static AssetReference ToAssetReference(AssetId assetId, AssetObjectRecord obj) =>
        new(
            assetId,
            obj.TenantId,
            obj.StoreId,
            obj.ObjectKey,
            obj.ContentSha256,
            obj.SizeBytes,
            obj.MediaType,
            obj.ETag);

    private static AssetDownloadOutcome SizeCapExceededOutcome(
        AssetDownloadStrategy strategy,
        long observedBytes,
        long maxBytes,
        bool restartedFromScratch) =>
        new(
            AssetDownloadStatus.Failed,
            Object: null,
            Reference: null,
            BytesTransferred: observedBytes,
            ContentSha256: null,
            UsedRangeResume: false,
            ResumedFromOffset: 0,
            RestartedFromScratch: restartedFromScratch,
            ExecutedStrategy: strategy,
            ErrorCategory: ErrorCategory.ResourceExhausted,
            ErrorMessage: string.Create(
                CultureInfo.InvariantCulture,
                $"Asset stream exceeded ExpectedMaxBytes cap ({maxBytes} bytes)."));

    private static AssetDownloadOutcome StaleCheckpointConflictOutcome(
        AssetDownloadStrategy strategy,
        long transferredBytes,
        bool usedRangeResume,
        long resumedFromOffset,
        bool restartedFromScratch) =>
        new(
            AssetDownloadStatus.Failed,
            Object: null,
            Reference: null,
            BytesTransferred: transferredBytes,
            ContentSha256: null,
            UsedRangeResume: usedRangeResume,
            ResumedFromOffset: resumedFromOffset,
            RestartedFromScratch: restartedFromScratch,
            ExecutedStrategy: strategy,
            ErrorCategory: ErrorCategory.LeaseLost,
            ErrorMessage: "Stale asset download checkpoint version conflict detected; aborting to preserve newer owner.");

    private static AssetDownloadOutcome DiskFullOutcome(AssetDownloadStrategy strategy, string message) =>
        new(
            AssetDownloadStatus.DiskFullBackpressure,
            Object: null,
            Reference: null,
            BytesTransferred: 0,
            ContentSha256: null,
            UsedRangeResume: false,
            ResumedFromOffset: 0,
            RestartedFromScratch: false,
            ExecutedStrategy: strategy,
            ErrorCategory: ErrorCategory.ResourceExhausted,
            ErrorMessage: message);

    private static bool FixedTimeEqualsAscii(string expected, string actual)
    {
        var e = Encoding.ASCII.GetBytes(expected.Trim().ToLowerInvariant());
        var a = Encoding.ASCII.GetBytes(actual.Trim().ToLowerInvariant());
        return e.Length == a.Length && CryptographicOperations.FixedTimeEquals(e, a);
    }

    private static bool IsDiskFullException(IOException ex)
    {
        var hr = ex.HResult;
        var low = hr & 0xFFFF;
        return hr == WinErrorDiskFull ||
               hr == WinErrorHandleDiskFull ||
               low == PosixEnospc ||
               low == PosixEdquot;
    }

    private static void TryDeleteFileQuietly(string path)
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

    private sealed class StaleCheckpointConflictException : Exception;

    private sealed record ChunkDigestEntry(long Offset, long Length, string Sha256Hex);

    private sealed class SegmentedBufferReadStream(
        List<(byte[] Buffer, int Count)> segments,
        long totalLength) : Stream
    {
        private int _segmentIndex;
        private int _segmentOffset;
        private long _position;

        public override bool CanRead => true;
        public override bool CanSeek => true;
        public override bool CanWrite => false;
        public override long Length => totalLength;
        public override long Position
        {
            get => _position;
            set
            {
                ArgumentOutOfRangeException.ThrowIfNegative(value);
                ArgumentOutOfRangeException.ThrowIfGreaterThan(value, totalLength);
                _position = value;
                _segmentIndex = 0;
                _segmentOffset = 0;
                var rem = value;
                while (_segmentIndex < segments.Count && rem >= segments[_segmentIndex].Count)
                {
                    rem -= segments[_segmentIndex].Count;
                    _segmentIndex++;
                }

                _segmentOffset = (int)rem;
            }
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            if (count <= 0 || _position >= totalLength)
            {
                return 0;
            }

            var totalCopied = 0;
            while (totalCopied < count && _segmentIndex < segments.Count)
            {
                var (segBuf, segLen) = segments[_segmentIndex];
                var avail = segLen - _segmentOffset;
                if (avail <= 0)
                {
                    _segmentIndex++;
                    _segmentOffset = 0;
                    continue;
                }

                var toCopy = Math.Min(count - totalCopied, avail);
                Buffer.BlockCopy(segBuf, _segmentOffset, buffer, offset + totalCopied, toCopy);
                _segmentOffset += toCopy;
                _position += toCopy;
                totalCopied += toCopy;
            }

            return totalCopied;
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (buffer.IsEmpty || _position >= totalLength)
            {
                return ValueTask.FromResult(0);
            }

            var totalCopied = 0;
            while (totalCopied < buffer.Length && _segmentIndex < segments.Count)
            {
                var (segBuf, segLen) = segments[_segmentIndex];
                var avail = segLen - _segmentOffset;
                if (avail <= 0)
                {
                    _segmentIndex++;
                    _segmentOffset = 0;
                    continue;
                }

                var toCopy = Math.Min(buffer.Length - totalCopied, avail);
                segBuf.AsSpan(_segmentOffset, toCopy).CopyTo(buffer.Span.Slice(totalCopied, toCopy));
                _segmentOffset += toCopy;
                _position += toCopy;
                totalCopied += toCopy;
            }

            return ValueTask.FromResult(totalCopied);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            Task.FromResult(Read(buffer, offset, count));

        public override long Seek(long offset, SeekOrigin origin)
        {
            Position = origin switch
            {
                SeekOrigin.Begin => offset,
                SeekOrigin.Current => _position + offset,
                SeekOrigin.End => totalLength + offset,
                _ => throw new ArgumentOutOfRangeException(nameof(origin)),
            };
            return _position;
        }

        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class FileSliceReadStream(SafeFileHandle handle, long baseOffset, long length) : Stream
    {
        private long _position;

        public override bool CanRead => true;
        public override bool CanSeek => true;
        public override bool CanWrite => false;
        public override long Length => length;
        public override long Position
        {
            get => _position;
            set
            {
                ArgumentOutOfRangeException.ThrowIfNegative(value);
                ArgumentOutOfRangeException.ThrowIfGreaterThan(value, length);
                _position = value;
            }
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var remaining = length - _position;
            if (remaining <= 0 || count <= 0)
            {
                return 0;
            }

            var toRead = (int)Math.Min(count, remaining);
            var read = RandomAccess.Read(handle, buffer.AsSpan(offset, toRead), baseOffset + _position);
            _position += read;
            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var remaining = length - _position;
            if (remaining <= 0 || buffer.IsEmpty)
            {
                return 0;
            }

            var toRead = (int)Math.Min(buffer.Length, remaining);
            var read = await RandomAccess.ReadAsync(handle, buffer[..toRead], baseOffset + _position, cancellationToken)
                .ConfigureAwait(false);
            _position += read;
            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin)
        {
            var target = origin switch
            {
                SeekOrigin.Begin => offset,
                SeekOrigin.Current => _position + offset,
                SeekOrigin.End => length + offset,
                _ => throw new ArgumentOutOfRangeException(nameof(origin)),
            };
            Position = target;
            return _position;
        }

        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
