using System.Buffers;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Amazon;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Storage.S3;

/// <summary>
/// Production S3-compatible <see cref="IObjectStore"/> backed by <c>AWSSDK.S3</c> (<see cref="IAmazonS3"/> / <see cref="AmazonS3Client"/>).
/// Supports AWS S3, SeaweedFS, Means (explicit single-namespace <see cref="StoreId"/> routing without blind round-robin),
/// and MinIO-compatible endpoints with capability advertisement, conditional create (<c>If-None-Match: *</c>),
/// SHA-256 verification, byte-range reads, full multipart uploads, and staging orphan discovery (TECHNICAL-SPEC.md §12.5.2).
/// </summary>
public sealed class S3ObjectStore : IObjectStore, IObjectStorePrefixLister, IDisposable
{
    private const string Sha256MetadataKey = "crawler-sha256";
    private const int CopyBufferBytes = 64 * 1024;
    private const int WinErrorDiskFull = unchecked((int)0x80070070);
    private const int WinErrorHandleDiskFull = unchecked((int)0x80070027);
    private const int PosixEnospc = 28;
    private const int PosixEdquot = 122;

    private readonly S3ObjectStoreOptions _options;
    private readonly IAmazonS3 _client;
    private readonly bool _ownsClient;
    private int _disposed;

    /// <summary>Initializes an <see cref="S3ObjectStore"/> owning a configured <see cref="AmazonS3Client"/>.</summary>
    public S3ObjectStore(S3ObjectStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        _options = options;
        _client = CreateClient(options);
        _ownsClient = true;
    }

    /// <summary>Initializes an <see cref="S3ObjectStore"/> wrapping an externally managed <see cref="IAmazonS3"/> client.</summary>
    public S3ObjectStore(S3ObjectStoreOptions options, IAmazonS3 client, bool ownsClient = false)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(client);
        options.Validate();

        _options = options;
        _client = client;
        _ownsClient = ownsClient;
    }

    /// <inheritdoc />
    public string StoreId => _options.StoreId;

    /// <summary>Gets the configured provider compatibility profile.</summary>
    public S3ProviderProfile Profile => _options.Profile;

    /// <inheritdoc />
    public StorageDurabilityClass DurabilityClass => _options.DurabilityClass;

    /// <inheritdoc />
    public ObjectStoreCapabilities Capabilities
    {
        get
        {
            var caps =
                ObjectStoreCapabilities.Checksum |
                ObjectStoreCapabilities.RangeRead |
                ObjectStoreCapabilities.Multipart |
                ObjectStoreCapabilities.DurabilityClass;

            if (_options.EnableConditionalCreate)
            {
                caps |= ObjectStoreCapabilities.ConditionalCreate;
            }

            if (_options.EnableVersioning)
            {
                caps |= ObjectStoreCapabilities.Versioning;
            }

            return caps;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectWriteReceipt> PutAsync(
        ObjectKey key,
        Stream content,
        ObjectWriteOptions? options = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(content);
        ct.ThrowIfCancellationRequested();

        var writeOpts = options ?? ObjectWriteOptions.Default;
        if (writeOpts.ConditionalCreate && !Capabilities.HasFlag(ObjectStoreCapabilities.ConditionalCreate))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.UnsupportedOperation,
                $"S3 store '{StoreId}' (profile '{Profile}') does not advertise ConditionalCreate capability.");
        }

        var effectiveMaxBytes = writeOpts.MaxBytes.HasValue
            ? Math.Min(writeOpts.MaxBytes.Value, _options.MaxObjectBytes)
            : _options.MaxObjectBytes;

        await using var staged = await StageAndHashAsync(content, effectiveMaxBytes, writeOpts.ExpectedSha256, ct)
            .ConfigureAwait(false);

        var request = new PutObjectRequest
        {
            BucketName = _options.BucketName,
            Key = key.FullObjectPath,
            InputStream = staged.Stream,
            AutoCloseStream = false,
            ContentType = writeOpts.ContentType,
            UseChunkEncoding = _options.UseChunkedPayloadSigning,
            DisablePayloadSigning = false,
        };

        request.Metadata[Sha256MetadataKey] = staged.Sha256Hex;
        if (_options.UseChunkedPayloadSigning)
        {
            request.ChecksumAlgorithm = ChecksumAlgorithm.SHA256;
            request.ChecksumSHA256 = Convert.ToBase64String(staged.Sha256Bytes);
        }

        if (writeOpts.ConditionalCreate)
        {
            request.IfNoneMatch = "*";
        }

        try
        {
            var response = await _client.PutObjectAsync(request, ct).ConfigureAwait(false);
            return new ObjectWriteReceipt(
                StoreId,
                key,
                staged.SizeBytes,
                staged.Sha256Hex,
                response.ETag,
                response.VersionId,
                DurabilityClass,
                CreatedNew: true);
        }
        catch (AmazonS3Exception ex) when (writeOpts.ConditionalCreate && IsPreconditionFailed(ex))
        {
            var existing = await HeadAsync(key, ct).ConfigureAwait(false);
            if (existing is null)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.AlreadyExists,
                    $"Conditional create for '{key.FullObjectPath}' returned HTTP 412 Precondition Failed, and object metadata could not be read.",
                    statusCode: (int)ex.StatusCode,
                    innerException: ex);
            }

            return new ObjectWriteReceipt(
                StoreId,
                key,
                existing.SizeBytes,
                existing.Sha256Hex ?? string.Empty,
                existing.ETag,
                existing.VersionId,
                DurabilityClass,
                CreatedNew: false);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"PutObject '{key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<Stream> GetRangeAsync(
        ObjectKey key,
        long offset = 0,
        long? length = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        if (length.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(length.Value);
        }

        ct.ThrowIfCancellationRequested();

        if (length == 0)
        {
            var meta = await HeadAsync(key, ct).ConfigureAwait(false);
            if (meta is null)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.NotFound,
                    $"Object '{key.FullObjectPath}' was not found in S3 store '{StoreId}'.",
                    statusCode: (int)HttpStatusCode.NotFound);
            }

            if (offset > meta.SizeBytes)
            {
                throw new ArgumentOutOfRangeException(nameof(offset), offset, $"Offset {offset} exceeds object size {meta.SizeBytes}.");
            }

            return new MemoryStream([], writable: false);
        }

        var request = new GetObjectRequest
        {
            BucketName = _options.BucketName,
            Key = key.FullObjectPath,
        };

        if (length.HasValue)
        {
            var endInclusive = checked(offset + length.Value - 1);
            request.ByteRange = new ByteRange(offset, endInclusive);
        }
        else if (offset > 0)
        {
            request.ByteRange = new ByteRange(string.Create(CultureInfo.InvariantCulture, $"bytes={offset}-"));
        }

        try
        {
            var response = await _client.GetObjectAsync(request, ct).ConfigureAwait(false);
            return new S3ResponseOwningStream(response);
        }
        catch (AmazonS3Exception ex) when (
            ex.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable ||
            string.Equals(ex.ErrorCode, "InvalidRange", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentOutOfRangeException(
                nameof(offset),
                offset,
                $"Range request for '{key.FullObjectPath}' was not satisfiable (HTTP 416).");
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"GetObject '{key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectMetadata?> HeadAsync(ObjectKey key, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();

        var request = new GetObjectMetadataRequest
        {
            BucketName = _options.BucketName,
            Key = key.FullObjectPath,
        };

        try
        {
            var response = await _client.GetObjectMetadataAsync(request, ct).ConfigureAwait(false);
            var sha = ExtractSha256Metadata(response.Metadata);
            var lastMod = response.LastModified.HasValue
                ? new DateTimeOffset(DateTime.SpecifyKind(response.LastModified.Value, DateTimeKind.Utc))
                : DateTimeOffset.UtcNow;

            return new ObjectMetadata(
                StoreId,
                key,
                response.ContentLength,
                sha,
                response.ETag,
                response.VersionId,
                response.Headers.ContentType,
                DurabilityClass,
                lastMod);
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            return null;
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"HeadObject '{key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteAsync(ObjectKey key, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();

        try
        {
            var request = new DeleteObjectRequest
            {
                BucketName = _options.BucketName,
                Key = key.FullObjectPath,
            };
            await _client.DeleteObjectAsync(request, ct).ConfigureAwait(false);
            return true;
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            return false;
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"DeleteObject '{key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<MultipartUploadSession> BeginMultipartAsync(
        ObjectKey key,
        string? contentType = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(key);
        ct.ThrowIfCancellationRequested();

        var resolvedContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType.Trim();
        var request = new InitiateMultipartUploadRequest
        {
            BucketName = _options.BucketName,
            Key = key.FullObjectPath,
            ContentType = resolvedContentType,
        };

        try
        {
            var response = await _client.InitiateMultipartUploadAsync(request, ct).ConfigureAwait(false);
            return new MultipartUploadSession(
                StoreId,
                key,
                response.UploadId,
                resolvedContentType,
                DateTimeOffset.UtcNow);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"InitiateMultipartUpload '{key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<UploadedPartInfo> UploadPartAsync(
        MultipartUploadSession session,
        int partNumber,
        Stream content,
        long? expectedLength = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(content);
        if (partNumber is < 1 or > 10_000)
        {
            throw new ArgumentOutOfRangeException(nameof(partNumber), partNumber, "PartNumber must be between 1 and 10000.");
        }

        if (!string.Equals(session.StoreId, StoreId, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Multipart session belongs to store '{session.StoreId}', not '{StoreId}'.", nameof(session));
        }

        ct.ThrowIfCancellationRequested();

        var maxPartBytes = expectedLength ?? _options.MaxObjectBytes;
        await using var staged = await StageAndHashAsync(content, maxPartBytes, expectedSha256: null, ct)
            .ConfigureAwait(false);

        if (expectedLength.HasValue && staged.SizeBytes != expectedLength.Value)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.SizeLimitExceeded,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Multipart part {partNumber} length ({staged.SizeBytes}) did not match expectedLength ({expectedLength.Value})."));
        }

        var request = new UploadPartRequest
        {
            BucketName = _options.BucketName,
            Key = session.Key.FullObjectPath,
            UploadId = session.UploadId,
            PartNumber = partNumber,
            PartSize = staged.SizeBytes,
            InputStream = staged.Stream,
            UseChunkEncoding = _options.UseChunkedPayloadSigning,
            DisablePayloadSigning = false,
        };

        if (_options.UseChunkedPayloadSigning)
        {
            request.ChecksumAlgorithm = ChecksumAlgorithm.SHA256;
            request.ChecksumSHA256 = Convert.ToBase64String(staged.Sha256Bytes);
        }

        try
        {
            var response = await _client.UploadPartAsync(request, ct).ConfigureAwait(false);
            return new UploadedPartInfo(partNumber, response.ETag, staged.SizeBytes, staged.Sha256Hex);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"UploadPart #{partNumber} '{session.Key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectWriteReceipt> CompleteMultipartAsync(
        MultipartUploadSession session,
        IReadOnlyList<UploadedPartInfo> parts,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
        {
            throw new ArgumentException("CompleteMultipartAsync requires at least one uploaded part.", nameof(parts));
        }

        if (!string.Equals(session.StoreId, StoreId, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Multipart session belongs to store '{session.StoreId}', not '{StoreId}'.", nameof(session));
        }

        ct.ThrowIfCancellationRequested();

        var validated = new UploadedPartInfo[parts.Count];
        for (var i = 0; i < parts.Count; i++)
        {
            var part = parts[i] ?? throw new ArgumentException("Parts collection cannot contain null entries.", nameof(parts));
            if (part.PartNumber is < 1 or > 10_000)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(parts),
                    part.PartNumber,
                    $"PartNumber {part.PartNumber} must be between 1 and 10000.");
            }

            if (string.IsNullOrWhiteSpace(part.ETag))
            {
                throw new ArgumentException($"Part {part.PartNumber} must have a non-empty ETag.", nameof(parts));
            }

            if (part.SizeBytes < 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(parts),
                    part.SizeBytes,
                    $"Part {part.PartNumber} SizeBytes cannot be negative.");
            }

            validated[i] = part;
        }

        Array.Sort(validated, static (a, b) => a.PartNumber.CompareTo(b.PartNumber));
        var partETags = new List<PartETag>(validated.Length);
        long totalSize = 0;

        for (var i = 0; i < validated.Length; i++)
        {
            if (i > 0 && validated[i].PartNumber == validated[i - 1].PartNumber)
            {
                throw new ArgumentException(
                    $"Duplicate part number {validated[i].PartNumber} in CompleteMultipartAsync.",
                    nameof(parts));
            }

            try
            {
                totalSize = checked(totalSize + validated[i].SizeBytes);
            }
            catch (OverflowException ex)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.SizeLimitExceeded,
                    $"Assembled multipart object size overflowed MaxObjectBytes ({_options.MaxObjectBytes}).",
                    innerException: ex);
            }

            if (totalSize > _options.MaxObjectBytes)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.SizeLimitExceeded,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Assembled multipart object size ({totalSize} bytes) exceeds MaxObjectBytes ({_options.MaxObjectBytes} bytes)."));
            }

            partETags.Add(new PartETag(validated[i].PartNumber, validated[i].ETag));
        }

        var request = new CompleteMultipartUploadRequest
        {
            BucketName = _options.BucketName,
            Key = session.Key.FullObjectPath,
            UploadId = session.UploadId,
            PartETags = partETags,
        };

        try
        {
            var response = await _client.CompleteMultipartUploadAsync(request, ct).ConfigureAwait(false);
            var head = await HeadAsync(session.Key, ct).ConfigureAwait(false);
            var finalSize = head?.SizeBytes ?? totalSize;
            var sha256Hex = head?.Sha256Hex ?? string.Empty;

            return new ObjectWriteReceipt(
                StoreId,
                session.Key,
                finalSize,
                sha256Hex,
                response.ETag ?? head?.ETag,
                response.VersionId ?? head?.VersionId,
                DurabilityClass,
                CreatedNew: true);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"CompleteMultipartUpload '{session.Key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask AbortMultipartAsync(MultipartUploadSession session, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(session);
        if (!string.Equals(session.StoreId, StoreId, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Multipart session belongs to store '{session.StoreId}', not '{StoreId}'.", nameof(session));
        }

        ct.ThrowIfCancellationRequested();

        var request = new AbortMultipartUploadRequest
        {
            BucketName = _options.BucketName,
            Key = session.Key.FullObjectPath,
            UploadId = session.UploadId,
        };

        try
        {
            await _client.AbortMultipartUploadAsync(request, ct).ConfigureAwait(false);
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            // Idempotent abort if upload already completed or aborted.
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"AbortMultipartUpload '{session.Key.FullObjectPath}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<StagedObjectInfo>> ListStagingOrphansAsync(
        DateTimeOffset olderThanUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        var cutoffUtc = olderThanUtc.ToUniversalTime();
        var results = new List<StagedObjectInfo>();

        try
        {
            // 1. Discover tenant prefixes using Delimiter="/" so committed assets/ and packs/ namespaces are NEVER scanned (WP05-05).
            var tenantPrefixes = new List<string>();
            string? tenantContinuation = null;
            while (results.Count < limit)
            {
                var tenantListReq = new ListObjectsV2Request
                {
                    BucketName = _options.BucketName,
                    Prefix = "tenants/",
                    Delimiter = "/",
                    MaxKeys = 1000,
                    ContinuationToken = tenantContinuation,
                };

                var tenantResp = await _client.ListObjectsV2Async(tenantListReq, ct).ConfigureAwait(false);
                if (tenantResp.CommonPrefixes is { Count: > 0 })
                {
                    for (var i = 0; i < tenantResp.CommonPrefixes.Count; i++)
                    {
                        var prefix = tenantResp.CommonPrefixes[i];
                        if (!string.IsNullOrWhiteSpace(prefix) && prefix.StartsWith("tenants/", StringComparison.Ordinal))
                        {
                            tenantPrefixes.Add(prefix);
                        }
                    }
                }
                else if (tenantResp.S3Objects is { Count: > 0 })
                {
                    // Fallback for minimal S3 gateways ignoring Delimiter: filter strictly for staging namespace.
                    CollectStagingObjects(tenantResp.S3Objects, cutoffUtc, limit, results);
                }

                if (tenantResp.IsTruncated != true || string.IsNullOrEmpty(tenantResp.NextContinuationToken))
                {
                    break;
                }

                tenantContinuation = tenantResp.NextContinuationToken;
            }

            // 2. For each discovered tenant prefix, list ONLY tenants/<tenant>/staging/ keys!
            for (var t = 0; t < tenantPrefixes.Count && results.Count < limit; t++)
            {
                var stagingPrefix = tenantPrefixes[t].EndsWith('/')
                    ? $"{tenantPrefixes[t]}staging/"
                    : $"{tenantPrefixes[t]}/staging/";
                string? stagingContinuation = null;

                while (results.Count < limit)
                {
                    var stagingReq = new ListObjectsV2Request
                    {
                        BucketName = _options.BucketName,
                        Prefix = stagingPrefix,
                        MaxKeys = Math.Min(1000, Math.Max(limit - results.Count, 100)),
                        ContinuationToken = stagingContinuation,
                    };

                    var stagingResp = await _client.ListObjectsV2Async(stagingReq, ct).ConfigureAwait(false);
                    if (stagingResp.S3Objects is not null)
                    {
                        CollectStagingObjects(stagingResp.S3Objects, cutoffUtc, limit, results);
                    }

                    if (stagingResp.IsTruncated != true || string.IsNullOrEmpty(stagingResp.NextContinuationToken))
                    {
                        break;
                    }

                    stagingContinuation = stagingResp.NextContinuationToken;
                }
            }

            // 3. Paginate ALL incomplete multipart uploads under tenants/ using KeyMarker & UploadIdMarker (WP05-05).
            if (results.Count < limit)
            {
                try
                {
                    string? keyMarker = null;
                    string? uploadIdMarker = null;

                    while (results.Count < limit)
                    {
                        var mpReq = new ListMultipartUploadsRequest
                        {
                            BucketName = _options.BucketName,
                            Prefix = "tenants/",
                            MaxUploads = 1000,
                            KeyMarker = keyMarker,
                            UploadIdMarker = uploadIdMarker,
                        };
                        var mpResp = await _client.ListMultipartUploadsAsync(mpReq, ct).ConfigureAwait(false);
                        if (mpResp.MultipartUploads is not null)
                        {
                            for (var i = 0; i < mpResp.MultipartUploads.Count && results.Count < limit; i++)
                            {
                                var u = mpResp.MultipartUploads[i];
                                if (string.IsNullOrEmpty(u.UploadId) ||
                                    !ObjectKey.TryParseFullPath(u.Key, out var parsedKey) ||
                                    parsedKey is null)
                                {
                                    continue;
                                }

                                var initiatedUtc = u.Initiated.HasValue
                                    ? new DateTimeOffset(DateTime.SpecifyKind(u.Initiated.Value, DateTimeKind.Utc))
                                    : DateTimeOffset.MinValue;
                                if (initiatedUtc >= cutoffUtc)
                                {
                                    continue;
                                }

                                results.Add(new StagedObjectInfo(
                                    StoreId,
                                    parsedKey,
                                    SizeBytes: 0,
                                    LastModifiedUtc: initiatedUtc,
                                    UploadId: u.UploadId));
                            }
                        }

                        if (mpResp.IsTruncated != true ||
                            (string.IsNullOrEmpty(mpResp.NextKeyMarker) && string.IsNullOrEmpty(mpResp.NextUploadIdMarker)))
                        {
                            break;
                        }

                        keyMarker = mpResp.NextKeyMarker;
                        uploadIdMarker = mpResp.NextUploadIdMarker;
                    }
                }
                catch (AmazonS3Exception ex) when (ex.StatusCode is HttpStatusCode.NotImplemented or HttpStatusCode.MethodNotAllowed or HttpStatusCode.NotFound)
                {
                    // Some S3-compatible gateways omit ListMultipartUploads; keep staging object orphans.
                }
            }
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, "ListObjectsV2 staging orphan scan");
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ObjectKey>> ListByPrefixAsync(
        TenantId tenantId,
        string @namespace,
        string keyPrefix,
        int limit = 10_000,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentNullException.ThrowIfNull(keyPrefix);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        var probeKey = new ObjectKey(tenantId, @namespace, "probe");
        var normalizedPrefix = keyPrefix.Replace('\\', '/');
        var fullPrefix = $"tenants/{probeKey.EscapedTenantId}/{probeKey.Namespace}/{normalizedPrefix}";

        var results = new List<ObjectKey>();
        string? continuationToken = null;
        try
        {
            while (results.Count < limit)
            {
                var req = new ListObjectsV2Request
                {
                    BucketName = _options.BucketName,
                    Prefix = fullPrefix,
                    MaxKeys = Math.Min(1000, limit - results.Count),
                    ContinuationToken = continuationToken,
                };

                var resp = await _client.ListObjectsV2Async(req, ct).ConfigureAwait(false);
                if (resp.S3Objects is not null)
                {
                    for (var i = 0; i < resp.S3Objects.Count && results.Count < limit; i++)
                    {
                        var objKey = resp.S3Objects[i].Key;
                        if (ObjectKey.TryParseFullPath(objKey, out var parsed) &&
                            parsed is not null &&
                            parsed.TenantId == tenantId &&
                            string.Equals(parsed.Namespace, probeKey.Namespace, StringComparison.Ordinal) &&
                            parsed.Key.StartsWith(normalizedPrefix, StringComparison.Ordinal))
                        {
                            results.Add(parsed);
                        }
                    }
                }

                if (resp.IsTruncated != true || string.IsNullOrEmpty(resp.NextContinuationToken))
                {
                    break;
                }

                continuationToken = resp.NextContinuationToken;
            }
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"ListObjectsV2 prefix '{fullPrefix}'");
        }

        results.Sort();
        return results;
    }

    private void CollectStagingObjects(
        List<S3Object> s3Objects,
        DateTimeOffset cutoffUtc,
        int limit,
        List<StagedObjectInfo> results)
    {
        for (var i = 0; i < s3Objects.Count && results.Count < limit; i++)
        {
            var obj = s3Objects[i];
            if (!ObjectKey.TryParseFullPath(obj.Key, out var parsedKey) ||
                parsedKey is null ||
                !string.Equals(parsedKey.Namespace, "staging", StringComparison.Ordinal))
            {
                continue;
            }

            var lastModUtc = obj.LastModified.HasValue
                ? new DateTimeOffset(DateTime.SpecifyKind(obj.LastModified.Value, DateTimeKind.Utc))
                : DateTimeOffset.MinValue;

            if (lastModUtc >= cutoffUtc)
            {
                continue;
            }

            results.Add(new StagedObjectInfo(
                StoreId,
                parsedKey,
                obj.Size ?? 0,
                lastModUtc,
                UploadId: null));
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsClient)
        {
            _client.Dispose();
        }
    }

    private static AmazonS3Client CreateClient(S3ObjectStoreOptions options)
    {
        var config = new AmazonS3Config
        {
            ForcePathStyle = options.ForcePathStyle,
            AuthenticationRegion = options.Region,
            MaxErrorRetry = options.MaxRetries,
            Timeout = options.RequestTimeout,
            RequestChecksumCalculation = options.UseChunkedPayloadSigning
                ? RequestChecksumCalculation.WHEN_SUPPORTED
                : RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = options.UseChunkedPayloadSigning
                ? ResponseChecksumValidation.WHEN_SUPPORTED
                : ResponseChecksumValidation.WHEN_REQUIRED,
        };

        if (!string.IsNullOrWhiteSpace(options.ServiceUrl))
        {
            config.ServiceURL = options.ServiceUrl;
            config.UseHttp = options.ServiceUrl.StartsWith("http://", StringComparison.OrdinalIgnoreCase);
        }
        else
        {
            config.RegionEndpoint = RegionEndpoint.GetBySystemName(options.Region);
        }

        var credentials = new BasicAWSCredentials(options.AccessKeyId, options.SecretAccessKey);
        return new AmazonS3Client(credentials, config);
    }

    private async ValueTask<StagedUploadContent> StageAndHashAsync(
        Stream source,
        long maxBytes,
        string? expectedSha256,
        CancellationToken ct)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(CopyBufferBytes);
        long total = 0;

        // If the stream is already seekable, hash in-place and rewind (zero copy!).
        if (source.CanSeek)
        {
            var initialPosition = source.Position;
            try
            {
                while (true)
                {
                    var read = await source.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    total += read;
                    if (total > maxBytes)
                    {
                        throw new ObjectStoreException(
                            ObjectStoreErrorKind.SizeLimitExceeded,
                            string.Create(CultureInfo.InvariantCulture, $"Object payload exceeded MaxBytes ({maxBytes})."));
                    }

                    hasher.AppendData(buffer, 0, read);
                }

                source.Position = initialPosition;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            var shaBytes = hasher.GetHashAndReset();
            var shaHex = Convert.ToHexStringLower(shaBytes);
            VerifyExpectedSha256(expectedSha256, shaHex);
            return new StagedUploadContent(source, ownsStream: false, tempFilePath: null, total, shaBytes, shaHex);
        }

        // Non-seekable stream: buffer up to threshold in memory, spilling transparently to a temporary file above threshold.
        Stream backing = new MemoryStream();
        string? tempFilePath = null;
        try
        {
            while (true)
            {
                var read = await source.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
                if (total > maxBytes)
                {
                    throw new ObjectStoreException(
                        ObjectStoreErrorKind.SizeLimitExceeded,
                        string.Create(CultureInfo.InvariantCulture, $"Object payload exceeded MaxBytes ({maxBytes})."));
                }

                if (tempFilePath is null && total > _options.NonSeekableMemorySpoolThresholdBytes)
                {
                    tempFilePath = Path.Combine(Path.GetTempPath(), $"crawler-s3-spool-{Guid.NewGuid():N}.tmp");
                    FileStream? fileStream = null;
                    try
                    {
                        fileStream = new FileStream(
                            tempFilePath,
                            FileMode.CreateNew,
                            FileAccess.ReadWrite,
                            FileShare.None,
                            CopyBufferBytes,
                            FileOptions.Asynchronous | FileOptions.DeleteOnClose);

                        backing.Position = 0;
                        await backing.CopyToAsync(fileStream, ct).ConfigureAwait(false);
                        await backing.DisposeAsync().ConfigureAwait(false);
                        backing = fileStream;
                        fileStream = null;
                    }
                    finally
                    {
                        if (fileStream is not null)
                        {
                            await fileStream.DisposeAsync().ConfigureAwait(false);
                        }
                    }
                }

                hasher.AppendData(buffer, 0, read);
                await backing.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
            }

            backing.Position = 0;
            var shaBytes = hasher.GetHashAndReset();
            var shaHex = Convert.ToHexStringLower(shaBytes);
            VerifyExpectedSha256(expectedSha256, shaHex);
            return new StagedUploadContent(backing, ownsStream: true, tempFilePath, total, shaBytes, shaHex);
        }
        catch (IOException ex) when (IsDiskFull(ex))
        {
            await backing.DisposeAsync().ConfigureAwait(false);
            TryDeleteTempSpoolQuietly(tempFilePath);
            throw new ObjectStoreException(
                ObjectStoreErrorKind.DiskFull,
                $"S3 store '{StoreId}' ran out of local spool disk space while staging non-seekable upload.",
                innerException: ex);
        }
        catch
        {
            await backing.DisposeAsync().ConfigureAwait(false);
            TryDeleteTempSpoolQuietly(tempFilePath);
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static bool IsDiskFull(IOException ex)
    {
        var hr = ex.HResult;
        var low = hr & 0xFFFF;
        return hr == WinErrorDiskFull ||
               hr == WinErrorHandleDiskFull ||
               low == PosixEnospc ||
               low == PosixEdquot;
    }

    private static void TryDeleteTempSpoolQuietly(string? tempFilePath)
    {
        if (tempFilePath is not null && File.Exists(tempFilePath))
        {
            try
            {
                File.Delete(tempFilePath);
            }
            catch (IOException)
            {
                // Best-effort cleanup.
            }
        }
    }

    private static void VerifyExpectedSha256(string? expectedSha256, string actualSha256)
    {
        if (string.IsNullOrEmpty(expectedSha256))
        {
            return;
        }

        var expectedBytes = Encoding.ASCII.GetBytes(expectedSha256.Trim().ToLowerInvariant());
        var actualBytes = Encoding.ASCII.GetBytes(actualSha256);
        if (expectedBytes.Length != actualBytes.Length ||
            !CryptographicOperations.FixedTimeEquals(expectedBytes, actualBytes))
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.ChecksumMismatch,
                $"S3 upload SHA-256 mismatch: expected '{expectedSha256}', computed '{actualSha256}'.");
        }
    }

    private static string? ExtractSha256Metadata(MetadataCollection metadata)
    {
        var value = metadata[Sha256MetadataKey] ?? metadata[$"x-amz-meta-{Sha256MetadataKey}"];
        return string.IsNullOrWhiteSpace(value) ? null : value.Trim().ToLowerInvariant();
    }

    private static bool IsPreconditionFailed(AmazonS3Exception ex) =>
        ex.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict ||
        string.Equals(ex.ErrorCode, "PreconditionFailed", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(ex.ErrorCode, "ConditionalRequestConflict", StringComparison.OrdinalIgnoreCase);

    private static bool IsNotFound(AmazonS3Exception ex) =>
        ex.StatusCode == HttpStatusCode.NotFound ||
        string.Equals(ex.ErrorCode, "NoSuchKey", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(ex.ErrorCode, "NoSuchUpload", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(ex.ErrorCode, "NotFound", StringComparison.OrdinalIgnoreCase);

    private ObjectStoreException MapS3Exception(AmazonS3Exception ex, string operation)
    {
        var status = (int)ex.StatusCode;
        var kind = ex.StatusCode switch
        {
            HttpStatusCode.NotFound => ObjectStoreErrorKind.NotFound,
            HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict => ObjectStoreErrorKind.AlreadyExists,
            HttpStatusCode.ServiceUnavailable or (HttpStatusCode)429 => ObjectStoreErrorKind.Throttled,
            _ when string.Equals(ex.ErrorCode, "ConditionalRequestConflict", StringComparison.OrdinalIgnoreCase) => ObjectStoreErrorKind.AlreadyExists,
            _ when string.Equals(ex.ErrorCode, "SlowDown", StringComparison.OrdinalIgnoreCase) ||
                   string.Equals(ex.ErrorCode, "RequestLimitExceeded", StringComparison.OrdinalIgnoreCase) => ObjectStoreErrorKind.Throttled,
            _ when string.Equals(ex.ErrorCode, "NoSuchKey", StringComparison.OrdinalIgnoreCase) ||
                   string.Equals(ex.ErrorCode, "NoSuchUpload", StringComparison.OrdinalIgnoreCase) => ObjectStoreErrorKind.NotFound,
            _ => ObjectStoreErrorKind.TransientIo,
        };

        // Never leak AccessKeyId or SecretAccessKey in exception messages (R12).
        return new ObjectStoreException(
            kind,
            string.Create(
                CultureInfo.InvariantCulture,
                $"S3 store '{StoreId}' operation {operation} failed with HTTP {status} ({ex.ErrorCode ?? "UnknownError"})."),
            statusCode: status > 0 ? status : null,
            innerException: ex);
    }

    private sealed class StagedUploadContent(
        Stream stream,
        bool ownsStream,
        string? tempFilePath,
        long sizeBytes,
        byte[] sha256Bytes,
        string sha256Hex) : IAsyncDisposable
    {
        public Stream Stream => stream;
        public long SizeBytes => sizeBytes;
        public byte[] Sha256Bytes => sha256Bytes;
        public string Sha256Hex => sha256Hex;

        public async ValueTask DisposeAsync()
        {
            if (ownsStream)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }

            if (tempFilePath is not null && File.Exists(tempFilePath))
            {
                try
                {
                    File.Delete(tempFilePath);
                }
                catch (IOException)
                {
                    // Best-effort cleanup.
                }
            }
        }
    }

    private sealed class S3ResponseOwningStream(GetObjectResponse response) : Stream
    {
        private readonly Stream _inner = response.ResponseStream;
        private int _disposed;

        public override bool CanRead => _inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => response.ContentLength;
        public override long Position
        {
            get => _inner.Position;
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => _inner.Read(buffer, offset, count);

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            _inner.ReadAsync(buffer, cancellationToken);

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            _inner.ReadAsync(buffer, offset, count, cancellationToken);

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0 && disposing)
            {
                try
                {
                    _inner.Dispose();
                }
                finally
                {
                    response.Dispose();
                }
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    await _inner.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    response.Dispose();
                }
            }

            await base.DisposeAsync().ConfigureAwait(false);
        }
    }
}
