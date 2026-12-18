using System.Buffers;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;

namespace Crawler.Abstractions.Assets;

/// <summary>
/// Capability flags advertised by an <see cref="IObjectStore"/> backend (TECHNICAL-SPEC.md §12.5.2).
/// </summary>
[Flags]
public enum ObjectStoreCapabilities
{
    /// <summary>No optional capabilities declared.</summary>
    None = 0,

    /// <summary>Supports atomic conditional object creation (e.g., <c>If-None-Match: *</c> or atomic create-new).</summary>
    ConditionalCreate = 1 << 0,

    /// <summary>Supports end-to-end cryptographic checksum verification (SHA-256) on upload.</summary>
    Checksum = 1 << 1,

    /// <summary>Supports provider-managed immutable object versioning.</summary>
    Versioning = 1 << 2,

    /// <summary>Supports byte-range partial reads without scanning the full object.</summary>
    RangeRead = 1 << 3,

    /// <summary>Supports streaming multipart upload for large or unknown-length objects.</summary>
    Multipart = 1 << 4,

    /// <summary>Advertises an explicit, verified <see cref="StorageDurabilityClass"/>.</summary>
    DurabilityClass = 1 << 5,
}

/// <summary>
/// Durability contract offered by an <see cref="IObjectStore"/> backend within its configured fault domain (§12.5.2).
/// </summary>
public enum StorageDurabilityClass
{
    /// <summary>In-memory or OS page-cache volatile storage without guaranteed fsync.</summary>
    LocalVolatile = 0,

    /// <summary>Single-node local filesystem storage with explicit fsync before publish.</summary>
    LocalFsync = 1,

    /// <summary>Synchronously replicated storage surviving single-node failure within its fault domain.</summary>
    ReplicatedSync = 2,

    /// <summary>Standard durable object storage (e.g., S3, SeaweedFS, Means, MinIO-compatible pool).</summary>
    ObjectStandard = 3,
}

/// <summary>
/// Normalized failure classification for <see cref="ObjectStoreException"/>.
/// </summary>
public enum ObjectStoreErrorKind
{
    /// <summary>Requested object or multipart upload session does not exist.</summary>
    NotFound = 0,

    /// <summary>Conditional creation failed because an object already exists at the target key.</summary>
    AlreadyExists = 1,

    /// <summary>Computed SHA-256 digest did not match the expected digest.</summary>
    ChecksumMismatch = 2,

    /// <summary>Payload exceeded configured maximum byte limit.</summary>
    SizeLimitExceeded = 3,

    /// <summary>Underlying filesystem or staging quota is full (R12 backpressure).</summary>
    DiskFull = 4,

    /// <summary>Path traversal, symlink/junction reparse point, or reserved filename violation.</summary>
    PathViolation = 5,

    /// <summary>Storage backend throttled the request (e.g., HTTP 503 SlowDown / 429).</summary>
    Throttled = 6,

    /// <summary>Transient storage network or I/O error.</summary>
    TransientIo = 7,

    /// <summary>Requested capability is not supported by this storage backend.</summary>
    UnsupportedOperation = 8,
}

/// <summary>
/// Typed exception thrown by <see cref="IObjectStore"/> operations implementing <see cref="IClassifiedCrawlerException"/>.
/// </summary>
public sealed class ObjectStoreException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="ObjectStoreException"/>.</summary>
    public ObjectStoreException()
        : this(ObjectStoreErrorKind.TransientIo, "Object storage operation failed.")
    {
    }

    /// <summary>Initializes a new <see cref="ObjectStoreException"/> with a message.</summary>
    public ObjectStoreException(string message)
        : this(ObjectStoreErrorKind.TransientIo, message)
    {
    }

    /// <summary>Initializes a new <see cref="ObjectStoreException"/> with a message and inner exception.</summary>
    public ObjectStoreException(string message, Exception? innerException)
        : this(ObjectStoreErrorKind.TransientIo, message, innerException: innerException)
    {
    }

    /// <summary>Initializes a classified <see cref="ObjectStoreException"/>.</summary>
    public ObjectStoreException(
        ObjectStoreErrorKind errorKind,
        string message,
        int? statusCode = null,
        TimeSpan? retryAfter = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        ErrorKind = errorKind;
        StatusCode = statusCode;
        RetryAfter = retryAfter;
    }

    /// <summary>Gets the specific object-store error classification.</summary>
    public ObjectStoreErrorKind ErrorKind { get; }

    /// <inheritdoc />
    public ErrorCategory Category => ErrorKind switch
    {
        ObjectStoreErrorKind.Throttled => ErrorCategory.RateLimited429,
        ObjectStoreErrorKind.DiskFull or ObjectStoreErrorKind.SizeLimitExceeded => ErrorCategory.ResourceExhausted,
        ObjectStoreErrorKind.PathViolation => ErrorCategory.PermanentClient4xx,
        ObjectStoreErrorKind.NotFound or ObjectStoreErrorKind.AlreadyExists or ObjectStoreErrorKind.UnsupportedOperation => ErrorCategory.PermanentClient4xx,
        ObjectStoreErrorKind.ChecksumMismatch => ErrorCategory.ParseSchemaError,
        _ => ErrorCategory.TransientNetwork,
    };

    /// <inheritdoc />
    public int? StatusCode { get; }

    /// <inheritdoc />
    public TimeSpan? RetryAfter { get; }
}

/// <summary>
/// Immutable, strictly validated, tenant-isolated object storage key (<c>tenants/&lt;escaped-tenant&gt;/&lt;namespace&gt;/&lt;key&gt;</c>).
/// Rejects path traversal (<c>..</c>), leading/trailing slashes, backslashes, null bytes, control characters,
/// alternate data stream colons, Windows reserved device names (<c>CON</c>, <c>PRN</c>, <c>AUX</c>, <c>NUL</c>,
/// <c>COM1</c>–<c>COM9</c>, <c>LPT1</c>–<c>LPT9</c>), and overly long keys (TECHNICAL-SPEC.md §11.2, §12.5.2, R12).
/// </summary>
public sealed record ObjectKey : IComparable<ObjectKey>
{
    /// <summary>Maximum permitted length of the relative <see cref="Key"/> component.</summary>
    public const int MaxKeyLength = 512;

    /// <summary>Maximum permitted length of the <see cref="Namespace"/> component.</summary>
    public const int MaxNamespaceLength = 64;

    private static readonly HashSet<string> WindowsReservedDeviceNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "CON", "PRN", "AUX", "NUL",
        "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    };

    private static readonly SearchValues<char> ForbiddenKeyChars = SearchValues.Create("\\\0:*?\"<>|");

    private static readonly Encoding StrictUtf8 = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>
    /// Initializes a strictly validated, tenant-isolated <see cref="ObjectKey"/>.
    /// </summary>
    public ObjectKey(TenantId tenantId, string @namespace, string key)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        var validatedNs = ValidateNamespace(@namespace);
        var validatedKey = ValidateKey(key);
        var escapedTenant = EscapeTenantSegment(tenantId.Value);

        TenantId = tenantId;
        EscapedTenantId = escapedTenant;
        Namespace = validatedNs;
        Key = validatedKey;
        FullObjectPath = $"tenants/{escapedTenant}/{validatedNs}/{validatedKey}";
    }

    /// <summary>Gets the owning tenant identifier.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the bijective filesystem- and S3-safe escaped tenant path segment.</summary>
    public string EscapedTenantId { get; }

    /// <summary>Gets the validated logical namespace (e.g., <c>staging</c>, <c>assets</c>, <c>packs</c>).</summary>
    public string Namespace { get; }

    /// <summary>Gets the validated relative object key inside the tenant namespace.</summary>
    public string Key { get; }

    /// <summary>Gets the canonical tenant-isolated storage path (<c>tenants/&lt;escaped-tenant&gt;/&lt;namespace&gt;/&lt;key&gt;</c>).</summary>
    public string FullObjectPath { get; }

    /// <summary>
    /// Attempts to parse a canonical <see cref="FullObjectPath"/> back into a validated <see cref="ObjectKey"/>.
    /// </summary>
    public static bool TryParseFullPath(string? fullObjectPath, out ObjectKey? objectKey)
    {
        objectKey = null;
        if (string.IsNullOrWhiteSpace(fullObjectPath))
        {
            return false;
        }

        var normalized = fullObjectPath.Trim();
        if (!normalized.StartsWith("tenants/", StringComparison.Ordinal))
        {
            return false;
        }

        var rest = normalized["tenants/".Length..];
        var firstSlash = rest.IndexOf('/');
        if (firstSlash <= 0)
        {
            return false;
        }

        var escapedTenant = rest[..firstSlash];
        var afterTenant = rest[(firstSlash + 1)..];
        var secondSlash = afterTenant.IndexOf('/');
        if (secondSlash <= 0 || secondSlash == afterTenant.Length - 1)
        {
            return false;
        }

        var ns = afterTenant[..secondSlash];
        var key = afterTenant[(secondSlash + 1)..];

        if (!TryUnescapeTenantSegment(escapedTenant, out var rawTenant) ||
            !TenantId.TryParse(rawTenant, out var tenantId))
        {
            return false;
        }

        try
        {
            var parsed = new ObjectKey(tenantId, ns, key);
            if (!string.Equals(parsed.FullObjectPath, normalized, StringComparison.Ordinal))
            {
                return false;
            }

            objectKey = parsed;
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    /// <summary>
    /// Encodes a <see cref="TenantId"/> value bijectively into a single safe path segment without slashes, dots,
    /// control characters, or Windows reserved device names.
    /// </summary>
    public static string EscapeTenantSegment(string tenantValue)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantValue);

        var sb = new StringBuilder(tenantValue.Length + 8);
        var utf8 = Encoding.UTF8.GetBytes(tenantValue);
        for (var i = 0; i < utf8.Length; i++)
        {
            var b = utf8[i];
            if ((b is >= (byte)'a' and <= (byte)'z') ||
                (b is >= (byte)'A' and <= (byte)'Z') ||
                (b is >= (byte)'0' and <= (byte)'9') ||
                b == (byte)'-' ||
                b == (byte)'_')
            {
                sb.Append((char)b);
            }
            else
            {
                sb.Append('~');
                sb.Append(b.ToString("X2", CultureInfo.InvariantCulture));
            }
        }

        var encoded = sb.ToString();
        if (IsWindowsReservedSegment(encoded))
        {
            var firstByte = (byte)encoded[0];
            encoded = string.Concat("~", firstByte.ToString("X2", CultureInfo.InvariantCulture), encoded[1..]);
        }

        return encoded;
    }

    /// <summary>Decodes an escaped tenant path segment produced by <see cref="EscapeTenantSegment"/>.</summary>
    public static bool TryUnescapeTenantSegment(string escapedSegment, out string tenantValue)
    {
        tenantValue = string.Empty;
        if (string.IsNullOrEmpty(escapedSegment))
        {
            return false;
        }

        var bytes = new List<byte>(escapedSegment.Length);
        for (var i = 0; i < escapedSegment.Length; i++)
        {
            var ch = escapedSegment[i];
            if (ch == '~')
            {
                if (i + 2 >= escapedSegment.Length ||
                    !byte.TryParse(
                        escapedSegment.AsSpan(i + 1, 2),
                        NumberStyles.AllowHexSpecifier,
                        CultureInfo.InvariantCulture,
                        out var decoded))
                {
                    return false;
                }

                bytes.Add(decoded);
                i += 2;
            }
            else if (ch <= 0x7F &&
                     (char.IsAsciiLetterOrDigit(ch) || ch == '-' || ch == '_'))
            {
                bytes.Add((byte)ch);
            }
            else
            {
                return false;
            }
        }

        try
        {
            tenantValue = StrictUtf8.GetString(bytes.ToArray());
            return !string.IsNullOrWhiteSpace(tenantValue);
        }
        catch (DecoderFallbackException)
        {
            return false;
        }
    }

    /// <summary>Returns <see langword="true"/> if <paramref name="segment"/> matches a Windows reserved device name.</summary>
    public static bool IsWindowsReservedSegment(string segment)
    {
        if (string.IsNullOrEmpty(segment))
        {
            return false;
        }

        var dotIndex = segment.IndexOf('.');
        var stem = (dotIndex >= 0 ? segment[..dotIndex] : segment).TrimEnd(' ');
        return WindowsReservedDeviceNames.Contains(stem);
    }

    /// <inheritdoc />
    public int CompareTo(ObjectKey? other) =>
        other is null ? 1 : string.CompareOrdinal(FullObjectPath, other.FullObjectPath);

    /// <inheritdoc />
    public override string ToString() => FullObjectPath;

    private static string ValidateNamespace(string @namespace)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            throw new ArgumentException("ObjectKey namespace must not be null or whitespace.", nameof(@namespace));
        }

        if (@namespace.Length > MaxNamespaceLength)
        {
            throw new ArgumentException(
                string.Create(CultureInfo.InvariantCulture, $"ObjectKey namespace exceeds maximum length of {MaxNamespaceLength} characters."),
                nameof(@namespace));
        }

        if (!string.Equals(@namespace, @namespace.Trim(), StringComparison.Ordinal))
        {
            throw new ArgumentException("ObjectKey namespace must not contain leading or trailing whitespace.", nameof(@namespace));
        }

        for (var i = 0; i < @namespace.Length; i++)
        {
            var c = @namespace[i];
            if (!(char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '-' || c == '_'))
            {
                throw new ArgumentException(
                    $"ObjectKey namespace '{@namespace}' contains forbidden character '{c}'. Only lowercase ASCII letters, digits, '-', and '_' are allowed.",
                    nameof(@namespace));
            }
        }

        if (IsWindowsReservedSegment(@namespace))
        {
            throw new ArgumentException($"ObjectKey namespace '{@namespace}' is a reserved device name.", nameof(@namespace));
        }

        return @namespace;
    }

    private static string ValidateKey(string key)
    {
        if (string.IsNullOrEmpty(key) || string.IsNullOrWhiteSpace(key))
        {
            throw new ArgumentException("ObjectKey relative key must not be null or whitespace.", nameof(key));
        }

        if (key.Length > MaxKeyLength)
        {
            throw new ArgumentException(
                string.Create(CultureInfo.InvariantCulture, $"ObjectKey relative key exceeds maximum length of {MaxKeyLength} characters."),
                nameof(key));
        }

        if (key[0] == '/' || key[^1] == '/')
        {
            throw new ArgumentException("ObjectKey relative key must not start or end with '/'.", nameof(key));
        }

        if (key.AsSpan().ContainsAny(ForbiddenKeyChars))
        {
            throw new ArgumentException(
                "ObjectKey relative key contains forbidden path characters (backslash, null byte, colon, wildcard, or redirector).",
                nameof(key));
        }

        for (var i = 0; i < key.Length; i++)
        {
            if (char.IsControl(key[i]))
            {
                throw new ArgumentException("ObjectKey relative key must not contain control characters.", nameof(key));
            }
        }

        var segments = key.Split('/');
        for (var i = 0; i < segments.Length; i++)
        {
            var seg = segments[i];
            if (seg.Length == 0)
            {
                throw new ArgumentException("ObjectKey relative key must not contain empty path segments ('//').", nameof(key));
            }

            if (seg is "." or "..")
            {
                throw new ArgumentException("ObjectKey relative key must not contain traversal segments ('.' or '..').", nameof(key));
            }

            if (seg.EndsWith('.') || seg.EndsWith(' ') || seg.StartsWith(' '))
            {
                throw new ArgumentException(
                    $"ObjectKey segment '{seg}' must not start/end with whitespace or end with '.'.",
                    nameof(key));
            }

            if (IsWindowsReservedSegment(seg))
            {
                throw new ArgumentException(
                    $"ObjectKey segment '{seg}' is a Windows reserved device name.",
                    nameof(key));
            }
        }

        return key;
    }
}

/// <summary>
/// Immutable metadata returned by <see cref="IObjectStore.HeadAsync"/>.
/// </summary>
public sealed record ObjectMetadata(
    string StoreId,
    ObjectKey Key,
    long SizeBytes,
    string? Sha256Hex,
    string? ETag,
    string? VersionId,
    string? ContentType,
    StorageDurabilityClass DurabilityClass,
    DateTimeOffset LastModifiedUtc);

/// <summary>
/// Options controlling a single <see cref="IObjectStore.PutAsync"/> write.
/// </summary>
public sealed record ObjectWriteOptions
{
    /// <summary>Gets a singleton default write options instance.</summary>
    public static ObjectWriteOptions Default { get; } = new();

    /// <summary>Initializes validated <see cref="ObjectWriteOptions"/>.</summary>
    public ObjectWriteOptions(
        bool conditionalCreate = false,
        string? contentType = null,
        string? expectedSha256 = null,
        long? maxBytes = null)
    {
        if (maxBytes.HasValue && maxBytes.Value < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBytes), "MaxBytes cannot be negative.");
        }

        ConditionalCreate = conditionalCreate;
        ContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType.Trim();
        ExpectedSha256 = string.IsNullOrWhiteSpace(expectedSha256) ? null : expectedSha256.Trim().ToLowerInvariant();
        MaxBytes = maxBytes;
    }

    /// <summary>Gets a value indicating whether the write must atomically avoid overwriting an existing object.</summary>
    public bool ConditionalCreate { get; }

    /// <summary>Gets the object media content type.</summary>
    public string ContentType { get; }

    /// <summary>Gets an optional expected lowercase hex SHA-256 digest verified during upload.</summary>
    public string? ExpectedSha256 { get; }

    /// <summary>Gets an optional hard maximum payload size in bytes.</summary>
    public long? MaxBytes { get; }
}

/// <summary>
/// Verified receipt returned by <see cref="IObjectStore.PutAsync"/> and <see cref="IObjectStore.CompleteMultipartAsync"/>.
/// </summary>
public sealed record ObjectWriteReceipt(
    string StoreId,
    ObjectKey Key,
    long SizeBytes,
    string Sha256Hex,
    string? ETag,
    string? VersionId,
    StorageDurabilityClass DurabilityClass,
    bool CreatedNew);

/// <summary>
/// Active multipart upload session descriptor created by <see cref="IObjectStore.BeginMultipartAsync"/>.
/// </summary>
public sealed record MultipartUploadSession(
    string StoreId,
    ObjectKey Key,
    string UploadId,
    string? ContentType,
    DateTimeOffset StartedAtUtc);

/// <summary>
/// Verified uploaded part metadata returned by <see cref="IObjectStore.UploadPartAsync"/>.
/// </summary>
public sealed record UploadedPartInfo(
    int PartNumber,
    string ETag,
    long SizeBytes,
    string? Sha256Hex = null);

/// <summary>
/// Staged object or incomplete multipart upload discovered by <see cref="IObjectStore.ListStagingOrphansAsync"/>.
/// </summary>
public sealed record StagedObjectInfo(
    string StoreId,
    ObjectKey Key,
    long SizeBytes,
    DateTimeOffset LastModifiedUtc,
    string? UploadId = null);

/// <summary>
/// Durable pending-delete tombstone recorded atomically when an unreferenced CAS object is removed from
/// <c>assets.object</c> so physical object-store deletion is crash-recoverable (TECHNICAL-SPEC.md §11.2, §12.5.2).
/// </summary>
public sealed record PendingObjectDeleteRecord(
    string StoreId,
    string ObjectKey,
    DateTimeOffset DeletedAtUtc);

/// <summary>
/// Download execution strategy selected by or requested from the Asset Engine (§9.2).
/// </summary>
public enum AssetDownloadStrategy
{
    /// <summary>Automatically selects fast single-stream vs resumable Range path based on content size and checkpoint.</summary>
    Auto = 0,

    /// <summary>Forces single HTTP GET streaming without Range resume probing.</summary>
    SingleStream = 1,

    /// <summary>Forces disk-staged resumable Range downloading with flushed durable checkpoints (R09).</summary>
    ResumableRange = 2,

    /// <summary>Routes download through the optional <see cref="IAssetDownloadTransport"/> adapter (e.g., bezzad/Downloader).</summary>
    DownloaderAdapter = 3,
}

/// <summary>
/// Terminal outcome status returned by <see cref="AssetDownloadOutcome"/>.
/// </summary>
public enum AssetDownloadStatus
{
    /// <summary>Asset downloaded, verified, stored, and cataloged as a new physical CAS object.</summary>
    Completed = 0,

    /// <summary>Remote server confirmed HTTP 304 Not Modified; existing verified object was reused with zero body transfer.</summary>
    NotModified = 1,

    /// <summary>Content SHA-256 matched an existing object within the same tenant; duplicate staging object was cleaned up.</summary>
    DeduplicatedCas = 2,

    /// <summary>Asset download failed due to transport, integrity, SSRF, or size-cap violation.</summary>
    Failed = 3,

    /// <summary>Download halted cleanly without corrupting committed objects or checkpoints due to disk-full or staging-quota backpressure (R12).</summary>
    DiskFullBackpressure = 4,
}

/// <summary>
/// Immutable request submitted to the Asset Engine to acquire, verify, and catalog a remote binary asset (§9.2, §11.2, R09).
/// </summary>
public sealed record AssetDownloadRequest
{
    /// <summary>Initializes a validated <see cref="AssetDownloadRequest"/>.</summary>
    public AssetDownloadRequest(
        AssetId assetId,
        TenantId tenantId,
        string sourceId,
        Uri uri,
        ResourceScopeVector? resourceScope = null,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        string? authScope = null,
        string? canonicalUrl = null,
        string method = "GET",
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        string? expectedSha256 = null,
        long? expectedMaxBytes = null,
        AssetDownloadStrategy preferredStrategy = AssetDownloadStrategy.Auto,
        bool useConditionalValidators = true,
        SessionId? sessionId = null,
        TimeSpan? headersTimeout = null,
        TimeSpan? readIdleTimeout = null,
        TimeSpan? overallDeadline = null,
        int? requestedChunks = null,
        TimeSpan? retentionPeriod = null,
        Func<AssetCheckpointRecord, CancellationToken, ValueTask>? onCheckpointSavedAsync = null)
    {
        if (!assetId.IsValid)
        {
            throw new ArgumentException("AssetId must be initialized.", nameof(assetId));
        }

        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentNullException.ThrowIfNull(uri);
        if (expectedMaxBytes.HasValue && expectedMaxBytes.Value <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(expectedMaxBytes), "ExpectedMaxBytes must be strictly positive when specified.");
        }

        if (requestedChunks.HasValue && requestedChunks.Value <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(requestedChunks), "RequestedChunks must be strictly positive when specified.");
        }

        AssetId = assetId;
        TenantId = tenantId;
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        Uri = uri;
        ResourceScope = resourceScope ?? new ResourceScopeVector(
            tenantId: tenantId,
            runId: runId,
            sourceId: SourceId,
            domain: uri.IsAbsoluteUri ? uri.IdnHost : null,
            taskClass: "asset");
        RunId = runId is { IsValid: true } r ? r : null;
        TaskId = taskId is { IsValid: true } t ? t : null;
        AuthScope = string.IsNullOrWhiteSpace(authScope) ? "default" : authScope.Trim();
        CanonicalUrl = string.IsNullOrWhiteSpace(canonicalUrl) ? uri.AbsoluteUri : canonicalUrl.Trim();
        Method = RequestTarget.ValidateHttpMethod(method);
        Headers = headers is null || headers.Count == 0
            ? Array.AsReadOnly(Array.Empty<KeyValuePair<string, string>>())
            : Array.AsReadOnly([.. headers]);
        ExpectedSha256 = string.IsNullOrWhiteSpace(expectedSha256) ? null : expectedSha256.Trim().ToLowerInvariant();
        ExpectedMaxBytes = expectedMaxBytes;
        PreferredStrategy = preferredStrategy;
        UseConditionalValidators = useConditionalValidators;
        SessionId = sessionId is { IsValid: true } s ? s : null;
        HeadersTimeout = headersTimeout ?? TimeSpan.FromSeconds(15);
        ReadIdleTimeout = readIdleTimeout ?? TimeSpan.FromSeconds(30);
        OverallDeadline = overallDeadline ?? TimeSpan.FromMinutes(30);
        RequestedChunks = requestedChunks;
        RetentionPeriod = retentionPeriod;
        OnCheckpointSavedAsync = onCheckpointSavedAsync;
    }

    /// <summary>Gets the stable logical asset identifier used for durable resume checkpoints.</summary>
    public AssetId AssetId { get; }

    /// <summary>Gets the owning tenant isolation scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the authorized source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the target remote URI.</summary>
    public Uri Uri { get; }

    /// <summary>Gets the resource scope vector governed by <see cref="IResourceGovernor"/>.</summary>
    public ResourceScopeVector ResourceScope { get; }

    /// <summary>Gets the optional owning Run identifier.</summary>
    public RunId? RunId { get; }

    /// <summary>Gets the optional owning Task identifier.</summary>
    public GlobalTaskId? TaskId { get; }

    /// <summary>Gets the authorization scope isolating URL validator reuse (TECHNICAL-SPEC.md §11.2).</summary>
    public string AuthScope { get; }

    /// <summary>Gets the canonical URL key used for URL validator lookup and reference tracking.</summary>
    public string CanonicalUrl { get; }

    /// <summary>Gets the HTTP method (default <c>GET</c>).</summary>
    public string Method { get; }

    /// <summary>Gets optional custom request headers.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers { get; }

    /// <summary>Gets an optional expected lowercase hex SHA-256 digest.</summary>
    public string? ExpectedSha256 { get; }

    /// <summary>Gets an optional hard maximum payload byte limit.</summary>
    public long? ExpectedMaxBytes { get; }

    /// <summary>Gets the requested download strategy.</summary>
    public AssetDownloadStrategy PreferredStrategy { get; }

    /// <summary>Gets a value indicating whether cached <c>ETag</c>/<c>Last-Modified</c> conditional validators may be sent.</summary>
    public bool UseConditionalValidators { get; }

    /// <summary>Gets the optional session identifier.</summary>
    public SessionId? SessionId { get; }

    /// <summary>Gets the HTTP response headers timeout.</summary>
    public TimeSpan HeadersTimeout { get; }

    /// <summary>Gets the HTTP response body read-idle timeout.</summary>
    public TimeSpan ReadIdleTimeout { get; }

    /// <summary>Gets the overall request deadline.</summary>
    public TimeSpan OverallDeadline { get; }

    /// <summary>Gets an optional requested chunk count when using <see cref="AssetDownloadStrategy.DownloaderAdapter"/>.</summary>
    public int? RequestedChunks { get; }

    /// <summary>Gets an optional retention duration for the committed CAS object.</summary>
    public TimeSpan? RetentionPeriod { get; }

    /// <summary>
    /// Gets an optional post-flush checkpoint notification hook (never persisted; used for deterministic telemetry or crash fault-injection tests).
    /// </summary>
    public Func<AssetCheckpointRecord, CancellationToken, ValueTask>? OnCheckpointSavedAsync { get; }
}

/// <summary>
/// Immutable durable download checkpoint record persisted ONLY AFTER staging bytes are flushed to disk (R09, §9.2).
/// </summary>
public sealed record AssetCheckpointRecord(
    AssetId AssetId,
    TenantId TenantId,
    string SourceId,
    string CanonicalUrl,
    string? StrongETag,
    DateTimeOffset? LastModified,
    long? TotalBytes,
    long FlushedBytes,
    string? StagingKey,
    string? StagingFilePath,
    string? MultipartUploadId,
    string UploadedPartsJson,
    string RunningHashOrChunkDigestsJson,
    long Version,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Immutable committed CAS object catalog entry uniquely indexed by <c>(TenantId, ContentSha256)</c> (§11.2, §12.5.2).
/// </summary>
public sealed record AssetObjectRecord(
    string ObjectId,
    TenantId TenantId,
    string ContentSha256,
    long SizeBytes,
    string MediaType,
    string StoreId,
    string ObjectKey,
    StorageDurabilityClass DurabilityClass,
    string? ETag,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? RetentionUntilUtc);

/// <summary>
/// Immutable business reference linking a Run/Task/URL to a committed <see cref="AssetObjectRecord"/>.
/// </summary>
public sealed record AssetReferenceRecord(
    string ReferenceId,
    string ObjectId,
    TenantId TenantId,
    RunId? RunId,
    GlobalTaskId? TaskId,
    string SourceId,
    string CanonicalUrl,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Immutable cached HTTP conditional validator entry scoped strictly by <c>(TenantId, SourceId, AuthScope, CanonicalUrl)</c> (§11.2).
/// </summary>
public sealed record AssetUrlValidatorRecord(
    TenantId TenantId,
    string SourceId,
    string AuthScope,
    string CanonicalUrl,
    string? ETag,
    DateTimeOffset? LastModified,
    string? ObjectId,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Result returned by <see cref="IAssetCatalogStore.PublishObjectAndReferenceAsync"/>.
/// </summary>
public sealed record AssetPublishResult(
    AssetObjectRecord Object,
    AssetReferenceRecord Reference,
    bool CreatedNewObject);

/// <summary>
/// Terminal outcome returned by the Asset Engine for a single <see cref="AssetDownloadRequest"/>.
/// </summary>
public sealed record AssetDownloadOutcome(
    AssetDownloadStatus Status,
    AssetObjectRecord? Object,
    AssetReferenceRecord? Reference,
    long BytesTransferred,
    string? ContentSha256,
    bool UsedRangeResume,
    long ResumedFromOffset,
    bool RestartedFromScratch,
    AssetDownloadStrategy ExecutedStrategy,
    ErrorCategory ErrorCategory = ErrorCategory.None,
    string? ErrorMessage = null);

/// <summary>
/// Lifecycle event wait condition for isolated headless browser navigation.
/// </summary>
public enum BrowserWaitUntil
{
    /// <summary>Wait for the DOMContentLoaded event.</summary>
    DomContentLoaded = 0,

    /// <summary>Wait for the full window load event.</summary>
    Load = 1,

    /// <summary>Wait until there are no active network connections for at least 500 ms.</summary>
    NetworkIdle = 2,

    /// <summary>Wait until network response is received and document starts loading.</summary>
    Commit = 3,
}

/// <summary>
/// Options controlling a single isolated browser fetch request.
/// </summary>
public sealed record BrowserFetchOptions
{
    /// <summary>Gets a singleton default options instance.</summary>
    public static BrowserFetchOptions Default { get; } = new();

    /// <summary>Initializes validated <see cref="BrowserFetchOptions"/>.</summary>
    public BrowserFetchOptions(
        TimeSpan? navigationTimeout = null,
        TimeSpan? overallDeadline = null,
        long maxResponseBytes = 8L * 1024 * 1024,
        BrowserWaitUntil waitUntil = BrowserWaitUntil.Load,
        IReadOnlyCollection<string>? allowedOrigins = null,
        bool captureRenderedHtml = true,
        bool blockNonHttpSubresources = true)
    {
        var navTimeout = navigationTimeout ?? TimeSpan.FromSeconds(15);
        var deadline = overallDeadline ?? TimeSpan.FromSeconds(30);
        if (navTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(navigationTimeout), "NavigationTimeout must be strictly positive.");
        }

        if (deadline <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(overallDeadline), "OverallDeadline must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxResponseBytes);

        NavigationTimeout = navTimeout;
        OverallDeadline = deadline;
        MaxResponseBytes = maxResponseBytes;
        WaitUntil = waitUntil;
        AllowedOrigins = allowedOrigins is null || allowedOrigins.Count == 0
            ? Array.AsReadOnly(Array.Empty<string>())
            : Array.AsReadOnly([.. allowedOrigins]);
        CaptureRenderedHtml = captureRenderedHtml;
        BlockNonHttpSubresources = blockNonHttpSubresources;
    }

    /// <summary>Gets the per-navigation timeout enforced by the browser.</summary>
    public TimeSpan NavigationTimeout { get; }

    /// <summary>Gets the hard overall deadline across pool wait, navigation, and content extraction.</summary>
    public TimeSpan OverallDeadline { get; }

    /// <summary>Gets the hard response byte limit enforced on captured output.</summary>
    public long MaxResponseBytes { get; }

    /// <summary>Gets the navigation completion condition.</summary>
    public BrowserWaitUntil WaitUntil { get; }

    /// <summary>Gets an optional list of explicitly permitted origins (e.g., <c>http://127.0.0.1:5000</c>).</summary>
    public IReadOnlyList<string> AllowedOrigins { get; }

    /// <summary>Gets a value indicating whether to capture rendered DOM HTML (true) or raw main-document bytes (false).</summary>
    public bool CaptureRenderedHtml { get; }

    /// <summary>Gets a value indicating whether non-HTTP(S) subresource schemes (e.g., <c>file:</c>, <c>ftp:</c>) are aborted.</summary>
    public bool BlockNonHttpSubresources { get; }
}

/// <summary>
/// Isolated browser fetch request executed by <see cref="IBrowserTransport"/> under <see cref="ResourceKind.BrowserSlot"/>.
/// </summary>
public sealed record BrowserFetchRequest
{
    /// <summary>Initializes a validated <see cref="BrowserFetchRequest"/>.</summary>
    public BrowserFetchRequest(
        Uri uri,
        TenantId tenantId,
        string sourceId,
        ResourceScopeVector? resourceScope = null,
        BrowserFetchOptions? options = null,
        IReadOnlyList<KeyValuePair<string, string>>? extraHeaders = null,
        IUriSafetyChecker? ssrfCheck = null)
    {
        ArgumentNullException.ThrowIfNull(uri);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        Uri = uri;
        TenantId = tenantId;
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        ResourceScope = resourceScope ?? new ResourceScopeVector(
            tenantId: tenantId,
            sourceId: SourceId,
            domain: uri.IsAbsoluteUri ? uri.IdnHost : null,
            taskClass: "browser");
        Options = options ?? BrowserFetchOptions.Default;
        ExtraHeaders = extraHeaders is null || extraHeaders.Count == 0
            ? Array.AsReadOnly(Array.Empty<KeyValuePair<string, string>>())
            : Array.AsReadOnly([.. extraHeaders]);
        SsrfCheck = ssrfCheck;
    }

    /// <summary>Gets the target navigation URI.</summary>
    public Uri Uri { get; }

    /// <summary>Gets the owning tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the authorized logical source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the governed resource scope vector.</summary>
    public ResourceScopeVector ResourceScope { get; }

    /// <summary>Gets the browser fetch options.</summary>
    public BrowserFetchOptions Options { get; }

    /// <summary>Gets optional extra HTTP headers sent during browser navigation.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> ExtraHeaders { get; }

    /// <summary>Gets an optional per-request URI safety checker override.</summary>
    public IUriSafetyChecker? SsrfCheck { get; }
}

/// <summary>
/// Input request for an optional <see cref="IAssetDownloadTransport"/> adapter (e.g., <c>bezzad/Downloader</c>).
/// </summary>
public sealed record AssetDownloadTransportRequest(
    Uri Uri,
    TenantId TenantId,
    string SourceId,
    ResourceScopeVector ResourceScope,
    IReadOnlyList<KeyValuePair<string, string>> Headers,
    long? MaxBytes,
    int? RequestedChunks,
    TimeSpan Timeout);

/// <summary>
/// Verified file download result returned by <see cref="IAssetDownloadTransport"/>.
/// </summary>
public sealed record AssetDownloadTransportResult(
    string FilePath,
    long SizeBytes,
    string Sha256Hex,
    string? ETag,
    DateTimeOffset? LastModified,
    string? MediaType,
    bool SupportsRange,
    int EffectiveChunks);

/// <summary>
/// Exception thrown by <see cref="IUriSafetyChecker"/> when a target URI violates SSRF/egress policy.
/// </summary>
public sealed class UriSafetyException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="UriSafetyException"/>.</summary>
    public UriSafetyException()
        : base("URI blocked by SSRF safety policy.")
    {
    }

    /// <summary>Initializes a new <see cref="UriSafetyException"/> with a message.</summary>
    public UriSafetyException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new <see cref="UriSafetyException"/> with a message and inner exception.</summary>
    public UriSafetyException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <inheritdoc />
    public ErrorCategory Category => ErrorCategory.SsrfBlocked;

    /// <inheritdoc />
    public int? StatusCode => null;

    /// <inheritdoc />
    public TimeSpan? RetryAfter => null;
}

/// <summary>
/// Fail-closed default pure-Abstractions <see cref="IUriSafetyChecker"/> blocking non-HTTP(S) schemes,
/// embedded userinfo, protocol-relative URLs, loopback, link-local/cloud metadata, private RFC1918/ULA ranges,
/// and non-standard ports when no explicit <c>SsrfValidator</c> is supplied.
/// </summary>
public sealed class StrictDefaultUriSafetyChecker : IUriSafetyChecker
{
    /// <summary>Gets the singleton fail-closed default URI safety checker.</summary>
    public static StrictDefaultUriSafetyChecker Instance { get; } = new();

    private StrictDefaultUriSafetyChecker()
    {
    }

    /// <inheritdoc />
    public void ValidateUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);

        var original = uri.OriginalString.TrimStart();
        if (original.StartsWith("//", StringComparison.Ordinal) ||
            original.StartsWith(@"\\", StringComparison.Ordinal) ||
            original.StartsWith(@"/\", StringComparison.Ordinal) ||
            original.StartsWith(@"\/", StringComparison.Ordinal))
        {
            throw new UriSafetyException("Protocol-relative URI is blocked by default SSRF policy.");
        }

        if (!uri.IsAbsoluteUri)
        {
            throw new UriSafetyException("Non-absolute URI is blocked by default SSRF policy.");
        }

        if (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            throw new UriSafetyException($"URI scheme '{uri.Scheme}' is blocked by default SSRF policy.");
        }

        if (!string.IsNullOrEmpty(uri.UserInfo))
        {
            throw new UriSafetyException("Embedded URL userinfo credentials are blocked by default SSRF policy.");
        }

        var host = NormalizeHost(uri.IdnHost);
        ValidateHostName(host, uri.Port);

        if (IPAddress.TryParse(host, out var ip))
        {
            ValidateAddress(ip, uri.Port);
        }
    }

    /// <inheritdoc />
    public void ValidateHostName(string host, int port)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new UriSafetyException("Host is missing or empty under default SSRF policy.");
        }

        var normalized = NormalizeHost(host);
        if (string.IsNullOrEmpty(normalized) ||
            string.Equals(normalized, "localhost", StringComparison.OrdinalIgnoreCase) ||
            normalized.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalized, "metadata.google.internal", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalized, "metadata.goog", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalized, "metadata", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalized, "instance-data", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalized, "instance-data.ec2.internal", StringComparison.OrdinalIgnoreCase))
        {
            throw new UriSafetyException($"Host '{normalized}' is blocked by default SSRF policy.");
        }

        if (port is not (80 or 443))
        {
            throw new UriSafetyException(
                string.Create(CultureInfo.InvariantCulture, $"Port {port} is blocked by default SSRF policy."));
        }

        if (IPAddress.TryParse(normalized, out var literalIp))
        {
            ValidateAddress(literalIp, port);
        }
    }

    /// <inheritdoc />
    public void ValidateAddress(IPAddress address, int port)
    {
        ArgumentNullException.ThrowIfNull(address);

        if (port is not (80 or 443))
        {
            throw new UriSafetyException(
                string.Create(CultureInfo.InvariantCulture, $"Port {port} is blocked by default SSRF policy."));
        }

        var effective = address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
        if (IPAddress.IsLoopback(effective) || IsPrivateOrReserved(effective))
        {
            throw new UriSafetyException("Private, loopback, or reserved IP address is blocked by default SSRF policy.");
        }
    }

    private static string NormalizeHost(string host)
    {
        var trimmed = host.Trim();
        if (trimmed.Length >= 2 && trimmed[0] == '[' && trimmed[^1] == ']')
        {
            trimmed = trimmed[1..^1];
        }

        return trimmed.TrimEnd('.');
    }

    private static bool IsPrivateOrReserved(IPAddress ip)
    {
        if (ip.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> b = stackalloc byte[4];
            if (!ip.TryWriteBytes(b, out var written) || written != 4)
            {
                return true;
            }

            return b[0] == 0 ||
                   b[0] == 10 ||
                   b[0] == 127 ||
                   (b[0] == 169 && b[1] == 254) ||
                   (b[0] == 172 && b[1] is >= 16 and <= 31) ||
                   (b[0] == 192 && b[1] == 168) ||
                   (b[0] == 100 && b[1] is >= 64 and <= 127) ||
                   (b[0] == 192 && b[1] == 0 && (b[2] == 0 || b[2] == 2)) ||
                   (b[0] == 192 && b[1] == 88 && b[2] == 99) ||
                   (b[0] == 198 && (b[1] == 18 || b[1] == 19)) ||
                   (b[0] == 198 && b[1] == 51 && b[2] == 100) ||
                   (b[0] == 203 && b[1] == 0 && b[2] == 113) ||
                   b[0] >= 224;
        }

        if (ip.AddressFamily == AddressFamily.InterNetworkV6)
        {
            Span<byte> b = stackalloc byte[16];
            if (!ip.TryWriteBytes(b, out var written) || written != 16)
            {
                return true;
            }

            var allZero = true;
            for (var i = 0; i < 16; i++)
            {
                if (b[i] != 0)
                {
                    allZero = false;
                    break;
                }
            }

            if (allZero)
            {
                return true;
            }

            // IPv4-compatible ::/96, SIIT ::ffff:0:0:0/96, well-known NAT64 64:ff9b::/96
            if (IsAllZero(b[..12]) ||
                (IsAllZero(b[..8]) && b[8] == 0xFF && b[9] == 0xFF && b[10] == 0x00 && b[11] == 0x00) ||
                (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xFF && b[3] == 0x9B && IsAllZero(b[4..12])))
            {
                return IsPrivateOrReserved(new IPAddress(b[12..]));
            }

            // Local NAT64 64:ff9b:1::/48, discard 100::/64, Teredo 2001::/32, doc 2001:db8::/32, 6to4 2002::/16,
            // link-local fe80::/10, site-local fec0::/10, ULA fc00::/7, multicast ff00::/8
            return (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xFF && b[3] == 0x9B && b[4] == 0x00 && b[5] == 0x01) ||
                   (b[0] == 0x01 && b[1] == 0x00 && IsAllZero(b[2..8])) ||
                   (b[0] == 0x20 && b[1] == 0x01 && b[2] == 0x00 && b[3] == 0x00) ||
                   (b[0] == 0x20 && b[1] == 0x01 && b[2] == 0x0D && b[3] == 0xB8) ||
                   (b[0] == 0x20 && b[1] == 0x02) ||
                   (b[0] == 0xFE && (b[1] & 0x80) == 0x80) ||
                   (b[0] & 0xFE) == 0xFC ||
                   b[0] == 0xFF;
        }

        return true;
    }

    private static bool IsAllZero(ReadOnlySpan<byte> span)
    {
        for (var i = 0; i < span.Length; i++)
        {
            if (span[i] != 0)
            {
                return false;
            }
        }

        return true;
    }
}

/// <summary>
/// Lightweight delegate-backed <see cref="IUriSafetyChecker"/> allowing pure-Abstractions wiring without cross-module coupling.
/// </summary>
public sealed class DelegateUriSafetyChecker : IUriSafetyChecker
{
    private readonly Action<Uri> _validate;
    private readonly Action<string, int>? _validateHostName;
    private readonly Action<IPAddress, int>? _validateAddress;

    /// <summary>
    /// Initializes a <see cref="DelegateUriSafetyChecker"/> wrapping <paramref name="validate"/> with optional
    /// explicit host and resolved-IP validation delegates.
    /// </summary>
    public DelegateUriSafetyChecker(
        Action<Uri> validate,
        Action<string, int>? validateHostName = null,
        Action<IPAddress, int>? validateAddress = null)
    {
        ArgumentNullException.ThrowIfNull(validate);
        _validate = validate;
        _validateHostName = validateHostName;
        _validateAddress = validateAddress;
    }

    /// <inheritdoc />
    public void ValidateUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        _validate(uri);
    }

    /// <inheritdoc />
    public void ValidateHostName(string host, int port)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        if (_validateHostName is not null)
        {
            _validateHostName(host, port);
            return;
        }

        var normalized = host.Trim();
        var formattedHost = normalized.Contains(':', StringComparison.Ordinal) && !normalized.StartsWith('[')
            ? $"[{normalized}]"
            : normalized;
        var synthetic = new Uri(string.Create(CultureInfo.InvariantCulture, $"http://{formattedHost}:{port}/"), UriKind.Absolute);
        _validate(synthetic);
    }

    /// <inheritdoc />
    public void ValidateAddress(IPAddress address, int port)
    {
        ArgumentNullException.ThrowIfNull(address);
        if (_validateAddress is not null)
        {
            _validateAddress(address, port);
            return;
        }

        var hostPart = address.AddressFamily == AddressFamily.InterNetworkV6
            ? $"[{address}]"
            : address.ToString();
        var synthetic = new Uri(string.Create(CultureInfo.InvariantCulture, $"http://{hostPart}:{port}/"), UriKind.Absolute);
        _validate(synthetic);
    }
}
