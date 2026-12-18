using System.Text.Json.Serialization;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Immutable emitted business result record routed to the Pipeline/ResultSink branch.
/// </summary>
public sealed class ResultEmission
{
    private readonly byte[] _payloadUtf8;

    /// <summary>Initializes a validated <see cref="ResultEmission"/>.</summary>
    [JsonConstructor]
    public ResultEmission(
        string resultKey,
        string schemaName,
        int schemaVersion,
        ReadOnlyMemory<byte> payloadUtf8,
        string? businessKey = null,
        string? contentHash = null)
    {
        ResultKey = IdentifierValidation.ValidateStringId(resultKey, nameof(resultKey), 256);
        SchemaName = IdentifierValidation.ValidateStringId(schemaName, nameof(schemaName), 256);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(schemaVersion);
        SchemaVersion = schemaVersion;
        _payloadUtf8 = payloadUtf8.IsEmpty ? [] : payloadUtf8.ToArray();
        BusinessKey = string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim();
        ContentHash = string.IsNullOrWhiteSpace(contentHash) ? null : contentHash.Trim();
    }

    /// <summary>Gets the deterministic idempotency key for this result within the task/run.</summary>
    public string ResultKey { get; }

    /// <summary>Gets the logical schema or DTO type name.</summary>
    public string SchemaName { get; }

    /// <summary>Gets the result schema version (&gt;= 1).</summary>
    public int SchemaVersion { get; }

    /// <summary>Gets the immutable UTF-8 encoded result payload.</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> PayloadUtf8 => _payloadUtf8;

    /// <summary>Gets the optional semantic business entity key.</summary>
    public string? BusinessKey { get; }

    /// <summary>Gets the optional normalized content hash for incremental change detection.</summary>
    public string? ContentHash { get; }
}

/// <summary>
/// Immutable request to download a remote file/binary asset through the Asset Engine (Design 02 §5).
/// </summary>
public sealed class AssetRequest
{
    /// <summary>Initializes a validated <see cref="AssetRequest"/>.</summary>
    [JsonConstructor]
    public AssetRequest(
        RequestSpec request,
        string? logicalName = null,
        string? expectedSha256 = null,
        long? maxBytes = null,
        string? businessKey = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (maxBytes.HasValue && maxBytes.Value <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBytes), "MaxBytes must be strictly positive when specified.");
        }

        Request = request;
        LogicalName = string.IsNullOrWhiteSpace(logicalName) ? null : logicalName.Trim();
        ExpectedSha256 = string.IsNullOrWhiteSpace(expectedSha256) ? null : expectedSha256.Trim();
        MaxBytes = maxBytes;
        BusinessKey = string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim();
    }

    /// <summary>Gets the remote HTTP request specification for the asset.</summary>
    public RequestSpec Request { get; }

    /// <summary>Gets the optional logical asset filename/label.</summary>
    public string? LogicalName { get; }

    /// <summary>Gets the optional expected SHA-256 hex digest for integrity verification.</summary>
    public string? ExpectedSha256 { get; }

    /// <summary>Gets the optional hard size cap in bytes.</summary>
    public long? MaxBytes { get; }

    /// <summary>Gets the optional business correlation key.</summary>
    public string? BusinessKey { get; }
}

/// <summary>
/// Immutable already-acquired binary content emitted directly to storage without triggering another network download (Design 02 §5).
/// </summary>
public sealed class AssetContent
{
    private readonly byte[] _contentBytes;

    /// <summary>Initializes an <see cref="AssetContent"/> from raw bytes.</summary>
    [JsonConstructor]
    public AssetContent(
        string logicalName,
        string contentType,
        ReadOnlyMemory<byte> contentBytes,
        AssetReference? existingReference = null,
        string? businessKey = null)
    {
        LogicalName = IdentifierValidation.ValidateStringId(logicalName, nameof(logicalName), 256);
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        if (contentBytes.IsEmpty && existingReference is null)
        {
            throw new ArgumentException("AssetContent must supply either non-empty ContentBytes or an ExistingReference.");
        }

        ContentType = contentType.Trim();
        _contentBytes = contentBytes.IsEmpty ? [] : contentBytes.ToArray();
        ExistingReference = existingReference;
        BusinessKey = string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim();
    }

    /// <summary>Gets the logical asset name.</summary>
    public string LogicalName { get; }

    /// <summary>Gets the media content type.</summary>
    public string ContentType { get; }

    /// <summary>Gets the immutable raw content bytes (empty when referencing an already stored object).</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> ContentBytes => _contentBytes;

    /// <summary>Gets an optional existing committed <see cref="AssetReference"/>.</summary>
    public AssetReference? ExistingReference { get; }

    /// <summary>Gets the optional business correlation key.</summary>
    public string? BusinessKey { get; }
}

/// <summary>
/// Immutable reference to a committed content-addressed object in durable storage (TECHNICAL-SPEC.md §11.2, §12.5).
/// </summary>
public sealed record AssetReference
{
    /// <summary>Initializes a validated <see cref="AssetReference"/>.</summary>
    [JsonConstructor]
    public AssetReference(
        AssetId assetId,
        TenantId tenantId,
        string storeId,
        string objectKey,
        string sha256Hex,
        long byteLength,
        string contentType,
        string? versionTag = null)
    {
        if (!assetId.IsValid)
        {
            throw new ArgumentException("AssetId must be initialized.", nameof(assetId));
        }

        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        StoreId = IdentifierValidation.ValidateStringId(storeId, nameof(storeId), 128);
        ObjectKey = IdentifierValidation.ValidateStringId(objectKey, nameof(objectKey), 1024);
        Sha256Hex = IdentifierValidation.ValidateStringId(sha256Hex, nameof(sha256Hex), 128);
        ArgumentOutOfRangeException.ThrowIfNegative(byteLength);
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);

        AssetId = assetId;
        TenantId = tenantId;
        ByteLength = byteLength;
        ContentType = contentType.Trim();
        VersionTag = string.IsNullOrWhiteSpace(versionTag) ? null : versionTag.Trim();
    }

    /// <summary>Gets the asset identifier.</summary>
    public AssetId AssetId { get; }

    /// <summary>Gets the owning tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the storage backend/pool identifier.</summary>
    public string StoreId { get; }

    /// <summary>Gets the storage object key within <see cref="StoreId"/>.</summary>
    public string ObjectKey { get; }

    /// <summary>Gets the SHA-256 hex digest of the stored content.</summary>
    public string Sha256Hex { get; }

    /// <summary>Gets the exact byte length of the stored object.</summary>
    public long ByteLength { get; }

    /// <summary>Gets the content media type.</summary>
    public string ContentType { get; }

    /// <summary>Gets the optional provider version/ETag identifier.</summary>
    public string? VersionTag { get; }
}

/// <summary>
/// Immutable domain/runtime fact emitted into the transactional Outbox.
/// </summary>
public sealed class EventEmission
{
    private readonly byte[] _payloadUtf8;

    /// <summary>Initializes a validated <see cref="EventEmission"/>.</summary>
    [JsonConstructor]
    public EventEmission(
        EventId eventId,
        string eventType,
        int schemaVersion,
        ReadOnlyMemory<byte> payloadUtf8,
        DateTimeOffset occurredAtUtc,
        string? partitionKey = null)
    {
        if (!eventId.IsValid)
        {
            throw new ArgumentException("EventId must be initialized.", nameof(eventId));
        }

        EventType = IdentifierValidation.ValidateStringId(eventType, nameof(eventType), 256);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(schemaVersion);
        EventId = eventId;
        SchemaVersion = schemaVersion;
        _payloadUtf8 = payloadUtf8.IsEmpty ? [] : payloadUtf8.ToArray();
        OccurredAtUtc = occurredAtUtc.ToUniversalTime();
        PartitionKey = string.IsNullOrWhiteSpace(partitionKey) ? null : partitionKey.Trim();
    }

    /// <summary>Gets the globally unique idempotent event identifier.</summary>
    public EventId EventId { get; }

    /// <summary>Gets the event type name.</summary>
    public string EventType { get; }

    /// <summary>Gets the event schema version (&gt;= 1).</summary>
    public int SchemaVersion { get; }

    /// <summary>Gets the immutable UTF-8 event payload.</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> PayloadUtf8 => _payloadUtf8;

    /// <summary>Gets the UTC occurrence timestamp.</summary>
    public DateTimeOffset OccurredAtUtc { get; }

    /// <summary>Gets the optional messaging partition key.</summary>
    public string? PartitionKey { get; }
}

/// <summary>
/// Immutable durable checkpoint/cursor update committed atomically with a task batch (Design 03 §2–§3).
/// </summary>
public sealed class CheckpointUpdate
{
    private readonly byte[] _payloadUtf8;

    /// <summary>Initializes a validated <see cref="CheckpointUpdate"/>.</summary>
    [JsonConstructor]
    public CheckpointUpdate(
        string checkpointKind,
        long version,
        ReadOnlyMemory<byte> payloadUtf8,
        string? cursor = null)
    {
        CheckpointKind = IdentifierValidation.ValidateStringId(checkpointKind, nameof(checkpointKind), 128);
        ArgumentOutOfRangeException.ThrowIfNegative(version);
        Version = version;
        _payloadUtf8 = payloadUtf8.IsEmpty ? [] : payloadUtf8.ToArray();
        Cursor = cursor;
    }

    /// <summary>Gets the logical checkpoint category (e.g., pagination, fanout, incremental).</summary>
    public string CheckpointKind { get; }

    /// <summary>Gets the monotonic checkpoint version.</summary>
    public long Version { get; }

    /// <summary>Gets the immutable UTF-8 checkpoint state payload.</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> PayloadUtf8 => _payloadUtf8;

    /// <summary>Gets the optional opaque pagination or incremental cursor string.</summary>
    public string? Cursor { get; }
}

/// <summary>
/// Composable immutable collection of effects emitted during a single task execution (TECHNICAL-SPEC.md §4.4, §10.1, Design 01 §2).
/// Supports 0..N results, child tasks, asset requests, asset contents, events, and checkpoints simultaneously.
/// </summary>
public sealed class CrawlEffects
{
    /// <summary>Gets the singleton empty <see cref="CrawlEffects"/> instance.</summary>
    public static CrawlEffects Empty { get; } = new();

    /// <summary>Initializes an immutable <see cref="CrawlEffects"/> aggregate.</summary>
    public CrawlEffects(
        IReadOnlyList<ResultEmission>? results = null,
        IReadOnlyList<TaskSpec>? childTasks = null,
        IReadOnlyList<AssetRequest>? assetRequests = null,
        IReadOnlyList<AssetContent>? assetContents = null,
        IReadOnlyList<EventEmission>? events = null,
        IReadOnlyList<CheckpointUpdate>? checkpoints = null)
    {
        Results = CopyNonNull(results, nameof(results));
        ChildTasks = CopyNonNull(childTasks, nameof(childTasks));
        AssetRequests = CopyNonNull(assetRequests, nameof(assetRequests));
        AssetContents = CopyNonNull(assetContents, nameof(assetContents));
        Events = CopyNonNull(events, nameof(events));
        Checkpoints = CopyNonNull(checkpoints, nameof(checkpoints));
    }

    private static IReadOnlyList<T> CopyNonNull<T>(IReadOnlyList<T>? source, string paramName)
        where T : class
    {
        if (source is null || source.Count == 0)
        {
            return Array.AsReadOnly(Array.Empty<T>());
        }

        var copy = new T[source.Count];
        for (var i = 0; i < source.Count; i++)
        {
            copy[i] = source[i] ?? throw new ArgumentException($"Collection '{paramName}' must not contain null elements.", paramName);
        }

        return Array.AsReadOnly(copy);
    }

    /// <summary>Gets emitted business results routed to the Pipeline.</summary>
    public IReadOnlyList<ResultEmission> Results { get; }

    /// <summary>Gets dynamically discovered child tasks committed atomically to the Frontier.</summary>
    public IReadOnlyList<TaskSpec> ChildTasks { get; }

    /// <summary>Gets remote asset download requests.</summary>
    public IReadOnlyList<AssetRequest> AssetRequests { get; }

    /// <summary>Gets already-acquired binary asset contents.</summary>
    public IReadOnlyList<AssetContent> AssetContents { get; }

    /// <summary>Gets transactional Outbox event emissions.</summary>
    public IReadOnlyList<EventEmission> Events { get; }

    /// <summary>Gets durable checkpoint updates.</summary>
    public IReadOnlyList<CheckpointUpdate> Checkpoints { get; }

    /// <summary>Gets the total count across all effect categories.</summary>
    public int TotalEffectCount =>
        Results.Count +
        ChildTasks.Count +
        AssetRequests.Count +
        AssetContents.Count +
        Events.Count +
        Checkpoints.Count;

    /// <summary>Gets a value indicating whether zero effects were emitted.</summary>
    public bool IsEmpty => TotalEffectCount == 0;
}

/// <summary>
/// Complete execution result produced by a single Task Attempt for atomic commit coordination.
/// </summary>
public sealed record TaskExecutionOutcome
{
    /// <summary>Initializes a validated <see cref="TaskExecutionOutcome"/>.</summary>
    public TaskExecutionOutcome(
        TaskOutcomeKind outcomeKind,
        CrawlEffects? effects = null,
        ErrorCategory errorCategory = ErrorCategory.None,
        string? errorMessage = null,
        TimeSpan? retryAfter = null,
        CheckpointUpdate? newCheckpoint = null)
    {
        if (retryAfter.HasValue && retryAfter.Value < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(retryAfter), "RetryAfter cannot be negative.");
        }

        OutcomeKind = outcomeKind;
        Effects = effects ?? CrawlEffects.Empty;
        ErrorCategory = errorCategory;
        ErrorMessage = errorMessage;
        RetryAfter = retryAfter;
        NewCheckpoint = newCheckpoint;
    }

    /// <summary>Gets the task attempt outcome classification.</summary>
    public TaskOutcomeKind OutcomeKind { get; }

    /// <summary>Gets the composable effects to commit atomically.</summary>
    public CrawlEffects Effects { get; }

    /// <summary>Gets the normalized error category (<see cref="ErrorCategory.None"/> on success).</summary>
    public ErrorCategory ErrorCategory { get; }

    /// <summary>Gets the optional sanitized error summary.</summary>
    public string? ErrorMessage { get; }

    /// <summary>Gets the optional server-supplied retry delay hint.</summary>
    public TimeSpan? RetryAfter { get; }

    /// <summary>Gets the optional terminal checkpoint update.</summary>
    public CheckpointUpdate? NewCheckpoint { get; }

    /// <summary>Creates a successful outcome carrying the given effects.</summary>
    public static TaskExecutionOutcome Succeeded(CrawlEffects? effects = null, CheckpointUpdate? checkpoint = null) =>
        new(TaskOutcomeKind.Succeeded, effects, ErrorCategory.None, null, null, checkpoint);

    /// <summary>Creates a retryable failure outcome.</summary>
    public static TaskExecutionOutcome RetryableFailure(
        ErrorCategory category,
        string? errorMessage = null,
        TimeSpan? retryAfter = null,
        CheckpointUpdate? checkpoint = null) =>
        new(TaskOutcomeKind.RetryableFailure, CrawlEffects.Empty, category, errorMessage, retryAfter, checkpoint);

    /// <summary>Creates a permanent failure outcome.</summary>
    public static TaskExecutionOutcome PermanentFailure(ErrorCategory category, string? errorMessage = null) =>
        new(TaskOutcomeKind.PermanentFailure, CrawlEffects.Empty, category, errorMessage);
}
