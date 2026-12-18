using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Incremental;

/// <summary>
/// Layer 1 refresh group policy defining adaptive refresh bounds and a mandatory hard SLA ceiling
/// so unchanged entities never decay to an infinite check interval (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public sealed record RefreshGroupPolicy
{
    /// <summary>Initializes a validated <see cref="RefreshGroupPolicy"/>.</summary>
    public RefreshGroupPolicy(
        string groupId,
        TenantId tenantId,
        string sourceId,
        TimeSpan minRefreshInterval,
        TimeSpan baseRefreshInterval,
        TimeSpan maxRefreshInterval,
        double unchangedBackoffMultiplier = 2.0,
        double changedResetFactor = 0.5,
        TimeSpan? fullRescanInterval = null)
    {
        GroupId = IdentifierValidation.ValidateStringId(groupId, nameof(groupId));
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        if (minRefreshInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(minRefreshInterval), "MinRefreshInterval must be strictly positive.");
        }

        if (baseRefreshInterval < minRefreshInterval)
        {
            throw new ArgumentOutOfRangeException(nameof(baseRefreshInterval), "BaseRefreshInterval must be >= MinRefreshInterval.");
        }

        if (maxRefreshInterval < baseRefreshInterval || maxRefreshInterval == TimeSpan.MaxValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxRefreshInterval),
                "MaxRefreshInterval must be finite and >= BaseRefreshInterval (hard SLA ceiling).");
        }

        if (double.IsNaN(unchangedBackoffMultiplier) || double.IsInfinity(unchangedBackoffMultiplier) || unchangedBackoffMultiplier < 1.0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(unchangedBackoffMultiplier),
                "UnchangedBackoffMultiplier must be finite and >= 1.0.");
        }

        if (double.IsNaN(changedResetFactor) || double.IsInfinity(changedResetFactor) || changedResetFactor <= 0.0 || changedResetFactor > 1.0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(changedResetFactor),
                "ChangedResetFactor must be in (0.0, 1.0].");
        }

        if (fullRescanInterval.HasValue && (fullRescanInterval.Value <= TimeSpan.Zero || fullRescanInterval.Value == TimeSpan.MaxValue))
        {
            throw new ArgumentOutOfRangeException(
                nameof(fullRescanInterval),
                "FullRescanInterval, when specified, must be strictly positive and finite.");
        }

        TenantId = tenantId;
        MinRefreshInterval = minRefreshInterval;
        BaseRefreshInterval = baseRefreshInterval;
        MaxRefreshInterval = maxRefreshInterval;
        UnchangedBackoffMultiplier = unchangedBackoffMultiplier;
        ChangedResetFactor = changedResetFactor;
        FullRescanInterval = fullRescanInterval;
    }

    /// <summary>Gets the business refresh group identifier (e.g., <c>"prices"</c>, <c>"inventory"</c>).</summary>
    public string GroupId { get; }

    /// <summary>Gets the owning tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the authorized source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the minimum refresh interval floor for rapidly changing entities.</summary>
    public TimeSpan MinRefreshInterval { get; }

    /// <summary>Gets the default initial refresh interval.</summary>
    public TimeSpan BaseRefreshInterval { get; }

    /// <summary>Gets the hard SLA upper bound; unchanged entities never back off beyond this interval.</summary>
    public TimeSpan MaxRefreshInterval { get; }

    /// <summary>Gets the backoff multiplier applied on consecutive unchanged checks (&gt;= 1.0).</summary>
    public double UnchangedBackoffMultiplier { get; }

    /// <summary>Gets the reset multiplier applied when a real business change is detected in (0.0, 1.0].</summary>
    public double ChangedResetFactor { get; }

    /// <summary>Gets an optional periodic full-rescan interval ensuring eventual reconciliation.</summary>
    public TimeSpan? FullRescanInterval { get; }
}

/// <summary>
/// Durable Layer 1 adaptive schedule state for a single entity within a refresh group (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record RefreshScheduleRecord
{
    /// <summary>Initializes a validated <see cref="RefreshScheduleRecord"/>.</summary>
    public RefreshScheduleRecord(
        TenantId tenantId,
        string groupId,
        string entityKey,
        DateTimeOffset lastCheckedAtUtc,
        DateTimeOffset? lastChangedAtUtc,
        int consecutiveUnchanged,
        double observedChangeRate,
        TimeSpan currentInterval,
        DateTimeOffset nextCheckAtUtc,
        string? lastCursor,
        long version,
        DateTimeOffset? lastFullRescanAtUtc = null)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        GroupId = IdentifierValidation.ValidateStringId(groupId, nameof(groupId));
        EntityKey = IdentifierValidation.ValidateStringId(entityKey, nameof(entityKey), maxLength: 1024);
        ArgumentOutOfRangeException.ThrowIfNegative(consecutiveUnchanged);
        if (double.IsNaN(observedChangeRate) || observedChangeRate < 0.0 || observedChangeRate > 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(observedChangeRate), "ObservedChangeRate must be in [0.0, 1.0].");
        }

        if (currentInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(currentInterval), "CurrentInterval must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(version);

        TenantId = tenantId;
        LastCheckedAtUtc = lastCheckedAtUtc.ToUniversalTime();
        LastChangedAtUtc = lastChangedAtUtc?.ToUniversalTime();
        ConsecutiveUnchanged = consecutiveUnchanged;
        ObservedChangeRate = observedChangeRate;
        CurrentInterval = currentInterval;
        NextCheckAtUtc = nextCheckAtUtc.ToUniversalTime();
        LastCursor = string.IsNullOrWhiteSpace(lastCursor) ? null : lastCursor.Trim();
        Version = version;
        LastFullRescanAtUtc = lastFullRescanAtUtc?.ToUniversalTime();
    }

    /// <summary>Gets the owning tenant identifier.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the refresh group identifier.</summary>
    public string GroupId { get; }

    /// <summary>Gets the unique entity key within the group.</summary>
    public string EntityKey { get; }

    /// <summary>Gets the UTC timestamp of the most recent check.</summary>
    public DateTimeOffset LastCheckedAtUtc { get; }

    /// <summary>Gets the UTC timestamp of the most recent real business change, if any.</summary>
    public DateTimeOffset? LastChangedAtUtc { get; }

    /// <summary>Gets the count of consecutive unchanged checks since the last change.</summary>
    public int ConsecutiveUnchanged { get; }

    /// <summary>Gets the exponentially smoothed observed change rate in [0.0, 1.0].</summary>
    public double ObservedChangeRate { get; }

    /// <summary>Gets the active adaptive refresh interval (clamped within policy bounds).</summary>
    public TimeSpan CurrentInterval { get; }

    /// <summary>Gets the next due UTC check timestamp indexed for durable due queries.</summary>
    public DateTimeOffset NextCheckAtUtc { get; }

    /// <summary>Gets the last committed pagination or API delta cursor, if any.</summary>
    public string? LastCursor { get; }

    /// <summary>Gets the monotonic schedule record version (&gt;= 1).</summary>
    public long Version { get; }

    /// <summary>Gets the UTC timestamp of the last full rescan, if any.</summary>
    public DateTimeOffset? LastFullRescanAtUtc { get; }
}

/// <summary>
/// Strictly scoped composite key for Layer 2 HTTP conditional validators ensuring validators are NEVER shared
/// across tenants, sources, authorization scopes, or HTTP <c>Vary</c> representations (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record RequestValidatorKey
{
    /// <summary>Initializes a validated <see cref="RequestValidatorKey"/>.</summary>
    public RequestValidatorKey(
        TenantId tenantId,
        string sourceId,
        string authScope,
        string varyKey,
        string canonicalUrl)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        ArgumentNullException.ThrowIfNull(authScope);
        ArgumentNullException.ThrowIfNull(varyKey);
        CanonicalUrl = IdentifierValidation.ValidateStringId(canonicalUrl, nameof(canonicalUrl), maxLength: 4096);

        TenantId = tenantId;
        AuthScope = authScope.Trim();
        VaryKey = varyKey.Trim();
    }

    /// <summary>Gets the owning tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the authorized source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the authorization scope (e.g., anonymous vs account/session scope).</summary>
    public string AuthScope { get; }

    /// <summary>Gets the HTTP representation <c>Vary</c> discriminator (e.g., language/encoding/currency).</summary>
    public string VaryKey { get; }

    /// <summary>Gets the canonical normalized request URL.</summary>
    public string CanonicalUrl { get; }
}

/// <summary>
/// Durable Layer 2 conditional request validator and cached representation metadata (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record RequestValidatorRecord
{
    /// <summary>Initializes a validated <see cref="RequestValidatorRecord"/>.</summary>
    public RequestValidatorRecord(
        RequestValidatorKey key,
        string? eTag,
        DateTimeOffset? lastModified,
        string? apiVersionOrCursor,
        string parserVersion,
        int schemaVersion,
        string? cachedContentSha256,
        string? cachedPayloadRef,
        DateTimeOffset updatedAtUtc)
    {
        ArgumentNullException.ThrowIfNull(key);
        ParserVersion = IdentifierValidation.ValidateStringId(parserVersion, nameof(parserVersion), maxLength: 128);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(schemaVersion);

        Key = key;
        ETag = string.IsNullOrWhiteSpace(eTag) ? null : eTag.Trim();
        LastModified = lastModified?.ToUniversalTime();
        ApiVersionOrCursor = string.IsNullOrWhiteSpace(apiVersionOrCursor) ? null : apiVersionOrCursor.Trim();
        SchemaVersion = schemaVersion;
        CachedContentSha256 = string.IsNullOrWhiteSpace(cachedContentSha256) ? null : cachedContentSha256.Trim().ToLowerInvariant();
        CachedPayloadRef = string.IsNullOrWhiteSpace(cachedPayloadRef) ? null : cachedPayloadRef.Trim();
        UpdatedAtUtc = updatedAtUtc.ToUniversalTime();
    }

    /// <summary>Gets the strictly scoped validator key.</summary>
    public RequestValidatorKey Key { get; }

    /// <summary>Gets the last observed HTTP <c>ETag</c> header value, if any.</summary>
    public string? ETag { get; }

    /// <summary>Gets the last observed HTTP <c>Last-Modified</c> UTC timestamp, if any.</summary>
    public DateTimeOffset? LastModified { get; }

    /// <summary>Gets the last committed API version or incremental cursor token, if any.</summary>
    public string? ApiVersionOrCursor { get; }

    /// <summary>Gets the parser version active when the cached representation was processed.</summary>
    public string ParserVersion { get; }

    /// <summary>Gets the business schema version active when the cached representation was processed.</summary>
    public int SchemaVersion { get; }

    /// <summary>Gets the lowercase hex SHA-256 digest of the raw response bytes, if any.</summary>
    public string? CachedContentSha256 { get; }

    /// <summary>Gets the verified durable/object cache reference required before honoring HTTP 304 responses.</summary>
    public string? CachedPayloadRef { get; }

    /// <summary>Gets the UTC timestamp when this validator record was last updated.</summary>
    public DateTimeOffset UpdatedAtUtc { get; }
}

/// <summary>
/// Layer 3 raw-stream content hash evaluation summary produced during single-pass hashing (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record ContentEvaluationResult(
    string RawSha256Hex,
    long BytesRead,
    bool RawBytesUnchanged,
    bool ParserOrSchemaUpgraded,
    bool CanSkipStorageWrite,
    bool CanSkipReparse);

/// <summary>
/// Outcome classification of a Layer 4 conditional business entity upsert (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public enum BusinessUpsertStatus
{
    /// <summary>Entity did not previously exist; version 1 and initial history were created.</summary>
    Inserted = 0,

    /// <summary>Entity business hash changed; version incremented and a new history version was appended.</summary>
    Updated = 1,

    /// <summary>Entity business hash matched; only <c>last_checked_at</c> was refreshed with 0 history rows and 0 changed events.</summary>
    UnchangedSkipped = 2,
}

/// <summary>
/// Layer 4 business conditional upsert command supplying the plugin-canonicalized business hash and JSON payload
/// (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record BusinessEntityUpsertRequest
{
    /// <summary>Initializes a validated <see cref="BusinessEntityUpsertRequest"/>.</summary>
    public BusinessEntityUpsertRequest(
        TenantId tenantId,
        string entityType,
        string entityKey,
        string businessHashSha256,
        string parserVersion,
        int schemaVersion,
        string canonicalPayloadJson,
        string sourceId,
        RunId? runId,
        GlobalTaskId? taskId,
        DateTimeOffset checkedAtUtc)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        EntityType = IdentifierValidation.ValidateStringId(entityType, nameof(entityType), maxLength: 128);
        EntityKey = IdentifierValidation.ValidateStringId(entityKey, nameof(entityKey), maxLength: 1024);
        BusinessHashSha256 = IdentifierValidation.ValidateStringId(businessHashSha256, nameof(businessHashSha256), maxLength: 128).ToLowerInvariant();
        ParserVersion = IdentifierValidation.ValidateStringId(parserVersion, nameof(parserVersion), maxLength: 128);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(schemaVersion);
        ArgumentNullException.ThrowIfNull(canonicalPayloadJson);
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));

        TenantId = tenantId;
        SchemaVersion = schemaVersion;
        CanonicalPayloadJson = canonicalPayloadJson;
        RunId = runId is { IsValid: true } r ? r : null;
        TaskId = taskId is { IsValid: true } t ? t : null;
        CheckedAtUtc = checkedAtUtc.ToUniversalTime();
    }

    /// <summary>Gets the owning tenant identifier.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the logical business entity type (e.g., <c>"product_price"</c>).</summary>
    public string EntityType { get; }

    /// <summary>Gets the unique business entity key within <see cref="TenantId"/> and <see cref="EntityType"/>.</summary>
    public string EntityKey { get; }

    /// <summary>Gets the plugin-computed canonical business SHA-256 hex digest.</summary>
    public string BusinessHashSha256 { get; }

    /// <summary>Gets the parser version that extracted this payload.</summary>
    public string ParserVersion { get; }

    /// <summary>Gets the business schema version.</summary>
    public int SchemaVersion { get; }

    /// <summary>Gets the canonical JSON business payload.</summary>
    public string CanonicalPayloadJson { get; }

    /// <summary>Gets the authorized data source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the optional Run identifier that performed this check.</summary>
    public RunId? RunId { get; }

    /// <summary>Gets the optional Task identifier that performed this check.</summary>
    public GlobalTaskId? TaskId { get; }

    /// <summary>Gets the UTC timestamp of this check.</summary>
    public DateTimeOffset CheckedAtUtc { get; }
}

/// <summary>
/// Current authoritative state of a Layer 4 versioned business entity (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record BusinessEntityRecord(
    TenantId TenantId,
    string EntityType,
    string EntityKey,
    string BusinessHashSha256,
    long Version,
    string ParserVersion,
    int SchemaVersion,
    string CanonicalPayloadJson,
    string SourceId,
    DateTimeOffset LastCheckedAtUtc,
    DateTimeOffset LastChangedAtUtc,
    RunId? LastRunId,
    GlobalTaskId? LastTaskId);

/// <summary>
/// Immutable historical snapshot row created ONLY when a Layer 4 business entity is inserted or genuinely changed (P16).
/// </summary>
public sealed record BusinessEntityHistoryRecord(
    TenantId TenantId,
    string EntityType,
    string EntityKey,
    long Version,
    string BusinessHashSha256,
    string ParserVersion,
    int SchemaVersion,
    string CanonicalPayloadJson,
    string SourceId,
    RunId? RunId,
    GlobalTaskId? TaskId,
    DateTimeOffset ChangedAtUtc);

/// <summary>
/// Result returned by <see cref="IIncrementalStateStore.ConditionalUpsertBusinessEntityAsync"/>.
/// </summary>
public sealed record BusinessUpsertOutcome(
    BusinessUpsertStatus Status,
    BusinessEntityRecord Entity,
    long? HistoryVersionCreated,
    bool ChangedEventEmitted,
    EventId? EmittedEventId = null);
