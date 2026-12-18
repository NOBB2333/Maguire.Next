using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;

namespace Crawler.Runtime.Incremental;

/// <summary>
/// Conditional HTTP validator headers produced by Layer 2 before issuing a network request (TECHNICAL-SPEC.md §11.1).
/// </summary>
public sealed record ConditionalRequestHeaders(
    string? IfNoneMatch,
    DateTimeOffset? IfModifiedSince,
    bool HasUsableValidator,
    bool ParserOrSchemaUpgraded);

/// <summary>
/// Canonicalized business entity payload produced by a business plugin during single-pass response parsing (Layer 4).
/// </summary>
public sealed record ParsedBusinessPayload(
    string BusinessHashSha256,
    string CanonicalPayloadJson);

/// <summary>
/// Input describing an HTTP response (304 or 200) processed through all four incremental layers (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public sealed record IncrementalResponseInput
{
    /// <summary>Initializes a validated <see cref="IncrementalResponseInput"/>.</summary>
    public IncrementalResponseInput(
        RefreshGroupPolicy policy,
        RequestValidatorKey validatorKey,
        string entityType,
        string entityKey,
        string parserVersion,
        int schemaVersion,
        int httpStatusCode,
        Stream? responseBodyStream = null,
        string? responseETag = null,
        DateTimeOffset? responseLastModified = null,
        string? apiVersionOrCursor = null,
        string? cachedPayloadRef = null,
        Func<Stream, CancellationToken, ValueTask<ParsedBusinessPayload>>? parseBusinessPayloadAsync = null,
        Func<ParsedBusinessPayload, OutboxMessage>? buildChangedEvent = null,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        DateTimeOffset? checkedAtUtc = null,
        bool wasFullRescan = false)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(validatorKey);
        if (policy.TenantId != validatorKey.TenantId)
        {
            throw new ArgumentException(
                $"RefreshGroupPolicy.TenantId ('{policy.TenantId.Value}') must match RequestValidatorKey.TenantId ('{validatorKey.TenantId.Value}').",
                nameof(validatorKey));
        }

        if (!string.Equals(policy.SourceId, validatorKey.SourceId, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"RefreshGroupPolicy.SourceId ('{policy.SourceId}') must match RequestValidatorKey.SourceId ('{validatorKey.SourceId}').",
                nameof(validatorKey));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(entityType);
        ArgumentException.ThrowIfNullOrWhiteSpace(entityKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(parserVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(schemaVersion);

        if (httpStatusCode != 304 && httpStatusCode != 200)
        {
            throw new ArgumentOutOfRangeException(
                nameof(httpStatusCode),
                "FourLayerIncrementalEngine handles HTTP 200 and HTTP 304 responses.");
        }

        if (httpStatusCode == 200)
        {
            ArgumentNullException.ThrowIfNull(responseBodyStream);
            ArgumentNullException.ThrowIfNull(parseBusinessPayloadAsync);
        }

        Policy = policy;
        ValidatorKey = validatorKey;
        EntityType = entityType.Trim();
        EntityKey = entityKey.Trim();
        ParserVersion = parserVersion.Trim();
        SchemaVersion = schemaVersion;
        HttpStatusCode = httpStatusCode;
        ResponseBodyStream = responseBodyStream;
        ResponseETag = string.IsNullOrWhiteSpace(responseETag) ? null : responseETag.Trim();
        ResponseLastModified = responseLastModified?.ToUniversalTime();
        ApiVersionOrCursor = string.IsNullOrWhiteSpace(apiVersionOrCursor) ? null : apiVersionOrCursor.Trim();
        CachedPayloadRef = string.IsNullOrWhiteSpace(cachedPayloadRef) ? null : cachedPayloadRef.Trim();
        ParseBusinessPayloadAsync = parseBusinessPayloadAsync;
        BuildChangedEvent = buildChangedEvent;
        RunId = runId;
        TaskId = taskId;
        CheckedAtUtc = checkedAtUtc?.ToUniversalTime();
        WasFullRescan = wasFullRescan;
    }

    /// <summary>Gets the Layer 1 refresh group policy.</summary>
    public RefreshGroupPolicy Policy { get; }

    /// <summary>Gets the strictly scoped Layer 2 request validator key.</summary>
    public RequestValidatorKey ValidatorKey { get; }

    /// <summary>Gets the Layer 4 business entity type.</summary>
    public string EntityType { get; }

    /// <summary>Gets the Layer 4 business entity key.</summary>
    public string EntityKey { get; }

    /// <summary>Gets the active parser version.</summary>
    public string ParserVersion { get; }

    /// <summary>Gets the active business schema version.</summary>
    public int SchemaVersion { get; }

    /// <summary>Gets the HTTP status code (<c>304</c> or <c>200</c>).</summary>
    public int HttpStatusCode { get; }

    /// <summary>Gets the forward-only response stream (required on HTTP 200, null on HTTP 304).</summary>
    public Stream? ResponseBodyStream { get; }

    /// <summary>Gets the HTTP <c>ETag</c> returned by the origin, if any.</summary>
    public string? ResponseETag { get; }

    /// <summary>Gets the HTTP <c>Last-Modified</c> returned by the origin, if any.</summary>
    public DateTimeOffset? ResponseLastModified { get; }

    /// <summary>Gets the optional API version or delta cursor token.</summary>
    public string? ApiVersionOrCursor { get; }

    /// <summary>Gets the durable/cached payload reference associated with this representation.</summary>
    public string? CachedPayloadRef { get; }

    /// <summary>Gets the plugin parser callback reading from <see cref="SinglePassHashingStream"/> on HTTP 200.</summary>
    public Func<Stream, CancellationToken, ValueTask<ParsedBusinessPayload>>? ParseBusinessPayloadAsync { get; }

    /// <summary>Gets an optional callback constructing a compact changed <see cref="OutboxMessage"/> (persisted ONLY on real change).</summary>
    public Func<ParsedBusinessPayload, OutboxMessage>? BuildChangedEvent { get; }

    /// <summary>Gets the optional Run identifier.</summary>
    public RunId? RunId { get; }

    /// <summary>Gets the optional Task identifier.</summary>
    public GlobalTaskId? TaskId { get; }

    /// <summary>Gets the explicit UTC check timestamp (defaults to the engine's <see cref="TimeProvider"/>).</summary>
    public DateTimeOffset? CheckedAtUtc { get; }

    /// <summary>Gets a value indicating whether this execution satisfies a periodic full rescan.</summary>
    public bool WasFullRescan { get; }
}

/// <summary>
/// Full result emitted by <see cref="FourLayerIncrementalEngine.ProcessResponseAsync"/> detailing exact work saved across all 4 layers.
/// </summary>
public sealed record IncrementalProcessingOutcome(
    bool RequiresFullRefetch,
    bool WasNotModified304,
    long BodyBytesDownloaded,
    ContentEvaluationResult? ContentEvaluation,
    BusinessUpsertOutcome? BusinessOutcome,
    RefreshScheduleRecord? UpdatedSchedule,
    RequestValidatorRecord? UpdatedValidator);

/// <summary>
/// Four-Layer Incremental Engine coordinating:
/// <list type="number">
///   <item>Layer 1: Adaptive refresh schedule with hard SLA cap (<see cref="AdaptiveRefreshScheduler"/>).</item>
///   <item>Layer 2: Strictly scoped HTTP conditional validators (<c>ETag</c>/<c>Last-Modified</c>/304) gated by verified cache ref and matching parser/schema versions.</item>
///   <item>Layer 3: Single-pass raw stream SHA-256 hashing (<see cref="SinglePassHashingStream"/>) avoiding double reads and duplicate raw writes.</item>
///   <item>Layer 4: Atomic conditional business upsert writing 0 history versions and 0 changed events on 0% business change (TECHNICAL-SPEC.md §11.1, P16).</item>
/// </list>
/// </summary>
public sealed class FourLayerIncrementalEngine
{
    private readonly IIncrementalStateStore _store;
    private readonly AdaptiveRefreshScheduler _scheduler;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new <see cref="FourLayerIncrementalEngine"/>.</summary>
    public FourLayerIncrementalEngine(
        IIncrementalStateStore store,
        AdaptiveRefreshScheduler? scheduler = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;
        _scheduler = scheduler ?? new AdaptiveRefreshScheduler();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Layer 2: Evaluates stored conditional validators for <paramref name="validatorKey"/> and returns
    /// <c>If-None-Match</c> / <c>If-Modified-Since</c> ONLY when a verified <see cref="RequestValidatorRecord.CachedPayloadRef"/>
    /// exists AND both <paramref name="currentParserVersion"/> and <paramref name="currentSchemaVersion"/> match.
    /// When the parser or schema has been upgraded, omits conditional headers so the origin returns a fresh body for reparsing.
    /// </summary>
    public async ValueTask<ConditionalRequestHeaders> BuildConditionalHeadersAsync(
        RequestValidatorKey validatorKey,
        string currentParserVersion,
        int currentSchemaVersion,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(validatorKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(currentParserVersion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(currentSchemaVersion);

        var existing = await _store.GetRequestValidatorAsync(validatorKey, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return new ConditionalRequestHeaders(
                IfNoneMatch: null,
                IfModifiedSince: null,
                HasUsableValidator: false,
                ParserOrSchemaUpgraded: false);
        }

        var parserOrSchemaUpgraded =
            !string.Equals(existing.ParserVersion, currentParserVersion.Trim(), StringComparison.Ordinal) ||
            existing.SchemaVersion != currentSchemaVersion;

        if (parserOrSchemaUpgraded || string.IsNullOrWhiteSpace(existing.CachedPayloadRef))
        {
            return new ConditionalRequestHeaders(
                IfNoneMatch: null,
                IfModifiedSince: null,
                HasUsableValidator: false,
                ParserOrSchemaUpgraded: parserOrSchemaUpgraded);
        }

        var hasValidator = !string.IsNullOrWhiteSpace(existing.ETag) || existing.LastModified.HasValue;
        return new ConditionalRequestHeaders(
            IfNoneMatch: existing.ETag,
            IfModifiedSince: existing.LastModified,
            HasUsableValidator: hasValidator,
            ParserOrSchemaUpgraded: false);
    }

    /// <summary>
    /// Processes an HTTP <c>304 Not Modified</c> or <c>200 OK</c> response across Layers 1–4.
    /// </summary>
    public async ValueTask<IncrementalProcessingOutcome> ProcessResponseAsync(
        IncrementalResponseInput input,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(input);

        var checkedAtUtc = input.CheckedAtUtc ?? _timeProvider.GetUtcNow();
        var existingValidator = await _store.GetRequestValidatorAsync(input.ValidatorKey, ct).ConfigureAwait(false);

        if (input.HttpStatusCode == 304)
        {
            return await ProcessNotModified304Async(input, existingValidator, checkedAtUtc, ct).ConfigureAwait(false);
        }

        return await ProcessOk200Async(input, existingValidator, checkedAtUtc, ct).ConfigureAwait(false);
    }

    private async ValueTask<IncrementalProcessingOutcome> ProcessNotModified304Async(
        IncrementalResponseInput input,
        RequestValidatorRecord? existingValidator,
        DateTimeOffset checkedAtUtc,
        CancellationToken ct)
    {
        var parserOrSchemaUpgraded =
            existingValidator is null ||
            !string.Equals(existingValidator.ParserVersion, input.ParserVersion, StringComparison.Ordinal) ||
            existingValidator.SchemaVersion != input.SchemaVersion;

        // Per TECHNICAL-SPEC.md §11.1: 304 may ONLY be honored when verified cached representation exists AND parser/schema match!
        if (existingValidator is null ||
            string.IsNullOrWhiteSpace(existingValidator.CachedPayloadRef) ||
            parserOrSchemaUpgraded)
        {
            return new IncrementalProcessingOutcome(
                RequiresFullRefetch: true,
                WasNotModified304: true,
                BodyBytesDownloaded: 0,
                ContentEvaluation: null,
                BusinessOutcome: null,
                UpdatedSchedule: null,
                UpdatedValidator: existingValidator);
        }

        // Touch ONLY last_checked_at atomically (NEVER reverting newer business_hash_sha256/version/payload under concurrency,
        // and inserting 0 history rows and 0 changed outbox events; WP07-01, P16)!
        var touchedEntity = await _store
            .TouchBusinessEntityCheckedAtAsync(
                input.Policy.TenantId,
                input.EntityType,
                input.EntityKey,
                checkedAtUtc,
                input.RunId,
                input.TaskId,
                ct)
            .ConfigureAwait(false);

        if (touchedEntity is null)
        {
            // Authoritative entity record is missing despite cached validator -> force full refetch so data is never lost.
            return new IncrementalProcessingOutcome(
                RequiresFullRefetch: true,
                WasNotModified304: true,
                BodyBytesDownloaded: 0,
                ContentEvaluation: null,
                BusinessOutcome: null,
                UpdatedSchedule: null,
                UpdatedValidator: existingValidator);
        }

        var businessOutcome = new BusinessUpsertOutcome(
            BusinessUpsertStatus.UnchangedSkipped,
            touchedEntity,
            HistoryVersionCreated: null,
            ChangedEventEmitted: false,
            EmittedEventId: null);

        var refreshedValidator = new RequestValidatorRecord(
            input.ValidatorKey,
            eTag: input.ResponseETag ?? existingValidator.ETag,
            lastModified: input.ResponseLastModified ?? existingValidator.LastModified,
            apiVersionOrCursor: input.ApiVersionOrCursor ?? existingValidator.ApiVersionOrCursor,
            parserVersion: existingValidator.ParserVersion,
            schemaVersion: existingValidator.SchemaVersion,
            cachedContentSha256: existingValidator.CachedContentSha256,
            cachedPayloadRef: existingValidator.CachedPayloadRef,
            updatedAtUtc: checkedAtUtc);

        await _store.UpsertRequestValidatorAsync(refreshedValidator, ct).ConfigureAwait(false);

        var prevSchedule = await _store
            .GetRefreshScheduleAsync(input.Policy.TenantId, input.Policy.GroupId, input.EntityKey, ct)
            .ConfigureAwait(false);

        var nextSchedule = _scheduler.ComputeNextSchedule(
            input.Policy,
            prevSchedule,
            input.EntityKey,
            changed: false,
            checkedAtUtc: checkedAtUtc,
            newCursor: input.ApiVersionOrCursor,
            wasFullRescan: input.WasFullRescan);

        var savedSchedule = await _store.UpsertRefreshScheduleAsync(nextSchedule, ct).ConfigureAwait(false);

        return new IncrementalProcessingOutcome(
            RequiresFullRefetch: false,
            WasNotModified304: true,
            BodyBytesDownloaded: 0,
            ContentEvaluation: null,
            BusinessOutcome: businessOutcome,
            UpdatedSchedule: savedSchedule,
            UpdatedValidator: refreshedValidator);
    }

    private async ValueTask<IncrementalProcessingOutcome> ProcessOk200Async(
        IncrementalResponseInput input,
        RequestValidatorRecord? existingValidator,
        DateTimeOffset checkedAtUtc,
        CancellationToken ct)
    {
        ParsedBusinessPayload parsed;
        string rawSha256Hex;
        long bytesRead;

        await using (var hashingStream = new SinglePassHashingStream(input.ResponseBodyStream!, leaveOpen: true))
        {
            parsed = await input.ParseBusinessPayloadAsync!(hashingStream, ct).ConfigureAwait(false);
            ArgumentNullException.ThrowIfNull(parsed);
            await hashingStream.DrainRemainingAsync(ct).ConfigureAwait(false);
            rawSha256Hex = hashingStream.CompleteAndGetHashHex();
            bytesRead = hashingStream.BytesRead;
        }

        var parserOrSchemaUpgraded =
            existingValidator is not null &&
            (!string.Equals(existingValidator.ParserVersion, input.ParserVersion, StringComparison.Ordinal) ||
             existingValidator.SchemaVersion != input.SchemaVersion);

        var rawBytesUnchanged =
            existingValidator is not null &&
            !string.IsNullOrWhiteSpace(existingValidator.CachedContentSha256) &&
            string.Equals(existingValidator.CachedContentSha256, rawSha256Hex, StringComparison.Ordinal);

        var canSkipStorageWrite = rawBytesUnchanged && !string.IsNullOrWhiteSpace(existingValidator?.CachedPayloadRef);
        var canSkipReparse = rawBytesUnchanged && !parserOrSchemaUpgraded;

        var contentEval = new ContentEvaluationResult(
            RawSha256Hex: rawSha256Hex,
            BytesRead: bytesRead,
            RawBytesUnchanged: rawBytesUnchanged,
            ParserOrSchemaUpgraded: parserOrSchemaUpgraded,
            CanSkipStorageWrite: canSkipStorageWrite,
            CanSkipReparse: canSkipReparse);

        var upsertRequest = new BusinessEntityUpsertRequest(
            input.Policy.TenantId,
            input.EntityType,
            input.EntityKey,
            parsed.BusinessHashSha256,
            input.ParserVersion,
            input.SchemaVersion,
            parsed.CanonicalPayloadJson,
            input.Policy.SourceId,
            input.RunId,
            input.TaskId,
            checkedAtUtc);

        var eventTemplate = input.BuildChangedEvent?.Invoke(parsed);
        var businessOutcome = await _store
            .ConditionalUpsertBusinessEntityAsync(upsertRequest, eventTemplate, ct)
            .ConfigureAwait(false);

        // Honest CachedPayloadRef (WP07-06): reuse existing ref ONLY when raw bytes are unchanged and ref exists;
        // NEVER carry forward a stale payload ref when bytes changed and NEVER fabricate a fake ref when unstored!
        var effectivePayloadRef = canSkipStorageWrite
            ? existingValidator!.CachedPayloadRef
            : input.CachedPayloadRef;

        var updatedValidator = new RequestValidatorRecord(
            input.ValidatorKey,
            eTag: input.ResponseETag,
            lastModified: input.ResponseLastModified,
            apiVersionOrCursor: input.ApiVersionOrCursor,
            parserVersion: input.ParserVersion,
            schemaVersion: input.SchemaVersion,
            cachedContentSha256: rawSha256Hex,
            cachedPayloadRef: effectivePayloadRef,
            updatedAtUtc: checkedAtUtc);

        await _store.UpsertRequestValidatorAsync(updatedValidator, ct).ConfigureAwait(false);

        var prevSchedule = await _store
            .GetRefreshScheduleAsync(input.Policy.TenantId, input.Policy.GroupId, input.EntityKey, ct)
            .ConfigureAwait(false);

        var changed = businessOutcome.Status != BusinessUpsertStatus.UnchangedSkipped;
        var nextSchedule = _scheduler.ComputeNextSchedule(
            input.Policy,
            prevSchedule,
            input.EntityKey,
            changed: changed,
            checkedAtUtc: checkedAtUtc,
            newCursor: input.ApiVersionOrCursor,
            wasFullRescan: input.WasFullRescan);

        var savedSchedule = await _store.UpsertRefreshScheduleAsync(nextSchedule, ct).ConfigureAwait(false);

        return new IncrementalProcessingOutcome(
            RequiresFullRefetch: false,
            WasNotModified304: false,
            BodyBytesDownloaded: bytesRead,
            ContentEvaluation: contentEval,
            BusinessOutcome: businessOutcome,
            UpdatedSchedule: savedSchedule,
            UpdatedValidator: updatedValidator);
    }
}
