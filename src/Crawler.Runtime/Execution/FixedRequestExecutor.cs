using System.Globalization;
using System.Net.Sockets;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Runtime.Observability;

namespace Crawler.Runtime.Execution;

/// <summary>
/// Configuration options for <see cref="FixedRequestExecutor"/> (Design 02 §3).
/// </summary>
public sealed class FixedRequestExecutorOptions
{
    /// <summary>Gets the default transport identifier used when a request omits <c>TransportId</c> (default <c>"http"</c>).</summary>
    public string DefaultTransportId { get; init; } = "http";

    /// <summary>Gets the default maximum buffered response size in bytes passed to <see cref="TransportContext"/> (default 1 MiB).</summary>
    public long DefaultMaxBufferedBytes { get; init; } = 1 * 1024 * 1024;

    /// <summary>Gets the maximum number of per-hop metered HTTP redirects followed automatically for unsigned requests (default 5; 0 disables auto-redirect).</summary>
    public int MaxRedirects { get; init; } = 5;

    /// <summary>
    /// Gets a value indicating whether signed requests (<c>PreparedRequest.IsSigned == true</c>) may auto-follow 3xx redirects.
    /// Defaults to <see langword="false"/> per Design 02 §3 so business logic can re-sign explicitly.
    /// </summary>
    public bool AllowSignedRequestRedirects { get; init; }

    /// <summary>Gets optional base URIs keyed by logical <c>SourceId</c> for resolving relative request URIs.</summary>
    public IReadOnlyDictionary<string, Uri>? SourceBaseUris { get; init; }

    /// <summary>Gets the time provider used for monotonic timings, retry backoff delays, and <c>Retry-After</c> date calculation.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Gets an optional deterministic jitter source returning values in <c>[0.0, 1.0)</c> for retry backoff tests.</summary>
    public Func<double>? RandomJitterProvider { get; init; }

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(DefaultTransportId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DefaultMaxBufferedBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxRedirects);
        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}

/// <summary>
/// Fixed, non-interceptable 7-step HTTP request executor enforcing Design 02 §3 and Design 04 §2–§3:
/// <list type="number">
/// <item>Validates cancellation, deadline, and per-attempt nested-HTTP concurrency permit reentrancy.</item>
/// <item>Acquires <see cref="ResourceKind.RequestConcurrency"/> and <see cref="ResourceKind.RequestRate"/> permits BEFORE building/signing (and independently per physical redirect hop).</item>
/// <item>Invokes the post-admission request builder, verifying origin integrity and signed-header immutability.</item>
/// <item>Attaches isolated <c>(TenantId, SourceId, SessionId)</c> cookies when not signed or overridden.</item>
/// <item>Dispatches via <see cref="ITransport"/>, merges <c>Set-Cookie</c> updates, meters redirect hops 1:1, and binds permit/observer release to <see cref="CrawlResponse"/> disposal.</item>
/// <item>Retries strictly when safe-idempotent, retryable, and replayable, respecting server <c>Retry-After</c> without shortening, releasing concurrency permits BEFORE backoff, and rebuilding fresh signatures post-admission.</item>
/// <item>Releases concurrency permits and completes each physical Request observer boundary strictly once on all paths.</item>
/// </list>
/// </summary>
public sealed class FixedRequestExecutor : IRequestExecutor
{
    private const long MaxRetryAfterSeconds = 86_400L;

    private static readonly HashSet<string> SensitiveRedirectHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Authorization",
        "Cookie",
        "Proxy-Authorization",
        "Host",
    };

    private readonly Dictionary<string, ITransport> _transports;
    private readonly IResourceGovernor _resourceGovernor;
    private readonly ISessionStore _sessionStore;
    private readonly ExecutionObserverDispatcher _observer;
    private readonly FixedRequestExecutorOptions _options;
    private long _requestSequence;

    /// <summary>
    /// Initializes a <see cref="FixedRequestExecutor"/> with pre-wired transports, governor, session store, and passive observer.
    /// </summary>
    public FixedRequestExecutor(
        IEnumerable<ITransport> transports,
        IResourceGovernor resourceGovernor,
        ISessionStore sessionStore,
        ExecutionObserverDispatcher observer,
        FixedRequestExecutorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(transports);
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        ArgumentNullException.ThrowIfNull(sessionStore);
        ArgumentNullException.ThrowIfNull(observer);

        _options = options ?? new FixedRequestExecutorOptions();
        _options.Validate();

        _transports = new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase);
        foreach (var transport in transports)
        {
            ArgumentNullException.ThrowIfNull(transport);
            if (!_transports.TryAdd(transport.TransportId, transport))
            {
                throw new InvalidOperationException($"Duplicate ITransport registered for TransportId '{transport.TransportId}'.");
            }
        }

        if (_transports.Count == 0)
        {
            throw new ArgumentException("At least one ITransport must be registered with FixedRequestExecutor.", nameof(transports));
        }

        _resourceGovernor = resourceGovernor;
        _sessionStore = sessionStore;
        _observer = observer;
    }

    /// <inheritdoc />
    public ValueTask<CrawlResponse> ExecuteAsync(
        RequestSpec spec,
        RequestExecutionContext context,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(spec);
        ArgumentNullException.ThrowIfNull(context);

        var tracker = HttpPermitGuard.EnsureAmbientTracker();
        var target = spec.ToTarget();
        var resolvedTargetUri = ResolveTargetUri(target.SourceId, target.Uri);

        return ExecuteCoreAsync(
            target,
            resolvedTargetUri,
            () => BuildPreparedFromSpec(spec, resolvedTargetUri),
            context,
            spec.RetryPolicy,
            spec.Idempotency,
            spec.OverallDeadline,
            tracker,
            ct);
    }

    /// <inheritdoc />
    public ValueTask<CrawlResponse> ExecuteAsync(
        RequestTarget target,
        Func<PreparedRequest> buildPreparedRequest,
        RequestExecutionContext context,
        RetryPolicy? retryPolicy = null,
        IdempotencyClass? idempotencyOverride = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(buildPreparedRequest);
        ArgumentNullException.ThrowIfNull(context);

        var tracker = HttpPermitGuard.EnsureAmbientTracker();
        var resolvedTargetUri = ResolveTargetUri(target.SourceId, target.Uri);

        return ExecuteCoreAsync(
            target,
            resolvedTargetUri,
            buildPreparedRequest,
            context,
            retryPolicy,
            idempotencyOverride,
            knownOverallDeadline: null,
            tracker,
            ct);
    }

    private async ValueTask<CrawlResponse> ExecuteCoreAsync(
        RequestTarget target,
        Uri resolvedTargetUri,
        Func<PreparedRequest> buildPreparedRequest,
        RequestExecutionContext context,
        RetryPolicy? retryPolicyOverride,
        IdempotencyClass? idempotencyOverride,
        TimeSpan? knownOverallDeadline,
        HttpPermitGuard.PermitDepthTracker tracker,
        CancellationToken ct)
    {
        var attemptIdentity = new HttpPermitGuard.AttemptIdentity(context.RunId, context.TaskId, context.Attempt);

        // Step 1: Validate cancellation and per-attempt nested-HTTP concurrency permit reentrancy guard.
        ct.ThrowIfCancellationRequested();
        tracker.ThrowIfNestedHttpCall(attemptIdentity);

        var transportId = string.IsNullOrWhiteSpace(target.TransportId)
            ? _options.DefaultTransportId
            : target.TransportId;
        if (!_transports.TryGetValue(transportId, out var transport))
        {
            throw new InvalidOperationException($"No ITransport registered for TransportId '{transportId}'.");
        }

        var overallStartTs = _options.TimeProvider.GetTimestamp();
        var effectiveOverallDeadline = knownOverallDeadline;
        var sourceClass = ResolveSourceClass(transport.TransportId);

        var attemptIndex = 1;
        var redirectCount = 0;
        RedirectHopState? activeRedirect = null;
        PreparedRequest? streamOwnerPrepared = null;
        long? initialBodyStreamPosition = null;

        try
        {
            while (true)
            {
            ct.ThrowIfCancellationRequested();
            tracker.ThrowIfNestedHttpCall(attemptIdentity);

            var hopUriForScope = activeRedirect?.Uri ?? resolvedTargetUri;
            var scopeVector = new ResourceScopeVector(
                tenantId: context.TenantId,
                solutionId: context.SolutionId,
                spiderId: context.SpiderId,
                runId: context.RunId,
                sourceId: target.SourceId,
                domain: hopUriForScope.IdnHost,
                ipAddress: null,
                workerId: _observer.WorkerId,
                taskClass: context.TaskClass);

            var requestId = string.Create(
                CultureInfo.InvariantCulture,
                $"{context.TaskId.Value}-{context.Attempt.Value}-{Interlocked.Increment(ref _requestSequence)}");

            var requestScope = _observer.StartRequest(context, requestId, stage: "request", sourceClass: sourceClass);
            var requestScopeCompleted = false;

            IResourcePermit? concurrencyPermit = null;
            IResourcePermit? ratePermit = null;
            var enteredTracker = false;
            PreparedRequest? rawPrepared = null;
            PreparedRequest? effectivePrepared = null;
            CrawlResponse? transportResponse = null;
            var waitReason = WaitReason.None;
            var admissionWait = TimeSpan.Zero;
            var effectivePolicyRevision = context.PolicyRevision;
            var transferToReturnedResponse = false;

            TimeSpan? pendingRetryDelay = null;
            RedirectHopState? nextRedirectHop = null;

            try
            {
                var remainingDeadline = ComputeRemainingDeadline(overallStartTs, effectiveOverallDeadline);
                if (remainingDeadline <= TimeSpan.Zero)
                {
                    throw new TimeoutException(
                        $"Overall request deadline expired before attempt {attemptIndex} for '{SensitiveDataRedactor.RedactUri(hopUriForScope)}'.");
                }

                // Step 2: Acquire concurrency & rate permits BEFORE invoking post-admission builder/signing
                // (and independently for each physical redirect hop per Design 02 §3 / WP04B-07).
                var concurrencyReq = new ResourceReservationRequest(
                    scopeVector,
                    ResourceKind.RequestConcurrency,
                    quantity: 1,
                    priority: PriorityClass.Normal,
                    timeout: remainingDeadline,
                    correlationId: requestId);
                var rateReq = new ResourceReservationRequest(
                    scopeVector,
                    ResourceKind.RequestRate,
                    quantity: 1,
                    priority: PriorityClass.Normal,
                    timeout: remainingDeadline,
                    correlationId: requestId);

                var admissionStartTs = _options.TimeProvider.GetTimestamp();
                var permits = await _resourceGovernor.AcquireAllAsync([concurrencyReq, rateReq], ct).ConfigureAwait(false);
                admissionWait = _options.TimeProvider.GetElapsedTime(admissionStartTs);

                ExtractPermits(
                    permits,
                    out concurrencyPermit,
                    out ratePermit,
                    out waitReason,
                    out var permitRevision);

                if (permitRevision.Value > effectivePolicyRevision.Value)
                {
                    effectivePolicyRevision = permitRevision;
                }

                // Track active HTTP concurrency permit for this attempt immediately.
                tracker.Enter(attemptIdentity);
                enteredTracker = true;

                // Rate tokens are consumed on admission/send and are NEVER refunded on HTTP failure (Design 02 §3).
                if (ratePermit is not null)
                {
                    await ratePermit.DisposeAsync().ConfigureAwait(false);
                    ratePermit = null;
                }

                // Step 3: Build/validate PreparedRequest post-admission (or build stripped next redirect hop).
                Uri preparedUri;
                if (activeRedirect is null)
                {
                    rawPrepared = buildPreparedRequest()
                        ?? throw new InvalidOperationException("Post-admission request builder returned null PreparedRequest.");

                    effectiveOverallDeadline ??= rawPrepared.OverallDeadline;
                    preparedUri = ResolveAndValidatePreparedUri(rawPrepared, target, resolvedTargetUri);
                    initialBodyStreamPosition = rawPrepared.BodyStream is { CanSeek: true } seekable
                        ? seekable.Position
                        : null;
                }
                else
                {
                    if (activeRedirect.BodyStream is { CanSeek: true } redirectStream &&
                        initialBodyStreamPosition.HasValue)
                    {
                        redirectStream.Position = initialBodyStreamPosition.Value;
                    }

                    rawPrepared = activeRedirect.CreatePreparedRequest();
                    preparedUri = activeRedirect.Uri;
                }

                // Step 4: Attach isolated (TenantId, SourceId, SessionId) Cookie header ONLY on same-origin hops
                // and ONLY when not signed and not already supplied by caller (WP04B-R1: never leak or poison cookies across origins!).
                var isCrossOriginHop = activeRedirect is not null && !IsSameOrigin(resolvedTargetUri, preparedUri);
                var effectiveSessionId = isCrossOriginHop
                    ? null
                    : activeRedirect is not null
                        ? activeRedirect.SessionId
                        : rawPrepared.SessionId ?? target.SessionId ?? context.SessionId;
                effectivePrepared = await BuildEffectivePreparedRequestAsync(
                    rawPrepared,
                    preparedUri,
                    context.TenantId,
                    target.SourceId,
                    effectiveSessionId,
                    ct).ConfigureAwait(false);

                // Invariant check: verify zero signed headers were added, removed, or mutated by framework plumbing.
                VerifySignedHeadersUnmodified(rawPrepared.Headers, effectivePrepared.Headers, rawPrepared.SignedHeaderNames);

                // Step 5: Dispatch single physical hop via ITransport (DisableAutoRedirects: true so every hop is metered 1:1).
                var maxBufferedBytes = context.MaxBufferedBytes > 0
                    ? context.MaxBufferedBytes
                    : _options.DefaultMaxBufferedBytes;

                var transportContext = new TransportContext(
                    context.RunId,
                    context.TaskId,
                    context.Attempt,
                    context.TenantId,
                    target.SourceId,
                    effectiveSessionId,
                    maxBufferedBytes,
                    requestScope.TraceId ?? context.TraceId,
                    DisableAutoRedirects: true);

                transportResponse = await transport.SendAsync(effectivePrepared, transportContext, ct).ConfigureAwait(false);

                // Persist any Set-Cookie mutations strictly inside isolated (TenantId, SourceId, SessionId) scope.
                if (effectiveSessionId is { IsValid: true } sid)
                {
                    await ApplyResponseSetCookiesAsync(
                        context.TenantId,
                        target.SourceId,
                        sid,
                        transportResponse.Headers,
                        ct).ConfigureAwait(false);
                }

                // Handle per-hop metered redirect for unsigned requests (or when AllowSignedRequestRedirects is enabled).
                if (IsRedirectStatusCode(transportResponse.StatusCode) &&
                    TryGetLocationHeader(transportResponse.Metadata, out var rawLocation) &&
                    _options.MaxRedirects > 0 &&
                    (!rawPrepared.IsSigned || _options.AllowSignedRequestRedirects))
                {
                    if (redirectCount + 1 > _options.MaxRedirects)
                    {
                        throw new RuntimeClassifiedRequestException(
                            ErrorCategory.PermanentClient4xx,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Maximum redirect count ({_options.MaxRedirects}) exceeded for '{SensitiveDataRedactor.RedactUri(preparedUri)}'."),
                            statusCode: transportResponse.StatusCode);
                    }

                    var nextUri = ResolveRedirectUri(preparedUri, rawLocation);
                    var nextMethod = rawPrepared.Method;
                    var nextSendBody = true;
                    if (transportResponse.StatusCode == 303 ||
                        ((transportResponse.StatusCode is 301 or 302) &&
                         string.Equals(rawPrepared.Method, "POST", StringComparison.OrdinalIgnoreCase)))
                    {
                        nextMethod = "GET";
                        nextSendBody = false;
                    }

                    var canFollowStreamBody = !nextSendBody ||
                                              rawPrepared.BodyStream is null ||
                                              (rawPrepared.BodyStream.CanSeek && initialBodyStreamPosition.HasValue);
                    if (canFollowStreamBody)
                    {
                        Stream? hopBodyStream = null;
                        if (nextSendBody && rawPrepared.BodyStream is { CanSeek: true } seekable && initialBodyStreamPosition.HasValue)
                        {
                            // WP04B-R2: Rewind seekable BodyStream and preserve original PreparedRequest ownership across hops.
                            seekable.Position = initialBodyStreamPosition.Value;
                            hopBodyStream = seekable;
                            streamOwnerPrepared ??= rawPrepared;
                        }

                        var strippedHeaders = StripHeadersForRedirect(rawPrepared.Headers, rawPrepared.SignedHeaderNames);
                        var nextSessionId = IsSameOrigin(resolvedTargetUri, nextUri) ? effectiveSessionId : null;
                        nextRedirectHop = new RedirectHopState(
                            nextMethod,
                            nextUri,
                            rawPrepared.SourceId,
                            strippedHeaders,
                            nextSendBody && hopBodyStream is null ? rawPrepared.BodyBytes : ReadOnlyMemory<byte>.Empty,
                            hopBodyStream,
                            nextSendBody ? rawPrepared.ContentType : null,
                            rawPrepared.HeadersTimeout,
                            rawPrepared.ReadIdleTimeout,
                            rawPrepared.OverallDeadline,
                            nextSessionId,
                            rawPrepared.TransportId,
                            rawPrepared.ResponseMode,
                            nextMethod is "GET" or "HEAD" ? IdempotencyClass.SafeIdempotent : rawPrepared.Idempotency,
                            rawPrepared.RetryPolicy);

                        var redirectBytes = GetImmediateBodyBytes(transportResponse.Body);
                        var redirectStatus = transportResponse.StatusCode;

                        var exitTrackerRedirect = enteredTracker;
                        enteredTracker = false;
                        await DisposeTransportAndPermitsAsync(
                            transportResponse,
                            concurrencyPermit,
                            exitTrackerRedirect,
                            tracker,
                            attemptIdentity).ConfigureAwait(false);
                        transportResponse = null;
                        concurrencyPermit = null;

                        DisposePreparedRequests(
                            ReferenceEquals(rawPrepared, streamOwnerPrepared) ? null : rawPrepared,
                            ReferenceEquals(effectivePrepared, streamOwnerPrepared) ? null : effectivePrepared);
                        rawPrepared = null;
                        effectivePrepared = null;

                        requestScopeCompleted = true;
                        _observer.Complete(
                            in requestScope,
                            outcome: "redirect",
                            waitReason: waitReason,
                            errorCategory: ErrorCategory.None,
                            sanitizedErrorSummary: null,
                            waitDurationMs: admissionWait.TotalMilliseconds,
                            bytesTransferred: redirectBytes,
                            statusCode: redirectStatus,
                            effectivePolicyRevision: effectivePolicyRevision);

                        redirectCount++;
                        activeRedirect = nextRedirectHop;
                    }
                }

                if (nextRedirectHop is null)
                {
                    var currentResponse = transportResponse!;
                    var currentPrepared = rawPrepared!;
                    var statusCategory = ClassifyStatusCode(currentResponse.StatusCode);
                    var activeRetryPolicy = retryPolicyOverride ?? currentPrepared.RetryPolicy;
                    var activeIdempotency = idempotencyOverride ?? currentPrepared.Idempotency;

                    // Step 6: Evaluate safe retry on retryable HTTP status (429 / 5xx / 408) BEFORE returning response.
                    if (IsRetryableCategory(statusCategory) &&
                        CanRetry(activeRetryPolicy, activeIdempotency, attemptIndex, currentPrepared.IsBodyReplayable, ct))
                    {
                        var retryAfter = TryParseRetryAfterHeader(
                            currentResponse.Metadata.TryGetHeader("Retry-After"),
                            _options.TimeProvider.GetUtcNow());
                        var remainingAfterSend = ComputeRemainingDeadline(overallStartTs, effectiveOverallDeadline);

                        if (TryComputeRetryDelay(activeRetryPolicy, attemptIndex, retryAfter, remainingAfterSend, out var backoffDelay))
                        {
                            var retryBytes = GetImmediateBodyBytes(currentResponse.Body);
                            var statusCodeForObs = currentResponse.StatusCode;

                            // Release response + concurrency permit BEFORE waiting backoff delay (Design 02 §3)!
                            var exitTrackerRetry = enteredTracker;
                            enteredTracker = false;
                            await DisposeTransportAndPermitsAsync(
                                currentResponse,
                                concurrencyPermit,
                                exitTrackerRetry,
                                tracker,
                                attemptIdentity).ConfigureAwait(false);
                            transportResponse = null;
                            concurrencyPermit = null;

                            DisposePreparedRequests(
                                ReferenceEquals(currentPrepared, streamOwnerPrepared) ? null : currentPrepared,
                                ReferenceEquals(effectivePrepared, streamOwnerPrepared) ? null : effectivePrepared);
                            rawPrepared = null;
                            effectivePrepared = null;

                            requestScopeCompleted = true;
                            _observer.Complete(
                                in requestScope,
                                outcome: "retrying",
                                waitReason: waitReason,
                                errorCategory: statusCategory,
                                sanitizedErrorSummary: string.Create(CultureInfo.InvariantCulture, $"HTTP {statusCodeForObs} scheduled for safe retry."),
                                waitDurationMs: admissionWait.TotalMilliseconds,
                                bytesTransferred: retryBytes,
                                statusCode: statusCodeForObs,
                                effectivePolicyRevision: effectivePolicyRevision);

                            pendingRetryDelay = backoffDelay;
                            attemptIndex++;
                        }
                    }

                    if (!pendingRetryDelay.HasValue)
                    {
                        // Not retrying: wrap response body & bind concurrency permit + Request observer completion to CrawlResponse disposal!
                        var origMeta = currentResponse.Metadata;
                        var updatedTimings = new TransportTimings(
                            admissionWait,
                            origMeta.Timings.ConnectAndHeaders,
                            origMeta.Timings.BodyRead,
                            _options.TimeProvider.GetElapsedTime(requestScope.StartTimestamp));

                        var enrichedMeta = new TransportMetadata(
                            origMeta.StatusCode,
                            origMeta.FinalUri,
                            origMeta.ProtocolVersion,
                            origMeta.MediaType,
                            origMeta.CharacterSet,
                            origMeta.ContentLength,
                            origMeta.Headers,
                            updatedTimings,
                            origMeta.SupportsRange,
                            origMeta.ETag,
                            origMeta.LastModified);

                        CountingResponseStream? countingStream = null;
                        ResponseBody finalBody;
                        long knownBytes;

                        if (currentResponse.Body is StreamingResponseBody streamingBody)
                        {
                            // WP04B-12: CountingResponseStream leaves inner stream open so _innerResponse.DisposeAsync()
                            // is the sole owner that disposes streamingBody and underlying transport stream exactly once.
                            countingStream = new CountingResponseStream(streamingBody.Stream);
                            finalBody = new StreamingResponseBody(countingStream, streamingBody.AccountedBytes, leaveOpen: false);
                            knownBytes = 0;
                        }
                        else
                        {
                            finalBody = currentResponse.Body;
                            knownBytes = GetImmediateBodyBytes(currentResponse.Body);
                        }

                        var releaseHandle = new RequestPermitReleaseHandle(
                            concurrencyPermit!,
                            tracker,
                            attemptIdentity,
                            _observer,
                            requestScope,
                            currentResponse,
                            countingStream,
                            knownBytes,
                            origMeta.StatusCode,
                            statusCategory,
                            waitReason,
                            admissionWait.TotalMilliseconds,
                            effectivePolicyRevision);

                        transferToReturnedResponse = true;
                        requestScopeCompleted = true;
                        return new CrawlResponse(enrichedMeta, finalBody, releaseHandle);
                    }
                }
            }
            catch (Exception ex)
            {
                // Step 7: Always release concurrency permit + exit reentrancy guard on failure/cancellation before retry or rethrow!
                var exitTrackerOnFault = enteredTracker;
                enteredTracker = false;
                await DisposeTransportAndPermitsAsync(
                    transportResponse,
                    concurrencyPermit,
                    exitTrackerOnFault,
                    tracker,
                    attemptIdentity).ConfigureAwait(false);
                transportResponse = null;
                concurrencyPermit = null;

                if (ratePermit is not null)
                {
                    await ratePermit.DisposeAsync().ConfigureAwait(false);
                    ratePermit = null;
                }

                var activeRetryPolicy = retryPolicyOverride ?? rawPrepared?.RetryPolicy ?? RetryPolicy.None;
                var activeIdempotency = idempotencyOverride ?? rawPrepared?.Idempotency ?? IdempotencyClass.NonIdempotent;
                var isReplayable = rawPrepared?.IsBodyReplayable ?? true;

                DisposePreparedRequests(
                    ReferenceEquals(rawPrepared, streamOwnerPrepared) ? null : rawPrepared,
                    ReferenceEquals(effectivePrepared, streamOwnerPrepared) ? null : effectivePrepared);
                rawPrepared = null;
                effectivePrepared = null;

                var (category, statusCode, retryAfter, errorWaitReason) = ClassifyException(ex, ct);
                var effectiveWait = errorWaitReason != WaitReason.None ? errorWaitReason : waitReason;
                var summary = SensitiveDataRedactor.SanitizeExceptionSummary(ex);

                var canRetryException =
                    !ct.IsCancellationRequested &&
                    IsRetryableCategory(category) &&
                    CanRetry(activeRetryPolicy, activeIdempotency, attemptIndex, isReplayable, ct);

                if (canRetryException)
                {
                    var remaining = ComputeRemainingDeadline(overallStartTs, effectiveOverallDeadline);
                    if (TryComputeRetryDelay(activeRetryPolicy, attemptIndex, retryAfter, remaining, out var candidateDelay))
                    {
                        pendingRetryDelay = candidateDelay;
                        attemptIndex++;
                    }
                }

                if (!requestScopeCompleted)
                {
                    requestScopeCompleted = true;
                    var outcomeLabel = pendingRetryDelay.HasValue
                        ? "retrying"
                        : category == ErrorCategory.Cancelled ? "cancelled" : "failed";

                    _observer.Complete(
                        in requestScope,
                        outcome: outcomeLabel,
                        waitReason: effectiveWait,
                        errorCategory: category,
                        sanitizedErrorSummary: summary,
                        waitDurationMs: admissionWait.TotalMilliseconds,
                        bytesTransferred: 0,
                        statusCode: statusCode,
                        effectivePolicyRevision: effectivePolicyRevision);
                }

                if (!pendingRetryDelay.HasValue)
                {
                    throw;
                }
            }
            finally
            {
                if (!transferToReturnedResponse)
                {
                    var exitTrackerFinally = enteredTracker;
                    enteredTracker = false;
                    await DisposeTransportAndPermitsAsync(
                        transportResponse,
                        concurrencyPermit,
                        exitTrackerFinally,
                        tracker,
                        attemptIdentity).ConfigureAwait(false);
                }

                if (ratePermit is not null)
                {
                    await ratePermit.DisposeAsync().ConfigureAwait(false);
                }

                DisposePreparedRequests(
                    ReferenceEquals(rawPrepared, streamOwnerPrepared) ? null : rawPrepared,
                    ReferenceEquals(effectivePrepared, streamOwnerPrepared) ? null : effectivePrepared);
            }

            // WP04B-04: Sleep for retry backoff OUTSIDE try/catch/finally after the prior Request boundary has completed once.
            // Cancellation during backoff unwinds cleanly without double-completing the prior requestScope!
            if (nextRedirectHop is not null)
            {
                continue;
            }

            if (pendingRetryDelay.HasValue)
            {
                if (pendingRetryDelay.Value > TimeSpan.Zero)
                {
                    await Task.Delay(pendingRetryDelay.Value, _options.TimeProvider, ct).ConfigureAwait(false);
                }

                continue;
            }
            }
        }
        finally
        {
            streamOwnerPrepared?.Dispose();
        }
    }

    private Uri ResolveTargetUri(string sourceId, Uri targetUri)
    {
        if (targetUri.IsAbsoluteUri)
        {
            return targetUri;
        }

        if (_options.SourceBaseUris is not null &&
            _options.SourceBaseUris.TryGetValue(sourceId, out var baseUri) &&
            baseUri.IsAbsoluteUri)
        {
            if (Uri.TryCreate(baseUri, targetUri, out var resolved) && resolved.IsAbsoluteUri)
            {
                return resolved;
            }
        }

        throw new InvalidOperationException(
            $"Relative URI '{SensitiveDataRedactor.RedactUri(targetUri)}' for source '{sourceId}' cannot be resolved because no absolute SourceBaseUri is configured.");
    }

    private static Uri ResolveAndValidatePreparedUri(PreparedRequest prepared, RequestTarget target, Uri admittedOriginUri)
    {
        if (!string.Equals(prepared.SourceId, target.SourceId, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Post-admission PreparedRequest SourceId '{prepared.SourceId}' does not match admitted target SourceId '{target.SourceId}'.");
        }

        var rawOriginal = prepared.Uri.OriginalString.TrimStart();
        if (rawOriginal.StartsWith("//", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"\\", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"/\", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"\/", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Protocol-relative or backslash-prefixed URI is forbidden post-admission because it can escape the admitted target origin.");
        }

        Uri finalUri;
        if (prepared.Uri.IsAbsoluteUri)
        {
            finalUri = prepared.Uri;
        }
        else if (!Uri.TryCreate(admittedOriginUri, prepared.Uri, out var resolved) || !resolved.IsAbsoluteUri)
        {
            throw new InvalidOperationException(
                $"Failed to resolve post-admission relative URI against admitted origin '{admittedOriginUri.Scheme}://{admittedOriginUri.IdnHost}:{admittedOriginUri.Port}'.");
        }
        else
        {
            finalUri = resolved;
        }

        if (!IsSameOrigin(finalUri, admittedOriginUri))
        {
            throw new InvalidOperationException(
                $"Post-admission URI '{SensitiveDataRedactor.RedactUri(finalUri)}' escapes admitted origin '{admittedOriginUri.Scheme}://{admittedOriginUri.IdnHost}:{admittedOriginUri.Port}'.");
        }

        return finalUri;
    }

    private static bool IsSameOrigin(Uri left, Uri right) =>
        string.Equals(left.Scheme, right.Scheme, StringComparison.OrdinalIgnoreCase) &&
        string.Equals(left.IdnHost, right.IdnHost, StringComparison.OrdinalIgnoreCase) &&
        left.Port == right.Port;

    private static bool IsRedirectStatusCode(int statusCode) =>
        statusCode is 301 or 302 or 303 or 307 or 308;

    private static bool TryGetLocationHeader(TransportMetadata metadata, out string rawLocation)
    {
        var location = metadata.TryGetHeader("Location");
        if (!string.IsNullOrWhiteSpace(location))
        {
            rawLocation = location.Trim();
            return true;
        }

        rawLocation = string.Empty;
        return false;
    }

    private static Uri ResolveRedirectUri(Uri baseUri, string rawLocation)
    {
        var candidate = rawLocation.StartsWith("//", StringComparison.Ordinal)
            ? string.Concat(baseUri.Scheme, ":", rawLocation)
            : rawLocation;

        if (!Uri.TryCreate(candidate, UriKind.RelativeOrAbsolute, out var parsed))
        {
            throw new RuntimeClassifiedRequestException(
                ErrorCategory.SsrfBlocked,
                "Malformed redirect Location header blocked by executor.");
        }

        if (parsed.IsAbsoluteUri)
        {
            return parsed;
        }

        if (!Uri.TryCreate(baseUri, parsed, out var resolved) || !resolved.IsAbsoluteUri)
        {
            throw new RuntimeClassifiedRequestException(
                ErrorCategory.SsrfBlocked,
                "Unable to resolve relative redirect Location header.");
        }

        return resolved;
    }

    private static IReadOnlyList<KeyValuePair<string, string>> StripHeadersForRedirect(
        IReadOnlyList<KeyValuePair<string, string>> headers,
        IReadOnlyList<string> signedHeaderNames)
    {
        if (headers.Count == 0)
        {
            return headers;
        }

        HashSet<string>? signedSet = signedHeaderNames.Count > 0
            ? new HashSet<string>(signedHeaderNames, StringComparer.OrdinalIgnoreCase)
            : null;

        var filtered = new List<KeyValuePair<string, string>>(headers.Count);
        for (var i = 0; i < headers.Count; i++)
        {
            var key = headers[i].Key;
            if (SensitiveRedirectHeaders.Contains(key))
            {
                continue;
            }

            if (signedSet is not null && signedSet.Contains(key))
            {
                continue;
            }

            filtered.Add(headers[i]);
        }

        return filtered.AsReadOnly();
    }

    private async ValueTask<PreparedRequest> BuildEffectivePreparedRequestAsync(
        PreparedRequest rawPrepared,
        Uri resolvedUri,
        TenantId tenantId,
        string sourceId,
        SessionId? sessionId,
        CancellationToken ct)
    {
        string? cookieHeader = null;
        if (sessionId is { IsValid: true } sid)
        {
            var snapshot = await _sessionStore.GetAsync(tenantId, sourceId, sid, ct).ConfigureAwait(false);
            if (snapshot is not null && snapshot.Cookies.Count > 0)
            {
                var cookieIsSigned = ContainsHeaderName(rawPrepared.SignedHeaderNames, "Cookie");
                var callerSetCookie = ContainsHeaderKey(rawPrepared.Headers, "Cookie");
                if (!cookieIsSigned && !callerSetCookie)
                {
                    cookieHeader = SessionCookieParser.FormatCookieHeader(snapshot.Cookies);
                }
            }
        }

        var needsUriRewrite = !ReferenceEquals(rawPrepared.Uri, resolvedUri) && !rawPrepared.Uri.Equals(resolvedUri);
        if (string.IsNullOrEmpty(cookieHeader) && !needsUriRewrite)
        {
            return rawPrepared;
        }

        IReadOnlyList<KeyValuePair<string, string>> finalHeaders;
        if (!string.IsNullOrEmpty(cookieHeader))
        {
            var merged = new List<KeyValuePair<string, string>>(rawPrepared.Headers.Count + 1);
            for (var i = 0; i < rawPrepared.Headers.Count; i++)
            {
                merged.Add(rawPrepared.Headers[i]);
            }

            merged.Add(new KeyValuePair<string, string>("Cookie", cookieHeader));
            finalHeaders = merged;
        }
        else
        {
            finalHeaders = rawPrepared.Headers;
        }

        return new PreparedRequest(
            method: rawPrepared.Method,
            uri: resolvedUri,
            sourceId: rawPrepared.SourceId,
            headers: finalHeaders,
            bodyBytes: rawPrepared.BodyBytes,
            bodyStream: rawPrepared.BodyStream,
            contentType: rawPrepared.ContentType,
            isSigned: rawPrepared.IsSigned,
            signedHeaderNames: rawPrepared.SignedHeaderNames,
            headersTimeout: rawPrepared.HeadersTimeout,
            readIdleTimeout: rawPrepared.ReadIdleTimeout,
            overallDeadline: rawPrepared.OverallDeadline,
            sessionId: rawPrepared.SessionId,
            transportId: rawPrepared.TransportId,
            responseMode: rawPrepared.ResponseMode,
            idempotency: rawPrepared.Idempotency,
            leaveStreamOpen: true,
            retryPolicy: rawPrepared.RetryPolicy);
    }

    private async ValueTask ApplyResponseSetCookiesAsync(
        TenantId tenantId,
        string sourceId,
        SessionId sessionId,
        IReadOnlyList<KeyValuePair<string, string>> responseHeaders,
        CancellationToken ct)
    {
        var updates = SessionCookieParser.ExtractSetCookies(responseHeaders, _options.TimeProvider.GetUtcNow());
        if (updates.Count == 0)
        {
            return;
        }

        if (_sessionStore is InMemorySessionStore inMemory)
        {
            await inMemory.ApplyCookieUpdatesAsync(tenantId, sourceId, sessionId, updates, ct).ConfigureAwait(false);
            return;
        }

        var existing = await _sessionStore.GetAsync(tenantId, sourceId, sessionId, ct).ConfigureAwait(false);
        var cookies = existing is not null
            ? new Dictionary<string, string>(existing.Cookies, StringComparer.Ordinal)
            : new Dictionary<string, string>(StringComparer.Ordinal);
        var tokens = existing is not null
            ? new Dictionary<string, string>(existing.Tokens, StringComparer.Ordinal)
            : new Dictionary<string, string>(StringComparer.Ordinal);

        foreach (var kvp in updates)
        {
            if (kvp.Value is null)
            {
                cookies.Remove(kvp.Key);
            }
            else
            {
                cookies[kvp.Key] = kvp.Value;
            }
        }

        var nextSnapshot = new SessionSnapshot(
            sessionId,
            tenantId,
            sourceId,
            cookies.AsReadOnly(),
            tokens.AsReadOnly(),
            existing?.ExpiresAtUtc,
            checked((existing?.Version ?? 0) + 1));

        await _sessionStore.SaveAsync(nextSnapshot, ct).ConfigureAwait(false);
    }

    private static void VerifySignedHeadersUnmodified(
        IReadOnlyList<KeyValuePair<string, string>> originalHeaders,
        IReadOnlyList<KeyValuePair<string, string>> effectiveHeaders,
        IReadOnlyList<string> signedHeaderNames)
    {
        if (signedHeaderNames.Count == 0 || ReferenceEquals(originalHeaders, effectiveHeaders))
        {
            return;
        }

        for (var i = 0; i < signedHeaderNames.Count; i++)
        {
            var signedName = signedHeaderNames[i];
            var origValues = CollectHeaderValues(originalHeaders, signedName);
            var effValues = CollectHeaderValues(effectiveHeaders, signedName);

            if (origValues.Count != effValues.Count)
            {
                throw new InvalidOperationException(
                    $"Framework integrity violation: signed header '{signedName}' count changed from {origValues.Count} to {effValues.Count}.");
            }

            for (var j = 0; j < origValues.Count; j++)
            {
                if (!string.Equals(origValues[j], effValues[j], StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        $"Framework integrity violation: signed header '{signedName}' value was mutated after signing.");
                }
            }
        }
    }

    private static List<string> CollectHeaderValues(IReadOnlyList<KeyValuePair<string, string>> headers, string name)
    {
        var values = new List<string>(1);
        for (var i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Key, name, StringComparison.OrdinalIgnoreCase))
            {
                values.Add(headers[i].Value);
            }
        }

        return values;
    }

    private static PreparedRequest BuildPreparedFromSpec(RequestSpec spec, Uri resolvedUri)
    {
        var (bodyBytes, contentType) = EncodeBodySpec(spec.Body);
        return new PreparedRequest(
            method: spec.Method,
            uri: resolvedUri,
            sourceId: spec.SourceId,
            headers: spec.Headers,
            bodyBytes: bodyBytes,
            bodyStream: null,
            contentType: contentType,
            isSigned: spec.IsSigned,
            signedHeaderNames: spec.SignedHeaderNames,
            headersTimeout: spec.HeadersTimeout,
            readIdleTimeout: spec.ReadIdleTimeout,
            overallDeadline: spec.OverallDeadline,
            sessionId: spec.SessionId,
            transportId: spec.TransportId,
            responseMode: spec.ResponseMode,
            idempotency: spec.Idempotency,
            retryPolicy: spec.RetryPolicy);
    }

    private static (ReadOnlyMemory<byte> Bytes, string? ContentType) EncodeBodySpec(BodySpec body) => body switch
    {
        EmptyBodySpec => (ReadOnlyMemory<byte>.Empty, null),
        JsonUtf8BodySpec json => (json.Utf8Json, json.ContentType),
        BytesBodySpec bytes => (bytes.Content, bytes.ContentType),
        FormBodySpec form => (EncodeFormFields(form.Fields), form.ContentType),
        StoredAssetBodySpec => throw new InvalidOperationException(
            "StoredAssetBodySpec must be streamed via AssetEngine rather than buffered into memory."),
        _ => throw new InvalidOperationException($"Unsupported BodySpec type '{body.GetType().Name}'."),
    };

    private static byte[] EncodeFormFields(IReadOnlyList<KeyValuePair<string, string>> fields)
    {
        if (fields.Count == 0)
        {
            return [];
        }

        var sb = new StringBuilder(fields.Count * 24);
        for (var i = 0; i < fields.Count; i++)
        {
            if (i > 0)
            {
                sb.Append('&');
            }

            sb.Append(Uri.EscapeDataString(fields[i].Key));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(fields[i].Value));
        }

        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    private static void ExtractPermits(
        IReadOnlyList<IResourcePermit> permits,
        out IResourcePermit? concurrencyPermit,
        out IResourcePermit? ratePermit,
        out WaitReason primaryWaitReason,
        out PolicyRevision maxRevision)
    {
        concurrencyPermit = null;
        ratePermit = null;
        primaryWaitReason = WaitReason.None;
        maxRevision = PolicyRevision.Zero;

        for (var i = 0; i < permits.Count; i++)
        {
            var permit = permits[i];
            if (permit.PolicyRevision.Value > maxRevision.Value)
            {
                maxRevision = permit.PolicyRevision;
            }

            if (permit is IResourcePermitDiagnostics { WaitDiagnostics: { PrimaryReason: not WaitReason.None } diag } &&
                primaryWaitReason == WaitReason.None)
            {
                primaryWaitReason = diag.PrimaryReason;
            }

            if (permit.ResourceKind == ResourceKind.RequestConcurrency)
            {
                concurrencyPermit = permit;
            }
            else if (permit.ResourceKind == ResourceKind.RequestRate)
            {
                ratePermit = permit;
            }
        }

        if (concurrencyPermit is null)
        {
            throw new InvalidOperationException("IResourceGovernor.AcquireAllAsync did not return the requested RequestConcurrency permit.");
        }
    }

    private static async ValueTask DisposeTransportAndPermitsAsync(
        CrawlResponse? transportResponse,
        IResourcePermit? concurrencyPermit,
        bool shouldExitTracker,
        HttpPermitGuard.PermitDepthTracker tracker,
        HttpPermitGuard.AttemptIdentity attemptIdentity)
    {
        try
        {
            if (transportResponse is not null)
            {
                await transportResponse.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            try
            {
                if (concurrencyPermit is not null)
                {
                    await concurrencyPermit.DisposeAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                if (shouldExitTracker)
                {
                    tracker.Exit(attemptIdentity);
                }
            }
        }
    }

    private static void DisposePreparedRequests(PreparedRequest? rawPrepared, PreparedRequest? effectivePrepared)
    {
        if (effectivePrepared is not null && !ReferenceEquals(effectivePrepared, rawPrepared))
        {
            effectivePrepared.Dispose();
        }

        rawPrepared?.Dispose();
    }

    private static bool CanRetry(
        RetryPolicy policy,
        IdempotencyClass idempotency,
        int attemptIndex,
        bool isBodyReplayable,
        CancellationToken ct)
    {
        if (ct.IsCancellationRequested || attemptIndex >= policy.MaxAttempts || !isBodyReplayable)
        {
            return false;
        }

        return idempotency == IdempotencyClass.SafeIdempotent || policy.RetryNonIdempotent;
    }

    private static bool IsRetryableCategory(ErrorCategory category) => category is
        ErrorCategory.TransientNetwork or
        ErrorCategory.RateLimited429 or
        ErrorCategory.ServerError5xx or
        ErrorCategory.Timeout;

    private static ErrorCategory ClassifyStatusCode(int statusCode) => statusCode switch
    {
        >= 200 and <= 399 => ErrorCategory.None,
        401 or 403 => ErrorCategory.Unauthorized,
        408 => ErrorCategory.Timeout,
        429 => ErrorCategory.RateLimited429,
        >= 400 and <= 499 => ErrorCategory.PermanentClient4xx,
        >= 500 and <= 599 => ErrorCategory.ServerError5xx,
        _ => ErrorCategory.TransientNetwork,
    };

    private static (ErrorCategory Category, int? StatusCode, TimeSpan? RetryAfter, WaitReason WaitReason) ClassifyException(
        Exception ex,
        CancellationToken ct)
    {
        if (ex is OperationCanceledException && ct.IsCancellationRequested)
        {
            return (ErrorCategory.Cancelled, null, null, WaitReason.None);
        }

        if (ex is ResourceAdmissionException admissionEx)
        {
            return (admissionEx.Category, null, null, admissionEx.PrimaryWaitReason);
        }

        if (ex is IClassifiedCrawlerException classified)
        {
            return (classified.Category, classified.StatusCode, classified.RetryAfter, WaitReason.None);
        }

        if (ex is TimeoutException)
        {
            return (ErrorCategory.Timeout, null, null, WaitReason.None);
        }

        if (ex is HttpRequestException httpEx)
        {
            var code = httpEx.StatusCode is { } sc ? (int)sc : (int?)null;
            var cat = code.HasValue ? ClassifyStatusCode(code.Value) : ErrorCategory.TransientNetwork;
            return (cat, code, null, WaitReason.None);
        }

        if (ex is IOException or SocketException)
        {
            return (ErrorCategory.TransientNetwork, null, null, WaitReason.None);
        }

        if (ex is UnauthorizedAccessException)
        {
            return (ErrorCategory.Unauthorized, null, null, WaitReason.None);
        }

        return (ErrorCategory.PluginFault, null, null, WaitReason.None);
    }

    /// <summary>
    /// Computes the next safe retry delay. Never shortens a server-mandated <c>Retry-After</c> header below its hinted value (WP04B-09):
    /// if <c>Retry-After</c> exceeds <see cref="RetryPolicy.MaxDelay"/> or remaining deadline, returns <see langword="false"/> so
    /// the 429 response/exception surfaces for durable task-level retry scheduling.
    /// </summary>
    private bool TryComputeRetryDelay(
        RetryPolicy policy,
        int attemptIndex,
        TimeSpan? retryAfter,
        TimeSpan remainingDeadline,
        out TimeSpan delay)
    {
        if (policy.RespectRetryAfter && retryAfter.HasValue)
        {
            var hinted = retryAfter.Value < TimeSpan.Zero ? TimeSpan.Zero : retryAfter.Value;
            if ((policy.MaxDelay > TimeSpan.Zero && hinted > policy.MaxDelay) || hinted >= remainingDeadline)
            {
                delay = TimeSpan.Zero;
                return false;
            }

            delay = hinted;
            return true;
        }

        var exponent = Math.Min(attemptIndex - 1, 20);
        var multiplier = 1L << exponent;
        var scaledMs = policy.BaseDelay.TotalMilliseconds * multiplier;
        var cappedMs = Math.Min(scaledMs, policy.MaxDelay.TotalMilliseconds);

        if (policy.UseJitter && cappedMs > 0)
        {
            var sample = _options.RandomJitterProvider is not null
                ? Math.Clamp(_options.RandomJitterProvider(), 0.0, 1.0)
                : Random.Shared.NextDouble();
            cappedMs = (cappedMs * 0.5) + (cappedMs * 0.5 * sample);
        }

        var computed = cappedMs <= 0 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(cappedMs);
        if (computed >= remainingDeadline)
        {
            delay = TimeSpan.Zero;
            return false;
        }

        delay = computed;
        return true;
    }

    private TimeSpan ComputeRemainingDeadline(long overallStartTs, TimeSpan? overallDeadline)
    {
        var limit = overallDeadline ?? RequestSpec.DefaultOverallDeadline;
        var elapsed = _options.TimeProvider.GetElapsedTime(overallStartTs);
        return limit - elapsed;
    }

    internal static TimeSpan? TryParseRetryAfterHeader(string? rawValue, DateTimeOffset nowUtc)
    {
        if (string.IsNullOrWhiteSpace(rawValue))
        {
            return null;
        }

        var trimmed = rawValue.Trim();
        if (long.TryParse(trimmed, NumberStyles.Integer, CultureInfo.InvariantCulture, out var seconds))
        {
            return seconds <= 0
                ? TimeSpan.Zero
                : TimeSpan.FromSeconds(Math.Min(seconds, MaxRetryAfterSeconds));
        }

        if (IsAllAsciiDigits(trimmed))
        {
            return TimeSpan.FromSeconds(MaxRetryAfterSeconds);
        }

        if (DateTimeOffset.TryParse(
                trimmed,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                out var date))
        {
            var delta = date - nowUtc.ToUniversalTime();
            var max = TimeSpan.FromSeconds(MaxRetryAfterSeconds);
            if (delta < TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            return delta > max ? max : delta;
        }

        return null;
    }

    private static bool IsAllAsciiDigits(string text)
    {
        if (text.Length == 0)
        {
            return false;
        }

        for (var i = 0; i < text.Length; i++)
        {
            if (!char.IsAsciiDigit(text[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static bool ContainsHeaderName(IReadOnlyList<string> headerNames, string target)
    {
        for (var i = 0; i < headerNames.Count; i++)
        {
            if (string.Equals(headerNames[i], target, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContainsHeaderKey(IReadOnlyList<KeyValuePair<string, string>> headers, string target)
    {
        for (var i = 0; i < headers.Count; i++)
        {
            if (string.Equals(headers[i].Key, target, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static long GetImmediateBodyBytes(ResponseBody body) => body switch
    {
        BufferedResponseBody buffered => buffered.Length,
        StoredResponseBody stored => stored.AssetReference.ByteLength,
        _ => 0,
    };

    private static string ResolveSourceClass(string transportId) =>
        transportId.Trim().ToLowerInvariant() switch
        {
            "http" => "http",
            "playwright" => "browser",
            "downloader" => "asset",
            _ => "custom",
        };

    private sealed class RedirectHopState(
        string method,
        Uri uri,
        string sourceId,
        IReadOnlyList<KeyValuePair<string, string>> headers,
        ReadOnlyMemory<byte> bodyBytes,
        Stream? bodyStream,
        string? contentType,
        TimeSpan headersTimeout,
        TimeSpan readIdleTimeout,
        TimeSpan overallDeadline,
        SessionId? sessionId,
        string? transportId,
        ResponseMode responseMode,
        IdempotencyClass idempotency,
        RetryPolicy retryPolicy)
    {
        public Uri Uri { get; } = uri;

        public SessionId? SessionId { get; } = sessionId;

        public Stream? BodyStream { get; } = bodyStream;

        public PreparedRequest CreatePreparedRequest() => new(
            method: method,
            uri: Uri,
            sourceId: sourceId,
            headers: headers,
            bodyBytes: bodyBytes,
            bodyStream: BodyStream,
            contentType: contentType,
            isSigned: false,
            signedHeaderNames: null,
            headersTimeout: headersTimeout,
            readIdleTimeout: readIdleTimeout,
            overallDeadline: overallDeadline,
            sessionId: SessionId,
            transportId: transportId,
            responseMode: responseMode,
            idempotency: idempotency,
            leaveStreamOpen: true,
            retryPolicy: retryPolicy);
    }

    private sealed class RuntimeClassifiedRequestException(
        ErrorCategory category,
        string message,
        int? statusCode = null,
        TimeSpan? retryAfter = null) : Exception(message), IClassifiedCrawlerException
    {
        public ErrorCategory Category { get; } = category;

        public int? StatusCode { get; } = statusCode;

        public TimeSpan? RetryAfter { get; } = retryAfter;
    }

    /// <summary>
    /// Non-owning read-counting wrapper over a transport <see cref="Stream"/> (WP04B-12).
    /// Leaves the inner stream open on dispose so <see cref="RequestPermitReleaseHandle"/> disposes
    /// the inner <see cref="CrawlResponse"/> (and transport stream) strictly once.
    /// </summary>
    private sealed class CountingResponseStream(Stream inner) : Stream
    {
        private readonly Stream _inner = inner;
        private long _bytesRead;
        private int _cancelled;
        private ErrorCategory _streamErrorCategory = ErrorCategory.None;
        private string? _streamErrorSummary;

        public long BytesRead => Volatile.Read(ref _bytesRead);

        public bool WasCancelled => Volatile.Read(ref _cancelled) != 0;

        public ErrorCategory StreamErrorCategory => _streamErrorCategory;

        public string? StreamErrorSummary => _streamErrorSummary;

        public override bool CanRead => _inner.CanRead;

        public override bool CanSeek => _inner.CanSeek;

        public override bool CanWrite => false;

        public override long Length => _inner.Length;

        public override long Position
        {
            get => _inner.Position;
            set => _inner.Position = value;
        }

        public override void Flush() => _inner.Flush();

        public override int Read(byte[] buffer, int offset, int count)
        {
            try
            {
                var read = _inner.Read(buffer, offset, count);
                if (read > 0)
                {
                    Interlocked.Add(ref _bytesRead, read);
                }

                return read;
            }
            catch (Exception ex)
            {
                RecordReadFault(ex, CancellationToken.None);
                throw;
            }
        }

        public override int Read(Span<byte> buffer)
        {
            try
            {
                var read = _inner.Read(buffer);
                if (read > 0)
                {
                    Interlocked.Add(ref _bytesRead, read);
                }

                return read;
            }
            catch (Exception ex)
            {
                RecordReadFault(ex, CancellationToken.None);
                throw;
            }
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            try
            {
                var read = await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
                if (read > 0)
                {
                    Interlocked.Add(ref _bytesRead, read);
                }

                return read;
            }
            catch (Exception ex)
            {
                RecordReadFault(ex, cancellationToken);
                throw;
            }
        }

        public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            try
            {
                var read = await _inner.ReadAsync(buffer.AsMemory(offset, count), cancellationToken).ConfigureAwait(false);
                if (read > 0)
                {
                    Interlocked.Add(ref _bytesRead, read);
                }

                return read;
            }
            catch (Exception ex)
            {
                RecordReadFault(ex, cancellationToken);
                throw;
            }
        }

        public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing) => base.Dispose(disposing);

        public override ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private void RecordReadFault(Exception ex, CancellationToken ct)
        {
            if (ex is OperationCanceledException && ct.IsCancellationRequested)
            {
                Interlocked.Exchange(ref _cancelled, 1);
                _streamErrorCategory = ErrorCategory.Cancelled;
            }
            else if (ex is IClassifiedCrawlerException classified)
            {
                _streamErrorCategory = classified.Category;
            }
            else if (ex is TimeoutException)
            {
                _streamErrorCategory = ErrorCategory.Timeout;
            }
            else
            {
                _streamErrorCategory = ErrorCategory.TransientNetwork;
            }

            _streamErrorSummary = SensitiveDataRedactor.SanitizeExceptionSummary(ex);
        }
    }

    private sealed class RequestPermitReleaseHandle : IAsyncDisposable, IDisposable
    {
        private readonly IResourcePermit _concurrencyPermit;
        private readonly HttpPermitGuard.PermitDepthTracker _tracker;
        private readonly HttpPermitGuard.AttemptIdentity _attemptIdentity;
        private readonly ExecutionObserverDispatcher _observer;
        private readonly ObservedBoundaryScope _scope;
        private readonly CrawlResponse _innerResponse;
        private readonly CountingResponseStream? _countingStream;
        private readonly long _knownBytes;
        private readonly int _statusCode;
        private readonly ErrorCategory _statusErrorCategory;
        private readonly WaitReason _waitReason;
        private readonly double _admissionWaitMs;
        private readonly PolicyRevision _policyRevision;
        private int _released;

        public RequestPermitReleaseHandle(
            IResourcePermit concurrencyPermit,
            HttpPermitGuard.PermitDepthTracker tracker,
            HttpPermitGuard.AttemptIdentity attemptIdentity,
            ExecutionObserverDispatcher observer,
            ObservedBoundaryScope scope,
            CrawlResponse innerResponse,
            CountingResponseStream? countingStream,
            long knownBytes,
            int statusCode,
            ErrorCategory statusErrorCategory,
            WaitReason waitReason,
            double admissionWaitMs,
            PolicyRevision policyRevision)
        {
            _concurrencyPermit = concurrencyPermit;
            _tracker = tracker;
            _attemptIdentity = attemptIdentity;
            _observer = observer;
            _scope = scope;
            _innerResponse = innerResponse;
            _countingStream = countingStream;
            _knownBytes = knownBytes;
            _statusCode = statusCode;
            _statusErrorCategory = statusErrorCategory;
            _waitReason = waitReason;
            _admissionWaitMs = admissionWaitMs;
            _policyRevision = policyRevision;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) != 0)
            {
                return;
            }

            try
            {
                _innerResponse.Dispose();
            }
            finally
            {
                try
                {
                    _concurrencyPermit.Dispose();
                }
                finally
                {
                    _tracker.Exit(_attemptIdentity);
                    CompleteObserver();
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) != 0)
            {
                return;
            }

            try
            {
                await _innerResponse.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                try
                {
                    await _concurrencyPermit.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    _tracker.Exit(_attemptIdentity);
                    CompleteObserver();
                }
            }
        }

        private void CompleteObserver()
        {
            var totalBytes = _countingStream is not null ? _countingStream.BytesRead : _knownBytes;
            var errorCategory = _countingStream is { StreamErrorCategory: not ErrorCategory.None }
                ? _countingStream.StreamErrorCategory
                : _statusErrorCategory;
            var errorSummary = _countingStream?.StreamErrorSummary;

            var outcome = _countingStream is { WasCancelled: true } || errorCategory == ErrorCategory.Cancelled
                ? "cancelled"
                : errorCategory == ErrorCategory.None ? "succeeded" : "failed";

            _observer.Complete(
                in _scope,
                outcome: outcome,
                waitReason: _waitReason,
                errorCategory: errorCategory,
                sanitizedErrorSummary: errorSummary,
                waitDurationMs: _admissionWaitMs,
                bytesTransferred: totalBytes,
                statusCode: _statusCode,
                effectivePolicyRevision: _policyRevision);
        }
    }
}
