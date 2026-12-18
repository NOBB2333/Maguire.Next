using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Api;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Plugins.Development;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Hosting.Plugins.Registry;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Registration;
using Crawler.Transport.Http;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Single authoritative control-plane coordinator shared identically by REST <c>/v1/*</c>, SSE, and gRPC
/// <c>CrawlerControlService</c> (TECHNICAL-SPEC.md §13.1, Design 09 §1–§2).
/// Guarantees unified runtime execution (ad-hoc <c>/invoke</c>, scheduled Plans, and batch Runs all execute on
/// the exact same pinned Spider version, <see cref="IFrontierStore"/>, <see cref="TaskExecutionEngine"/>,
/// <see cref="IRequestExecutor"/>, <see cref="IResourceGovernor"/>, and <see cref="PipelineProcessor"/>),
/// strict tenant isolation, idempotency conflict fencing, SSRF-validated webhooks, and isolated development sessions.
/// </summary>
public sealed class ControlPlaneCoordinator : IDisposable
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    private readonly IFrontierStore _frontierStore;
    private readonly IControlPlaneStore _controlStore;
    private readonly IQuotaGrantAuthority _quotaAuthority;
    private readonly ISchedulePlanStore _planStore;
    private readonly ITriggerEngine _triggerEngine;
    private readonly SpiderRegistrationRegistry _inProcessSpiders;
    private readonly PluginLifecycleManager? _pluginLifecycle;
    private readonly DevelopmentSessionManager? _devSessions;
    private readonly IRequestExecutor _requestExecutor;
    private readonly ISessionStore _sessionStore;
    private readonly ExecutionObserverDispatcher _observerDispatcher;
    private readonly PipelineProcessor _pipelineProcessor;
    private readonly ControlPlaneEventHub _eventHub;
    private readonly ControlPlaneOptions _options;
    private readonly SsrfValidator _webhookSsrfValidator;
    private readonly TimeProvider _timeProvider;
    private readonly HttpClient _webhookClient;

    /// <summary>Initializes a <see cref="ControlPlaneCoordinator"/>.</summary>
    public ControlPlaneCoordinator(
        IFrontierStore frontierStore,
        IControlPlaneStore controlStore,
        IQuotaGrantAuthority quotaAuthority,
        ISchedulePlanStore planStore,
        ITriggerEngine triggerEngine,
        SpiderRegistrationRegistry inProcessSpiders,
        IRequestExecutor requestExecutor,
        ISessionStore sessionStore,
        ExecutionObserverDispatcher observerDispatcher,
        PipelineProcessor pipelineProcessor,
        ControlPlaneEventHub eventHub,
        ControlPlaneOptions options,
        PluginLifecycleManager? pluginLifecycle = null,
        DevelopmentSessionManager? devSessions = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(frontierStore);
        ArgumentNullException.ThrowIfNull(controlStore);
        ArgumentNullException.ThrowIfNull(quotaAuthority);
        ArgumentNullException.ThrowIfNull(planStore);
        ArgumentNullException.ThrowIfNull(triggerEngine);
        ArgumentNullException.ThrowIfNull(inProcessSpiders);
        ArgumentNullException.ThrowIfNull(requestExecutor);
        ArgumentNullException.ThrowIfNull(sessionStore);
        ArgumentNullException.ThrowIfNull(observerDispatcher);
        ArgumentNullException.ThrowIfNull(pipelineProcessor);
        ArgumentNullException.ThrowIfNull(eventHub);
        ArgumentNullException.ThrowIfNull(options);

        _frontierStore = frontierStore;
        _controlStore = controlStore;
        _quotaAuthority = quotaAuthority;
        _planStore = planStore;
        _triggerEngine = triggerEngine;
        _inProcessSpiders = inProcessSpiders;
        _requestExecutor = requestExecutor;
        _sessionStore = sessionStore;
        _observerDispatcher = observerDispatcher;
        _pipelineProcessor = pipelineProcessor;
        _eventHub = eventHub;
        _options = options;
        _pluginLifecycle = pluginLifecycle;
        _devSessions = devSessions;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _webhookSsrfValidator = new SsrfValidator(options.WebhookSsrfPolicy);
        _webhookClient = CreateSsrfValidatedWebhookClient(_webhookSsrfValidator);
    }

    /// <summary>Gets the active <see cref="ControlPlaneOptions"/>.</summary>
    public ControlPlaneOptions Options => _options;

    /// <summary>Gets the in-process wakeup hub.</summary>
    public ControlPlaneEventHub EventHub => _eventHub;

    /// <inheritdoc />
    public void Dispose() => _webhookClient.Dispose();

    /// <summary>
    /// Executes an idempotent write action keyed by (<paramref name="principal"/>.<see cref="TenantPrincipal.TenantId"/>,
    /// <paramref name="scopeKey"/>, <paramref name="idempotencyKey"/>) verifying SHA-256 request body equality.
    /// Returns stored replay on duplicate identical body, or throws 409 Conflict on body mismatch (§13.1).
    /// </summary>
    public async ValueTask<(int StatusCode, string ResponseJson, bool WasReplay)> ExecuteIdempotentAsync(
        TenantPrincipal principal,
        string scopeKey,
        string? idempotencyKey,
        ReadOnlyMemory<byte> rawBodyBytes,
        Func<CancellationToken, ValueTask<(int StatusCode, object Body)>> executeAction,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentNullException.ThrowIfNull(executeAction);

        if (string.IsNullOrWhiteSpace(idempotencyKey))
        {
            var (status, obj) = await executeAction(ct).ConfigureAwait(false);
            var json = JsonSerializer.Serialize(obj, WebJson);
            return (status, json, false);
        }

        var trimmedKey = idempotencyKey.Trim();
        if (trimmedKey.Length > 256)
        {
            throw new ControlPlaneValidationException("Idempotency-Key must not exceed 256 characters.", "invalid_idempotency_key");
        }

        var bodySha = Convert.ToHexStringLower(SHA256.HashData(rawBodyBytes.Span));
        var claim = await _controlStore
            .TryClaimIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, bodySha, _options.IdempotencyClaimTtl, ct)
            .ConfigureAwait(false);

        if (claim.Outcome == IdempotencyClaimOutcome.Conflict)
        {
            throw new ControlPlaneConflictException(
                $"Idempotency-Key '{trimmedKey}' was already used with a different request payload.",
                "idempotency_conflict");
        }

        if (claim.Outcome == IdempotencyClaimOutcome.Replay && claim.ExistingEntry is not null)
        {
            return (claim.ExistingEntry.StatusCode, claim.ExistingEntry.ResponseJson ?? "{}", true);
        }

        if (claim.Outcome == IdempotencyClaimOutcome.InProgress)
        {
            // Bounded poll waiting for the concurrent identical request to complete.
            var deadline = _timeProvider.GetUtcNow().Add(_options.IdempotencyInProgressWaitTimeout);
            while (_timeProvider.GetUtcNow() < deadline)
            {
                await Task.Delay(25, ct).ConfigureAwait(false);
                var recheck = await _controlStore
                    .TryClaimIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, bodySha, _options.IdempotencyClaimTtl, ct)
                    .ConfigureAwait(false);
                if (recheck.Outcome == IdempotencyClaimOutcome.Conflict)
                {
                    throw new ControlPlaneConflictException(
                        $"Idempotency-Key '{trimmedKey}' was already used with a different request payload.",
                        "idempotency_conflict");
                }

                if (recheck.Outcome == IdempotencyClaimOutcome.Replay && recheck.ExistingEntry is not null)
                {
                    return (recheck.ExistingEntry.StatusCode, recheck.ExistingEntry.ResponseJson ?? "{}", true);
                }

                if (recheck.Outcome == IdempotencyClaimOutcome.Claimed)
                {
                    claim = recheck;
                    break;
                }
            }

            if (claim.Outcome != IdempotencyClaimOutcome.Claimed)
            {
                throw new ControlPlaneConflictException(
                    $"Idempotency-Key '{trimmedKey}' is currently being processed by another concurrent request.",
                    "idempotency_in_progress");
            }
        }

        var idempotencySealed = false;
        try
        {
            // Execute durable mutation under CancellationToken.None so mid-flight client disconnect after acceptance
            // cannot roll back or abandon an already-committed idempotency claim (WP09-06).
            var (statusCode, bodyObj) = await executeAction(CancellationToken.None).ConfigureAwait(false);
            var responseJson = JsonSerializer.Serialize(bodyObj, WebJson);
            await _controlStore
                .CompleteIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, statusCode, responseJson, CancellationToken.None)
                .ConfigureAwait(false);
            idempotencySealed = true;
            return (statusCode, responseJson, false);
        }
        catch
        {
            if (!idempotencySealed)
            {
                await _controlStore
                    .ReleaseFailedIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, CancellationToken.None)
                    .ConfigureAwait(false);
            }

            throw;
        }
    }

    /// <summary>
    /// Executes <c>/invoke</c> with atomic <c>Idempotency-Key</c> sealing IMMEDIATELY upon durable Run/Task/InvocationLink
    /// persistence BEFORE starting the bounded synchronous wait, eliminating <c>409 idempotency_in_progress</c> races
    /// under concurrent duplicate invokes and returning live authoritative status on replay (WP09-06).
    /// </summary>
    public async ValueTask<(int StatusCode, InvocationResponseDto Response, bool WasReplay)> InvokeOperationIdempotentAsync(
        TenantPrincipal principal,
        string scopeKey,
        string? idempotencyKey,
        ReadOnlyMemory<byte> rawBodyBytes,
        string spiderIdRaw,
        string operationName,
        InvokeOperationRequestDto request,
        CancellationToken clientWaitAborted = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        EnsureScope(principal, "spiders:invoke");

        if (string.IsNullOrWhiteSpace(idempotencyKey))
        {
            var (status, resp) = await InvokeOperationAsync(principal, spiderIdRaw, operationName, request, clientWaitAborted)
                .ConfigureAwait(false);
            return (status, resp, false);
        }

        var trimmedKey = idempotencyKey.Trim();
        if (trimmedKey.Length > 256)
        {
            throw new ControlPlaneValidationException("Idempotency-Key must not exceed 256 characters.", "invalid_idempotency_key");
        }

        var bodySha = Convert.ToHexStringLower(SHA256.HashData(rawBodyBytes.Span));
        var claim = await _controlStore
            .TryClaimIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, bodySha, _options.IdempotencyClaimTtl, clientWaitAborted)
            .ConfigureAwait(false);

        if (claim.Outcome == IdempotencyClaimOutcome.Conflict)
        {
            throw new ControlPlaneConflictException(
                $"Idempotency-Key '{trimmedKey}' was already used with a different request payload.",
                "idempotency_conflict");
        }

        if (claim.Outcome == IdempotencyClaimOutcome.InProgress)
        {
            var deadline = _timeProvider.GetUtcNow().Add(_options.IdempotencyInProgressWaitTimeout);
            while (_timeProvider.GetUtcNow() < deadline)
            {
                await Task.Delay(20, clientWaitAborted).ConfigureAwait(false);
                var recheck = await _controlStore
                    .TryClaimIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, bodySha, _options.IdempotencyClaimTtl, clientWaitAborted)
                    .ConfigureAwait(false);
                if (recheck.Outcome == IdempotencyClaimOutcome.Conflict)
                {
                    throw new ControlPlaneConflictException(
                        $"Idempotency-Key '{trimmedKey}' was already used with a different request payload.",
                        "idempotency_conflict");
                }

                if (recheck.Outcome == IdempotencyClaimOutcome.Replay && recheck.ExistingEntry is not null)
                {
                    claim = recheck;
                    break;
                }

                if (recheck.Outcome == IdempotencyClaimOutcome.Claimed)
                {
                    claim = recheck;
                    break;
                }
            }
        }

        if (claim.Outcome == IdempotencyClaimOutcome.Replay && claim.ExistingEntry is not null)
        {
            // Derive LIVE authoritative state from the original Run/Task/InvocationLink (never stale cached 202 if already done!).
            var storedJson = claim.ExistingEntry.ResponseJson ?? "{}";
            var storedDto = JsonSerializer.Deserialize<InvocationResponseDto>(storedJson, WebJson);
            if (storedDto is not null && InvocationId.TryParse(storedDto.InvocationId, out var invId))
            {
                var link = await _controlStore.GetInvocationLinkAsync(invId, CancellationToken.None).ConfigureAwait(false);
                if (link is not null)
                {
                    var live = await BuildAuthoritativeInvocationResponseAsync(link, CancellationToken.None).ConfigureAwait(false);
                    var liveCode = live.Completed ? 200 : 202;
                    return (liveCode, live, true);
                }
            }

            return (claim.ExistingEntry.StatusCode, storedDto!, true);
        }

        if (claim.Outcome != IdempotencyClaimOutcome.Claimed)
        {
            throw new ControlPlaneConflictException(
                $"Idempotency-Key '{trimmedKey}' is currently being processed by another concurrent request.",
                "idempotency_in_progress");
        }

        var sealedIdempotency = false;
        try
        {
            var (status, resp) = await InvokeOperationCoreAsync(
                principal,
                spiderIdRaw,
                operationName,
                request,
                onDurableAcceptedAsync: async acceptedDto =>
                {
                    // Seal idempotency IMMEDIATELY after durable Run/Task/InvocationLink commit, BEFORE bounded wait!
                    var baselineJson = JsonSerializer.Serialize(acceptedDto, WebJson);
                    await _controlStore
                        .CompleteIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, 202, baselineJson, CancellationToken.None)
                        .ConfigureAwait(false);
                    sealedIdempotency = true;
                },
                clientWaitAborted).ConfigureAwait(false);

            // Refresh stored idempotency entry with final 200/202 projection cleanly.
            var finalJson = JsonSerializer.Serialize(resp, WebJson);
            await _controlStore
                .CompleteIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, status, finalJson, CancellationToken.None)
                .ConfigureAwait(false);
            sealedIdempotency = true;
            return (status, resp, false);
        }
        catch
        {
            if (!sealedIdempotency)
            {
                await _controlStore
                    .ReleaseFailedIdempotencyAsync(principal.TenantId, scopeKey, trimmedKey, CancellationToken.None)
                    .ConfigureAwait(false);
            }

            throw;
        }
    }

    /// <summary>Returns host protocol capabilities, storage provider, and active execution role.</summary>
    public object GetCapabilities() => new
    {
        apiVersion = "v1",
        protocolVersions = new[] { "rest-v1", "sse-v1", "grpc-v1" },
        host = "Crawler.Host",
        role = _options.Role.ToString().ToLowerInvariant(),
        workerId = _options.WorkerId,
        storageProvider = _options.StorageProviderName,
        sdkVersion = PluginPackagingOptions.DefaultSdkVersion,
        runtime = RuntimeInformation.FrameworkDescription,
        plugins = "collectible-alc",
        maxSyncWaitTimeoutMs = (int)_options.MaxSyncWaitTimeout.TotalMilliseconds,
        inlineResultMaxBytes = _options.InlineResultMaxBytes,
        authenticationEnabled = _options.EnableAuthentication,
        features = new[]
        {
            "unified-runtime",
            "idempotency-key",
            "keyset-pagination",
            "sse-last-event-id",
            "grpc-control-v1",
            "prometheus-native-metrics",
            "resource-policies",
            "cronos-plans",
            "subscriptions-ssrf-guarded",
            "dev-sessions",
        },
    };

    /// <summary>Probes backing storage health for <c>/health/ready</c>.</summary>
    public ValueTask<bool> ProbeReadinessAsync(CancellationToken ct = default) =>
        _controlStore.ProbeHealthAsync(ct);

    /// <summary>Lists all registered Spiders across formal plugin packages and in-process registrations enforcing <c>spiders:read</c>.</summary>
    public ValueTask<IReadOnlyList<SpiderSummaryDto>> ListSpidersAsync(TenantPrincipal principal, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        EnsureScope(principal, "spiders:read");
        return ListSpidersAsync(ct);
    }

    /// <summary>Lists all registered Spiders across formal plugin packages and in-process registrations.</summary>
    public async ValueTask<IReadOnlyList<SpiderSummaryDto>> ListSpidersAsync(CancellationToken ct = default)
    {
        var bySpiderId = new Dictionary<string, MutableSpiderInfo>(StringComparer.Ordinal);

        // 1. In-process compiled Spiders.
        foreach (var def in _inProcessSpiders.GetSpiders())
        {
            var entry = GetOrCreate(bySpiderId, def.SpiderId.Value, def.PackageVersion.PackageId);
            entry.ActiveVersion = def.PackageVersion.Version;
            entry.ActiveHash = def.PackageVersion.ContentHash;
            entry.State = PluginVersionState.Active.ToString();
            entry.Capabilities.UnionWith(def.Capabilities);
            entry.Versions.Add(new SpiderVersionDto(
                def.PackageVersion.PackageId,
                def.PackageVersion.Version,
                def.PackageVersion.ContentHash,
                PluginVersionState.Active.ToString(),
                _timeProvider.GetUtcNow(),
                null));
            entry.Operations = def.Operations.Select(ToOperationDto).ToList();
        }

        // 2. Formal dynamically loaded/registered plugin packages.
        if (_pluginLifecycle is not null)
        {
            var versions = await _pluginLifecycle.ListVersionsAsync(ct: ct).ConfigureAwait(false);
            var activeRoutes = await _pluginLifecycle.ListActiveRoutesAsync(ct).ConfigureAwait(false);
            var routeBySpider = activeRoutes.ToDictionary(static r => r.SpiderId.Value, StringComparer.Ordinal);

            foreach (var rec in versions)
            {
                foreach (var spiderManifest in rec.Manifest.Spiders)
                {
                    var sid = spiderManifest.Id.Value;
                    var entry = GetOrCreate(bySpiderId, sid, rec.VersionKey.PackageId);
                    entry.Capabilities.UnionWith(rec.Manifest.Capabilities);
                    entry.Versions.Add(new SpiderVersionDto(
                        rec.VersionKey.PackageId,
                        rec.VersionKey.Version,
                        rec.VersionKey.ContentHash,
                        rec.State.ToString(),
                        rec.UpdatedAtUtc,
                        rec.FailureReason));

                    if (routeBySpider.TryGetValue(sid, out var route) && route.VersionKey == rec.VersionKey)
                    {
                        entry.ActiveVersion = rec.VersionKey.Version;
                        entry.ActiveHash = rec.VersionKey.ContentHash;
                        entry.State = rec.State.ToString();

                        if (_pluginLifecycle.Loader.TryGetActiveHandle(rec.VersionKey, out var handle) && handle is not null)
                        {
                            var def = handle.Definitions.FirstOrDefault(d => d.SpiderId == spiderManifest.Id);
                            if (def is not null)
                            {
                                entry.Operations = def.Operations.Select(ToOperationDto).ToList();
                            }
                        }
                        else if (entry.Operations.Count == 0)
                        {
                            entry.Operations = spiderManifest.Operations
                                .Select(static op => new OperationDto(op, "object", "object", 1, true, IdempotencyClass.SafeIdempotent.ToString(), null))
                                .ToList();
                        }
                    }
                    else if (entry.ActiveVersion is null)
                    {
                        entry.State = rec.State.ToString();
                    }
                }
            }
        }

        return bySpiderId.Values
            .OrderBy(static s => s.SpiderId, StringComparer.Ordinal)
            .Select(static s => new SpiderSummaryDto(
                s.SpiderId,
                s.PackageId,
                s.ActiveVersion,
                s.ActiveHash,
                s.State,
                s.Capabilities.OrderBy(static c => c, StringComparer.Ordinal).ToArray(),
                s.Versions,
                s.Operations))
            .ToArray();

        static MutableSpiderInfo GetOrCreate(Dictionary<string, MutableSpiderInfo> map, string sid, string pkgId)
        {
            if (!map.TryGetValue(sid, out var info))
            {
                info = new MutableSpiderInfo(sid, pkgId);
                map[sid] = info;
            }

            return info;
        }
    }

    /// <summary>Gets public Operations and schema descriptors for <paramref name="spiderIdRaw"/> enforcing <c>spiders:read</c>.</summary>
    public ValueTask<SpiderOperationsResponseDto> GetSpiderOperationsAsync(
        TenantPrincipal principal,
        string spiderIdRaw,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        EnsureScope(principal, "spiders:read");
        return GetSpiderOperationsAsync(spiderIdRaw, ct);
    }

    /// <summary>Gets public Operations and schema descriptors for <paramref name="spiderIdRaw"/>.</summary>
    public async ValueTask<SpiderOperationsResponseDto> GetSpiderOperationsAsync(
        string spiderIdRaw,
        CancellationToken ct = default)
    {
        var spiderId = ParseSpiderId(spiderIdRaw);
        var resolved = await ResolveSpiderVersionAsync(spiderId, requestedVersion: null, ct).ConfigureAwait(false);
        return new SpiderOperationsResponseDto(
            resolved.Definition.SpiderId.Value,
            resolved.VersionKey.PackageId,
            resolved.VersionKey.Version,
            resolved.VersionKey.ContentHash,
            resolved.Definition.Operations.Where(static o => o.IsPublic).Select(ToOperationDto).ToArray());
    }

    /// <summary>Registers a validated formal Spider package artifact path confined to <see cref="ControlPlaneOptions.AllowedArtifactRoots"/> (operator-only; WP09-03).</summary>
    public async ValueTask<SpiderVersionDto> RegisterSpiderPackageAsync(
        TenantPrincipal principal,
        RegisterSpiderRequestDto request,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "spiders:manage");
        ArgumentNullException.ThrowIfNull(request);
        if (string.IsNullOrWhiteSpace(request.PackagePath))
        {
            throw new ControlPlaneValidationException("PackagePath is required.");
        }

        var validatedPath = ValidateAllowedArtifactPath(request.PackagePath);

        if (_pluginLifecycle is null)
        {
            throw new ControlPlaneServiceUnavailableException("Plugin lifecycle manager is not enabled on this host.");
        }

        try
        {
            var record = await _pluginLifecycle.RegisterVersionAsync(validatedPath, ct).ConfigureAwait(false);
            if (request.AutoLoad || request.AutoActivate)
            {
                var loadResult = await _pluginLifecycle.LoadVersionAsync(record.VersionKey, ct).ConfigureAwait(false);
                if (!loadResult.Succeeded)
                {
                    throw new ControlPlaneValidationException(
                        loadResult.ErrorMessage ?? "Package failed load self-check.",
                        "plugin_load_failed");
                }

                record = loadResult.Record;
            }

            if (request.AutoActivate)
            {
                record = await _pluginLifecycle.ActivateVersionAsync(record.VersionKey, exclusiveSwitch: false, ct)
                    .ConfigureAwait(false);
            }

            return new SpiderVersionDto(
                record.VersionKey.PackageId,
                record.VersionKey.Version,
                record.VersionKey.ContentHash,
                record.State.ToString(),
                record.UpdatedAtUtc,
                record.FailureReason);
        }
        catch (ControlPlaneException)
        {
            throw;
        }
        catch (Exception ex) when (ex is InvalidOperationException or InvalidDataException or IOException or ArgumentException)
        {
            throw new ControlPlaneValidationException(ex.Message, "plugin_registration_failed", ex);
        }
    }

    /// <summary>Activates a Spider package version and returns a queryable <see cref="ControlOperationResponseDto"/>.</summary>
    public async ValueTask<ControlOperationResponseDto> ActivateSpiderVersionAsync(
        TenantPrincipal principal,
        string spiderOrPackageId,
        string version,
        ActivateVersionRequestDto? request,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "spiders:manage");
        var record = await FindPluginRecordOrThrowAsync(spiderOrPackageId, version, request?.ContentHash, ct).ConfigureAwait(false);

        var op = await CreateOperationAsync(principal.TypedTenantId, "spider.activate", $"{record.VersionKey.PackageId}@{version}", null, ct)
            .ConfigureAwait(false);
        try
        {
            var loaded = await _pluginLifecycle!.LoadVersionAsync(record.VersionKey, ct).ConfigureAwait(false);
            if (!loaded.Succeeded)
            {
                await _controlStore.UpdateControlOperationAsync(
                    op.OperationId,
                    ControlOperationState.Failed,
                    null,
                    loaded.ErrorMessage ?? "Load failed.",
                    _timeProvider.GetUtcNow(),
                    ct).ConfigureAwait(false);
                throw new ControlPlaneConflictException(loaded.ErrorMessage ?? "Failed to load plugin version.", "plugin_load_failed");
            }

            var activated = await _pluginLifecycle.ActivateVersionAsync(
                record.VersionKey,
                request?.ExclusiveSwitch ?? false,
                ct).ConfigureAwait(false);

            var doneAt = _timeProvider.GetUtcNow();
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                ControlOperationState.Completed,
                null,
                $"Activated {activated.VersionKey} ({activated.State}).",
                doneAt,
                ct).ConfigureAwait(false);
            return ToOperationResponse((await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!);
        }
        catch (ControlPlaneException)
        {
            throw;
        }
        catch (Exception ex) when (ex is InvalidOperationException or InvalidStateTransitionException or KeyNotFoundException)
        {
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                ControlOperationState.Failed,
                null,
                SensitiveDataRedactor.SanitizeErrorSummary(ex.Message),
                _timeProvider.GetUtcNow(),
                ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(ex.Message, "plugin_lifecycle_conflict");
        }
    }

    /// <summary>Transitions a Spider package version into <see cref="PluginVersionState.Draining"/>.</summary>
    public async ValueTask<ControlOperationResponseDto> DrainSpiderVersionAsync(
        TenantPrincipal principal,
        string spiderOrPackageId,
        string version,
        string? contentHash,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "spiders:manage");
        var record = await FindPluginRecordOrThrowAsync(spiderOrPackageId, version, contentHash, ct).ConfigureAwait(false);
        var op = await CreateOperationAsync(principal.TypedTenantId, "spider.drain", $"{record.VersionKey.PackageId}@{version}", null, ct)
            .ConfigureAwait(false);

        try
        {
            var drained = await _pluginLifecycle!.DrainVersionAsync(record.VersionKey, ct).ConfigureAwait(false);
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                ControlOperationState.Completed,
                null,
                $"Draining {drained.VersionKey} ({drained.State}).",
                _timeProvider.GetUtcNow(),
                ct).ConfigureAwait(false);
            return ToOperationResponse((await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!);
        }
        catch (Exception ex) when (ex is InvalidOperationException or InvalidStateTransitionException or KeyNotFoundException)
        {
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                ControlOperationState.Failed,
                null,
                SensitiveDataRedactor.SanitizeErrorSummary(ex.Message),
                _timeProvider.GetUtcNow(),
                ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(ex.Message, "plugin_lifecycle_conflict");
        }
    }

    /// <summary>Cooperatively unloads a Spider package version.</summary>
    public async ValueTask<ControlOperationResponseDto> UnloadSpiderVersionAsync(
        TenantPrincipal principal,
        string spiderOrPackageId,
        string version,
        UnloadVersionRequestDto? request,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "spiders:manage");
        var record = await FindPluginRecordOrThrowAsync(spiderOrPackageId, version, request?.ContentHash, ct).ConfigureAwait(false);
        var op = await CreateOperationAsync(principal.TypedTenantId, "spider.unload", $"{record.VersionKey.PackageId}@{version}", null, ct)
            .ConfigureAwait(false);

        try
        {
            var unloaded = await _pluginLifecycle!.UnloadVersionAsync(
                record.VersionKey,
                request?.DeleteArtifact ?? false,
                ct).ConfigureAwait(false);
            var finalState = unloaded.Succeeded ? ControlOperationState.Completed : ControlOperationState.Failed;
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                finalState,
                null,
                unloaded.Succeeded ? $"Unloaded {unloaded.VersionKey}." : unloaded.ErrorMessage,
                _timeProvider.GetUtcNow(),
                ct).ConfigureAwait(false);

            if (!unloaded.Succeeded)
            {
                throw new ControlPlaneConflictException(unloaded.ErrorMessage ?? "Cooperative unload failed.", "plugin_unload_failed");
            }

            return ToOperationResponse((await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!);
        }
        catch (ControlPlaneException)
        {
            throw;
        }
        catch (Exception ex) when (ex is InvalidOperationException or InvalidStateTransitionException or KeyNotFoundException)
        {
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                ControlOperationState.Failed,
                null,
                SensitiveDataRedactor.SanitizeErrorSummary(ex.Message),
                _timeProvider.GetUtcNow(),
                ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(ex.Message, "plugin_lifecycle_conflict");
        }
    }

    /// <summary>
    /// Executes an ad-hoc Spider Operation through the SINGLE unified Runtime Engine (Design 09 §1):
    /// pins Spider version -> persists Run + Task + InvocationLink -> wakes worker -> waits bounded up to
    /// <c>waitTimeoutMs</c> linked to <paramref name="clientWaitAborted"/> WITHOUT cancelling durable work on disconnect!
    /// Returns HTTP 200 when completed in time, or HTTP 202 with poll URL when still running.
    /// </summary>
    public ValueTask<(int StatusCode, InvocationResponseDto Response)> InvokeOperationAsync(
        TenantPrincipal principal,
        string spiderIdRaw,
        string operationName,
        InvokeOperationRequestDto request,
        CancellationToken clientWaitAborted = default) =>
        InvokeOperationCoreAsync(principal, spiderIdRaw, operationName, request, onDurableAcceptedAsync: null, clientWaitAborted);

    private async ValueTask<(int StatusCode, InvocationResponseDto Response)> InvokeOperationCoreAsync(
        TenantPrincipal principal,
        string spiderIdRaw,
        string operationName,
        InvokeOperationRequestDto request,
        Func<InvocationResponseDto, ValueTask>? onDurableAcceptedAsync,
        CancellationToken clientWaitAborted)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "spiders:invoke");
        if (string.IsNullOrWhiteSpace(operationName))
        {
            throw new ControlPlaneValidationException("Operation name is required.");
        }

        var spiderId = ParseSpiderId(spiderIdRaw);
        var resolved = await ResolveSpiderVersionAsync(spiderId, request.Version, CancellationToken.None).ConfigureAwait(false);
        var opDescriptor = resolved.Definition.Operations
            .FirstOrDefault(o => string.Equals(o.OperationId, operationName.Trim(), StringComparison.Ordinal));
        if (opDescriptor is null)
        {
            throw new ControlPlaneNotFoundException($"Operation '{operationName}' was not found on Spider '{spiderId}'.");
        }

        if (!opDescriptor.IsPublic)
        {
            throw new ControlPlaneForbiddenException($"Operation '{operationName}' on Spider '{spiderId}' is not public.");
        }

        byte[] inputBytes = [];
        if (request.Input.HasValue && request.Input.Value.ValueKind != JsonValueKind.Undefined)
        {
            inputBytes = Encoding.UTF8.GetBytes(request.Input.Value.GetRawText());
        }

        var now = _timeProvider.GetUtcNow();
        var invocationId = new InvocationId($"inv-{Guid.NewGuid():N}");
        var runId = new RunId($"run-inv-{Guid.NewGuid():N}");
        var solutionId = new SolutionId(resolved.VersionKey.PackageId);
        var maxAttempts = request.MaxAttempts.HasValue ? Math.Clamp(request.MaxAttempts.Value, 1, 10) : 3;

        var taskSpec = new TaskSpec(
            taskKind: TaskKind.Operation,
            spiderId: spiderId,
            spiderVersionHash: resolved.VersionKey.ContentHash,
            operationId: opDescriptor.OperationId,
            inputSchemaVersion: Math.Max(1, request.InputSchemaVersion),
            inputPayloadUtf8: inputBytes,
            businessKey: request.BusinessKey,
            sourceId: string.IsNullOrWhiteSpace(request.SourceId) ? spiderId.Value : request.SourceId.Trim(),
            priority: PriorityClass.Realtime,
            dedupPolicy: DedupPolicy.None);

        // Persist Run in RunState.Created -> pin -> register producer -> submit root task -> seal -> start Running!
        // Creating in Created state eliminates any race where HostTaskWorkerService observes an empty unsealed Run
        // and finalizes it before producer registration & task submission complete.
        // Use CancellationToken.None once accepted so a mid-flight HTTP disconnect cannot leave partial state.
        var createdRun = await _frontierStore.CreateRunAsync(
            new CreateRunRequest(
                principal.TypedTenantId,
                solutionId,
                spiderId,
                resolved.VersionKey,
                IdempotencyKey: $"invoke:{invocationId.Value}",
                IsContinuous: false),
            explicitRunId: runId,
            startImmediately: false,
            ct: CancellationToken.None).ConfigureAwait(false);

        if (_pluginLifecycle is not null && resolved.IsPluginPackage)
        {
            await _pluginLifecycle.PinRunAsync(createdRun.RunId, resolved.VersionKey, PluginPinStatus.Active, CancellationToken.None)
                .ConfigureAwait(false);
        }

        await _frontierStore.RegisterProducerAsync(createdRun.RunId, "invoke", generation: 1, CancellationToken.None)
            .ConfigureAwait(false);

        var submitResults = await _frontierStore.SubmitAsync(
            createdRun.RunId,
            new PartitionId(0),
            [new TaskSubmissionItem(taskSpec, MaxAttempts: maxAttempts)],
            CancellationToken.None).ConfigureAwait(false);

        var taskId = submitResults[0].TaskId
            ?? throw new InvalidOperationException("Failed to admit invocation task into Frontier.");

        await _frontierStore.SealProducerAsync(createdRun.RunId, "invoke", generation: 1, CancellationToken.None)
            .ConfigureAwait(false);

        var link = new InvocationLink(
            invocationId,
            principal.TypedTenantId,
            spiderId,
            resolved.VersionKey.Version,
            resolved.VersionKey.ContentHash,
            opDescriptor.OperationId,
            createdRun.RunId,
            taskId,
            request.BusinessKey,
            now);

        await _controlStore.SaveInvocationLinkAsync(link, CancellationToken.None).ConfigureAwait(false);

        // Atomically transition Run Created -> Running now that producer, task, and invocation link are durable!
        _ = await _frontierStore.ResumeRunAsync(createdRun.RunId, createdRun.Revision, CancellationToken.None)
            .ConfigureAwait(false);

        // Seal Idempotency-Key BEFORE bounded sync wait so concurrent duplicate /invoke callers never get 409 idempotency_in_progress (WP09-06)!
        if (onDurableAcceptedAsync is not null)
        {
            var acceptedProjection = await BuildAuthoritativeInvocationResponseAsync(link, CancellationToken.None).ConfigureAwait(false);
            await onDurableAcceptedAsync(acceptedProjection).ConfigureAwait(false);
        }

        await EmitRunEventInternalAsync(
            createdRun.RunId,
            principal.TypedTenantId,
            "run.created",
            new { runId = createdRun.RunId.Value, invocationId = invocationId.Value, spiderId = spiderId.Value, version = resolved.VersionKey.Version },
            CancellationToken.None).ConfigureAwait(false);

        // Register completion waiter BEFORE signalling worker to eliminate any lost-wakeup race!
        var requestedWait = request.WaitTimeoutMs.HasValue
            ? TimeSpan.FromMilliseconds(Math.Max(0, request.WaitTimeoutMs.Value))
            : _options.DefaultSyncWaitTimeout;
        var boundedWait = requestedWait > _options.MaxSyncWaitTimeout ? _options.MaxSyncWaitTimeout : requestedWait;

        using var waiter = _eventHub.RegisterTaskTerminalWaiter(taskId);
        _eventHub.SignalWorkerWakeup();

        if (boundedWait > TimeSpan.Zero && !clientWaitAborted.IsCancellationRequested)
        {
            // Poll durable DB in bounded 150ms slices while awaiting in-process waiter so BOTH single-node (<1ms)
            // AND split-role (--role api + remote --role worker, <=150ms) complete promptly (WP09-08)!
            var deadlineUtc = _timeProvider.GetUtcNow().Add(boundedWait);
            var pollSlice = TimeSpan.FromMilliseconds(150);

            while (!clientWaitAborted.IsCancellationRequested)
            {
                var currentTask = await _controlStore.GetTaskViewAsync(taskId, CancellationToken.None).ConfigureAwait(false);
                if (currentTask is not null && TaskStateMachine.IsTerminal(currentTask.State))
                {
                    break;
                }

                var remaining = deadlineUtc - _timeProvider.GetUtcNow();
                if (remaining <= TimeSpan.Zero)
                {
                    break;
                }

                var slice = remaining < pollSlice ? remaining : pollSlice;
                using var sliceCts = CancellationTokenSource.CreateLinkedTokenSource(clientWaitAborted);
                sliceCts.CancelAfter(slice);
                try
                {
                    await waiter.Task.WaitAsync(sliceCts.Token).ConfigureAwait(false);
                    break;
                }
                catch (OperationCanceledException) when (clientWaitAborted.IsCancellationRequested)
                {
                    // HTTP client disconnected: NEVER cancel the durable Run/Task!
                    break;
                }
                catch (OperationCanceledException)
                {
                    // Slice elapsed -> re-check durable task state in case a remote --role worker completed it.
                }
            }
        }

        // Derive authoritative live projection from Run + Task + Result + Attempt.
        var projection = await BuildAuthoritativeInvocationResponseAsync(link, CancellationToken.None).ConfigureAwait(false);
        var statusCode = projection.Completed ? 200 : 202;
        return (statusCode, projection);
    }

    /// <summary>Gets live authoritative invocation state derived strictly from Run + Task + Result + Attempt.</summary>
    public async ValueTask<InvocationResponseDto> GetInvocationAsync(
        TenantPrincipal principal,
        string invocationIdRaw,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        EnsureScope(principal, "spiders:invoke", "runs:read");
        if (!InvocationId.TryParse(invocationIdRaw, out var invocationId))
        {
            throw new ControlPlaneValidationException($"Invalid invocationId '{invocationIdRaw}'.");
        }

        var link = await _controlStore.GetInvocationLinkAsync(invocationId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Invocation '{invocationId}' was not found.");

        EnsureTenantAccess(principal, link.TenantId);
        return await BuildAuthoritativeInvocationResponseAsync(link, ct).ConfigureAwait(false);
    }

    /// <summary>Creates a new durable Run pinned to a Spider version and optional initial tasks.</summary>
    public async ValueTask<RunResponseDto> CreateRunAsync(
        TenantPrincipal principal,
        CreateRunRequestDto request,
        string? idempotencyKey,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "runs:write");

        var spiderId = ParseSpiderId(request.SpiderId);
        var resolved = await ResolveSpiderVersionAsync(spiderId, request.Version, ct).ConfigureAwait(false);
        var solutionId = string.IsNullOrWhiteSpace(request.SolutionId)
            ? new SolutionId(resolved.VersionKey.PackageId)
            : ParseSolutionId(request.SolutionId);

        var runId = new RunId($"run-{Guid.NewGuid():N}");
        var producerId = string.IsNullOrWhiteSpace(request.ProducerId) ? "api-ingress" : request.ProducerId.Trim();
        var runIdemKey = string.IsNullOrWhiteSpace(idempotencyKey)
            ? $"run:{runId.Value}"
            : $"tenant:{principal.TenantId}:run:{idempotencyKey.Trim()}";

        var initialSpecs = request.InitialTasks is { Count: > 0 }
            ? request.InitialTasks.Select(t => BuildTaskSpecFromDto(t, spiderId, resolved.VersionKey.ContentHash)).ToArray()
            : null;
        if (initialSpecs is { Length: > 0 })
        {
            EnsureTaskSpecsPublicOperations(resolved, initialSpecs);
        }

        var created = await _frontierStore.CreateRunAsync(
            new CreateRunRequest(
                principal.TypedTenantId,
                solutionId,
                spiderId,
                resolved.VersionKey,
                runIdemKey,
                request.IsContinuous,
                initialSpecs),
            explicitRunId: runId,
            startImmediately: false,
            ct: ct).ConfigureAwait(false);

        if (_pluginLifecycle is not null && resolved.IsPluginPackage)
        {
            await _pluginLifecycle.PinRunAsync(created.RunId, resolved.VersionKey, PluginPinStatus.Active, ct)
                .ConfigureAwait(false);
        }

        if (!request.IsContinuous)
        {
            await _frontierStore.RegisterProducerAsync(created.RunId, producerId, 1, ct).ConfigureAwait(false);
            if (request.Seal)
            {
                await _frontierStore.SealProducerAsync(created.RunId, producerId, 1, ct).ConfigureAwait(false);
            }
        }

        // Atomically start Run (Created -> Running) only AFTER plugin pin and producer registration are durable!
        created = await _frontierStore.ResumeRunAsync(created.RunId, created.Revision, ct).ConfigureAwait(false);
        if (!request.IsContinuous && request.Seal)
        {
            await _frontierStore.TryFinalizeRunAsync(created.RunId, ct).ConfigureAwait(false);
        }

        await EmitRunEventInternalAsync(
            created.RunId,
            principal.TypedTenantId,
            "run.created",
            new
            {
                runId = created.RunId.Value,
                spiderId = spiderId.Value,
                version = resolved.VersionKey.Version,
                initialTaskCount = initialSpecs?.Length ?? 0,
                sealedProducer = request.Seal,
            },
            ct).ConfigureAwait(false);

        if (initialSpecs is { Length: > 0 })
        {
            _eventHub.SignalWorkerWakeup();
        }

        var view = await _controlStore.GetRunViewAsync(created.RunId, ct).ConfigureAwait(false);
        return view is not null
            ? ToRunResponse(view)
            : new RunResponseDto(
                created.RunId.Value,
                created.TenantId.Value,
                created.SolutionId.Value,
                created.SpiderId.Value,
                created.PackageVersion.PackageId,
                created.PackageVersion.Version,
                created.PackageVersion.ContentHash,
                created.State.ToString(),
                null,
                created.Revision.Value,
                created.IsContinuous,
                created.CreatedAtUtc,
                created.StartedAtUtc,
                created.CompletedAtUtc,
                created.CreatedAtUtc);
    }

    /// <summary>Gets authoritative Run metadata enforcing tenant isolation.</summary>
    public async ValueTask<RunResponseDto> GetRunAsync(
        TenantPrincipal principal,
        string runIdRaw,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        // Also ensure GracefulDrain convergence check via IFrontierStore.GetRunAsync.
        var liveRun = await _frontierStore.GetRunAsync(run.RunId, ct).ConfigureAwait(false);
        if (liveRun is not null && liveRun.State != run.State)
        {
            run = (await _controlStore.GetRunViewAsync(run.RunId, ct).ConfigureAwait(false)) ?? run;
        }

        return ToRunResponse(run);
    }

    /// <summary>Gets honest authoritative Run progress counters without fabricated percentages.</summary>
    public async ValueTask<RunProgressResponseDto> GetRunProgressAsync(
        TenantPrincipal principal,
        string runIdRaw,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var snap = await _frontierStore.GetProgressAsync(run.RunId, ct).ConfigureAwait(false);
        return new RunProgressResponseDto(
            run.RunId.Value,
            run.State.ToString(),
            run.Revision.Value,
            snap.Discovered,
            snap.Admitted,
            snap.Duplicate,
            snap.Blocked,
            snap.Ready,
            snap.Leased,
            snap.Active,
            snap.RetryWait,
            snap.Succeeded,
            snap.Dead,
            snap.Cancelled,
            snap.Unexpanded,
            snap.TransferPending,
            snap.OldestReadyAtUtc,
            snap.AllProducersSealed);
    }

    /// <summary>Dynamically submits a batch of tasks into an active Run with optional producer seal.</summary>
    public async ValueTask<SubmitRunTasksResponseDto> SubmitRunTasksAsync(
        TenantPrincipal principal,
        string runIdRaw,
        SubmitRunTasksRequestDto request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "runs:write");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
        {
            throw new ControlPlaneConflictException($"Run '{run.RunId}' is in state '{run.State}' and cannot accept tasks.", "run_not_accepting");
        }

        var producerId = string.IsNullOrWhiteSpace(request.ProducerId) ? "api-ingress" : request.ProducerId.Trim();
        var acks = new List<TaskSubmissionAckDto>();
        var accepted = 0;
        var duplicates = 0;
        var rejected = 0;

        if (request.Tasks is { Count: > 0 })
        {
            var resolved = await ResolveSpiderVersionAsync(run.SpiderId, run.SpiderVersion, ct).ConfigureAwait(false);
            var items = new TaskSubmissionItem[request.Tasks.Count];
            var specs = new TaskSpec[request.Tasks.Count];
            for (var i = 0; i < request.Tasks.Count; i++)
            {
                var dto = request.Tasks[i];
                var spec = BuildTaskSpecFromDto(dto, run.SpiderId, run.PackageContentHash);
                specs[i] = spec;
                var maxAttempts = dto.MaxAttempts.HasValue ? Math.Clamp(dto.MaxAttempts.Value, 1, 10) : 3;
                items[i] = new TaskSubmissionItem(spec, MaxAttempts: maxAttempts);
            }

            EnsureTaskSpecsPublicOperations(resolved, specs);

            var results = await _frontierStore.SubmitAsync(run.RunId, new PartitionId(0), items, ct).ConfigureAwait(false);
            foreach (var r in results)
            {
                if (r.Accepted)
                {
                    accepted++;
                }
                else if (r.IsDuplicate)
                {
                    duplicates++;
                }
                else
                {
                    rejected++;
                }

                acks.Add(new TaskSubmissionAckDto(
                    r.TaskId?.Value.ToString(CultureInfo.InvariantCulture),
                    r.Status.ToString(),
                    r.Accepted,
                    r.IsDuplicate,
                    r.RejectionReason));
            }
        }

        var sealedProducer = false;
        if (request.Seal && !run.IsContinuous)
        {
            await _frontierStore.RegisterProducerAsync(run.RunId, producerId, 1, ct).ConfigureAwait(false);
            await _frontierStore.SealProducerAsync(run.RunId, producerId, 1, ct).ConfigureAwait(false);
            sealedProducer = true;
            await _frontierStore.TryFinalizeRunAsync(run.RunId, ct).ConfigureAwait(false);
        }

        await EmitRunEventInternalAsync(
            run.RunId,
            run.TenantId,
            "tasks.submitted",
            new { runId = run.RunId.Value, accepted, duplicates, rejected, sealedProducer },
            ct).ConfigureAwait(false);

        if (accepted > 0)
        {
            _eventHub.SignalWorkerWakeup();
        }

        return new SubmitRunTasksResponseDto(run.RunId.Value, accepted, duplicates, rejected, sealedProducer, acks);
    }

    /// <summary>Queries tasks for a Run with BusinessKey/Source/Operation/State filters and keyset cursor pagination.</summary>
    public async ValueTask<PagedResponseDto<TaskResponseDto>> QueryRunTasksAsync(
        TenantPrincipal principal,
        string runIdRaw,
        string? businessKey,
        string? sourceId,
        string? operationName,
        string? stateRaw,
        string? cursorRaw,
        int limit,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var state = ParseOptionalTaskState(stateRaw);
        var afterTaskId = ParseOptionalTaskCursor(cursorRaw);

        var page = await _controlStore.QueryTasksAsync(
            new ControlTaskQueryFilter(
                TenantId: run.TenantId,
                RunId: run.RunId,
                BusinessKey: businessKey,
                SourceId: sourceId,
                OperationName: operationName,
                State: state,
                AfterTaskId: afterTaskId,
                Limit: Math.Clamp(limit, 1, 500)),
            ct).ConfigureAwait(false);

        return new PagedResponseDto<TaskResponseDto>(
            page.Items.Select(ToTaskResponse).ToArray(),
            page.NextCursor,
            page.HasMore);
    }

    /// <summary>Queries persisted results for a Run with Task/BusinessKey/Source/Operation filters and keyset cursor pagination.</summary>
    public async ValueTask<PagedResponseDto<ResultResponseDto>> QueryRunResultsAsync(
        TenantPrincipal principal,
        string runIdRaw,
        string? taskIdRaw,
        string? businessKey,
        string? sourceId,
        string? operationName,
        string? cursorRaw,
        int limit,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var taskId = ParseOptionalTaskCursor(taskIdRaw);
        long? afterSeq = null;
        if (!string.IsNullOrWhiteSpace(cursorRaw))
        {
            if (!long.TryParse(cursorRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) || parsed < 0)
            {
                throw new ControlPlaneValidationException($"Invalid result cursor '{cursorRaw}'.");
            }

            afterSeq = parsed;
        }

        var page = await _controlStore.QueryResultsAsync(
            new ControlResultQueryFilter(
                TenantId: run.TenantId,
                RunId: run.RunId,
                TaskId: taskId,
                BusinessKey: businessKey,
                SourceId: sourceId,
                OperationName: operationName,
                AfterSequence: afterSeq,
                Limit: Math.Clamp(limit, 1, 500)),
            ct).ConfigureAwait(false);

        return new PagedResponseDto<ResultResponseDto>(
            page.Items.Select(ToResultResponse).ToArray(),
            page.NextCursor,
            page.HasMore);
    }

    /// <summary>Gets a single persisted result by ID (authorized endpoint for large-result references).</summary>
    public async ValueTask<ResultResponseDto> GetResultByIdAsync(
        TenantPrincipal principal,
        string resultIdRaw,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read", "spiders:invoke");
        if (!long.TryParse(resultIdRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var seq) || seq <= 0)
        {
            throw new ControlPlaneValidationException($"Invalid resultId '{resultIdRaw}'.");
        }

        var result = await _controlStore.GetResultByIdAsync(seq, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Result '{resultIdRaw}' was not found.");

        EnsureTenantAccess(principal, result.TenantId);
        return ToResultResponse(result);
    }

    /// <summary>Queries immutable historical Attempts for <paramref name="taskIdRaw"/> enforcing tenant isolation.</summary>
    public async ValueTask<IReadOnlyList<TaskAttemptResponseDto>> GetTaskAttemptsAsync(
        TenantPrincipal principal,
        string taskIdRaw,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read");
        var taskId = ParseTaskId(taskIdRaw);
        var task = await _controlStore.GetTaskViewAsync(taskId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Task '{taskId}' was not found.");

        EnsureTenantAccess(principal, task.TenantId);
        var attempts = await _controlStore.QueryTaskAttemptsAsync(taskId, ct).ConfigureAwait(false);
        return attempts.Select(ToAttemptResponse).ToArray();
    }

    /// <summary>Initiates durable Pause with optimistic revision fencing and async <see cref="ControlOperationRecord"/>.</summary>
    public async ValueTask<ControlOperationResponseDto> PauseRunAsync(
        TenantPrincipal principal,
        string runIdRaw,
        PauseRunRequestDto? request,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:control", "runs:write");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var mode = ParsePauseMode(request?.Mode);
        var expectedRev = request?.ExpectedRevision.HasValue == true
            ? new PolicyRevision(request.ExpectedRevision.Value)
            : run.Revision;

        var op = await CreateOperationAsync(principal.TypedTenantId, "run.pause", run.RunId.Value, expectedRev.Value, ct)
            .ConfigureAwait(false);

        try
        {
            var updated = await _frontierStore.PauseRunAsync(run.RunId, mode, expectedRev, ct).ConfigureAwait(false);
            var converged = updated.State == RunState.Paused;
            var opState = converged ? ControlOperationState.Completed : ControlOperationState.Running;
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                opState,
                updated.Revision.Value,
                converged
                    ? $"Run paused ({mode}) at revision {updated.Revision.Value}."
                    : $"Pause barrier accepted ({mode}, state={updated.State}) at revision {updated.Revision.Value}; draining active leases.",
                converged ? _timeProvider.GetUtcNow() : null,
                ct).ConfigureAwait(false);

            await EmitRunEventInternalAsync(
                run.RunId,
                run.TenantId,
                converged ? "run.paused" : "run.pausing",
                new { runId = run.RunId.Value, mode = mode.ToString(), state = updated.State.ToString(), revision = updated.Revision.Value, operationId = op.OperationId },
                ct).ConfigureAwait(false);

            return ToOperationResponse((await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!);
        }
        catch (PolicyRevisionMismatchException revEx)
        {
            await MarkOperationFailedAsync(op.OperationId, revEx.Message, ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(revEx.Message, "revision_mismatch");
        }
        catch (InvalidStateTransitionException transEx)
        {
            await MarkOperationFailedAsync(op.OperationId, transEx.Message, ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(transEx.Message, "invalid_state_transition");
        }
    }

    /// <summary>Resumes a paused Run under an incremented revision and returns its <see cref="ControlOperationResponseDto"/>.</summary>
    public async ValueTask<ControlOperationResponseDto> ResumeRunAsync(
        TenantPrincipal principal,
        string runIdRaw,
        RevisionControlRequestDto? request,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:control", "runs:write");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var expectedRev = request?.ExpectedRevision.HasValue == true
            ? new PolicyRevision(request.ExpectedRevision.Value)
            : run.Revision;

        var op = await CreateOperationAsync(principal.TypedTenantId, "run.resume", run.RunId.Value, expectedRev.Value, ct)
            .ConfigureAwait(false);

        try
        {
            var updated = await _frontierStore.ResumeRunAsync(run.RunId, expectedRev, ct).ConfigureAwait(false);
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                ControlOperationState.Completed,
                updated.Revision.Value,
                $"Run resumed at revision {updated.Revision.Value}.",
                _timeProvider.GetUtcNow(),
                ct).ConfigureAwait(false);

            await EmitRunEventInternalAsync(
                run.RunId,
                run.TenantId,
                "run.resumed",
                new { runId = run.RunId.Value, state = updated.State.ToString(), revision = updated.Revision.Value, operationId = op.OperationId },
                ct).ConfigureAwait(false);

            _eventHub.SignalWorkerWakeup();
            return ToOperationResponse((await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!);
        }
        catch (PolicyRevisionMismatchException revEx)
        {
            await MarkOperationFailedAsync(op.OperationId, revEx.Message, ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(revEx.Message, "revision_mismatch");
        }
        catch (InvalidStateTransitionException transEx)
        {
            await MarkOperationFailedAsync(op.OperationId, transEx.Message, ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(transEx.Message, "invalid_state_transition");
        }
    }

    /// <summary>Cancels a Run with hard revision fencing without deleting already committed results.</summary>
    public async ValueTask<ControlOperationResponseDto> CancelRunAsync(
        TenantPrincipal principal,
        string runIdRaw,
        RevisionControlRequestDto? request,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:control", "runs:write");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var expectedRev = request?.ExpectedRevision.HasValue == true
            ? new PolicyRevision(request.ExpectedRevision.Value)
            : run.Revision;

        var op = await CreateOperationAsync(principal.TypedTenantId, "run.cancel", run.RunId.Value, expectedRev.Value, ct)
            .ConfigureAwait(false);

        try
        {
            var updated = await _frontierStore.CancelRunAsync(run.RunId, expectedRev, ct).ConfigureAwait(false);
            var converged = updated.State == RunState.Cancelled;
            await _controlStore.UpdateControlOperationAsync(
                op.OperationId,
                converged ? ControlOperationState.Completed : ControlOperationState.Running,
                updated.Revision.Value,
                $"Run cancel applied (state={updated.State}) at revision {updated.Revision.Value}.",
                converged ? _timeProvider.GetUtcNow() : null,
                ct).ConfigureAwait(false);

            await EmitRunEventInternalAsync(
                run.RunId,
                run.TenantId,
                converged ? "run.cancelled" : "run.cancelling",
                new { runId = run.RunId.Value, state = updated.State.ToString(), revision = updated.Revision.Value, operationId = op.OperationId },
                ct).ConfigureAwait(false);

            return ToOperationResponse((await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!);
        }
        catch (PolicyRevisionMismatchException revEx)
        {
            await MarkOperationFailedAsync(op.OperationId, revEx.Message, ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(revEx.Message, "revision_mismatch");
        }
        catch (InvalidStateTransitionException transEx)
        {
            await MarkOperationFailedAsync(op.OperationId, transEx.Message, ct).ConfigureAwait(false);
            throw new ControlPlaneConflictException(transEx.Message, "invalid_state_transition");
        }
    }

    /// <summary>Replays a failed/dead task preserving immutable attempt history and waking workers.</summary>
    public async ValueTask<ReplayTaskResponseDto> ReplayTaskAsync(
        TenantPrincipal principal,
        string taskIdRaw,
        ReplayTaskRequestDto? request,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:control", "runs:write");
        var taskId = ParseTaskId(taskIdRaw);
        var task = await _controlStore.GetTaskViewAsync(taskId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Task '{taskId}' was not found.");

        EnsureTenantAccess(principal, task.TenantId);
        var addAttempts = Math.Clamp(request?.AdditionalAttempts ?? 1, 1, 10);
        var result = await _frontierStore.ReplayTaskAsync(taskId, addAttempts, request?.AuditReason, ct).ConfigureAwait(false);

        if (!result.Replayed)
        {
            throw new ControlPlaneConflictException(result.RejectionReason ?? "Task cannot be replayed.", "replay_rejected");
        }

        await EmitRunEventInternalAsync(
            task.RunId,
            task.TenantId,
            "task.replayed",
            new { runId = task.RunId.Value, taskId = taskId.Value.ToString(CultureInfo.InvariantCulture), newMaxAttempts = result.NewMaxAttempts },
            ct).ConfigureAwait(false);

        _eventHub.SignalWorkerWakeup();

        return new ReplayTaskResponseDto(
            result.TaskId.Value.ToString(CultureInfo.InvariantCulture),
            result.Replayed,
            result.ResultingState.ToString(),
            result.NewMaxAttempts,
            result.RejectionReason);
    }

    /// <summary>Gets configured resource policies and live occupancy snapshots for <paramref name="scopeRaw"/>/<paramref name="scopeId"/>.</summary>
    public async ValueTask<ResourcePoliciesResponseDto> GetResourcePoliciesAsync(
        TenantPrincipal principal,
        string scopeRaw,
        string scopeId,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "policies:read");
        var scopeKind = ParseResourceScopeKind(scopeRaw);
        var normalizedId = ResourceScopeKey.NormalizeScopeId(scopeKind, scopeId);
        await EnsureResourcePolicyAccessAsync(principal, scopeKind, normalizedId, ct).ConfigureAwait(false);

        var catalogVersion = await _quotaAuthority.GetPolicyCatalogVersionAsync(ct).ConfigureAwait(false);
        var configured = await _quotaAuthority.ListPoliciesAsync(scopeKind, ct).ConfigureAwait(false);
        var matching = configured
            .Where(p => string.Equals(p.ScopeId, normalizedId, StringComparison.Ordinal))
            .OrderBy(static p => (int)p.ResourceKind)
            .ToList();

        var snapshots = new List<ResourcePolicySnapshotDto>(matching.Count);
        foreach (var policy in matching)
        {
            var snap = await _quotaAuthority.GetScopeSnapshotAsync(scopeKind, normalizedId, policy.ResourceKind, ct)
                .ConfigureAwait(false);
            snapshots.Add(ToResourcePolicySnapshotDto(policy, snap));
        }

        return new ResourcePoliciesResponseDto(scopeKind.ToString(), normalizedId, catalogVersion, snapshots);
    }

    /// <summary>Patches a versioned resource policy wired directly to <see cref="IQuotaGrantAuthority"/> (operator-only; WP09-04).</summary>
    public async ValueTask<ResourcePolicySnapshotDto> PatchResourcePolicyAsync(
        TenantPrincipal principal,
        string scopeRaw,
        string scopeId,
        PatchResourcePolicyRequestDto request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        RequireOperator(principal);
        EnsureScope(principal, "policies:write");
        var scopeKind = ParseResourceScopeKind(scopeRaw);
        var normalizedId = ResourceScopeKey.NormalizeScopeId(scopeKind, scopeId);
        await EnsureResourcePolicyAccessAsync(principal, scopeKind, normalizedId, ct).ConfigureAwait(false);

        var resourceKind = ParseResourceKind(request.ResourceKind);
        if (request.Limit < 0 || request.BurstCapacity < 0)
        {
            throw new ControlPlaneValidationException("Limit and BurstCapacity must be non-negative.");
        }

        var existing = await _quotaAuthority.GetPolicyAsync(scopeKind, normalizedId, resourceKind, ct).ConfigureAwait(false);
        if (request.ExpectedRevision.HasValue && existing is not null && existing.Revision.Value != request.ExpectedRevision.Value)
        {
            throw new ControlPlaneConflictException(
                $"Resource policy revision mismatch for {scopeKind}/{normalizedId}/{resourceKind}: expected {request.ExpectedRevision.Value}, actual {existing.Revision.Value}.",
                "revision_mismatch");
        }

        var nextRevision = existing is not null
            ? existing.Revision.Next()
            : new PolicyRevision((request.ExpectedRevision ?? 0) + 1);

        try
        {
            var updated = await _quotaAuthority.UpdatePolicyAsync(
                new ResourcePolicy(
                    scopeKind,
                    normalizedId,
                    resourceKind,
                    request.Limit,
                    request.BurstCapacity,
                    request.WindowSeconds,
                    nextRevision),
                ct).ConfigureAwait(false);

            var snap = await _quotaAuthority.GetScopeSnapshotAsync(scopeKind, normalizedId, resourceKind, ct)
                .ConfigureAwait(false);
            return ToResourcePolicySnapshotDto(updated, snap);
        }
        catch (InvalidOperationException ex)
        {
            throw new ControlPlaneConflictException(ex.Message, "policy_update_conflict");
        }
        catch (ArgumentException ex)
        {
            throw new ControlPlaneValidationException(ex.Message);
        }
    }

    /// <summary>Creates a durable schedule plan validated by <see cref="ITriggerEngine"/> with atomic insert-only collision fencing (WP09-02).</summary>
    public async ValueTask<PlanResponseDto> CreatePlanAsync(
        TenantPrincipal principal,
        CreatePlanRequestDto request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "plans:write");

        var spiderId = ParseSpiderId(request.SpiderId);
        var resolved = await ResolveSpiderVersionAsync(spiderId, request.Version, ct).ConfigureAwait(false);
        var planId = string.IsNullOrWhiteSpace(request.PlanId)
            ? new PlanId($"plan-{Guid.NewGuid():N}")
            : ParsePlanId(request.PlanId);

        string? entryOp = null;
        if (!string.IsNullOrWhiteSpace(request.OperationName))
        {
            entryOp = EnsurePublicOperation(resolved, request.OperationName);
        }
        else
        {
            entryOp = resolved.Definition.Operations.FirstOrDefault(static o => o.IsPublic)?.OperationId;
        }

        string? entryInputJson = request.Input.HasValue && request.Input.Value.ValueKind != JsonValueKind.Undefined
            ? request.Input.Value.GetRawText()
            : null;

        var scheduleKind = ParseScheduleKind(request.ScheduleKind);
        var misfire = ParseMisfirePolicy(request.MisfirePolicy);
        var overlap = ParseOverlapPolicy(request.OverlapPolicy);
        var interval = request.IntervalSeconds.HasValue ? TimeSpan.FromSeconds(request.IntervalSeconds.Value) : (TimeSpan?)null;

        var draft = new SchedulePlan(
            PlanId: planId,
            TenantId: principal.TypedTenantId,
            SpiderId: spiderId,
            CronExpression: request.CronExpression,
            Interval: interval,
            TimeZoneId: string.IsNullOrWhiteSpace(request.TimeZoneId) ? "UTC" : request.TimeZoneId.Trim(),
            Enabled: request.Enabled,
            MisfirePolicy: misfire,
            OverlapPolicy: overlap,
            MaxCatchUpCount: Math.Max(1, request.MaxCatchUpCount),
            Revision: new PolicyRevision(1),
            ScheduleKind: scheduleKind,
            SolutionId: string.IsNullOrWhiteSpace(request.SolutionId) ? new SolutionId(resolved.VersionKey.PackageId) : ParseSolutionId(request.SolutionId),
            SpiderVersionHash: resolved.VersionKey.ContentHash,
            PackageId: resolved.VersionKey.PackageId,
            PackageVersion: resolved.VersionKey.Version,
            OneShotAtUtc: request.OneShotAtUtc,
            EntryOperationName: entryOp,
            EntryInputJson: entryInputJson);

        try
        {
            var nextFire = draft.Enabled ? _triggerEngine.ComputeNextFireUtc(draft, _timeProvider.GetUtcNow()) : null;
            var saved = await _triggerEngine.TryCreatePlanAsync(draft with { NextFireUtc = nextFire }, ct).ConfigureAwait(false);
            if (saved is null)
            {
                throw new ControlPlaneConflictException($"Plan '{planId}' already exists.", "plan_already_exists");
            }

            return ToPlanResponse(saved);
        }
        catch (ControlPlaneException)
        {
            throw;
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            throw new ControlPlaneValidationException(ex.Message, "invalid_schedule_plan", ex);
        }
    }

    /// <summary>Gets a durable schedule plan enforcing tenant isolation.</summary>
    public async ValueTask<PlanResponseDto> GetPlanAsync(
        TenantPrincipal principal,
        string planIdRaw,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "plans:read");
        var planId = ParsePlanId(planIdRaw);
        var plan = await _planStore.GetPlanAsync(planId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Plan '{planId}' was not found.");

        EnsureTenantAccess(principal, plan.TenantId);
        return ToPlanResponse(plan);
    }

    /// <summary>Patches a durable schedule plan with revision fencing and Cronos re-evaluation.</summary>
    public async ValueTask<PlanResponseDto> PatchPlanAsync(
        TenantPrincipal principal,
        string planIdRaw,
        PatchPlanRequestDto request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "plans:write");
        var planId = ParsePlanId(planIdRaw);
        var existing = await _planStore.GetPlanAsync(planId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Plan '{planId}' was not found.");

        EnsureTenantAccess(principal, existing.TenantId);
        if (request.ExpectedRevision.HasValue && existing.Revision.Value != request.ExpectedRevision.Value)
        {
            throw new ControlPlaneConflictException(
                $"Plan '{planId}' revision mismatch: expected {request.ExpectedRevision.Value}, actual {existing.Revision.Value}.",
                "revision_mismatch");
        }

        var validatedEntryOp = existing.EntryOperationName;
        if (!string.IsNullOrWhiteSpace(request.OperationName))
        {
            var resolved = await ResolveSpiderVersionAsync(existing.SpiderId, existing.PackageVersion, ct).ConfigureAwait(false);
            validatedEntryOp = EnsurePublicOperation(resolved, request.OperationName);
        }

        var updatedDraft = existing with
        {
            CronExpression = request.CronExpression ?? existing.CronExpression,
            Interval = request.IntervalSeconds.HasValue ? TimeSpan.FromSeconds(request.IntervalSeconds.Value) : existing.Interval,
            TimeZoneId = request.TimeZoneId ?? existing.TimeZoneId,
            Enabled = request.Enabled ?? existing.Enabled,
            MisfirePolicy = string.IsNullOrWhiteSpace(request.MisfirePolicy) ? existing.MisfirePolicy : ParseMisfirePolicy(request.MisfirePolicy),
            OverlapPolicy = string.IsNullOrWhiteSpace(request.OverlapPolicy) ? existing.OverlapPolicy : ParseOverlapPolicy(request.OverlapPolicy),
            MaxCatchUpCount = request.MaxCatchUpCount.HasValue ? Math.Max(1, request.MaxCatchUpCount.Value) : existing.MaxCatchUpCount,
            Revision = existing.Revision.Next(),
            EntryOperationName = validatedEntryOp,
            EntryInputJson = request.Input.HasValue && request.Input.Value.ValueKind != JsonValueKind.Undefined
                ? request.Input.Value.GetRawText()
                : existing.EntryInputJson,
        };

        try
        {
            var nextFire = updatedDraft.Enabled
                ? _triggerEngine.ComputeNextFireUtc(updatedDraft, _timeProvider.GetUtcNow())
                : null;
            var saved = await _triggerEngine.UpsertPlanAsync(updatedDraft with { NextFireUtc = nextFire }, ct)
                .ConfigureAwait(false);
            return ToPlanResponse(saved);
        }
        catch (UnauthorizedAccessException ex)
        {
            throw new ControlPlaneForbiddenException(ex.Message);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            throw new ControlPlaneValidationException(ex.Message, "invalid_schedule_plan", ex);
        }
        catch (InvalidOperationException ex)
        {
            throw new ControlPlaneConflictException(ex.Message, "plan_revision_conflict");
        }
    }

    /// <summary>
    /// Creates a tenant-scoped event subscription, validating Webhook URLs strictly through <see cref="SsrfValidator"/>
    /// to reject internal metadata/private-network SSRF targets (TECHNICAL-SPEC.md §13.3, R12).
    /// </summary>
    public async ValueTask<SubscriptionResponseDto> CreateSubscriptionAsync(
        TenantPrincipal principal,
        CreateSubscriptionRequestDto request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "subscriptions:write");

        var targetKind = ParseSubscriptionTargetKind(request.TargetKind);
        if (string.IsNullOrWhiteSpace(request.TargetAddress))
        {
            throw new ControlPlaneValidationException("TargetAddress is required.");
        }

        var trimmedTarget = request.TargetAddress.Trim();
        if (targetKind == SubscriptionTargetKind.Webhook)
        {
            if (!Uri.TryCreate(trimmedTarget, UriKind.Absolute, out var webhookUri))
            {
                throw new ControlPlaneValidationException("Webhook targetAddress must be a valid absolute HTTP(S) URI.", "invalid_webhook_uri");
            }

            try
            {
                _webhookSsrfValidator.ValidateUri(webhookUri);
            }
            catch (HttpTransportException ssrfEx)
            {
                throw new ControlPlaneValidationException(
                    $"Webhook target blocked by SSRF policy: {ssrfEx.Message}",
                    "ssrf_blocked",
                    ssrfEx);
            }
        }

        var eventTypes = request.EventTypes is { Count: > 0 }
            ? request.EventTypes.Where(static s => !string.IsNullOrWhiteSpace(s)).Select(static s => s.Trim()).Distinct(StringComparer.Ordinal).ToArray()
            : ["*"];

        var sub = new SubscriptionRecord(
            SubscriptionId: $"sub-{Guid.NewGuid():N}",
            TenantId: principal.TypedTenantId,
            TargetKind: targetKind,
            TargetAddress: trimmedTarget,
            EventTypes: eventTypes,
            SecretRef: string.IsNullOrWhiteSpace(request.SecretRef) ? null : request.SecretRef.Trim(),
            Enabled: request.Enabled,
            CreatedAtUtc: _timeProvider.GetUtcNow());

        await _controlStore.CreateSubscriptionAsync(sub, ct).ConfigureAwait(false);
        return ToSubscriptionResponse(sub);
    }

    /// <summary>Queries auditable delivery history for a subscription enforcing tenant isolation.</summary>
    public async ValueTask<PagedResponseDto<SubscriptionDeliveryResponseDto>> QuerySubscriptionDeliveriesAsync(
        TenantPrincipal principal,
        string subscriptionId,
        string? cursor,
        int limit,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "subscriptions:read");
        var sub = await _controlStore.GetSubscriptionAsync(subscriptionId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Subscription '{subscriptionId}' was not found.");

        EnsureTenantAccess(principal, sub.TenantId);
        var page = await _controlStore.QueryDeliveriesAsync(subscriptionId, cursor, Math.Clamp(limit, 1, 500), ct)
            .ConfigureAwait(false);

        return new PagedResponseDto<SubscriptionDeliveryResponseDto>(
            page.Items.Select(ToDeliveryResponse).ToArray(),
            page.NextCursor,
            page.HasMore);
    }

    /// <summary>Lists registered workers (operator-only).</summary>
    public async ValueTask<IReadOnlyList<WorkerResponseDto>> ListWorkersAsync(
        TenantPrincipal principal,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "ops:read");
        var workers = await _controlStore.ListWorkersAsync(ct).ConfigureAwait(false);
        return workers.Select(static w => new WorkerResponseDto(
            w.WorkerId.Value,
            w.Incarnation,
            w.State.ToString(),
            w.Role,
            w.Zone,
            w.Capabilities,
            w.PluginVersions,
            w.LastSeenUtc,
            w.TelemetrySequence)).ToArray();
    }

    /// <summary>Transitions a worker to <see cref="WorkerState.Draining"/> and returns an auditable control operation.</summary>
    public async ValueTask<ControlOperationResponseDto> DrainWorkerAsync(
        TenantPrincipal principal,
        string workerIdRaw,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "ops:manage");
        if (!WorkerId.TryParse(workerIdRaw, out var workerId))
        {
            throw new ControlPlaneValidationException($"Invalid workerId '{workerIdRaw}'.");
        }

        var updated = await _controlStore.SetWorkerStateAsync(workerId, WorkerState.Draining, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Worker '{workerId}' was not found.");

        var now = _timeProvider.GetUtcNow();
        var op = new ControlOperationRecord(
            $"op-{Guid.NewGuid():N}",
            principal.TypedTenantId,
            "worker.drain",
            workerId.Value,
            ControlOperationState.Completed,
            null,
            updated.Incarnation,
            $"Worker '{workerId}' transitioned to Draining.",
            now,
            now,
            now);
        await _controlStore.SaveControlOperationAsync(op, ct).ConfigureAwait(false);
        return ToOperationResponse(op);
    }

    /// <summary>Lists authoritative partition ownership views (operator-only).</summary>
    public async ValueTask<IReadOnlyList<PartitionResponseDto>> ListPartitionsAsync(
        TenantPrincipal principal,
        CancellationToken ct = default)
    {
        RequireOperator(principal);
        EnsureScope(principal, "ops:read");
        var parts = await _controlStore.ListPartitionsAsync(ct).ConfigureAwait(false);
        return parts.Select(static p => new PartitionResponseDto(
            p.PartitionId.Value,
            p.ShardId.Value,
            p.RouteVersion,
            p.OwnerId?.Value,
            p.OwnerEpoch,
            p.LeaseUntilUtc,
            p.Phase.ToString())).ToArray();
    }

    /// <summary>Gets a tenant-scoped control operation record, converging pending Run pause/cancel barriers live.</summary>
    public async ValueTask<ControlOperationResponseDto> GetControlOperationAsync(
        TenantPrincipal principal,
        string operationId,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read", "runs:control", "ops:read");
        var op = await _controlStore.GetControlOperationAsync(operationId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Operation '{operationId}' was not found.");

        EnsureTenantAccess(principal, op.TenantId);

        if (op.State == ControlOperationState.Running &&
            (string.Equals(op.Kind, "run.pause", StringComparison.Ordinal) ||
             string.Equals(op.Kind, "run.cancel", StringComparison.Ordinal)) &&
            RunId.TryParse(op.TargetId, out var runId))
        {
            var run = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false);
            if (run is not null &&
                ((op.Kind == "run.pause" && run.State == RunState.Paused) ||
                 (op.Kind == "run.cancel" && run.State == RunState.Cancelled)))
            {
                await _controlStore.UpdateControlOperationAsync(
                    op.OperationId,
                    ControlOperationState.Completed,
                    run.Revision.Value,
                    $"Barrier converged ({run.State}) at revision {run.Revision.Value}.",
                    _timeProvider.GetUtcNow(),
                    ct).ConfigureAwait(false);
                op = (await _controlStore.GetControlOperationAsync(op.OperationId, ct).ConfigureAwait(false))!;
            }
        }

        return ToOperationResponse(op);
    }

    /// <summary>Queries Run events after <paramref name="afterEventSeq"/> enforcing tenant authorization.</summary>
    public async ValueTask<(RunView Run, FrontierProgressSnapshot Progress, RunEventPage Events)> ReadRunEventsAuthorizedAsync(
        TenantPrincipal principal,
        string runIdRaw,
        long afterEventSeq,
        int limit,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "runs:read");
        var run = await GetAuthorizedRunViewAsync(principal, runIdRaw, ct).ConfigureAwait(false);
        var progress = await _frontierStore.GetProgressAsync(run.RunId, ct).ConfigureAwait(false);
        var page = await _controlStore.QueryRunEventsAsync(run.RunId, Math.Max(0, afterEventSeq), limit, ct)
            .ConfigureAwait(false);
        return (run, progress, page);
    }

    /// <summary>
    /// Appends a durable Run event, wakes SSE/gRPC listeners, and durably enqueues matching subscription
    /// deliveries as <see cref="SubscriptionDeliveryStatus.Pending"/> outbox items (NEVER performing synchronous HTTP on the commit path; WP09-07).
    /// </summary>
    public async ValueTask<RunEventRecord> EmitRunEventInternalAsync(
        RunId runId,
        TenantId tenantId,
        string eventType,
        object payload,
        CancellationToken ct = default)
    {
        var payloadJson = JsonSerializer.Serialize(payload, WebJson);
        var evt = await _controlStore.AppendRunEventAsync(runId, tenantId, eventType, payloadJson, ct)
            .ConfigureAwait(false);
        _eventHub.NotifyRunEvent(runId, evt.EventSeq);

        // Enqueue durable pending deliveries for matching enabled subscriptions (async background loop performs HTTP + HMAC).
        var subs = await _controlStore.ListSubscriptionsAsync(tenantId, enabledOnly: true, ct).ConfigureAwait(false);
        if (subs.Count > 0)
        {
            var envelopeJson = JsonSerializer.Serialize(new
            {
                eventSeq = evt.EventSeq,
                runId = evt.RunId.Value,
                tenantId = evt.TenantId.Value,
                eventType = evt.EventType,
                occurredAtUtc = evt.OccurredAtUtc,
                payload = ParseJsonElementSafe(evt.PayloadJson),
            }, WebJson);
            var created = _timeProvider.GetUtcNow();

            foreach (var sub in subs)
            {
                if (SubscriptionMatchesEvent(sub, eventType))
                {
                    await _controlStore.RecordDeliveryAsync(
                        new SubscriptionDeliveryRecord(
                            DeliveryId: $"del-{evt.EventSeq:D12}-{Guid.NewGuid():N}"[..36],
                            SubscriptionId: sub.SubscriptionId,
                            TenantId: sub.TenantId,
                            EventSeq: evt.EventSeq,
                            AttemptCount: 0,
                            Status: SubscriptionDeliveryStatus.Pending,
                            LastStatusCode: null,
                            LastError: null,
                            CreatedAtUtc: created,
                            DeliveredAtUtc: null,
                            EventType: evt.EventType,
                            PayloadJson: envelopeJson,
                            NextAttemptAtUtc: created),
                        ct).ConfigureAwait(false);
                }
            }
        }

        return evt;
    }

    /// <summary>
    /// Processes due durable webhook outbox deliveries with SSRF validation, <c>X-Crawler-Signature: sha256=&lt;hex&gt;</c>
    /// HMAC-SHA256 signing, exponential retry backoff, and dead-lettering after <see cref="ControlPlaneOptions.WebhookMaxAttempts"/> (WP09-07).
    /// </summary>
    public async ValueTask<int> ProcessDueWebhookDeliveriesAsync(CancellationToken ct = default)
    {
        var now = _timeProvider.GetUtcNow();
        // Atomically claim ONLY enabled Webhook deliveries with a 30s claim lease so Kafka/RabbitMQ/disabled
        // subscriptions never starve webhooks and concurrent coordinator replicas never dispatch duplicates (WP09-R2-01).
        var due = await _controlStore
            .ClaimDueWebhookDeliveriesAsync(now, TimeSpan.FromSeconds(30), limit: 32, ct)
            .ConfigureAwait(false);
        var processed = 0;

        foreach (var delivery in due)
        {
            ct.ThrowIfCancellationRequested();
            var sub = await _controlStore.GetSubscriptionAsync(delivery.SubscriptionId, ct).ConfigureAwait(false);
            if (sub is null || !sub.Enabled || sub.TargetKind != SubscriptionTargetKind.Webhook)
            {
                continue;
            }

            processed++;
            var nextAttemptNum = delivery.AttemptCount + 1;
            int? statusCode = null;
            string? lastError = null;
            var status = SubscriptionDeliveryStatus.Failed;
            DateTimeOffset? deliveredAt = null;
            DateTimeOffset? nextAttemptAt = null;

            try
            {
                var uri = new Uri(sub.TargetAddress, UriKind.Absolute);
                _webhookSsrfValidator.ValidateUri(uri);

                var bodyText = delivery.PayloadJson ?? "{}";
                var bodyBytes = Encoding.UTF8.GetBytes(bodyText);
                using var req = new HttpRequestMessage(HttpMethod.Post, uri)
                {
                    Content = new ByteArrayContent(bodyBytes),
                };
                req.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/json") { CharSet = "utf-8" };
                req.Headers.TryAddWithoutValidation("X-Crawler-Event-Seq", delivery.EventSeq.ToString(CultureInfo.InvariantCulture));
                req.Headers.TryAddWithoutValidation("X-Crawler-Event-Type", delivery.EventType ?? string.Empty);

                if (!string.IsNullOrWhiteSpace(sub.SecretRef) &&
                    _options.WebhookSecrets.TryGetValue(sub.SecretRef, out var secret) &&
                    !string.IsNullOrEmpty(secret))
                {
                    var sigHex = Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), bodyBytes));
                    req.Headers.TryAddWithoutValidation("X-Crawler-Signature", $"sha256={sigHex}");
                }

                using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeoutCts.CancelAfter(TimeSpan.FromSeconds(5));
                using var resp = await _webhookClient.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, timeoutCts.Token)
                    .ConfigureAwait(false);
                statusCode = (int)resp.StatusCode;
                if (resp.IsSuccessStatusCode)
                {
                    status = SubscriptionDeliveryStatus.Delivered;
                    deliveredAt = _timeProvider.GetUtcNow();
                }
                else
                {
                    lastError = $"Webhook endpoint returned HTTP {statusCode}.";
                }
            }
#pragma warning disable CA1031 // Delivery failures transition to retry/dead-letter cleanly without crashing background dispatcher.
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                lastError = SensitiveDataRedactor.SanitizeExceptionSummary(ex, 256);
            }
#pragma warning restore CA1031

            if (status != SubscriptionDeliveryStatus.Delivered)
            {
                if (nextAttemptNum >= Math.Max(1, _options.WebhookMaxAttempts))
                {
                    status = SubscriptionDeliveryStatus.DeadLettered;
                    nextAttemptAt = null;
                }
                else
                {
                    status = SubscriptionDeliveryStatus.Failed;
                    var backoffSec = Math.Min(60, Math.Pow(2, nextAttemptNum - 1));
                    nextAttemptAt = _timeProvider.GetUtcNow().AddSeconds(backoffSec);
                }
            }

            await _controlStore.RecordDeliveryAsync(
                delivery with
                {
                    AttemptCount = nextAttemptNum,
                    Status = status,
                    LastStatusCode = statusCode,
                    LastError = lastError,
                    DeliveredAtUtc = deliveredAt,
                    NextAttemptAtUtc = nextAttemptAt,
                },
                CancellationToken.None).ConfigureAwait(false);
        }

        return processed;
    }

    /// <summary>
    /// Seeds a newly triggered scheduled Plan Run with its configured entry Spider Operation &amp; input, seals its
    /// <c>trigger</c> producer, and transitions the Run from <see cref="RunState.Created"/> to <see cref="RunState.Running"/> (WP09-07).
    /// </summary>
    public async ValueTask SeedScheduledPlanRunAsync(PlanId planId, RunId runId, CancellationToken ct = default)
    {
        var plan = await _planStore.GetPlanAsync(planId, ct).ConfigureAwait(false);
        var run = await _controlStore.GetRunViewAsync(runId, ct).ConfigureAwait(false);
        if (plan is null || run is null || run.State != RunState.Created)
        {
            return;
        }

        if (_pluginLifecycle is not null)
        {
            var pkgKey = new PackageVersionKey(run.PackageId, run.SpiderVersion, run.PackageContentHash);
            try
            {
                await _pluginLifecycle.PinRunAsync(run.RunId, pkgKey, PluginPinStatus.Active, ct).ConfigureAwait(false);
            }
            catch
            {
                // In-process registered Spiders do not require plugin lifecycle pins.
            }
        }

        await _frontierStore.RegisterProducerAsync(run.RunId, "trigger", generation: 1, ct).ConfigureAwait(false);

        if (!string.IsNullOrWhiteSpace(plan.EntryOperationName))
        {
            var inputBytes = string.IsNullOrWhiteSpace(plan.EntryInputJson)
                ? []
                : Encoding.UTF8.GetBytes(plan.EntryInputJson);

            var taskSpec = new TaskSpec(
                taskKind: TaskKind.Operation,
                spiderId: run.SpiderId,
                spiderVersionHash: run.PackageContentHash,
                operationId: plan.EntryOperationName,
                inputPayloadUtf8: inputBytes,
                businessKey: $"plan:{plan.PlanId.Value}:{run.RunId.Value}",
                sourceId: run.SpiderId.Value,
                priority: PriorityClass.Normal,
                dedupPolicy: DedupPolicy.None);

            await _frontierStore.SubmitAsync(
                run.RunId,
                new PartitionId(0),
                [new TaskSubmissionItem(taskSpec, MaxAttempts: 3)],
                ct).ConfigureAwait(false);
        }

        await _frontierStore.SealProducerAsync(run.RunId, "trigger", generation: 1, ct).ConfigureAwait(false);
        _ = await _frontierStore.ResumeRunAsync(run.RunId, run.Revision, ct).ConfigureAwait(false);
        _eventHub.SignalWorkerWakeup();
    }

    // ==================== D07 Isolated Development Sessions ====================

    /// <summary>Creates an isolated <see cref="DevelopmentSession"/> scoped to the authenticated tenant (Design 07 §2, WP09-05).</summary>
    public async ValueTask<DevSessionResponseDto> CreateDevSessionAsync(
        TenantPrincipal principal,
        CreateDevSessionRequestDto? request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        EnsureScope(principal, "dev:write");
        var devMgr = _devSessions ?? throw new ControlPlaneServiceUnavailableException("DevelopmentSessionManager is not enabled on this host.");

        var devId = string.IsNullOrWhiteSpace(request?.DeveloperId) ? principal.Subject : request.DeveloperId.Trim();
        TimeSpan? ttl = request?.TtlMinutes is > 0 ? TimeSpan.FromMinutes(Math.Min(request.TtlMinutes.Value, 720)) : null;
        try
        {
            var session = await devMgr.CreateSessionAsync(devId, ttl, request?.RequestedSessionId, ct, tenantId: principal.TenantId).ConfigureAwait(false);
            return ToDevSessionResponse(session, session.TenantId);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
        {
            throw new ControlPlaneValidationException(ex.Message, "dev_session_invalid", ex);
        }
    }

    /// <summary>Gets a development session snapshot enforcing immutable fail-closed tenant ownership (WP09-05).</summary>
    public async ValueTask<DevSessionResponseDto> GetDevSessionAsync(
        TenantPrincipal principal,
        string sessionId,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "dev:write");
        var devMgr = _devSessions ?? throw new ControlPlaneServiceUnavailableException("DevelopmentSessionManager is not enabled on this host.");
        var session = await devMgr.GetSessionAsync(sessionId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Development session '{sessionId}' was not found.");

        EnsureDevSessionAccess(principal, session);
        return ToDevSessionResponse(session, session.TenantId);
    }

    /// <summary>Closes a development session, unloading dev ALCs and cleaning temporary artifacts.</summary>
    public async ValueTask CloseDevSessionAsync(
        TenantPrincipal principal,
        string sessionId,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "dev:write");
        var devMgr = _devSessions ?? throw new ControlPlaneServiceUnavailableException("DevelopmentSessionManager is not enabled on this host.");
        var session = await devMgr.GetSessionAsync(sessionId, ct).ConfigureAwait(false);
        if (session is null)
        {
            throw new ControlPlaneNotFoundException($"Development session '{sessionId}' was not found.");
        }

        EnsureDevSessionAccess(principal, session);
        await devMgr.CloseSessionAsync(sessionId, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Stages and loads an uploaded <c>.spider</c> ZIP stream (bounded + ZipSlip/zip-bomb/symlink validated via
    /// <see cref="SpiderPackageStagingInstaller"/>) into an isolated dev session ALC (Design 07 §3, WP09-03).
    /// Non-operators are strictly forbidden from passing arbitrary local filesystem <paramref name="localPackagePath"/>.
    /// </summary>
    public async ValueTask<DevPackageUploadResponseDto> StageDevPackageAsync(
        TenantPrincipal principal,
        string sessionId,
        Stream? zipStream,
        string? localPackagePath,
        CancellationToken ct = default)
    {
        EnsureScope(principal, "dev:write");
        var devMgr = _devSessions ?? throw new ControlPlaneServiceUnavailableException("DevelopmentSessionManager is not enabled on this host.");
        var session = await devMgr.GetSessionAsync(sessionId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Development session '{sessionId}' was not found.");
        EnsureDevSessionAccess(principal, session);

        string? validatedLocalPath = null;
        if (zipStream is null)
        {
            if (string.IsNullOrWhiteSpace(localPackagePath))
            {
                throw new ControlPlaneValidationException("A .spider ZIP upload stream is required.");
            }

            // Local filesystem path staging is operator-only AND confined to AllowedArtifactRoots (WP09-03).
            RequireOperator(principal);
            validatedLocalPath = ValidateAllowedArtifactPath(localPackagePath);
        }

        var sw = Stopwatch.StartNew();
        var tempExtractDir = Path.Combine(session.WorkspaceDirectory, $"upload-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempExtractDir);

        try
        {
            var stagingSourceDir = Path.Combine(tempExtractDir, "staged");
            Directory.CreateDirectory(stagingSourceDir);

            if (zipStream is not null)
            {
                var tempZipPath = Path.Combine(tempExtractDir, "package.spider");
                await CopyStreamWithMaxBytesAsync(zipStream, tempZipPath, _options.MaxDevPackageUploadBytes, ct)
                    .ConfigureAwait(false);

                // Extract exclusively through SpiderPackageStagingInstaller (ZipSlip, symlink, entry-cap & zip-bomb guarded!).
                _ = await devMgr.Installer.StageValidatedSourceAsync(tempZipPath, stagingSourceDir, ct).ConfigureAwait(false);
            }
            else
            {
                _ = await devMgr.Installer.StageValidatedSourceAsync(validatedLocalPath!, stagingSourceDir, ct).ConfigureAwait(false);
            }

            // Ensure manifest carries isolated dev.<sessionId>.<seq> version so formal packages/routes are NEVER touched.
            var manifestPath = Path.Combine(stagingSourceDir, SpiderManifestValidator.ManifestFileName);
            if (!File.Exists(manifestPath))
            {
                throw new ControlPlaneValidationException($"Uploaded package is missing '{SpiderManifestValidator.ManifestFileName}'.");
            }

            var manifestValidation = SpiderManifestValidator.ParseAndValidateFile(manifestPath);
            if (!manifestValidation.IsValid || manifestValidation.Manifest is null)
            {
                throw new ControlPlaneValidationException(
                    $"Uploaded package manifest is invalid: {string.Join("; ", manifestValidation.Errors)}");
            }

            var manifest = manifestValidation.Manifest;
            var expectedPrefix = $"dev.{sessionId}.";
            if (!manifest.Version.StartsWith(expectedPrefix, StringComparison.Ordinal))
            {
                var nextDevVersion = await devMgr.AllocateNextDevVersionAsync(sessionId, ct).ConfigureAwait(false);
                var restamped = manifest with { Version = nextDevVersion };
                await File.WriteAllTextAsync(
                    manifestPath,
                    SpiderManifestValidator.SerializeCanonical(restamped) + "\n",
                    new UTF8Encoding(false),
                    ct).ConfigureAwait(false);
            }

            var loadResult = await devMgr.InstallAndLoadDevPackageAsync(sessionId, stagingSourceDir, ct).ConfigureAwait(false);
            sw.Stop();

            return new DevPackageUploadResponseDto(
                sessionId,
                loadResult.Succeeded,
                loadResult.Record.VersionKey.PackageId,
                loadResult.Record.VersionKey.Version,
                loadResult.Record.VersionKey.ContentHash,
                Math.Round(sw.Elapsed.TotalMilliseconds, 3),
                loadResult.Spiders.Select(static s => s.SpiderId.Value).ToArray(),
                loadResult.ErrorMessage);
        }
        catch (ControlPlaneException)
        {
            throw;
        }
        catch (Exception ex) when (ex is InvalidOperationException or InvalidDataException or IOException or ArgumentException or JsonException)
        {
            sw.Stop();
            return new DevPackageUploadResponseDto(
                sessionId,
                Succeeded: false,
                PackageId: null,
                Version: null,
                ContentHash: null,
                LoadMs: Math.Round(sw.Elapsed.TotalMilliseconds, 3),
                Spiders: [],
                ErrorMessage: SensitiveDataRedactor.SanitizeErrorSummary(ex.Message, 512));
        }
        finally
        {
            SpiderPackageStagingInstaller.TryDeleteDirectory(tempExtractDir);
        }
    }

    /// <summary>
    /// Invokes a Spider Operation strictly inside the isolated <see cref="DevelopmentSession"/> ALC via
    /// <see cref="TaskExecutionEngine"/> + <see cref="IRequestExecutor"/> + <see cref="IResourceGovernor"/>
    /// without mutating formal production routes or formal Frontier Runs (Design 07 §2).
    /// </summary>
    public async ValueTask<DevInvokeResponseDto> InvokeDevSessionAsync(
        TenantPrincipal principal,
        string sessionId,
        DevInvokeRequestDto request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        EnsureScope(principal, "dev:write");
        var devMgr = _devSessions ?? throw new ControlPlaneServiceUnavailableException("DevelopmentSessionManager is not enabled on this host.");
        var session = await devMgr.GetSessionAsync(sessionId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Development session '{sessionId}' was not found.");
        EnsureDevSessionAccess(principal, session);

        if (session.IsExpired)
        {
            throw new ControlPlaneConflictException($"Development session '{sessionId}' has expired.", "dev_session_expired");
        }

        using var lease = await devMgr.TryAcquireDevExecutionLeaseAsync(sessionId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneConflictException($"Development session '{sessionId}' has no loaded dev package.", "dev_package_not_loaded");

        var spiderId = ParseSpiderId(request.SpiderId);
        if (string.IsNullOrWhiteSpace(request.OperationName))
        {
            throw new ControlPlaneValidationException("OperationName is required.");
        }

        byte[] inputBytes = [];
        if (request.Input.HasValue && request.Input.Value.ValueKind != JsonValueKind.Undefined)
        {
            inputBytes = Encoding.UTF8.GetBytes(request.Input.Value.GetRawText());
        }

        var sw = Stopwatch.StartNew();
        using var boundedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        boundedCts.CancelAfter(_options.DevInvokeTimeout);

        var devDispatcher = new SdkSpiderDispatcher(lease.Registry, _sessionStore);
        var devEngine = new TaskExecutionEngine(
            devDispatcher,
            _requestExecutor,
            _pipelineProcessor,
            _observerDispatcher,
            _timeProvider);

        var taskSpec = new TaskSpec(
            taskKind: TaskKind.Operation,
            spiderId: spiderId,
            spiderVersionHash: lease.VersionKey.ContentHash,
            operationId: request.OperationName.Trim(),
            inputPayloadUtf8: inputBytes,
            businessKey: request.BusinessKey,
            sourceId: string.IsNullOrWhiteSpace(request.SourceId) ? $"dev:{sessionId}:{spiderId.Value}" : request.SourceId.Trim(),
            dedupPolicy: DedupPolicy.None);

        var dispatchCtx = new TaskDispatchContext(
            RunId: new RunId($"dev-{sessionId}-{Guid.NewGuid():N}"[..32]),
            TaskId: new GlobalTaskId(1),
            Attempt: AttemptEpoch.Initial,
            TenantId: principal.TypedTenantId,
            SolutionId: new SolutionId(lease.VersionKey.PackageId),
            SpiderId: spiderId,
            SpiderVersionHash: lease.VersionKey.ContentHash,
            TaskSpec: taskSpec,
            PolicyRevision: PolicyRevision.Zero,
            TaskClass: "dev");

        var outcome = await devEngine.ExecuteTaskAttemptAsync(
            dispatchCtx,
            waitForPipelineDelivery: true,
            runScopedChildSink: null,
            ct: boundedCts.Token).ConfigureAwait(false);
        sw.Stop();

        var parsedResults = new List<JsonElement>(outcome.Effects.Results.Count);
        foreach (var r in outcome.Effects.Results)
        {
            parsedResults.Add(ParseJsonElementSafe(Encoding.UTF8.GetString(r.PayloadUtf8.Span)));
        }

        return new DevInvokeResponseDto(
            sessionId,
            lease.VersionKey.Version,
            spiderId.Value,
            request.OperationName.Trim(),
            outcome.OutcomeKind.ToString(),
            Math.Round(sw.Elapsed.TotalMilliseconds, 3),
            parsedResults,
            outcome.Effects.ChildTasks.Count,
            outcome.ErrorCategory == ErrorCategory.None ? null : outcome.ErrorCategory.ToString(),
            string.IsNullOrWhiteSpace(outcome.ErrorMessage) ? null : SensitiveDataRedactor.SanitizeErrorSummary(outcome.ErrorMessage, 512));
    }

    // ==================== Private Helpers ====================

    private async ValueTask<InvocationResponseDto> BuildAuthoritativeInvocationResponseAsync(
        InvocationLink link,
        CancellationToken ct)
    {
        var run = await _controlStore.GetRunViewAsync(link.RunId, ct).ConfigureAwait(false);
        var task = await _controlStore.GetTaskViewAsync(link.TaskId, ct).ConfigureAwait(false);
        var attempts = await _controlStore.QueryTaskAttemptsAsync(link.TaskId, ct).ConfigureAwait(false);
        var resultsPage = await _controlStore.QueryResultsAsync(
            new ControlResultQueryFilter(
                TenantId: link.TenantId,
                RunId: link.RunId,
                TaskId: link.TaskId,
                Limit: 50),
            ct).ConfigureAwait(false);

        var runState = run?.State ?? RunState.Running;
        var taskState = task?.State ?? TaskState.Ready;
        var completed = TaskStateMachine.IsTerminal(taskState);
        var lastAttempt = attempts.Count > 0 ? attempts[^1] : null;
        var completedAtUtc = completed
            ? (lastAttempt?.CompletedAtUtc ?? task?.UpdatedAtUtc ?? run?.CompletedAtUtc)
            : null;

        JsonElement? primaryInline = null;
        List<JsonElement>? allInline = null;
        ResultReferenceDto? resultRef = null;
        var inlineTruncated = false;

        if (resultsPage.Items.Count > 0)
        {
            var first = resultsPage.Items[0];
            if (first.PayloadBytes > _options.InlineResultMaxBytes)
            {
                inlineTruncated = true;
                resultRef = new ResultReferenceDto(
                    first.ResultId,
                    $"/v1/results/{first.ResultId}",
                    first.SchemaRef,
                    first.PayloadBytes,
                    first.ContentSha256);
            }
            else
            {
                primaryInline = ParseJsonElementSafe(first.PayloadJson);
                allInline = [];
                var totalBytes = 0;
                foreach (var item in resultsPage.Items)
                {
                    if (totalBytes + item.PayloadBytes > _options.InlineResultMaxBytes)
                    {
                        inlineTruncated = true;
                        resultRef = new ResultReferenceDto(
                            item.ResultId,
                            $"/v1/results/{item.ResultId}",
                            item.SchemaRef,
                            item.PayloadBytes,
                            item.ContentSha256);
                        break;
                    }

                    totalBytes += item.PayloadBytes;
                    allInline.Add(ParseJsonElementSafe(item.PayloadJson));
                }
            }
        }

        string? errorCategory = null;
        string? errorSummary = null;
        if (taskState is TaskState.Dead or TaskState.Cancelled && lastAttempt is not null)
        {
            if (lastAttempt.ErrorCategory != ErrorCategory.None)
            {
                errorCategory = lastAttempt.ErrorCategory.ToString();
            }

            errorSummary = lastAttempt.ErrorSummary;
        }

        return new InvocationResponseDto(
            InvocationId: link.InvocationId.Value,
            RunId: link.RunId.Value,
            TaskId: link.TaskId.Value.ToString(CultureInfo.InvariantCulture),
            TenantId: link.TenantId.Value,
            SpiderId: link.SpiderId.Value,
            SpiderVersion: link.SpiderVersion,
            PackageContentHash: link.PackageContentHash,
            OperationName: link.OperationName,
            BusinessKey: link.BusinessKey,
            RunState: runState.ToString(),
            TaskState: taskState.ToString(),
            Completed: completed,
            PollUrl: $"/v1/invocations/{link.InvocationId.Value}",
            CreatedAtUtc: link.CreatedAtUtc,
            CompletedAtUtc: completedAtUtc,
            Result: primaryInline,
            Results: allInline,
            ResultRef: resultRef,
            InlineTruncated: inlineTruncated,
            ErrorCategory: errorCategory,
            ErrorSummary: errorSummary,
            AttemptCount: task?.AttemptCount ?? attempts.Count);
    }

    private async ValueTask<ResolvedSpiderVersion> ResolveSpiderVersionAsync(
        SpiderId spiderId,
        string? requestedVersion,
        CancellationToken ct)
    {
        // 1. Check formal plugin registry first.
        if (_pluginLifecycle is not null)
        {
            PluginVersionRecord? record = null;
            if (!string.IsNullOrWhiteSpace(requestedVersion))
            {
                var all = await _pluginLifecycle.ListVersionsAsync(ct: ct).ConfigureAwait(false);
                record = all.FirstOrDefault(v =>
                    string.Equals(v.VersionKey.Version, requestedVersion.Trim(), StringComparison.Ordinal) &&
                    v.Manifest.Spiders.Any(s => s.Id == spiderId));
            }
            else
            {
                record = await _pluginLifecycle.GetActiveVersionAsync(spiderId, ct).ConfigureAwait(false);
            }

            if (record is not null)
            {
                if (!_pluginLifecycle.Loader.TryGetActiveHandle(record.VersionKey, out var handle) || handle is null)
                {
                    var loadResult = await _pluginLifecycle.LoadVersionAsync(record.VersionKey, ct).ConfigureAwait(false);
                    if (!loadResult.Succeeded || !_pluginLifecycle.Loader.TryGetActiveHandle(record.VersionKey, out handle) || handle is null)
                    {
                        throw new ControlPlaneServiceUnavailableException(
                            $"Spider '{spiderId}' version '{record.VersionKey}' could not be loaded: {loadResult.ErrorMessage}");
                    }
                }

                var def = handle.Definitions.FirstOrDefault(d => d.SpiderId == spiderId);
                if (def is not null)
                {
                    return new ResolvedSpiderVersion(record.VersionKey, def, IsPluginPackage: true);
                }
            }
        }

        // 2. Fallback to compiled in-process Spider registry.
        if (_inProcessSpiders.TryGetSpider(spiderId, out var inProcDef) && inProcDef is not null)
        {
            if (string.IsNullOrWhiteSpace(requestedVersion) ||
                string.Equals(inProcDef.PackageVersion.Version, requestedVersion.Trim(), StringComparison.Ordinal))
            {
                return new ResolvedSpiderVersion(inProcDef.PackageVersion, inProcDef, IsPluginPackage: false);
            }
        }

        throw new ControlPlaneNotFoundException(
            string.IsNullOrWhiteSpace(requestedVersion)
                ? $"No active version found for Spider '{spiderId}'."
                : $"Spider '{spiderId}' version '{requestedVersion}' was not found.");
    }

    private async ValueTask<PluginVersionRecord> FindPluginRecordOrThrowAsync(
        string spiderOrPackageId,
        string version,
        string? contentHash,
        CancellationToken ct)
    {
        if (_pluginLifecycle is null)
        {
            throw new ControlPlaneServiceUnavailableException("Plugin lifecycle manager is not enabled on this host.");
        }

        var direct = await _pluginLifecycle.FindVersionAsync(spiderOrPackageId, version, contentHash, ct)
            .ConfigureAwait(false);
        if (direct is not null)
        {
            return direct;
        }

        var all = await _pluginLifecycle.ListVersionsAsync(ct: ct).ConfigureAwait(false);
        var bySpider = all.FirstOrDefault(v =>
            string.Equals(v.VersionKey.Version, version, StringComparison.Ordinal) &&
            (string.IsNullOrWhiteSpace(contentHash) ||
             string.Equals(v.VersionKey.ContentHash, contentHash, StringComparison.OrdinalIgnoreCase)) &&
            v.Manifest.Spiders.Any(s => string.Equals(s.Id.Value, spiderOrPackageId, StringComparison.Ordinal)));

        return bySpider ?? throw new ControlPlaneNotFoundException(
            $"Spider or package '{spiderOrPackageId}' version '{version}' was not found.");
    }

    private async ValueTask<RunView> GetAuthorizedRunViewAsync(TenantPrincipal principal, string runIdRaw, CancellationToken ct)
    {
        if (!RunId.TryParse(runIdRaw, out var runId))
        {
            throw new ControlPlaneValidationException($"Invalid runId '{runIdRaw}'.");
        }

        var run = await _controlStore.GetRunViewAsync(runId, ct).ConfigureAwait(false)
            ?? throw new ControlPlaneNotFoundException($"Run '{runId}' was not found.");

        EnsureTenantAccess(principal, run.TenantId);
        return run;
    }

    private async ValueTask EnsureResourcePolicyAccessAsync(
        TenantPrincipal principal,
        ResourceScopeKind scopeKind,
        string scopeId,
        CancellationToken ct)
    {
        if (principal.IsOperator)
        {
            return;
        }

        if (scopeKind == ResourceScopeKind.Tenant && string.Equals(scopeId, principal.TenantId, StringComparison.Ordinal))
        {
            return;
        }

        if (scopeKind == ResourceScopeKind.Run && RunId.TryParse(scopeId, out var runId))
        {
            var run = await _controlStore.GetRunViewAsync(runId, ct).ConfigureAwait(false);
            if (run is not null && principal.CanAccessTenant(run.TenantId))
            {
                return;
            }
        }

        throw new ControlPlaneForbiddenException(
            $"Tenant '{principal.TenantId}' is not authorized to access resource policy '{scopeKind}/{scopeId}'.");
    }

    private async ValueTask<ControlOperationRecord> CreateOperationAsync(
        TenantId tenantId,
        string kind,
        string targetId,
        long? expectedRevision,
        CancellationToken ct)
    {
        var now = _timeProvider.GetUtcNow();
        var op = new ControlOperationRecord(
            $"op-{Guid.NewGuid():N}",
            tenantId,
            kind,
            targetId,
            ControlOperationState.Accepted,
            expectedRevision,
            null,
            null,
            now,
            now,
            null);
        await _controlStore.SaveControlOperationAsync(op, ct).ConfigureAwait(false);
        return op;
    }

    private ValueTask MarkOperationFailedAsync(string operationId, string message, CancellationToken ct) =>
        _controlStore.UpdateControlOperationAsync(
            operationId,
            ControlOperationState.Failed,
            null,
            SensitiveDataRedactor.SanitizeErrorSummary(message),
            _timeProvider.GetUtcNow(),
            ct);

    private static void EnsureDevSessionAccess(TenantPrincipal principal, DevelopmentSession session)
    {
        if (!principal.IsOperator && !string.Equals(session.TenantId, principal.TenantId, StringComparison.Ordinal))
        {
            throw new ControlPlaneForbiddenException($"Development session '{session.SessionId}' does not belong to tenant '{principal.TenantId}'.");
        }
    }

    private static void EnsureScope(TenantPrincipal principal, params string[] acceptedScopes)
    {
        if (principal.IsOperator || principal.Scopes.Contains("*") || principal.Scopes.Contains("admin:*"))
        {
            return;
        }

        for (var i = 0; i < acceptedScopes.Length; i++)
        {
            if (principal.HasScope(acceptedScopes[i]))
            {
                return;
            }
        }

        throw new ControlPlaneForbiddenException(
            $"Caller lacks required authorization scope ({string.Join(" or ", acceptedScopes)}).");
    }

    private static string EnsurePublicOperation(ResolvedSpiderVersion resolved, string operationName)
    {
        var trimmed = operationName.Trim();
        var descriptor = resolved.Definition.Operations
            .FirstOrDefault(o => string.Equals(o.OperationId, trimmed, StringComparison.Ordinal));
        if (descriptor is null)
        {
            throw new ControlPlaneValidationException(
                $"Operation '{trimmed}' does not exist on Spider '{resolved.Definition.SpiderId}'.",
                "unknown_operation");
        }

        if (!descriptor.IsPublic)
        {
            throw new ControlPlaneForbiddenException(
                $"Operation '{trimmed}' on Spider '{resolved.Definition.SpiderId}' is not public.");
        }

        return descriptor.OperationId;
    }

    private static void EnsureTaskSpecsPublicOperations(ResolvedSpiderVersion resolved, IReadOnlyList<TaskSpec> specs)
    {
        for (var i = 0; i < specs.Count; i++)
        {
            var spec = specs[i];
            if (spec.TaskKind is TaskKind.Operation or TaskKind.OfflineCompute &&
                !string.IsNullOrWhiteSpace(spec.OperationId))
            {
                _ = EnsurePublicOperation(resolved, spec.OperationId);
            }
        }
    }

    private string ValidateAllowedArtifactPath(string rawPath)
    {
        if (_options.AllowedArtifactRoots.Count == 0)
        {
            throw new ControlPlaneForbiddenException(
                "Server-side package path loading is disabled because AllowedArtifactRoots is empty.");
        }

        var fullPath = Path.GetFullPath(rawPath);
        string? matchedRoot = null;
        foreach (var root in _options.AllowedArtifactRoots)
        {
            if (string.IsNullOrWhiteSpace(root))
            {
                continue;
            }

            var fullRoot = Path.GetFullPath(root);
            if (string.Equals(fullPath, fullRoot, StringComparison.OrdinalIgnoreCase) ||
                SpiderManifestValidator.IsPathStrictlyContainedIn(fullRoot, fullPath))
            {
                matchedRoot = fullRoot;
                break;
            }
        }

        if (matchedRoot is null)
        {
            throw new ControlPlaneForbiddenException(
                "Requested package path is outside configured AllowedArtifactRoots.");
        }

        // Reject symlinks/junctions/reparse points on the candidate path and any ancestor within AllowedArtifactRoots,
        // and verify resolved final link targets remain strictly contained inside the matched root (WP09-R2-03).
        if (File.Exists(fullPath) || Directory.Exists(fullPath))
        {
            var cursor = fullPath.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            var normalizedRoot = matchedRoot.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            while (!string.IsNullOrEmpty(cursor))
            {
                if (File.Exists(cursor) || Directory.Exists(cursor))
                {
                    if ((File.GetAttributes(cursor) & FileAttributes.ReparsePoint) != 0)
                    {
                        throw new ControlPlaneForbiddenException(
                            "Symbolic links and reparse points are not permitted for server-side package paths.");
                    }

                    FileSystemInfo? resolvedLink = Directory.Exists(cursor)
                        ? Directory.ResolveLinkTarget(cursor, returnFinalTarget: true)
                        : File.ResolveLinkTarget(cursor, returnFinalTarget: true);
                    if (resolvedLink is not null)
                    {
                        var finalTarget = Path.GetFullPath(resolvedLink.FullName);
                        if (!string.Equals(finalTarget, normalizedRoot, StringComparison.OrdinalIgnoreCase) &&
                            !SpiderManifestValidator.IsPathStrictlyContainedIn(normalizedRoot, finalTarget))
                        {
                            throw new ControlPlaneForbiddenException(
                                "Resolved package link target escapes configured AllowedArtifactRoots.");
                        }
                    }
                }

                if (string.Equals(cursor, normalizedRoot, StringComparison.OrdinalIgnoreCase))
                {
                    break;
                }

                cursor = Path.GetDirectoryName(cursor);
            }
        }

        return fullPath;
    }

    private static async ValueTask CopyStreamWithMaxBytesAsync(
        Stream source,
        string destinationFilePath,
        long maxBytes,
        CancellationToken ct)
    {
        await using var fs = File.Create(destinationFilePath);
        var buffer = new byte[64 * 1024];
        long total = 0;
        while (true)
        {
            var read = await source.ReadAsync(buffer, ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
            if (total > maxBytes)
            {
                throw new ControlPlaneValidationException(
                    $"Uploaded package exceeds maximum allowed size of {maxBytes} bytes.",
                    "payload_too_large");
            }

            await fs.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
        }
    }

    private static void EnsureTenantAccess(TenantPrincipal principal, TenantId ownerTenantId)
    {
        if (!principal.CanAccessTenant(ownerTenantId))
        {
            throw new ControlPlaneForbiddenException("Access denied: resource belongs to another tenant.");
        }
    }

    private static void RequireOperator(TenantPrincipal principal)
    {
        if (!principal.IsOperator)
        {
            throw new ControlPlaneForbiddenException("Operator privileges are required for this action.");
        }
    }

    private static bool SubscriptionMatchesEvent(SubscriptionRecord sub, string eventType)
    {
        if (sub.EventTypes.Count == 0)
        {
            return true;
        }

        for (var i = 0; i < sub.EventTypes.Count; i++)
        {
            if (string.Equals(sub.EventTypes[i], "*", StringComparison.Ordinal) ||
                string.Equals(sub.EventTypes[i], eventType, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static TaskSpec BuildTaskSpecFromDto(SubmitTaskItemDto dto, SpiderId spiderId, string versionHash)
    {
        var taskKind = ParseTaskKind(dto.TaskKind, dto.OperationName, dto.HandlerName);
        var priority = ParsePriority(dto.Priority);
        var dedup = ParseDedupPolicy(dto.DedupPolicy);
        byte[] inputBytes = [];
        if (dto.Input.HasValue && dto.Input.Value.ValueKind != JsonValueKind.Undefined)
        {
            inputBytes = Encoding.UTF8.GetBytes(dto.Input.Value.GetRawText());
        }

        RequestSpec? reqSpec = null;
        if (taskKind is TaskKind.HandlerRequest or TaskKind.AssetDownload)
        {
            if (string.IsNullOrWhiteSpace(dto.Url) || !Uri.TryCreate(dto.Url, UriKind.Absolute, out var uri))
            {
                throw new ControlPlaneValidationException($"TaskKind '{taskKind}' requires a valid absolute 'url'.");
            }

            reqSpec = new RequestSpec(
                method: string.IsNullOrWhiteSpace(dto.Method) ? "GET" : dto.Method.Trim().ToUpperInvariant(),
                uri: uri,
                sourceId: string.IsNullOrWhiteSpace(dto.SourceId) ? spiderId.Value : dto.SourceId.Trim());
        }

        try
        {
            return new TaskSpec(
                taskKind: taskKind,
                spiderId: spiderId,
                spiderVersionHash: versionHash,
                operationId: taskKind is TaskKind.Operation or TaskKind.OfflineCompute ? dto.OperationName : null,
                handlerId: taskKind == TaskKind.HandlerRequest ? dto.HandlerName : null,
                inputSchemaVersion: Math.Max(1, dto.InputSchemaVersion),
                inputPayloadUtf8: inputBytes,
                request: reqSpec,
                businessKey: dto.BusinessKey,
                sourceId: string.IsNullOrWhiteSpace(dto.SourceId) ? spiderId.Value : dto.SourceId.Trim(),
                priority: priority,
                dueAtUtc: dto.DueAtUtc,
                deadlineUtc: dto.DeadlineUtc,
                dedupPolicy: dedup);
        }
        catch (ArgumentException ex)
        {
            throw new ControlPlaneValidationException(ex.Message, "invalid_task_spec", ex);
        }
    }

    private static HttpClient CreateSsrfValidatedWebhookClient(SsrfValidator validator)
    {
        var handler = new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            ConnectTimeout = TimeSpan.FromSeconds(5),
            ConnectCallback = async (context, ct) =>
            {
                validator.ValidateHostName(context.DnsEndPoint.Host, context.DnsEndPoint.Port);
                var addresses = await System.Net.Dns.GetHostAddressesAsync(context.DnsEndPoint.Host, ct).ConfigureAwait(false);
                if (addresses.Length == 0)
                {
                    throw new HttpRequestException($"DNS returned no addresses for '{context.DnsEndPoint.Host}'.");
                }

                foreach (var addr in addresses)
                {
                    validator.ValidateAddress(addr, context.DnsEndPoint.Port);
                }

                var socket = new System.Net.Sockets.Socket(System.Net.Sockets.SocketType.Stream, System.Net.Sockets.ProtocolType.Tcp)
                {
                    NoDelay = true,
                };
                try
                {
                    await socket.ConnectAsync(addresses, context.DnsEndPoint.Port, ct).ConfigureAwait(false);
                    return new System.Net.Sockets.NetworkStream(socket, ownsSocket: true);
                }
                catch
                {
                    socket.Dispose();
                    throw;
                }
            },
        };
        return new HttpClient(handler, disposeHandler: true) { Timeout = TimeSpan.FromSeconds(5) };
    }

    private static JsonElement ParseJsonElementSafe(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            using var nullDoc = JsonDocument.Parse("null");
            return nullDoc.RootElement.Clone();
        }

        try
        {
            using var doc = JsonDocument.Parse(json);
            return doc.RootElement.Clone();
        }
        catch (JsonException)
        {
            return JsonSerializer.SerializeToElement(json);
        }
    }

    private static SpiderId ParseSpiderId(string raw) =>
        SpiderId.TryParse(raw, out var id)
            ? id
            : throw new ControlPlaneValidationException($"Invalid spiderId '{raw}'.");

    private static SolutionId ParseSolutionId(string raw) =>
        SolutionId.TryParse(raw, out var id)
            ? id
            : throw new ControlPlaneValidationException($"Invalid solutionId '{raw}'.");

    private static PlanId ParsePlanId(string raw) =>
        PlanId.TryParse(raw, out var id)
            ? id
            : throw new ControlPlaneValidationException($"Invalid planId '{raw}'.");

    private static GlobalTaskId ParseTaskId(string raw)
    {
        if (!long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var val) || val <= 0)
        {
            throw new ControlPlaneValidationException($"Invalid taskId '{raw}'. Expected positive 64-bit decimal string.");
        }

        return new GlobalTaskId(val);
    }

    private static GlobalTaskId? ParseOptionalTaskCursor(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        return ParseTaskId(raw);
    }

    private static TaskState? ParseOptionalTaskState(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        if (Enum.TryParse<TaskState>(raw.Trim(), ignoreCase: true, out var state))
        {
            return state;
        }

        throw new ControlPlaneValidationException($"Unknown TaskState '{raw}'.");
    }

    private static PauseMode ParsePauseMode(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return PauseMode.GracefulDrain;
        }

        return raw.Trim().ToLowerInvariant() switch
        {
            "drain" or "graceful" or "gracefuldrain" => PauseMode.GracefulDrain,
            "hard" or "hardpause" => PauseMode.HardPause,
            _ => throw new ControlPlaneValidationException($"Unknown PauseMode '{raw}'. Expected GracefulDrain or HardPause."),
        };
    }

    private static TaskKind ParseTaskKind(string? raw, string? opName, string? handlerName)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            if (!string.IsNullOrWhiteSpace(handlerName))
            {
                return TaskKind.HandlerRequest;
            }

            if (!string.IsNullOrWhiteSpace(opName))
            {
                return TaskKind.Operation;
            }

            return TaskKind.Operation;
        }

        if (Enum.TryParse<TaskKind>(raw.Trim(), ignoreCase: true, out var kind))
        {
            return kind;
        }

        throw new ControlPlaneValidationException($"Unknown TaskKind '{raw}'.");
    }

    private static PriorityClass ParsePriority(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return PriorityClass.Normal;
        }

        if (Enum.TryParse<PriorityClass>(raw.Trim(), ignoreCase: true, out var p))
        {
            return p;
        }

        throw new ControlPlaneValidationException($"Unknown PriorityClass '{raw}'.");
    }

    private static DedupPolicy ParseDedupPolicy(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return DedupPolicy.StrictWithinScope;
        }

        if (Enum.TryParse<DedupPolicy>(raw.Trim(), ignoreCase: true, out var p))
        {
            return p;
        }

        throw new ControlPlaneValidationException($"Unknown DedupPolicy '{raw}'.");
    }

    private static ResourceScopeKind ParseResourceScopeKind(string raw) => raw.Trim().ToLowerInvariant() switch
    {
        "global" => ResourceScopeKind.Global,
        "tenant" => ResourceScopeKind.Tenant,
        "solution" => ResourceScopeKind.Solution,
        "spider" => ResourceScopeKind.Spider,
        "run" => ResourceScopeKind.Run,
        "source" => ResourceScopeKind.Source,
        "domain" => ResourceScopeKind.Domain,
        "ip" or "ipaddress" => ResourceScopeKind.IpAddress,
        "worker" => ResourceScopeKind.Worker,
        "taskclass" or "task_class" => ResourceScopeKind.TaskClass,
        _ => throw new ControlPlaneValidationException($"Unknown resource policy scope '{raw}'."),
    };

    private static ResourceKind ParseResourceKind(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            throw new ControlPlaneValidationException("ResourceKind is required.");
        }

        if (Enum.TryParse<ResourceKind>(raw.Trim(), ignoreCase: true, out var kind))
        {
            return kind;
        }

        throw new ControlPlaneValidationException($"Unknown ResourceKind '{raw}'.");
    }

    private static ScheduleKind ParseScheduleKind(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return ScheduleKind.Cron;
        }

        if (Enum.TryParse<ScheduleKind>(raw.Trim(), ignoreCase: true, out var kind))
        {
            return kind;
        }

        throw new ControlPlaneValidationException($"Unknown ScheduleKind '{raw}'.");
    }

    private static MisfirePolicy ParseMisfirePolicy(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return MisfirePolicy.Skip;
        }

        if (Enum.TryParse<MisfirePolicy>(raw.Trim(), ignoreCase: true, out var p))
        {
            return p;
        }

        throw new ControlPlaneValidationException($"Unknown MisfirePolicy '{raw}'.");
    }

    private static OverlapPolicy ParseOverlapPolicy(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return OverlapPolicy.Forbid;
        }

        if (Enum.TryParse<OverlapPolicy>(raw.Trim(), ignoreCase: true, out var p))
        {
            return p;
        }

        throw new ControlPlaneValidationException($"Unknown OverlapPolicy '{raw}'.");
    }

    private static SubscriptionTargetKind ParseSubscriptionTargetKind(string raw)
    {
        if (Enum.TryParse<SubscriptionTargetKind>(raw?.Trim(), ignoreCase: true, out var kind))
        {
            return kind;
        }

        throw new ControlPlaneValidationException($"Unknown subscription TargetKind '{raw}'. Expected Webhook, RabbitMq, or Kafka.");
    }

    private static OperationDto ToOperationDto(OperationDescriptor d) => new(
        d.OperationId,
        d.InputTypeName,
        d.OutputTypeName,
        d.SchemaVersion,
        d.IsPublic,
        d.Idempotency.ToString(),
        d.Description);

    private static RunResponseDto ToRunResponse(RunView r) => new(
        r.RunId.Value,
        r.TenantId.Value,
        r.SolutionId.Value,
        r.SpiderId.Value,
        r.PackageId,
        r.SpiderVersion,
        r.PackageContentHash,
        r.State.ToString(),
        r.PauseMode?.ToString(),
        r.Revision.Value,
        r.IsContinuous,
        r.CreatedAtUtc,
        r.StartedAtUtc,
        r.CompletedAtUtc,
        r.UpdatedAtUtc);

    private static TaskResponseDto ToTaskResponse(TaskView t) => new(
        t.TaskId.Value.ToString(CultureInfo.InvariantCulture),
        t.RunId.Value,
        t.TenantId.Value,
        t.PartitionId.Value,
        t.SpiderId.Value,
        t.SpiderVersion,
        t.TaskKind.ToString(),
        t.OperationName,
        t.HandlerName,
        t.SourceId,
        t.BusinessKey,
        t.State.ToString(),
        t.LeaseEpoch,
        t.LeaseOwner?.Value,
        t.LeaseUntilUtc,
        t.AvailableAtUtc,
        t.AttemptCount,
        t.MaxAttempts,
        t.ParentTaskId?.Value.ToString(CultureInfo.InvariantCulture),
        t.CreatedAtUtc,
        t.UpdatedAtUtc);

    private static TaskAttemptResponseDto ToAttemptResponse(TaskAttemptView a) => new(
        a.TaskId.Value.ToString(CultureInfo.InvariantCulture),
        a.LeaseEpoch,
        a.RunId.Value,
        a.WorkerId.Value,
        a.ResultingState.ToString(),
        a.ErrorCategory.ToString(),
        a.ErrorSummary,
        a.StartedAtUtc,
        a.CompletedAtUtc,
        a.DurationMs);

    private static ResultResponseDto ToResultResponse(ControlResultRecord r) => new(
        r.ResultId,
        r.RunId.Value,
        r.TaskId.Value.ToString(CultureInfo.InvariantCulture),
        r.TenantId.Value,
        r.SourceId,
        r.OperationName,
        r.BusinessKey,
        r.SpiderVersion,
        r.SchemaRef,
        ParseJsonElementSafe(r.PayloadJson),
        r.ContentSha256,
        r.PayloadBytes,
        r.CreatedAtUtc);

    private static ControlOperationResponseDto ToOperationResponse(ControlOperationRecord op) => new(
        op.OperationId,
        op.TenantId.Value,
        op.Kind,
        op.TargetId,
        op.State.ToString(),
        op.ExpectedRevision,
        op.AppliedRevision,
        op.Summary,
        op.CreatedAtUtc,
        op.UpdatedAtUtc,
        op.CompletedAtUtc);

    private static ResourcePolicySnapshotDto ToResourcePolicySnapshotDto(ResourcePolicy policy, ResourceSnapshot snap) => new(
        policy.ScopeKind.ToString(),
        policy.ScopeId,
        policy.ResourceKind.ToString(),
        policy.Limit,
        policy.BurstCapacity,
        policy.WindowSeconds,
        policy.Revision.Value,
        snap.EnforcementState.ToString(),
        snap.InFlight,
        snap.FrozenInFlight,
        snap.Available,
        snap.Granted,
        snap.PrimaryWaitReason.ToString());

    private static PlanResponseDto ToPlanResponse(SchedulePlan p) => new(
        p.PlanId.Value,
        p.TenantId.Value,
        p.SpiderId.Value,
        p.ScheduleKind.ToString(),
        p.CronExpression,
        p.Interval?.TotalSeconds,
        p.TimeZoneId,
        p.Enabled,
        p.MisfirePolicy.ToString(),
        p.OverlapPolicy.ToString(),
        p.MaxCatchUpCount,
        p.Revision.Value,
        p.NextFireUtc,
        p.LastFireUtc,
        p.ActiveRunId?.Value,
        p.EntryOperationName);

    private static SubscriptionResponseDto ToSubscriptionResponse(SubscriptionRecord s) => new(
        s.SubscriptionId,
        s.TenantId.Value,
        s.TargetKind.ToString(),
        s.TargetAddress,
        s.EventTypes,
        s.SecretRef,
        s.Enabled,
        s.CreatedAtUtc);

    private static SubscriptionDeliveryResponseDto ToDeliveryResponse(SubscriptionDeliveryRecord d) => new(
        d.DeliveryId,
        d.SubscriptionId,
        d.TenantId.Value,
        d.EventSeq,
        d.AttemptCount,
        d.Status.ToString(),
        d.LastStatusCode,
        d.LastError,
        d.CreatedAtUtc,
        d.DeliveredAtUtc);

    private static DevSessionResponseDto ToDevSessionResponse(DevelopmentSession s, string tenantId) => new(
        s.SessionId,
        tenantId,
        s.DeveloperId,
        s.CreatedAtUtc,
        s.ExpiresAtUtc,
        s.SequenceNumber,
        s.ActiveDevVersion?.ToString(),
        s.InstalledDevVersions.Select(static v => v.ToString()).ToArray(),
        s.IsExpired);

    private sealed record ResolvedSpiderVersion(
        PackageVersionKey VersionKey,
        SpiderDefinition Definition,
        bool IsPluginPackage);

    private sealed class MutableSpiderInfo(string spiderId, string packageId)
    {
        public string SpiderId { get; } = spiderId;
        public string PackageId { get; } = packageId;
        public string? ActiveVersion { get; set; }
        public string? ActiveHash { get; set; }
        public string State { get; set; } = "Registered";
        public HashSet<string> Capabilities { get; } = new(StringComparer.Ordinal);
        public List<SpiderVersionDto> Versions { get; } = [];
        public List<OperationDto> Operations { get; set; } = [];
    }
}
