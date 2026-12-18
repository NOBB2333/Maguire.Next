using System.Globalization;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Sdk.Context;
using Crawler.Sdk.Registration;

namespace Crawler.Hosting.Composition;

/// <summary>
/// Composition-root implementation of <see cref="ISpiderTaskDispatcher"/> executing compile-time generated
/// zero-reflection <see cref="SpiderRegistrationRegistry"/> Operations and Handlers (Design 01 §3–§4, Design 03 §1).
/// Automatically emits typed Operation return values into <see cref="CrawlEffects.Results"/> without double-emitting.
/// </summary>
public sealed class SdkSpiderDispatcher : ISpiderTaskDispatcher
{
    private static readonly byte[] JsonNullBytes = "null"u8.ToArray();

    private readonly SpiderRegistrationRegistry _registry;
    private readonly ISessionStore _sessionStore;
    private readonly IServiceProvider? _serviceProvider;

    /// <summary>
    /// Initializes an <see cref="SdkSpiderDispatcher"/>.
    /// </summary>
    public SdkSpiderDispatcher(
        SpiderRegistrationRegistry registry,
        ISessionStore sessionStore,
        IServiceProvider? serviceProvider = null)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(sessionStore);

        _registry = registry;
        _sessionStore = sessionStore;
        _serviceProvider = serviceProvider;
    }

    /// <inheritdoc />
    public async ValueTask<TaskExecutionOutcome> DispatchOperationAsync(
        TaskDispatchContext context,
        IRequestExecutor requestExecutor,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(requestExecutor);

        var operationId = context.TaskSpec.OperationId
            ?? throw new InvalidOperationException("Operation task requires a non-empty OperationId.");

        var registeredSpider = ResolveAndValidateSpider(context.SpiderId, context.SpiderVersionHash);
        if (!registeredSpider.Operations.TryGetValue(operationId, out var registeredOp))
        {
            throw new InvalidOperationException(
                $"Operation '{operationId}' is not registered on Spider '{context.SpiderId}'.");
        }

        var (crawlContext, sessionContext) = await CreateCrawlContextAsync(
            context,
            registeredSpider.Definition.PackageVersion.ContentHash,
            requestExecutor,
            ct).ConfigureAwait(false);

        var spider = registeredSpider.Factory(_serviceProvider);
        var returnPayload = await registeredOp.Invoker(spider, context.TaskSpec.InputPayloadUtf8, crawlContext, ct)
            .ConfigureAwait(false);

        if (sessionContext.IsDirty)
        {
            // WP04B-06: SessionContext.SaveAsync reconciles ONLY explicitly mutated keys onto the latest store snapshot
            // so mid-attempt Set-Cookie rotations and Max-Age=0 expirations are never clobbered or resurrected.
            await sessionContext.SaveAsync(ct).ConfigureAwait(false);
        }

        var effects = crawlContext.CollectEffects();
        if (registeredOp.HasReturnValue && ShouldAutoEmitReturnPayload(returnPayload, effects.Results, registeredOp.Descriptor.OutputTypeName))
        {
            var mergedResults = new List<ResultEmission>(effects.Results.Count + 1);
            for (var i = 0; i < effects.Results.Count; i++)
            {
                mergedResults.Add(effects.Results[i]);
            }

            mergedResults.Add(new ResultEmission(
                resultKey: string.Create(CultureInfo.InvariantCulture, $"{context.TaskId.Value}:return"),
                schemaName: registeredOp.Descriptor.OutputTypeName,
                schemaVersion: registeredOp.Descriptor.SchemaVersion,
                payloadUtf8: returnPayload,
                businessKey: context.TaskSpec.BusinessKey));

            effects = new CrawlEffects(
                results: mergedResults,
                childTasks: effects.ChildTasks,
                assetRequests: effects.AssetRequests,
                assetContents: effects.AssetContents,
                events: effects.Events,
                checkpoints: effects.Checkpoints);
        }

        var latestCheckpoint = effects.Checkpoints.Count > 0 ? effects.Checkpoints[^1] : null;
        return TaskExecutionOutcome.Succeeded(effects, latestCheckpoint);
    }

    /// <inheritdoc />
    public async ValueTask<TaskExecutionOutcome> DispatchHandlerAsync(
        TaskDispatchContext context,
        CrawlResponse response,
        IRequestExecutor requestExecutor,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(response);
        ArgumentNullException.ThrowIfNull(requestExecutor);

        var handlerId = context.TaskSpec.HandlerId
            ?? throw new InvalidOperationException("HandlerRequest task requires a non-empty HandlerId.");

        var registeredSpider = ResolveAndValidateSpider(context.SpiderId, context.SpiderVersionHash);
        if (!registeredSpider.Handlers.TryGetValue(handlerId, out var registeredHandler))
        {
            throw new InvalidOperationException(
                $"Handler '{handlerId}' is not registered on Spider '{context.SpiderId}'.");
        }

        var (crawlContext, sessionContext) = await CreateCrawlContextAsync(
            context,
            registeredSpider.Definition.PackageVersion.ContentHash,
            requestExecutor,
            ct).ConfigureAwait(false);

        var spider = registeredSpider.Factory(_serviceProvider);
        await registeredHandler.Invoker(spider, response, crawlContext, ct).ConfigureAwait(false);

        if (sessionContext.IsDirty)
        {
            await sessionContext.SaveAsync(ct).ConfigureAwait(false);
        }

        var effects = crawlContext.CollectEffects();
        var latestCheckpoint = effects.Checkpoints.Count > 0 ? effects.Checkpoints[^1] : null;
        return TaskExecutionOutcome.Succeeded(effects, latestCheckpoint);
    }

    private RegisteredSpider ResolveAndValidateSpider(SpiderId spiderId, string expectedVersionHash)
    {
        if (!_registry.TryGetRegisteredSpider(spiderId, out var registeredSpider) || registeredSpider is null)
        {
            throw new InvalidOperationException($"Spider '{spiderId}' is not registered in SpiderRegistrationRegistry.");
        }

        if (!string.IsNullOrWhiteSpace(expectedVersionHash) &&
            !string.Equals(
                registeredSpider.Definition.PackageVersion.ContentHash,
                expectedVersionHash.Trim(),
                StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Spider version mismatch for '{spiderId}': task requires '{expectedVersionHash}' but registered package has '{registeredSpider.Definition.PackageVersion.ContentHash}' (Design 01 §6).");
        }

        return registeredSpider;
    }

    private async ValueTask<(CrawlContext CrawlContext, SessionContext SessionContext)> CreateCrawlContextAsync(
        TaskDispatchContext context,
        string resolvedVersionHash,
        IRequestExecutor requestExecutor,
        CancellationToken ct)
    {
        var sourceId = string.IsNullOrWhiteSpace(context.TaskSpec.SourceId)
            ? context.SpiderId.Value
            : context.TaskSpec.SourceId;
        var sessionId = context.TaskSpec.SessionId;

        SessionSnapshot? initialSnapshot = null;
        if (sessionId is { IsValid: true } sid)
        {
            initialSnapshot = await _sessionStore.GetAsync(context.TenantId, sourceId, sid, ct).ConfigureAwait(false);
        }

        var sessionContext = new SessionContext(
            context.TenantId,
            sourceId,
            sessionId,
            initialSnapshot,
            _sessionStore);

        var reqExecContext = new RequestExecutionContext(
            RunId: context.RunId,
            TaskId: context.TaskId,
            Attempt: context.Attempt,
            TenantId: context.TenantId,
            SolutionId: context.SolutionId,
            SpiderId: context.SpiderId,
            SpiderVersion: resolvedVersionHash,
            PolicyRevision: context.PolicyRevision,
            SessionId: sessionId,
            MaxBufferedBytes: context.MaxBufferedBytes,
            TraceId: context.TraceId,
            TaskClass: context.TaskClass);

        var crawlClient = new SdkCrawlClientAdapter(requestExecutor, reqExecContext);
        var crawlContext = new CrawlContext(
            context.RunId,
            context.TaskId,
            context.Attempt,
            context.TenantId,
            context.SolutionId,
            context.SpiderId,
            resolvedVersionHash,
            crawlClient,
            sessionContext,
            context.TaskSpec.BusinessKey,
            ct);

        return (crawlContext, sessionContext);
    }

    private static bool ShouldAutoEmitReturnPayload(
        ReadOnlyMemory<byte> returnPayload,
        IReadOnlyList<ResultEmission> existingResults,
        string outputSchemaName)
    {
        if (returnPayload.IsEmpty)
        {
            return false;
        }

        if (returnPayload.Span.SequenceEqual(JsonNullBytes))
        {
            return false;
        }

        var normalizedOutput = NormalizeSchemaTypeName(outputSchemaName);

        // Prevent duplicate emission if the Operation explicitly called EmitResultAsync with the identical payload (Design 01 §3, WP04B-17).
        for (var i = 0; i < existingResults.Count; i++)
        {
            var existing = existingResults[i];
            if (existing.PayloadUtf8.Span.SequenceEqual(returnPayload.Span))
            {
                var normalizedExisting = NormalizeSchemaTypeName(existing.SchemaName);
                if (string.Equals(normalizedExisting, normalizedOutput, StringComparison.Ordinal) ||
                    normalizedExisting.EndsWith(normalizedOutput, StringComparison.Ordinal) ||
                    normalizedOutput.EndsWith(normalizedExisting, StringComparison.Ordinal))
                {
                    return false;
                }
            }
        }

        return true;
    }

    private static string NormalizeSchemaTypeName(string schemaName)
    {
        var trimmed = schemaName.Trim().TrimEnd('?');
        return trimmed switch
        {
            "string" => "System.String",
            "bool" => "System.Boolean",
            "byte" => "System.Byte",
            "sbyte" => "System.SByte",
            "char" => "System.Char",
            "short" => "System.Int16",
            "ushort" => "System.UInt16",
            "int" => "System.Int32",
            "uint" => "System.UInt32",
            "long" => "System.Int64",
            "ulong" => "System.UInt64",
            "float" => "System.Single",
            "double" => "System.Double",
            "decimal" => "System.Decimal",
            "object" => "System.Object",
            _ => trimmed,
        };
    }
}
