using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Generated.Crawler_Tests_Contract;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Registration;
using Crawler.Sdk.Serialization;
using Crawler.Sdk.Spiders;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed record ContractPriceQueryInput(string Sku, string Currency);

public sealed record ContractPriceResult(string Sku, decimal Price, string Currency, string SignatureHeaderEcho);

public sealed record ContractCatalogPageDto(IReadOnlyList<string> Skus, string? NextCursor);

/// <summary>
/// Real multi-operation D01 contract Spider compiled directly by <c>Crawler.Generators</c> during build.
/// Demonstrates ordinary C# HMAC signing, imperative + declarative execution, and offline compute with zero Middleware chains.
/// </summary>
[Spider("contract.ecommerce", Version = "1.0.0", Description = "D01 contract verification spider", Capabilities = ["http", "assets"])]
public sealed class ContractEcommerceSpider : Spider
{
    public override async IAsyncEnumerable<TaskSpec> SeedAsync(
        SpiderContext context,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        await foreach (var pageCursor in context.ReadInputAsync<string>(ct: ct))
        {
            yield return TaskSpecs.Handler(
                "parse.catalog",
                Request.Get("ecommerce", $"/catalog?cursor={Uri.EscapeDataString(pageCursor)}"),
                businessKey: $"page:{pageCursor}");
        }
    }

    [SpiderOperation("price.query", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<ContractPriceResult> QueryPriceAsync(
        ContractPriceQueryInput input,
        CrawlContext ctx,
        CancellationToken ct)
    {
        var sessionToken = ctx.Session.GetToken("auth") ?? "anon-session";
        var target = RequestTarget.ForSource("ecommerce", "/api/v1/price", ctx.Session.Id, method: "POST");

        return await ctx.Http.SendJsonAsync<ContractPriceResult>(
            target,
            req =>
            {
                req.WithJsonBody(input);
                SignWithOrdinaryHmac(req, sessionToken, timestampSeconds: 1734480000L);
            },
            ct: ct);
    }

    [SpiderOperation("price.normalize", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask NormalizeOfflineAsync(ContractPriceQueryInput input, CrawlContext ctx, CancellationToken ct)
    {
        // Pure offline computation: zero HTTP calls.
        var normalized = new ContractPriceResult(input.Sku.Trim().ToUpperInvariant(), 0m, input.Currency.ToUpperInvariant(), "offline");
        await ctx.EmitResultAsync(normalized, resultKey: $"norm:{normalized.Sku}", ct: ct);
    }

    [CrawlHandler("parse.catalog", Description = "Parses catalog page and emits composable results, tasks, assets, events, and checkpoint.")]
    public async ValueTask ParseCatalogAsync(CrawlResponse response, CrawlContext ctx, CancellationToken ct)
    {
        var page = await response.ReadJsonAsync<ContractCatalogPageDto>(ct: ct);
        foreach (var sku in page.Skus)
        {
            await ctx.EmitResultAsync(new { Sku = sku, Source = "catalog" }, ct: ct);
            await ctx.EmitTaskAsync(
                TaskSpecs.Operation("price.query", new ContractPriceQueryInput(sku, "USD"), businessKey: sku, sourceId: "ecommerce"),
                ct: ct);
            await ctx.EmitAssetRequestAsync(
                new AssetRequest(Request.Get("ecommerce", $"/media/{sku}.png"), logicalName: $"{sku}.png", maxBytes: 4 * 1024 * 1024),
                ct: ct);
        }

        if (!string.IsNullOrWhiteSpace(page.NextCursor))
        {
            await ctx.EmitTaskAsync(
                TaskSpecs.Handler("parse.catalog", Request.Get("ecommerce", $"/catalog?cursor={Uri.EscapeDataString(page.NextCursor)}")),
                ct: ct);
            await ctx.SaveCheckpointAsync(
                new CheckpointUpdate("pagination", 1, Encoding.UTF8.GetBytes($"{{\"cursor\":\"{page.NextCursor}\"}}"), page.NextCursor),
                ct: ct);
        }

        await ctx.EmitEventAsync(
            new EventEmission(new EventId($"page-parsed-{ctx.TaskId}"), "catalog.page.parsed", 1, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow),
            ct: ct);
    }

    private static void SignWithOrdinaryHmac(RequestBuilder req, string secret, long timestampSeconds)
    {
        var canonicalBody = req.GetCanonicalBodyBytes();
        var ts = timestampSeconds.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var signingInput = Encoding.UTF8.GetBytes($"{req.Method}|{req.BuildEffectiveUri().OriginalString}|{ts}|");

        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(secret));
        var combined = new byte[signingInput.Length + canonicalBody.Length];
        signingInput.CopyTo(combined, 0);
        canonicalBody.Span.CopyTo(combined.AsSpan(signingInput.Length));

        var sigHex = Convert.ToHexStringLower(hmac.ComputeHash(combined));
        req.SetHeader("X-Contract-Ts", ts);
        req.SetHeader("X-Contract-Sig", sigHex);
        req.MarkSignedHeaders("X-Contract-Ts", "X-Contract-Sig");
    }
}

public sealed class SdkContractTests
{
    [Fact]
    public async Task CompileTimeGeneratedRegistry_ExecutesImperativeSignedOperation_DeclarativeHandler_AndOfflineCompute()
    {
        // Directly exercises the REAL compile-time generated registry emitted into Crawler.Tests.Contract by Crawler.Generators!
        var registry = GeneratedSpiderRegistry.CreateRegistry();
        var spiderId = new SpiderId("contract.ecommerce");

        // Also verify assembly-level [SpiderRegistrationAttribute] discovery + PackageVersionKey override path.
        var overrideKey = new PackageVersionKey("Crawler.Tests.Contract", "1.0.0", "artifact-sha256-override");
        var discoveredRegistry = new SpiderRegistrationRegistry();
        Assert.True(discoveredRegistry.RegisterFromAssembly(typeof(ContractEcommerceSpider).Assembly, overrideKey));
        Assert.True(discoveredRegistry.TryGetSpider(spiderId, out var overriddenDef));
        Assert.Equal(overrideKey, overriddenDef!.PackageVersion);

        Assert.True(registry.TryGetRegisteredSpider(spiderId, out var registeredSpider));
        Assert.NotNull(registeredSpider);
        Assert.Equal("1.0.0", registeredSpider!.Definition.PackageVersion.Version);
        Assert.Contains("http", registeredSpider.Definition.Capabilities);
        Assert.Contains("assets", registeredSpider.Definition.Capabilities);

        // Verify ISpiderCatalog contract view matches compiled registration.
        ISpiderCatalog catalog = registry;
        Assert.True(catalog.TryGetOperation(spiderId, "price.query", out var priceOpDesc));
        Assert.NotNull(priceOpDesc);
        Assert.True(priceOpDesc!.IsPublic);
        Assert.True(catalog.TryGetOperation(spiderId, "price.normalize", out var normOpDesc));
        Assert.False(normOpDesc!.IsPublic);
        Assert.True(catalog.TryGetHandler(spiderId, "parse.catalog", out var handlerDesc));
        Assert.NotNull(handlerDesc);

        var spider = registeredSpider.Factory(null);
        var client = new RecordingCrawlClient();
        var tenant = new TenantId("tenant-contract");
        var session = new SessionContext(tenant, "ecommerce", new SessionId("sess-contract"));
        session.SetToken("auth", "test-only-hmac-key");

        var ctx = new CrawlContext(
            new RunId("run-d01"),
            new GlobalTaskId(9007199254740995L),
            AttemptEpoch.Initial,
            tenant,
            new SolutionId("sol-d01"),
            spiderId,
            registeredSpider.Definition.PackageVersion.ContentHash,
            client,
            session);

        // 1. Imperative Operation with ordinary C# post-admission signing.
        var priceOp = registeredSpider.Operations["price.query"];
        var inputUtf8 = SpiderJsonSerializer.SerializeToUtf8Bytes(new ContractPriceQueryInput("SKU-01", "USD"));
        var outputUtf8 = await priceOp.Invoker(spider, inputUtf8, ctx, CancellationToken.None);
        var priceResult = SpiderJsonSerializer.Deserialize<ContractPriceResult>(outputUtf8);

        Assert.Equal("SKU-01", priceResult.Sku);
        Assert.Equal(99.95m, priceResult.Price);
        Assert.Equal(64, priceResult.SignatureHeaderEcho.Length); // SHA-256 hex signature constructed post-admission.
        Assert.Single(client.CapturedPreparedRequests);
        Assert.True(client.CapturedPreparedRequests[0].IsSigned);
        Assert.Contains("X-Contract-Sig", client.CapturedPreparedRequests[0].SignedHeaderNames);

        // 2. Offline Compute Operation performs zero HTTP calls.
        var callsBeforeOffline = client.CapturedPreparedRequests.Count;
        var offlineOp = registeredSpider.Operations["price.normalize"];
        var offlineInput = SpiderJsonSerializer.SerializeToUtf8Bytes(new ContractPriceQueryInput(" sku-offline ", "eur"));
        var offlineOut = await offlineOp.Invoker(spider, offlineInput, ctx, CancellationToken.None);
        Assert.True(offlineOut.IsEmpty);
        Assert.Equal(callsBeforeOffline, client.CapturedPreparedRequests.Count);

        // 3. Declarative Handler emits simultaneous results + child tasks + assets + checkpoint + event.
        var catalogPayload = SpiderJsonSerializer.SerializeToUtf8Bytes(new ContractCatalogPageDto(["SKU-A", "SKU-B"], "cursor-2"));
        using var bodyStream = new MemoryStream(catalogPayload);
        await using var response = new CrawlResponse(
            new TransportMetadata(200, new Uri("https://ecommerce.local/catalog")),
            new StreamingResponseBody(bodyStream));

        var catalogHandler = registeredSpider.Handlers["parse.catalog"];
        await catalogHandler.Invoker(spider, response, ctx, CancellationToken.None);

        var effects = ctx.CollectEffects();
        Assert.Equal(3, effects.Results.Count);      // 1 offline + 2 catalog items
        Assert.Equal(3, effects.ChildTasks.Count);   // 2 price.query operations + 1 next-page handler
        Assert.Equal(2, effects.AssetRequests.Count);
        Assert.Single(effects.Checkpoints);
        Assert.Single(effects.Events);

        // 4. Streaming SeedAsync without pre-known totals.
        var spiderCtx = new SpiderContext(
            new RunId("run-seed"),
            tenant,
            new SolutionId("sol-d01"),
            spiderId,
            registeredSpider.Definition.PackageVersion.ContentHash,
            rawInputs: StreamCursors(["c1", "c2"]));

        var seeds = new List<TaskSpec>();
        await foreach (var seed in spider.SeedAsync(spiderCtx, CancellationToken.None))
        {
            seeds.Add(seed);
        }

        Assert.Equal(2, seeds.Count);
        Assert.All(seeds, static s => Assert.Equal(TaskKind.HandlerRequest, s.TaskKind));
    }

    [Fact]
    public void DurableSpecsAndContracts_RoundTripCleanlyThroughSystemTextJson()
    {
        var spiderId = new SpiderId("contract.ecommerce");
        var versionHash = "sha256-test-hash";

        var bodyVariants = new BodySpec[]
        {
            EmptyBodySpec.Instance,
            new BytesBodySpec(new byte[] { 1, 2, 3, 4 }, "application/octet-stream"),
            new JsonUtf8BodySpec(Encoding.UTF8.GetBytes("{\"k\":1}")),
            new FormBodySpec([new("a", "1"), new("a", "2")]),
            new StoredAssetBodySpec(new AssetId("asset-99"), "application/pdf", 10240),
        };

        foreach (var body in bodyVariants)
        {
            var req = new RequestSpec(
                method: "POST",
                uri: new Uri("/submit", UriKind.Relative),
                sourceId: "ecommerce",
                headers: [new("Accept", "application/json")],
                body: body,
                responseMode: ResponseMode.Auto,
                sessionId: new SessionId("sess-1"),
                idempotency: IdempotencyClass.ConditionalIdempotent,
                isSigned: false);

            var task = TaskSpecs.Handler("parse.catalog", req, businessKey: "bk-1", priority: PriorityClass.High)
                .WithBinding(spiderId, versionHash, new GlobalTaskId(9007199254740999L), childOrdinal: 3);

            task.ValidateBoundForPersistence();

            var json = JsonSerializer.Serialize(task, SpiderJsonSerializer.DefaultOptions);
            Assert.Contains("\"9007199254740999\"", json, StringComparison.Ordinal);

            var restored = JsonSerializer.Deserialize<TaskSpec>(json, SpiderJsonSerializer.DefaultOptions);
            Assert.NotNull(restored);
            Assert.Equal(task.TaskKind, restored!.TaskKind);
            Assert.Equal(task.SpiderId, restored.SpiderId);
            Assert.Equal(task.SpiderVersionHash, restored.SpiderVersionHash);
            Assert.Equal(task.HandlerId, restored.HandlerId);
            Assert.Equal(task.ParentTaskId, restored.ParentTaskId);
            Assert.Equal(task.ChildOrdinal, restored.ChildOrdinal);
            Assert.NotNull(restored.Request);
            Assert.Equal(body.GetType(), restored.Request!.Body.GetType());
        }

        // Verify ResourcePolicy limit=0 explicitly serializes and preserves block-admission semantics.
        var zeroPolicy = new ResourcePolicy(
            ResourceScopeKind.Source,
            "ecommerce",
            ResourceKind.RequestConcurrency,
            limit: 0,
            revision: PolicyRevision.Zero.Next(),
            enforcementState: PolicyEnforcementState.Draining);

        var policyJson = JsonSerializer.Serialize(zeroPolicy, SpiderJsonSerializer.DefaultOptions);
        var restoredPolicy = JsonSerializer.Deserialize<ResourcePolicy>(policyJson, SpiderJsonSerializer.DefaultOptions);
        Assert.NotNull(restoredPolicy);
        Assert.Equal(0L, restoredPolicy!.Limit);
        Assert.Equal(PolicyEnforcementState.Draining, restoredPolicy.EnforcementState);

        // Verify SpiderPackageManifest round-trip per Design 05 §2.
        var manifest = new SpiderPackageManifest(
            ManifestVersion: 1,
            PackageId: "product.catalog",
            Version: "1.1.0",
            SdkVersion: "0.1.0",
            Runtime: "managed",
            EntryAssembly: "Product.Spider.dll",
            EntryType: "Crawler.Generated.Product_Spider.GeneratedSpiderRegistry",
            Spiders: [new SpiderManifestEntry(spiderId, ["price.query", "price.normalize"], ["parse.catalog"])],
            Capabilities: ["http", "assets"],
            ConfigurationSchema: "schemas/config.json");

        var manifestJson = JsonSerializer.Serialize(manifest, SpiderJsonSerializer.DefaultOptions);
        var restoredManifest = JsonSerializer.Deserialize<SpiderPackageManifest>(manifestJson, SpiderJsonSerializer.DefaultOptions);
        Assert.NotNull(restoredManifest);
        Assert.Equal("product.catalog", restoredManifest!.PackageId);
        Assert.Single(restoredManifest.Spiders);

        // Verify FrontierProgressSnapshot.Blocked and CommitBatchRequest fence contracts (WP01-09).
        var progress = new FrontierProgressSnapshot(
            new RunId("run-1"),
            Discovered: 10,
            Admitted: 9,
            Duplicate: 1,
            Blocked: 2,
            Ready: 3,
            Leased: 1,
            Active: 1,
            RetryWait: 1,
            Succeeded: 1,
            Dead: 0,
            Cancelled: 0,
            Unexpanded: 0,
            TransferPending: 0,
            OldestReadyAtUtc: null,
            AllProducersSealed: false);
        Assert.Equal(2L, progress.Blocked);

        var commitReq = new CommitBatchRequest(
            new RunId("run-1"),
            new PartitionId(0),
            ExpectedRunRevision: PolicyRevision.Zero.Next(),
            Items: [],
            PartitionOwnerEpoch: 4);
        Assert.Equal(1L, commitReq.ExpectedRunRevision.Value);
        Assert.Equal(4L, commitReq.PartitionOwnerEpoch);

        // Verify duplicate registration is rejected at runtime as well.
        var registry = GeneratedSpiderRegistry.CreateRegistry();
        Assert.Throws<InvalidOperationException>(() => GeneratedSpiderRegistry.Instance.Register(registry));
    }

    private static async IAsyncEnumerable<ReadOnlyMemory<byte>> StreamCursors(string[] cursors)
    {
        foreach (var cursor in cursors)
        {
            await Task.Yield();
            yield return SpiderJsonSerializer.SerializeToUtf8Bytes(cursor);
        }
    }

    private sealed class RecordingCrawlClient : ICrawlClient
    {
        public List<PreparedRequest> CapturedPreparedRequests { get; } = [];

        public ValueTask<CrawlResponse> SendAsync(RequestSpec spec, CancellationToken ct = default)
        {
            var prepared = new RequestBuilder(spec.ToTarget()).BuildPreparedRequest();
            CapturedPreparedRequests.Add(prepared);
            return ValueTask.FromResult(new CrawlResponse(
                new TransportMetadata(200, new Uri("https://ecommerce.local/ok")),
                new EmptyResponseBody()));
        }

        public ValueTask<CrawlResponse> SendAsync(
            RequestTarget target,
            Action<RequestBuilder> configureAndSign,
            CancellationToken ct = default)
        {
            var builder = new RequestBuilder(target);
            configureAndSign(builder);
            var prepared = builder.BuildPreparedRequest();
            CapturedPreparedRequests.Add(prepared);

            var sigHeader = prepared.Headers.FirstOrDefault(static h =>
                string.Equals(h.Key, "X-Contract-Sig", StringComparison.OrdinalIgnoreCase)).Value ?? string.Empty;

            var input = SpiderJsonSerializer.Deserialize<ContractPriceQueryInput>(prepared.BodyBytes);
            var dto = new ContractPriceResult(input.Sku, 99.95m, input.Currency, sigHeader);
            var bytes = SpiderJsonSerializer.SerializeToUtf8Bytes(dto);
            var stream = new MemoryStream(bytes);
            return ValueTask.FromResult(new CrawlResponse(
                new TransportMetadata(200, new Uri("https://ecommerce.local/api/v1/price")),
                new StreamingResponseBody(stream)));
        }

        public async ValueTask<TResponse> SendJsonAsync<TResponse>(
            RequestSpec spec,
            JsonTypeInfo<TResponse>? typeInfo = null,
            CancellationToken ct = default)
        {
            await using var response = await SendAsync(spec, ct);
            return await response.ReadJsonAsync(typeInfo, ct: ct);
        }

        public async ValueTask<TResponse> SendJsonAsync<TResponse>(
            RequestTarget target,
            Action<RequestBuilder> configureAndSign,
            JsonTypeInfo<TResponse>? typeInfo = null,
            CancellationToken ct = default)
        {
            await using var response = await SendAsync(target, configureAndSign, ct);
            return await response.ReadJsonAsync(typeInfo, ct: ct);
        }
    }
}
