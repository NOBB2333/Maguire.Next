using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Crawler.Delivery;
using Crawler.Runtime.Incremental;
using Crawler.Transport.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;
using EventId = Crawler.Abstractions.Identifiers.EventId;

namespace Crawler.Tests.Unit;

public sealed class IncrementalAndDeliveryTests
{
    [Fact]
    public void AdaptiveRefreshScheduler_UnchangedItems_NeverExceedMaxRefreshInterval_AndResetOnChange()
    {
        var scheduler = new AdaptiveRefreshScheduler();
        var policy = new RefreshGroupPolicy(
            groupId: "prices",
            tenantId: new TenantId("tenant-a"),
            sourceId: "shop-api",
            minRefreshInterval: TimeSpan.FromMinutes(1),
            baseRefreshInterval: TimeSpan.FromMinutes(5),
            maxRefreshInterval: TimeSpan.FromHours(1),
            unchangedBackoffMultiplier: 2.0,
            changedResetFactor: 0.25,
            fullRescanInterval: TimeSpan.FromHours(6));

        var now = new DateTimeOffset(2026, 12, 18, 0, 0, 0, TimeSpan.Zero);
        RefreshScheduleRecord? current = null;

        // 200 consecutive unchanged checks must NEVER decay to infinite interval or overflow ticks.
        for (var i = 0; i < 200; i++)
        {
            var wasFull = i == 0;
            current = scheduler.ComputeNextSchedule(policy, current, "sku-100", changed: false, now, wasFullRescan: wasFull);
            Assert.True(
                current.CurrentInterval >= policy.MinRefreshInterval && current.CurrentInterval <= policy.MaxRefreshInterval,
                $"Iteration {i}: interval {current.CurrentInterval} violated hard SLA [{policy.MinRefreshInterval}, {policy.MaxRefreshInterval}].");
            now = now.AddMinutes(30);
        }

        Assert.NotNull(current);
        Assert.Equal(policy.MaxRefreshInterval, current!.CurrentInterval);
        Assert.Equal(200, current.ConsecutiveUnchanged);
        Assert.True(scheduler.IsFullRescanDue(policy, current, now));

        // Real business change immediately resets consecutive unchanged counter and tightens interval within bounds.
        var afterChange = scheduler.ComputeNextSchedule(policy, current, "sku-100", changed: true, now, newCursor: "cur-9");
        Assert.Equal(0, afterChange.ConsecutiveUnchanged);
        Assert.True(afterChange.CurrentInterval <= policy.BaseRefreshInterval);
        Assert.True(afterChange.CurrentInterval >= policy.MinRefreshInterval);
        Assert.Equal(now, afterChange.LastChangedAtUtc);
        Assert.Equal("cur-9", afterChange.LastCursor);
    }

    [Fact]
    public async Task SinglePassHashingStream_ChunkedReads_ComputesExactSha256WithZeroDoubleReads()
    {
        var payload = new byte[12_345];
        RandomNumberGenerator.Fill(payload);
        var expectedSha = Convert.ToHexStringLower(SHA256.HashData(payload));

        await using var underlying = new ReadOnceTrackingStream(payload);
        await using var hashing = new SinglePassHashingStream(underlying, leaveOpen: true);

        Assert.False(hashing.CanSeek);

        using var collected = new MemoryStream();
        int[] chunkSizes = [1, 17, 63, 256, 1024, 13, 4096];
        var chunkIdx = 0;

        // Exercise ReadByte, Span Read, byte[] ReadAsync, and Memory ReadAsync across irregular chunk sizes.
        var firstByte = hashing.ReadByte();
        Assert.Equal(payload[0], firstByte);
        collected.WriteByte((byte)firstByte);

        while (true)
        {
            var size = chunkSizes[chunkIdx++ % chunkSizes.Length];
            var buf = new byte[size];
            int n;
            if (chunkIdx % 3 == 0)
            {
                n = hashing.Read(buf.AsSpan());
            }
            else if (chunkIdx % 3 == 1)
            {
                n = await hashing.ReadAsync(buf.AsMemory());
            }
            else
            {
                n = await hashing.ReadAsync(buf, 0, buf.Length);
            }

            if (n == 0)
            {
                break;
            }

            collected.Write(buf, 0, n);
        }

        var actualSha = hashing.CompleteAndGetHashHex();
        // Calling CompleteAndGetHashHex again must be idempotent.
        Assert.Equal(actualSha, hashing.CompleteAndGetHashHex());
        Assert.Equal(expectedSha, actualSha);
        Assert.Equal(payload.Length, hashing.BytesRead);
        Assert.Equal(payload.Length, underlying.TotalBytesRead);
        Assert.Equal(payload, collected.ToArray());
    }

    [Fact]
    public async Task FourLayerIncrementalEngine_P16_ZeroChange304_ParserUpgradeRefetch_AndTenPercentDelta()
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero));
        var outbox = new InMemoryOutboxStore(clock);
        var stateStore = new InMemoryIncrementalStateStore(outbox);
        var engine = new FourLayerIncrementalEngine(stateStore, timeProvider: clock);

        var tenantA = new TenantId("tenant-a");
        var tenantB = new TenantId("tenant-b");
        var policy = new RefreshGroupPolicy(
            "catalog-prices",
            tenantA,
            "src-shop",
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(10),
            TimeSpan.FromHours(1));

        // 1. Seed 20 products (HTTP 200 OK) with parser v1 / schema 1.
        for (var i = 1; i <= 20; i++)
        {
            var sku = $"SKU-{i:D3}";
            var url = $"https://shop.example/products/{sku}";
            var validatorKey = new RequestValidatorKey(tenantA, "src-shop", "auth-a", "en-US", url);
            var bodyJson = $"{{\"sku\":\"{sku}\",\"price\":{10 + i}.00,\"serverTs\":1}}";
            await using var ms = new MemoryStream(Encoding.UTF8.GetBytes(bodyJson));

            var outcome = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy,
                validatorKey,
                entityType: "product_price",
                entityKey: sku,
                parserVersion: "v1",
                schemaVersion: 1,
                httpStatusCode: 200,
                responseBodyStream: ms,
                responseETag: $"\"etag-{sku}-v1\"",
                responseLastModified: clock.GetUtcNow(),
                cachedPayloadRef: $"obj://tenant-a/{sku}/v1",
                parseBusinessPayloadAsync: ParseProductPayloadAsync,
                buildChangedEvent: p => BuildPriceChangedEvent(sku, p, clock.GetUtcNow())));

            Assert.False(outcome.RequiresFullRefetch);
            Assert.Equal(BusinessUpsertStatus.Inserted, outcome.BusinessOutcome!.Status);
            Assert.Equal(1L, outcome.BusinessOutcome.HistoryVersionCreated);
            Assert.True(outcome.BusinessOutcome.ChangedEventEmitted);
        }

        Assert.Equal(20, outbox.SnapshotAll().Count);

        // Strict validator isolation: tenant B / different authScope / different varyKey MUST NOT see tenant A's validator!
        var crossTenantHeaders = await engine.BuildConditionalHeadersAsync(
            new RequestValidatorKey(tenantB, "src-shop", "auth-a", "en-US", "https://shop.example/products/SKU-001"),
            "v1",
            1);
        Assert.False(crossTenantHeaders.HasUsableValidator);
        Assert.Null(crossTenantHeaders.IfNoneMatch);

        var crossAuthHeaders = await engine.BuildConditionalHeadersAsync(
            new RequestValidatorKey(tenantA, "src-shop", "auth-b", "en-US", "https://shop.example/products/SKU-001"),
            "v1",
            1);
        Assert.False(crossAuthHeaders.HasUsableValidator);

        var crossVaryHeaders = await engine.BuildConditionalHeadersAsync(
            new RequestValidatorKey(tenantA, "src-shop", "auth-a", "de-DE", "https://shop.example/products/SKU-001"),
            "v1",
            1);
        Assert.False(crossVaryHeaders.HasUsableValidator);

        // 2. P16 0% change pass with HTTP 304 Not Modified -> 0 body downloaded, 0 new history rows, 0 new changed events!
        clock.Advance(TimeSpan.FromMinutes(10));
        for (var i = 1; i <= 20; i++)
        {
            var sku = $"SKU-{i:D3}";
            var key = new RequestValidatorKey(tenantA, "src-shop", "auth-a", "en-US", $"https://shop.example/products/{sku}");
            var cond = await engine.BuildConditionalHeadersAsync(key, "v1", 1);
            Assert.True(cond.HasUsableValidator);
            Assert.Equal($"\"etag-{sku}-v1\"", cond.IfNoneMatch);

            var outcome304 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy,
                key,
                "product_price",
                sku,
                "v1",
                1,
                httpStatusCode: 304));

            Assert.False(outcome304.RequiresFullRefetch);
            Assert.True(outcome304.WasNotModified304);
            Assert.Equal(0L, outcome304.BodyBytesDownloaded);
            Assert.Equal(BusinessUpsertStatus.UnchangedSkipped, outcome304.BusinessOutcome!.Status);
            Assert.Null(outcome304.BusinessOutcome.HistoryVersionCreated);
            Assert.False(outcome304.BusinessOutcome.ChangedEventEmitted);
            Assert.Single(await stateStore.ListBusinessEntityHistoryAsync(tenantA, "product_price", sku));
        }

        Assert.Equal(20, outbox.SnapshotAll().Count); // Still 20: ZERO new changed events!

        // 3. 0% business change on HTTP 200 (raw serverTs changed, canonical business hash unchanged) -> 0 history, 0 events!
        clock.Advance(TimeSpan.FromMinutes(10));
        {
            var sku = "SKU-001";
            var key = new RequestValidatorKey(tenantA, "src-shop", "auth-a", "en-US", $"https://shop.example/products/{sku}");
            await using var ms = new MemoryStream(Encoding.UTF8.GetBytes("{\"sku\":\"SKU-001\",\"price\":11.00,\"serverTs\":9999}"));

            var outcome200Unchanged = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy,
                key,
                "product_price",
                sku,
                "v1",
                1,
                httpStatusCode: 200,
                responseBodyStream: ms,
                responseETag: "\"etag-SKU-001-ts2\"",
                parseBusinessPayloadAsync: ParseProductPayloadAsync,
                buildChangedEvent: p => BuildPriceChangedEvent(sku, p, clock.GetUtcNow())));

            Assert.Equal(BusinessUpsertStatus.UnchangedSkipped, outcome200Unchanged.BusinessOutcome!.Status);
            Assert.Null(outcome200Unchanged.BusinessOutcome.HistoryVersionCreated);
            Assert.False(outcome200Unchanged.BusinessOutcome.ChangedEventEmitted);
            Assert.Equal(20, outbox.SnapshotAll().Count);
            Assert.Single(await stateStore.ListBusinessEntityHistoryAsync(tenantA, "product_price", sku));
        }

        // 4. Parser version bump (v1 -> v2) -> omits conditional headers AND rejects 304 requiring full refetch!
        {
            var key = new RequestValidatorKey(tenantA, "src-shop", "auth-a", "en-US", "https://shop.example/products/SKU-002");
            var bumpedCond = await engine.BuildConditionalHeadersAsync(key, "v2", 1);
            Assert.False(bumpedCond.HasUsableValidator);
            Assert.True(bumpedCond.ParserOrSchemaUpgraded);
            Assert.Null(bumpedCond.IfNoneMatch);

            var rejected304 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy,
                key,
                "product_price",
                "SKU-002",
                "v2",
                1,
                httpStatusCode: 304));
            Assert.True(rejected304.RequiresFullRefetch);
        }

        // 5. 10% change pass: 2 of 20 SKUs change price -> exact delta (2 new history rows, 2 new outbox events)!
        clock.Advance(TimeSpan.FromMinutes(10));
        var changedCount = 0;
        for (var i = 1; i <= 20; i++)
        {
            var sku = $"SKU-{i:D3}";
            var key = new RequestValidatorKey(tenantA, "src-shop", "auth-a", "en-US", $"https://shop.example/products/{sku}");
            var price = i <= 2 ? (100 + i) : (10 + i);
            await using var ms = new MemoryStream(Encoding.UTF8.GetBytes($"{{\"sku\":\"{sku}\",\"price\":{price}.00,\"serverTs\":3}}"));

            var res = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy,
                key,
                "product_price",
                sku,
                "v1",
                1,
                httpStatusCode: 200,
                responseBodyStream: ms,
                responseETag: $"\"etag-{sku}-p{price}\"",
                parseBusinessPayloadAsync: ParseProductPayloadAsync,
                buildChangedEvent: p => BuildPriceChangedEvent(sku, p, clock.GetUtcNow())));

            if (res.BusinessOutcome!.Status == BusinessUpsertStatus.Updated)
            {
                changedCount++;
                Assert.Equal(2L, res.BusinessOutcome.HistoryVersionCreated);
                Assert.True(res.BusinessOutcome.ChangedEventEmitted);
                Assert.Equal(2, (await stateStore.ListBusinessEntityHistoryAsync(tenantA, "product_price", sku)).Count);
            }
            else
            {
                Assert.Equal(BusinessUpsertStatus.UnchangedSkipped, res.BusinessOutcome.Status);
                Assert.Single(await stateStore.ListBusinessEntityHistoryAsync(tenantA, "product_price", sku));
            }
        }

        Assert.Equal(2, changedCount);
        Assert.Equal(22, outbox.SnapshotAll().Count);
    }

    [Fact]
    public async Task OutboxDispatcher_MaxPayloadGuard_ConfirmLossRedelivery_InboxDedup_BackoffAndDlq()
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var outbox = new InMemoryOutboxStore(clock);
        var inbox = new InMemoryInboxStore(clock);

        var receivedByBroker = new List<OutboxMessage>();
        var confirmLossTriggered = false;
        var transientPublisher = new DelegateEventPublisher((msg, _) =>
        {
            if (msg.EventType == "order.confirm_loss")
            {
                receivedByBroker.Add(msg);
                if (!confirmLossTriggered)
                {
                    confirmLossTriggered = true;
                    throw new TimeoutException("Broker confirm lost after receipt; token=top-secret-token");
                }

                return ValueTask.CompletedTask;
            }

            if (msg.EventType == "order.permanent_fail")
            {
                throw new InvalidOperationException("Downstream rejected Authorization: Bearer super-secret-jwt password=my-pw");
            }

            receivedByBroker.Add(msg);
            return ValueTask.CompletedTask;
        });

        var router = new EventRouter(
            new Dictionary<string, IEventPublisher> { ["primary"] = transientPublisher },
            [new EventRouteRule("order.", "orders.events", "primary")],
            new EventRouterOptions { MaxPayloadBytes = 4096 });

        var dispatcher = new OutboxDispatcher(
            outbox,
            router,
            new OutboxDispatcherOptions
            {
                BatchSize = 16,
                ClaimLease = TimeSpan.FromSeconds(10),
                MaxDeliveryAttempts = 3,
                BaseRetryDelay = TimeSpan.FromSeconds(1),
                MaxRetryDelay = TimeSpan.FromSeconds(10),
                MaxPayloadBytes = 4096,
                TimeProvider = clock,
            });

        // 1. Oversized full-response payload rejected & dead-lettered immediately (never sent to broker!).
        var oversizedId = new EventId("evt-oversized");
        var confirmLossId = new EventId("evt-confirm-loss");
        var permFailId = new EventId("evt-perm-fail");

        await outbox.EnqueueAsync(
        [
            new OutboxMessage(oversizedId, "orders.raw", "order.huge", new byte[8192], "k1", clock.GetUtcNow(), 0),
            new OutboxMessage(confirmLossId, "orders.raw", "order.confirm_loss", "{\"ok\":1}"u8.ToArray(), "k2", clock.GetUtcNow(), 0),
            new OutboxMessage(permFailId, "orders.raw", "order.permanent_fail", "{\"ok\":2}"u8.ToArray(), "k3", clock.GetUtcNow(), 0),
        ]);

        var pass1 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(3, pass1.ClaimedCount);
        Assert.Equal(0, pass1.DeliveredCount);
        Assert.Equal(2, pass1.FailedRetriedCount);
        Assert.Equal(1, pass1.DeadLetteredCount);

        var oversizedRec = await outbox.GetOutboxRecordAsync(oversizedId);
        Assert.Equal(OutboxStatus.DeadLettered, oversizedRec!.Status);
        Assert.DoesNotContain(receivedByBroker, m => m.EventId == oversizedId);

        // Confirm-loss message was received by broker once, NOT marked delivered in outbox, scheduled for +1s retry.
        var confirmLossRec1 = await outbox.GetOutboxRecordAsync(confirmLossId);
        Assert.Equal(OutboxStatus.Pending, confirmLossRec1!.Status);
        Assert.Equal(1, confirmLossRec1.DeliveryAttempts);
        Assert.DoesNotContain("top-secret-token", confirmLossRec1.LastError!, StringComparison.Ordinal);

        // Verify backoff hides retry until clock advances!
        var earlyPass = await dispatcher.DispatchOnceAsync();
        Assert.Equal(0, earlyPass.ClaimedCount);

        // Advance +1s: confirm-loss redelivers & succeeds; permFail fails attempt 2 (+2s backoff).
        clock.Advance(TimeSpan.FromSeconds(1));
        var pass2 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(2, pass2.ClaimedCount);
        Assert.Equal(1, pass2.DeliveredCount);
        Assert.Equal(1, pass2.FailedRetriedCount);
        Assert.Equal(OutboxStatus.Delivered, (await outbox.GetOutboxRecordAsync(confirmLossId))!.Status);

        // Advance +2s: permFail exhausts MaxDeliveryAttempts (3) -> DeadLettered with sanitized secret-free error!
        clock.Advance(TimeSpan.FromSeconds(2));
        var pass3 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(1, pass3.DeadLetteredCount);
        var permRec = await outbox.GetOutboxRecordAsync(permFailId);
        Assert.Equal(OutboxStatus.DeadLettered, permRec!.Status);
        Assert.Equal(3, permRec.DeliveryAttempts);
        Assert.DoesNotContain("super-secret-jwt", permRec.LastError!, StringComparison.Ordinal);
        Assert.DoesNotContain("my-pw", permRec.LastError!, StringComparison.Ordinal);

        // Broker received confirmLossId TWICE -> IdempotentInboxProcessor ensures business side effect runs ONCE!
        Assert.Equal(2, receivedByBroker.Count(m => m.EventId == confirmLossId));
        var processor = new IdempotentInboxProcessor(inbox, "billing-consumer");
        var businessSideEffects = 0;

        // First simulate transient handler failure -> inbox rolls back so redelivery still executes!
        var firstEnv = new ConsumedEventEnvelope(confirmLossId, "orders.events", "order.confirm_loss", "k2", "{\"ok\":1}"u8.ToArray(), "1", false, clock.GetUtcNow());
        await Assert.ThrowsAsync<IOException>(async () =>
            await processor.ProcessAsync(firstEnv, (_, _) => ValueTask.FromException(new IOException("DB blip"))));
        Assert.Equal(0, inbox.Count);

        // Now process BOTH broker deliveries -> first executes, second is skipped!
        var r1 = await processor.ProcessAsync(firstEnv, (_, _) => { businessSideEffects++; return ValueTask.CompletedTask; });
        var secondEnv = firstEnv with { DeliveryTagOrOffset = "2", Redelivered = true };
        var r2 = await processor.ProcessAsync(secondEnv, (_, _) => { businessSideEffects++; return ValueTask.CompletedTask; });

        Assert.Equal(InboxProcessResult.ProcessedFirstTime, r1);
        Assert.Equal(InboxProcessResult.DuplicateSkipped, r2);
        Assert.Equal(1, businessSideEffects);
    }

    [Fact]
    public async Task WebhookEventPublisher_BlocksSsrfAndDnsRebinding_DisablesRedirects_AndVerifiesHmacSha256()
    {
        var defaultValidator = new SsrfValidator(SsrfPolicy.Default);

        // 1. Cloud metadata IP 169.254.169.254 blocked immediately on construction!
        var ssrfEx = Assert.Throws<HttpTransportException>(() => new WebhookEventPublisher(
            new WebhookPublisherOptions
            {
                EndpointUri = new Uri("http://169.254.169.254/latest/meta-data/"),
                SigningSecret = "whsec-unit-test",
            },
            defaultValidator));
        Assert.Equal(ErrorCategory.SsrfBlocked, ssrfEx.Category);

        // 2. DNS rebinding attack: benign hostname resolves to 169.254.169.254 -> blocked inside ConnectCallback!
        using var rebindPublisher = new WebhookEventPublisher(
            new WebhookPublisherOptions
            {
                EndpointUri = new Uri("https://webhook.rebind.example/hook"),
                SigningSecret = "whsec-unit-test",
                DnsResolver = (_, _) => ValueTask.FromResult<IPAddress[]>([IPAddress.Parse("169.254.169.254")]),
            },
            defaultValidator);

        var testMsg = new OutboxMessage(new EventId("evt-wh-1"), "prices", "price.changed", "{\"price\":42}"u8.ToArray(), "sku-1", DateTimeOffset.UtcNow, 0);
        var rebindEx = await Assert.ThrowsAsync<HttpTransportException>(() => rebindPublisher.PublishAsync(testMsg).AsTask());
        Assert.Equal(ErrorCategory.SsrfBlocked, rebindEx.Category);

        // 3. Live loopback Kestrel webhook receiver verifying HMAC-SHA256 signature, AllowAutoRedirect=false, and non-2xx failure!
        string? capturedSig = null;
        string? capturedEventId = null;
        string? capturedTs = null;
        byte[]? capturedBody = null;

        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var app = builder.Build();

        app.MapPost("/webhook/ok", async (HttpContext ctx) =>
        {
            capturedSig = ctx.Request.Headers[WebhookEventPublisher.SignatureHeaderName].FirstOrDefault();
            capturedEventId = ctx.Request.Headers[WebhookEventPublisher.EventIdHeaderName].FirstOrDefault();
            capturedTs = ctx.Request.Headers[WebhookEventPublisher.TimestampHeaderName].FirstOrDefault();
            using var ms = new MemoryStream();
            await ctx.Request.Body.CopyToAsync(ms);
            capturedBody = ms.ToArray();
            return Results.Ok(new { accepted = true });
        });

        app.MapPost("/webhook/redirect", (HttpContext ctx) =>
        {
            ctx.Response.StatusCode = StatusCodes.Status302Found;
            ctx.Response.Headers.Location = "http://169.254.169.254/latest/meta-data/";
            return Task.CompletedTask;
        });

        app.MapPost("/webhook/fail", () => Results.StatusCode(StatusCodes.Status503ServiceUnavailable));

        await app.StartAsync();
        try
        {
            var bound = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            var baseUri = new Uri(bound, UriKind.Absolute);
            var loopbackValidator = new SsrfValidator(new SsrfPolicy
            {
                AllowLoopback = true,
                AllowedLoopbackPorts = new HashSet<int> { baseUri.Port },
            });

            const string secret = "whsec-live-hmac-secret-v7";
            using var okPub = new WebhookEventPublisher(
                new WebhookPublisherOptions { EndpointUri = new Uri(baseUri, "/webhook/ok"), SigningSecret = secret },
                loopbackValidator);

            await okPub.PublishAsync(testMsg);
            Assert.NotNull(capturedSig);
            Assert.Equal(testMsg.EventId.Value, capturedEventId);
            Assert.NotNull(capturedTs);
            Assert.NotNull(capturedBody);
            Assert.True(WebhookEventPublisher.VerifySignature(secret, capturedTs!, testMsg.EventId, capturedBody!, capturedSig));
            Assert.False(WebhookEventPublisher.VerifySignature("wrong-secret", capturedTs!, testMsg.EventId, capturedBody!, capturedSig));
            Assert.False(WebhookEventPublisher.VerifySignature(secret, capturedTs!, testMsg.EventId, "{\"price\":99}"u8, capturedSig));

            // 302 redirect MUST NOT be followed and must fail as non-2xx!
            using var redirPub = new WebhookEventPublisher(
                new WebhookPublisherOptions { EndpointUri = new Uri(baseUri, "/webhook/redirect"), SigningSecret = secret },
                loopbackValidator);
            var redirEx = await Assert.ThrowsAsync<WebhookDeliveryException>(() => redirPub.PublishAsync(testMsg).AsTask());
            Assert.Equal(302, redirEx.StatusCode);

            // 503 throws WebhookDeliveryException so OutboxDispatcher retries!
            using var failPub = new WebhookEventPublisher(
                new WebhookPublisherOptions { EndpointUri = new Uri(baseUri, "/webhook/fail"), SigningSecret = secret },
                loopbackValidator);
            var failEx = await Assert.ThrowsAsync<WebhookDeliveryException>(() => failPub.PublishAsync(testMsg).AsTask());
            Assert.Equal(503, failEx.StatusCode);
            Assert.Equal(ErrorCategory.ServerError5xx, failEx.Category);
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Fact]
    public async Task WP07_01_And_06_And_14_Concurrent304TouchNeverRevertsV2_NullCachedPayloadRefForcesRefetch_AndTenantValidation()
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 12, 18, 14, 0, 0, TimeSpan.Zero));
        var outbox = new InMemoryOutboxStore(clock);
        var stateStore = new InMemoryIncrementalStateStore(outbox);
        var engine = new FourLayerIncrementalEngine(stateStore, timeProvider: clock);

        var tenant = new TenantId("tenant-wp07-01");
        var policy = new RefreshGroupPolicy("grp", tenant, "src-1", TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1), TimeSpan.FromHours(1));
        var valKey = new RequestValidatorKey(tenant, "src-1", "anon", "en", "https://shop.test/sku-1");

        // WP07-06: Mismatched TenantId or SourceId rejected immediately in IncrementalResponseInput constructor!
        Assert.Throws<ArgumentException>(() => new IncrementalResponseInput(
            policy,
            new RequestValidatorKey(new TenantId("other-tenant"), "src-1", "anon", "en", "https://shop.test/sku-1"),
            "product", "sku-1", "v1", 1, httpStatusCode: 304));
        Assert.Throws<ArgumentException>(() => new IncrementalResponseInput(
            policy,
            new RequestValidatorKey(tenant, "other-source", "anon", "en", "https://shop.test/sku-1"),
            "product", "sku-1", "v1", 1, httpStatusCode: 304));

        // 1. Seed v1 with valid CachedPayloadRef at T0.
        var t0 = clock.GetUtcNow();
        await using (var s1 = new MemoryStream(Encoding.UTF8.GetBytes("{\"sku\":\"sku-1\",\"price\":10.00}")))
        {
            var r1 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy, valKey, "product", "sku-1", "v1", 1, 200,
                responseBodyStream: s1,
                responseETag: "\"v1\"",
                cachedPayloadRef: "obj://tenant/sku-1/v1",
                parseBusinessPayloadAsync: ParseProductPayloadAsync,
                buildChangedEvent: p => BuildPriceChangedEvent("sku-1", p, t0),
                checkedAtUtc: t0));
            Assert.Equal(BusinessUpsertStatus.Inserted, r1.BusinessOutcome!.Status);
            Assert.Equal(1L, r1.BusinessOutcome.Entity.Version);
        }

        // 2. Concurrent worker updates entity to v2 (price 99.00) at T1 = T0 + 2m.
        var t1 = t0.AddMinutes(2);
        await using (var s2 = new MemoryStream(Encoding.UTF8.GetBytes("{\"sku\":\"sku-1\",\"price\":99.00}")))
        {
            var r2 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy, valKey, "product", "sku-1", "v1", 1, 200,
                responseBodyStream: s2,
                responseETag: "\"v2\"",
                cachedPayloadRef: "obj://tenant/sku-1/v2",
                parseBusinessPayloadAsync: ParseProductPayloadAsync,
                buildChangedEvent: p => BuildPriceChangedEvent("sku-1", p, t1),
                checkedAtUtc: t1));
            Assert.Equal(BusinessUpsertStatus.Updated, r2.BusinessOutcome!.Status);
            Assert.Equal(2L, r2.BusinessOutcome.Entity.Version);
        }

        // 3. WP07-01: Older in-flight 304 arrives at T0 + 30s -> MUST NOT revert v2 or rewind LastCheckedAtUtc!
        var r304 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
            policy, valKey, "product", "sku-1", "v1", 1, 304,
            checkedAtUtc: t0.AddSeconds(30)));
        Assert.False(r304.RequiresFullRefetch);
        Assert.Equal(BusinessUpsertStatus.UnchangedSkipped, r304.BusinessOutcome!.Status);
        Assert.Equal(2L, r304.BusinessOutcome.Entity.Version);
        Assert.Contains("99.00", r304.BusinessOutcome.Entity.CanonicalPayloadJson, StringComparison.Ordinal);
        Assert.Equal(t1, r304.BusinessOutcome.Entity.LastCheckedAtUtc); // Monotonic MAX preserved!
        Assert.Equal(2, (await stateStore.ListBusinessEntityHistoryAsync(tenant, "product", "sku-1")).Count);

        // 4. WP07-06: HTTP 200 with changed raw bytes & cachedPayloadRef=null MUST NOT carry over stale ref or fabricate fake sha256 ref!
        var t2 = t1.AddMinutes(1);
        await using (var s3 = new MemoryStream(Encoding.UTF8.GetBytes("{\"sku\":\"sku-1\",\"price\":125.00}")))
        {
            var r3 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                policy, valKey, "product", "sku-1", "v1", 1, 200,
                responseBodyStream: s3,
                responseETag: "\"v3\"",
                cachedPayloadRef: null,
                parseBusinessPayloadAsync: ParseProductPayloadAsync,
                checkedAtUtc: t2));
            Assert.Null(r3.UpdatedValidator!.CachedPayloadRef);
        }

        var condAfterNullRef = await engine.BuildConditionalHeadersAsync(valKey, "v1", 1);
        Assert.False(condAfterNullRef.HasUsableValidator);
        Assert.Null(condAfterNullRef.IfNoneMatch);

        var refetch304 = await engine.ProcessResponseAsync(new IncrementalResponseInput(
            policy, valKey, "product", "sku-1", "v1", 1, 304, checkedAtUtc: t2.AddMinutes(1)));
        Assert.True(refetch304.RequiresFullRefetch);

        // 5. WP07-14: InMemoryIncrementalStateStore without an OutboxStore MUST report ChangedEventEmitted=false, EmittedEventId=null!
        var noOutboxStore = new InMemoryIncrementalStateStore(outboxStore: null);
        var noOutboxOutcome = await noOutboxStore.ConditionalUpsertBusinessEntityAsync(
            new BusinessEntityUpsertRequest(tenant, "product", "sku-no-outbox", "hash-1", "v1", 1, "{}", "src-1", null, null, t2),
            new OutboxMessage(new EventId("evt-unwired"), "t", "e", "{}"u8.ToArray(), "k", t2, 0));
        Assert.False(noOutboxOutcome.ChangedEventEmitted);
        Assert.Null(noOutboxOutcome.EmittedEventId);
    }

    [Fact]
    public async Task WP07_02_TwoPhaseInboxCrashRecovery_AndAckFailureDoesNotRejectOrDlq()
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 12, 18, 15, 0, 0, TimeSpan.Zero));
        var inbox = new InMemoryInboxStore(clock);
        var processor = new IdempotentInboxProcessor(inbox, "wp07-02-consumer", processingLease: TimeSpan.FromSeconds(5));
        var evtId = new EventId("evt-crash-mid-handler");
        var env = new ConsumedEventEnvelope(evtId, "orders", "order.created", "ord-1", "{}"u8.ToArray(), "1:1", false, clock.GetUtcNow());

        // 1. Simulate worker acquiring Processing lease then crashing (kill -9) before CompleteProcessingAsync/RemoveAsync!
        var begin = await inbox.TryBeginProcessingAsync(evtId, "wp07-02-consumer", TimeSpan.FromSeconds(5));
        Assert.Equal(InboxClaimOutcome.Acquired, begin.Outcome);
        Assert.Equal(1L, begin.ProcessingEpoch);
        Assert.Equal(0, inbox.CompletedCount);

        // While lease is active, another attempt gets CurrentlyInProgress (transient error, NOT DuplicateSkipped!).
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            processor.ProcessAsync(env, (_, _) => ValueTask.CompletedTask).AsTask());

        // After lease expires (+6s), redelivery reclaims the crashed incomplete event, executes handler ONCE, and completes!
        clock.Advance(TimeSpan.FromSeconds(6));
        var executions = 0;
        var resAfterCrash = await processor.ProcessAsync(env, (_, _) => { executions++; return ValueTask.CompletedTask; });
        Assert.Equal(InboxProcessResult.ProcessedFirstTime, resAfterCrash);
        Assert.Equal(1, executions);
        Assert.Equal(1, inbox.CompletedCount);

        // Subsequent replay now returns DuplicateSkipped!
        var replay = await processor.ProcessAsync(env, (_, _) => { executions++; return ValueTask.CompletedTask; });
        Assert.Equal(InboxProcessResult.DuplicateSkipped, replay);
        Assert.Equal(1, executions);

        // 2. ConsumeAndProcessOneAsync: AcknowledgeAsync throwing AFTER ProcessAsync succeeds MUST NOT invoke RejectAsync/DLQ!
        var evtAckFail = new EventId("evt-ack-fail");
        var ackFailEnv = new ConsumedEventEnvelope(evtAckFail, "orders", "order.paid", "ord-2", "{}"u8.ToArray(), "1:2", false, clock.GetUtcNow());
        var fakeConsumer = new FaultyAckConsumer(ackFailEnv, throwOnAck: new IOException("Broker closed before ACK"));

        await Assert.ThrowsAsync<IOException>(() =>
            processor.ConsumeAndProcessOneAsync(fakeConsumer, TimeSpan.FromSeconds(1), (_, _) => { executions++; return ValueTask.CompletedTask; }).AsTask());
        Assert.Equal(2, executions);
        Assert.Equal(0, fakeConsumer.RejectCount); // CRITICAL: NEVER calls RejectAsync after durable commit!
        Assert.Equal(1, fakeConsumer.AckCount);

        // 3. When business handler throws AND RejectAsync also throws (broker down), business exception MUST NOT be masked, and default requeue=true!
        var evtBizFail = new EventId("evt-biz-fail");
        var bizFailEnv = new ConsumedEventEnvelope(evtBizFail, "orders", "order.fail", "ord-3", "{}"u8.ToArray(), "1:3", false, clock.GetUtcNow());
        var rejectFailConsumer = new FaultyAckConsumer(bizFailEnv, throwOnReject: new IOException("Broker dead during NACK"));

        var caught = await Assert.ThrowsAsync<ApplicationException>(() =>
            processor.ConsumeAndProcessOneAsync(
                rejectFailConsumer,
                TimeSpan.FromSeconds(1),
                (_, _) => ValueTask.FromException(new ApplicationException("Business DB error"))).AsTask());
        Assert.Equal("Business DB error", caught.Message);
        Assert.Equal(1, rejectFailConsumer.RejectCount);
        Assert.True(rejectFailConsumer.LastRequeueFlag); // Default requeueOnFailure == true!
    }

    [Fact]
    public async Task WP07_08_OutboxClaimEpochFencing_RejectsStaleFailAndDeadLetter()
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 12, 18, 16, 0, 0, TimeSpan.Zero));
        var outbox = new InMemoryOutboxStore(clock);
        var evtId = new EventId("evt-fenced-1");
        await outbox.EnqueueAsync([new OutboxMessage(evtId, "orders", "order.shipped", "{}"u8.ToArray(), "ord-1", clock.GetUtcNow(), 0)]);

        // Publisher A claims with ClaimEpoch == 1 (10s lease).
        var claimA = await outbox.ClaimPendingBatchFencedAsync(TimeSpan.FromSeconds(10), 10);
        Assert.Single(claimA);
        Assert.Equal(1L, claimA[0].ClaimEpoch);

        // Lease expires -> Publisher B reclaims with ClaimEpoch == 2.
        clock.Advance(TimeSpan.FromSeconds(11));
        var claimB = await outbox.ClaimPendingBatchFencedAsync(TimeSpan.FromSeconds(30), 10);
        Assert.Single(claimB);
        Assert.Equal(2L, claimB[0].ClaimEpoch);

        // Stale Publisher A attempts to MarkFailed or MarkDeadLetter with epoch 1 -> BOTH fenced & rejected!
        Assert.False(await outbox.TryMarkFailedAsync(evtId, expectedClaimEpoch: 1L, "stale-timeout", clock.GetUtcNow().AddMinutes(1)));
        Assert.False(await outbox.TryMarkDeadLetterAsync(evtId, expectedClaimEpoch: 1L, "stale-dlq"));

        var duringB = await outbox.GetOutboxRecordAsync(evtId);
        Assert.Equal(OutboxStatus.Pending, duringB!.Status);
        Assert.Equal(2L, duringB.ClaimEpoch);
        Assert.Equal(0, duringB.DeliveryAttempts);
        Assert.NotNull(duringB.ClaimedUntilUtc);

        // Active Publisher B succeeds with epoch 2!
        Assert.True(await outbox.TryMarkFailedAsync(evtId, expectedClaimEpoch: 2L, "real-retry", clock.GetUtcNow().AddSeconds(5)));
        var afterB = await outbox.GetOutboxRecordAsync(evtId);
        Assert.Equal(1, afterB!.DeliveryAttempts);
        Assert.Equal("real-retry", afterB.LastError);
    }

    [Fact]
    public async Task WP07_11_And_12_WebhookBoundedDrainOnOversizedResponse_AndHardenedErrorSanitizer()
    {
        // 1. WP07-12 & WP07-R2-04: SanitizeError redacts URI creds (including password-only Redis URI), X-Api-Key, api_key, Cookie, Set-Cookie, signature, sig, Bearer, Basic, and bounds 100 KB inputs!
        var leaky = new InvalidOperationException(
            "Connect failed amqp://admin:s3cr3tPass@mq.internal:5672/vhost " +
            "redis://:myRedisPw@cache.internal:6379/0 " +
            "https://u:p@hook.test/x postgresql://pg:pgpw@db:5432/app rediss://r:rpw@redis:6379 " +
            "X-Api-Key: live-key-999 api_key=abc123 Cookie: sid=cookie-val Set-Cookie: s=set-val " +
            "signature=hmac-secret sig=sig-secret Authorization: Basic dXNlcjpwYXNz " +
            new string('Z', 100_000));

        var sanitized = OutboxDispatcher.SanitizeError(leaky);
        Assert.True(sanitized.Length <= 512);
        Assert.DoesNotContain("s3cr3tPass", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("myRedisPw", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("u:p@", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("pgpw", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("rpw", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("live-key-999", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("abc123", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("cookie-val", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("set-val", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("hmac-secret", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("sig-secret", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("dXNlcjpwYXNz", sanitized, StringComparison.Ordinal);
        Assert.Contains("amqp://[REDACTED]@mq.internal:5672/vhost", sanitized, StringComparison.Ordinal);
        Assert.Contains("redis://[REDACTED]@cache.internal:6379/0", sanitized, StringComparison.Ordinal);

        // 2. WP07-11 & WP07-R2-04: Hostile/oversized 32 MiB webhook 200 OK response is safely capped at 4 KiB drain without reading the full stream!
        const long totalServerPayloadBytes = 32L * 1024 * 1024;
        var bytesWrittenByServer = 0L;
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var app = builder.Build();

        app.MapPost("/webhook/huge-body", async (HttpContext ctx) =>
        {
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "text/plain";
            var chunk = new byte[16384];
            Array.Fill(chunk, (byte)'A');
            try
            {
                for (var i = 0; i < 2048; i++)
                {
                    await ctx.Response.Body.WriteAsync(chunk, ctx.RequestAborted);
                    await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
                    Interlocked.Add(ref bytesWrittenByServer, chunk.Length);
                }
            }
            catch
            {
                // Expected once client stops draining at the 4 KiB cap and closes the stream.
            }
        });

        await app.StartAsync();
        try
        {
            var bound = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            var baseUri = new Uri(bound, UriKind.Absolute);
            var validator = new SsrfValidator(new SsrfPolicy
            {
                AllowLoopback = true,
                AllowedLoopbackPorts = new HashSet<int> { baseUri.Port },
            });

            using var pub = new WebhookEventPublisher(
                new WebhookPublisherOptions
                {
                    EndpointUri = new Uri(baseUri, "/webhook/huge-body"),
                    SigningSecret = "whsec-drain-test",
                    RequestTimeout = TimeSpan.FromSeconds(5),
                },
                validator);

            var msg = new OutboxMessage(new EventId("evt-huge-resp"), "prices", "price.changed", "{}"u8.ToArray(), "k1", DateTimeOffset.UtcNow, 0);
            await pub.PublishAsync(msg);
            Assert.True(
                Interlocked.Read(ref bytesWrittenByServer) < totalServerPayloadBytes,
                $"Expected client to stop draining far before 32 MiB, but server wrote {Interlocked.Read(ref bytesWrittenByServer)} bytes.");
        }
        finally
        {
            await app.StopAsync();
        }
    }

    [Fact]
    public async Task WP07_R2_01_FencedInboxEpochBlocksStaleAbort_AndCompleteFailureDoesNotAbort()
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 12, 18, 17, 0, 0, TimeSpan.Zero));
        var inbox = new InMemoryInboxStore(clock);
        var evtId = new EventId("evt-r2-01-epoch");
        const string consumerId = "r2-01-consumer";

        // 1. Worker A acquires epoch 1; lease expires; Worker B reclaims epoch 2.
        var claimA = await inbox.TryBeginProcessingAsync(evtId, consumerId, TimeSpan.FromSeconds(5));
        Assert.Equal(InboxClaimOutcome.Acquired, claimA.Outcome);
        Assert.Equal(1L, claimA.ProcessingEpoch);

        clock.Advance(TimeSpan.FromSeconds(6));
        var claimB = await inbox.TryBeginProcessingAsync(evtId, consumerId, TimeSpan.FromSeconds(30));
        Assert.Equal(InboxClaimOutcome.Acquired, claimB.Outcome);
        Assert.Equal(2L, claimB.ProcessingEpoch);

        // Stale Worker A failing with epoch 1 MUST NOT delete Worker B's active epoch-2 Processing row!
        Assert.False(await inbox.TryAbortProcessingAsync(evtId, consumerId, expectedProcessingEpoch: 1L));
        var stillActive = await inbox.TryBeginProcessingAsync(evtId, consumerId, TimeSpan.FromSeconds(30));
        Assert.Equal(InboxClaimOutcome.CurrentlyInProgress, stillActive.Outcome);
        Assert.Equal(2L, stillActive.ProcessingEpoch);

        // Worker B completes (status = 1). Neither stale epoch 1 NOR epoch 2 can delete a Completed row!
        await inbox.CompleteProcessingAsync(evtId, consumerId);
        Assert.False(await inbox.TryAbortProcessingAsync(evtId, consumerId, expectedProcessingEpoch: 1L));
        Assert.False(await inbox.TryAbortProcessingAsync(evtId, consumerId, expectedProcessingEpoch: 2L));
        var completedCheck = await inbox.TryBeginProcessingAsync(evtId, consumerId, TimeSpan.FromSeconds(30));
        Assert.Equal(InboxClaimOutcome.AlreadyCompleted, completedCheck.Outcome);

        // 2. Failure in CompleteProcessingAsync AFTER handler succeeded MUST NOT call TryAbortProcessingAsync!
        var completeThrowingStore = new CompleteFailingTwoPhaseInboxStore(new InMemoryInboxStore(clock));
        var processor = new IdempotentInboxProcessor(completeThrowingStore, consumerId, TimeSpan.FromSeconds(30));
        var evtCompleteFail = new EventId("evt-r2-01-complete-fail");
        var env = new ConsumedEventEnvelope(evtCompleteFail, "orders", "order.done", "o1", "{}"u8.ToArray(), "1:9", false, clock.GetUtcNow());
        var handlerRuns = 0;

        await Assert.ThrowsAsync<IOException>(() =>
            processor.ProcessAsync(env, (_, _) => { handlerRuns++; return ValueTask.CompletedTask; }).AsTask());

        Assert.Equal(1, handlerRuns);
        Assert.Equal(0, completeThrowingStore.AbortCallCount); // CRITICAL: NEVER aborts after handler returned!
        Assert.Equal(1, completeThrowingStore.CompleteCallCount);
    }

    private static async ValueTask<ParsedBusinessPayload> ParseProductPayloadAsync(Stream stream, CancellationToken ct)
    {
        using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct);
        var sku = doc.RootElement.GetProperty("sku").GetString()!;
        var price = doc.RootElement.GetProperty("price").GetDecimal();
        // Canonical business payload intentionally excludes volatile serverTs envelope field!
        var canonical = string.Create(CultureInfo.InvariantCulture, $"{{\"price\":{price:F2},\"sku\":\"{sku}\"}}");
        var bizHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
        return new ParsedBusinessPayload(bizHash, canonical);
    }

    private static OutboxMessage BuildPriceChangedEvent(string sku, ParsedBusinessPayload parsed, DateTimeOffset nowUtc) =>
        new(
            new EventId($"evt-price-{sku}-{Guid.NewGuid():N}"),
            "price.changed",
            "price.changed",
            Encoding.UTF8.GetBytes(parsed.CanonicalPayloadJson),
            sku,
            nowUtc,
            0);

    private sealed class ReadOnceTrackingStream(byte[] data) : Stream
    {
        private int _pos;

        public long TotalBytesRead { get; private set; }

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => _pos;
            set => throw new NotSupportedException();
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var toCopy = Math.Min(count, data.Length - _pos);
            if (toCopy <= 0)
            {
                return 0;
            }

            Array.Copy(data, _pos, buffer, offset, toCopy);
            _pos += toCopy;
            TotalBytesRead += toCopy;
            return toCopy;
        }

        public override void Flush() => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class DelegateEventPublisher(Func<OutboxMessage, CancellationToken, ValueTask> publishAsync) : IEventPublisher
    {
        public ValueTask PublishAsync(OutboxMessage message, CancellationToken ct = default) => publishAsync(message, ct);

        public async ValueTask PublishBatchAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
        {
            for (var i = 0; i < messages.Count; i++)
            {
                await PublishAsync(messages[i], ct);
            }
        }
    }

    private sealed class ControllableTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc.ToUniversalTime();

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class FaultyAckConsumer(
        ConsumedEventEnvelope envelope,
        Exception? throwOnAck = null,
        Exception? throwOnReject = null) : IEventConsumer
    {
        private bool _delivered;

        public int AckCount { get; private set; }

        public int RejectCount { get; private set; }

        public bool? LastRequeueFlag { get; private set; }

        public ValueTask<ConsumedEventEnvelope?> ReceiveOneAsync(TimeSpan timeout, CancellationToken ct = default)
        {
            if (_delivered)
            {
                return ValueTask.FromResult<ConsumedEventEnvelope?>(null);
            }

            _delivered = true;
            return ValueTask.FromResult<ConsumedEventEnvelope?>(envelope);
        }

        public ValueTask AcknowledgeAsync(ConsumedEventEnvelope env, CancellationToken ct = default)
        {
            AckCount++;
            return throwOnAck is not null ? ValueTask.FromException(throwOnAck) : ValueTask.CompletedTask;
        }

        public ValueTask RejectAsync(ConsumedEventEnvelope env, bool requeue, CancellationToken ct = default)
        {
            RejectCount++;
            LastRequeueFlag = requeue;
            return throwOnReject is not null ? ValueTask.FromException(throwOnReject) : ValueTask.CompletedTask;
        }

        public ValueTask SeekToBeginningAsync(CancellationToken ct = default) => ValueTask.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class CompleteFailingTwoPhaseInboxStore(ITwoPhaseInboxStore inner) : ITwoPhaseInboxStore
    {
        public int AbortCallCount { get; private set; }

        public int CompleteCallCount { get; private set; }

        public ValueTask<bool> TryRecordAsync(EventId eventId, string consumerId, CancellationToken ct = default) =>
            inner.TryRecordAsync(eventId, consumerId, ct);

        public ValueTask<bool> RemoveAsync(EventId eventId, string consumerId, CancellationToken ct = default) =>
            inner.RemoveAsync(eventId, consumerId, ct);

        public ValueTask<InboxClaimResult> TryBeginProcessingAsync(
            EventId eventId,
            string consumerId,
            TimeSpan processingLease,
            CancellationToken ct = default) =>
            inner.TryBeginProcessingAsync(eventId, consumerId, processingLease, ct);

        public ValueTask<bool> TryAbortProcessingAsync(
            EventId eventId,
            string consumerId,
            long expectedProcessingEpoch,
            CancellationToken ct = default)
        {
            AbortCallCount++;
            return inner.TryAbortProcessingAsync(eventId, consumerId, expectedProcessingEpoch, ct);
        }

        public ValueTask CompleteProcessingAsync(EventId eventId, string consumerId, CancellationToken ct = default)
        {
            CompleteCallCount++;
            return ValueTask.FromException(new IOException("Simulated DB transient failure during CompleteProcessingAsync"));
        }
    }
}
