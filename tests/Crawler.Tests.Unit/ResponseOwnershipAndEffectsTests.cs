using System.Buffers;
using System.Text;
using System.Threading.Tasks.Sources;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Spiders;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class ResponseOwnershipAndEffectsTests
{
    [Fact]
    public async Task BufferedResponseBody_TracksExactRentedCapacity_ClearsSensitiveBuffer_AndDisposesOnce()
    {
        var backing = new byte[4096];
        var payload = Encoding.UTF8.GetBytes("{\"secret\":\"token-123\"}");
        payload.CopyTo(backing, 0);

        var owner = new TrackingMemoryOwner(backing);
        var body = new BufferedResponseBody(owner, length: payload.Length, rentedCapacityBytes: 4096, clearOnDispose: true);

        Assert.Equal(ResponseBodyKind.Buffered, body.Kind);
        Assert.Equal(payload.Length, body.Length);
        Assert.Equal(4096, body.RentedCapacityBytes);
        Assert.Equal(4096L, body.AccountedBytes); // Must report exact rented capacity, never underestimated length!
        Assert.True(body.Payload.Span.SequenceEqual(payload));

        await body.DisposeAsync();
        body.Dispose();
        await body.DisposeAsync();

        Assert.Equal(1, owner.DisposeCount);
        Assert.All(backing, static b => Assert.Equal(0, b)); // Sensitive buffer cleared before pool return.
        Assert.Throws<ObjectDisposedException>(() => _ = body.Payload);
    }

    [Fact]
    public void BufferedResponseBody_RejectsUnderestimatedRentedCapacity()
    {
        var owner = new TrackingMemoryOwner(new byte[1024]);
        Assert.Throws<ArgumentOutOfRangeException>(() => new BufferedResponseBody(owner, length: 16, rentedCapacityBytes: 16));
    }

    [Fact]
    public async Task CrawlResponse_ReleaseCallback_InvokedExactlyOnce_EvenUnderConcurrentAndRepeatedDisposal()
    {
        var releaseCount = 0;
        var owner = new TrackingMemoryOwner(new byte[256]);
        var body = new BufferedResponseBody(owner, length: 12, rentedCapacityBytes: 256);
        var metadata = new TransportMetadata(200, new Uri("https://source.local/items/1"));

        var response = new CrawlResponse(metadata, body, () =>
        {
            Interlocked.Increment(ref releaseCount);
            return ValueTask.CompletedTask;
        });

        var tasks = Enumerable.Range(0, 16)
            .Select(i => Task.Run(async () =>
            {
                if (i % 2 == 0)
                {
                    await response.DisposeAsync();
                }
                else
                {
                    response.Dispose();
                }
            }))
            .ToArray();

        await Task.WhenAll(tasks);

        Assert.True(response.IsDisposed);
        Assert.Equal(1, owner.DisposeCount);
        Assert.Equal(1, releaseCount);
    }

    [Fact]
    public void CrawlResponse_SynchronousDispose_AlwaysConsumesPooledValueTaskSource_ForDirectAndCallbackHandles()
    {
        var directSource = new TrackingValueTaskSource();
        var metadata = new TransportMetadata(200, new Uri("https://source.local/pooled"));

        using (var directResponse = new CrawlResponse(metadata, new EmptyResponseBody(), directSource))
        {
            _ = directResponse.StatusCode;
        }

        Assert.Equal(1, directSource.DisposeAsyncCount);
        Assert.Equal(1, directSource.GetResultCount);

        var callbackSource = new TrackingValueTaskSource();
        using (var callbackResponse = new CrawlResponse(metadata, new EmptyResponseBody(), () => callbackSource.DisposeAsync()))
        {
            _ = callbackResponse.StatusCode;
        }

        Assert.Equal(1, callbackSource.DisposeAsyncCount);
        Assert.Equal(1, callbackSource.GetResultCount);
    }

    [Fact]
    public async Task CrawlResponse_StillReleasesPermitExactlyOnce_WhenBodyDisposeThrows()
    {
        var metadata = new TransportMetadata(200, new Uri("https://source.local/fault"));

        var syncReleaseCount = 0;
        var syncResponse = new CrawlResponse(metadata, new StreamingResponseBody(new ThrowingDisposeStream()), () =>
        {
            Interlocked.Increment(ref syncReleaseCount);
            return ValueTask.CompletedTask;
        });
        Assert.Throws<InvalidOperationException>(() => syncResponse.Dispose());
        syncResponse.Dispose(); // Second call is idempotent no-op.
        Assert.Equal(1, syncReleaseCount);

        var asyncReleaseCount = 0;
        var asyncResponse = new CrawlResponse(metadata, new StreamingResponseBody(new ThrowingDisposeStream()), () =>
        {
            Interlocked.Increment(ref asyncReleaseCount);
            return ValueTask.CompletedTask;
        });
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await asyncResponse.DisposeAsync());
        await asyncResponse.DisposeAsync(); // Second call is idempotent no-op.
        Assert.Equal(1, asyncReleaseCount);
    }

    [Fact]
    public async Task CrawlResponseExtensions_EnforcesMaxBytesCap_HonorsCancellation_AndReadsWithoutExtraCopy()
    {
        var largeBytes = new byte[2048];
        Array.Fill(largeBytes, (byte)'A');
        using var stream = new MemoryStream(largeBytes);
        var body = new StreamingResponseBody(stream, accountedBytes: 2048);
        var metadata = new TransportMetadata(200, new Uri("https://source.local/stream"));

        await using var response = new CrawlResponse(metadata, body);
        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await response.ReadUtf8StringAsync(maxBytes: 1024));
        Assert.False(response.IsDisposed);

        // Pre-cancelled token must throw on BufferedResponseBody and EmptyResponseBody too.
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var owner = new TrackingMemoryOwner(Encoding.UTF8.GetBytes("{\"v\":1}"));
        await using var bufferedResp = new CrawlResponse(
            metadata,
            new BufferedResponseBody(owner, length: 7, rentedCapacityBytes: 7));
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await bufferedResp.ReadUtf8StringAsync(ct: cts.Token));
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await bufferedResp.ReadJsonAsync<Dictionary<string, int>>(ct: cts.Token));
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await bufferedResp.ReadBytesAsync(ct: cts.Token));

        await using var emptyResp = new CrawlResponse(metadata, new EmptyResponseBody());
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await emptyResp.ReadUtf8StringAsync(ct: cts.Token));
    }

    [Fact]
    public async Task CrawlContext_EmitsComposableEffectsSimultaneously_AndStampsPinnedLineage()
    {
        var runId = new RunId("run-100");
        var parentTaskId = new GlobalTaskId(5001);
        var tenantId = new TenantId("tenant-1");
        var solutionId = new SolutionId("sol-1");
        var spiderId = new SpiderId("catalog");
        var versionHash = "sha256-pinned-v1";

        var ctx = new CrawlContext(
            runId,
            parentTaskId,
            AttemptEpoch.Initial,
            tenantId,
            solutionId,
            spiderId,
            versionHash,
            new StubCrawlClient(),
            new SessionContext(tenantId, "catalog", new SessionId("sess-1")),
            businessKey: "sku-42");

        await ctx.EmitResultAsync(new { Sku = "sku-42", Price = 19.99m });
        await ctx.EmitTaskAsync(TaskSpecs.Operation("price.refresh", new { Sku = "sku-42" }, sourceId: "catalog"));
        await ctx.EmitTaskAsync(TaskSpecs.Handler("parse.detail", Request.Get("catalog", "/detail/42")));
        await ctx.EmitAssetRequestAsync(new AssetRequest(Request.Get("catalog", "/images/42.jpg"), logicalName: "42.jpg", maxBytes: 5_000_000));
        await ctx.EmitAssetContentAsync(new AssetContent("thumb.bin", "application/octet-stream", new byte[] { 1, 2, 3, 4 }));
        await ctx.EmitEventAsync(new EventEmission(new EventId("evt-1"), "price.observed", 1, Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow));
        await ctx.SaveCheckpointAsync(new CheckpointUpdate("cursor", 1, Encoding.UTF8.GetBytes("{\"p\":2}"), cursor: "page-2"));

        var effects = ctx.CollectEffects();
        Assert.False(effects.IsEmpty);
        Assert.Equal(7, effects.TotalEffectCount);
        Assert.Single(effects.Results);
        Assert.Equal(2, effects.ChildTasks.Count);
        Assert.Single(effects.AssetRequests);
        Assert.Single(effects.AssetContents);
        Assert.Single(effects.Events);
        Assert.Single(effects.Checkpoints);

        // Verify lineage & version pinning on emitted child tasks.
        Assert.Equal(spiderId, effects.ChildTasks[0].SpiderId);
        Assert.Equal(versionHash, effects.ChildTasks[0].SpiderVersionHash);
        Assert.Equal(parentTaskId, effects.ChildTasks[0].ParentTaskId);
        Assert.Equal(0L, effects.ChildTasks[0].ChildOrdinal);
        Assert.Equal(1L, effects.ChildTasks[1].ChildOrdinal);
        effects.ChildTasks[0].ValidateBoundForPersistence();
        effects.ChildTasks[1].ValidateBoundForPersistence();

        // CrawlEffects rejects null elements and wraps collections read-only.
        Assert.Throws<ArgumentException>(() => new CrawlEffects(results: [null!]));
        Assert.Throws<NotSupportedException>(() => ((IList<ResultEmission>)effects.Results).Clear());
    }

    [Fact]
    public void RequestBuilder_EnforcesOriginBoundary_SignedHeaderImmutability_QueryHygiene_AndReadOnlyCollections()
    {
        // Absolute target enforces scheme/host/port boundary post-admission AND preserves origin on relative paths (WP04A-02).
        var absTarget = new RequestTarget("catalog", new Uri("https://api.catalog.local:8443/v1/items"));
        var absBuilder = new RequestBuilder(absTarget);
        absBuilder.WithUri(new Uri("https://api.catalog.local:8443/v2/items")); // Same origin allowed.
        absBuilder.WithPath("/v3/items"); // Relative path resolves against admitted origin!
        Assert.Equal(new Uri("https://api.catalog.local:8443/v3/items"), absBuilder.Uri);
        using (var resolvedPrepared = absBuilder.BuildPreparedRequest())
        {
            Assert.Equal(new Uri("https://api.catalog.local:8443/v3/items"), resolvedPrepared.Uri);
        }

        absBuilder.WithPath("details/42");
        Assert.Equal(new Uri("https://api.catalog.local:8443/v1/details/42"), absBuilder.Uri);

        var escapeEx = Assert.Throws<InvalidOperationException>(
            () => absBuilder.WithUri(new Uri("https://user:supersecret@evil.local:8443/v1/items?token=secret123")));
        Assert.DoesNotContain("supersecret", escapeEx.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("secret123", escapeEx.Message, StringComparison.Ordinal);

        Assert.Throws<InvalidOperationException>(() => absBuilder.WithUri(new Uri("http://api.catalog.local:8443/v1/items")));
        Assert.Throws<InvalidOperationException>(() => absBuilder.WithUri(new Uri("https://api.catalog.local:9443/v1/items")));

        // Relative target rejects escaping to any absolute URI or protocol-relative/backslash URI.
        var relTarget = RequestTarget.ForSource("catalog", "/api/price?", new SessionId("sess-a"), method: "POST");
        var builder = new RequestBuilder(relTarget);
        var relEscapeEx = Assert.Throws<InvalidOperationException>(
            () => builder.WithUri(new Uri("https://user:pw@evil.local/steal?k=secretval")));
        Assert.DoesNotContain("pw", relEscapeEx.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("secretval", relEscapeEx.Message, StringComparison.Ordinal);
        Assert.Throws<InvalidOperationException>(() => builder.WithPath("//evil.com/path"));
        Assert.Throws<InvalidOperationException>(() => absBuilder.WithPath("//evil.com/path"));
        Assert.Throws<InvalidOperationException>(() => absBuilder.WithPath(@"\/evil.com/path"));
        Assert.Throws<InvalidOperationException>(() => absBuilder.WithPath(@"/\evil.com/path"));
        Assert.Throws<InvalidOperationException>(() => absBuilder.WithUri(new Uri(@"\\evil.com\path", UriKind.RelativeOrAbsolute)));
        Assert.Throws<ArgumentException>(() => builder.WithMethod("POST /evil"));
        Assert.Throws<ArgumentException>(() => builder.WithMethod("GET\r\n"));

        // Trailing '?' and '&' must not produce '?&' or '&&'.
        builder
            .AddQuery("sku", "A-100")
            .AddQuery("cur", "USD")
            .WithJsonBody(new { Sku = "A-100" })
            .SetHeader("X-Timestamp", "1700000000")
            .SetHeader("X-Signature", "hmac-demo")
            .MarkSignedHeaders("X-Timestamp", "X-Signature");

        Assert.Equal("/api/price?sku=A-100&cur=USD", builder.BuildEffectiveUri().OriginalString);

        var trailingAmp = new RequestBuilder(RequestTarget.ForSource("catalog", "/api/price?a=1&"))
            .AddQuery("b", "2");
        Assert.Equal("/api/price?a=1&b=2", trailingAmp.BuildEffectiveUri().OriginalString);

        Assert.True(builder.IsSigned);
        Assert.Throws<InvalidOperationException>(() => builder.SetHeader("X-Signature", "tampered"));
        Assert.Throws<InvalidOperationException>(() => builder.AddHeader("x-timestamp", "tampered"));
        Assert.Throws<InvalidOperationException>(() => builder.AddQuery("extra", "1"));
        Assert.Throws<InvalidOperationException>(() => builder.WithJsonBody(new { Sku = "tampered" }));

        // Downcast immutability checks on exposed collections.
        Assert.Throws<NotSupportedException>(() => ((IList<KeyValuePair<string, string>>)builder.Headers).Add(new("K", "V")));
        Assert.Throws<NotSupportedException>(() => ((ICollection<string>)builder.SignedHeaderNames).Add("Tampered"));

        var spec = builder.BuildRequestSpec();
        Assert.Throws<NotSupportedException>(() => ((IList<KeyValuePair<string, string>>)spec.Headers).Clear());
        Assert.Throws<NotSupportedException>(() => ((IList<string>)spec.SignedHeaderNames).Clear());

        var form = new FormBodySpec([new("a", "1")]);
        Assert.Throws<NotSupportedException>(() => ((IList<KeyValuePair<string, string>>)form.Fields).Clear());

        using var prepared = builder.BuildPreparedRequest();
        Assert.Throws<NotSupportedException>(() => ((IList<KeyValuePair<string, string>>)prepared.Headers).Clear());
    }

    [Fact]
    public async Task SessionContext_RejectsCrossTenantAndCrossSourceSnapshots_ProtectsDictionaries_AndPersistsLifecycle()
    {
        var tenantA = new TenantId("tenant-a");
        var tenantB = new TenantId("tenant-b");
        var sess1 = new SessionId("sess-1");
        var sess2 = new SessionId("sess-2");

        var snapshotA = new SessionSnapshot(
            sess1,
            tenantA,
            "source-a",
            new Dictionary<string, string> { ["sid"] = "cookie-1" },
            new Dictionary<string, string> { ["csrf"] = "tok-1" },
            ExpiresAtUtc: DateTimeOffset.UtcNow.AddHours(1),
            Version: 3);

        // Cross-tenant, cross-source, mismatched SessionId, and uninitialized SessionId must be rejected!
        Assert.Throws<ArgumentException>(() => new SessionContext(tenantB, "source-a", sess1, snapshotA));
        Assert.Throws<ArgumentException>(() => new SessionContext(tenantA, "source-b", sess1, snapshotA));
        Assert.Throws<ArgumentException>(() => new SessionContext(tenantA, "source-a", sess2, snapshotA));
        Assert.Throws<ArgumentException>(() => new SessionContext(tenantA, "source-a", default(SessionId)));

        var store = new InMemorySessionStore();
        var ctx = new SessionContext(tenantA, "source-a", sess1, snapshotA, store);

        Assert.Throws<NotSupportedException>(() => ((IDictionary<string, string>)ctx.Cookies).Add("evil", "1"));
        Assert.Throws<NotSupportedException>(() => ((IDictionary<string, string>)ctx.Tokens).Add("evil", "1"));

        ctx.SetCookie("sid", "cookie-2");
        ctx.SetToken("csrf", "tok-2");
        Assert.True(ctx.IsDirty);

        await ctx.SaveAsync();
        Assert.False(ctx.IsDirty);
        Assert.NotNull(store.LastSaved);
        Assert.Equal(4L, store.LastSaved!.Version);
        Assert.Equal("cookie-2", store.LastSaved.Cookies["sid"]);
        Assert.Equal("tok-2", store.LastSaved.Tokens["csrf"]);

        await ctx.InvalidateAsync();
        Assert.Equal(1, store.InvalidateCount);
        Assert.Empty(ctx.Cookies);
        Assert.Empty(ctx.Tokens);

        // SpiderContext.Parameters must also reject downcast mutation.
        var spiderCtx = new SpiderContext(
            new RunId("r1"),
            tenantA,
            new SolutionId("s1"),
            new SpiderId("sp1"),
            "hash1",
            parameters: new Dictionary<string, string> { ["k"] = "v" });
        Assert.Throws<NotSupportedException>(() => ((IDictionary<string, string>)spiderCtx.Parameters).Add("x", "y"));
    }

    [Fact]
    public void ContractValidation_EnforcesTaskSpecPreparedRequestAndTransportMetadataInvariants()
    {
        var req = Request.Get("src", "/path");

        // HandlerRequest rejects OperationId.
        Assert.Throws<ArgumentException>(() => new TaskSpec(TaskKind.HandlerRequest, operationId: "op", handlerId: "h", request: req));
        // OfflineCompute rejects HandlerId and RequestSpec.
        Assert.Throws<ArgumentException>(() => new TaskSpec(TaskKind.OfflineCompute, handlerId: "h"));
        Assert.Throws<ArgumentException>(() => new TaskSpec(TaskKind.OfflineCompute, operationId: "op", request: req));
        // Uninitialized non-null value identifiers rejected consistently.
        Assert.Throws<ArgumentException>(() => new TaskSpec(TaskKind.Operation, spiderId: default(SpiderId), operationId: "op"));
        Assert.Throws<ArgumentException>(() => new TaskSpec(TaskKind.Operation, operationId: "op", sessionId: default(SessionId)));
        Assert.Throws<ArgumentException>(() => new RequestTarget("src", new Uri("/x", UriKind.Relative), sessionId: default(SessionId)));
        Assert.Throws<ArgumentException>(() => new RequestSpec("GET", new Uri("/x", UriKind.Relative), "src", sessionId: default(SessionId)));

        // PreparedRequest validates positive timeouts and non-blank header keys.
        Assert.Throws<ArgumentOutOfRangeException>(() => new PreparedRequest("GET", new Uri("https://s.local/"), "src", headersTimeout: TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PreparedRequest("GET", new Uri("https://s.local/"), "src", readIdleTimeout: TimeSpan.FromSeconds(-1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PreparedRequest("GET", new Uri("https://s.local/"), "src", overallDeadline: TimeSpan.Zero));
        Assert.Throws<ArgumentException>(() => new PreparedRequest("GET", new Uri("https://s.local/"), "src", headers: [new(" ", "v")]));

        // TransportMetadata enforces valid HTTP status codes 100..599.
        Assert.Throws<ArgumentOutOfRangeException>(() => new TransportMetadata(99, new Uri("https://s.local/")));
        Assert.Throws<ArgumentOutOfRangeException>(() => new TransportMetadata(600, new Uri("https://s.local/")));
    }

    [Fact]
    public void ObservabilitySnapshots_ContainAll17Design11Fields_NullableWorkerIncarnation_ZeroForbiddenRefs_AndAll15WaitReasons()
    {
        var waitReasons = Enum.GetValues<WaitReason>();
        Assert.Equal(15, waitReasons.Length);

        var expectedCompleteFields = new[]
        {
            "TenantId",
            "SolutionId",
            "SpiderId",
            "SpiderVersion",
            "RunId",
            "TaskId",
            "Attempt",
            "RequestId",
            "WorkerId",
            "WorkerIncarnation",
            "TraceId",
            "SpanId",
            "Stage",
            "Outcome",
            "DurationMs",
            "WaitReason",
            "PolicyRevision",
        };

        var completeProps = typeof(ExecutionCompleteSnapshot).GetProperties().ToDictionary(static p => p.Name, StringComparer.Ordinal);
        foreach (var field in expectedCompleteFields)
        {
            Assert.True(completeProps.ContainsKey(field), $"Missing standardized Design 11 §3 field '{field}'.");
        }

        Assert.Equal(typeof(long?), completeProps["WorkerIncarnation"].PropertyType);
        Assert.Equal(typeof(long?), typeof(ExecutionStartSnapshot).GetProperty("WorkerIncarnation")!.PropertyType);

        var forbiddenTypes = new HashSet<Type>
        {
            typeof(Exception),
            typeof(Type),
            typeof(Delegate),
            typeof(object),
            typeof(CrawlResponse),
            typeof(PreparedRequest),
            typeof(Stream),
        };

        foreach (var snapshotType in new[] { typeof(ExecutionStartSnapshot), typeof(ExecutionCompleteSnapshot) })
        {
            Assert.True(snapshotType.IsValueType, $"{snapshotType.Name} must be an immutable value type.");
            foreach (var prop in snapshotType.GetProperties())
            {
                Assert.DoesNotContain(prop.PropertyType, forbiddenTypes);
                Assert.False(typeof(Exception).IsAssignableFrom(prop.PropertyType));
                Assert.False(typeof(Delegate).IsAssignableFrom(prop.PropertyType));
            }
        }
    }

    private sealed class TrackingMemoryOwner(byte[] buffer) : IMemoryOwner<byte>
    {
        private int _disposeCount;

        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public Memory<byte> Memory => buffer;

        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    private sealed class TrackingValueTaskSource : IValueTaskSource, IAsyncDisposable
    {
        private int _disposeAsyncCount;
        private int _getResultCount;

        public int DisposeAsyncCount => Volatile.Read(ref _disposeAsyncCount);
        public int GetResultCount => Volatile.Read(ref _getResultCount);

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeAsyncCount);
            return new ValueTask(this, token: 1);
        }

        public void GetResult(short token) => Interlocked.Increment(ref _getResultCount);

        public ValueTaskSourceStatus GetStatus(short token) => ValueTaskSourceStatus.Succeeded;

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            continuation(state);
    }

    private sealed class ThrowingDisposeStream : MemoryStream
    {
        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            if (disposing)
            {
                throw new InvalidOperationException("Simulated stream sync dispose fault.");
            }
        }

        public override ValueTask DisposeAsync() =>
            ValueTask.FromException(new InvalidOperationException("Simulated stream async dispose fault."));
    }

    private sealed class InMemorySessionStore : ISessionStore
    {
        public SessionSnapshot? LastSaved { get; private set; }
        public int InvalidateCount { get; private set; }

        public ValueTask<SessionSnapshot?> GetAsync(TenantId tenantId, string sourceId, SessionId sessionId, CancellationToken ct = default) =>
            ValueTask.FromResult(LastSaved);

        public ValueTask SaveAsync(SessionSnapshot snapshot, CancellationToken ct = default)
        {
            LastSaved = snapshot;
            return ValueTask.CompletedTask;
        }

        public ValueTask InvalidateAsync(TenantId tenantId, string sourceId, SessionId sessionId, CancellationToken ct = default)
        {
            InvalidateCount++;
            LastSaved = null;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StubCrawlClient : ICrawlClient
    {
        public ValueTask<CrawlResponse> SendAsync(RequestSpec spec, CancellationToken ct = default) =>
            throw new InvalidOperationException("StubCrawlClient should not be invoked in this test.");

        public ValueTask<CrawlResponse> SendAsync(RequestTarget target, Action<RequestBuilder> configureAndSign, CancellationToken ct = default) =>
            throw new InvalidOperationException("StubCrawlClient should not be invoked in this test.");

        public ValueTask<TResponse> SendJsonAsync<TResponse>(RequestSpec spec, System.Text.Json.Serialization.Metadata.JsonTypeInfo<TResponse>? typeInfo = null, CancellationToken ct = default) =>
            throw new InvalidOperationException("StubCrawlClient should not be invoked in this test.");

        public ValueTask<TResponse> SendJsonAsync<TResponse>(RequestTarget target, Action<RequestBuilder> configureAndSign, System.Text.Json.Serialization.Metadata.JsonTypeInfo<TResponse>? typeInfo = null, CancellationToken ct = default) =>
            throw new InvalidOperationException("StubCrawlClient should not be invoked in this test.");
    }
}
