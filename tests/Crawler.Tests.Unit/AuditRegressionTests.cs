using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Logging;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Registration;
using Crawler.Sdk.Serialization;
using Crawler.Sdk.Spiders;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using Xunit;

namespace Crawler.Tests.Unit;

/// <summary>
/// Targeted regression test suite verifying every WP04-B architecture &amp; correctness audit item (WP04B-01..WP04B-17).
/// </summary>
public sealed class AuditRegressionTests
{
    [Fact]
    public async Task WP04B_01_BoundedLogEventBridge_SaturatingQueueCapacityWithAmpleBytes_NeverLeaksBytesOrWedges()
    {
        var gate = new ManualResetEventSlim(false);
        var captured = new ConcurrentQueue<LogEvent>();
        var sink = new BlockingCaptureSink(gate, captured);

        var options = new CrawlerLoggingOptions
        {
            Provider = "Serilog",
            QueueCapacity = 4,
            MaxEventBytes = 512,
            MaxBufferedBytes = 65536, // Ample byte headroom: count capacity MUST trigger first!
            FlushTimeoutMs = 1500,
            EnableConsole = false,
            MinimumLevel = LogEventLevel.Information,
        };

        await using var bridge = new BoundedLogEventBridge(options, [sink], disposeInnerSinks: false);
        var template = new Serilog.Parsing.MessageTemplateParser().Parse("Event {Idx}");

        // Wait until first event is picked up and blocked on gate.
        var first = SanitizedLogRecord.FromLogEvent(
            new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, [new LogEventProperty("Idx", new ScalarValue(0))]),
            options.MaxEventBytes);
        Assert.True(bridge.TryEnqueue(in first));
        Assert.True(await WaitUntilAsync(() => sink.IsBlockedOnGate, TimeSpan.FromSeconds(2)));

        // Burst 50 events while sink is blocked.
        for (var i = 1; i <= 50; i++)
        {
            var rec = SanitizedLogRecord.FromLogEvent(
                new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, [new LogEventProperty("Idx", new ScalarValue(i))]),
                options.MaxEventBytes);
            _ = bridge.TryEnqueue(in rec);
        }

        Assert.True(bridge.PeakQueuedCount <= options.QueueCapacity, $"PeakQueuedCount {bridge.PeakQueuedCount} exceeded {options.QueueCapacity}.");
        Assert.True(bridge.DroppedEventCount > 0, "Expected non-blocking count-based drops.");

        // Unblock and drain cleanly.
        gate.Set();
        Assert.True(await WaitUntilAsync(() => bridge.CurrentQueuedCount == 0 && bridge.CurrentBufferedBytes == 0, TimeSpan.FromSeconds(2)));
        Assert.Equal(0, bridge.CurrentBufferedBytes);
        Assert.Equal(0, bridge.CurrentQueuedCount);

        // Verify queue is NOT wedged: new events enqueue and deliver cleanly!
        var afterDrain = SanitizedLogRecord.FromLogEvent(
            new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, [new LogEventProperty("Idx", new ScalarValue(999))]),
            options.MaxEventBytes);
        Assert.True(bridge.TryEnqueue(in afterDrain));
        await bridge.FlushAndStopAsync();
        Assert.Equal(0, bridge.CurrentBufferedBytes);
        Assert.Equal(0, bridge.CurrentQueuedCount);
        Assert.Contains(captured, static e => e.RenderMessage(CultureInfo.InvariantCulture).Contains("999", StringComparison.Ordinal));
    }

    [Fact]
    public async Task WP04B_02_TaskExecutionEngine_HandlesInitialSeedsAndMultiWorkerFanOutExceedingMaxQueuedTasks_AndCancellation()
    {
        var spiderId = new SpiderId("spider.fanout");
        var dispatcher = new FanOutTestDispatcher();
        var transport = new ScriptedTransport();
        var governor = new LocalBaselineResourceGovernor();
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });
        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);
        await using var pipeline = new PipelineProcessor(new PipelineOptions { QueueCapacity = 64, MaxBufferedBytes = 1024 * 1024, WorkerConcurrency = 2 });
        var engine = new TaskExecutionEngine(dispatcher, executor, pipeline, observer);

        // (a) initialTasks.Count (12) > MaxQueuedTasks (2) must NOT deadlock!
        var seeds = Enumerable.Range(0, 12)
            .Select(i => TaskSpecs.Operation("leaf", i, businessKey: $"seed-{i}"))
            .ToArray();

        var seedRun = await engine.ExecuteRunAsync(
            new RunExecutionRequest(
                new RunId("run-wp04b02-seeds"),
                new TenantId("tenant-1"),
                new SolutionId("sol-1"),
                spiderId,
                "v1",
                MaxTaskConcurrency: 2,
                MaxQueuedTasks: 2),
            seeds).AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(RunState.Succeeded, seedRun.FinalState);
        Assert.Equal(12, seedRun.SucceededTasks);

        // (b) Multi-worker fan-out: 4 parents each spawning 6 children (= 28 total tasks) with MaxQueuedTasks = 2!
        var fanoutParents = Enumerable.Range(0, 4)
            .Select(i => TaskSpecs.Operation("spawn", 6, businessKey: $"parent-{i}"))
            .ToArray();

        var fanoutRun = await engine.ExecuteRunAsync(
            new RunExecutionRequest(
                new RunId("run-wp04b02-fanout"),
                new TenantId("tenant-1"),
                new SolutionId("sol-1"),
                spiderId,
                "v1",
                MaxTaskConcurrency: 4,
                MaxQueuedTasks: 2),
            fanoutParents).AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(RunState.Succeeded, fanoutRun.FinalState);
        Assert.Equal(28, fanoutRun.SucceededTasks);

        // (c) Cancellation during saturated fan-out unwinds promptly without hanging!
        using var cts = new CancellationTokenSource();
        var slowParents = Enumerable.Range(0, 6)
            .Select(i => TaskSpecs.Operation("slow-spawn", 8, businessKey: $"slow-{i}"))
            .ToArray();

        var cancelTask = engine.ExecuteRunAsync(
            new RunExecutionRequest(
                new RunId("run-wp04b02-cancel"),
                new TenantId("tenant-1"),
                new SolutionId("sol-1"),
                spiderId,
                "v1",
                MaxTaskConcurrency: 2,
                MaxQueuedTasks: 2),
            slowParents,
            cts.Token).AsTask();

        await Task.Delay(30);
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await cancelTask.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task WP04B_03_SensitiveDataRedactor_AndSanitizedLogRecord_ScrubJsonQuotedAndDestructuredSecrets()
    {
        // 1. JSON & quoted secret assignments in inline text
        var rawJsonAndQuoted =
            """{"token": "json-tok-1", "accessToken": "camel-at-2", "clientSecret": "cs-3", "sku": "SKU-9"} password="hunter2" Cookie: "sid=abc999" key='val-secret-4'""";
        var scrubbed = SensitiveDataRedactor.SanitizeInlineText(rawJsonAndQuoted, maxLength: 512);

        Assert.DoesNotContain("json-tok-1", scrubbed, StringComparison.Ordinal);
        Assert.DoesNotContain("camel-at-2", scrubbed, StringComparison.Ordinal);
        Assert.DoesNotContain("cs-3", scrubbed, StringComparison.Ordinal);
        Assert.DoesNotContain("hunter2", scrubbed, StringComparison.Ordinal);
        Assert.DoesNotContain("abc999", scrubbed, StringComparison.Ordinal);
        Assert.DoesNotContain("val-secret-4", scrubbed, StringComparison.Ordinal);
        Assert.Contains("SKU-9", scrubbed, StringComparison.Ordinal);

        // 2. CamelCase / kebab-case header and property detection
        Assert.True(SensitiveDataRedactor.IsSensitivePropertyName("accessToken"));
        Assert.True(SensitiveDataRedactor.IsSensitivePropertyName("refreshToken"));
        Assert.True(SensitiveDataRedactor.IsSensitivePropertyName("clientSecret"));
        Assert.True(SensitiveDataRedactor.IsSensitivePropertyName("authToken"));
        Assert.True(SensitiveDataRedactor.IsSensitivePropertyName("signingSecret"));
        Assert.True(SensitiveDataRedactor.IsSensitiveHeader("X-File-Token"));
        Assert.False(SensitiveDataRedactor.IsSensitivePropertyName("business_key"));
        Assert.False(SensitiveDataRedactor.IsSensitivePropertyName("tenant_id"));

        // 3. Destructured {@Dto} StructureValue, DictionaryValue, and SequenceValue through BoundedSerilogSink!
        var captured = new ConcurrentQueue<LogEvent>();
        var sink = new ImmediateCaptureSink(captured);
        var options = new CrawlerLoggingOptions
        {
            Provider = "Serilog",
            QueueCapacity = 32,
            MaxEventBytes = 4096,
            MaxBufferedBytes = 65536,
            FlushTimeoutMs = 1000,
            EnableConsole = false,
            MinimumLevel = LogEventLevel.Information,
        };

        await using var bridge = new BoundedLogEventBridge(options, [sink], disposeInnerSinks: false);
        await using var boundedSink = new BoundedSerilogSink(bridge, ownsBridge: false);
        using var serilogLogger = new LoggerConfiguration()
            .MinimumLevel.Information()
            .WriteTo.Sink(boundedSink)
            .CreateLogger();

        var dto = new DestructuredSecretDto(
            Sku: "SKU-VISIBLE",
            AccessToken: "destructured-access-token-xyz",
            Password: "destructured-password-xyz",
            SigningSecret: "destructured-signing-secret-xyz",
            Meta: new Dictionary<string, string>
            {
                ["safeKey"] = "safeVal",
                ["clientSecret"] = "dict-secret-xyz",
            },
            Tags: ["tag-a", "Authorization: Bearer seq-bearer-xyz"]);

        serilogLogger.Information("Processed {@Dto}", dto);
        await bridge.FlushAndStopAsync();

        var ev = Assert.Single(captured);
        var rendered = ev.RenderMessage(CultureInfo.InvariantCulture);
        Assert.Contains("SKU-VISIBLE", rendered, StringComparison.Ordinal);
        Assert.Contains("safeVal", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("destructured-access-token-xyz", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("destructured-password-xyz", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("destructured-signing-secret-xyz", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("dict-secret-xyz", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("seq-bearer-xyz", rendered, StringComparison.Ordinal);

        foreach (var prop in ev.Properties)
        {
            var valText = prop.Value.ToString();
            Assert.DoesNotContain("destructured-access-token-xyz", valText, StringComparison.Ordinal);
            Assert.DoesNotContain("destructured-password-xyz", valText, StringComparison.Ordinal);
            Assert.DoesNotContain("destructured-signing-secret-xyz", valText, StringComparison.Ordinal);
            Assert.DoesNotContain("dict-secret-xyz", valText, StringComparison.Ordinal);
            Assert.DoesNotContain("seq-bearer-xyz", valText, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task WP04B_04_FixedRequestExecutor_CancellationDuringRetryBackoff_CompletesRequestBoundaryStrictlyOnce()
    {
        var transport = new ScriptedTransport();
        transport.EnqueueResponse(429, "rate-limited", headers: [new("Retry-After", "5")]);
        transport.EnqueueResponse(200, "never-reached");

        var governor = new LocalBaselineResourceGovernor();
        var sessionStore = new InMemorySessionStore();
        var recordingObserver = new CountingObserver();
        using var observer = new ExecutionObserverDispatcher(
            new RuntimeObservabilityOptions { EnableDetailedLogging = false },
            customObserver: recordingObserver);

        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);
        var reqCtx = CreateReqCtx(taskId: 401);

        var spec = Request.Get(
            "src-backoff",
            "https://backoff.example/item",
            retryPolicy: new RetryPolicy(maxAttempts: 3, baseDelay: TimeSpan.FromSeconds(1), maxDelay: TimeSpan.FromSeconds(10), respectRetryAfter: true));

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(60));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await executor.ExecuteAsync(spec, reqCtx, cts.Token));

        Assert.Equal(1, transport.CallCount);
        Assert.Equal(1, observer.Metrics.TotalRequestsStarted);
        Assert.Equal(1, observer.Metrics.TotalRequestsCompleted);
        Assert.Equal(1, recordingObserver.StartedCount);
        Assert.Equal(1, recordingObserver.CompletedCount);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
    }

    [Fact]
    public async Task WP04B_05_HttpPermitGuard_KeyedByAttempt_AllowsConcurrentDistinctDirectCalls_WhileRejectingSameAttemptNesting()
    {
        var transport = new ScriptedTransport();
        for (var i = 0; i < 6; i++)
        {
            transport.EnqueueResponse(200, $"ok-{i}");
        }

        var governor = new LocalBaselineResourceGovernor();
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });
        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);

        // 1. Sequential direct ExecuteAsync installs ambient tracker on current ExecutionContext.
        await using (var seq = await executor.ExecuteAsync(Request.Get("src", "https://guard.example/seq"), CreateReqCtx(taskId: 1)))
        {
            Assert.Equal(200, seq.StatusCode);
        }

        // 2. Two concurrent Task.Run calls inheriting the tracker MUST succeed simultaneously when TaskIds are distinct!
        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t1Ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t2Ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var taskA = Task.Run(async () =>
        {
            var ctxA = CreateReqCtx(taskId: 2);
            await using var respA = await executor.ExecuteAsync(Request.Get("src", "https://guard.example/a"), ctxA);
            t1Ready.SetResult();
            await barrier.Task;

            // Same-attempt nesting MUST STILL throw!
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await executor.ExecuteAsync(Request.Get("src", "https://guard.example/a-nested"), ctxA));
        });

        var taskB = Task.Run(async () =>
        {
            var ctxB = CreateReqCtx(taskId: 3);
            await using var respB = await executor.ExecuteAsync(Request.Get("src", "https://guard.example/b"), ctxB);
            t2Ready.SetResult();
            await barrier.Task;
        });

        await Task.WhenAll(t1Ready.Task, t2Ready.Task).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(2, governor.CurrentActiveConcurrencyPermits);

        barrier.SetResult();
        await Task.WhenAll(taskA, taskB).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
    }

    [Fact]
    public async Task WP04B_06_And_17_SessionDeltaMerge_PreservesSetCookieRotationAndExpiration_AndRfc6265MaxAgePrecedence()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var sessionStore = new InMemorySessionStore(clock);
        var tenant = new TenantId("tenant-sess");
        var sessId = new SessionId("sess-rot");

        // Pre-populate session with sid=v1 and temp=alive.
        await sessionStore.SaveAsync(new SessionSnapshot(
            sessId,
            tenant,
            "src-sess",
            new Dictionary<string, string> { ["sid"] = "v1", ["temp"] = "alive" },
            new Dictionary<string, string> { ["existingTok"] = "keep" },
            ExpiresAtUtc: null,
            Version: 1));

        var initial = await sessionStore.GetAsync(tenant, "src-sess", sessId);
        var sessionCtx = new SessionContext(tenant, "src-sess", sessId, initial, sessionStore);

        // Simulate mid-attempt Set-Cookie rotation (sid=v2) + expiration (temp Max-Age=0) + RFC 6265 Max-Age>0 overriding past Expires!
        var headers = new List<KeyValuePair<string, string>>
        {
            new("Set-Cookie", "sid=v2; Path=/; HttpOnly"),
            new("Set-Cookie", "temp=gone; Max-Age=0; Path=/"),
            new("Set-Cookie", "rfc_keep=yes; Max-Age=60; Expires=Thu, 01 Jan 1970 00:00:00 GMT"),
        };
        var parsedUpdates = SessionCookieParser.ExtractSetCookies(headers, clock.GetUtcNow());
        Assert.Equal("v2", parsedUpdates["sid"]);
        Assert.Null(parsedUpdates["temp"]);
        Assert.Equal("yes", parsedUpdates["rfc_keep"]);

        await sessionStore.ApplyCookieUpdatesAsync(tenant, "src-sess", sessId, parsedUpdates);

        // Same attempt mutates ONLY a token on SessionContext and saves!
        sessionCtx.SetToken("auth", "tok-2");
        await sessionCtx.SaveAsync();

        var afterSave = await sessionStore.GetAsync(tenant, "src-sess", sessId);
        Assert.NotNull(afterSave);
        Assert.Equal("v2", afterSave!.Cookies["sid"]);
        Assert.Equal("yes", afterSave.Cookies["rfc_keep"]);
        Assert.False(afterSave.Cookies.ContainsKey("temp"), "Expired cookie must NOT be resurrected by token save.");
        Assert.Equal("tok-2", afterSave.Tokens["auth"]);
        Assert.Equal("keep", afterSave.Tokens["existingTok"]);

        // WP04B-17: Merging Set-Cookie into an expired snapshot clears stale cookies/tokens and stale ExpiresAtUtc!
        var expSessId = new SessionId("sess-expired");
        await sessionStore.SaveAsync(new SessionSnapshot(
            expSessId,
            tenant,
            "src-sess",
            new Dictionary<string, string> { ["stale"] = "old" },
            new Dictionary<string, string> { ["staleTok"] = "old" },
            ExpiresAtUtc: clock.GetUtcNow().AddMinutes(1),
            Version: 1));

        clock.Advance(TimeSpan.FromMinutes(2));
        await sessionStore.ApplyCookieUpdatesAsync(tenant, "src-sess", expSessId, new Dictionary<string, string?> { ["fresh"] = "new" });
        var refreshed = await sessionStore.GetAsync(tenant, "src-sess", expSessId);
        Assert.NotNull(refreshed);
        Assert.Null(refreshed!.ExpiresAtUtc);
        Assert.False(refreshed.Cookies.ContainsKey("stale"));
        Assert.False(refreshed.Tokens.ContainsKey("staleTok"));
        Assert.Equal("new", refreshed.Cookies["fresh"]);
    }

    [Fact]
    public async Task WP04B_08_RequestBuilder_WithMethodPost_RederivesNonIdempotent_AndPreventsAutoRetry()
    {
        var defaultTarget = RequestTarget.ForSource("src-post", "https://post.example/submit"); // default method = GET
        var builder = new RequestBuilder(defaultTarget);
        builder.WithMethod("POST");
        using var prepared = builder.BuildPreparedRequest();
        Assert.Equal(IdempotencyClass.NonIdempotent, prepared.Idempotency);

        // Explicit WithIdempotency is preserved across WithMethod changes!
        var explicitBuilder = new RequestBuilder(defaultTarget);
        explicitBuilder.WithIdempotency(IdempotencyClass.SafeIdempotent).WithMethod("POST");
        using var explicitPrepared = explicitBuilder.BuildPreparedRequest();
        Assert.Equal(IdempotencyClass.SafeIdempotent, explicitPrepared.Idempotency);

        // Verify FixedRequestExecutor does NOT auto-retry POST built from default GET target!
        var transport = new ScriptedTransport();
        transport.EnqueueResponse(503, "fail");
        transport.EnqueueResponse(200, "must-not-run");

        var governor = new LocalBaselineResourceGovernor();
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });
        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);

        await using var resp = await executor.ExecuteAsync(
            defaultTarget,
            () =>
            {
                var b = new RequestBuilder(defaultTarget);
                b.WithMethod("POST").WithRetryPolicy(new RetryPolicy(3, TimeSpan.FromMilliseconds(5), TimeSpan.FromMilliseconds(50)));
                return b.BuildPreparedRequest();
            },
            CreateReqCtx(taskId: 801));

        Assert.Equal(503, resp.StatusCode);
        Assert.Equal(1, transport.CallCount);
    }

    [Fact]
    public async Task WP04B_09_FixedRequestExecutor_NeverShortensRetryAfter_AndDeclinesRetryWhenHintExceedsMaxDelay()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var transport = new ScriptedTransport();
        var governor = new LocalBaselineResourceGovernor(timeProvider: clock);
        var sessionStore = new InMemorySessionStore(clock);
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false }, timeProvider: clock);

        var executor = new FixedRequestExecutor(
            [transport],
            governor,
            sessionStore,
            observer,
            new FixedRequestExecutorOptions { TimeProvider = clock });

        // 1. Retry-After: 60 with MaxDelay: 5s -> MUST decline immediate retry (return 429 after 1 physical call, NEVER shorten to 5s!).
        transport.EnqueueResponse(429, "slow-down", headers: [new("Retry-After", "60")]);
        transport.EnqueueResponse(200, "should-not-hit");

        var specExceed = Request.Get(
            "src-ra",
            "https://ra.example/exceed",
            retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(5), useJitter: false, respectRetryAfter: true));

        await using (var resp = await executor.ExecuteAsync(specExceed, CreateReqCtx(taskId: 901)))
        {
            Assert.Equal(429, resp.StatusCode);
        }

        Assert.Equal(1, transport.CallCount);

        // 2. Retry-After: 2 with MaxDelay: 5s -> waits full 2 seconds on ManualTimeProvider before retrying!
        transport.Reset();
        transport.EnqueueResponse(429, "wait-2s", headers: [new("Retry-After", "2")]);
        transport.EnqueueResponse(200, "recovered-after-2s");

        var specRespect = Request.Get(
            "src-ra",
            "https://ra.example/respect",
            retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(5), useJitter: false, respectRetryAfter: true));

        var execTask = executor.ExecuteAsync(specRespect, CreateReqCtx(taskId: 902)).AsTask();
        Assert.True(await WaitUntilAsync(() => transport.CallCount == 1, TimeSpan.FromSeconds(2)));

        // Advance only 1 second (< 2s Retry-After): MUST NOT have retried yet!
        clock.Advance(TimeSpan.FromSeconds(1));
        await Task.Delay(20);
        Assert.Equal(1, transport.CallCount);
        Assert.False(execTask.IsCompleted);

        // Advance second 1s (= 2s total): retry fires and succeeds!
        clock.Advance(TimeSpan.FromSeconds(1));
        await using var recovered = await execTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(200, recovered.StatusCode);
        Assert.Equal(2, transport.CallCount);
    }

    [Fact]
    public async Task WP04B_10_And_14_LocalBaselineResourceGovernor_ComprehensiveSemanticsAndDeterminism()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var governor = new LocalBaselineResourceGovernor(
            [
                new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 2, revision: PolicyRevision.Zero),
                new ResourcePolicy(ResourceScopeKind.Source, "src-gov", ResourceKind.RequestConcurrency, limit: 1, revision: PolicyRevision.Zero),
                new ResourcePolicy(ResourceScopeKind.Source, "src-zero", ResourceKind.RequestConcurrency, limit: 0, revision: PolicyRevision.Zero),
                new ResourcePolicy(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate, limit: 2, burstCapacity: 0, windowSeconds: 2, revision: PolicyRevision.Zero),
            ],
            clock);

        // 1. limit == 0 explicitly blocks admission with accurate WaitReason.SourceLimit!
        var zeroReq = new ResourceReservationRequest(
            new ResourceScopeVector(sourceId: "src-zero"),
            ResourceKind.RequestConcurrency,
            timeout: TimeSpan.FromMilliseconds(50));
        var zeroTask = governor.AcquireAsync(zeroReq).AsTask();
        await Task.Delay(20);
        clock.Advance(TimeSpan.FromMilliseconds(100));
        var zeroEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () => await zeroTask.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(WaitReason.SourceLimit, zeroEx.PrimaryWaitReason);

        // 2. Multi-scope atomic rollback & PendingWaiters & simultaneous ActiveConstraints!
        var scopeGov = new ResourceScopeVector(tenantId: new TenantId("t-gov"), sourceId: "src-gov");
        var heldPermit = await governor.AcquireAsync(new ResourceReservationRequest(scopeGov, ResourceKind.RequestConcurrency));

        // Second acquirer on src-gov (limit=1) must NOT leak a Global permit while waiting, and PendingWaiters must increment!
        var waitingTask = governor.AcquireAsync(new ResourceReservationRequest(scopeGov, ResourceKind.RequestConcurrency)).AsTask();
        Assert.True(await WaitUntilAsync(
            () => governor.GetSnapshotAsync(ResourceScopeKind.Source, "src-gov", ResourceKind.RequestConcurrency).AsTask().GetAwaiter().GetResult().Pending == 1,
            TimeSpan.FromSeconds(2)));

        var globalSnapWhileWaiting = await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
        Assert.Equal(1, globalSnapWhileWaiting.InFlight); // Atomic rollback: waiting task holds ZERO global slots!

        // Double-dispose idempotency on heldPermit releases exactly ONCE and unblocks waiter!
        heldPermit.Dispose();
        heldPermit.Dispose();
        await heldPermit.DisposeAsync();
        Assert.Equal(1, governor.TotalConcurrencyPermitsReleased);

        var secondPermit = await waitingTask.WaitAsync(TimeSpan.FromSeconds(2));
        var diag = Assert.IsAssignableFrom<IResourcePermitDiagnostics>(secondPermit).WaitDiagnostics;
        Assert.NotNull(diag);
        Assert.Equal(WaitReason.SourceLimit, diag!.PrimaryReason);
        Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Source, "src-gov", ResourceKind.RequestConcurrency)).Pending);

        // 3. Draining -> Satisfied transition when lowering limit below active InFlight + Stale PolicyRevision rejected!
        var rev2 = new PolicyRevision(2);
        var drainingPolicy = await governor.ApplyPolicyAsync(
            new ResourcePolicy(ResourceScopeKind.Source, "src-gov", ResourceKind.RequestConcurrency, limit: 0, revision: rev2));
        Assert.Equal(PolicyEnforcementState.Draining, drainingPolicy.EnforcementState);

        // Stale revision (1 < 2) MUST be rejected!
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await governor.ApplyPolicyAsync(
                new ResourcePolicy(ResourceScopeKind.Source, "src-gov", ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(1))));

        await secondPermit.DisposeAsync();
        var satisfiedSnap = await governor.GetSnapshotAsync(ResourceScopeKind.Source, "src-gov", ResourceKind.RequestConcurrency);
        Assert.Equal(PolicyEnforcementState.Satisfied, satisfiedSnap.EnforcementState);
        Assert.Equal(0, satisfiedSnap.InFlight);

        // 4. Simultaneous ActiveConstraints (both Global=0 and Source=0 active on src-gov)
        await governor.ApplyPolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 0, revision: new PolicyRevision(1)));
        var dualBlockTask = governor.AcquireAsync(new ResourceReservationRequest(scopeGov, ResourceKind.RequestConcurrency, timeout: TimeSpan.FromMilliseconds(50))).AsTask();
        await Task.Delay(20);
        clock.Advance(TimeSpan.FromMilliseconds(100));
        var dualEx = await Assert.ThrowsAsync<ResourceAdmissionException>(async () => await dualBlockTask.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Contains(WaitReason.GlobalLimit, dualEx.ActiveConstraints);
        Assert.Contains(WaitReason.SourceLimit, dualEx.ActiveConstraints);

        // 5. Rate token non-refund & NO burst reset on rate increase!
        var rateScope = new ResourceScopeVector(sourceId: "src-rate");
        var r1 = await governor.AcquireAsync(new ResourceReservationRequest(rateScope, ResourceKind.RequestRate));
        var r2 = await governor.AcquireAsync(new ResourceReservationRequest(rateScope, ResourceKind.RequestRate));
        await r1.DisposeAsync();
        await r2.DisposeAsync();
        Assert.Equal(2, governor.TotalRateTokensConsumed);

        // Bucket is now at 0 tokens. Increase limit from 2/2s to 10/2s at same timestamp: MUST stay at 0 tokens (no sudden burst)!
        await governor.ApplyPolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source,
            "src-rate",
            ResourceKind.RequestRate,
            limit: 10,
            burstCapacity: 5,
            windowSeconds: 2,
            revision: new PolicyRevision(1)));

        var rateSnapAfterIncrease = await governor.GetSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate);
        Assert.Equal(0, rateSnapAfterIncrease.Available);

        // Advance 200ms at new rate (5 tokens/sec -> 1 token refilled smoothly).
        clock.Advance(TimeSpan.FromMilliseconds(200));
        var rateSnapAfterRefill = await governor.GetSnapshotAsync(ResourceScopeKind.Source, "src-rate", ResourceKind.RequestRate);
        Assert.Equal(1, rateSnapAfterRefill.Available);
    }

    [Fact]
    public async Task WP04B_11_TaskExecutionEngine_AssetDownload_ClassifiesNon2xxFailures_AndUsesStoredResponseBodySha256()
    {
        var transport = new ScriptedTransport();
        transport.EnqueueResponse(404, "not-found");
        transport.EnqueueResponse(503, "unavailable", headers: [new("Retry-After", "3")]);

        const string expectedStoredSha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        var storedRef = new AssetReference(
            new AssetId("asset-stored-1"),
            new TenantId("tenant-asset"),
            "store-s3",
            "tenant-asset/aa/obj",
            expectedStoredSha,
            byteLength: 4096,
            contentType: "application/octet-stream");
        transport.EnqueueCustomResponse(req => new CrawlResponse(
            new TransportMetadata(200, req.Uri),
            new StoredResponseBody(storedRef)));

        var governor = new LocalBaselineResourceGovernor();
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });
        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);
        await using var pipeline = new PipelineProcessor();
        var engine = new TaskExecutionEngine(new NoOpDispatcher(), executor, pipeline, observer);

        var spiderId = new SpiderId("spider.asset");

        // 1. HTTP 404 -> PermanentFailure (PermanentClient4xx), never Succeeded!
        var outcome404 = await engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-asset"),
            new GlobalTaskId(1101),
            AttemptEpoch.Initial,
            new TenantId("tenant-asset"),
            new SolutionId("sol-asset"),
            spiderId,
            "v1",
            TaskSpecs.Asset(Request.Get("src-a", "https://asset.example/404", retryPolicy: RetryPolicy.None))));

        Assert.Equal(TaskOutcomeKind.PermanentFailure, outcome404.OutcomeKind);
        Assert.Equal(ErrorCategory.PermanentClient4xx, outcome404.ErrorCategory);

        // 2. HTTP 503 -> RetryableFailure (ServerError5xx) with Retry-After preserved!
        var outcome503 = await engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-asset"),
            new GlobalTaskId(1102),
            AttemptEpoch.Initial,
            new TenantId("tenant-asset"),
            new SolutionId("sol-asset"),
            spiderId,
            "v1",
            TaskSpecs.Asset(Request.Get("src-a", "https://asset.example/503", retryPolicy: RetryPolicy.None))));

        Assert.Equal(TaskOutcomeKind.RetryableFailure, outcome503.OutcomeKind);
        Assert.Equal(ErrorCategory.ServerError5xx, outcome503.ErrorCategory);
        Assert.Equal(TimeSpan.FromSeconds(3), outcome503.RetryAfter);

        // 3. StoredResponseBody -> preserves AssetReference.Sha256Hex directly!
        var outcomeStored = await engine.ExecuteTaskAttemptAsync(new TaskDispatchContext(
            new RunId("run-asset"),
            new GlobalTaskId(1103),
            AttemptEpoch.Initial,
            new TenantId("tenant-asset"),
            new SolutionId("sol-asset"),
            spiderId,
            "v1",
            TaskSpecs.Asset(Request.Get("src-a", "https://asset.example/stored", retryPolicy: RetryPolicy.None))));

        Assert.Equal(TaskOutcomeKind.Succeeded, outcomeStored.OutcomeKind);
        var emission = Assert.Single(outcomeStored.Effects.Results);
        Assert.Equal(expectedStoredSha, emission.ContentHash);
        Assert.Contains(expectedStoredSha, Encoding.UTF8.GetString(emission.PayloadUtf8.Span), StringComparison.Ordinal);
    }

    [Fact]
    public async Task WP04B_12_FixedRequestExecutor_DisposesUnderlyingStreamingTransportStreamStrictlyOnce()
    {
        var disposeCountingStream = new DisposeCountingMemoryStream("stream-body-bytes"u8.ToArray());
        var transport = new ScriptedTransport();
        transport.EnqueueCustomResponse(req => new CrawlResponse(
            new TransportMetadata(200, req.Uri),
            new StreamingResponseBody(disposeCountingStream)));

        var governor = new LocalBaselineResourceGovernor();
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });
        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);

        await using (var resp = await executor.ExecuteAsync(Request.Get("src-s", "https://stream.example/file"), CreateReqCtx(taskId: 1201)))
        {
            var text = await resp.ReadUtf8StringAsync();
            Assert.Equal("stream-body-bytes", text);
        }

        Assert.Equal(1, disposeCountingStream.DisposeCount);
    }

    [Fact]
    public async Task WP04B_13_PipelineProcessor_DisposeAsync_DrainsOrphanedQueuedItemsOnShutdownTimeout()
    {
        var stallGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var enteredFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var stalledSink = new InlineResultSink(async (_, _, ct) =>
        {
            enteredFirst.TrySetResult();
            await stallGate.Task.WaitAsync(ct);
        });

        var pipeline = new PipelineProcessor(
            new PipelineOptions
            {
                QueueCapacity = 8,
                MaxBufferedBytes = 65536,
                WorkerConcurrency = 1,
                ShutdownDrainTimeoutMs = 80,
            },
            resultSink: stalledSink);

        var runId = new RunId("run-orphan");
        var firstEffects = new CrawlEffects(results: [new ResultEmission("r1", "Dto", 1, new byte[64])]);
        var secondEffects = new CrawlEffects(results: [new ResultEmission("r2", "Dto", 1, new byte[64])]);

        // Item 1 stalls inside the single worker.
        var task1 = pipeline.EnqueueAsync(runId, new GlobalTaskId(1), AttemptEpoch.Initial, firstEffects, waitForDelivery: true).AsTask();
        await enteredFirst.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // Item 2 remains sitting orphaned in the channel!
        var task2 = pipeline.EnqueueAsync(runId, new GlobalTaskId(2), AttemptEpoch.Initial, secondEffects, waitForDelivery: true).AsTask();
        Assert.True(await WaitUntilAsync(() => pipeline.CurrentQueuedItems == 2, TimeSpan.FromSeconds(2)));

        // DisposeAsync times out, cancels worker, AND drains orphaned item 2 cleanly!
        await pipeline.DisposeAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await task1.WaitAsync(TimeSpan.FromSeconds(2)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await task2.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(0, pipeline.CurrentQueuedItems);
        Assert.Equal(0, pipeline.CurrentBufferedBytes);
    }

    [Fact]
    public async Task WP04B_16_BoundedLogEventBridge_FlushTimeout_DefersInnerSinkDisposalUntilEmitReturns()
    {
        var gate = new ManualResetEventSlim(false);
        var sink = new DisposalRaceDetectingSink(gate);

        var options = new CrawlerLoggingOptions
        {
            Provider = "Serilog",
            QueueCapacity = 8,
            MaxEventBytes = 512,
            MaxBufferedBytes = 4096,
            FlushTimeoutMs = 80,
            EnableConsole = false,
            MinimumLevel = LogEventLevel.Information,
        };

        var bridge = new BoundedLogEventBridge(options, [sink], disposeInnerSinks: true);
        var template = new Serilog.Parsing.MessageTemplateParser().Parse("blocked");
        var rec = SanitizedLogRecord.FromLogEvent(
            new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, []),
            options.MaxEventBytes);
        Assert.True(bridge.TryEnqueue(in rec));
        Assert.True(await WaitUntilAsync(() => sink.IsInsideEmit, TimeSpan.FromSeconds(2)));

        // FlushAndStopAsync times out while sink is STILL inside Emit -> MUST NOT dispose sink yet!
        await bridge.FlushAndStopAsync();
        Assert.True(bridge.FlushTimedOut);
        Assert.False(sink.WasDisposed, "Inner sink must NOT be disposed concurrently while Emit() is still executing (WP04B-16).");

        // Once Emit unblocks, deferred continuation disposes inner sink cleanly with zero race!
        gate.Set();
        Assert.True(await WaitUntilAsync(() => sink.WasDisposed, TimeSpan.FromSeconds(2)));
        Assert.False(sink.DisposedWhileEmitting);
    }

    [Fact]
    public async Task WP04B_17_SdkSpiderDispatcher_DoesNotDoubleEmitPrimitiveStringReturnValue()
    {
        var spiderId = new SpiderId("spider.string-dedup");
        var opDesc = new OperationDescriptor("echo.str", "void", "string", 1, true, IdempotencyClass.SafeIdempotent);
        var regOp = new RegisteredOperation(
            opDesc,
            async (_, _, ctx, ct) =>
            {
                await ctx.EmitResultAsync("hello-world", ct: ct);
                return SpiderJsonSerializer.SerializeToUtf8Bytes("hello-world");
            },
            hasReturnValue: true);

        var definition = new SpiderDefinition(
            spiderId,
            new PackageVersionKey("TestPkg", "1.0.0", "hash-str"),
            [opDesc],
            [],
            []);

        var registry = new SpiderRegistrationRegistry();
        registry.RegisterSpider(new RegisteredSpider(definition, _ => new DummySpider(), [regOp], []));

        var dispatcher = new SdkSpiderDispatcher(registry, new InMemorySessionStore());
        var dispatchCtx = new TaskDispatchContext(
            new RunId("run-str"),
            new GlobalTaskId(1701),
            AttemptEpoch.Initial,
            new TenantId("t-str"),
            new SolutionId("s-str"),
            spiderId,
            "hash-str",
            TaskSpecs.Operation("echo.str"));

        var outcome = await dispatcher.DispatchOperationAsync(dispatchCtx, RejectingNetworkRequestExecutor.Instance);
        Assert.Equal(TaskOutcomeKind.Succeeded, outcome.OutcomeKind);
        Assert.Single(outcome.Effects.Results); // Explicitly emitted "hello-world" MUST NOT be double-emitted as System.String!
    }

    [Fact]
    public async Task WP04B_R1_CrossOriginRedirect_DoesNotSendSourceCookie_AndDoesNotPoisonSourceSession()
    {
        var governor = new LocalBaselineResourceGovernor();
        using var observer = new ExecutionObserverDispatcher(
            new RuntimeObservabilityOptions { EnableObservability = true, EnableDetailedLogging = false });
        var sessionStore = new InMemorySessionStore();
        var transport = new ScriptedTransport();
        var executor = new FixedRequestExecutor(
            [transport],
            governor,
            sessionStore,
            observer,
            new FixedRequestExecutorOptions { MaxRedirects = 5 });

        var tenant = new TenantId("tenant-xorig");
        var sessionId = new SessionId("sess-xorig");
        await sessionStore.SaveAsync(new SessionSnapshot(
            sessionId,
            tenant,
            "src-xorig",
            new Dictionary<string, string> { ["sid"] = "source-secret-cookie" }.AsReadOnly(),
            new Dictionary<string, string>().AsReadOnly(),
            ExpiresAtUtc: null,
            Version: 1));

        string? hop1Cookie = null;
        string? hop2Cookie = null;
        SessionId? hop2ContextSession = null;

        transport.EnqueueCustomResponse(req =>
        {
            hop1Cookie = req.Headers.FirstOrDefault(h => h.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase)).Value;
            return new CrawlResponse(
                new TransportMetadata(
                    302,
                    req.Uri,
                    headers: [new KeyValuePair<string, string>("Location", "https://foreign-b.example/landing")]),
                new EmptyResponseBody());
        });

        transport.EnqueueCustomResponse((req, ctx) =>
        {
            hop2Cookie = req.Headers.FirstOrDefault(h => h.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase)).Value;
            hop2ContextSession = ctx.SessionId;
            return new CrawlResponse(
                new TransportMetadata(
                    200,
                    req.Uri,
                    headers:
                    [
                        new KeyValuePair<string, string>("Set-Cookie", "sid=evil-poison; Path=/"),
                        new KeyValuePair<string, string>("Set-Cookie", "foreign=attacker; Path=/"),
                    ]),
                new EmptyResponseBody());
        });

        var reqCtx = new RequestExecutionContext(
            new RunId("run-xorig"),
            new GlobalTaskId(2001),
            AttemptEpoch.Initial,
            tenant,
            new SolutionId("sol-xorig"),
            new SpiderId("spider.xorig"),
            "v1",
            SessionId: sessionId);

        var spec = new RequestSpec(
            "GET",
            new Uri("https://origin-a.example/start"),
            "src-xorig",
            sessionId: sessionId,
            retryPolicy: RetryPolicy.None);

        await using (var response = await executor.ExecuteAsync(spec, reqCtx))
        {
            Assert.Equal(200, response.StatusCode);
        }

        Assert.Equal(2, transport.CallCount);
        Assert.Equal("sid=source-secret-cookie", hop1Cookie);
        Assert.Null(hop2Cookie); // Cross-origin hop MUST NOT receive source Cookie!
        Assert.Null(hop2ContextSession); // Cross-origin hop MUST NOT bind source SessionId!

        var afterCrossOrigin = await sessionStore.GetAsync(tenant, "src-xorig", sessionId);
        Assert.NotNull(afterCrossOrigin);
        Assert.Equal("source-secret-cookie", afterCrossOrigin!.Cookies["sid"]);
        Assert.False(afterCrossOrigin.Cookies.ContainsKey("foreign"));

        // Verify same-origin redirect STILL preserves session cookies and persists same-origin Set-Cookie.
        transport.Reset();
        string? sameHop2Cookie = null;
        transport.EnqueueCustomResponse(req => new CrawlResponse(
            new TransportMetadata(
                302,
                req.Uri,
                headers: [new KeyValuePair<string, string>("Location", "/same-origin-step2")]),
            new EmptyResponseBody()));
        transport.EnqueueCustomResponse(req =>
        {
            sameHop2Cookie = req.Headers.FirstOrDefault(h => h.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase)).Value;
            return new CrawlResponse(
                new TransportMetadata(
                    200,
                    req.Uri,
                    headers: [new KeyValuePair<string, string>("Set-Cookie", "rotated=ok; Path=/")]),
                new EmptyResponseBody());
        });

        await using (var sameResp = await executor.ExecuteAsync(spec, reqCtx))
        {
            Assert.Equal(200, sameResp.StatusCode);
        }

        Assert.Equal("sid=source-secret-cookie", sameHop2Cookie);
        var afterSameOrigin = await sessionStore.GetAsync(tenant, "src-xorig", sessionId);
        Assert.Equal("ok", afterSameOrigin!.Cookies["rotated"]);
    }

    [Fact]
    public async Task WP04B_R2_Redirect307_WithBodyStream_ReplaysSeekableStreamBytes_AndReturns307ForNonSeekableStream()
    {
        var governor = new LocalBaselineResourceGovernor();
        using var observer = new ExecutionObserverDispatcher(
            new RuntimeObservabilityOptions { EnableObservability = true, EnableDetailedLogging = false });
        var transport = new ScriptedTransport();
        var executor = new FixedRequestExecutor(
            [transport],
            governor,
            new InMemorySessionStore(),
            observer,
            new FixedRequestExecutorOptions { MaxRedirects = 5 });

        // Case A: Seekable BodyStream positioned mid-stream replays exact payload across 307 hop!
        var rawBytes = Encoding.UTF8.GetBytes("prefix|payload-307");
        using var seekableStream = new MemoryStream(rawBytes);
        seekableStream.Position = "prefix|".Length;

        string? hop1Payload = null;
        string? hop2Payload = null;

        transport.EnqueueCustomResponse(req =>
        {
            Assert.NotNull(req.BodyStream);
            using var reader = new StreamReader(req.BodyStream!, Encoding.UTF8, leaveOpen: true);
            hop1Payload = reader.ReadToEnd();
            return new CrawlResponse(
                new TransportMetadata(
                    307,
                    req.Uri,
                    headers: [new KeyValuePair<string, string>("Location", "/upload-final")]),
                new EmptyResponseBody());
        });

        transport.EnqueueCustomResponse(req =>
        {
            Assert.NotNull(req.BodyStream);
            using var reader = new StreamReader(req.BodyStream!, Encoding.UTF8, leaveOpen: true);
            hop2Payload = reader.ReadToEnd();
            return new CrawlResponse(
                new TransportMetadata(200, req.Uri),
                new EmptyResponseBody());
        });

        var target = new RequestTarget("POST", new Uri("https://redir307.example/upload"), "src-307");
        await using (var resp = await executor.ExecuteAsync(
            target,
            () => new PreparedRequest(
                "POST",
                target.Uri,
                target.SourceId,
                bodyStream: seekableStream,
                contentType: "text/plain",
                idempotency: IdempotencyClass.NonIdempotent,
                leaveStreamOpen: true,
                retryPolicy: RetryPolicy.None),
            CreateReqCtx(2002)))
        {
            Assert.Equal(200, resp.StatusCode);
        }

        Assert.Equal(2, transport.CallCount);
        Assert.Equal("payload-307", hop1Payload);
        Assert.Equal("payload-307", hop2Payload);

        // Case B: Non-seekable BodyStream MUST NOT silently follow 307 with a 0-byte body; returns 307 cleanly!
        transport.Reset();
        using var nonSeekable = new NonSeekableMemoryStream(Encoding.UTF8.GetBytes("nonseek-body"));
        string? nonSeekHop1 = null;

        transport.EnqueueCustomResponse(req =>
        {
            Assert.NotNull(req.BodyStream);
            using var reader = new StreamReader(req.BodyStream!, Encoding.UTF8, leaveOpen: true);
            nonSeekHop1 = reader.ReadToEnd();
            return new CrawlResponse(
                new TransportMetadata(
                    307,
                    req.Uri,
                    headers: [new KeyValuePair<string, string>("Location", "/upload-final")]),
                new EmptyResponseBody());
        });

        await using (var resp307 = await executor.ExecuteAsync(
            target,
            () => new PreparedRequest(
                "POST",
                target.Uri,
                target.SourceId,
                bodyStream: nonSeekable,
                contentType: "text/plain",
                idempotency: IdempotencyClass.NonIdempotent,
                leaveStreamOpen: true,
                retryPolicy: RetryPolicy.None),
            CreateReqCtx(2003)))
        {
            Assert.Equal(307, resp307.StatusCode);
        }

        Assert.Equal(1, transport.CallCount);
        Assert.Equal("nonseek-body", nonSeekHop1);
    }

    [Fact]
    public void WP04B_R3_SensitiveDataRedactor_QuotedSecretRegex_CompletesInLinearTimeOnBackslashStorm()
    {
        // Warm up regex compilation before measuring.
        _ = SensitiveDataRedactor.SanitizeInlineText("token=\"warm\"", maxLength: 512);

        var stormUnquotedKey = "token=\"" + new string('\\', 64);
        var stormQuotedKey = "\"token\": \"" + new string('\\', 64);

        var sw = Stopwatch.StartNew();
        var r1 = SensitiveDataRedactor.SanitizeInlineText(stormUnquotedKey, maxLength: 512);
        var r2 = SensitiveDataRedactor.SanitizeInlineText(stormQuotedKey, maxLength: 512);
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromMilliseconds(100), $"Potential ReDoS regression: took {sw.Elapsed.TotalMilliseconds:F2} ms.");
        Assert.NotNull(r1);
        Assert.NotNull(r2);

        // Terminated quoted secrets with escaped quotes inside must still be fully redacted.
        var escaped = SensitiveDataRedactor.SanitizeInlineText("password=\"foo\\\"bar\" ok=1", maxLength: 512);
        Assert.DoesNotContain("foo", escaped, StringComparison.Ordinal);
        Assert.DoesNotContain("bar", escaped, StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", escaped, StringComparison.Ordinal);
        Assert.Contains("ok=1", escaped, StringComparison.Ordinal);

        var jsonEscaped = SensitiveDataRedactor.SanitizeInlineText("{\"accessToken\":\"abc\\\"def\",\"sku\":\"SKU-9\"}", maxLength: 512);
        Assert.DoesNotContain("abc", jsonEscaped, StringComparison.Ordinal);
        Assert.DoesNotContain("def", jsonEscaped, StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", jsonEscaped, StringComparison.Ordinal);
        Assert.Contains("SKU-9", jsonEscaped, StringComparison.Ordinal);
    }

    private static RequestExecutionContext CreateReqCtx(long taskId) => new(
        new RunId("run-audit"),
        new GlobalTaskId(taskId),
        AttemptEpoch.Initial,
        new TenantId("tenant-audit"),
        new SolutionId("sol-audit"),
        new SpiderId("spider.audit"),
        "v1");

    private static async Task<bool> WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (predicate())
            {
                return true;
            }

            await Task.Delay(5);
        }

        return predicate();
    }

    private sealed record DestructuredSecretDto(
        string Sku,
        string AccessToken,
        string Password,
        string SigningSecret,
        Dictionary<string, string> Meta,
        string[] Tags);

    private sealed class DummySpider : Spider;

    private sealed class BlockingCaptureSink(ManualResetEventSlim gate, ConcurrentQueue<LogEvent> captured) : ILogEventSink
    {
        private int _blocked;

        public bool IsBlockedOnGate => Volatile.Read(ref _blocked) != 0;

        public void Emit(LogEvent logEvent)
        {
            if (!gate.IsSet)
            {
                Interlocked.Exchange(ref _blocked, 1);
                gate.Wait();
            }

            captured.Enqueue(logEvent);
        }
    }

    private sealed class ImmediateCaptureSink(ConcurrentQueue<LogEvent> captured) : ILogEventSink
    {
        public void Emit(LogEvent logEvent) => captured.Enqueue(logEvent);
    }

    private sealed class DisposalRaceDetectingSink(ManualResetEventSlim gate) : ILogEventSink, IDisposable
    {
        private int _inEmit;
        private int _disposed;
        private int _raced;

        public bool IsInsideEmit => Volatile.Read(ref _inEmit) != 0;

        public bool WasDisposed => Volatile.Read(ref _disposed) != 0;

        public bool DisposedWhileEmitting => Volatile.Read(ref _raced) != 0;

        public void Emit(LogEvent logEvent)
        {
            Interlocked.Exchange(ref _inEmit, 1);
            try
            {
                gate.Wait();
            }
            finally
            {
                Interlocked.Exchange(ref _inEmit, 0);
            }
        }

        public void Dispose()
        {
            if (Volatile.Read(ref _inEmit) != 0)
            {
                Interlocked.Exchange(ref _raced, 1);
            }

            Interlocked.Exchange(ref _disposed, 1);
        }
    }

    private sealed class CountingObserver : IExecutionObserver
    {
        private int _started;
        private int _completed;

        public int StartedCount => Volatile.Read(ref _started);

        public int CompletedCount => Volatile.Read(ref _completed);

        public void OnStarted(in ExecutionStartSnapshot snapshot) => Interlocked.Increment(ref _started);

        public void OnCompleted(in ExecutionCompleteSnapshot snapshot) => Interlocked.Increment(ref _completed);
    }

    private sealed class ScriptedTransport : ITransport
    {
        private readonly Queue<Func<PreparedRequest, TransportContext, CrawlResponse>> _script = new();
        private int _callCount;

        public string TransportId => "http";

        public TransportCapabilities Capabilities => TransportCapabilities.Http11 | TransportCapabilities.Streaming;

        public int CallCount => Volatile.Read(ref _callCount);

        public void Reset()
        {
            _script.Clear();
            Interlocked.Exchange(ref _callCount, 0);
        }

        public void EnqueueResponse(int statusCode, string body, IReadOnlyList<KeyValuePair<string, string>>? headers = null) =>
            _script.Enqueue((req, _) =>
            {
                var bytes = Encoding.UTF8.GetBytes(body);
                return new CrawlResponse(
                    new TransportMetadata(statusCode, req.Uri, headers: headers),
                    new StreamingResponseBody(new MemoryStream(bytes)));
            });

        public void EnqueueCustomResponse(Func<PreparedRequest, CrawlResponse> factory) =>
            _script.Enqueue((req, _) => factory(req));

        public void EnqueueCustomResponse(Func<PreparedRequest, TransportContext, CrawlResponse> factory) =>
            _script.Enqueue(factory);

        public ValueTask<CrawlResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _callCount);
            if (_script.Count == 0)
            {
                throw new InvalidOperationException("No scripted response available.");
            }

            return ValueTask.FromResult(_script.Dequeue()(request, context));
        }
    }

    private sealed class NonSeekableMemoryStream(byte[] data) : Stream
    {
        private readonly MemoryStream _inner = new(data);

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => _inner.Read(buffer, offset, count);

        public override int Read(Span<byte> buffer) => _inner.Read(buffer);

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            _inner.ReadAsync(buffer, cancellationToken);

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                _inner.Dispose();
            }

            base.Dispose(disposing);
        }
    }

    private sealed class DisposeCountingMemoryStream(byte[] data) : MemoryStream(data)
    {
        private int _disposeCount;

        public int DisposeCount => Volatile.Read(ref _disposeCount);

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Interlocked.Increment(ref _disposeCount);
            }

            base.Dispose(disposing);
        }
    }

    private sealed class FanOutTestDispatcher : ISpiderTaskDispatcher
    {
        public async ValueTask<TaskExecutionOutcome> DispatchOperationAsync(
            TaskDispatchContext context,
            IRequestExecutor requestExecutor,
            CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            switch (context.TaskSpec.OperationId)
            {
                case "leaf":
                    return TaskExecutionOutcome.Succeeded(new CrawlEffects(results:
                    [
                        new ResultEmission($"{context.TaskId}:leaf", "int", 1, context.TaskSpec.InputPayloadUtf8),
                    ]));

                case "spawn":
                {
                    var count = SpiderJsonSerializer.Deserialize<int>(context.TaskSpec.InputPayloadUtf8);
                    var children = Enumerable.Range(0, count)
                        .Select(i => TaskSpecs.Operation("leaf", i, businessKey: $"{context.TaskId}-c{i}"))
                        .ToArray();
                    return TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: children));
                }

                case "slow-spawn":
                {
                    await Task.Delay(25, ct);
                    var count = SpiderJsonSerializer.Deserialize<int>(context.TaskSpec.InputPayloadUtf8);
                    var children = Enumerable.Range(0, count)
                        .Select(i => TaskSpecs.Operation("slow-spawn", 1, businessKey: $"{context.TaskId}-s{i}"))
                        .ToArray();
                    return TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: children));
                }

                default:
                    throw new InvalidOperationException($"Unknown op '{context.TaskSpec.OperationId}'.");
            }
        }

        public ValueTask<TaskExecutionOutcome> DispatchHandlerAsync(
            TaskDispatchContext context,
            CrawlResponse response,
            IRequestExecutor requestExecutor,
            CancellationToken ct = default) =>
            ValueTask.FromResult(TaskExecutionOutcome.Succeeded());
    }

    private sealed class NoOpDispatcher : ISpiderTaskDispatcher
    {
        public ValueTask<TaskExecutionOutcome> DispatchOperationAsync(TaskDispatchContext context, IRequestExecutor requestExecutor, CancellationToken ct = default) =>
            ValueTask.FromResult(TaskExecutionOutcome.Succeeded());

        public ValueTask<TaskExecutionOutcome> DispatchHandlerAsync(TaskDispatchContext context, CrawlResponse response, IRequestExecutor requestExecutor, CancellationToken ct = default) =>
            ValueTask.FromResult(TaskExecutionOutcome.Succeeded());
    }

    private sealed class InlineResultSink(Func<RunId, IReadOnlyList<ResultEmission>, CancellationToken, ValueTask> handler) : IResultSink
    {
        public string SinkId => "inline-sink";

        public ValueTask WriteBatchAsync(RunId runId, IReadOnlyList<ResultEmission> results, CancellationToken ct = default) =>
            handler(runId, results, ct);
    }

    /// <summary>
    /// Deterministic injectable <see cref="TimeProvider"/> driving timers, UTC time, and monotonic timestamps cleanly.
    /// </summary>
    private sealed class ManualTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private readonly Lock _lock = new();
        private readonly List<ManualTimer> _timers = [];
        private DateTimeOffset _utcNow = startUtc;
        private long _timestampTicks = startUtc.UtcTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_lock)
            {
                return _utcNow;
            }
        }

        public override long GetTimestamp()
        {
            lock (_lock)
            {
                return _timestampTicks;
            }
        }

        public void Advance(TimeSpan delta)
        {
            List<ManualTimer> due = [];
            lock (_lock)
            {
                _utcNow = _utcNow.Add(delta);
                _timestampTicks += delta.Ticks;

                for (var i = _timers.Count - 1; i >= 0; i--)
                {
                    var timer = _timers[i];
                    if (timer.IsDisposed)
                    {
                        _timers.RemoveAt(i);
                        continue;
                    }

                    if (timer.DueTicks <= _timestampTicks)
                    {
                        due.Add(timer);
                        _timers.RemoveAt(i);
                    }
                }
            }

            for (var i = 0; i < due.Count; i++)
            {
                due[i].Fire();
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(this, callback, state);
            timer.Change(dueTime, period);
            return timer;
        }

        private void RegisterOrUpdate(ManualTimer timer, long dueTicks)
        {
            var fireImmediately = false;
            lock (_lock)
            {
                _timers.Remove(timer);
                if (!timer.IsDisposed && dueTicks != long.MaxValue)
                {
                    if (dueTicks <= _timestampTicks)
                    {
                        fireImmediately = true;
                    }
                    else
                    {
                        timer.DueTicks = dueTicks;
                        _timers.Add(timer);
                    }
                }
            }

            if (fireImmediately)
            {
                timer.Fire();
            }
        }

        private void Unregister(ManualTimer timer)
        {
            lock (_lock)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
        {
            private int _disposed;

            public long DueTicks { get; set; } = long.MaxValue;

            public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (IsDisposed)
                {
                    return false;
                }

                if (dueTime == Timeout.InfiniteTimeSpan)
                {
                    owner.Unregister(this);
                    return true;
                }

                var targetTicks = owner.GetTimestamp() + Math.Max(0, dueTime.Ticks);
                owner.RegisterOrUpdate(this, targetTicks);
                return true;
            }

            public void Fire()
            {
                if (!IsDisposed)
                {
                    _ = Task.Run(() => callback(state));
                }
            }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    owner.Unregister(this);
                }
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
