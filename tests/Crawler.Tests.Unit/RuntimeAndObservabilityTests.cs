using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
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
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Serilog.Core;
using Serilog.Events;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class RuntimeAndObservabilityTests
{
    private static readonly HashSet<string> ForbiddenHighCardinalityMetricTags = new(StringComparer.OrdinalIgnoreCase)
    {
        "tenant_id",
        "run_id",
        "task_id",
        "url",
        "sku",
        "spider_id",
        "request_id",
        "worker_id",
    };

    [Fact]
    public void SensitiveDataRedactor_RedactsSecretHeadersQueryParamsUserInfoAndBoundsErrorLength()
    {
        // Sensitive headers
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("Authorization", "Bearer top-secret-jwt"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("Proxy-Authorization", "Basic dXNlcjpwYXNz"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("Cookie", "sid=secret-cookie-123"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("Set-Cookie", "sid=secret-cookie-123; HttpOnly"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("X-Api-Key", "api-key-999"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("X-Sig-A", "deadbeef"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("X-Signature-V2", "cafebabe"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("X-Token-Session", "tok-123"));
        Assert.Equal(SensitiveDataRedactor.RedactedValue, SensitiveDataRedactor.RedactHeaderValue("X-Secret-Hash", "sec-456"));

        // Non-sensitive headers preserved
        Assert.Equal("application/json", SensitiveDataRedactor.RedactHeaderValue("Accept", "application/json"));
        Assert.Equal("custom-value", SensitiveDataRedactor.RedactHeaderValue("X-Custom-B", "custom-value"));

        // URI userinfo, sensitive query params, fragment stripped/redacted while preserving safe query params
        var rawUri = new Uri("https://alice:hunter2@api.example.com:8443/v1/items?page=2&token=tok123&sig=abc&signature=def&key=k1&secret=s1&password=p1&auth=a1&access_token=at1&sku=SKU-42#access_token=fragsecret");
        var redactedUri = SensitiveDataRedactor.RedactUri(rawUri);

        Assert.DoesNotContain("alice", redactedUri, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("hunter2", redactedUri, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("tok123", redactedUri, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("fragsecret", redactedUri, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("https://api.example.com:8443/v1/items?", redactedUri, StringComparison.Ordinal);
        Assert.Contains("page=2", redactedUri, StringComparison.Ordinal);
        Assert.Contains("sku=SKU-42", redactedUri, StringComparison.Ordinal);
        Assert.Contains("token=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("sig=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("signature=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("key=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("secret=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("password=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("auth=[REDACTED]", redactedUri, StringComparison.Ordinal);
        Assert.Contains("access_token=[REDACTED]", redactedUri, StringComparison.Ordinal);

        // Opaque non-HTTP scheme redacted safely
        Assert.Equal("data:[REDACTED]", SensitiveDataRedactor.RedactUri(new Uri("data:text/plain;base64,c2VjcmV0")));

        // Error summary length bound (<= 256) and inline secret scrubbing
        var longSecretMessage = "Failed calling https://u:p@host.local/x?token=mysecret Authorization: Bearer mybearer12345\r\n" + new string('Z', 400);
        var sanitized = SensitiveDataRedactor.SanitizeErrorSummary(longSecretMessage);
        Assert.True(sanitized.Length <= SensitiveDataRedactor.DefaultMaxErrorSummaryLength);
        Assert.DoesNotContain("mysecret", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("mybearer12345", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain('\r', sanitized);
        Assert.DoesNotContain('\n', sanitized);
        Assert.EndsWith("...", sanitized, StringComparison.Ordinal);
    }

    [Fact]
    public void ExecutionObserverDispatcher_EmitsThreeFixedBoundaries_IsolatesObserverFaults_AndEnforcesLowCardinalityMeterTags()
    {
        var recordedStarts = new List<ExecutionStartSnapshot>();
        var recordedCompletes = new List<ExecutionCompleteSnapshot>();
        var throwingObserver = new FaultInjectingObserver(recordedStarts, recordedCompletes, throwOnEveryCallback: true);

        var observedMetricTagKeys = new ConcurrentBag<string>();
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (string.Equals(instrument.Meter.Name, RuntimeMetrics.MeterName, StringComparison.Ordinal))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            foreach (var tag in tags)
            {
                observedMetricTagKeys.Add(tag.Key);
            }
        });
        meterListener.SetMeasurementEventCallback<double>((_, _, tags, _) =>
        {
            foreach (var tag in tags)
            {
                observedMetricTagKeys.Add(tag.Key);
            }
        });
        meterListener.Start();

        var options = new RuntimeObservabilityOptions
        {
            EnableObservability = true,
            EnableDetailedLogging = true,
            EnableTracing = true,
            EnableMetrics = true,
            WorkerId = "worker-unit-1",
            WorkerIncarnation = 7,
            Role = "worker",
            PoolName = "http-pool",
            MaxObserverErrorWarningsPerMinute = 2,
        };

        var capturingLogger = new CapturingLogger<ExecutionObserverDispatcher>();
        using var dispatcher = new ExecutionObserverDispatcher(options, logger: capturingLogger, customObserver: throwingObserver);

        var tenantId = new TenantId("tenant-obs-1");
        var solutionId = new SolutionId("sol-obs-1");
        var spiderId = new SpiderId("spider.obs");
        var runId = new RunId("run-obs-1");
        var taskId = new GlobalTaskId(1001);
        var attempt = AttemptEpoch.Initial;
        var revision = PolicyRevision.Zero.Next();

        // 1. Run boundary (observer throws on start & complete -> MUST NOT propagate!)
        var runScope = dispatcher.StartRun(runId, tenantId, solutionId, spiderId, "ver-hash-1", revision);
        // 2. TaskAttempt boundary
        var taskSpec = new TaskSpec(TaskKind.Operation, spiderId, "ver-hash-1", operationId: "op.test");
        var dispatchCtx = new TaskDispatchContext(runId, taskId, attempt, tenantId, solutionId, spiderId, "ver-hash-1", taskSpec, revision);
        var attemptScope = dispatcher.StartTaskAttempt(dispatchCtx, stage: "operation", sourceClass: "http");
        // 3. Request boundary
        var reqCtx = new RequestExecutionContext(runId, taskId, attempt, tenantId, solutionId, spiderId, "ver-hash-1", revision);
        var reqScope = dispatcher.StartRequest(reqCtx, requestId: "req-1", stage: "request", sourceClass: "http");

        dispatcher.Complete(in reqScope, "succeeded", WaitReason.SourceLimit, ErrorCategory.None, waitDurationMs: 12.5, bytesTransferred: 4096, statusCode: 200);
        dispatcher.Complete(in attemptScope, "succeeded", WaitReason.None, ErrorCategory.None);
        dispatcher.Complete(in runScope, "succeeded", WaitReason.None, ErrorCategory.None);

        // All 3 fixed boundaries observed
        Assert.Equal(3, recordedStarts.Count);
        Assert.Equal(3, recordedCompletes.Count);
        Assert.Equal([ExecutionBoundaryKind.Run, ExecutionBoundaryKind.TaskAttempt, ExecutionBoundaryKind.Request], recordedStarts.Select(static s => s.Boundary).ToArray());
        Assert.Equal([ExecutionBoundaryKind.Request, ExecutionBoundaryKind.TaskAttempt, ExecutionBoundaryKind.Run], recordedCompletes.Select(static c => c.Boundary).ToArray());

        // Every callback threw and was strictly isolated and counted (6 faults total),
        // while observer-fault warning logs were strictly rate-limited to MaxObserverErrorWarningsPerMinute (2) (WP04B-17)!
        Assert.Equal(6, dispatcher.ObserverExceptionCount);
        Assert.Equal(6, dispatcher.Metrics.TotalObserverExceptions);
        var observerWarningLogs = capturingLogger.Entries.Count(static e => e.EventId.Id == 1099 && e.Level == LogLevel.Warning);
        Assert.Equal(2, observerWarningLogs);
        Assert.Equal(1, dispatcher.Metrics.TotalRunsCompleted);
        Assert.Equal(1, dispatcher.Metrics.TotalAttemptsCompleted);
        Assert.Equal(1, dispatcher.Metrics.TotalRequestsCompleted);
        Assert.Equal(4096, dispatcher.Metrics.TotalBytesTransferred);

        // Verify correlation fields on Request completion snapshot
        var reqComplete = recordedCompletes[0];
        Assert.Equal(tenantId, reqComplete.TenantId);
        Assert.Equal(runId, reqComplete.RunId);
        Assert.Equal(taskId, reqComplete.TaskId);
        Assert.Equal("req-1", reqComplete.RequestId);
        Assert.Equal(WaitReason.SourceLimit, reqComplete.WaitReason);
        Assert.Equal(200, reqComplete.StatusCode);

        // Strictly verify low-cardinality Meter tags: ZERO high-cardinality tags permitted!
        Assert.NotEmpty(observedMetricTagKeys);
        foreach (var key in observedMetricTagKeys)
        {
            Assert.DoesNotContain(key, ForbiddenHighCardinalityMetricTags);
        }
    }

    [Fact]
    public void CrawlerLoggingOptions_RejectsInvalidBoundsAndNonSerilogProviders()
    {
        Assert.Throws<ArgumentException>(() => new CrawlerLoggingOptions { Provider = "NLog" }.Validate());
        Assert.Throws<ArgumentException>(() => new CrawlerLoggingOptions { Provider = "ZLogger" }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CrawlerLoggingOptions { QueueCapacity = 0 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CrawlerLoggingOptions { MaxEventBytes = 0 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CrawlerLoggingOptions { MaxBufferedBytes = 0 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CrawlerLoggingOptions { FlushTimeoutMs = 0 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CrawlerLoggingOptions
        {
            MaxEventBytes = 4096,
            MaxBufferedBytes = 2048,
        }.Validate());
    }

    [Fact]
    public async Task BoundedSerilogSink_EnforcesMaxEventBytes_DropsNonBlockingUnderStalledSink_RedactsSecrets_AndRespectsFlushTimeout()
    {
        var gate = new ManualResetEventSlim(false);
        var captured = new ConcurrentQueue<LogEvent>();
        var stalledSink = new GatedCapturingSink(gate, captured);

        var options = new CrawlerLoggingOptions
        {
            Provider = "Serilog",
            QueueCapacity = 8,
            MaxEventBytes = 256,
            MaxBufferedBytes = 1024,
            FlushTimeoutMs = 150,
            EnableConsole = false,
            MinimumLevel = LogEventLevel.Information,
            DropWarningIntervalMs = 50,
        };

        var services = new ServiceCollection();
        services.AddCrawlerLoggingAndTelemetry(options, additionalInnerSink: stalledSink);
        var provider = services.BuildServiceProvider();

        var logger = provider.GetRequiredService<ILoggerFactory>().CreateLogger("Unit.LoggingTest");
        var bridge = provider.GetRequiredService<BoundedLogEventBridge>();

        // 1. Burst 200 oversized + secret-bearing log events while inner sink is completely blocked.
        // Caller MUST NOT block!
        var sw = Stopwatch.StartNew();
        var hugePayload = new string('X', 2000);
        for (var i = 0; i < 200; i++)
        {
            logger.LogInformation(
                "Call {Index} https://user:pw@host.test/api?token=secret-tok-{Index} Authorization=Bearer supersecret {Cookie} {Payload}",
                i,
                i,
                "sid=raw-cookie-val",
                hugePayload);
        }

        sw.Stop();
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2), $"Non-blocking bounded sink blocked caller for {sw.Elapsed.TotalMilliseconds:F0} ms.");
        Assert.True(bridge.DroppedEventCount > 0, "Expected non-blocking drops when inner sink is stalled.");
        Assert.True(bridge.DroppedBytesCount > 0);
        Assert.True(bridge.PeakBufferedBytes <= options.MaxBufferedBytes, $"PeakBufferedBytes {bridge.PeakBufferedBytes} exceeded cap {options.MaxBufferedBytes}.");
        Assert.True(bridge.PeakQueuedCount <= options.QueueCapacity, $"PeakQueuedCount {bridge.PeakQueuedCount} exceeded cap {options.QueueCapacity}.");

        // 2. Release sink briefly to drain accepted events and inspect redaction & truncation!
        gate.Set();
        await provider.DisposeAsync();

        Assert.NotEmpty(captured);
        foreach (var ev in captured)
        {
            var rendered = ev.RenderMessage(System.Globalization.CultureInfo.InvariantCulture);
            Assert.DoesNotContain("supersecret", rendered, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("raw-cookie-val", rendered, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("secret-tok-", rendered, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("user:pw@", rendered, StringComparison.OrdinalIgnoreCase);
            Assert.True(Encoding.UTF8.GetByteCount(rendered) <= options.MaxEventBytes + 128);
        }

        // 3. Separate test: permanently stalled sink MUST NOT hang DisposeAsync beyond FlushTimeoutMs!
        var permanentGate = new ManualResetEventSlim(false);
        var permanentSink = new GatedCapturingSink(permanentGate, new ConcurrentQueue<LogEvent>());
        var timeoutOptions = new CrawlerLoggingOptions
        {
            Provider = "Serilog",
            QueueCapacity = 16,
            MaxEventBytes = 512,
            MaxBufferedBytes = 4096,
            FlushTimeoutMs = 120,
            EnableConsole = false,
            MinimumLevel = LogEventLevel.Information,
        };

        var timeoutBridge = new BoundedLogEventBridge(timeoutOptions, [permanentSink], disposeInnerSinks: false);
        var timeoutSink = new BoundedSerilogSink(timeoutBridge, ownsBridge: true);

        // Enqueue 2 events: first enters Emit() and blocks on permanentGate; second sits queued.
        var template = new Serilog.Parsing.MessageTemplateParser().Parse("stalled {Id}");
        timeoutSink.Emit(new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, [new LogEventProperty("Id", new ScalarValue(1))]));
        timeoutSink.Emit(new LogEvent(DateTimeOffset.UtcNow, LogEventLevel.Information, null, template, [new LogEventProperty("Id", new ScalarValue(2))]));

        // Wait until consumer picks up item 1 and hits the permanent gate.
        await Task.Delay(50);

        var disposeSw = Stopwatch.StartNew();
        await timeoutSink.DisposeAsync();
        disposeSw.Stop();

        Assert.True(timeoutBridge.FlushTimedOut, "Expected FlushTimedOut == true when inner sink never unblocks.");
        Assert.True(disposeSw.Elapsed < TimeSpan.FromSeconds(2), $"DisposeAsync hung for {disposeSw.Elapsed.TotalMilliseconds:F0} ms despite FlushTimeoutMs=120.");

        // Unblock background thread so thread pool stays clean after test completes.
        permanentGate.Set();
    }

    [Fact]
    public async Task BoundedSerilogSink_DoesNotRetainPluginDtoOrExceptionReferencesInAsyncQueue_D11UnloadSafety()
    {
        var gate = new ManualResetEventSlim(false);
        var captured = new ConcurrentQueue<LogEvent>();
        var pausedSink = new GatedCapturingSink(gate, captured);

        var options = new CrawlerLoggingOptions
        {
            Provider = "Serilog",
            QueueCapacity = 64,
            MaxEventBytes = 2048,
            MaxBufferedBytes = 64 * 1024,
            FlushTimeoutMs = 1000,
            EnableConsole = false,
            MinimumLevel = LogEventLevel.Information,
        };

        var services = new ServiceCollection();
        services.AddCrawlerLoggingAndTelemetry(options, additionalInnerSink: pausedSink);
        await using var provider = services.BuildServiceProvider();
        var logger = provider.GetRequiredService<ILoggerFactory>().CreateLogger("Unit.UnloadSafety");
        var bridge = provider.GetRequiredService<BoundedLogEventBridge>();

        // Block the background consumer on a sentinel event first so the plugin event stays queued in Channel!
        logger.LogInformation("Sentinel blocking event");
        var waitUntilBlocked = Stopwatch.StartNew();
        while (!pausedSink.HasBlockedOnGate && waitUntilBlocked.Elapsed < TimeSpan.FromSeconds(2))
        {
            await Task.Delay(5);
        }

        Assert.True(pausedSink.HasBlockedOnGate);

        // Allocate plugin DTO + plugin Exception inside a NoInlining scope and log them while consumer is paused.
        var (dtoWeakRef, exWeakRef) = EmitPluginObjectsWithoutRetaining(logger);

        // Confirm the sanitized log record is currently sitting inside the async queue!
        Assert.True(bridge.CurrentQueuedCount >= 1);

        // Force full GC while the record is STILL QUEUED in the async bridge!
        for (var i = 0; i < 4; i++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
        }

        Assert.False(dtoWeakRef.IsAlive, "Async log queue must NEVER retain strong references to logged plugin DTOs (D11).");
        Assert.False(exWeakRef.IsAlive, "Async log queue must NEVER retain strong references to logged plugin Exception instances (D11).");

        // Now release the sink and verify the flattened sanitized text was delivered cleanly.
        gate.Set();
        await provider.DisposeAsync();

        var deliveredMessages = captured.Select(static e => e.RenderMessage(System.Globalization.CultureInfo.InvariantCulture)).ToList();
        Assert.Contains(deliveredMessages, static m => m.Contains("PluginDto-42", StringComparison.Ordinal));
        Assert.Contains(captured, static e => e.Properties.ContainsKey("exception_summary"));
        Assert.All(captured, static e => Assert.Null(e.Exception));
    }

    [Fact]
    public async Task FixedRequestExecutor_EnforcesNestedHttpReentrancyGuard_NonIdempotentNoRetry_SignedHeaderImmutability_AndRateTokenNoRefund()
    {
        var transport = new ScriptedMockTransport();
        var governor = new LocalBaselineResourceGovernor(
        [
            new ResourcePolicy(ResourceScopeKind.Source, "src-unit", ResourceKind.RequestConcurrency, limit: 2),
            new ResourcePolicy(ResourceScopeKind.Source, "src-unit", ResourceKind.RequestRate, limit: 100, burstCapacity: 10, windowSeconds: 1),
        ]);
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });

        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);
        var reqCtx = new RequestExecutionContext(
            new RunId("run-unit-exec"),
            new GlobalTaskId(500),
            AttemptEpoch.Initial,
            new TenantId("tenant-unit"),
            new SolutionId("sol-unit"),
            new SpiderId("spider.unit"),
            "v1",
            SessionId: new SessionId("sess-unit"));

        // 1. Nested HTTP reentrancy guard: holding active CrawlResponse MUST reject inner ExecuteAsync!
        transport.EnqueueResponse(200, "outer-ok");
        transport.EnqueueResponse(200, "inner-should-not-run");
        var callsBeforeNested = transport.CallCount;

        await using (var outerResp = await executor.ExecuteAsync(
                         Request.Get("src-unit", "https://unit.example/outer"),
                         reqCtx))
        {
            Assert.Equal(1, governor.CurrentActiveConcurrencyPermits);

            var nestedEx = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await executor.ExecuteAsync(Request.Get("src-unit", "https://unit.example/inner"), reqCtx));
            Assert.Contains("Nested HTTP", nestedEx.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(callsBeforeNested + 1, transport.CallCount);
        }

        // After disposing outerResp, concurrency permit is released and next call succeeds!
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
        await using (var afterDisposeResp = await executor.ExecuteAsync(
                         Request.Get("src-unit", "https://unit.example/after"),
                         reqCtx))
        {
            Assert.Equal(200, afterDisposeResp.StatusCode);
        }

        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);

        // 2. Non-idempotent POST receiving 503 MUST NOT auto-retry!
        transport.Reset();
        transport.EnqueueResponse(503, "service-unavailable");
        transport.EnqueueResponse(200, "should-not-reach");

        var postSpec = Request.PostJson(
            "src-unit",
            "https://unit.example/submit",
            new { amount = 10 },
            idempotency: IdempotencyClass.NonIdempotent,
            retryPolicy: new RetryPolicy(maxAttempts: 3, baseDelay: TimeSpan.FromMilliseconds(10), maxDelay: TimeSpan.FromMilliseconds(50)));

        var rateBeforePost = governor.TotalRateTokensConsumed;
        await using (var postResp = await executor.ExecuteAsync(postSpec, reqCtx))
        {
            Assert.Equal(503, postResp.StatusCode);
        }

        Assert.Equal(1, transport.CallCount);
        Assert.Equal(rateBeforePost + 1, governor.TotalRateTokensConsumed);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);

        // 3. Rate token NOT refunded on transport exception while concurrency permit IS released!
        transport.Reset();
        transport.EnqueueException(new IOException("connection reset"));
        var rateBeforeFail = governor.TotalRateTokensConsumed;
        var releasedBeforeFail = governor.TotalConcurrencyPermitsReleased;

        var nonIdempotentFailSpec = Request.PostJson(
            "src-unit",
            "https://unit.example/fail",
            new { x = 1 },
            idempotency: IdempotencyClass.NonIdempotent,
            retryPolicy: new RetryPolicy(maxAttempts: 3, baseDelay: TimeSpan.FromMilliseconds(10), maxDelay: TimeSpan.FromMilliseconds(50)));

        await Assert.ThrowsAsync<IOException>(async () => await executor.ExecuteAsync(nonIdempotentFailSpec, reqCtx));
        Assert.Equal(rateBeforeFail + 1, governor.TotalRateTokensConsumed);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
        Assert.Equal(releasedBeforeFail + 1, governor.TotalConcurrencyPermitsReleased);

        // 4. Signed header immutability & session Cookie protection + post-admission origin escape rejection!
        await sessionStore.SaveAsync(new SessionSnapshot(
            new SessionId("sess-unit"),
            reqCtx.TenantId,
            "src-unit",
            new Dictionary<string, string> { ["sid"] = "store-session-cookie" },
            new Dictionary<string, string>(),
            ExpiresAtUtc: null,
            Version: 1));

        transport.Reset();
        transport.EnqueueResponse(200, "signed-cookie-ok");

        var targetSigned = RequestTarget.ForSource("src-unit", "https://unit.example/signed", reqCtx.SessionId, method: "GET");
        await using (var signedResp = await executor.ExecuteAsync(
                         targetSigned,
                         () =>
                         {
                             var b = new RequestBuilder(targetSigned);
                             b.SetHeader("Cookie", "sid=explicit-signed-cookie");
                             b.SetHeader("X-Sig-A", "sig-value");
                             b.MarkSignedHeaders("Cookie", "X-Sig-A");
                             // Attempting to mutate signed header on RequestBuilder MUST throw!
                             Assert.Throws<InvalidOperationException>(() => b.SetHeader("X-Sig-A", "tampered"));
                             Assert.Throws<InvalidOperationException>(() => b.AddHeader("Cookie", "tampered"));
                             return b.BuildPreparedRequest();
                         },
                         reqCtx))
        {
            Assert.Equal(200, signedResp.StatusCode);
        }

        // Verify FixedRequestExecutor preserved signed Cookie untouched instead of overwriting with store cookie.
        var lastSentHeaders = transport.LastRequestHeaders!;
        var cookieHeaders = lastSentHeaders.Where(static h => string.Equals(h.Key, "Cookie", StringComparison.OrdinalIgnoreCase)).ToList();
        Assert.Single(cookieHeaders);
        Assert.Equal("sid=explicit-signed-cookie", cookieHeaders[0].Value);

        // Post-admission origin escape MUST be rejected before transport dispatch!
        transport.Reset();
        var escapeTarget = RequestTarget.ForSource("src-unit", "https://unit.example/allowed", method: "GET");
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await executor.ExecuteAsync(
                escapeTarget,
                () => new PreparedRequest("GET", new Uri("https://evil.attacker.example/steal"), "src-unit"),
                reqCtx));
        Assert.Equal(0, transport.CallCount);
        Assert.Equal(0, governor.CurrentActiveConcurrencyPermits);
    }

    [Fact]
    public async Task PipelineProcessor_EnforcesBoundedByteBackpressure_AndCommitsEmptyEffectsCleanly()
    {
        var sinkGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sinkEnteredFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deliveredCount = 0;

        var slowSink = new DelegatingResultSink(async (_, batch, ct) =>
        {
            sinkEnteredFirst.TrySetResult();
            await sinkGate.Task.WaitAsync(ct);
            Interlocked.Add(ref deliveredCount, batch.Count);
        });

        await using var pipeline = new PipelineProcessor(
            new PipelineOptions
            {
                QueueCapacity = 16,
                MaxBufferedBytes = 1024,
                WorkerConcurrency = 1,
            },
            resultSink: slowSink);

        var runId = new RunId("run-pipe");

        // 1. Empty effects commit explicit terminal batch without touching IResultSink!
        await pipeline.EnqueueAsync(runId, new GlobalTaskId(1), AttemptEpoch.Initial, CrawlEffects.Empty, waitForDelivery: true);
        Assert.Equal(1, pipeline.TotalEmptyBatchesCommitted);
        Assert.Equal(1, pipeline.TotalProcessedBatches);
        Assert.Equal(0, deliveredCount);

        // 2. Enqueue first 800-byte payload (occupies worker and holds 800/1024 bytes).
        var payload800 = new byte[800];
        var effects1 = new CrawlEffects(results: [new ResultEmission("r1", "TestDto", 1, payload800)]);
        var effects2 = new CrawlEffects(results: [new ResultEmission("r2", "TestDto", 1, payload800)]);

        await pipeline.EnqueueAsync(runId, new GlobalTaskId(2), AttemptEpoch.Initial, effects1, waitForDelivery: false);
        await sinkEnteredFirst.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // 3. Second 800-byte payload exceeds MaxBufferedBytes (800 + 800 > 1024) -> MUST apply async backpressure!
        var enqueue2Task = pipeline.EnqueueAsync(runId, new GlobalTaskId(3), AttemptEpoch.Initial, effects2, waitForDelivery: false).AsTask();
        await Task.Delay(50);
        Assert.False(enqueue2Task.IsCompleted, "PipelineProcessor must apply backpressure when MaxBufferedBytes is saturated.");
        Assert.True(pipeline.TotalBackpressureWaits >= 1);

        // Release slow sink and verify complete drain to zero queued/buffered.
        sinkGate.SetResult();
        await enqueue2Task.WaitAsync(TimeSpan.FromSeconds(2));
        await pipeline.CompleteAndDrainAsync();

        Assert.Equal(2, deliveredCount);
        Assert.Equal(0, pipeline.CurrentQueuedItems);
        Assert.Equal(0, pipeline.CurrentBufferedBytes);
        Assert.Equal(3, pipeline.TotalProcessedBatches);
    }

    [Fact]
    public async Task TaskExecutionEngine_OfflineCompute_InjectsRejectingNetworkExecutorAndNeverTouchesNetwork()
    {
        var mockExecutor = new CountingStubRequestExecutor();
        var dispatcher = new NetworkAttemptingOfflineDispatcher();
        await using var pipeline = new PipelineProcessor();
        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions { EnableDetailedLogging = false });

        var engine = new TaskExecutionEngine(dispatcher, mockExecutor, pipeline, observer);
        var offlineSpec = new TaskSpec(
            TaskKind.OfflineCompute,
            new SpiderId("spider.offline"),
            "v1",
            operationId: "offline.bad");

        var ctx = new TaskDispatchContext(
            new RunId("run-offline"),
            new GlobalTaskId(77),
            AttemptEpoch.Initial,
            new TenantId("tenant-off"),
            new SolutionId("sol-off"),
            new SpiderId("spider.offline"),
            "v1",
            offlineSpec);

        var outcome = await engine.ExecuteTaskAttemptAsync(ctx);

        Assert.Equal(TaskOutcomeKind.PermanentFailure, outcome.OutcomeKind);
        Assert.Contains("OfflineCompute", outcome.ErrorMessage, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(0, mockExecutor.CallCount);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference DtoRef, WeakReference ExceptionRef) EmitPluginObjectsWithoutRetaining(ILogger logger)
    {
        var dto = new PluginSecretDto("PluginDto-42", "do-not-retain-secret");
        var ex = new PluginCustomException("Plugin failure with Bearer topsecret123");
        logger.LogError(ex, "Plugin processing {Dto}", dto);
        return (new WeakReference(dto), new WeakReference(ex));
    }

    private sealed class PluginSecretDto(string label, string secret)
    {
        public string Label { get; } = label;

        public string Secret { get; } = secret;

        public override string ToString() => $"{Label}:{Secret}";
    }

    private sealed class PluginCustomException(string message) : Exception(message);

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, Microsoft.Extensions.Logging.EventId EventId, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue((logLevel, eventId, formatter(state, exception)));
    }

    private sealed class FaultInjectingObserver(
        List<ExecutionStartSnapshot> starts,
        List<ExecutionCompleteSnapshot> completes,
        bool throwOnEveryCallback) : IExecutionObserver
    {
        public void OnStarted(in ExecutionStartSnapshot snapshot)
        {
            starts.Add(snapshot);
            if (throwOnEveryCallback)
            {
                throw new InvalidOperationException("Simulated observer OnStarted failure with token=leak999");
            }
        }

        public void OnCompleted(in ExecutionCompleteSnapshot snapshot)
        {
            completes.Add(snapshot);
            if (throwOnEveryCallback)
            {
                throw new InvalidOperationException("Simulated observer OnCompleted failure");
            }
        }
    }

    private sealed class GatedCapturingSink(ManualResetEventSlim gate, ConcurrentQueue<LogEvent> captured) : ILogEventSink
    {
        private int _blocked;

        public bool HasBlockedOnGate => Volatile.Read(ref _blocked) != 0;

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

    private sealed class ScriptedMockTransport : ITransport
    {
        private readonly Queue<Func<PreparedRequest, CrawlResponse>> _script = new();
        private int _callCount;

        public string TransportId => "http";

        public TransportCapabilities Capabilities => TransportCapabilities.Http11 | TransportCapabilities.Streaming;

        public int CallCount => Volatile.Read(ref _callCount);

        public IReadOnlyList<KeyValuePair<string, string>>? LastRequestHeaders { get; private set; }

        public void Reset()
        {
            _script.Clear();
            Interlocked.Exchange(ref _callCount, 0);
            LastRequestHeaders = null;
        }

        public void EnqueueResponse(int statusCode, string body) =>
            _script.Enqueue(req =>
            {
                var bytes = Encoding.UTF8.GetBytes(body);
                return new CrawlResponse(
                    new TransportMetadata(statusCode, req.Uri),
                    new StreamingResponseBody(new MemoryStream(bytes)));
            });

        public void EnqueueException(Exception ex) =>
            _script.Enqueue(_ => throw ex);

        public ValueTask<CrawlResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _callCount);
            LastRequestHeaders = request.Headers;
            if (_script.Count == 0)
            {
                throw new InvalidOperationException("ScriptedMockTransport has no scripted response left.");
            }

            return ValueTask.FromResult(_script.Dequeue()(request));
        }
    }

    private sealed class DelegatingResultSink(Func<RunId, IReadOnlyList<ResultEmission>, CancellationToken, ValueTask> handler) : IResultSink
    {
        public string SinkId => "delegating-sink";

        public ValueTask WriteBatchAsync(RunId runId, IReadOnlyList<ResultEmission> results, CancellationToken ct = default) =>
            handler(runId, results, ct);
    }

    private sealed class CountingStubRequestExecutor : IRequestExecutor
    {
        public int CallCount { get; private set; }

        public ValueTask<CrawlResponse> ExecuteAsync(RequestSpec spec, RequestExecutionContext context, CancellationToken ct = default)
        {
            CallCount++;
            throw new InvalidOperationException("Real executor should never be called for OfflineCompute.");
        }

        public ValueTask<CrawlResponse> ExecuteAsync(
            RequestTarget target,
            Func<PreparedRequest> buildPreparedRequest,
            RequestExecutionContext context,
            RetryPolicy? retryPolicy = null,
            IdempotencyClass? idempotencyOverride = null,
            CancellationToken ct = default)
        {
            CallCount++;
            throw new InvalidOperationException("Real executor should never be called for OfflineCompute.");
        }
    }

    private sealed class NetworkAttemptingOfflineDispatcher : ISpiderTaskDispatcher
    {
        public async ValueTask<TaskExecutionOutcome> DispatchOperationAsync(
            TaskDispatchContext context,
            IRequestExecutor requestExecutor,
            CancellationToken ct = default)
        {
            var reqCtx = new RequestExecutionContext(
                context.RunId,
                context.TaskId,
                context.Attempt,
                context.TenantId,
                context.SolutionId,
                context.SpiderId,
                context.SpiderVersionHash);
            await using var _ = await requestExecutor.ExecuteAsync(
                Request.Get("src", "https://should.never.connect/"),
                reqCtx,
                ct);
            return TaskExecutionOutcome.Succeeded();
        }

        public ValueTask<TaskExecutionOutcome> DispatchHandlerAsync(
            TaskDispatchContext context,
            CrawlResponse response,
            IRequestExecutor requestExecutor,
            CancellationToken ct = default) =>
            ValueTask.FromResult(TaskExecutionOutcome.Succeeded());
    }
}
