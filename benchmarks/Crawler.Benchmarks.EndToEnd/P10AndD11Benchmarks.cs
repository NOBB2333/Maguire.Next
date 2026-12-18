using System.Diagnostics;
using System.Net;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Observability;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Logging;
using Crawler.Parsing;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Transport.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Serilog.Events;

namespace Crawler.Benchmarks.EndToEnd;

/// <summary>
/// Scenario 1 (<c>P10_W18_D11_HttpAndObservability</c>):
/// Compares identical small JSON workload against separate-process <c>WorkloadServer</c> at fixed concurrency (16) across:
/// (a) Bare pooled <see cref="SocketsHttpHandler"/>/<see cref="HttpClient"/> baseline,
/// (b) Framework <see cref="FixedRequestExecutor"/> (observer OFF, logging OFF),
/// (c) Framework <see cref="FixedRequestExecutor"/> (lightweight <see cref="IExecutionObserver"/> ON, detailed logging OFF — D11),
/// (d) Framework <see cref="FixedRequestExecutor"/> (observer ON + bounded Serilog async file sink ON — D11).
/// Uses full multi-pass TieredPGO warmup on both client and separate-process server followed by round-robin interleaved trials
/// to eliminate JIT promotion and thermal order bias.
/// </summary>
internal static class P10AndD11Benchmarks
{
    private const int Concurrency = 16;
    private const int WarmupPasses = 2;
    private const int WarmupRequests = 6000;
    private const int RequestsPerTrial = 24_000;
    private const string WorkloadPath = "/api/catalog?cursor=0&pageSize=25&totalItems=100";

    public static async Task<P10AndD11ScenarioResult> RunAsync(
        WorkloadServerProcessHost serverHost,
        int trialCount,
        CancellationToken ct = default)
    {
        var targetUri = new Uri(serverHost.BaseAddress, WorkloadPath);
        var jsonParser = new Utf8JsonContentParser();

        var tenantId = new TenantId("bench-tenant");
        var solutionId = new SolutionId("bench-solution");
        var spiderId = new SpiderId("bench.catalog");
        var runId = new RunId("bench-p10-run");
        var requestSpec = new RequestSpec(
            method: "GET",
            uri: targetUri,
            sourceId: "bench-source",
            responseMode: ResponseMode.Buffer,
            retryPolicy: RetryPolicy.None);

        var workerContexts = new RequestExecutionContext[Concurrency];
        for (var w = 0; w < Concurrency; w++)
        {
            workerContexts[w] = new RequestExecutionContext(
                RunId: runId,
                TaskId: new GlobalTaskId(w + 1L),
                Attempt: AttemptEpoch.Initial,
                TenantId: tenantId,
                SolutionId: solutionId,
                SpiderId: spiderId,
                SpiderVersion: "1.0.0-bench");
        }

        // Mode (a): Bare pooled SocketsHttpHandler / HttpClient
        using var bareHandler = new SocketsHttpHandler
        {
            MaxConnectionsPerServer = 64,
            AutomaticDecompression = DecompressionMethods.None,
            AllowAutoRedirect = false,
            PooledConnectionLifetime = TimeSpan.FromMinutes(10),
        };
        using var bareClient = new HttpClient(bareHandler);
        bareClient.DefaultRequestHeaders.TryAddWithoutValidation("Accept-Encoding", "gzip, deflate, br");

        async ValueTask<double> ExecuteBareAsync(int workerIdx, int seq, CancellationToken token)
        {
            _ = workerIdx;
            _ = seq;
            var t0 = Stopwatch.GetTimestamp();
            using var resp = await bareClient.GetAsync(targetUri, HttpCompletionOption.ResponseHeadersRead, token).ConfigureAwait(false);
            if ((int)resp.StatusCode != 200)
            {
                throw new InvalidOperationException($"Bare HttpClient received HTTP {(int)resp.StatusCode}.");
            }

            await using var stream = await resp.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
            var page = await jsonParser.ReadAsync(stream, E2eJsonContext.Default.E2eCatalogPage, token).ConfigureAwait(false);
            VerifyGoldenCatalogPage(page);
            return Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
        }

        // Mode (b): Framework FixedRequestExecutor (observer OFF, logging OFF)
        using var transportOff = CreateTransport(serverHost.Port);
        using var dispatcherOff = CreateDispatcher(enableObservability: false, customObserver: null);
        var executorOff = CreateExecutor(transportOff, dispatcherOff);

        async ValueTask<double> ExecuteObsOffAsync(int workerIdx, int seq, CancellationToken token)
        {
            _ = seq;
            var t0 = Stopwatch.GetTimestamp();
            await using var resp = await executorOff.ExecuteAsync(requestSpec, workerContexts[workerIdx], token).ConfigureAwait(false);
            if (resp.StatusCode != 200)
            {
                throw new InvalidOperationException($"Framework observer_off received HTTP {resp.StatusCode}.");
            }

            var buffered = (BufferedResponseBody)resp.Body;
            var page = jsonParser.Read(buffered.Payload, E2eJsonContext.Default.E2eCatalogPage);
            VerifyGoldenCatalogPage(page);
            return Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
        }

        // Mode (c): Framework FixedRequestExecutor (lightweight IExecutionObserver ON, detailed logging OFF)
        using var transportOn = CreateTransport(serverHost.Port);
        var countingObserver = new CountingExecutionObserver();
        using var dispatcherOn = CreateDispatcher(enableObservability: true, customObserver: countingObserver);
        var executorOn = CreateExecutor(transportOn, dispatcherOn);

        async ValueTask<double> ExecuteObsOnAsync(int workerIdx, int seq, CancellationToken token)
        {
            _ = seq;
            var t0 = Stopwatch.GetTimestamp();
            await using var resp = await executorOn.ExecuteAsync(requestSpec, workerContexts[workerIdx], token).ConfigureAwait(false);
            if (resp.StatusCode != 200)
            {
                throw new InvalidOperationException($"Framework observer_on received HTTP {resp.StatusCode}.");
            }

            var buffered = (BufferedResponseBody)resp.Body;
            var page = jsonParser.Read(buffered.Payload, E2eJsonContext.Default.E2eCatalogPage);
            VerifyGoldenCatalogPage(page);
            return Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
        }

        // Mode (d): Shared transport for Serilog bounded async file sink mode
        using var transportSerilog = CreateTransport(serverHost.Port);

        // Full multi-pass warmup across ALL 4 modes + quiet TieredPGO settle windows so both client and Kestrel WorkloadServer reach steady-state Tier-1 PGO before Trial 1.
        for (var wp = 0; wp < WarmupPasses; wp++)
        {
            _ = await RunConcurrentBatchAsync(WarmupRequests, Concurrency, ExecuteBareAsync, ct).ConfigureAwait(false);
            _ = await RunConcurrentBatchAsync(WarmupRequests, Concurrency, ExecuteObsOffAsync, ct).ConfigureAwait(false);
            _ = await RunConcurrentBatchAsync(WarmupRequests, Concurrency, ExecuteObsOnAsync, ct).ConfigureAwait(false);
            _ = await RunSingleSerilogTrialAsync(
                trialIndex: 0,
                requestCount: WarmupRequests,
                serverHost,
                transportSerilog,
                requestSpec,
                workerContexts,
                jsonParser,
                ct).ConfigureAwait(false);

            await Task.Delay(400, ct).ConfigureAwait(false);
        }

        var bareTrials = new List<E2eTrialMetrics>(trialCount);
        var obsOffTrials = new List<E2eTrialMetrics>(trialCount);
        var obsOnTrials = new List<E2eTrialMetrics>(trialCount);
        var serilogTrials = new List<E2eTrialMetrics>(trialCount);

        long totalDropped = 0;
        long totalDelivered = 0;
        long maxPeakBuffered = 0;
        var diskBpsSamples = new double[trialCount];

        // Interleaved round-robin trials across all 4 modes to cancel out OS scheduler / thermal / PGO order bias.
        for (var t = 0; t < trialCount; t++)
        {
            var trialNo = t + 1;
            bareTrials.Add(await MeasureTrialAsync(trialNo, RequestsPerTrial, Concurrency, serverHost, ExecuteBareAsync, ct).ConfigureAwait(false));
            obsOffTrials.Add(await MeasureTrialAsync(trialNo, RequestsPerTrial, Concurrency, serverHost, ExecuteObsOffAsync, ct).ConfigureAwait(false));
            obsOnTrials.Add(await MeasureTrialAsync(trialNo, RequestsPerTrial, Concurrency, serverHost, ExecuteObsOnAsync, ct).ConfigureAwait(false));

            var (serilogMetrics, dropped, delivered, peakBuf, diskBps) = await RunSingleSerilogTrialAsync(
                trialIndex: trialNo,
                requestCount: RequestsPerTrial,
                serverHost,
                transportSerilog,
                requestSpec,
                workerContexts,
                jsonParser,
                ct).ConfigureAwait(false);

            serilogTrials.Add(serilogMetrics);
            totalDropped += dropped;
            totalDelivered += delivered;
            if (peakBuf > maxPeakBuffered)
            {
                maxPeakBuffered = peakBuf;
            }

            diskBpsSamples[t] = diskBps;
        }

        var expectedObsCount = (WarmupPasses * WarmupRequests) + (trialCount * RequestsPerTrial);
        if (countingObserver.StartedCount != expectedObsCount || countingObserver.CompletedCount != expectedObsCount)
        {
            throw new InvalidOperationException(
                $"D11 observer boundary mismatch: started={countingObserver.StartedCount}, completed={countingObserver.CompletedCount}, expected={expectedObsCount}.");
        }

        var bare = AggregateMode("bare_httpclient", bareTrials, droppedLogs: null, deliveredLogs: null, peakLogBuf: null, medianDiskBps: null);
        var obsOff = AggregateMode("framework_observer_off", obsOffTrials, droppedLogs: null, deliveredLogs: null, peakLogBuf: null, medianDiskBps: null);
        var obsOnLogOff = AggregateMode("framework_observer_on_logging_off", obsOnTrials, droppedLogs: null, deliveredLogs: null, peakLogBuf: null, medianDiskBps: null);
        var obsOnSerilog = AggregateMode(
            "framework_observer_on_serilog_bounded_file",
            serilogTrials,
            droppedLogs: totalDropped,
            deliveredLogs: totalDelivered,
            peakLogBuf: maxPeakBuffered,
            medianDiskBps: Math.Round(ScenarioRunner.Median(diskBpsSamples), 1));

        var p10ThroughputRatio = bare.MedianEffectiveResultsPerSec > 0
            ? Math.Round(obsOff.MedianEffectiveResultsPerSec / bare.MedianEffectiveResultsPerSec, 4)
            : 0.0;
        var p10CpuOverheadPct = bare.MedianClientCpuMsPerResult > 0
            ? Math.Round(((obsOff.MedianClientCpuMsPerResult - bare.MedianClientCpuMsPerResult) / bare.MedianClientCpuMsPerResult) * 100.0, 2)
            : 0.0;
        var d11ObserverCpuPct = obsOff.MedianClientCpuMsPerResult > 0
            ? Math.Round(((obsOnLogOff.MedianClientCpuMsPerResult - obsOff.MedianClientCpuMsPerResult) / obsOff.MedianClientCpuMsPerResult) * 100.0, 2)
            : 0.0;
        var d11ObserverP99Pct = obsOff.MedianP99Ms > 0
            ? Math.Round(((obsOnLogOff.MedianP99Ms - obsOff.MedianP99Ms) / obsOff.MedianP99Ms) * 100.0, 2)
            : 0.0;
        var d11SerilogRatio = obsOff.MedianEffectiveResultsPerSec > 0
            ? Math.Round(obsOnSerilog.MedianEffectiveResultsPerSec / obsOff.MedianEffectiveResultsPerSec, 4)
            : 0.0;

        return new P10AndD11ScenarioResult(
            ScenarioId: "P10_W18_D11_HttpAndObservability",
            SpecRef: "P10,W18,D11",
            Concurrency: Concurrency,
            RequestsPerTrial: RequestsPerTrial,
            TrialCount: trialCount,
            Modes: [bare, obsOff, obsOnLogOff, obsOnSerilog],
            P10ThroughputRatioVsBare: p10ThroughputRatio,
            P10CpuOverheadPctVsBare: p10CpuOverheadPct,
            D11ObserverCpuOverheadPct: d11ObserverCpuPct,
            D11ObserverP99DeltaPct: d11ObserverP99Pct,
            D11SerilogThroughputRatioVsObserverOff: d11SerilogRatio,
            AllGoldenVerified: true);
    }

    private static StandardHttpTransport CreateTransport(int serverPort) =>
        new(new HttpTransportOptions
        {
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(serverPort),
            MaxConnectionsPerServer = 64,
        });

    private static ExecutionObserverDispatcher CreateDispatcher(bool enableObservability, IExecutionObserver? customObserver) =>
        new(
            new RuntimeObservabilityOptions
            {
                EnableObservability = enableObservability,
                EnableMetrics = enableObservability,
                EnableTracing = enableObservability,
                EnableDetailedLogging = false,
                WorkerId = "bench-worker-01",
                WorkerIncarnation = 1,
                Role = "worker",
                PoolName = "http",
            },
            logger: NullLogger<ExecutionObserverDispatcher>.Instance,
            customObserver: customObserver);

    private static FixedRequestExecutor CreateExecutor(StandardHttpTransport transport, ExecutionObserverDispatcher dispatcher)
    {
        var governor = new LocalBaselineResourceGovernor(
        [
            new ResourcePolicy(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, ResourceKind.RequestConcurrency, limit: 64),
        ]);
        var sessionStore = new InMemorySessionStore();
        return new FixedRequestExecutor([transport], governor, sessionStore, dispatcher);
    }

    private static async Task<(E2eTrialMetrics Metrics, long Dropped, long Delivered, long PeakBufferedBytes, double DiskBytesPerSec)>
        RunSingleSerilogTrialAsync(
            int trialIndex,
            int requestCount,
            WorkloadServerProcessHost serverHost,
            StandardHttpTransport transport,
            RequestSpec requestSpec,
            RequestExecutionContext[] workerContexts,
            Utf8JsonContentParser jsonParser,
            CancellationToken ct)
    {
        var tempLogDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-d11-log-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempLogDir);

        try
        {
            var logFilePattern = Path.Combine(tempLogDir, "d11-.log");
            var observer = new CountingExecutionObserver();
            var services = new ServiceCollection();
            services.AddCrawlerLoggingAndTelemetry(
                loggingOptions: new CrawlerLoggingOptions
                {
                    Provider = "Serilog",
                    QueueCapacity = 8192,
                    MaxEventBytes = 8192,
                    MaxBufferedBytes = 67_108_864L,
                    FlushTimeoutMs = 3000,
                    EnableConsole = false,
                    FilePath = logFilePattern,
                    MinimumLevel = LogEventLevel.Information,
                },
                observabilityOptions: new RuntimeObservabilityOptions
                {
                    EnableObservability = true,
                    EnableDetailedLogging = true,
                    EnableMetrics = true,
                    EnableTracing = true,
                    WorkerId = "bench-worker-01",
                    WorkerIncarnation = 1,
                    Role = "worker",
                    PoolName = "http",
                },
                executionObserver: observer);

            E2eTrialMetrics metrics;
            long dropped;
            long delivered;
            long peakBuf;
            double totalWithFlushSeconds;

            await using (var sp = services.BuildServiceProvider())
            {
                var dispatcher = sp.GetRequiredService<ExecutionObserverDispatcher>();
                var logBridge = sp.GetRequiredService<BoundedLogEventBridge>();
                var executor = CreateExecutor(transport, dispatcher);

                async ValueTask<double> ExecuteOneAsync(int workerIdx, int seq, CancellationToken token)
                {
                    _ = seq;
                    var t0 = Stopwatch.GetTimestamp();
                    await using var resp = await executor.ExecuteAsync(requestSpec, workerContexts[workerIdx], token).ConfigureAwait(false);
                    if (resp.StatusCode != 200)
                    {
                        throw new InvalidOperationException($"Framework Serilog mode received HTTP {resp.StatusCode}.");
                    }

                    var buffered = (BufferedResponseBody)resp.Body;
                    var page = jsonParser.Read(buffered.Payload, E2eJsonContext.Default.E2eCatalogPage);
                    VerifyGoldenCatalogPage(page);
                    return Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
                }

                var trialAndFlushStartTs = Stopwatch.GetTimestamp();
                metrics = await MeasureTrialAsync(trialIndex, requestCount, Concurrency, serverHost, ExecuteOneAsync, ct).ConfigureAwait(false);

                // Flush bounded bridge cleanly and include full flush latency in sustained diskBytes/s (WP10-03).
                await logBridge.FlushAndStopAsync().ConfigureAwait(false);
                totalWithFlushSeconds = Math.Max(Stopwatch.GetElapsedTime(trialAndFlushStartTs).TotalSeconds, 1e-6);

                dropped = logBridge.DroppedEventCount;
                delivered = logBridge.DeliveredEventCount;
                peakBuf = logBridge.PeakBufferedBytes;

                if (peakBuf > logBridge.Options.MaxBufferedBytes)
                {
                    throw new InvalidOperationException(
                        $"D11 bounded log violation: peakBuf ({peakBuf}) > MaxBufferedBytes ({logBridge.Options.MaxBufferedBytes}).");
                }
            }

            long diskBytes = 0;
            foreach (var file in Directory.EnumerateFiles(tempLogDir))
            {
                diskBytes += new FileInfo(file).Length;
            }

            var diskBps = diskBytes / totalWithFlushSeconds;
            return (metrics, dropped, delivered, peakBuf, diskBps);
        }
        finally
        {
            TryDeleteDirectory(tempLogDir);
        }
    }

    private static async Task<E2eTrialMetrics> MeasureTrialAsync(
        int trialIndex,
        int requestCount,
        int concurrency,
        WorkloadServerProcessHost serverHost,
        Func<int, int, CancellationToken, ValueTask<double>> workItemAsync,
        CancellationToken ct)
    {
        var currentProcess = Process.GetCurrentProcess();
        currentProcess.Refresh();
        var clientCpuBefore = currentProcess.TotalProcessorTime;
        var (serverCpuBefore, _) = serverHost.SampleServerProcessMetrics();
        var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

        var startTs = Stopwatch.GetTimestamp();
        var latenciesMs = await RunConcurrentBatchAsync(requestCount, concurrency, workItemAsync, ct).ConfigureAwait(false);
        var elapsed = Stopwatch.GetElapsedTime(startTs);

        var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
        currentProcess.Refresh();
        var clientCpuAfter = currentProcess.TotalProcessorTime;
        var (serverCpuAfter, serverWsMiB) = serverHost.SampleServerProcessMetrics();

        Array.Sort(latenciesMs);
        var elapsedSec = Math.Max(elapsed.TotalSeconds, 1e-6);
        var clientCpuDeltaMs = Math.Max(0.0, (clientCpuAfter - clientCpuBefore).TotalMilliseconds);
        var serverCpuDeltaMs = Math.Max(0.0, serverCpuAfter - serverCpuBefore);
        var allocDelta = Math.Max(0L, allocAfter - allocBefore);

        return new E2eTrialMetrics(
            TrialIndex: trialIndex,
            EffectiveResults: requestCount,
            ElapsedSeconds: Math.Round(elapsedSec, 4),
            EffectiveResultsPerSec: Math.Round(requestCount / elapsedSec, 2),
            ClientCpuMsPerResult: Math.Round(clientCpuDeltaMs / requestCount, 4),
            ServerCpuMsPerResult: Math.Round(serverCpuDeltaMs / requestCount, 4),
            AllocBytesPerResult: Math.Round(allocDelta / (double)requestCount, 1),
            ClientWorkingSetMiB: Math.Round(currentProcess.WorkingSet64 / (1024.0 * 1024.0), 2),
            ServerWorkingSetMiB: serverWsMiB,
            P50Ms: Math.Round(ScenarioRunner.Percentile(latenciesMs, 0.50), 3),
            P95Ms: Math.Round(ScenarioRunner.Percentile(latenciesMs, 0.95), 3),
            P99Ms: Math.Round(ScenarioRunner.Percentile(latenciesMs, 0.99), 3));
    }

    private static async Task<double[]> RunConcurrentBatchAsync(
        int totalRequests,
        int concurrency,
        Func<int, int, CancellationToken, ValueTask<double>> workItemAsync,
        CancellationToken ct)
    {
        var latencies = new double[totalRequests];
        var nextIndex = -1;
        var workers = new Task[concurrency];

        for (var w = 0; w < concurrency; w++)
        {
            var workerId = w;
            workers[w] = Task.Run(async () =>
            {
                while (true)
                {
                    var idx = Interlocked.Increment(ref nextIndex);
                    if (idx >= totalRequests)
                    {
                        break;
                    }

                    latencies[idx] = await workItemAsync(workerId, idx, ct).ConfigureAwait(false);
                }
            }, ct);
        }

        await Task.WhenAll(workers).ConfigureAwait(false);
        return latencies;
    }

    private static HttpModeResult AggregateMode(
        string mode,
        List<E2eTrialMetrics> trials,
        long? droppedLogs,
        long? deliveredLogs,
        long? peakLogBuf,
        double? medianDiskBps)
    {
        var rps = trials.Select(static t => t.EffectiveResultsPerSec).ToArray();
        Array.Sort(rps);

        return new HttpModeResult(
            Mode: mode,
            Concurrency: Concurrency,
            RequestsPerTrial: RequestsPerTrial,
            TrialCount: trials.Count,
            MedianEffectiveResultsPerSec: rps[rps.Length / 2],
            MinEffectiveResultsPerSec: rps[0],
            MaxEffectiveResultsPerSec: rps[^1],
            MedianClientCpuMsPerResult: ScenarioRunner.Median(trials.Select(static t => t.ClientCpuMsPerResult).ToArray()),
            MedianServerCpuMsPerResult: ScenarioRunner.Median(trials.Select(static t => t.ServerCpuMsPerResult).ToArray()),
            MedianAllocBytesPerResult: ScenarioRunner.Median(trials.Select(static t => t.AllocBytesPerResult).ToArray()),
            MedianClientWorkingSetMiB: ScenarioRunner.Median(trials.Select(static t => t.ClientWorkingSetMiB).ToArray()),
            MedianServerWorkingSetMiB: ScenarioRunner.Median(trials.Select(static t => t.ServerWorkingSetMiB).ToArray()),
            MedianP50Ms: ScenarioRunner.Median(trials.Select(static t => t.P50Ms).ToArray()),
            MedianP95Ms: ScenarioRunner.Median(trials.Select(static t => t.P95Ms).ToArray()),
            MedianP99Ms: ScenarioRunner.Median(trials.Select(static t => t.P99Ms).ToArray()),
            DroppedLogEvents: droppedLogs,
            DeliveredLogEvents: deliveredLogs,
            PeakLogBufferedBytes: peakLogBuf,
            MedianLogDiskBytesPerSec: medianDiskBps,
            Trials: trials);
    }

    private static void VerifyGoldenCatalogPage(E2eCatalogPage? page)
    {
        if (page is null ||
            page.Items.Count != 25 ||
            !string.Equals(page.Items[0].Sku, "SKU-00001", StringComparison.Ordinal) ||
            !string.Equals(page.Items[24].Sku, "SKU-00025", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("P10/D11 golden catalog validation failed.");
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
            // Best-effort temp cleanup.
        }
    }

    private sealed class CountingExecutionObserver : IExecutionObserver
    {
        private long _started;
        private long _completed;

        public long StartedCount => Volatile.Read(ref _started);

        public long CompletedCount => Volatile.Read(ref _completed);

        public void OnStarted(in ExecutionStartSnapshot snapshot) => Interlocked.Increment(ref _started);

        public void OnCompleted(in ExecutionCompleteSnapshot snapshot) => Interlocked.Increment(ref _completed);
    }
}
