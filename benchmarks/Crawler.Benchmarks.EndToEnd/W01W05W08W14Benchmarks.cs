using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.ColdStorage;
using Crawler.Hosting.Composition;
using Crawler.Parsing;
using Crawler.Persistence.Sqlite;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Incremental;
using Crawler.Runtime.Observability;
using Crawler.Scheduling.Fairness;
using Crawler.Scheduling.Resources;
using Crawler.Storage.Local;
using Crawler.Transport.Http;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Crawler.Benchmarks.EndToEnd;

/// <summary>
/// Scenarios 2–5:
/// <list type="bullet">
///   <item><c>W01_Local_DurableSqliteWal</c>: End-to-end crawl persisted into real on-disk SQLite WAL (0 lost, 0 duplicate).</item>
///   <item><c>W05_Mixed_FairnessAndByteBudget</c>: Mixed JSON + HTML + streaming Asset under DRR + bounded <c>BufferedBytes</c> (P14, P15).</item>
///   <item><c>W08_Incremental_ZeroVsTenPercentChange</c>: Live 4-layer incremental ETag/304 vs 10% change (P16).</item>
///   <item><c>W13_W14_FourLayoutsFootprint</c>: Honest full-physical-byte breakdown across 4 L3 task layouts on 10,000 tasks.</item>
/// </list>
/// </summary>
internal static class W01W05W08W14Benchmarks
{
    private static readonly IReadOnlyDictionary<string, HtmlFieldSelector> HtmlGoldenSelectors =
        new Dictionary<string, HtmlFieldSelector>(StringComparer.Ordinal)
        {
            ["sku"] = new("article.product", AttributeName: "data-sku"),
            ["title"] = new("h1.title"),
            ["price"] = new("span.price"),
            ["specs"] = new("ul.specs li", AllMatches: true),
            ["links"] = new("nav.links a.related", AttributeName: "href", ResolveAsUrl: true, AllMatches: true),
        };

    public static async Task<W01SqliteWalScenarioResult> RunW01SqliteWalAsync(
        WorkloadServerProcessHost serverHost,
        int trialCount,
        CancellationToken ct = default)
    {
        const int tasksPerTrial = 1600;
        const int concurrency = 16;

        // Warmup trial (smaller batch)
        _ = await RunSingleW01TrialAsync(0, 200, concurrency, serverHost, ct).ConfigureAwait(false);

        var trials = new List<E2eTrialMetrics>(trialCount);
        var diskSizes = new long[trialCount];
        var totalLost = 0;
        var totalDup = 0;
        var allFinalized = true;

        for (var t = 0; t < trialCount; t++)
        {
            var (metrics, diskBytes, lost, dup, finalized) = await RunSingleW01TrialAsync(
                t + 1,
                tasksPerTrial,
                concurrency,
                serverHost,
                ct).ConfigureAwait(false);

            trials.Add(metrics);
            diskSizes[t] = diskBytes;
            totalLost += lost;
            totalDup += dup;
            allFinalized &= finalized;
        }

        if (totalLost != 0 || totalDup != 0 || !allFinalized)
        {
            throw new InvalidOperationException(
                $"W01 durability invariant failed: lost={totalLost}, dup={totalDup}, allFinalized={allFinalized}.");
        }

        var rps = trials.Select(static x => x.EffectiveResultsPerSec).ToArray();
        Array.Sort(rps);

        return new W01SqliteWalScenarioResult(
            ScenarioId: "W01_Local_DurableSqliteWal",
            SpecRef: "W01,R01,R02,R04",
            TasksPerTrial: tasksPerTrial,
            Concurrency: concurrency,
            TrialCount: trialCount,
            MedianEffectivePersistedResultsPerSec: rps[rps.Length / 2],
            MinEffectivePersistedResultsPerSec: rps[0],
            MaxEffectivePersistedResultsPerSec: rps[^1],
            MedianClientCpuMsPerResult: ScenarioRunner.Median(trials.Select(static x => x.ClientCpuMsPerResult).ToArray()),
            MedianAllocBytesPerResult: ScenarioRunner.Median(trials.Select(static x => x.AllocBytesPerResult).ToArray()),
            MedianP50Ms: ScenarioRunner.Median(trials.Select(static x => x.P50Ms).ToArray()),
            MedianP95Ms: ScenarioRunner.Median(trials.Select(static x => x.P95Ms).ToArray()),
            MedianP99Ms: ScenarioRunner.Median(trials.Select(static x => x.P99Ms).ToArray()),
            MedianSqliteDiskBytes: ScenarioRunner.Median(diskSizes),
            TotalLostTasks: totalLost,
            TotalDuplicateResults: totalDup,
            AllTrialsFinalizedSucceeded: allFinalized,
            Trials: trials);
    }

    private static async Task<(E2eTrialMetrics Metrics, long DiskBytes, int LostTasks, int DuplicateResults, bool FinalizedSucceeded)>
        RunSingleW01TrialAsync(
            int trialIndex,
            int taskCount,
            int concurrency,
            WorkloadServerProcessHost serverHost,
            CancellationToken ct)
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-w01-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        var dbPath = Path.Combine(tempDir, "w01-frontier.db");

        try
        {
            var tenantId = new TenantId("bench-tenant");
            var solutionId = new SolutionId("bench-solution");
            var spiderId = new SpiderId("bench.w01");
            var workerId = new WorkerId("w01-worker-01");
            var partitionId = new PartitionId(0);
            var pkgVer = new PackageVersionKey("bench.w01", "1.0.0", "sha256-w01-bench");
            var jsonParser = new Utf8JsonContentParser();

            using var store = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(dbPath));
            await store.MigrateAsync(ct).ConfigureAwait(false);
            var controlStore = store.CreateControlPlaneStore();
            _ = await controlStore.ListWorkersAsync(ct: ct).ConfigureAwait(false);

            using var transport = new StandardHttpTransport(new HttpTransportOptions
            {
                SsrfPolicy = SsrfPolicy.ForLocalTestServer(serverHost.Port),
                MaxConnectionsPerServer = 64,
            });
            var governor = new LocalBaselineResourceGovernor(
            [
                new ResourcePolicy(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, ResourceKind.RequestConcurrency, limit: 64),
            ]);
            var sessionStore = new InMemorySessionStore();
            using var observer = new ExecutionObserverDispatcher(
                new RuntimeObservabilityOptions
                {
                    EnableObservability = true,
                    EnableMetrics = true,
                    EnableTracing = false,
                    EnableDetailedLogging = false,
                },
                logger: NullLogger<ExecutionObserverDispatcher>.Instance);
            var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);

            var currentProcess = Process.GetCurrentProcess();
            currentProcess.Refresh();
            var clientCpuBefore = currentProcess.TotalProcessorTime;
            var (serverCpuBefore, _) = serverHost.SampleServerProcessMetrics();
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);
            var startTs = Stopwatch.GetTimestamp();

            var run = await store.CreateRunAsync(
                new CreateRunRequest(
                    TenantId: tenantId,
                    SolutionId: solutionId,
                    SpiderId: spiderId,
                    PackageVersion: pkgVer,
                    IdempotencyKey: $"w01-run-{trialIndex}-{Guid.NewGuid():N}"),
                startImmediately: true,
                ct: ct).ConfigureAwait(false);

            await store.RegisterProducerAsync(run.RunId, "w01-seed-producer", generation: 1, ct).ConfigureAwait(false);

            var submissions = new TaskSubmissionItem[taskCount];
            for (var i = 0; i < taskCount; i++)
            {
                var cursor = (i % 10) * 10;
                var uri = new Uri(serverHost.BaseAddress, string.Create(CultureInfo.InvariantCulture, $"/api/catalog?cursor={cursor}&pageSize=10&totalItems=120"));
                var req = new RequestSpec("GET", uri, "w01-source", responseMode: ResponseMode.Buffer, retryPolicy: RetryPolicy.None);
                var spec = new TaskSpec(
                    taskKind: TaskKind.HandlerRequest,
                    spiderId: spiderId,
                    spiderVersionHash: pkgVer.ContentHash,
                    handlerId: "ParseCatalogPage",
                    request: req,
                    businessKey: string.Create(CultureInfo.InvariantCulture, $"w01-item-{i:D5}"),
                    sourceId: "w01-source");
                var dedupKey = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, run.RunId.Value, spec, "w01");
                submissions[i] = new TaskSubmissionItem(spec, dedupKey);
            }

            var submitResults = await store.SubmitAsync(run.RunId, partitionId, submissions, ct).ConfigureAwait(false);
            if (submitResults.Count != taskCount || submitResults.Any(static r => !r.Accepted))
            {
                throw new InvalidOperationException("W01 failed to accept all initial tasks.");
            }

            await store.SealProducerAsync(run.RunId, "w01-seed-producer", generation: 1, ct).ConfigureAwait(false);

            var latencies = new ConcurrentBag<double>();
            var completedCount = 0;

            // Claim batches and execute up to `concurrency` HTTP requests concurrently, committing each claimed batch atomically to SQLite WAL.
            while (Volatile.Read(ref completedCount) < taskCount)
            {
                var claimed = await store.ClaimBatchAsync(
                    run.RunId,
                    partitionId,
                    workerId,
                    maxCount: concurrency,
                    leaseDuration: TimeSpan.FromSeconds(60),
                    ct: ct).ConfigureAwait(false);

                if (claimed.Count == 0)
                {
                    break;
                }

                var commitItems = new CommitBatchItem[claimed.Count];
                var batchTasks = new Task[claimed.Count];
                for (var c = 0; c < claimed.Count; c++)
                {
                    var idx = c;
                    var task = claimed[idx];
                    batchTasks[idx] = Task.Run(async () =>
                    {
                        var t0 = Stopwatch.GetTimestamp();
                        var reqCtx = new RequestExecutionContext(
                            run.RunId,
                            task.TaskId,
                            task.LeaseEpoch,
                            tenantId,
                            solutionId,
                            spiderId,
                            pkgVer.ContentHash);

                        await using var resp = await executor.ExecuteAsync(task.Spec.Request!, reqCtx, ct).ConfigureAwait(false);
                        if (resp.StatusCode != 200)
                        {
                            throw new InvalidOperationException($"W01 task {task.TaskId} got HTTP {resp.StatusCode}.");
                        }

                        var buffered = (BufferedResponseBody)resp.Body;
                        var page = jsonParser.Read(buffered.Payload, E2eJsonContext.Default.E2eCatalogPage);
                        if (page is null || page.Items.Count != 10)
                        {
                            throw new InvalidOperationException($"W01 golden mismatch for task {task.TaskId}.");
                        }

                        var resultPayload = JsonSerializer.SerializeToUtf8Bytes(page.Items[0], E2eJsonContext.Default.E2eCatalogItem);
                        var emission = new ResultEmission(
                            resultKey: $"res-{task.TaskId.Value}",
                            schemaName: "catalog.item",
                            schemaVersion: 1,
                            payloadUtf8: resultPayload,
                            businessKey: task.Spec.BusinessKey);

                        var outcome = TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [emission]));
                        commitItems[idx] = new CommitBatchItem(
                            task.TaskId,
                            task.LeaseEpoch,
                            workerId,
                            outcome,
                            IdempotencyKey: $"commit-{task.TaskId.Value}-{task.LeaseEpoch.Value}");

                        latencies.Add(Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
                    }, ct);
                }

                await Task.WhenAll(batchTasks).ConfigureAwait(false);

                var commitResults = await store.CommitBatchAsync(
                    new CommitBatchRequest(run.RunId, partitionId, run.Revision, commitItems),
                    ct).ConfigureAwait(false);
                if (commitResults.Any(static r => !r.Accepted))
                {
                    throw new InvalidOperationException("W01 CommitBatchAsync rejected a valid task commit.");
                }

                Interlocked.Add(ref completedCount, commitResults.Count);
            }

            var finalization = await store.TryFinalizeRunAsync(run.RunId, ct).ConfigureAwait(false);
            var elapsed = Stopwatch.GetElapsedTime(startTs);
            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            currentProcess.Refresh();
            var clientCpuAfter = currentProcess.TotalProcessorTime;
            var (serverCpuAfter, serverWsMiB) = serverHost.SampleServerProcessMetrics();

            // Verify zero lost tasks and zero duplicate persisted results directly from authoritative SQLite storage!
            var progress = await store.GetProgressAsync(run.RunId, ct).ConfigureAwait(false);
            var lostTasks = (int)Math.Max(0L, taskCount - progress.Succeeded) + (int)(progress.Dead + progress.Ready + progress.Leased);

            var seenKeys = new HashSet<string>(StringComparer.Ordinal);
            var persistedCount = 0;
            long? afterSeq = null;
            while (true)
            {
                var page = await store.QueryResultsAsync(
                    new ResultQueryFilter(run.RunId, AfterSequence: afterSeq, Limit: 250),
                    ct).ConfigureAwait(false);
                if (page.Count == 0)
                {
                    break;
                }

                for (var p = 0; p < page.Count; p++)
                {
                    persistedCount++;
                    seenKeys.Add(page[p].ResultKey);
                    afterSeq = page[p].ResultSequence;
                }
            }

            var duplicateResults = Math.Abs(persistedCount - seenKeys.Count) + Math.Abs(taskCount - seenKeys.Count);

            long diskBytes = 0;
            foreach (var f in new[] { dbPath, dbPath + "-wal", dbPath + "-shm" })
            {
                if (File.Exists(f))
                {
                    diskBytes += new FileInfo(f).Length;
                }
            }

            var latArr = latencies.ToArray();
            Array.Sort(latArr);
            var elapsedSec = Math.Max(elapsed.TotalSeconds, 1e-6);

            var metrics = new E2eTrialMetrics(
                TrialIndex: trialIndex,
                EffectiveResults: persistedCount,
                ElapsedSeconds: Math.Round(elapsedSec, 4),
                EffectiveResultsPerSec: Math.Round(persistedCount / elapsedSec, 2),
                ClientCpuMsPerResult: Math.Round(Math.Max(0.0, (clientCpuAfter - clientCpuBefore).TotalMilliseconds) / Math.Max(1, persistedCount), 4),
                ServerCpuMsPerResult: Math.Round(Math.Max(0.0, serverCpuAfter - serverCpuBefore) / Math.Max(1, persistedCount), 4),
                AllocBytesPerResult: Math.Round(Math.Max(0L, allocAfter - allocBefore) / (double)Math.Max(1, persistedCount), 1),
                ClientWorkingSetMiB: Math.Round(currentProcess.WorkingSet64 / (1024.0 * 1024.0), 2),
                ServerWorkingSetMiB: serverWsMiB,
                P50Ms: Math.Round(ScenarioRunner.Percentile(latArr, 0.50), 3),
                P95Ms: Math.Round(ScenarioRunner.Percentile(latArr, 0.95), 3),
                P99Ms: Math.Round(ScenarioRunner.Percentile(latArr, 0.99), 3));

            return (
                metrics,
                diskBytes,
                lostTasks,
                duplicateResults,
                finalization.Finalized && finalization.ResultingState == RunState.Succeeded);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteDirectory(tempDir);
        }
    }

    public static async Task<W05MixedFairnessScenarioResult> RunW05MixedFairnessAsync(
        WorkloadServerProcessHost serverHost,
        int trialCount,
        CancellationToken ct = default)
    {
        // Strict BufferedBytes cap (256 KiB) strictly below peak concurrent demand (12 workers * 64 KiB asset = 768 KiB)
        // so BufferedBytes admission backpressure genuinely triggers while PeakObservedBufferedBytes remains <= cap (P15).
        const long configuredCapBytes = 256L * 1024L;
        const int concurrency = 12;
        const int jsonCount = 280;
        const int htmlCount = 60;
        const int assetCount = 60;
        const int assetSizeBytes = 65_536;
        const int totalTasksPerTrial = jsonCount + htmlCount + assetCount;

        // Warmup & measure JSON-only baseline under identical governor & byte budget.
        _ = await RunW05JsonOnlyTrialAsync(60, concurrency, configuredCapBytes, serverHost, ct).ConfigureAwait(false);
        var jsonOnlyFullP99s = new double[trialCount];
        var jsonOnlyExecP99s = new double[trialCount];
        for (var t = 0; t < trialCount; t++)
        {
            var (fullP99, execP99) = await RunW05JsonOnlyTrialAsync(jsonCount, concurrency, configuredCapBytes, serverHost, ct).ConfigureAwait(false);
            jsonOnlyFullP99s[t] = fullP99;
            jsonOnlyExecP99s[t] = execP99;
        }

        var jsonOnlyMedianP99 = Math.Round(ScenarioRunner.Median(jsonOnlyFullP99s), 3);
        var jsonOnlyExecMedianP99 = Math.Round(ScenarioRunner.Median(jsonOnlyExecP99s), 3);

        // Warmup mixed
        _ = await RunW05MixedTrialAsync(60, 15, 15, assetSizeBytes, concurrency, configuredCapBytes, serverHost, ct).ConfigureAwait(false);

        var mixedJsonFullP99s = new double[trialCount];
        var mixedJsonExecP99s = new double[trialCount];
        var mixedRps = new double[trialCount];
        long maxObservedBufferedBytes = 0;
        long totalBackpressureEvents = 0;
        var totalGoldenValid = 0;
        var totalCompleted = 0;

        for (var t = 0; t < trialCount; t++)
        {
            var (jsonFullP99, jsonExecP99, rps, peakBuf, backpressureEvents, goldenOk, completed) = await RunW05MixedTrialAsync(
                jsonCount,
                htmlCount,
                assetCount,
                assetSizeBytes,
                concurrency,
                configuredCapBytes,
                serverHost,
                ct).ConfigureAwait(false);

            mixedJsonFullP99s[t] = jsonFullP99;
            mixedJsonExecP99s[t] = jsonExecP99;
            mixedRps[t] = rps;
            if (peakBuf > maxObservedBufferedBytes)
            {
                maxObservedBufferedBytes = peakBuf;
            }

            totalBackpressureEvents += backpressureEvents;
            totalGoldenValid += goldenOk;
            totalCompleted += completed;
        }

        if (maxObservedBufferedBytes > configuredCapBytes)
        {
            throw new InvalidOperationException(
                $"P15 BufferedBytes cap violated: peak={maxObservedBufferedBytes} > cap={configuredCapBytes}.");
        }

        if (totalBackpressureEvents <= 0)
        {
            throw new InvalidOperationException(
                $"W05 BufferedBytes cap ({configuredCapBytes} B) never experienced backpressure contention (backpressureEvents={totalBackpressureEvents}).");
        }

        if (totalGoldenValid != totalCompleted || totalCompleted != trialCount * totalTasksPerTrial)
        {
            throw new InvalidOperationException(
                $"W05 golden validation failed: valid={totalGoldenValid}/{totalCompleted}.");
        }

        var jsonMixedMedianP99 = Math.Round(ScenarioRunner.Median(mixedJsonFullP99s), 3);
        var jsonMixedExecMedianP99 = Math.Round(ScenarioRunner.Median(mixedJsonExecP99s), 3);
        var fullRatio = jsonOnlyMedianP99 > 0 ? Math.Round(jsonMixedMedianP99 / jsonOnlyMedianP99, 3) : 0.0;
        var execRatio = jsonOnlyExecMedianP99 > 0 ? Math.Round(jsonMixedExecMedianP99 / jsonOnlyExecMedianP99, 3) : 0.0;

        return new W05MixedFairnessScenarioResult(
            ScenarioId: "W05_Mixed_FairnessAndByteBudget",
            SpecRef: "W05,P14,P15",
            TrialCount: trialCount,
            TotalTasksPerTrial: totalTasksPerTrial,
            JsonCountPerTrial: jsonCount,
            HtmlCountPerTrial: htmlCount,
            AssetCountPerTrial: assetCount,
            AssetSizeBytes: assetSizeBytes,
            ConfiguredBufferedBytesCap: configuredCapBytes,
            PeakObservedBufferedBytes: maxObservedBufferedBytes,
            PeakBufferedBytesWithinCap: maxObservedBufferedBytes <= configuredCapBytes,
            BufferedBytesBackpressureEvents: totalBackpressureEvents,
            BackpressureTriggered: totalBackpressureEvents > 0,
            JsonOnlyMedianP99Ms: jsonOnlyMedianP99,
            JsonMixedMedianP99Ms: jsonMixedMedianP99,
            JsonP99RatioVsJsonOnly: fullRatio,
            JsonOnlyExecMedianP99Ms: jsonOnlyExecMedianP99,
            JsonMixedExecMedianP99Ms: jsonMixedExecMedianP99,
            JsonExecP99RatioVsJsonOnly: execRatio,
            MedianMixedEffectiveResultsPerSec: Math.Round(ScenarioRunner.Median(mixedRps), 2),
            TotalGoldenValidCount: totalGoldenValid,
            TotalCompletedCount: totalCompleted,
            GoldenValidRate: Math.Round((double)totalGoldenValid / Math.Max(1, totalCompleted), 4));
    }

    private static async Task<(double FullP99Ms, double ExecP99Ms)> RunW05JsonOnlyTrialAsync(
        int count,
        int concurrency,
        long byteCap,
        WorkloadServerProcessHost serverHost,
        CancellationToken ct)
    {
        var (jsonFullP99, jsonExecP99, _, _, _, _, _) = await RunW05MixedTrialAsync(
            jsonCount: count,
            htmlCount: 0,
            assetCount: 0,
            assetSizeBytes: 65_536,
            concurrency: concurrency,
            configuredCapBytes: byteCap,
            serverHost: serverHost,
            ct: ct).ConfigureAwait(false);
        return (jsonFullP99, jsonExecP99);
    }

    private static async Task<(double JsonFullP99Ms, double JsonExecP99Ms, double EffectiveResultsPerSec, long PeakBufferedBytes, long BackpressureEvents, int GoldenValid, int Completed)>
        RunW05MixedTrialAsync(
            int jsonCount,
            int htmlCount,
            int assetCount,
            int assetSizeBytes,
            int concurrency,
            long configuredCapBytes,
            WorkloadServerProcessHost serverHost,
            CancellationToken ct)
    {
        var tenantId = new TenantId("bench-tenant");
        var solutionId = new SolutionId("bench-solution");
        var spiderId = new SpiderId("bench.w05");
        var runId = new RunId("bench-w05-run");
        var workerId = new WorkerId("w05-worker-01");

        var authority = new InMemoryQuotaGrantAuthority(
        [
            new ResourcePolicy(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, ResourceKind.RequestConcurrency, limit: concurrency),
            new ResourcePolicy(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, ResourceKind.BufferedBytes, limit: configuredCapBytes),
        ]);
        using var governor = new ClusterResourceGovernor(
            authority,
            new ClusterResourceGovernorOptions
            {
                WorkerId = workerId,
                WorkerIncarnation = 1,
                InitialPollDelay = TimeSpan.FromMilliseconds(1),
                MaxPollDelay = TimeSpan.FromMilliseconds(10),
            });

        var scheduler = new DrrFairScheduler(new DrrFairSchedulerOptions { BaseQuantum = 8.0 });
        var jsonRoute = scheduler.RegisterQueue(new FairQueueKey(tenantId, solutionId, spiderId, runId, "json", "w05-json"), weight: 2.0, PriorityClass.Normal, explicitRouteKey: 1);
        var htmlRoute = scheduler.RegisterQueue(new FairQueueKey(tenantId, solutionId, spiderId, runId, "html", "w05-html"), weight: 1.0, PriorityClass.Normal, explicitRouteKey: 2);
        var assetRoute = scheduler.RegisterQueue(new FairQueueKey(tenantId, solutionId, spiderId, runId, "asset", "w05-asset"), weight: 1.0, PriorityClass.Normal, explicitRouteKey: 3);

        long nextId = 1;
        for (var i = 0; i < jsonCount; i++)
        {
            var d = new TaskDescriptor(new GlobalTaskId(nextId++), AttemptEpoch.Initial, i + 1, 0, jsonRoute, TaskDescriptorFlags.None, PriorityClass.Normal, new PartitionId(0));
            scheduler.Enqueue(in d, estimatedCost: 1);
        }

        for (var i = 0; i < htmlCount; i++)
        {
            var d = new TaskDescriptor(new GlobalTaskId(nextId++), AttemptEpoch.Initial, i + 1, 0, htmlRoute, TaskDescriptorFlags.None, PriorityClass.Normal, new PartitionId(0));
            scheduler.Enqueue(in d, estimatedCost: 2);
        }

        for (var i = 0; i < assetCount; i++)
        {
            var d = new TaskDescriptor(new GlobalTaskId(nextId++), AttemptEpoch.Initial, i + 1, 0, assetRoute, TaskDescriptorFlags.IsAssetDownload, PriorityClass.Normal, new PartitionId(0));
            scheduler.Enqueue(in d, estimatedCost: 4);
        }

        using var transport = new StandardHttpTransport(new HttpTransportOptions
        {
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(serverHost.Port),
            MaxConnectionsPerServer = 64,
        });
        var sessionStore = new InMemorySessionStore();
        using var observer = new ExecutionObserverDispatcher(
            new RuntimeObservabilityOptions
            {
                EnableObservability = true,
                EnableMetrics = true,
                EnableTracing = false,
                EnableDetailedLogging = false,
                WorkerId = workerId.Value,
            },
            logger: NullLogger<ExecutionObserverDispatcher>.Instance);
        var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);

        var jsonParser = new Utf8JsonContentParser();
        var htmlParser = new AngleSharpHtmlParser();

        var jsonFullLatencies = new ConcurrentBag<double>();
        var jsonExecLatencies = new ConcurrentBag<double>();
        long liveBufferedBytes = 0;
        long peakBufferedBytes = 0;
        long backpressureEvents = 0;
        var goldenValid = 0;
        var completed = 0;
        var totalExpected = jsonCount + htmlCount + assetCount;

        var startTs = Stopwatch.GetTimestamp();
        var workers = new Task[concurrency];
        for (var w = 0; w < concurrency; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                var scope = new ResourceScopeVector(tenantId, solutionId, spiderId, runId, workerId: workerId);
                while (scheduler.TrySelectNext(isRouteEligible: null, out var desc))
                {
                    var reqCtx = new RequestExecutionContext(
                        runId,
                        desc.GlobalTaskId,
                        desc.AttemptEpoch,
                        tenantId,
                        solutionId,
                        spiderId,
                        "1.0.0-w05");

                    var budgetBytes = desc.RouteKey == assetRoute ? (long)assetSizeBytes : 16_384L;
                    var totalStartTs = Stopwatch.GetTimestamp();
                    var sawSaturatedBeforeAcquire = Volatile.Read(ref liveBufferedBytes) + budgetBytes > configuredCapBytes;

                    await using var bytePermit = await governor.AcquireAsync(
                        new ResourceReservationRequest(scope, ResourceKind.BufferedBytes, budgetBytes, PriorityClass.Normal, TimeSpan.FromSeconds(15)),
                        ct).ConfigureAwait(false);

                    if (sawSaturatedBeforeAcquire || Stopwatch.GetElapsedTime(totalStartTs).TotalMilliseconds >= 0.8)
                    {
                        Interlocked.Increment(ref backpressureEvents);
                    }

                    var current = Interlocked.Add(ref liveBufferedBytes, budgetBytes);
                    UpdateMax(ref peakBufferedBytes, current);

                    try
                    {
                        var itemOrdinal = (int)desc.BodyRefOrOrdinal;
                        if (desc.RouteKey == jsonRoute)
                        {
                            var execStartTs = Stopwatch.GetTimestamp();
                            var uri = new Uri(serverHost.BaseAddress, "/api/catalog?cursor=0&pageSize=10&totalItems=50");
                            var spec = new RequestSpec("GET", uri, "w05-json", responseMode: ResponseMode.Buffer, retryPolicy: RetryPolicy.None);
                            await using var resp = await executor.ExecuteAsync(spec, reqCtx, ct).ConfigureAwait(false);
                            var page = jsonParser.Read(((BufferedResponseBody)resp.Body).Payload, E2eJsonContext.Default.E2eCatalogPage);
                            if (resp.StatusCode == 200 && page is { Items.Count: 10 })
                            {
                                Interlocked.Increment(ref goldenValid);
                            }

                            var endTs = Stopwatch.GetTimestamp();
                            jsonExecLatencies.Add(Stopwatch.GetElapsedTime(execStartTs, endTs).TotalMilliseconds);
                            jsonFullLatencies.Add(Stopwatch.GetElapsedTime(totalStartTs, endTs).TotalMilliseconds);
                        }
                        else if (desc.RouteKey == htmlRoute)
                        {
                            var uri = new Uri(serverHost.BaseAddress, string.Create(CultureInfo.InvariantCulture, $"/api/html/product/{itemOrdinal}"));
                            var spec = new RequestSpec("GET", uri, "w05-html", responseMode: ResponseMode.Buffer, retryPolicy: RetryPolicy.None);
                            await using var resp = await executor.ExecuteAsync(spec, reqCtx, ct).ConfigureAwait(false);
                            var fields = await htmlParser.ExtractFieldsAsync(
                                ((BufferedResponseBody)resp.Body).Payload,
                                HtmlGoldenSelectors,
                                baseUri: uri,
                                ct: ct).ConfigureAwait(false);
                            var expectedSku = string.Create(CultureInfo.InvariantCulture, $"SKU-{itemOrdinal:D5}");
                            if (resp.StatusCode == 200 &&
                                fields["sku"].Count == 1 &&
                                string.Equals(fields["sku"][0], expectedSku, StringComparison.Ordinal) &&
                                fields["specs"].Count == 3 &&
                                fields["links"].Count == 3)
                            {
                                Interlocked.Increment(ref goldenValid);
                            }
                        }
                        else
                        {
                            var uri = new Uri(
                                serverHost.BaseAddress,
                                string.Create(CultureInfo.InvariantCulture, $"/api/assets/file?id=w05-asset-{itemOrdinal}&size={assetSizeBytes}&seed=11"));
                            var spec = new RequestSpec("GET", uri, "w05-asset", responseMode: ResponseMode.Stream, retryPolicy: RetryPolicy.None);
                            await using var resp = await executor.ExecuteAsync(spec, reqCtx, ct).ConfigureAwait(false);
                            var expectedSha = resp.Metadata.TryGetHeader("X-Content-Sha256");
                            var stream = ((StreamingResponseBody)resp.Body).Stream;

                            using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                            var chunk = ArrayPool<byte>.Shared.Rent(16_384);
                            long bytesRead = 0;
                            try
                            {
                                while (true)
                                {
                                    var read = await stream.ReadAsync(chunk.AsMemory(0, 16_384), ct).ConfigureAwait(false);
                                    if (read == 0)
                                    {
                                        break;
                                    }

                                    hasher.AppendData(chunk, 0, read);
                                    bytesRead += read;
                                }
                            }
                            finally
                            {
                                ArrayPool<byte>.Shared.Return(chunk);
                            }

                            var actualSha = Convert.ToHexStringLower(hasher.GetHashAndReset());
                            if (resp.StatusCode == 200 &&
                                bytesRead == assetSizeBytes &&
                                string.Equals(actualSha, expectedSha, StringComparison.OrdinalIgnoreCase))
                            {
                                Interlocked.Increment(ref goldenValid);
                            }
                        }

                        Interlocked.Increment(ref completed);
                    }
                    finally
                    {
                        Interlocked.Add(ref liveBufferedBytes, -budgetBytes);
                    }
                }
            }, ct);
        }

        await Task.WhenAll(workers).ConfigureAwait(false);
        var elapsedSec = Math.Max(Stopwatch.GetElapsedTime(startTs).TotalSeconds, 1e-6);

        var jsonFullArr = jsonFullLatencies.ToArray();
        Array.Sort(jsonFullArr);
        var jsonFullP99 = jsonFullArr.Length > 0 ? Math.Round(ScenarioRunner.Percentile(jsonFullArr, 0.99), 3) : 0.0;

        var jsonExecArr = jsonExecLatencies.ToArray();
        Array.Sort(jsonExecArr);
        var jsonExecP99 = jsonExecArr.Length > 0 ? Math.Round(ScenarioRunner.Percentile(jsonExecArr, 0.99), 3) : 0.0;

        if (completed != totalExpected)
        {
            throw new InvalidOperationException($"W05 expected {totalExpected} completed tasks, got {completed}.");
        }

        return (
            jsonFullP99,
            jsonExecP99,
            Math.Round(completed / elapsedSec, 2),
            Volatile.Read(ref peakBufferedBytes),
            Volatile.Read(ref backpressureEvents),
            goldenValid,
            completed);
    }

    public static async Task<W08IncrementalScenarioResult> RunW08IncrementalAsync(
        WorkloadServerProcessHost serverHost,
        int trialCount,
        CancellationToken ct = default)
    {
        const int cohortSize = 100;

        // Warmup with 20 SKUs
        _ = await RunSingleW08TrialAsync(0, 20, serverHost, ct).ConfigureAwait(false);

        var seedSpeeds = new double[trialCount];
        var zeroSpeeds = new double[trialCount];
        var tenSpeeds = new double[trialCount];

        IncrementalPassStats lastSeed = null!;
        IncrementalPassStats lastZero = null!;
        IncrementalPassStats lastTen = null!;

        for (var t = 0; t < trialCount; t++)
        {
            var (seed, zero, ten) = await RunSingleW08TrialAsync(t + 1, cohortSize, serverHost, ct).ConfigureAwait(false);
            seedSpeeds[t] = seed.MedianChecksPerSec;
            zeroSpeeds[t] = zero.MedianChecksPerSec;
            tenSpeeds[t] = ten.MedianChecksPerSec;
            lastSeed = seed;
            lastZero = zero;
            lastTen = ten;

            // Strict P16 invariant check on every trial!
            if (zero.Http304Count != cohortSize ||
                zero.TotalBodyBytesDownloaded != 0 ||
                zero.HistoryVersionsCreated != 0 ||
                zero.ChangedEventsEmitted != 0)
            {
                throw new InvalidOperationException(
                    $"P16 0%-change violation on trial {t + 1}: 304={zero.Http304Count}, bytes={zero.TotalBodyBytesDownloaded}, hist={zero.HistoryVersionsCreated}, events={zero.ChangedEventsEmitted}.");
            }

            var expectedChanged = cohortSize / 10;
            if (ten.Http304Count != cohortSize - expectedChanged ||
                ten.Http200Count != expectedChanged ||
                ten.HistoryVersionsCreated != expectedChanged ||
                ten.ChangedEventsEmitted != expectedChanged)
            {
                throw new InvalidOperationException(
                    $"P16 10%-change violation on trial {t + 1}: 304={ten.Http304Count}, 200={ten.Http200Count}, hist={ten.HistoryVersionsCreated}, events={ten.ChangedEventsEmitted}.");
            }
        }

        var zeroSavedPct = lastSeed.TotalBodyBytesDownloaded > 0
            ? Math.Round((1.0 - ((double)lastZero.TotalBodyBytesDownloaded / lastSeed.TotalBodyBytesDownloaded)) * 100.0, 2)
            : 0.0;
        var tenSavedPct = lastSeed.TotalBodyBytesDownloaded > 0
            ? Math.Round((1.0 - ((double)lastTen.TotalBodyBytesDownloaded / lastSeed.TotalBodyBytesDownloaded)) * 100.0, 2)
            : 0.0;

        return new W08IncrementalScenarioResult(
            ScenarioId: "W08_Incremental_ZeroVsTenPercentChange",
            SpecRef: "W08,P16",
            TrialCount: trialCount,
            CohortSize: cohortSize,
            SeedPass: lastSeed with { MedianChecksPerSec = Math.Round(ScenarioRunner.Median(seedSpeeds), 2) },
            ZeroPercentChangePass: lastZero with { MedianChecksPerSec = Math.Round(ScenarioRunner.Median(zeroSpeeds), 2) },
            TenPercentChangePass: lastTen with { MedianChecksPerSec = Math.Round(ScenarioRunner.Median(tenSpeeds), 2) },
            ZeroChangeBodyBytesSavedPct: zeroSavedPct,
            TenPercentChangeBodyBytesSavedPct: tenSavedPct,
            P16ZeroChangeInvariantPassed: true);
    }

    private static async Task<(IncrementalPassStats Seed, IncrementalPassStats ZeroChange, IncrementalPassStats TenPercentChange)>
        RunSingleW08TrialAsync(
            int trialIndex,
            int cohortSize,
            WorkloadServerProcessHost serverHost,
            CancellationToken ct)
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-w08-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        var dbPath = Path.Combine(tempDir, "w08-incremental.db");

        try
        {
            var tenantId = new TenantId("bench-tenant");
            var solutionId = new SolutionId("bench-solution");
            var spiderId = new SpiderId("bench.w08");
            var runId = new RunId(string.Create(CultureInfo.InvariantCulture, $"w08-run-{trialIndex}"));
            var policy = new RefreshGroupPolicy(
                groupId: "product-prices",
                tenantId: tenantId,
                sourceId: "w08-source",
                minRefreshInterval: TimeSpan.FromMinutes(1),
                baseRefreshInterval: TimeSpan.FromMinutes(5),
                maxRefreshInterval: TimeSpan.FromHours(1));

            using var frontierStore = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(dbPath));
            await frontierStore.MigrateAsync(ct).ConfigureAwait(false);
            var incStore = frontierStore.CreateIncrementalStateStore();
            var incEngine = new FourLayerIncrementalEngine(incStore);

            using var transport = new StandardHttpTransport(new HttpTransportOptions
            {
                SsrfPolicy = SsrfPolicy.ForLocalTestServer(serverHost.Port),
                MaxConnectionsPerServer = 32,
            });
            var governor = new LocalBaselineResourceGovernor(
            [
                new ResourcePolicy(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, ResourceKind.RequestConcurrency, limit: 32),
            ]);
            var sessionStore = new InMemorySessionStore();
            using var observer = new ExecutionObserverDispatcher(
                new RuntimeObservabilityOptions { EnableObservability = false },
                logger: NullLogger<ExecutionObserverDispatcher>.Instance);
            var executor = new FixedRequestExecutor([transport], governor, sessionStore, observer);

            var trialPrefix = $"T{trialIndex}-{Guid.NewGuid().ToString("N")[..6]}";
            var skus = new string[cohortSize];
            for (var i = 0; i < cohortSize; i++)
            {
                skus[i] = string.Create(CultureInfo.InvariantCulture, $"INC-{trialPrefix}-{i:D4}");
            }

            async Task<IncrementalPassStats> ExecutePassAsync(string passName)
            {
                var http200 = 0;
                var http304 = 0;
                long bodyBytes = 0;
                long histCreated = 0;
                long eventsEmitted = 0;

                var startTs = Stopwatch.GetTimestamp();
                for (var i = 0; i < cohortSize; i++)
                {
                    var sku = skus[i];
                    var uri = new Uri(serverHost.BaseAddress, $"/api/incremental/product/{sku}");
                    var validatorKey = new RequestValidatorKey(tenantId, "w08-source", "anon", "accept-encoding", uri.AbsoluteUri);

                    var cond = await incEngine.BuildConditionalHeadersAsync(validatorKey, "parser-v1", currentSchemaVersion: 1, ct).ConfigureAwait(false);
                    var headers = new List<KeyValuePair<string, string>>(1);
                    if (!string.IsNullOrWhiteSpace(cond.IfNoneMatch))
                    {
                        headers.Add(new KeyValuePair<string, string>("If-None-Match", cond.IfNoneMatch));
                    }

                    var reqSpec = new RequestSpec("GET", uri, "w08-source", headers: headers, responseMode: ResponseMode.Buffer, retryPolicy: RetryPolicy.None);
                    var reqCtx = new RequestExecutionContext(runId, new GlobalTaskId(i + 1L), AttemptEpoch.Initial, tenantId, solutionId, spiderId, "1.0.0");

                    await using var resp = await executor.ExecuteAsync(reqSpec, reqCtx, ct).ConfigureAwait(false);
                    if (resp.StatusCode == 304)
                    {
                        http304++;
                        var outcome = await incEngine.ProcessResponseAsync(
                            new IncrementalResponseInput(
                                policy: policy,
                                validatorKey: validatorKey,
                                entityType: "product",
                                entityKey: sku,
                                parserVersion: "parser-v1",
                                schemaVersion: 1,
                                httpStatusCode: 304,
                                responseETag: resp.Metadata.ETag,
                                responseLastModified: resp.Metadata.LastModified,
                                runId: runId,
                                taskId: new GlobalTaskId(i + 1L)),
                            ct).ConfigureAwait(false);

                        bodyBytes += outcome.BodyBytesDownloaded;
                        if (outcome.BusinessOutcome?.HistoryVersionCreated.HasValue == true)
                        {
                            histCreated++;
                        }

                        if (outcome.BusinessOutcome?.ChangedEventEmitted == true)
                        {
                            eventsEmitted++;
                        }
                    }
                    else if (resp.StatusCode == 200)
                    {
                        http200++;
                        var buffered = (BufferedResponseBody)resp.Body;
                        using var bodyStream = new MemoryStream(buffered.Payload.ToArray(), writable: false);
                        var outcome = await incEngine.ProcessResponseAsync(
                            new IncrementalResponseInput(
                                policy: policy,
                                validatorKey: validatorKey,
                                entityType: "product",
                                entityKey: sku,
                                parserVersion: "parser-v1",
                                schemaVersion: 1,
                                httpStatusCode: 200,
                                responseBodyStream: bodyStream,
                                responseETag: resp.Metadata.ETag,
                                responseLastModified: resp.Metadata.LastModified,
                                cachedPayloadRef: $"cache://w08/{sku}",
                                parseBusinessPayloadAsync: async (stream, token) =>
                                {
                                    var prod = await JsonSerializer.DeserializeAsync(stream, E2eJsonContext.Default.E2eIncrementalProduct, token).ConfigureAwait(false)
                                        ?? throw new InvalidOperationException("Failed to deserialize incremental product.");
                                    var canonical = JsonSerializer.Serialize(prod, E2eJsonContext.Default.E2eIncrementalProduct);
                                    var hash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
                                    return new ParsedBusinessPayload(hash, canonical);
                                },
                                buildChangedEvent: parsed => new OutboxMessage(
                                    EventId: new EventId($"evt-{sku}-{Guid.NewGuid():N}"),
                                    Topic: "crawler.incremental.product",
                                    EventType: "product.changed",
                                    PayloadUtf8: Encoding.UTF8.GetBytes(parsed.CanonicalPayloadJson),
                                    PartitionKey: sku,
                                    CreatedAtUtc: DateTimeOffset.UtcNow,
                                    DeliveryAttempts: 0),
                                runId: runId,
                                taskId: new GlobalTaskId(i + 1L)),
                            ct).ConfigureAwait(false);

                        bodyBytes += outcome.BodyBytesDownloaded;
                        if (outcome.BusinessOutcome?.HistoryVersionCreated.HasValue == true)
                        {
                            histCreated++;
                        }

                        if (outcome.BusinessOutcome?.ChangedEventEmitted == true)
                        {
                            eventsEmitted++;
                        }
                    }
                    else
                    {
                        throw new InvalidOperationException($"W08 unexpected HTTP status {resp.StatusCode} for '{sku}'.");
                    }
                }

                var elapsedSec = Math.Max(Stopwatch.GetElapsedTime(startTs).TotalSeconds, 1e-6);
                return new IncrementalPassStats(
                    PassName: passName,
                    CohortSize: cohortSize,
                    Http200Count: http200,
                    Http304Count: http304,
                    TotalBodyBytesDownloaded: bodyBytes,
                    HistoryVersionsCreated: histCreated,
                    ChangedEventsEmitted: eventsEmitted,
                    MedianChecksPerSec: Math.Round(cohortSize / elapsedSec, 2));
            }

            // Pass 1: Seed
            var seedPass = await ExecutePassAsync("seed_100pct").ConfigureAwait(false);

            // Pass 2: 0% Change
            var zeroPass = await ExecutePassAsync("incremental_0pct_change").ConfigureAwait(false);

            // Mutate exactly 10% of SKUs on separate-process WorkloadServer
            using (var mutClient = new HttpClient { BaseAddress = serverHost.BaseAddress })
            {
                var mutateCount = cohortSize / 10;
                for (var m = 0; m < mutateCount; m++)
                {
                    using var postResp = await mutClient.PostAsync(
                        string.Create(CultureInfo.InvariantCulture, $"/api/incremental/product/{skus[m]}/price?price={29.95m + m:F2}"),
                        content: null,
                        ct).ConfigureAwait(false);
                    postResp.EnsureSuccessStatusCode();
                }
            }

            // Pass 3: 10% Change
            var tenPass = await ExecutePassAsync("incremental_10pct_change").ConfigureAwait(false);

            return (seedPass, zeroPass, tenPass);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteDirectory(tempDir);
        }
    }

    public static async Task<W13W14FourLayoutsScenarioResult> RunW13W14FourLayoutsAsync(
        int trialCount,
        CancellationToken ct = default)
    {
        const int taskCount = 10_000;
        var tenantId = new TenantId("bench-tenant");
        var spiderId = new SpiderId("bench.w14");
        var partitionId = new PartitionId(0);
        const string dedupScope = "w14-scope";
        const string authScope = "default";
        const string sourceId = "catalog-main";
        const string handlerId = "ParseProductAsync";
        const string versionHash = "sha256-w14-v1";

        var template = new TemplateBlockDefinition(
            tenantId: tenantId,
            sourceId: sourceId,
            method: "GET",
            uriTemplate: "https://catalog.example.test/api/html/product/{sku}",
            parameterNames: ["sku"],
            handlerId: handlerId,
            taskKind: TaskKind.HandlerRequest,
            spiderId: spiderId,
            spiderVersionHash: versionHash,
            authScope: authScope,
            businessKeyTemplate: "SKU-{sku}");

        // Dataset A: 10,000 contiguous SKU tasks [100001..110000] supporting ALL FOUR layouts with 100% bit-identical decode equivalence.
        var contiguousRange = new RangeBlockDefinition(100_001L, 100_000L + taskCount, step: 1L, snapshotVersion: "snap-2026-12", template: template);
        var contiguousSpecs = new TaskSpec[taskCount];
        var contiguousRows = new TemplateParameterRow[taskCount];
        var contiguousKeys = new DedupKey[taskCount];
        long explicitRawJsonBytes = 0;

        for (var i = 0; i < taskCount; i++)
        {
            var skuNum = 100_001L + i;
            var decoded = RangeBlockCodec.DecodeOrdinal(contiguousRange, i, dedupScope);
            contiguousSpecs[i] = decoded.Spec;
            contiguousKeys[i] = decoded.CanonicalKey;
            contiguousRows[i] = new TemplateParameterRow(TemplateParameterValue.FromInt64(skuNum));
            explicitRawJsonBytes += JsonSerializer.SerializeToUtf8Bytes(decoded.Spec).Length;
        }

        // Dataset B: 10,000 non-contiguous random 64-bit SKU tasks (W13 real random SKU distribution).
        var rng = new Random(20261218);
        var randomSpecs = new TaskSpec[taskCount];
        var randomRows = new TemplateParameterRow[taskCount];
        var randomKeys = new DedupKey[taskCount];
        long randomRawJsonBytes = 0;
        var seenSkus = new HashSet<long>(taskCount);

        for (var i = 0; i < taskCount; i++)
        {
            long skuVal;
            do
            {
                skuVal = rng.NextInt64(1_000_000_000L, 9_999_999_999L);
            }
            while (!seenSkus.Add(skuVal));

            var row = new TemplateParameterRow(TemplateParameterValue.FromInt64(skuVal));
            randomRows[i] = row;
            ReadOnlySpan<TemplateParameterValue> vals = [TemplateParameterValue.FromInt64(skuVal)];
            var decoded = TemplateBlockCodec.MaterializeTask(template, i, vals, dedupScope);
            randomSpecs[i] = decoded.Spec;
            randomKeys[i] = decoded.CanonicalKey;
            randomRawJsonBytes += JsonSerializer.SerializeToUtf8Bytes(decoded.Spec).Length;
        }

        // Run 5 trials for each layout (write + full 10,000-ordinal decode + exact byte breakdown).
        var contiguousResults = new List<LayoutFootprintSummary>(4)
        {
            await MeasureExplicitJsonSegmentAsync("ExplicitTask_Json", "contiguous_10k", partitionId, tenantId, dedupScope, authScope, contiguousSpecs, contiguousKeys, explicitRawJsonBytes, trialCount, ct).ConfigureAwait(false),
            await MeasurePackedSpecSegmentAsync("PackedSpecBlock", "contiguous_10k", partitionId, tenantId, dedupScope, authScope, contiguousSpecs, contiguousKeys, explicitRawJsonBytes, trialCount, ct).ConfigureAwait(false),
            await MeasureTemplateSegmentAsync("TemplateBlock", "contiguous_10k", partitionId, dedupScope, template, contiguousRows, contiguousKeys, explicitRawJsonBytes, trialCount, ct).ConfigureAwait(false),
            await MeasureRangeSegmentAsync("RangeBlock", "contiguous_10k", partitionId, dedupScope, contiguousRange, contiguousKeys, explicitRawJsonBytes, trialCount, ct).ConfigureAwait(false),
        };

        var randomResults = new List<LayoutFootprintSummary>(3)
        {
            await MeasureExplicitJsonSegmentAsync("ExplicitTask_Json", "random_10k", partitionId, tenantId, dedupScope, authScope, randomSpecs, randomKeys, randomRawJsonBytes, trialCount, ct).ConfigureAwait(false),
            await MeasurePackedSpecSegmentAsync("PackedSpecBlock", "random_10k", partitionId, tenantId, dedupScope, authScope, randomSpecs, randomKeys, randomRawJsonBytes, trialCount, ct).ConfigureAwait(false),
            await MeasureTemplateSegmentAsync("TemplateBlock", "random_10k", partitionId, dedupScope, template, randomRows, randomKeys, randomRawJsonBytes, trialCount, ct).ConfigureAwait(false),
        };

        var allVerified = contiguousResults.Concat(randomResults).All(static r => r.ExactByteSumVerified && r.GoldenDecodeIdentityVerified);
        if (!allVerified)
        {
            throw new InvalidOperationException("W13/W14 four-layout golden identity or physical byte accounting failed.");
        }

        return new W13W14FourLayoutsScenarioResult(
            ScenarioId: "W13_W14_FourLayoutsFootprint",
            SpecRef: "W13,W14,§7.4",
            TrialCount: trialCount,
            TaskCount: taskCount,
            ExplicitRawJsonPayloadBytes: explicitRawJsonBytes,
            ContiguousSkuLayouts: contiguousResults,
            RandomSkuLayouts: randomResults,
            AllGoldenIdentitiesVerified: allVerified);
    }

    private static async Task<LayoutFootprintSummary> MeasureExplicitJsonSegmentAsync(
        string layoutName,
        string datasetKind,
        PartitionId partitionId,
        TenantId tenantId,
        string dedupScope,
        string authScope,
        TaskSpec[] specs,
        DedupKey[] goldenKeys,
        long explicitBaselineBytes,
        int trialCount,
        CancellationToken ct)
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-seg-exp-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = tempDir });
            var writeMs = new double[trialCount];
            var decodeMs = new double[trialCount];
            LayoutFootprintSummary? lastSummary = null;

            for (var t = 0; t < trialCount; t++)
            {
                var segId = $"seg-explicit-{t}";
                var wStart = Stopwatch.GetTimestamp();
                SegmentManifest manifest;
                using (var writer = new ColdSegmentWriter(
                    segStore,
                    partitionId,
                    segId,
                    TaskStorageLayout.ExplicitTask,
                    schemaHash: "explicit-json-v1",
                    options: new ColdSegmentWriterOptions { Codec = ColdSegmentCodec.None, IncludeColdFilter = true }))
                {
                    for (var i = 0; i < specs.Length; i++)
                    {
                        var jsonBytes = JsonSerializer.SerializeToUtf8Bytes(specs[i]);
                        var fk = BinaryFuseFilter.HashKey(goldenKeys[i].Fingerprint128);
                        await writer.AppendRecordAsync(jsonBytes, fk, ct).ConfigureAwait(false);
                    }

                    manifest = await writer.CompleteAndSealAsync(publishManifest: true, ct: ct).ConfigureAwait(false);
                }

                writeMs[t] = Stopwatch.GetElapsedTime(wStart).TotalMilliseconds;

                var dStart = Stopwatch.GetTimestamp();
                var reader = await ColdSegmentReader.OpenAsync(segStore, manifest, ct: ct).ConfigureAwait(false);
                var decoded = await reader.ReadRecordRangeAsync(0, specs.Length, ct).ConfigureAwait(false);
                for (var i = 0; i < decoded.Count; i++)
                {
                    var spec = JsonSerializer.Deserialize<TaskSpec>(decoded[i].Payload.Span)
                        ?? throw new InvalidOperationException("Failed decoding explicit JSON TaskSpec.");
                    var key = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, dedupScope, spec, authScope);
                    VerifyGoldenKeyMatch(goldenKeys[i], key, i, layoutName);
                }

                decodeMs[t] = Stopwatch.GetElapsedTime(dStart).TotalMilliseconds;
                lastSummary = BuildFootprintSummary(layoutName, datasetKind, specs.Length, reader, explicitBaselineBytes, writeMs, decodeMs);
            }

            return lastSummary! with
            {
                MedianWriteMs = Math.Round(ScenarioRunner.Median(writeMs), 2),
                MedianDecodeAllMs = Math.Round(ScenarioRunner.Median(decodeMs), 2),
            };
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    private static async Task<LayoutFootprintSummary> MeasurePackedSpecSegmentAsync(
        string layoutName,
        string datasetKind,
        PartitionId partitionId,
        TenantId tenantId,
        string dedupScope,
        string authScope,
        TaskSpec[] specs,
        DedupKey[] goldenKeys,
        long explicitBaselineBytes,
        int trialCount,
        CancellationToken ct)
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-seg-pack-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = tempDir });
            var writeMs = new double[trialCount];
            var decodeMs = new double[trialCount];
            LayoutFootprintSummary? lastSummary = null;

            for (var t = 0; t < trialCount; t++)
            {
                var segId = $"seg-packed-{t}";
                var wStart = Stopwatch.GetTimestamp();
                var sealedSeg = await PackedSpecBlockCodec.WriteSegmentAsync(
                    segStore,
                    partitionId,
                    segId,
                    tenantId,
                    dedupScope,
                    specs,
                    authorizationScope: authScope,
                    options: new ColdSegmentWriterOptions { Codec = ColdSegmentCodec.Brotli, IncludeColdFilter = true },
                    ct: ct).ConfigureAwait(false);
                writeMs[t] = Stopwatch.GetElapsedTime(wStart).TotalMilliseconds;

                var dStart = Stopwatch.GetTimestamp();
                var reader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest, ct: ct).ConfigureAwait(false);
                var decoded = await reader.ReadRecordRangeAsync(0, specs.Length, ct).ConfigureAwait(false);
                for (var i = 0; i < decoded.Count; i++)
                {
                    var task = PackedSpecBlockCodec.DecodeRecord(tenantId, dedupScope, i, decoded[i].Payload.Span, authScope);
                    VerifyGoldenKeyMatch(goldenKeys[i], task.CanonicalKey, i, layoutName);
                }

                decodeMs[t] = Stopwatch.GetElapsedTime(dStart).TotalMilliseconds;
                lastSummary = BuildFootprintSummary(layoutName, datasetKind, specs.Length, reader, explicitBaselineBytes, writeMs, decodeMs);
            }

            return lastSummary! with
            {
                MedianWriteMs = Math.Round(ScenarioRunner.Median(writeMs), 2),
                MedianDecodeAllMs = Math.Round(ScenarioRunner.Median(decodeMs), 2),
            };
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    private static async Task<LayoutFootprintSummary> MeasureTemplateSegmentAsync(
        string layoutName,
        string datasetKind,
        PartitionId partitionId,
        string dedupScope,
        TemplateBlockDefinition template,
        TemplateParameterRow[] rows,
        DedupKey[] goldenKeys,
        long explicitBaselineBytes,
        int trialCount,
        CancellationToken ct)
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-seg-tpl-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = tempDir });
            var writeMs = new double[trialCount];
            var decodeMs = new double[trialCount];
            LayoutFootprintSummary? lastSummary = null;

            for (var t = 0; t < trialCount; t++)
            {
                var segId = $"seg-template-{t}";
                var wStart = Stopwatch.GetTimestamp();
                var sealedSeg = await TemplateBlockCodec.WriteSegmentAsync(
                    segStore,
                    partitionId,
                    segId,
                    dedupScope,
                    template,
                    rows,
                    options: new ColdSegmentWriterOptions { Codec = ColdSegmentCodec.Brotli, IncludeColdFilter = true },
                    ct: ct).ConfigureAwait(false);
                writeMs[t] = Stopwatch.GetElapsedTime(wStart).TotalMilliseconds;

                var dStart = Stopwatch.GetTimestamp();
                var reader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest, ct: ct).ConfigureAwait(false);
                var parsedTemplate = TemplateBlockCodec.DeserializeTemplate(reader.Header.MetadataBytes.Span);
                var decoded = await reader.ReadRecordRangeAsync(0, rows.Length, ct).ConfigureAwait(false);
                for (var i = 0; i < decoded.Count; i++)
                {
                    var task = TemplateBlockCodec.DecodeRow(parsedTemplate, i, decoded[i].Payload.Span, dedupScope);
                    VerifyGoldenKeyMatch(goldenKeys[i], task.CanonicalKey, i, layoutName);
                }

                decodeMs[t] = Stopwatch.GetElapsedTime(dStart).TotalMilliseconds;
                lastSummary = BuildFootprintSummary(layoutName, datasetKind, rows.Length, reader, explicitBaselineBytes, writeMs, decodeMs);
            }

            return lastSummary! with
            {
                MedianWriteMs = Math.Round(ScenarioRunner.Median(writeMs), 2),
                MedianDecodeAllMs = Math.Round(ScenarioRunner.Median(decodeMs), 2),
            };
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    private static async Task<LayoutFootprintSummary> MeasureRangeSegmentAsync(
        string layoutName,
        string datasetKind,
        PartitionId partitionId,
        string dedupScope,
        RangeBlockDefinition rangeDef,
        DedupKey[] goldenKeys,
        long explicitBaselineBytes,
        int trialCount,
        CancellationToken ct)
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-v7-seg-rng-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = tempDir });
            var writeMs = new double[trialCount];
            var decodeMs = new double[trialCount];
            LayoutFootprintSummary? lastSummary = null;

            for (var t = 0; t < trialCount; t++)
            {
                var segId = $"seg-range-{t}";
                var wStart = Stopwatch.GetTimestamp();
                var sealedSeg = await RangeBlockCodec.WriteSegmentAsync(
                    segStore,
                    partitionId,
                    segId,
                    dedupScope,
                    rangeDef,
                    options: new ColdSegmentWriterOptions { Codec = ColdSegmentCodec.Brotli, IncludeColdFilter = true },
                    ct: ct).ConfigureAwait(false);
                writeMs[t] = Stopwatch.GetElapsedTime(wStart).TotalMilliseconds;

                var dStart = Stopwatch.GetTimestamp();
                var reader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest, ct: ct).ConfigureAwait(false);
                var parsedDef = RangeBlockCodec.DeserializeDefinition(reader.Header.MetadataBytes.Span);
                for (var i = 0; i < goldenKeys.Length; i++)
                {
                    var task = RangeBlockCodec.DecodeOrdinal(parsedDef, i, dedupScope);
                    VerifyGoldenKeyMatch(goldenKeys[i], task.CanonicalKey, i, layoutName);
                }

                decodeMs[t] = Stopwatch.GetElapsedTime(dStart).TotalMilliseconds;
                lastSummary = BuildFootprintSummary(layoutName, datasetKind, goldenKeys.Length, reader, explicitBaselineBytes, writeMs, decodeMs);
            }

            return lastSummary! with
            {
                MedianWriteMs = Math.Round(ScenarioRunner.Median(writeMs), 2),
                MedianDecodeAllMs = Math.Round(ScenarioRunner.Median(decodeMs), 2),
            };
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    private static LayoutFootprintSummary BuildFootprintSummary(
        string layoutName,
        string datasetKind,
        int taskCount,
        ColdSegmentReader reader,
        long explicitBaselineBytes,
        double[] writeMs,
        double[] decodeMs)
    {
        long headerBytes = reader.Header.HeaderTotalBytes;
        long pagesBytes = reader.Footer.PageIndexOffset - headerBytes;
        long sparseIndexBytes = reader.Footer.PageIndexLen;
        long coldFilterBytes = reader.Footer.FilterLen;
        long footerBytes = ColdSegmentFormat.FooterBytes;
        long totalBytes = reader.Manifest.TotalBytes;
        var sumExact = (headerBytes + pagesBytes + sparseIndexBytes + coldFilterBytes + footerBytes) == totalBytes;
        if (!sumExact)
        {
            throw new InvalidOperationException(
                $"Physical byte breakdown mismatch for {layoutName}: {headerBytes}+{pagesBytes}+{sparseIndexBytes}+{coldFilterBytes}+{footerBytes} != {totalBytes}.");
        }

        var reductionPct = explicitBaselineBytes > 0
            ? Math.Round((1.0 - ((double)totalBytes / explicitBaselineBytes)) * 100.0, 2)
            : 0.0;

        return new LayoutFootprintSummary(
            LayoutName: layoutName,
            DatasetKind: datasetKind,
            TaskCount: taskCount,
            HeaderBytes: headerBytes,
            PagesBytes: pagesBytes,
            SparseIndexBytes: sparseIndexBytes,
            ColdFilterBytes: coldFilterBytes,
            FooterBytes: footerBytes,
            TotalPhysicalSegmentBytes: totalBytes,
            ExactByteSumVerified: sumExact,
            BytesPerTask: Math.Round(totalBytes / (double)taskCount, 3),
            ReductionPctVsExplicitJson: reductionPct,
            MedianWriteMs: Math.Round(ScenarioRunner.Median(writeMs), 2),
            MedianDecodeAllMs: Math.Round(ScenarioRunner.Median(decodeMs), 2),
            GoldenDecodeIdentityVerified: true);
    }

    private static void VerifyGoldenKeyMatch(DedupKey expected, DedupKey actual, int ordinal, string layoutName)
    {
        if (expected.Fingerprint128 != actual.Fingerprint128 ||
            !expected.CanonicalKey.Span.SequenceEqual(actual.CanonicalKey.Span))
        {
            throw new InvalidOperationException(
                $"W14 golden decode mismatch for layout '{layoutName}' at ordinal {ordinal}.");
        }
    }

    private static void UpdateMax(ref long target, long candidate)
    {
        while (true)
        {
            var observed = Volatile.Read(ref target);
            if (candidate <= observed)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref target, candidate, observed) == observed)
            {
                return;
            }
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
}
