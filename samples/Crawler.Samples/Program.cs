using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Generated.Crawler_Samples;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Logging;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Http;
using Crawler.Transport.Http;
using Microsoft.Extensions.DependencyInjection;
using Serilog.Events;

namespace Crawler.Samples;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length == 1 && string.Equals(args[0], "--list", StringComparison.Ordinal))
        {
            Console.WriteLine("Crawler.Samples");
            return 0;
        }

        await using var server = await WorkloadServerApp.StartAsync(new WorkloadServerOptions
        {
            SuppressConsoleLogging = true,
        });

        var resultSink = new SampleResultSink();
        var services = new ServiceCollection();
        services.AddSingleton<IResultSink>(resultSink);

        services.AddCrawlerVerticalSlice(options =>
        {
            options.Logging = new CrawlerLoggingOptions
            {
                Provider = "Serilog",
                EnableConsole = false,
                MinimumLevel = LogEventLevel.Information,
                QueueCapacity = 1024,
                MaxEventBytes = 4096,
                MaxBufferedBytes = 4 * 1024 * 1024,
                FlushTimeoutMs = 2000,
            };

            options.Observability = new RuntimeObservabilityOptions
            {
                EnableObservability = true,
                EnableDetailedLogging = true,
                EnableTracing = true,
                EnableMetrics = true,
                WorkerId = "sample-worker-01",
                WorkerIncarnation = 1,
                Role = "all",
                PoolName = "sample",
            };

            options.HttpTransport = new HttpTransportOptions
            {
                SsrfPolicy = SsrfPolicy.ForLocalTestServer(server.Port),
            };

            options.RequestExecutor = new FixedRequestExecutorOptions
            {
                SourceBaseUris = new Dictionary<string, Uri>(StringComparer.Ordinal)
                {
                    [SampleEcommerceSpider.SourceId] = server.BaseAddress,
                },
            };

            options.InitialResourcePolicies =
            [
                new ResourcePolicy(ResourceScopeKind.Source, SampleEcommerceSpider.SourceId, ResourceKind.RequestConcurrency, limit: 4),
                new ResourcePolicy(ResourceScopeKind.Source, SampleEcommerceSpider.SourceId, ResourceKind.RequestRate, limit: 100, burstCapacity: 20, windowSeconds: 1),
            ];

            options.ConfigureSpiders = registry => GeneratedSpiderRegistry.Instance.Register(registry);
        });

        await using var provider = services.BuildServiceProvider();
        var engine = provider.GetRequiredService<TaskExecutionEngine>();
        var metrics = provider.GetRequiredService<RuntimeMetrics>();
        var logBridge = provider.GetRequiredService<BoundedLogEventBridge>();
        var spiderId = new SpiderId("sample.ecommerce");
        var versionHash = GeneratedSpiderRegistry.PackageSchemaHash;

        var runRequest = new RunExecutionRequest(
            RunId: new RunId("run-sample-001"),
            TenantId: new TenantId("tenant-sample"),
            SolutionId: new SolutionId("sol-ecommerce"),
            SpiderId: spiderId,
            SpiderVersionHash: versionHash,
            MaxTaskConcurrency: 2);

        var sessionId = new SessionId("sess-sample-001");
        var initialTasks = new[]
        {
            TaskSpecs.Operation(
                "ecommerce.flow",
                new SampleFlowInput("SKU-00042", "sample-scope", DownloadSizeBytes: 65536),
                businessKey: "SKU-00042",
                sourceId: SampleEcommerceSpider.SourceId,
                sessionId: sessionId),
            TaskSpecs.Offline(
                "ecommerce.offline",
                new SampleOfflineInput("  sku-offline-99  ", 123.456m, "usd"),
                businessKey: "SKU-OFFLINE-99"),
        };

        var summary = await engine.ExecuteRunAsync(runRequest, initialTasks);

        if (summary.FinalState != RunState.Succeeded || summary.TotalTasksExecuted != 3 || summary.SucceededTasks != 3)
        {
            Console.Error.WriteLine(
                $"Sample run failed: state={summary.FinalState}, total={summary.TotalTasksExecuted}, succeeded={summary.SucceededTasks}, failed={summary.FailedTasks}");
            foreach (var task in summary.Tasks)
            {
                Console.Error.WriteLine(
                    $"  Task {task.TaskId} ({task.Spec.OperationId ?? task.Spec.HandlerId}): {task.Outcome.OutcomeKind} [{task.Outcome.ErrorCategory}] {task.Outcome.ErrorMessage}");
            }

            return 1;
        }

        var physicalRequests = server.Telemetry.TotalPhysicalRequests;
        if (physicalRequests != 4 || metrics.TotalRequestsCompleted != 4)
        {
            Console.Error.WriteLine(
                $"Physical/runtime request mismatch: server={physicalRequests}, runtime={metrics.TotalRequestsCompleted}");
            return 1;
        }

        if (resultSink.Results.Count != 3)
        {
            Console.Error.WriteLine($"Expected 3 business results (Quote + Download + Offline), got {resultSink.Results.Count}");
            return 1;
        }

        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"Crawler.Samples vertical slice PASS: run={summary.RunId}, tasks={summary.SucceededTasks}/{summary.TotalTasksExecuted}, results={resultSink.Results.Count}, physicalHttp={physicalRequests}, runtimeMeterHttp={metrics.TotalRequestsCompleted}, logDrops={logBridge.DroppedEventCount}, wallMs={summary.WallDuration.TotalMilliseconds:F1}"));

        foreach (var r in resultSink.Results)
        {
            var payloadText = System.Text.Encoding.UTF8.GetString(r.PayloadUtf8.Span);
            using var doc = JsonDocument.Parse(payloadText);
            Console.WriteLine($"  Result [{r.ResultKey}] ({r.SchemaName}): {doc.RootElement.GetRawText()}");
        }

        return 0;
    }

    private sealed class SampleResultSink : IResultSink
    {
        private readonly ConcurrentQueue<ResultEmission> _results = new();

        public string SinkId => "sample-memory-sink";

        public IReadOnlyCollection<ResultEmission> Results => _results;

        public ValueTask WriteBatchAsync(RunId runId, IReadOnlyList<ResultEmission> results, CancellationToken ct = default)
        {
            for (var i = 0; i < results.Count; i++)
            {
                _results.Enqueue(results[i]);
            }

            return ValueTask.CompletedTask;
        }
    }
}
