using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Crawler.Benchmarks.EndToEnd;

/// <summary>
/// Deserialized synthetic catalog item matching WorkloadServer <c>/api/catalog</c>.
/// </summary>
public sealed record E2eCatalogItem(int Id, string Sku, string Title, decimal Price, string DetailPath);

/// <summary>
/// Deserialized synthetic catalog page matching WorkloadServer <c>/api/catalog</c>.
/// </summary>
public sealed record E2eCatalogPage(
    IReadOnlyList<E2eCatalogItem> Items,
    string? Cursor,
    string? NextCursor,
    int TotalItems);

/// <summary>
/// Deserialized incremental product payload matching WorkloadServer <c>/api/incremental/product/{sku}</c>.
/// </summary>
public sealed record E2eIncrementalProduct(string Sku, decimal Price, string Currency, int Revision);

[JsonSourceGenerationOptions(PropertyNameCaseInsensitive = true, PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(E2eCatalogPage))]
[JsonSerializable(typeof(E2eCatalogItem))]
[JsonSerializable(typeof(E2eIncrementalProduct))]
internal sealed partial class E2eJsonContext : JsonSerializerContext;

internal sealed record E2eEnvironmentMetadata(
    string Environment,
    string Topology,
    string Machine,
    string Cpu,
    int Cores,
    long TotalRamMiB,
    string Os,
    string OsArchitecture,
    string DotnetSdk,
    string DotnetRuntime,
    string BuildConfiguration,
    string GcMode,
    string CommitSha,
    string CommitShortSha,
    DateTimeOffset TimestampUtc,
    int ClientProcessId,
    int WorkloadServerProcessId,
    string WorkloadServerEndpoint,
    string Disclaimer);

internal sealed record E2eTrialMetrics(
    int TrialIndex,
    int EffectiveResults,
    double ElapsedSeconds,
    double EffectiveResultsPerSec,
    double ClientCpuMsPerResult,
    double ServerCpuMsPerResult,
    double AllocBytesPerResult,
    double ClientWorkingSetMiB,
    double ServerWorkingSetMiB,
    double P50Ms,
    double P95Ms,
    double P99Ms);

internal sealed record HttpModeResult(
    string Mode,
    int Concurrency,
    int RequestsPerTrial,
    int TrialCount,
    double MedianEffectiveResultsPerSec,
    double MinEffectiveResultsPerSec,
    double MaxEffectiveResultsPerSec,
    double MedianClientCpuMsPerResult,
    double MedianServerCpuMsPerResult,
    double MedianAllocBytesPerResult,
    double MedianClientWorkingSetMiB,
    double MedianServerWorkingSetMiB,
    double MedianP50Ms,
    double MedianP95Ms,
    double MedianP99Ms,
    long? DroppedLogEvents,
    long? DeliveredLogEvents,
    long? PeakLogBufferedBytes,
    double? MedianLogDiskBytesPerSec,
    IReadOnlyList<E2eTrialMetrics> Trials);

internal sealed record P10AndD11ScenarioResult(
    string ScenarioId,
    string SpecRef,
    int Concurrency,
    int RequestsPerTrial,
    int TrialCount,
    IReadOnlyList<HttpModeResult> Modes,
    double P10ThroughputRatioVsBare,
    double P10CpuOverheadPctVsBare,
    double D11ObserverCpuOverheadPct,
    double D11ObserverP99DeltaPct,
    double D11SerilogThroughputRatioVsObserverOff,
    bool AllGoldenVerified);

internal sealed record W01SqliteWalScenarioResult(
    string ScenarioId,
    string SpecRef,
    int TasksPerTrial,
    int Concurrency,
    int TrialCount,
    double MedianEffectivePersistedResultsPerSec,
    double MinEffectivePersistedResultsPerSec,
    double MaxEffectivePersistedResultsPerSec,
    double MedianClientCpuMsPerResult,
    double MedianAllocBytesPerResult,
    double MedianP50Ms,
    double MedianP95Ms,
    double MedianP99Ms,
    long MedianSqliteDiskBytes,
    int TotalLostTasks,
    int TotalDuplicateResults,
    bool AllTrialsFinalizedSucceeded,
    IReadOnlyList<E2eTrialMetrics> Trials);

internal sealed record W05MixedFairnessScenarioResult(
    string ScenarioId,
    string SpecRef,
    int TrialCount,
    int TotalTasksPerTrial,
    int JsonCountPerTrial,
    int HtmlCountPerTrial,
    int AssetCountPerTrial,
    int AssetSizeBytes,
    long ConfiguredBufferedBytesCap,
    long PeakObservedBufferedBytes,
    bool PeakBufferedBytesWithinCap,
    long BufferedBytesBackpressureEvents,
    bool BackpressureTriggered,
    double JsonOnlyMedianP99Ms,
    double JsonMixedMedianP99Ms,
    double JsonP99RatioVsJsonOnly,
    double JsonOnlyExecMedianP99Ms,
    double JsonMixedExecMedianP99Ms,
    double JsonExecP99RatioVsJsonOnly,
    double MedianMixedEffectiveResultsPerSec,
    int TotalGoldenValidCount,
    int TotalCompletedCount,
    double GoldenValidRate);

internal sealed record IncrementalPassStats(
    string PassName,
    int CohortSize,
    int Http200Count,
    int Http304Count,
    long TotalBodyBytesDownloaded,
    long HistoryVersionsCreated,
    long ChangedEventsEmitted,
    double MedianChecksPerSec);

internal sealed record W08IncrementalScenarioResult(
    string ScenarioId,
    string SpecRef,
    int TrialCount,
    int CohortSize,
    IncrementalPassStats SeedPass,
    IncrementalPassStats ZeroPercentChangePass,
    IncrementalPassStats TenPercentChangePass,
    double ZeroChangeBodyBytesSavedPct,
    double TenPercentChangeBodyBytesSavedPct,
    bool P16ZeroChangeInvariantPassed);

internal sealed record LayoutFootprintSummary(
    string LayoutName,
    string DatasetKind,
    int TaskCount,
    long HeaderBytes,
    long PagesBytes,
    long SparseIndexBytes,
    long ColdFilterBytes,
    long FooterBytes,
    long TotalPhysicalSegmentBytes,
    bool ExactByteSumVerified,
    double BytesPerTask,
    double ReductionPctVsExplicitJson,
    double MedianWriteMs,
    double MedianDecodeAllMs,
    bool GoldenDecodeIdentityVerified);

internal sealed record W13W14FourLayoutsScenarioResult(
    string ScenarioId,
    string SpecRef,
    int TrialCount,
    int TaskCount,
    long ExplicitRawJsonPayloadBytes,
    IReadOnlyList<LayoutFootprintSummary> ContiguousSkuLayouts,
    IReadOnlyList<LayoutFootprintSummary> RandomSkuLayouts,
    bool AllGoldenIdentitiesVerified);

internal sealed record E2eBenchmarkReport(
    E2eEnvironmentMetadata Environment,
    P10AndD11ScenarioResult? P10AndD11,
    W01SqliteWalScenarioResult? W01LocalSqliteWal,
    W05MixedFairnessScenarioResult? W05MixedFairness,
    W08IncrementalScenarioResult? W08Incremental,
    W13W14FourLayoutsScenarioResult? W13W14FourLayouts);

internal static class ScenarioRunner
{
    public const int DefaultTrialCount = 5;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static async Task<int> RunAllAsync(
        string outputDirectory,
        string? scenarioFilter = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
        var fullOutDir = Path.GetFullPath(outputDirectory);
        Directory.CreateDirectory(fullOutDir);

        await using var serverHost = await WorkloadServerProcessHost.StartAsync(ct).ConfigureAwait(false);
        var env = CollectEnvironmentMetadata(serverHost);

        Console.WriteLine($"[Crawler.Benchmarks.EndToEnd] Environment={env.Environment}, Topology={env.Topology}");
        Console.WriteLine($"[Crawler.Benchmarks.EndToEnd] CPU={env.Cpu}, Cores={env.Cores}, RAM={env.TotalRamMiB} MiB, SDK={env.DotnetSdk}, GC={env.GcMode}, Commit={env.CommitShortSha}");
        Console.WriteLine($"[Crawler.Benchmarks.EndToEnd] Separate WorkloadServer PID={serverHost.ProcessId} listening at {serverHost.BaseAddress}");

        P10AndD11ScenarioResult? p10D11 = null;
        W01SqliteWalScenarioResult? w01 = null;
        W05MixedFairnessScenarioResult? w05 = null;
        W08IncrementalScenarioResult? w08 = null;
        W13W14FourLayoutsScenarioResult? w13w14 = null;

        if (ShouldRun(scenarioFilter, "P10_W18_D11_HttpAndObservability"))
        {
            Console.WriteLine("\n==> Running Scenario 1/5: P10_W18_D11_HttpAndObservability ...");
            p10D11 = await P10AndD11Benchmarks.RunAsync(serverHost, DefaultTrialCount, ct).ConfigureAwait(false);
            PrintP10D11Summary(p10D11);
        }

        if (ShouldRun(scenarioFilter, "W01_Local_DurableSqliteWal"))
        {
            Console.WriteLine("\n==> Running Scenario 2/5: W01_Local_DurableSqliteWal ...");
            w01 = await W01W05W08W14Benchmarks.RunW01SqliteWalAsync(serverHost, DefaultTrialCount, ct).ConfigureAwait(false);
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"    W01 SQLite WAL: median={w01.MedianEffectivePersistedResultsPerSec:N1} persisted results/s, p50={w01.MedianP50Ms:F2}ms, p95={w01.MedianP95Ms:F2}ms, p99={w01.MedianP99Ms:F2}ms, lost={w01.TotalLostTasks}, dup={w01.TotalDuplicateResults}, disk={w01.MedianSqliteDiskBytes:N0} B"));
        }

        if (ShouldRun(scenarioFilter, "W05_Mixed_FairnessAndByteBudget"))
        {
            Console.WriteLine("\n==> Running Scenario 3/5: W05_Mixed_FairnessAndByteBudget ...");
            w05 = await W01W05W08W14Benchmarks.RunW05MixedFairnessAsync(serverHost, DefaultTrialCount, ct).ConfigureAwait(false);
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"    W05 Mixed: jsonFullP99={w05.JsonOnlyMedianP99Ms:F2}ms->{w05.JsonMixedMedianP99Ms:F2}ms ({w05.JsonP99RatioVsJsonOnly:F2}x), jsonExecP99={w05.JsonOnlyExecMedianP99Ms:F2}ms->{w05.JsonMixedExecMedianP99Ms:F2}ms ({w05.JsonExecP99RatioVsJsonOnly:F2}x), peakBuffered={w05.PeakObservedBufferedBytes:N0}/{w05.ConfiguredBufferedBytesCap:N0} B, backpressureEvents={w05.BufferedBytesBackpressureEvents}, golden={w05.GoldenValidRate:P1}"));
        }

        if (ShouldRun(scenarioFilter, "W08_Incremental_ZeroVsTenPercentChange"))
        {
            Console.WriteLine("\n==> Running Scenario 4/5: W08_Incremental_ZeroVsTenPercentChange ...");
            w08 = await W01W05W08W14Benchmarks.RunW08IncrementalAsync(serverHost, DefaultTrialCount, ct).ConfigureAwait(false);
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"    W08 Incremental: 0%-change bodyBytes={w08.ZeroPercentChangePass.TotalBodyBytesDownloaded}, hist={w08.ZeroPercentChangePass.HistoryVersionsCreated}, events={w08.ZeroPercentChangePass.ChangedEventsEmitted} ({w08.ZeroChangeBodyBytesSavedPct:F1}% saved); 10%-change bodyBytes={w08.TenPercentChangePass.TotalBodyBytesDownloaded} ({w08.TenPercentChangeBodyBytesSavedPct:F1}% saved), hist={w08.TenPercentChangePass.HistoryVersionsCreated}, events={w08.TenPercentChangePass.ChangedEventsEmitted}"));
        }

        if (ShouldRun(scenarioFilter, "W13_W14_FourLayoutsFootprint"))
        {
            Console.WriteLine("\n==> Running Scenario 5/5: W13_W14_FourLayoutsFootprint ...");
            w13w14 = await W01W05W08W14Benchmarks.RunW13W14FourLayoutsAsync(DefaultTrialCount, ct).ConfigureAwait(false);
            PrintW13W14Summary(w13w14);
        }

        var report = new E2eBenchmarkReport(env, p10D11, w01, w05, w08, w13w14);
        var jsonPath = Path.Combine(fullOutDir, "e2e-summary.json");
        var csvPath = Path.Combine(fullOutDir, "e2e-summary.csv");

        await File.WriteAllTextAsync(jsonPath, JsonSerializer.Serialize(report, JsonOptions), Encoding.UTF8, ct).ConfigureAwait(false);
        await File.WriteAllTextAsync(csvPath, BuildCsv(report), Encoding.UTF8, ct).ConfigureAwait(false);

        Console.WriteLine();
        Console.WriteLine($"[Crawler.Benchmarks.EndToEnd] Wrote raw summary JSON: {jsonPath}");
        Console.WriteLine($"[Crawler.Benchmarks.EndToEnd] Wrote raw summary CSV : {csvPath}");
        return 0;
    }

    public static double Median(ReadOnlySpan<double> values)
    {
        if (values.IsEmpty)
        {
            return 0.0;
        }

        var copy = values.ToArray();
        Array.Sort(copy);
        return copy[copy.Length / 2];
    }

    public static long Median(ReadOnlySpan<long> values)
    {
        if (values.IsEmpty)
        {
            return 0L;
        }

        var copy = values.ToArray();
        Array.Sort(copy);
        return copy[copy.Length / 2];
    }

    public static double Percentile(double[] sortedValues, double p)
    {
        if (sortedValues.Length == 0)
        {
            return 0.0;
        }

        var idx = (int)Math.Ceiling(p * sortedValues.Length) - 1;
        return sortedValues[Math.Clamp(idx, 0, sortedValues.Length - 1)];
    }

    private static bool ShouldRun(string? filter, string scenarioId) =>
        string.IsNullOrWhiteSpace(filter) ||
        scenarioId.Contains(filter, StringComparison.OrdinalIgnoreCase);

    private static void PrintP10D11Summary(P10AndD11ScenarioResult res)
    {
        Console.WriteLine($"    {"Mode",-44} {"Results/s",11} {"CPU ms/r",10} {"Alloc B/r",11} {"p50 ms",8} {"p95 ms",8} {"p99 ms",8}");
        Console.WriteLine("    " + new string('-', 104));
        foreach (var m in res.Modes)
        {
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"    {m.Mode,-44} {m.MedianEffectiveResultsPerSec,11:N1} {m.MedianClientCpuMsPerResult,10:F4} {m.MedianAllocBytesPerResult,11:N0} {m.MedianP50Ms,8:F2} {m.MedianP95Ms,8:F2} {m.MedianP99Ms,8:F2}"));
            if (m.DroppedLogEvents.HasValue)
            {
                Console.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"      -> Serilog Bounded File: delivered={m.DeliveredLogEvents}, dropped={m.DroppedLogEvents}, peakBufBytes={m.PeakLogBufferedBytes:N0}, diskBytes/s={m.MedianLogDiskBytesPerSec:N0}"));
            }
        }

        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"    Ratios: P10_ThroughputVsBare={res.P10ThroughputRatioVsBare:P1}, P10_CpuOverheadVsBare={res.P10CpuOverheadPctVsBare:+0.0;-0.0;0.0}%, D11_ObserverCpuDelta={res.D11ObserverCpuOverheadPct:+0.0;-0.0;0.0}%, D11_ObserverP99Delta={res.D11ObserverP99DeltaPct:+0.0;-0.0;0.0}%"));
    }

    private static void PrintW13W14Summary(W13W14FourLayoutsScenarioResult res)
    {
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"    Explicit Raw JSON ({res.TaskCount:N0} tasks): {res.ExplicitRawJsonPayloadBytes:N0} bytes"));
        Console.WriteLine($"    {"Layout (Contiguous 10k)",-26} {"Total B",11} {"Header",8} {"Pages",10} {"Index",7} {"Filter",9} {"Footer",7} {"B/Task",8} {"Save %",8}");
        Console.WriteLine("    " + new string('-', 100));
        foreach (var l in res.ContiguousSkuLayouts)
        {
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"    {l.LayoutName,-26} {l.TotalPhysicalSegmentBytes,11:N0} {l.HeaderBytes,8:N0} {l.PagesBytes,10:N0} {l.SparseIndexBytes,7:N0} {l.ColdFilterBytes,9:N0} {l.FooterBytes,7:N0} {l.BytesPerTask,8:F2} {l.ReductionPctVsExplicitJson,7:F1}%"));
        }
    }

    private static string BuildCsv(E2eBenchmarkReport report)
    {
        var sb = new StringBuilder(4096);
        sb.AppendLine("environment,topology,commit_short_sha,scenario,variant,spec_ref,trials,median_results_per_sec,client_cpu_ms_per_result,alloc_bytes_per_result,p50_ms,p95_ms,p99_ms,notes");

        var env = EscapeCsv(report.Environment.Environment);
        var topo = EscapeCsv(report.Environment.Topology);
        var sha = EscapeCsv(report.Environment.CommitShortSha);

        if (report.P10AndD11 is { } p10)
        {
            foreach (var m in p10.Modes)
            {
                var notes = m.DroppedLogEvents.HasValue
                    ? $"delivered={m.DeliveredLogEvents};dropped={m.DroppedLogEvents};peakBufBytes={m.PeakLogBufferedBytes};diskBytesPerSec={m.MedianLogDiskBytesPerSec:F0}"
                    : $"concurrency={m.Concurrency};serverCpuMsPerResult={m.MedianServerCpuMsPerResult:F4}";
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{env},{topo},{sha},{p10.ScenarioId},{m.Mode},{EscapeCsv(p10.SpecRef)},{m.TrialCount},{m.MedianEffectiveResultsPerSec:F2},{m.MedianClientCpuMsPerResult:F4},{m.MedianAllocBytesPerResult:F1},{m.MedianP50Ms:F3},{m.MedianP95Ms:F3},{m.MedianP99Ms:F3},{EscapeCsv(notes)}"));
            }
        }

        if (report.W01LocalSqliteWal is { } w01)
        {
            var notes = string.Create(CultureInfo.InvariantCulture, $"lost={w01.TotalLostTasks};dup={w01.TotalDuplicateResults};diskBytes={w01.MedianSqliteDiskBytes}");
            sb.AppendLine(string.Create(
                CultureInfo.InvariantCulture,
                $"{env},{topo},{sha},{w01.ScenarioId},sqlite_wal,{EscapeCsv(w01.SpecRef)},{w01.TrialCount},{w01.MedianEffectivePersistedResultsPerSec:F2},{w01.MedianClientCpuMsPerResult:F4},{w01.MedianAllocBytesPerResult:F1},{w01.MedianP50Ms:F3},{w01.MedianP95Ms:F3},{w01.MedianP99Ms:F3},{EscapeCsv(notes)}"));
        }

        if (report.W05MixedFairness is { } w05)
        {
            var notes = string.Create(CultureInfo.InvariantCulture, $"jsonOnlyFullP99Ms={w05.JsonOnlyMedianP99Ms:F3};jsonMixedFullP99Ms={w05.JsonMixedMedianP99Ms:F3};fullRatio={w05.JsonP99RatioVsJsonOnly:F3};jsonOnlyExecP99Ms={w05.JsonOnlyExecMedianP99Ms:F3};jsonMixedExecP99Ms={w05.JsonMixedExecMedianP99Ms:F3};execRatio={w05.JsonExecP99RatioVsJsonOnly:F3};peakBuf={w05.PeakObservedBufferedBytes}/{w05.ConfiguredBufferedBytesCap};backpressureEvents={w05.BufferedBytesBackpressureEvents};golden={w05.GoldenValidRate:F4}");
            sb.AppendLine(string.Create(
                CultureInfo.InvariantCulture,
                $"{env},{topo},{sha},{w05.ScenarioId},mixed_json_html_asset,{EscapeCsv(w05.SpecRef)},{w05.TrialCount},{w05.MedianMixedEffectiveResultsPerSec:F2},,,,,{w05.JsonMixedMedianP99Ms:F3},{EscapeCsv(notes)}"));
        }

        if (report.W08Incremental is { } w08)
        {
            foreach (var pass in new[] { w08.SeedPass, w08.ZeroPercentChangePass, w08.TenPercentChangePass })
            {
                var notes = string.Create(CultureInfo.InvariantCulture, $"http200={pass.Http200Count};http304={pass.Http304Count};bodyBytes={pass.TotalBodyBytesDownloaded};histCreated={pass.HistoryVersionsCreated};events={pass.ChangedEventsEmitted}");
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{env},{topo},{sha},{w08.ScenarioId},{pass.PassName},{EscapeCsv(w08.SpecRef)},{w08.TrialCount},{pass.MedianChecksPerSec:F2},,,,,,{EscapeCsv(notes)}"));
            }
        }

        if (report.W13W14FourLayouts is { } w13)
        {
            foreach (var l in w13.ContiguousSkuLayouts.Concat(w13.RandomSkuLayouts))
            {
                var notes = string.Create(CultureInfo.InvariantCulture, $"dataset={l.DatasetKind};totalBytes={l.TotalPhysicalSegmentBytes};hdr={l.HeaderBytes};pages={l.PagesBytes};idx={l.SparseIndexBytes};filter={l.ColdFilterBytes};footer={l.FooterBytes};bytesPerTask={l.BytesPerTask:F2};savePct={l.ReductionPctVsExplicitJson:F2};writeMs={l.MedianWriteMs:F2};decodeAllMs={l.MedianDecodeAllMs:F2}");
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{env},{topo},{sha},{w13.ScenarioId},{l.LayoutName}_{l.DatasetKind},{EscapeCsv(w13.SpecRef)},{w13.TrialCount},{l.TaskCount / Math.Max(l.MedianDecodeAllMs / 1000.0, 1e-6):F2},,,,,,{EscapeCsv(notes)}"));
            }
        }

        return sb.ToString();
    }

    private static string EscapeCsv(string value)
    {
        if (value.Contains(',', StringComparison.Ordinal) ||
            value.Contains('"', StringComparison.Ordinal) ||
            value.Contains('\n', StringComparison.Ordinal))
        {
            return $"\"{value.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
        }

        return value;
    }

    private static E2eEnvironmentMetadata CollectEnvironmentMetadata(WorkloadServerProcessHost serverHost)
    {
        var osTag = OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsLinux() ? "linux" : OperatingSystem.IsMacOS() ? "macos" : "unknown";
        var archTag = RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant();
        var envTag = $"H1-dev-loopback-{osTag}-{archTag}";
        var cpu = DetectCpuName();
        var sdk = TryRunProcessLine("dotnet", "--version") ?? RuntimeInformation.FrameworkDescription;
        var commitFull = TryRunProcessLine("git", "rev-parse HEAD") ?? "unknown";
        var commitShort = TryRunProcessLine("git", "rev-parse --short HEAD") ?? "unknown";
        var ramMiB = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / (1024L * 1024L);

#if DEBUG
        const string buildConfig = "Debug";
#else
        const string buildConfig = "Release";
#endif

        return new E2eEnvironmentMetadata(
            Environment: envTag,
            Topology: "H1-dev-loopback-separate-process",
            Machine: Environment.MachineName,
            Cpu: cpu,
            Cores: Environment.ProcessorCount,
            TotalRamMiB: ramMiB,
            Os: RuntimeInformation.OSDescription,
            OsArchitecture: RuntimeInformation.OSArchitecture.ToString(),
            DotnetSdk: sdk,
            DotnetRuntime: RuntimeInformation.FrameworkDescription,
            BuildConfiguration: buildConfig,
            GcMode: $"{(GCSettings.IsServerGC ? "Server" : "Workstation")} ({GCSettings.LatencyMode})",
            CommitSha: commitFull,
            CommitShortSha: commitShort,
            TimestampUtc: DateTimeOffset.UtcNow,
            ClientProcessId: Environment.ProcessId,
            WorkloadServerProcessId: serverHost.ProcessId,
            WorkloadServerEndpoint: serverHost.BaseAddress.AbsoluteUri.TrimEnd('/'),
            Disclaimer: "Local single-machine H1 loopback benchmark against separate-process WorkloadServer; NOT a WAN or H2/H3/H4/H5 production capacity claim.");
    }

    private static string DetectCpuName()
    {
        if (OperatingSystem.IsWindows())
        {
            var regOut = TryRunProcessFull("reg", @"query HKEY_LOCAL_MACHINE\HARDWARE\DESCRIPTION\System\CentralProcessor\0 /v ProcessorNameString");
            if (!string.IsNullOrWhiteSpace(regOut))
            {
                foreach (var line in regOut.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    var idx = line.IndexOf("REG_SZ", StringComparison.OrdinalIgnoreCase);
                    if (idx >= 0)
                    {
                        var val = line[(idx + "REG_SZ".Length)..].Trim();
                        if (!string.IsNullOrWhiteSpace(val))
                        {
                            return val;
                        }
                    }
                }
            }

            var envCpu = Environment.GetEnvironmentVariable("PROCESSOR_IDENTIFIER");
            if (!string.IsNullOrWhiteSpace(envCpu))
            {
                return envCpu.Trim();
            }
        }
        else if (OperatingSystem.IsLinux() && File.Exists("/proc/cpuinfo"))
        {
            foreach (var line in File.ReadLines("/proc/cpuinfo"))
            {
                if (line.StartsWith("model name", StringComparison.OrdinalIgnoreCase))
                {
                    var colon = line.IndexOf(':');
                    if (colon > 0)
                    {
                        return line[(colon + 1)..].Trim();
                    }
                }
            }
        }

        return $"{RuntimeInformation.ProcessArchitecture} ({Environment.ProcessorCount} logical cores)";
    }

    private static string? TryRunProcessLine(string fileName, string arguments)
    {
        var full = TryRunProcessFull(fileName, arguments);
        if (string.IsNullOrWhiteSpace(full))
        {
            return null;
        }

        var line = full.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).FirstOrDefault();
        return string.IsNullOrWhiteSpace(line) ? null : line;
    }

    private static string? TryRunProcessFull(string fileName, string arguments)
    {
        try
        {
            var resolvedExe = fileName;
            if (string.Equals(fileName, "dotnet", StringComparison.OrdinalIgnoreCase))
            {
                var dotnetRoot = Environment.GetEnvironmentVariable("DOTNET_ROOT");
                if (!string.IsNullOrWhiteSpace(dotnetRoot))
                {
                    var candidate = Path.Combine(dotnetRoot, OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet");
                    if (File.Exists(candidate))
                    {
                        resolvedExe = candidate;
                    }
                }
            }

            using var proc = new Process
            {
                StartInfo = new ProcessStartInfo
                {
                    FileName = resolvedExe,
                    Arguments = arguments,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    UseShellExecute = false,
                    CreateNoWindow = true,
                },
            };

            if (!proc.Start())
            {
                return null;
            }

            var stdout = proc.StandardOutput.ReadToEnd();
            if (!proc.WaitForExit(3000) || proc.ExitCode != 0)
            {
                try { proc.Kill(entireProcessTree: true); } catch { }
                return null;
            }

            return stdout;
        }
        catch
        {
            return null;
        }
    }
}
