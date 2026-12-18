using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

namespace Crawler.Benchmarks.Micro;

internal static class MicroSummaryRunner
{
    private const int TrialCount = 5;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static async Task<int> RunAsync(string outputDirectory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
        var fullOutDir = Path.GetFullPath(outputDirectory);
        Directory.CreateDirectory(fullOutDir);

        var env = CollectEnvironmentMetadata();
        Console.WriteLine($"[Crawler.Benchmarks.Micro] Environment={env.Environment}, CPU={env.Cpu}, Cores={env.Cores}, RAM={env.TotalRamMiB} MiB, SDK={env.DotnetSdk}, GC={env.GcMode}, Commit={env.CommitShortSha}");

        var results = new List<MicroBenchmarkSummary>(24);

        // 1. L1 Queue Benchmarks (P01, P05)
        var l1 = new L1QueueBenchmarks();
        l1.Setup();
        var taskDescriptorBytes = L1QueueBenchmarks.DescriptorByteSize;
        if (taskDescriptorBytes > 48)
        {
            throw new InvalidOperationException($"P05 invariant failed: sizeof(TaskDescriptor)={taskDescriptorBytes} > 48.");
        }

        results.Add(MeasureSync(
            "BoundedL1Queue_1P1C_TryPairs",
            "L1Queue",
            "P01,P05",
            opsPerCall: 1024,
            callsPerTrial: 200,
            sampleCount: 1000,
            () => l1.BoundedL1Queue_1P1C_TryPairs()));

        results.Add(MeasureSync(
            "BclChannel_1P1C_TryPairs",
            "L1Queue",
            "P01",
            opsPerCall: 1024,
            callsPerTrial: 200,
            sampleCount: 1000,
            () => l1.BclChannel_1P1C_TryPairs()));

        results.Add(await MeasureAsync(
            "BoundedL1Queue_1P1C_ConcurrentAsync",
            "L1Queue",
            "P01",
            opsPerCall: 4096,
            callsPerTrial: 16,
            sampleCount: 64,
            () => l1.BoundedL1Queue_1P1C_ConcurrentAsync()).ConfigureAwait(false));

        results.Add(await MeasureAsync(
            "BclChannel_1P1C_ConcurrentAsync",
            "L1Queue",
            "P01",
            opsPerCall: 4096,
            callsPerTrial: 16,
            sampleCount: 64,
            () => l1.BclChannel_1P1C_ConcurrentAsync()).ConfigureAwait(false));

        results.Add(await MeasureAsync(
            "BoundedL1Queue_MPMC_4P4C",
            "L1Queue",
            "P01",
            opsPerCall: 4096,
            callsPerTrial: 16,
            sampleCount: 64,
            () => l1.BoundedL1Queue_MPMC_4P4C()).ConfigureAwait(false));

        results.Add(await MeasureAsync(
            "BclChannel_MPMC_4P4C",
            "L1Queue",
            "P01",
            opsPerCall: 4096,
            callsPerTrial: 16,
            sampleCount: 64,
            () => l1.BclChannel_MPMC_4P4C()).ConfigureAwait(false));

        // 2. Scheduler & Pure-Memory Admission Benchmarks (P02)
        using var sched = new SchedulerAdmissionBenchmarks();
        sched.Setup();

        results.Add(MeasureSync(
            "DrrFairScheduler_100Sources_SelectAndReenqueue",
            "SchedulerAdmission",
            "P02",
            opsPerCall: 1000,
            callsPerTrial: 100,
            sampleCount: 500,
            () => sched.DrrFairScheduler_100Sources_SelectAndReenqueue()));

        results.Add(await MeasureAsync(
            "InMemoryQuotaAuthority_100Sources_AcquireRelease",
            "SchedulerAdmission",
            "P02",
            opsPerCall: 1000,
            callsPerTrial: 40,
            sampleCount: 200,
            () => sched.InMemoryQuotaAuthority_100Sources_AcquireRelease()).ConfigureAwait(false));

        results.Add(await MeasureAsyncWithPerOpLatency(
            "ClusterResourceGovernor_DrrPlusAdmission_100Sources",
            "SchedulerAdmission",
            "P02",
            opsPerCall: 1000,
            callsPerTrial: 30,
            singleOpSampleCount: 2000,
            batchAction: () => sched.ClusterResourceGovernor_DrrPlusAdmission_100Sources(),
            singleOpAction: () => sched.ExecuteSingleDrrAdmissionAsync()).ConfigureAwait(false));

        // 3. Identity, Exact Dedup, Dense Bitmap & Binary Fuse Filter Benchmarks (P06, P07, P08)
        using var idDedup = new IdentityAndDedupBenchmarks();
        idDedup.Setup();

        var denseBitmap100MBytes = idDedup.DenseBitmap100MByteLength;
        if (denseBitmap100MBytes != 12_500_000L || denseBitmap100MBytes > 16L * 1024 * 1024)
        {
            throw new InvalidOperationException($"P06 invariant failed: DenseOrdinalBitmap(100M) bytes={denseBitmap100MBytes}.");
        }

        var (fuseFn, fuseFp, fuseProbeCount) = idDedup.VerifyBinaryFuseFilterInvariants();
        var empiricalFpRate = (double)fuseFp / fuseProbeCount;
        if (fuseFn != 0 || empiricalFpRate > 0.001)
        {
            throw new InvalidOperationException($"P08 invariant failed: FN={fuseFn}, FP={fuseFp}/{fuseProbeCount} ({empiricalFpRate:P4}).");
        }

        results.Add(MeasureSync(
            "HiLoIdAllocator_NextTaskId",
            "IdentityAndDedup",
            "§6.1.2",
            opsPerCall: 1024,
            callsPerTrial: 300,
            sampleCount: 1000,
            () => idDedup.HiLoIdAllocator_NextTaskId_1024()));

        results.Add(MeasureSync(
            "CanonicalTaskKeyBuilder_BuildKey",
            "IdentityAndDedup",
            "P07",
            opsPerCall: 1,
            callsPerTrial: 20_000,
            sampleCount: 2000,
            () => idDedup.CanonicalTaskKeyBuilder_BuildKey().CanonicalKey.Length));

        results.Add(MeasureSync(
            "BoundedExactKeyCache_SteadyStateHit",
            "IdentityAndDedup",
            "P07",
            opsPerCall: 1024,
            callsPerTrial: 100,
            sampleCount: 500,
            () => idDedup.BoundedExactKeyCache_SteadyStateHit()));

        results.Add(MeasureSync(
            "BoundedExactKeyCache_SteadyStateMiss",
            "IdentityAndDedup",
            "P07",
            opsPerCall: 1024,
            callsPerTrial: 100,
            sampleCount: 500,
            () => idDedup.BoundedExactKeyCache_SteadyStateMiss()));

        results.Add(MeasureSync(
            "DenseOrdinalBitmap_100M_Contains",
            "IdentityAndDedup",
            "P06",
            opsPerCall: 1024,
            callsPerTrial: 300,
            sampleCount: 1000,
            () => idDedup.DenseOrdinalBitmap_100M_Contains()));

        results.Add(MeasureSync(
            "BinaryFuseFilter16_MightContain_Hit",
            "IdentityAndDedup",
            "P08",
            opsPerCall: 1024,
            callsPerTrial: 300,
            sampleCount: 1000,
            () => idDedup.BinaryFuseFilter16_MightContain_Hit()));

        results.Add(MeasureSync(
            "BinaryFuseFilter16_MightContain_Miss",
            "IdentityAndDedup",
            "P08",
            opsPerCall: 1024,
            callsPerTrial: 300,
            sampleCount: 1000,
            () => idDedup.BinaryFuseFilter16_MightContain_Miss()));

        results.Add(MeasureSync(
            "BinaryFuseFilter16_Build_10K",
            "IdentityAndDedup",
            "P08",
            opsPerCall: 10_000,
            callsPerTrial: 10,
            sampleCount: 25,
            () => idDedup.BinaryFuseFilter16_Build_10K().ArrayLength));

        // 4. Hierarchical Timing Wheel vs BCL PriorityQueue Benchmarks (P17)
        foreach (var itemCount in new[] { 10_000, 100_000 })
        {
            var tw = new TimingWheelBenchmarks { ItemCount = itemCount };
            tw.Setup();
            var calls = itemCount == 10_000 ? 15 : 3;
            var samples = itemCount == 10_000 ? 25 : 10;

            results.Add(MeasureSync(
                string.Create(CultureInfo.InvariantCulture, $"HierarchicalTimingWheel_Distributed_{itemCount}"),
                "TimingWheel",
                "P17",
                opsPerCall: itemCount,
                callsPerTrial: calls,
                sampleCount: samples,
                () => tw.HierarchicalTimingWheel_Distributed_ScheduleAndDrain()));

            results.Add(MeasureSync(
                string.Create(CultureInfo.InvariantCulture, $"BclPriorityQueue_Distributed_{itemCount}"),
                "TimingWheel",
                "P17",
                opsPerCall: itemCount,
                callsPerTrial: calls,
                sampleCount: samples,
                () => tw.BclPriorityQueue_Distributed_ScheduleAndDrain()));

            results.Add(MeasureSync(
                string.Create(CultureInfo.InvariantCulture, $"HierarchicalTimingWheel_SimultaneousBurst_{itemCount}"),
                "TimingWheel",
                "P17",
                opsPerCall: itemCount,
                callsPerTrial: calls,
                sampleCount: samples,
                () => tw.HierarchicalTimingWheel_SimultaneousExpiryBurst()));

            results.Add(MeasureSync(
                string.Create(CultureInfo.InvariantCulture, $"BclPriorityQueue_SimultaneousBurst_{itemCount}"),
                "TimingWheel",
                "P17",
                opsPerCall: itemCount,
                callsPerTrial: calls,
                sampleCount: samples,
                () => tw.BclPriorityQueue_SimultaneousExpiryBurst()));
        }

        // 5. Content Parsing Benchmarks (§10.2, W02)
        var parsing = new ParsingBenchmarks();
        parsing.Setup();

        results.Add(MeasureSync(
            "Utf8JsonContentParser_10KiB_SourceGen",
            "Parsing",
            "§10.2,W01",
            opsPerCall: 1,
            callsPerTrial: 1000,
            sampleCount: 500,
            () => parsing.Utf8JsonContentParser_10KiB_SourceGen()));

        results.Add(MeasureSync(
            "Utf8JsonContentParser_10KiB_Default",
            "Parsing",
            "§10.2,W01",
            opsPerCall: 1,
            callsPerTrial: 1000,
            sampleCount: 500,
            () => parsing.Utf8JsonContentParser_10KiB_Default()));

        results.Add(await MeasureAsync(
            "AngleSharpHtmlParser_GoldenSelectors",
            "Parsing",
            "§10.2,W02",
            opsPerCall: 1,
            callsPerTrial: 100,
            sampleCount: 150,
            () => parsing.AngleSharpHtmlParser_GoldenSelectors()).ConfigureAwait(false));

        results.Add(await MeasureAsync(
            "XmlForwardContentParser_80Items",
            "Parsing",
            "§10.2",
            opsPerCall: 1,
            callsPerTrial: 300,
            sampleCount: 250,
            () => parsing.XmlForwardContentParser_80Items()).ConfigureAwait(false));

        results.Add(await MeasureAsync(
            "CsvStreamContentParser_100Rows",
            "Parsing",
            "§10.2",
            opsPerCall: 1,
            callsPerTrial: 300,
            sampleCount: 250,
            () => parsing.CsvStreamContentParser_100Rows()).ConfigureAwait(false));

        var report = new MicroBenchmarkReport(
            Environment: env,
            Invariants: new MicroInvariants(
                TaskDescriptorBytes: taskDescriptorBytes,
                TaskDescriptorWithinP05Cap: taskDescriptorBytes <= 48,
                DenseOrdinalBitmap100MBytes: denseBitmap100MBytes,
                DenseOrdinalBitmap100MWithinP06Cap: denseBitmap100MBytes <= 16L * 1024 * 1024,
                BinaryFuse16KeyCount: 100_000,
                BinaryFuse16FingerprintBytes: idDedup.BinaryFuse100KFingerprintBytes,
                BinaryFuse16BitsPerKey: Math.Round((idDedup.BinaryFuse100KFingerprintBytes * 8.0) / 100_000.0, 3),
                BinaryFuse16FalseNegatives: fuseFn,
                BinaryFuse16DisjointProbes: fuseProbeCount,
                BinaryFuse16FalsePositives: fuseFp,
                BinaryFuse16EmpiricalFpRate: Math.Round(empiricalFpRate, 6),
                JsonPayloadBytes: parsing.JsonPayloadBytes,
                HtmlPayloadBytes: parsing.HtmlPayloadBytes,
                XmlPayloadBytes: parsing.XmlPayloadBytes,
                CsvPayloadBytes: parsing.CsvPayloadBytes),
            Benchmarks: results);

        var jsonPath = Path.Combine(fullOutDir, "micro-summary.json");
        var csvPath = Path.Combine(fullOutDir, "micro-summary.csv");

        await File.WriteAllTextAsync(jsonPath, JsonSerializer.Serialize(report, JsonOptions), Encoding.UTF8).ConfigureAwait(false);
        await File.WriteAllTextAsync(csvPath, BuildCsv(report), Encoding.UTF8).ConfigureAwait(false);

        Console.WriteLine();
        Console.WriteLine($"{"Benchmark",-52} {"Median ops/s",15} {"p50 ns",12} {"p95 ns",12} {"p99 ns",12} {"Alloc B/op",12}");
        Console.WriteLine(new string('-', 120));
        foreach (var b in results)
        {
            Console.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"{b.Name,-52} {b.MedianOpsPerSec,15:N0} {b.P50Ns,12:N1} {b.P95Ns,12:N1} {b.P99Ns,12:N1} {b.MedianAllocBytesPerOp,12:N2}"));
        }

        Console.WriteLine();
        Console.WriteLine($"[Crawler.Benchmarks.Micro] Wrote raw summary JSON: {jsonPath}");
        Console.WriteLine($"[Crawler.Benchmarks.Micro] Wrote raw summary CSV : {csvPath}");
        return 0;
    }

    private static MicroBenchmarkSummary MeasureSync(
        string name,
        string category,
        string specRef,
        int opsPerCall,
        int callsPerTrial,
        int sampleCount,
        Func<long> action)
    {
        // Warmup (allow TieredPGO JIT optimization to settle).
        long sink = 0;
        var warmupCalls = Math.Max(4, callsPerTrial / 4);
        for (var w = 0; w < 2; w++)
        {
            for (var i = 0; i < warmupCalls; i++)
            {
                sink ^= action();
            }
        }

        var trialOpsPerSec = new double[TrialCount];
        var trialNsPerOp = new double[TrialCount];
        var trialAllocPerOp = new double[TrialCount];
        var totalOpsPerTrial = (long)opsPerCall * callsPerTrial;

        for (var t = 0; t < TrialCount; t++)
        {
            var allocBefore = GC.GetAllocatedBytesForCurrentThread();
            var startTs = Stopwatch.GetTimestamp();
            for (var c = 0; c < callsPerTrial; c++)
            {
                sink ^= action();
            }

            var elapsed = Stopwatch.GetElapsedTime(startTs);
            var allocAfter = GC.GetAllocatedBytesForCurrentThread();

            var elapsedSec = Math.Max(elapsed.TotalSeconds, 1e-9);
            trialOpsPerSec[t] = Math.Round(totalOpsPerTrial / elapsedSec, 2);
            trialNsPerOp[t] = Math.Round((elapsed.TotalNanoseconds) / totalOpsPerTrial, 3);
            trialAllocPerOp[t] = Math.Round(Math.Max(0L, allocAfter - allocBefore) / (double)totalOpsPerTrial, 3);
        }

        // Per-call latency distribution normalized per operation (ns/op).
        var samplesNs = new double[sampleCount];
        for (var s = 0; s < sampleCount; s++)
        {
            var t0 = Stopwatch.GetTimestamp();
            sink ^= action();
            var dt = Stopwatch.GetElapsedTime(t0);
            samplesNs[s] = dt.TotalNanoseconds / opsPerCall;
        }

        Array.Sort(samplesNs);
        GC.KeepAlive(sink);

        return BuildSummary(
            name,
            category,
            specRef,
            totalOpsPerTrial,
            trialOpsPerSec,
            trialNsPerOp,
            trialAllocPerOp,
            samplesNs,
            allocScope: "ProcessTotal");
    }

    private static async Task<MicroBenchmarkSummary> MeasureAsync(
        string name,
        string category,
        string specRef,
        int opsPerCall,
        int callsPerTrial,
        int sampleCount,
        Func<Task<long>> action)
    {
        long sink = 0;
        var warmupCalls = Math.Max(2, callsPerTrial / 4);
        for (var w = 0; w < 2; w++)
        {
            for (var i = 0; i < warmupCalls; i++)
            {
                sink ^= await action().ConfigureAwait(false);
            }
        }

        var trialOpsPerSec = new double[TrialCount];
        var trialNsPerOp = new double[TrialCount];
        var trialAllocPerOp = new double[TrialCount];
        var totalOpsPerTrial = (long)opsPerCall * callsPerTrial;

        for (var t = 0; t < TrialCount; t++)
        {
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);
            var startTs = Stopwatch.GetTimestamp();
            for (var c = 0; c < callsPerTrial; c++)
            {
                sink ^= await action().ConfigureAwait(false);
            }

            var elapsed = Stopwatch.GetElapsedTime(startTs);
            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);

            var elapsedSec = Math.Max(elapsed.TotalSeconds, 1e-9);
            trialOpsPerSec[t] = Math.Round(totalOpsPerTrial / elapsedSec, 2);
            trialNsPerOp[t] = Math.Round(elapsed.TotalNanoseconds / totalOpsPerTrial, 3);
            trialAllocPerOp[t] = Math.Round(Math.Max(0L, allocAfter - allocBefore) / (double)totalOpsPerTrial, 3);
        }

        var samplesNs = new double[sampleCount];
        for (var s = 0; s < sampleCount; s++)
        {
            var t0 = Stopwatch.GetTimestamp();
            sink ^= await action().ConfigureAwait(false);
            var dt = Stopwatch.GetElapsedTime(t0);
            samplesNs[s] = dt.TotalNanoseconds / opsPerCall;
        }

        Array.Sort(samplesNs);
        GC.KeepAlive(sink);

        return BuildSummary(
            name,
            category,
            specRef,
            totalOpsPerTrial,
            trialOpsPerSec,
            trialNsPerOp,
            trialAllocPerOp,
            samplesNs,
            allocScope: "ProcessTotal");
    }

    private static async Task<MicroBenchmarkSummary> MeasureAsync(
        string name,
        string category,
        string specRef,
        int opsPerCall,
        int callsPerTrial,
        int sampleCount,
        Func<Task<int>> action) =>
        await MeasureAsync(
            name,
            category,
            specRef,
            opsPerCall,
            callsPerTrial,
            sampleCount,
            async () => (long)await action().ConfigureAwait(false)).ConfigureAwait(false);

    private static async Task<MicroBenchmarkSummary> MeasureAsyncWithPerOpLatency(
        string name,
        string category,
        string specRef,
        int opsPerCall,
        int callsPerTrial,
        int singleOpSampleCount,
        Func<Task<long>> batchAction,
        Func<ValueTask<long>> singleOpAction)
    {
        long sink = 0;
        var warmupCalls = Math.Max(2, callsPerTrial / 4);
        for (var w = 0; w < 2; w++)
        {
            for (var i = 0; i < warmupCalls; i++)
            {
                sink ^= await batchAction().ConfigureAwait(false);
            }
        }

        var trialOpsPerSec = new double[TrialCount];
        var trialNsPerOp = new double[TrialCount];
        var trialAllocPerOp = new double[TrialCount];
        var totalOpsPerTrial = (long)opsPerCall * callsPerTrial;

        for (var t = 0; t < TrialCount; t++)
        {
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);
            var startTs = Stopwatch.GetTimestamp();
            for (var c = 0; c < callsPerTrial; c++)
            {
                sink ^= await batchAction().ConfigureAwait(false);
            }

            var elapsed = Stopwatch.GetElapsedTime(startTs);
            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);

            var elapsedSec = Math.Max(elapsed.TotalSeconds, 1e-9);
            trialOpsPerSec[t] = Math.Round(totalOpsPerTrial / elapsedSec, 2);
            trialNsPerOp[t] = Math.Round(elapsed.TotalNanoseconds / totalOpsPerTrial, 3);
            trialAllocPerOp[t] = Math.Round(Math.Max(0L, allocAfter - allocBefore) / (double)totalOpsPerTrial, 3);
        }

        // Measure true per-admission tail latency (p50/p95/p99 ns) for P02 validation.
        var samplesNs = new double[singleOpSampleCount];
        for (var s = 0; s < singleOpSampleCount; s++)
        {
            var t0 = Stopwatch.GetTimestamp();
            sink ^= await singleOpAction().ConfigureAwait(false);
            samplesNs[s] = Stopwatch.GetElapsedTime(t0).TotalNanoseconds;
        }

        Array.Sort(samplesNs);
        GC.KeepAlive(sink);

        return BuildSummary(
            name,
            category,
            specRef,
            totalOpsPerTrial,
            trialOpsPerSec,
            trialNsPerOp,
            trialAllocPerOp,
            samplesNs,
            allocScope: "ProcessTotal");
    }

    private static MicroBenchmarkSummary BuildSummary(
        string name,
        string category,
        string specRef,
        long operationsPerTrial,
        double[] trialOpsPerSec,
        double[] trialNsPerOp,
        double[] trialAllocPerOp,
        double[] sortedSamplesNs,
        string allocScope)
    {
        var sortedOps = (double[])trialOpsPerSec.Clone();
        Array.Sort(sortedOps);

        var sortedNs = (double[])trialNsPerOp.Clone();
        Array.Sort(sortedNs);

        var sortedAlloc = (double[])trialAllocPerOp.Clone();
        Array.Sort(sortedAlloc);

        return new MicroBenchmarkSummary(
            Name: name,
            Category: category,
            SpecRef: specRef,
            TrialCount: TrialCount,
            OperationsPerTrial: operationsPerTrial,
            MedianOpsPerSec: sortedOps[TrialCount / 2],
            MinOpsPerSec: sortedOps[0],
            MaxOpsPerSec: sortedOps[^1],
            MedianNsPerOp: sortedNs[TrialCount / 2],
            P50Ns: Math.Round(Percentile(sortedSamplesNs, 0.50), 3),
            P95Ns: Math.Round(Percentile(sortedSamplesNs, 0.95), 3),
            P99Ns: Math.Round(Percentile(sortedSamplesNs, 0.99), 3),
            MedianAllocBytesPerOp: sortedAlloc[TrialCount / 2],
            AllocScope: allocScope,
            TrialOpsPerSec: trialOpsPerSec,
            TrialAllocBytesPerOp: trialAllocPerOp);
    }

    private static double Percentile(double[] sortedValues, double p)
    {
        if (sortedValues.Length == 0)
        {
            return 0.0;
        }

        var index = (int)Math.Ceiling(p * sortedValues.Length) - 1;
        return sortedValues[Math.Clamp(index, 0, sortedValues.Length - 1)];
    }

    private static string BuildCsv(MicroBenchmarkReport report)
    {
        var sb = new StringBuilder(4096);
        sb.AppendLine("environment,commit_short_sha,benchmark,category,spec_ref,trials,ops_per_trial,median_ops_per_sec,min_ops_per_sec,max_ops_per_sec,median_ns_per_op,p50_ns,p95_ns,p99_ns,median_alloc_bytes_per_op,alloc_scope");
        foreach (var b in report.Benchmarks)
        {
            sb.AppendLine(string.Create(
                CultureInfo.InvariantCulture,
                $"{EscapeCsv(report.Environment.Environment)},{EscapeCsv(report.Environment.CommitShortSha)},{EscapeCsv(b.Name)},{EscapeCsv(b.Category)},{EscapeCsv(b.SpecRef)},{b.TrialCount},{b.OperationsPerTrial},{b.MedianOpsPerSec:F2},{b.MinOpsPerSec:F2},{b.MaxOpsPerSec:F2},{b.MedianNsPerOp:F3},{b.P50Ns:F3},{b.P95Ns:F3},{b.P99Ns:F3},{b.MedianAllocBytesPerOp:F3},{EscapeCsv(b.AllocScope)}"));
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

    private static MicroEnvironmentMetadata CollectEnvironmentMetadata()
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

        var gcMode = $"{(GCSettings.IsServerGC ? "Server" : "Workstation")} ({GCSettings.LatencyMode})";

        return new MicroEnvironmentMetadata(
            Environment: envTag,
            Machine: Environment.MachineName,
            Cpu: cpu,
            Cores: Environment.ProcessorCount,
            TotalRamMiB: ramMiB,
            Os: RuntimeInformation.OSDescription,
            OsArchitecture: RuntimeInformation.OSArchitecture.ToString(),
            DotnetSdk: sdk,
            DotnetRuntime: RuntimeInformation.FrameworkDescription,
            BuildConfiguration: buildConfig,
            GcMode: gcMode,
            CommitSha: commitFull,
            CommitShortSha: commitShort,
            TimestampUtc: DateTimeOffset.UtcNow,
            Disclaimer: "Local single-machine H1 development microbenchmark baseline; NOT a WAN or H2/H3/H4/H5 production capacity claim.");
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

    internal sealed record MicroEnvironmentMetadata(
        string Environment,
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
        string Disclaimer);

    internal sealed record MicroInvariants(
        int TaskDescriptorBytes,
        bool TaskDescriptorWithinP05Cap,
        long DenseOrdinalBitmap100MBytes,
        bool DenseOrdinalBitmap100MWithinP06Cap,
        int BinaryFuse16KeyCount,
        long BinaryFuse16FingerprintBytes,
        double BinaryFuse16BitsPerKey,
        int BinaryFuse16FalseNegatives,
        int BinaryFuse16DisjointProbes,
        int BinaryFuse16FalsePositives,
        double BinaryFuse16EmpiricalFpRate,
        int JsonPayloadBytes,
        int HtmlPayloadBytes,
        int XmlPayloadBytes,
        int CsvPayloadBytes);

    internal sealed record MicroBenchmarkSummary(
        string Name,
        string Category,
        string SpecRef,
        int TrialCount,
        long OperationsPerTrial,
        double MedianOpsPerSec,
        double MinOpsPerSec,
        double MaxOpsPerSec,
        double MedianNsPerOp,
        double P50Ns,
        double P95Ns,
        double P99Ns,
        double MedianAllocBytesPerOp,
        string AllocScope,
        double[] TrialOpsPerSec,
        double[] TrialAllocBytesPerOp);

    internal sealed record MicroBenchmarkReport(
        MicroEnvironmentMetadata Environment,
        MicroInvariants Invariants,
        IReadOnlyList<MicroBenchmarkSummary> Benchmarks);
}
