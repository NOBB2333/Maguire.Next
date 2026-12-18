using BenchmarkDotNet.Running;

namespace Crawler.Benchmarks.Micro;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        for (var i = 0; i < args.Length; i++)
        {
            if (string.Equals(args[i], "--summary-json", StringComparison.OrdinalIgnoreCase))
            {
                var outDir = (i + 1 < args.Length && !args[i + 1].StartsWith('-'))
                    ? args[i + 1]
                    : Path.Combine(Environment.CurrentDirectory, "benchmarks", "results", "h1-dev-baseline");
                return await MicroSummaryRunner.RunAsync(outDir).ConfigureAwait(false);
            }
        }

        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
        return 0;
    }
}
