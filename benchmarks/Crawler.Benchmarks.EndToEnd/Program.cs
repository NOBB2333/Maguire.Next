using BenchmarkDotNet.Running;

namespace Crawler.Benchmarks.EndToEnd;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length > 0 && string.Equals(args[0], "--bdn", StringComparison.OrdinalIgnoreCase))
        {
            BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args[1..]);
            return 0;
        }

        var outputDir = Path.Combine(Environment.CurrentDirectory, "benchmarks", "results", "h1-dev-baseline");
        string? scenarioFilter = null;

        for (var i = 0; i < args.Length; i++)
        {
            if ((string.Equals(args[i], "--output", StringComparison.OrdinalIgnoreCase) ||
                 string.Equals(args[i], "-o", StringComparison.OrdinalIgnoreCase)) &&
                i + 1 < args.Length)
            {
                outputDir = args[++i];
            }
            else if (string.Equals(args[i], "--scenario", StringComparison.OrdinalIgnoreCase) &&
                     i + 1 < args.Length)
            {
                scenarioFilter = args[++i];
            }
        }

        using var cts = new CancellationTokenSource();
        ConsoleCancelEventHandler cancelHandler = (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        Console.CancelKeyPress += cancelHandler;
        try
        {
            return await ScenarioRunner.RunAllAsync(outputDir, scenarioFilter, cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cts.IsCancellationRequested)
        {
            Console.Error.WriteLine("[Crawler.Benchmarks.EndToEnd] Cancelled via Ctrl+C; child WorkloadServer disposed cleanly.");
            return 130;
        }
        finally
        {
            Console.CancelKeyPress -= cancelHandler;
        }
    }
}
