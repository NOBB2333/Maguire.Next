using BenchmarkDotNet.Running;

namespace Crawler.Benchmarks.EndToEnd;

internal static class Program
{
    public static void Main(string[] args)
    {
        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
    }
}
