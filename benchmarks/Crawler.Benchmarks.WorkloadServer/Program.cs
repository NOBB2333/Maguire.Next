namespace Crawler.Benchmarks.WorkloadServer;

internal static class Program
{
    public static void Main(string[] args)
    {
        var app = WorkloadServerApp.CreateStandalone(args);
        app.Run();
    }
}
