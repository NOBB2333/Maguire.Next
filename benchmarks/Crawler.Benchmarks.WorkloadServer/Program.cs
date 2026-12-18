namespace Crawler.Benchmarks.WorkloadServer;

internal static class Program
{
    public static void Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        var app = builder.Build();
        app.MapGet("/health", static () => Results.Ok("ok"));
        app.Run();
    }
}
