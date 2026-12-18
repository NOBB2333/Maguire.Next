using Crawler.Host.Cli;

namespace Crawler.Host;

internal static class Program
{
    public static Task<int> Main(string[] args) =>
        CrawlerCliApplication.RunAsync(args);
}
