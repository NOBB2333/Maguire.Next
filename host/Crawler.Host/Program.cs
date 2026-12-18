namespace Crawler.Host;

internal static class Program
{
    public static int Main(string[] args)
    {
        if (args.Length == 1 && string.Equals(args[0], "--version", StringComparison.Ordinal))
        {
            Console.WriteLine(HostAssemblyMarker.AssemblyName);
        }

        return 0;
    }
}
