namespace Crawler.Samples;

internal static class Program
{
    public static int Main(string[] args)
    {
        if (args.Length == 1 && string.Equals(args[0], "--list", StringComparison.Ordinal))
        {
            Console.WriteLine("Crawler.Samples");
        }

        return 0;
    }
}
