using System.Reflection;

namespace Crawler.Transport.Downloader;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Transport.Downloader</c> adapter.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Transport.Downloader";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this adapter.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
