using System.Reflection;

namespace Crawler.Host;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Host</c> executable.
/// </summary>
public static class HostAssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Host";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for the host executable.
    /// </summary>
    public static Assembly Assembly => typeof(HostAssemblyMarker).Assembly;
}
