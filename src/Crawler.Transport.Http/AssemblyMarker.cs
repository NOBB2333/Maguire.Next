using System.Reflection;

namespace Crawler.Transport.Http;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Transport.Http</c> module.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Transport.Http";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this module.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
