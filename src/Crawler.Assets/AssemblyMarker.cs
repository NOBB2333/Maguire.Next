using System.Reflection;
using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("Crawler.Tests.Unit")]

namespace Crawler.Assets;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Assets</c> module.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Assets";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this module.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
