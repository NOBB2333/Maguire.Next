using System.Reflection;

namespace Crawler.Scheduling;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Scheduling</c> module.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Scheduling";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this module.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
