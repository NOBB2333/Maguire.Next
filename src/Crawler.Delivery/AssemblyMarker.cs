using System.Reflection;

namespace Crawler.Delivery;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Delivery</c> module.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Delivery";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this module.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
