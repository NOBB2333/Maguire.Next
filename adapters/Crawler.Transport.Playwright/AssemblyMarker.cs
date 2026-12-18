using System.Reflection;
using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("Crawler.Tests.Unit")]

namespace Crawler.Transport.Playwright;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Transport.Playwright</c> adapter.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Transport.Playwright";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this adapter.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
