using System.Reflection;
using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("Crawler.Tests.Contract")]
[assembly: InternalsVisibleTo("Crawler.Tests.Integration")]
[assembly: InternalsVisibleTo("Crawler.Tests.Fault")]

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Persistence.PostgreSql</c> adapter.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Persistence.PostgreSql";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this adapter.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
