using System.Reflection;

namespace Crawler.Storage.S3;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Storage.S3</c> adapter.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Storage.S3";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this adapter.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
