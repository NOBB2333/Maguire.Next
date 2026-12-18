using System.Reflection;

namespace Crawler.Messaging.RabbitMq;

/// <summary>
/// Assembly identity marker for the <c>Crawler.Messaging.RabbitMq</c> adapter.
/// </summary>
public static class AssemblyMarker
{
    /// <summary>
    /// Gets the canonical assembly name.
    /// </summary>
    public const string AssemblyName = "Crawler.Messaging.RabbitMq";

    /// <summary>
    /// Gets the <see cref="System.Reflection.Assembly"/> instance for this adapter.
    /// </summary>
    public static Assembly Assembly => typeof(AssemblyMarker).Assembly;
}
