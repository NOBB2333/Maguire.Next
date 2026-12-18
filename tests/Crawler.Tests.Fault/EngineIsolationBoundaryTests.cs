using System.Reflection;
using Xunit;

namespace Crawler.Tests.Fault;

public sealed class EngineIsolationBoundaryTests
{
    private static readonly Dictionary<string, Assembly> CoreEngineAssemblies = new(StringComparer.Ordinal)
    {
        [Crawler.Runtime.AssemblyMarker.AssemblyName] = Crawler.Runtime.AssemblyMarker.Assembly,
        [Crawler.Frontier.AssemblyMarker.AssemblyName] = Crawler.Frontier.AssemblyMarker.Assembly,
        [Crawler.Scheduling.AssemblyMarker.AssemblyName] = Crawler.Scheduling.AssemblyMarker.Assembly,
        [Crawler.Cluster.AssemblyMarker.AssemblyName] = Crawler.Cluster.AssemblyMarker.Assembly,
    };

    [Theory]
    [InlineData(Crawler.Runtime.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Frontier.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Scheduling.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Cluster.AssemblyMarker.AssemblyName)]
    public void CoreEngineAssembly_HasNoHorizontalCompiledCrawlerReferences(string expectedAssemblyName)
    {
        var assembly = CoreEngineAssemblies[expectedAssemblyName];
        Assert.Equal(expectedAssemblyName, assembly.GetName().Name);

        var forbiddenRefs = assembly
            .GetReferencedAssemblies()
            .Select(static r => r.Name)
            .Where(static name =>
                name is not null &&
                name.StartsWith("Crawler.", StringComparison.OrdinalIgnoreCase) &&
                !string.Equals(name, "Crawler.Abstractions", StringComparison.OrdinalIgnoreCase))
            .ToList();

        if (forbiddenRefs.Count > 0)
        {
            Assert.Fail(
                $"Core engine {expectedAssemblyName} has forbidden horizontal Crawler references: {string.Join(", ", forbiddenRefs)}");
        }
    }
}
