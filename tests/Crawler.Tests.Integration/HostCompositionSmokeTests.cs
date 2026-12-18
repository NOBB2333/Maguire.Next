using Xunit;

namespace Crawler.Tests.Integration;

public sealed class HostCompositionSmokeTests
{
    [Fact]
    public void HostAndCompositionRootAssemblies_LoadWithCanonicalNames()
    {
        Assert.Equal("Crawler.Host", Crawler.Host.HostAssemblyMarker.Assembly.GetName().Name);
        Assert.Equal("Crawler.Hosting", Crawler.Hosting.AssemblyMarker.Assembly.GetName().Name);
        Assert.Equal("Crawler.Sdk", Crawler.Sdk.AssemblyMarker.Assembly.GetName().Name);
        Assert.Equal("Crawler.Abstractions", Crawler.Abstractions.AssemblyMarker.Assembly.GetName().Name);
    }
}
