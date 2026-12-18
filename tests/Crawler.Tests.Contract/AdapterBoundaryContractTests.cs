using System.Reflection;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class AdapterBoundaryContractTests
{
    private static readonly Dictionary<string, Assembly> AdapterAssemblies = new(StringComparer.Ordinal)
    {
        [Crawler.Persistence.PostgreSql.AssemblyMarker.AssemblyName] = Crawler.Persistence.PostgreSql.AssemblyMarker.Assembly,
        [Crawler.Persistence.Sqlite.AssemblyMarker.AssemblyName] = Crawler.Persistence.Sqlite.AssemblyMarker.Assembly,
        [Crawler.Storage.Local.AssemblyMarker.AssemblyName] = Crawler.Storage.Local.AssemblyMarker.Assembly,
        [Crawler.Storage.S3.AssemblyMarker.AssemblyName] = Crawler.Storage.S3.AssemblyMarker.Assembly,
        [Crawler.Coordination.Redis.AssemblyMarker.AssemblyName] = Crawler.Coordination.Redis.AssemblyMarker.Assembly,
        [Crawler.Messaging.RabbitMq.AssemblyMarker.AssemblyName] = Crawler.Messaging.RabbitMq.AssemblyMarker.Assembly,
        [Crawler.Messaging.Kafka.AssemblyMarker.AssemblyName] = Crawler.Messaging.Kafka.AssemblyMarker.Assembly,
        [Crawler.Transport.Downloader.AssemblyMarker.AssemblyName] = Crawler.Transport.Downloader.AssemblyMarker.Assembly,
        [Crawler.Transport.Playwright.AssemblyMarker.AssemblyName] = Crawler.Transport.Playwright.AssemblyMarker.Assembly,
    };

    [Theory]
    [InlineData(Crawler.Persistence.PostgreSql.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Persistence.Sqlite.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Storage.Local.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Storage.S3.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Coordination.Redis.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Messaging.RabbitMq.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Messaging.Kafka.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Transport.Downloader.AssemblyMarker.AssemblyName)]
    [InlineData(Crawler.Transport.Playwright.AssemblyMarker.AssemblyName)]
    public void AdapterAssembly_LoadsCleanly_AndReferencesNoOtherCrawlerModuleExceptAbstractions(
        string expectedAssemblyName)
    {
        var assembly = AdapterAssemblies[expectedAssemblyName];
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
                $"Adapter {expectedAssemblyName} has forbidden compiled Crawler references: {string.Join(", ", forbiddenRefs)}");
        }
    }
}
