using System.Net.Http;
using System.Reflection;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;
using Crawler.Parsing;
using Crawler.Transport.Http;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class TransportAndParsingContractTests
{
    [Fact]
    public void TransportAndParsingAssemblies_ReferenceOnlyAbstractionsAmongCrawlerModules()
    {
        Assembly[] modules =
        [
            typeof(StandardHttpTransport).Assembly,
            typeof(ContentParserRouter).Assembly,
        ];

        foreach (var assembly in modules)
        {
            var forbidden = assembly
                .GetReferencedAssemblies()
                .Select(static r => r.Name)
                .Where(static name =>
                    name is not null &&
                    name.StartsWith("Crawler.", StringComparison.OrdinalIgnoreCase) &&
                    !string.Equals(name, "Crawler.Abstractions", StringComparison.OrdinalIgnoreCase))
                .ToList();

            Assert.Empty(forbidden);
        }
    }

    [Fact]
    public void ITransportContract_ExposesNoConcreteHttpClientOrHttpResponseMessage()
    {
        var transportType = typeof(ITransport);
        foreach (var method in transportType.GetMethods())
        {
            Assert.NotEqual(typeof(HttpClient), method.ReturnType);
            Assert.NotEqual(typeof(HttpResponseMessage), method.ReturnType);
            foreach (var param in method.GetParameters())
            {
                Assert.NotEqual(typeof(HttpClient), param.ParameterType);
                Assert.NotEqual(typeof(HttpResponseMessage), param.ParameterType);
            }
        }

        using var transport = new StandardHttpTransport();
        ITransport port = transport;
        Assert.Equal(StandardHttpTransport.DefaultTransportId, port.TransportId);
        Assert.True(port.Capabilities.HasFlag(TransportCapabilities.Http11));
        Assert.True(port.Capabilities.HasFlag(TransportCapabilities.Streaming));
        Assert.True(port.Capabilities.HasFlag(TransportCapabilities.RangeRequests));
    }

    [Fact]
    public async Task ParsingPortsContract_AllBuiltInParsersFulfillAbstractionsInterfaces()
    {
        var router = new ContentParserRouter();

        IJsonStreamParser jsonPort = router.JsonParser;
        IHtmlDocumentParser htmlPort = router.HtmlParser;
        ICsvStreamParser csvPort = router.CsvParser;
        IContentParser xmlPort = router.XmlParser;
        IContentParser routerPort = router;

        Assert.True(jsonPort.CanParse("application/json"));
        Assert.True(htmlPort.CanParse("text/html"));
        Assert.True(csvPort.CanParse("text/csv"));
        Assert.True(xmlPort.CanParse("application/xml"));
        Assert.True(routerPort.CanParse("application/problem+json"));

        using var jsonStream = new MemoryStream(Encoding.UTF8.GetBytes("{\"ok\":true}"));
        var dict = await jsonPort.ReadAsync<Dictionary<string, bool>>(jsonStream);
        Assert.NotNull(dict);
        Assert.True(dict!["ok"]);

        var matches = await htmlPort.SelectAllAsync(Encoding.UTF8.GetBytes("<a href='/x' class='k'>Hi</a>"), "a.k");
        Assert.Single(matches);
        Assert.Equal("Hi", matches[0].TextContent);
        Assert.Equal("/x", matches[0].Attributes["href"]);

        using var csvStream = new MemoryStream(Encoding.UTF8.GetBytes("a,b\n1,2\n"));
        var rows = new List<IReadOnlyList<string>>();
        await foreach (var row in csvPort.ReadRowsAsync(csvStream, hasHeader: true))
        {
            rows.Add(row);
        }

        Assert.Single(rows);
        Assert.Equal(["1", "2"], rows[0]);
    }
}
