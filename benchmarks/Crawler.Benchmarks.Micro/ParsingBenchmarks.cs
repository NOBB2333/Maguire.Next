using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using BenchmarkDotNet.Attributes;
using Crawler.Parsing;

namespace Crawler.Benchmarks.Micro;

/// <summary>
/// Benchmark DTO matching the synthetic catalog item shape for 10 KiB JSON parsing benchmarks.
/// </summary>
public sealed record BenchmarkCatalogItem(int Id, string Sku, string Title, decimal Price, string DetailPath);

/// <summary>
/// Benchmark DTO representing a ~10 KiB JSON catalog page with 80 items.
/// </summary>
public sealed record BenchmarkCatalogDocument(
    IReadOnlyList<BenchmarkCatalogItem> Items,
    string Cursor,
    string? NextCursor,
    int TotalItems);

/// <summary>
/// Source-generated System.Text.Json metadata for zero-reflection JSON parsing comparison (§10.2).
/// </summary>
[JsonSourceGenerationOptions(PropertyNameCaseInsensitive = true, PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(BenchmarkCatalogDocument))]
[JsonSerializable(typeof(BenchmarkCatalogItem))]
internal sealed partial class BenchmarkJsonContext : JsonSerializerContext;

/// <summary>
/// Microbenchmarks for §10.2 &amp; W02 content parsing:
/// <see cref="Utf8JsonContentParser"/> (~10 KiB JSON, sourcegen vs reflection),
/// <see cref="AngleSharpHtmlParser"/> (golden CSS selectors),
/// <see cref="XmlForwardContentParser"/> (forward-only XXE-hardened stream), and
/// <see cref="CsvStreamContentParser"/> (quoted multiline CSV stream).
/// </summary>
[MemoryDiagnoser]
public class ParsingBenchmarks
{
    private static readonly Uri HtmlBaseUri = new("https://catalog.example.test/api/html/product/42", UriKind.Absolute);

    private static readonly IReadOnlyDictionary<string, HtmlFieldSelector> ProductGoldenSelectors =
        new Dictionary<string, HtmlFieldSelector>(StringComparer.Ordinal)
        {
            ["sku"] = new("article.product", AttributeName: "data-sku"),
            ["title"] = new("h1.title"),
            ["price"] = new("span.price"),
            ["currency"] = new("span.price", AttributeName: "data-currency"),
            ["specs"] = new("ul.specs li", AllMatches: true),
            ["links"] = new("nav.links a.related", AttributeName: "href", ResolveAsUrl: true, AllMatches: true),
        };

    private Utf8JsonContentParser _jsonParser = null!;
    private AngleSharpHtmlParser _htmlParser = null!;
    private XmlForwardContentParser _xmlParser = null!;
    private CsvStreamContentParser _csvParser = null!;

    private byte[] _json10KiB = null!;
    private byte[] _htmlProduct = null!;
    private byte[] _xmlFeed = null!;
    private byte[] _csv100Rows = null!;

    /// <summary>Gets the exact byte size of the synthetic ~10 KiB JSON payload.</summary>
    public int JsonPayloadBytes => _json10KiB.Length;

    /// <summary>Gets the exact byte size of the synthetic HTML product payload.</summary>
    public int HtmlPayloadBytes => _htmlProduct.Length;

    /// <summary>Gets the exact byte size of the synthetic XML feed payload.</summary>
    public int XmlPayloadBytes => _xmlFeed.Length;

    /// <summary>Gets the exact byte size of the synthetic CSV payload.</summary>
    public int CsvPayloadBytes => _csv100Rows.Length;

    [GlobalSetup]
    public void Setup()
    {
        _jsonParser = new Utf8JsonContentParser();
        _htmlParser = new AngleSharpHtmlParser();
        _xmlParser = new XmlForwardContentParser();
        _csvParser = new CsvStreamContentParser();

        // Build ~10 KiB JSON payload (80 catalog items).
        var items = new BenchmarkCatalogItem[80];
        for (var i = 0; i < items.Length; i++)
        {
            var id = i + 1;
            items[i] = new BenchmarkCatalogItem(
                Id: id,
                Sku: string.Create(CultureInfo.InvariantCulture, $"SKU-{id:D5}"),
                Title: string.Create(CultureInfo.InvariantCulture, $"Synthetic Product #{id} Standard Edition"),
                Price: Math.Round(10.00m + (id * 1.25m), 2),
                DetailPath: string.Create(CultureInfo.InvariantCulture, $"/api/html/product/{id}"));
        }

        var doc = new BenchmarkCatalogDocument(items, Cursor: "0", NextCursor: "80", TotalItems: 1000);
        _json10KiB = JsonSerializer.SerializeToUtf8Bytes(doc, BenchmarkJsonContext.Default.BenchmarkCatalogDocument);

        // Build realistic HTML product page with golden selectors + extra sections (~8 KiB).
        var htmlSb = new StringBuilder(8192);
        htmlSb.Append("""
            <!DOCTYPE html>
            <html lang="en">
            <head>
              <meta charset="utf-8" />
              <title>Synthetic Product #42</title>
            </head>
            <body>
              <article class="product" data-sku="SKU-00042">
                <h1 class="title">Synthetic Product #42</h1>
                <span class="price" data-currency="USD">62.50</span>
                <ul class="specs">
                  <li>Weight: 142g</li>
                  <li>Batch: B-042</li>
                  <li>Origin: Synthetic &amp; Verified</li>
                </ul>
                <nav class="links">
                  <a class="related" href="../catalog?cursor=0">Back to Catalog</a>
                  <a class="related" href="/api/html/product/43">Next Product</a>
                  <a class="related" href="images/42.png">Product Image</a>
                </nav>
                <section class="reviews">
            """);
        for (var r = 1; r <= 40; r++)
        {
            htmlSb.Append(CultureInfo.InvariantCulture, $"      <div class=\"review\" data-review=\"{r}\"><h3>Review #{r}</h3><p>Deterministic synthetic review content paragraph for item SKU-00042 testing DOM traversal fidelity.</p></div>\n");
        }

        htmlSb.Append("    </section>\n  </article>\n</body>\n</html>\n");
        _htmlProduct = Encoding.UTF8.GetBytes(htmlSb.ToString());

        // Build realistic ~10 KiB XML feed (80 <item> nodes).
        var xmlSb = new StringBuilder(10240);
        xmlSb.Append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<feed version=\"1\">\n");
        for (var i = 1; i <= 80; i++)
        {
            var price = Math.Round(10.00m + (i * 1.25m), 2);
            xmlSb.Append(CultureInfo.InvariantCulture, $"  <item id=\"{i}\"><sku>SKU-{i:D5}</sku><title>Synthetic Product #{i}</title><price>{price:F2}</price></item>\n");
        }

        xmlSb.Append("</feed>");
        _xmlFeed = Encoding.UTF8.GetBytes(xmlSb.ToString());

        // Build realistic ~10 KiB CSV with 100 quoted multiline rows.
        var csvSb = new StringBuilder(10240);
        csvSb.Append("id,sku,description,price\n");
        for (var i = 1; i <= 100; i++)
        {
            var price = Math.Round(10.00m + (i * 1.25m), 2);
            csvSb.Append(CultureInfo.InvariantCulture, $"{i},SKU-{i:D5},\"Line 1 for SKU-{i:D5}\nLine 2, \"\"quoted\"\" standard item\",{price:F2}\n");
        }

        _csv100Rows = Encoding.UTF8.GetBytes(csvSb.ToString());
    }

    [Benchmark(Baseline = true)]
    public int Utf8JsonContentParser_10KiB_SourceGen()
    {
        var parsed = _jsonParser.Read<BenchmarkCatalogDocument>(
            _json10KiB,
            BenchmarkJsonContext.Default.BenchmarkCatalogDocument);
        if (parsed is null || parsed.Items.Count != 80)
        {
            throw new InvalidOperationException("JSON source-gen golden count mismatch.");
        }

        return parsed.Items.Count;
    }

    [Benchmark]
    public int Utf8JsonContentParser_10KiB_Default()
    {
        var parsed = _jsonParser.Read<BenchmarkCatalogDocument>(_json10KiB);
        if (parsed is null || parsed.Items.Count != 80)
        {
            throw new InvalidOperationException("JSON default golden count mismatch.");
        }

        return parsed.Items.Count;
    }

    [Benchmark]
    public async Task<int> AngleSharpHtmlParser_GoldenSelectors()
    {
        var fields = await _htmlParser.ExtractFieldsAsync(
            _htmlProduct,
            ProductGoldenSelectors,
            baseUri: HtmlBaseUri).ConfigureAwait(false);
        if (fields["sku"].Count != 1 ||
            !string.Equals(fields["sku"][0], "SKU-00042", StringComparison.Ordinal) ||
            fields["specs"].Count != 3 ||
            fields["links"].Count != 3)
        {
            throw new InvalidOperationException("HTML golden extraction mismatch.");
        }

        return fields["specs"].Count + fields["links"].Count;
    }

    [Benchmark]
    public async Task<int> XmlForwardContentParser_80Items()
    {
        var elements = await _xmlParser.ReadElementsAsync(_xmlFeed, "item").ConfigureAwait(false);
        if (elements.Count != 80)
        {
            throw new InvalidOperationException($"XML golden count mismatch: expected 80, got {elements.Count}.");
        }

        return elements.Count;
    }

    [Benchmark]
    public async Task<int> CsvStreamContentParser_100Rows()
    {
        using var ms = new MemoryStream(_csv100Rows, writable: false);
        var count = 0;
        await foreach (var row in _csvParser.ReadRowsAsync(ms, hasHeader: true).ConfigureAwait(false))
        {
            if (row.Count != 4)
            {
                throw new InvalidOperationException($"CSV golden column count mismatch: got {row.Count}.");
            }

            count++;
        }

        if (count != 100)
        {
            throw new InvalidOperationException($"CSV golden row count mismatch: expected 100, got {count}.");
        }

        return count;
    }
}
