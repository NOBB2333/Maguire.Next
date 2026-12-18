using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Crawler.Abstractions.Ports;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Parsing;
using Xunit;

namespace Crawler.Tests.Unit;

[JsonSerializable(typeof(ParsingTests.SampleItem))]
[JsonSerializable(typeof(ParsingTests.NestedNode))]
internal sealed partial class ParsingTestsJsonContext : JsonSerializerContext;

public sealed class ParsingTests
{
    public sealed record SampleItem(int Id, string Sku, decimal Price);

    public sealed class NestedNode
    {
        public NestedNode? Child { get; set; }
    }

    public sealed class SampleCsvRow
    {
        public int Id { get; set; }

        public string Sku { get; set; } = string.Empty;

        public string Description { get; set; } = string.Empty;

        public decimal Price { get; set; }
    }

    public sealed record SampleCsvRecord(int Id, string Sku, string Description, decimal Price);

    public sealed class ThrowingCsvRow
    {
        public ThrowingCsvRow() => throw new InvalidOperationException("Simulated ctor failure");
    }

    [Fact]
    public async Task Utf8JsonContentParser_StreamsSingleObjects_Arrays_AndNdjson_EnforcesPerElementCapsAndComments()
    {
        var parser = new Utf8JsonContentParser(new JsonParserOptions
        {
            MaxDepth = 4,
            MaxPayloadBytes = 4096,
        });

        // 1. Single object from ReadOnlyMemory<byte> (with UTF-8 BOM)
        var bomJson = Encoding.UTF8.GetPreamble().Concat(Encoding.UTF8.GetBytes("{\"id\":7,\"sku\":\"SKU-7\",\"price\":19.50}")).ToArray();
        var item = parser.Read<SampleItem>(bomJson);
        Assert.NotNull(item);
        Assert.Equal(7, item!.Id);
        Assert.Equal("SKU-7", item.Sku);
        Assert.Equal(19.50m, item.Price);

        // 2. Single object from Stream
        using (var singleStream = new MemoryStream(Encoding.UTF8.GetBytes("{\"id\":8,\"sku\":\"SKU-8\",\"price\":20.00}")))
        {
            var streamed = await parser.ReadAsync<SampleItem>(singleStream);
            Assert.NotNull(streamed);
            Assert.Equal("SKU-8", streamed!.Sku);
        }

        // 3. NDJSON streaming (skips blank lines, does not buffer whole file)
        var ndjson = "{\"id\":1,\"sku\":\"A\",\"price\":1.0}\n\n{\"id\":2,\"sku\":\"B\",\"price\":2.5}\r\n{\"id\":3,\"sku\":\"C\",\"price\":3.75}";
        using (var ndjsonStream = new MemoryStream(Encoding.UTF8.GetBytes(ndjson)))
        {
            var items = new List<SampleItem>();
            await foreach (var entry in parser.ParseNdjsonAsync<SampleItem>(ndjsonStream))
            {
                items.Add(entry);
            }

            Assert.Equal(3, items.Count);
            Assert.Equal("B", items[1].Sku);
            Assert.Equal(3.75m, items[2].Price);
        }

        // 4. ReadSequenceAsync auto-detects JSON array vs NDJSON
        var arrayJson = "[{\"id\":10,\"sku\":\"X\",\"price\":5.0},{\"id\":11,\"sku\":\"Y\",\"price\":6.0}]";
        using (var arrayStream = new MemoryStream(Encoding.UTF8.GetBytes(arrayJson)))
        {
            var items = new List<SampleItem>();
            await foreach (var entry in parser.ReadSequenceAsync<SampleItem>(arrayStream))
            {
                items.Add(entry);
            }

            Assert.Equal(2, items.Count);
            Assert.Equal("Y", items[1].Sku);
        }

        // 5. WP04A-09: Per-element MaxPayloadBytes & MaxDepth enforced on JSON arrays EVEN with custom JsonTypeInfo!
        var tightArrayParser = new Utf8JsonContentParser(new JsonParserOptions
        {
            MaxDepth = 3,
            MaxPayloadBytes = 64,
        });

        // 20 small elements (~660 bytes total > 64) MUST succeed because each element is <= 64 bytes!
        var manySmall = "[" + string.Join(",", Enumerable.Range(1, 20).Select(static i => $"{{\"id\":{i},\"sku\":\"S{i}\",\"price\":1.5}}")) + "]";
        using (var manySmallStream = new MemoryStream(Encoding.UTF8.GetBytes(manySmall)))
        {
            var count = 0;
            await foreach (var _ in tightArrayParser.ReadSequenceAsync(manySmallStream, ParsingTestsJsonContext.Default.SampleItem))
            {
                count++;
            }

            Assert.Equal(20, count);
        }

        // Single element > 64 bytes inside JSON array MUST throw ContentParseException!
        var bigElementArray = "[{\"id\":1,\"sku\":\"OK\",\"price\":1},{\"id\":2,\"sku\":\"" + new string('Z', 100) + "\",\"price\":2}]";
        using (var bigElemStream = new MemoryStream(Encoding.UTF8.GetBytes(bigElementArray)))
        {
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in tightArrayParser.ReadSequenceAsync(bigElemStream, ParsingTestsJsonContext.Default.SampleItem))
                {
                }
            });
        }

        // Deep element (> MaxDepth=3) inside JSON array MUST throw ContentParseException EVEN with default JsonTypeInfo (MaxDepth=64)!
        var deepArray = "[{\"child\":{\"child\":{\"child\":{\"child\":null}}}}]";
        using (var deepArrayStream = new MemoryStream(Encoding.UTF8.GetBytes(deepArray)))
        {
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in tightArrayParser.ReadSequenceAsync(deepArrayStream, ParsingTestsJsonContext.Default.NestedNode))
                {
                }
            });
        }

        // 6. WP04A-14: JsonCommentHandling.Allow works cleanly with leading/inline/trailing comments on Read & ReadSequenceAsync!
        var commentParser = new Utf8JsonContentParser(new JsonParserOptions
        {
            MaxDepth = 8,
            CommentHandling = JsonCommentHandling.Allow,
        });
        var commentedBytes = Encoding.UTF8.GetBytes("/* lead */ {\"id\":99,\"sku\":\"CMT\",\"price\":1.25} // trail\n");
        var commentedItem = commentParser.Read<SampleItem>(commentedBytes);
        Assert.NotNull(commentedItem);
        Assert.Equal("CMT", commentedItem!.Sku);

        // Also test CommentHandling.Allow with ValidateStrictSingleJsonDocument (via looser JsonTypeInfo) & JSON arrays!
        var allowCommentParser = new Utf8JsonContentParser(new JsonParserOptions
        {
            MaxDepth = 4,
            CommentHandling = JsonCommentHandling.Allow,
        });
        var allowCommentOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            MaxDepth = 64,
            ReadCommentHandling = JsonCommentHandling.Skip,
        };
        var allowCommentCtx = new ParsingTestsJsonContext(allowCommentOptions);
        var commentedTyped = allowCommentParser.Read(commentedBytes, allowCommentCtx.SampleItem);
        Assert.NotNull(commentedTyped);
        Assert.Equal(99, commentedTyped!.Id);

        var commentedArrayBytes = Encoding.UTF8.GetBytes("/* a */ [ /* b */ {\"id\":1,\"sku\":\"C1\",\"price\":1.0} /* c */ ] /* d */");
        using (var cmtArrStream = new MemoryStream(commentedArrayBytes))
        {
            var cmtList = new List<SampleItem>();
            await foreach (var entry in allowCommentParser.ReadSequenceAsync(cmtArrStream, allowCommentCtx.SampleItem))
            {
                cmtList.Add(entry);
            }

            Assert.Single(cmtList);
            Assert.Equal("C1", cmtList[0].Sku);
        }

        // 7. Malformed JSON MUST throw ContentParseException (never silent empty success)
        Assert.Throws<ContentParseException>(() => parser.Read<SampleItem>(Encoding.UTF8.GetBytes("{\"id\":1,")));
        Assert.Throws<ContentParseException>(() => parser.Read<SampleItem>(Encoding.UTF8.GetBytes("   ")));
        Assert.Throws<ContentParseException>(() => parser.Read<SampleItem>(Encoding.UTF8.GetBytes("{\"id\":1}{\"id\":2}")));

        using (var badNdjson = new MemoryStream(Encoding.UTF8.GetBytes("{\"id\":1,\"sku\":\"OK\",\"price\":1}\n{bad-json}\n")))
        {
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in parser.ParseNdjsonAsync<SampleItem>(badNdjson))
                {
                }
            });
        }

        // 8. MaxDepth exceeded throws ContentParseException
        var deepJson = Encoding.UTF8.GetBytes("{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":1}}}}}");
        Assert.Throws<ContentParseException>(() => parser.Read<object>(deepJson));

        // 9. MaxPayloadBytes exceeded throws ContentParseException
        var oversized = Encoding.UTF8.GetBytes("{\"s\":\"" + new string('x', 5000) + "\"}");
        Assert.Throws<ContentParseException>(() => parser.Read<object>(oversized));

        // 10. WP04A-19: Force ParseJsonArrayAsync buffer growth (>16 KiB) followed by MaxStreamBytes violation,
        // stream IOException, and cancellation — must handle cleanly with zero ArrayPool double-return!
        var growthPayload = Encoding.UTF8.GetBytes(
            "[{\"id\":1,\"sku\":\"" + new string('A', 24 * 1024) + "\",\"price\":1.0}]");

        var maxStreamParser = new Utf8JsonContentParser(new JsonParserOptions
        {
            MaxPayloadBytes = 64 * 1024,
            MaxStreamBytes = 20 * 1024, // Forces Grow(>16 KiB) then trips MaxStreamBytes!
        });
        for (var iter = 0; iter < 4; iter++)
        {
            using var chunked = new ChunkedFaultingStream(growthPayload, maxBytesPerRead: 8192);
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in maxStreamParser.ReadSequenceAsync<SampleItem>(chunked))
                {
                }
            });
        }

        var ioParser = new Utf8JsonContentParser(new JsonParserOptions { MaxPayloadBytes = 64 * 1024 });
        for (var iter = 0; iter < 4; iter++)
        {
            // Throws IOException right AFTER the 16 KiB buffer has been grown on read #3!
            using var faulting = new ChunkedFaultingStream(growthPayload, maxBytesPerRead: 8192, throwIoAfterBytes: 16384);
            await Assert.ThrowsAsync<IOException>(async () =>
            {
                await foreach (var _ in ioParser.ReadSequenceAsync<SampleItem>(faulting))
                {
                }
            });
        }

        using var cancelCts = new CancellationTokenSource();
        using var cancelStream = new ChunkedFaultingStream(
            growthPayload,
            maxBytesPerRead: 8192,
            cancelAfterBytes: 16384,
            ctsToCancel: cancelCts);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (var _ in ioParser.ReadSequenceAsync<SampleItem>(cancelStream, ct: cancelCts.Token))
            {
            }
        });
    }

    [Fact]
    public async Task AngleSharpHtmlParser_MatchesGoldenOutputOnValidAndMalformedHtml5_HardensBaseHref_AndRejectsInvalidSelectors()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var http = new HttpClient { BaseAddress = server.BaseAddress };

        var parser = new AngleSharpHtmlParser(new HtmlContentParserOptions { MaxDocumentBytes = 64 * 1024 });
        var golden = WorkloadGoldenData.GetExpectedProductHtml(42);
        var baseUri = new Uri(server.BaseAddress, "/api/html/product/42");

        var validHtmlBytes = await http.GetByteArrayAsync("/api/html/product/42");
        var malformedHtmlBytes = await http.GetByteArrayAsync("/api/html/product/42?malformed=true");

        var fieldSpec = new Dictionary<string, HtmlFieldSelector>(StringComparer.Ordinal)
        {
            ["title"] = new("h1.title"),
            ["price"] = new("span.price"),
            ["currency"] = new("span.price", AttributeName: "data-currency"),
            ["sku"] = new("article.product", AttributeName: "data-sku"),
            ["specs"] = new("ul.specs li", AllMatches: true),
            ["links"] = new("a.related", AttributeName: "href", ResolveAsUrl: true, AllMatches: true),
        };

        var validFields = await parser.ExtractFieldsAsync(validHtmlBytes, fieldSpec, baseUri);
        var malformedFields = await parser.ExtractFieldsAsync(malformedHtmlBytes, fieldSpec, baseUri);

        foreach (var extracted in new[] { validFields, malformedFields })
        {
            Assert.Equal([golden.Title], extracted["title"]);
            Assert.Equal([golden.PriceText], extracted["price"]);
            Assert.Equal([golden.Currency], extracted["currency"]);
            Assert.Equal([golden.Sku], extracted["sku"]);
            Assert.Equal(golden.Specs, extracted["specs"]);
            Assert.Equal(
                [
                    new Uri(server.BaseAddress, "/api/html/catalog?cursor=0").AbsoluteUri,
                    new Uri(server.BaseAddress, "/api/html/product/43").AbsoluteUri,
                    new Uri(server.BaseAddress, "/api/html/product/images/42.png").AbsoluteUri,
                ],
                extracted["links"]);
        }

        // WP04A-10: Malicious <base href="file:///etc/"> and <base href="javascript:alert(1)"> MUST be ignored!
        var pageBase = new Uri("https://shop.example.com/p/1");
        var fileBaseHtml = Encoding.UTF8.GetBytes("<html><head><base href=\"file:///etc/\"></head><body><a href=\"passwd\">x</a></body></html>");
        var fileBaseLinks = await parser.ExtractLinksAsync(fileBaseHtml, pageBase);
        Assert.Single(fileBaseLinks);
        Assert.Equal(new Uri("https://shop.example.com/p/passwd"), fileBaseLinks[0].ResolvedUri);

        var jsBaseHtml = Encoding.UTF8.GetBytes("<html><head><base href=\"javascript:alert(1)\"></head><body><a href=\"next\">x</a></body></html>");
        var jsBaseLinks = await parser.ExtractLinksAsync(jsBaseHtml, pageBase);
        Assert.Single(jsBaseLinks);
        Assert.Equal(new Uri("https://shop.example.com/p/next"), jsBaseLinks[0].ResolvedUri);

        // WP04A-10: Protocol-relative <base href="//cdn.example.com/dir/"> resolves cleanly to https://cdn.example.com/dir/
        var protoRelBaseHtml = Encoding.UTF8.GetBytes("<html><head><base href=\"//cdn.example.com/dir/\"></head><body><a href=\"img.png\">x</a></body></html>");
        var protoRelLinks = await parser.ExtractLinksAsync(protoRelBaseHtml, pageBase);
        Assert.Single(protoRelLinks);
        Assert.Equal(new Uri("https://cdn.example.com/dir/img.png"), protoRelLinks[0].ResolvedUri);

        // Non-HTTP(S) baseUri returns null in ResolveUrl
        Assert.Null(AngleSharpHtmlParser.ResolveUrl(new Uri("file:///etc/passwd"), "shadow"));
        Assert.Null(AngleSharpHtmlParser.ResolveUrl(pageBase, "javascript:alert(1)"));
        Assert.Equal(
            new Uri("https://cdn.example.com/a.png"),
            AngleSharpHtmlParser.ResolveUrl(pageBase, "//cdn.example.com/a.png"));

        // UTF-8 CJK/Unicode text without explicit <meta charset>
        var unicodeHtml = Encoding.UTF8.GetBytes("<h1 class='u'>测试商品 Café</h1>");
        var unicodeText = await parser.QueryAllTextAsync(unicodeHtml, "h1.u");
        Assert.Equal(["测试商品 Café"], unicodeText);

        // Invalid CSS selector MUST throw ContentParseException
        await Assert.ThrowsAsync<ContentParseException>(
            async () => await parser.ExtractTextAsync(validHtmlBytes, "div >> [invalid"));

        // Document exceeding MaxDocumentBytes MUST throw ContentParseException
        var oversizedHtml = new byte[70 * 1024];
        Array.Fill(oversizedHtml, (byte)'a');
        await Assert.ThrowsAsync<ContentParseException>(
            async () => await parser.ExtractTextAsync(oversizedHtml, "h1"));
    }

    [Fact]
    public async Task XmlForwardContentParser_ExtractsElementsForwardOnly_AndRejectsXxeBillionLaughsAndExcessDepth()
    {
        var parser = new XmlForwardContentParser(new XmlParserOptions
        {
            MaxDepth = 5,
            MaxCharactersInDocument = 64 * 1024,
        });

        var validXml = """
            <?xml version="1.0" encoding="utf-8"?>
            <feed version="1">
              <item id="1"><sku>SKU-00001</sku><price>11.25</price></item>
              <item id="2"><sku>SKU-00002</sku><price>12.50</price></item>
            </feed>
            """;

        var items = await parser.ReadElementsAsync(Encoding.UTF8.GetBytes(validXml), "item");
        Assert.Equal(2, items.Count);
        Assert.Equal("1", items[0].Attributes["id"]);
        Assert.Equal("SKU-00001", items[0].ChildElements["sku"]);
        Assert.Equal("12.50", items[1].ChildElements["price"]);

        // XXE external entity attack MUST be rejected!
        var xxeXml = """
            <?xml version="1.0" encoding="utf-8"?>
            <!DOCTYPE foo [ <!ENTITY xxe SYSTEM "file:///etc/passwd"> ]>
            <feed><item>&xxe;</item></feed>
            """;
        await Assert.ThrowsAsync<ContentParseException>(
            async () => await parser.ReadElementsAsync(Encoding.UTF8.GetBytes(xxeXml), "item"));

        // Billion-laughs DTD expansion attack MUST be rejected!
        var billionLaughs = """
            <?xml version="1.0"?>
            <!DOCTYPE lolz [
              <!ENTITY lol "lol">
              <!ENTITY lol2 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">
            ]>
            <feed><item>&lol2;</item></feed>
            """;
        await Assert.ThrowsAsync<ContentParseException>(
            async () => await parser.ReadElementsAsync(Encoding.UTF8.GetBytes(billionLaughs), "item"));

        // Depth > MaxDepth (5) MUST be rejected!
        var deepXml = "<a><b><c><d><e><f><item>too deep</item></f></e></d></c></b></a>";
        await Assert.ThrowsAsync<ContentParseException>(
            async () => await parser.ReadElementsAsync(Encoding.UTF8.GetBytes(deepXml), "item"));

        // Malformed XML MUST be rejected!
        var brokenXml = "<feed><item><sku>unclosed</feed>";
        await Assert.ThrowsAsync<ContentParseException>(
            async () => await parser.ReadElementsAsync(Encoding.UTF8.GetBytes(brokenXml), "item"));
    }

    [Fact]
    public async Task CsvStreamContentParser_StreamsQuotedFields_EnforcesMaxFieldCount_AndWrapsFaultsWithoutLeakingValues()
    {
        var parser = new CsvStreamContentParser();
        var csv = "id,sku,description,price\n" +
                  "1,SKU-00001,\"Line 1 for SKU-00001\nLine 2, \"\"quoted\"\"\",11.25\n" +
                  "2,SKU-00002,\"Simple, value\",12.50\n";

        // 1. Dictionary streaming
        using (var ms = new MemoryStream(Encoding.UTF8.GetBytes(csv)))
        {
            var records = new List<IReadOnlyDictionary<string, string>>();
            await foreach (var record in parser.ReadRecordsAsDictionariesAsync(ms))
            {
                records.Add(record);
            }

            Assert.Equal(2, records.Count);
            Assert.Equal("SKU-00001", records[0]["sku"]);
            Assert.Equal("Line 1 for SKU-00001\nLine 2, \"quoted\"", records[0]["description"]);
            Assert.Equal("Simple, value", records[1]["description"]);
        }

        // 2. Typed mutable class streaming
        using (var ms = new MemoryStream(Encoding.UTF8.GetBytes(csv)))
        {
            var typed = new List<SampleCsvRow>();
            await foreach (var row in parser.ReadRecordsAsync<SampleCsvRow>(ms))
            {
                typed.Add(row);
            }

            Assert.Equal(2, typed.Count);
            Assert.Equal(11.25m, typed[0].Price);
            Assert.Equal("Line 1 for SKU-00001\nLine 2, \"quoted\"", typed[0].Description);
        }

        // 3. Primary-constructor record binding
        using (var ms = new MemoryStream(Encoding.UTF8.GetBytes(csv)))
        {
            var records = new List<SampleCsvRecord>();
            await foreach (var row in parser.ReadRecordsAsync<SampleCsvRecord>(ms))
            {
                records.Add(row);
            }

            Assert.Equal(2, records.Count);
            Assert.Equal("SKU-00001", records[0].Sku);
            Assert.Equal("Line 1 for SKU-00001\nLine 2, \"quoted\"", records[0].Description);
        }

        // 4. ICsvStreamParser.ReadRowsAsync
        using (var ms = new MemoryStream(Encoding.UTF8.GetBytes(csv)))
        {
            var rows = new List<IReadOnlyList<string>>();
            await foreach (var row in parser.ReadRowsAsync(ms, hasHeader: true))
            {
                rows.Add(row);
            }

            Assert.Equal(2, rows.Count);
            Assert.Equal("12.50", rows[1][3]);
        }

        // 5. Malformed CSV quoting throws ContentParseException
        var malformedCsv = "id,sku\n1,\"unclosed quote\n";
        using (var ms = new MemoryStream(Encoding.UTF8.GetBytes(malformedCsv)))
        {
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in parser.ReadRowsAsync(ms, hasHeader: true))
                {
                }
            });
        }

        // 6. WP04A-15: Header exceeding MaxFieldCount rejected on ReadRowsAsync; conversion fault omits raw value; TargetInvocationException wrapped!
        var tightCsvParser = new CsvStreamContentParser(new CsvParserOptions { MaxFieldCount = 2 });
        using (var wideHeaderMs = new MemoryStream(Encoding.UTF8.GetBytes("a,b,c\n1,2,3\n")))
        {
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in tightCsvParser.ReadRowsAsync(wideHeaderMs, hasHeader: true))
                {
                }
            });
        }

        using (var badValueMs = new MemoryStream(Encoding.UTF8.GetBytes("id,sku,description,price\nSECRET_RAW_TOKEN,A,B,1.0\n")))
        {
            var convEx = await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in parser.ReadRecordsAsync<SampleCsvRecord>(badValueMs))
                {
                }
            });
            Assert.DoesNotContain("SECRET_RAW_TOKEN", convEx.Message, StringComparison.Ordinal);
        }

        using (var ctorThrowMs = new MemoryStream(Encoding.UTF8.GetBytes("id\n1\n")))
        {
            await Assert.ThrowsAsync<ContentParseException>(async () =>
            {
                await foreach (var _ in parser.ReadRecordsAsync<ThrowingCsvRow>(ctorThrowMs))
                {
                }
            });
        }
    }

    [Fact]
    public async Task ContentParserRouter_RoutesByHint_CustomPrecedence_MediaType_Utf16Bom_AndQuoteAwareCsvSniffing()
    {
        var customJson = new CustomJsonOverrideParser();
        var router = new ContentParserRouter(additionalParsers: [customJson]);

        // 1. Explicit hint overrides declared media type
        var hinted = router.Route(mediaType: "text/plain", formatHint: ContentFormat.Xml);
        Assert.Equal(ContentFormat.Xml, hinted.Format);
        Assert.Equal("hint", hinted.DetectionSource);
        Assert.Same(router.XmlParser, hinted.Parser);

        // 2. WP04A-17: Custom registered parser takes precedence over built-in default on media-type match!
        var customHit = router.Route("application/vnd.custom+json");
        Assert.Same(customJson, customHit.Parser);
        Assert.Equal("media-type", customHit.DetectionSource);

        // 3. Declared HTTP media types
        Assert.Equal(ContentFormat.Json, router.Route("application/json; charset=utf-8").Format);
        Assert.Equal(ContentFormat.Ndjson, router.Route("application/x-ndjson").Format);
        Assert.Equal(ContentFormat.Html, router.Route("text/html; charset=utf-8").Format);
        Assert.Equal(ContentFormat.Html, router.Route("application/xhtml+xml").Format);
        Assert.Equal(ContentFormat.Xml, router.Route("application/xml").Format);
        Assert.Equal(ContentFormat.Csv, router.Route("text/csv").Format);
        Assert.Equal(ContentFormat.Binary, router.Route("image/png").Format);

        // 4. Bounded sniffing fallback when media type is absent or text/plain / application/octet-stream
        var jsonWithHtml = Encoding.UTF8.GetBytes("{\"snippet\":\"<html><body>not html</body></html>\"}");
        var sniffJson = router.Route("text/plain", jsonWithHtml);
        Assert.Equal(ContentFormat.Json, sniffJson.Format);
        Assert.Equal("sniff", sniffJson.DetectionSource);

        var ndjsonSample = Encoding.UTF8.GetBytes("{\"a\":1}\n{\"a\":2}\n");
        Assert.Equal(ContentFormat.Ndjson, router.Route(null, ndjsonSample).Format);

        var htmlSample = Encoding.UTF8.GetBytes("  <!DOCTYPE html><html><body>hi</body></html>");
        Assert.Equal(ContentFormat.Html, router.Route("application/octet-stream", htmlSample).Format);

        var xmlSample = Encoding.UTF8.GetBytes("<?xml version=\"1.0\"?><feed><item/></feed>");
        Assert.Equal(ContentFormat.Xml, router.Route(null, xmlSample).Format);

        // WP04A-17: UTF-16 LE & BE BOM documents MUST sniff as text formats, NOT Binary!
        var utf16LeHtml = Encoding.Unicode.GetPreamble().Concat(Encoding.Unicode.GetBytes("<!DOCTYPE html><html><body>Hi</body></html>")).ToArray();
        Assert.Equal(ContentFormat.Html, router.Route("text/plain", utf16LeHtml).Format);

        var utf16BeJson = Encoding.BigEndianUnicode.GetPreamble().Concat(Encoding.BigEndianUnicode.GetBytes("{\"k\":1}")).ToArray();
        Assert.Equal(ContentFormat.Json, router.Route("application/octet-stream", utf16BeJson).Format);

        // WP04A-17: Live /api/csv/items (with embedded newlines inside quotes!) MUST sniff as ContentFormat.Csv!
        await using var server = await WorkloadServerApp.StartAsync();
        using var http = new HttpClient { BaseAddress = server.BaseAddress };
        var liveCsvBytes = await http.GetByteArrayAsync("/api/csv/items?rows=4");
        var sniffedCsv = router.Route("text/plain", liveCsvBytes);
        Assert.Equal(ContentFormat.Csv, sniffedCsv.Format);
        Assert.Same(router.CsvParser, sniffedCsv.Parser);

        // Binary magic bytes (PNG header) MUST route to Binary
        byte[] pngHeader = [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
        var sniffBinary = router.Route("application/octet-stream", pngHeader);
        Assert.Equal(ContentFormat.Binary, sniffBinary.Format);
        Assert.Null(sniffBinary.Parser);

        // Unknown parserIdHint throws ContentParseException
        Assert.Throws<ContentParseException>(() => router.Route(parserIdHint: "nonexistent.parser"));
    }

    [Fact]
    public async Task LiveWorkloadServer_CatalogCsvAndXmlEndpoints_MatchGoldenOutputs()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var http = new HttpClient { BaseAddress = server.BaseAddress };

        var jsonParser = new Utf8JsonContentParser();
        var xmlParser = new XmlForwardContentParser();
        var csvParser = new CsvStreamContentParser();

        var collected = new List<WorkloadCatalogItem>();
        string? cursor = "0";
        while (cursor is not null)
        {
            await using var stream = await http.GetStreamAsync($"/api/catalog?cursor={cursor}&pageSize=7&totalItems=20");
            var page = await jsonParser.ReadAsync<WorkloadCatalogPage>(stream);
            Assert.NotNull(page);
            collected.AddRange(page!.Items);
            cursor = page.NextCursor;
        }

        Assert.Equal(WorkloadGoldenData.GetExpectedCatalog(20), collected);

        await using (var csvStream = await http.GetStreamAsync("/api/csv/items?rows=4"))
        {
            var rows = new List<SampleCsvRecord>();
            await foreach (var row in csvParser.ReadRecordsAsync<SampleCsvRecord>(csvStream))
            {
                rows.Add(row);
            }

            Assert.Equal(4, rows.Count);
            Assert.Equal("SKU-00001", rows[0].Sku);
            Assert.Contains("\nLine 2, \"quoted\"", rows[0].Description, StringComparison.Ordinal);
        }

        await using (var xmlStream = await http.GetStreamAsync("/api/xml/feed?items=3"))
        {
            var xmlItems = new List<XmlElementRecord>();
            await foreach (var element in xmlParser.ReadElementsAsync(xmlStream, "item"))
            {
                xmlItems.Add(element);
            }

            Assert.Equal(3, xmlItems.Count);
            Assert.Equal("SKU-00003", xmlItems[2].ChildElements["sku"]);
        }
    }

    private sealed class CustomJsonOverrideParser : IContentParser
    {
        public string ParserId => "custom.vnd-json";

        public IReadOnlyList<string> SupportedMediaTypes { get; } = ["application/vnd.custom+json"];

        public bool CanParse(string? mediaType) =>
            string.Equals(mediaType?.Split(';')[0].Trim(), "application/vnd.custom+json", StringComparison.OrdinalIgnoreCase);
    }

    private sealed class ChunkedFaultingStream(
        byte[] data,
        int maxBytesPerRead,
        int? throwIoAfterBytes = null,
        int? cancelAfterBytes = null,
        CancellationTokenSource? ctsToCancel = null) : Stream
    {
        private int _pos;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) =>
            ReadAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (throwIoAfterBytes.HasValue && _pos >= throwIoAfterBytes.Value)
            {
                throw new IOException("Simulated stream read fault after buffer growth.");
            }

            if (cancelAfterBytes.HasValue && _pos >= cancelAfterBytes.Value && ctsToCancel is not null)
            {
                ctsToCancel.Cancel();
                cancellationToken.ThrowIfCancellationRequested();
            }

            var remaining = data.Length - _pos;
            if (remaining <= 0)
            {
                return ValueTask.FromResult(0);
            }

            var toCopy = Math.Min(Math.Min(remaining, buffer.Length), maxBytesPerRead);
            data.AsSpan(_pos, toCopy).CopyTo(buffer.Span);
            _pos += toCopy;
            return ValueTask.FromResult(toCopy);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
