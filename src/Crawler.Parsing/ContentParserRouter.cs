using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Ports;

namespace Crawler.Parsing;

/// <summary>
/// Normalized content format classification produced by <see cref="ContentParserRouter"/>.
/// </summary>
public enum ContentFormat
{
    /// <summary>Format could not be determined safely.</summary>
    Unknown = 0,

    /// <summary>Single UTF-8 JSON document.</summary>
    Json = 1,

    /// <summary>Newline-delimited JSON stream (NDJSON / JSONL).</summary>
    Ndjson = 2,

    /// <summary>HTML5 or XHTML document.</summary>
    Html = 3,

    /// <summary>XML / RSS / Atom document.</summary>
    Xml = 4,

    /// <summary>Delimited CSV / TSV tabular stream.</summary>
    Csv = 5,

    /// <summary>Opaque or recognized binary media/archive payload.</summary>
    Binary = 6,
}

/// <summary>
/// Immutable routing outcome pairing the detected <see cref="ContentFormat"/>, selected <see cref="IContentParser"/>,
/// and provenance of the classification (<c>"hint"</c>, <c>"media-type"</c>, <c>"sniff"</c>, or <c>"none"</c>).
/// </summary>
public sealed record ContentParserRouteResult(
    ContentFormat Format,
    IContentParser? Parser,
    string DetectionSource);

/// <summary>
/// Deterministic content parser router selecting the appropriate <see cref="IContentParser"/> by:
/// (1) explicit caller/handler format hint, (2) normalized HTTP media type (with custom registered parsers taking
/// precedence over built-in defaults per WP04A-17), and (3) bounded structural sniffing fallback
/// supporting UTF-8/UTF-16 BOMs and RFC 4180 quote-aware CSV (TECHNICAL-SPEC.md §10.2, §10.4).
/// </summary>
public sealed class ContentParserRouter : IContentParser
{
    private const int MaxSniffBytes = 4096;

    private readonly List<IContentParser> _customParsers = [];
    private readonly List<IContentParser> _allParsers = [];
    private readonly Dictionary<string, IContentParser> _byId = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<string> _supportedMediaTypes = [];

    /// <summary>
    /// Initializes a <see cref="ContentParserRouter"/> with the four built-in parsers
    /// (<see cref="Utf8JsonContentParser"/>, <see cref="AngleSharpHtmlParser"/>, <see cref="XmlForwardContentParser"/>,
    /// and <see cref="CsvStreamContentParser"/>) plus any additional registered parsers.
    /// </summary>
    public ContentParserRouter(
        Utf8JsonContentParser? jsonParser = null,
        AngleSharpHtmlParser? htmlParser = null,
        XmlForwardContentParser? xmlParser = null,
        CsvStreamContentParser? csvParser = null,
        IEnumerable<IContentParser>? additionalParsers = null)
    {
        JsonParser = jsonParser ?? new Utf8JsonContentParser();
        HtmlParser = htmlParser ?? new AngleSharpHtmlParser();
        XmlParser = xmlParser ?? new XmlForwardContentParser();
        CsvParser = csvParser ?? new CsvStreamContentParser();

        RegisterParser(JsonParser, isCustom: false);
        RegisterParser(HtmlParser, isCustom: false);
        RegisterParser(XmlParser, isCustom: false);
        RegisterParser(CsvParser, isCustom: false);

        if (additionalParsers is not null)
        {
            foreach (var parser in additionalParsers)
            {
                RegisterParser(parser, isCustom: true);
            }
        }
    }

    /// <inheritdoc />
    public string ParserId => "router.default";

    /// <inheritdoc />
    public IReadOnlyList<string> SupportedMediaTypes => _supportedMediaTypes.AsReadOnly();

    /// <summary>Gets the registered UTF-8 JSON / NDJSON parser.</summary>
    public Utf8JsonContentParser JsonParser { get; }

    /// <summary>Gets the registered AngleSharp HTML5 parser.</summary>
    public AngleSharpHtmlParser HtmlParser { get; }

    /// <summary>Gets the registered forward-only hardened XML parser.</summary>
    public XmlForwardContentParser XmlParser { get; }

    /// <summary>Gets the registered streaming CSV parser.</summary>
    public CsvStreamContentParser CsvParser { get; }

    /// <inheritdoc />
    public bool CanParse(string? mediaType)
    {
        for (var i = 0; i < _allParsers.Count; i++)
        {
            if (_allParsers[i].CanParse(mediaType))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Gets a registered parser by its stable <see cref="IContentParser.ParserId"/>.</summary>
    public bool TryGetParser(string parserId, out IContentParser? parser)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(parserId);
        return _byId.TryGetValue(parserId.Trim(), out parser);
    }

    /// <summary>
    /// Routes a response to a parser using explicit hint precedence, declared HTTP media type
    /// (checking custom registered parsers before built-in defaults), and bounded structural content sniffing fallback.
    /// </summary>
    public ContentParserRouteResult Route(
        string? mediaType = null,
        ReadOnlySpan<byte> sniffPrefix = default,
        ContentFormat? formatHint = null,
        string? parserIdHint = null)
    {
        // 1. Explicit parser ID hint takes highest priority.
        if (!string.IsNullOrWhiteSpace(parserIdHint))
        {
            if (!_byId.TryGetValue(parserIdHint.Trim(), out var explicitParser))
            {
                throw new ContentParseException(
                    ParserId,
                    $"Requested parser ID '{parserIdHint}' is not registered in ContentParserRouter.",
                    mediaType);
            }

            return new ContentParserRouteResult(InferFormatFromParser(explicitParser), explicitParser, "hint");
        }

        // 2. Explicit format hint takes second priority.
        if (formatHint is { } hint && hint != ContentFormat.Unknown)
        {
            return new ContentParserRouteResult(hint, ResolveParserForFormat(hint), "hint");
        }

        // 3. Declared HTTP Content-Type media type.
        var normalizedMediaType = MediaTypeHelper.Normalize(mediaType);
        if (normalizedMediaType is not null &&
            !IsAmbiguousMediaType(normalizedMediaType))
        {
            var formatFromMediaType = ClassifyMediaType(normalizedMediaType);

            // WP04A-17: Custom registered parsers take precedence over built-in defaults on explicit media type match.
            var custom = FindCustomParser(normalizedMediaType);
            if (custom is not null)
            {
                var customFormat = formatFromMediaType != ContentFormat.Unknown
                    ? formatFromMediaType
                    : InferFormatFromParser(custom);
                return new ContentParserRouteResult(customFormat, custom, "media-type");
            }

            if (formatFromMediaType != ContentFormat.Unknown)
            {
                return new ContentParserRouteResult(
                    formatFromMediaType,
                    ResolveParserForFormat(formatFromMediaType),
                    "media-type");
            }
        }

        // 4. Bounded structural sniffing fallback (only when media type is absent/ambiguous).
        if (!sniffPrefix.IsEmpty)
        {
            var bounded = sniffPrefix.Length > MaxSniffBytes ? sniffPrefix[..MaxSniffBytes] : sniffPrefix;
            var sniffed = SniffBoundedFormat(bounded);
            if (sniffed != ContentFormat.Unknown)
            {
                return new ContentParserRouteResult(sniffed, ResolveParserForFormat(sniffed), "sniff");
            }
        }

        return new ContentParserRouteResult(ContentFormat.Unknown, null, "none");
    }

    /// <summary>Routes and returns a non-null <see cref="IContentParser"/>, or throws <see cref="ContentParseException"/>.</summary>
    public IContentParser ResolveRequired(
        string? mediaType = null,
        ReadOnlySpan<byte> sniffPrefix = default,
        ContentFormat? formatHint = null,
        string? parserIdHint = null)
    {
        var result = Route(mediaType, sniffPrefix, formatHint, parserIdHint);
        if (result.Parser is null)
        {
            throw new ContentParseException(
                ParserId,
                $"No content parser available for media type '{mediaType ?? "<none>"}' (detected format: {result.Format}).",
                mediaType);
        }

        return result.Parser;
    }

    private void RegisterParser(IContentParser parser, bool isCustom)
    {
        ArgumentNullException.ThrowIfNull(parser);
        if (!_byId.TryAdd(parser.ParserId, parser))
        {
            throw new InvalidOperationException($"Duplicate content parser registration for ID '{parser.ParserId}'.");
        }

        if (isCustom)
        {
            _customParsers.Add(parser);
        }

        _allParsers.Add(parser);
        foreach (var mediaType in parser.SupportedMediaTypes)
        {
            if (!_supportedMediaTypes.Contains(mediaType, StringComparer.OrdinalIgnoreCase))
            {
                _supportedMediaTypes.Add(mediaType);
            }
        }
    }

    private IContentParser? ResolveParserForFormat(ContentFormat format) => format switch
    {
        ContentFormat.Json or ContentFormat.Ndjson => JsonParser,
        ContentFormat.Html => HtmlParser,
        ContentFormat.Xml => XmlParser,
        ContentFormat.Csv => CsvParser,
        _ => null,
    };

    private IContentParser? FindCustomParser(string mediaType)
    {
        for (var i = 0; i < _customParsers.Count; i++)
        {
            if (_customParsers[i].CanParse(mediaType))
            {
                return _customParsers[i];
            }
        }

        return null;
    }

    private static ContentFormat InferFormatFromParser(IContentParser parser) => parser switch
    {
        IJsonStreamParser => ContentFormat.Json,
        IHtmlDocumentParser => ContentFormat.Html,
        XmlForwardContentParser => ContentFormat.Xml,
        ICsvStreamParser => ContentFormat.Csv,
        _ => ContentFormat.Unknown,
    };

    private static bool IsAmbiguousMediaType(string normalizedMediaType) =>
        string.Equals(normalizedMediaType, "application/octet-stream", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(normalizedMediaType, "text/plain", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(normalizedMediaType, "binary/octet-stream", StringComparison.OrdinalIgnoreCase);

    private static ContentFormat ClassifyMediaType(string normalizedMediaType)
    {
        if (string.Equals(normalizedMediaType, "application/x-ndjson", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/ndjson", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/jsonl", StringComparison.OrdinalIgnoreCase))
        {
            return ContentFormat.Ndjson;
        }

        if (string.Equals(normalizedMediaType, "application/json", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "text/json", StringComparison.OrdinalIgnoreCase) ||
            normalizedMediaType.EndsWith("+json", StringComparison.OrdinalIgnoreCase))
        {
            return ContentFormat.Json;
        }

        if (string.Equals(normalizedMediaType, "text/html", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/xhtml+xml", StringComparison.OrdinalIgnoreCase))
        {
            return ContentFormat.Html;
        }

        if (string.Equals(normalizedMediaType, "application/xml", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "text/xml", StringComparison.OrdinalIgnoreCase) ||
            normalizedMediaType.EndsWith("+xml", StringComparison.OrdinalIgnoreCase))
        {
            return ContentFormat.Xml;
        }

        if (string.Equals(normalizedMediaType, "text/csv", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/csv", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "text/tab-separated-values", StringComparison.OrdinalIgnoreCase))
        {
            return ContentFormat.Csv;
        }

        if (normalizedMediaType.StartsWith("image/", StringComparison.OrdinalIgnoreCase) ||
            normalizedMediaType.StartsWith("audio/", StringComparison.OrdinalIgnoreCase) ||
            normalizedMediaType.StartsWith("video/", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/pdf", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/zip", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(normalizedMediaType, "application/gzip", StringComparison.OrdinalIgnoreCase))
        {
            return ContentFormat.Binary;
        }

        return ContentFormat.Unknown;
    }

    private static ContentFormat SniffBoundedFormat(ReadOnlySpan<byte> sample)
    {
        // WP04A-17: Recognize UTF-16 LE/BE BOM before NUL-byte binary heuristic and transcode bounded prefix to UTF-8.
        if (TryTranscodeUtf16BomPrefix(sample, out var utf8Transcoded))
        {
            sample = utf8Transcoded;
        }

        if (LooksLikeBinary(sample))
        {
            return ContentFormat.Binary;
        }

        var trimmed = StripBomAndLeadingWhitespace(sample);
        if (trimmed.IsEmpty)
        {
            return ContentFormat.Unknown;
        }

        // Structural JSON / NDJSON check using Utf8JsonReader.
        if (trimmed[0] is (byte)'{' or (byte)'[')
        {
            if (LooksLikeNdjson(trimmed))
            {
                return ContentFormat.Ndjson;
            }

            if (LooksLikeValidJsonPrefix(trimmed))
            {
                return ContentFormat.Json;
            }
        }

        // Markup check (HTML5 vs XML — requires structural tag validation, not naive "<html" substring alone).
        if (trimmed[0] == (byte)'<')
        {
            var headText = Encoding.UTF8.GetString(trimmed.Length > 512 ? trimmed[..512] : trimmed);
            if (headText.StartsWith("<?xml", StringComparison.OrdinalIgnoreCase) &&
                headText.Length > 5 &&
                char.IsWhiteSpace(headText[5]))
            {
                return ContentFormat.Xml;
            }

            if (LooksLikeHtmlDocument(headText))
            {
                return ContentFormat.Html;
            }

            if (LooksLikeXmlElement(headText))
            {
                return ContentFormat.Xml;
            }
        }

        // RFC 4180 quote-aware multi-record CSV check (WP04A-17).
        if (LooksLikeCsv(trimmed))
        {
            return ContentFormat.Csv;
        }

        return ContentFormat.Unknown;
    }

    private static bool TryTranscodeUtf16BomPrefix(ReadOnlySpan<byte> sample, out byte[] utf8Bytes)
    {
        if (sample.Length >= 4)
        {
            // Exclude UTF-32 LE BOM (FF FE 00 00) from UTF-16 LE detection.
            if (sample[0] == 0xFF && sample[1] == 0xFE && !(sample[2] == 0x00 && sample[3] == 0x00))
            {
                var body = sample[2..];
                var evenLen = body.Length & ~1;
                var decoded = Encoding.Unicode.GetString(body[..evenLen]);
                utf8Bytes = Encoding.UTF8.GetBytes(decoded);
                return true;
            }

            if (sample[0] == 0xFE && sample[1] == 0xFF)
            {
                var body = sample[2..];
                var evenLen = body.Length & ~1;
                var decoded = Encoding.BigEndianUnicode.GetString(body[..evenLen]);
                utf8Bytes = Encoding.UTF8.GetBytes(decoded);
                return true;
            }
        }

        utf8Bytes = [];
        return false;
    }

    private static bool LooksLikeBinary(ReadOnlySpan<byte> sample)
    {
        if (sample.Length >= 4)
        {
            // PNG, PDF, ZIP, JPEG
            if ((sample[0] == 0x89 && sample[1] == 0x50 && sample[2] == 0x4E && sample[3] == 0x47) ||
                (sample[0] == 0x25 && sample[1] == 0x50 && sample[2] == 0x44 && sample[3] == 0x46) ||
                (sample[0] == 0x50 && sample[1] == 0x4B && sample[2] == 0x03 && sample[3] == 0x04) ||
                (sample[0] == 0xFF && sample[1] == 0xD8 && sample[2] == 0xFF))
            {
                return true;
            }
        }

        if (sample.Length >= 2 && sample[0] == 0x1F && sample[1] == 0x8B)
        {
            return true;
        }

        var checkLen = Math.Min(sample.Length, 512);
        for (var i = 0; i < checkLen; i++)
        {
            var b = sample[i];
            if (b == 0 || (b < 0x09) || (b is > 0x0D and < 0x20))
            {
                return true;
            }
        }

        return false;
    }

    private static bool LooksLikeNdjson(ReadOnlySpan<byte> trimmed)
    {
        var nl = trimmed.IndexOf((byte)'\n');
        if (nl <= 0 || nl >= trimmed.Length - 1)
        {
            return false;
        }

        var firstLine = trimmed[..nl];
        var rest = StripBomAndLeadingWhitespace(trimmed[(nl + 1)..]);
        if (rest.IsEmpty || rest[0] is not ((byte)'{' or (byte)'['))
        {
            return false;
        }

        try
        {
            var reader = new Utf8JsonReader(firstLine, isFinalBlock: true, state: default);
            if (!reader.Read() || reader.TokenType is not (JsonTokenType.StartObject or JsonTokenType.StartArray))
            {
                return false;
            }

            if (!reader.TrySkip())
            {
                return false;
            }

            return !reader.Read();
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool LooksLikeValidJsonPrefix(ReadOnlySpan<byte> trimmed)
    {
        try
        {
            var reader = new Utf8JsonReader(trimmed, isFinalBlock: false, state: default);
            if (!reader.Read())
            {
                return false;
            }

            if (reader.TokenType is not (JsonTokenType.StartObject or JsonTokenType.StartArray))
            {
                return false;
            }

            return reader.Read();
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool LooksLikeHtmlDocument(string headText)
    {
        if (headText.StartsWith("<!DOCTYPE html", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        return StartsWithTag(headText, "html") ||
               StartsWithTag(headText, "head") ||
               StartsWithTag(headText, "body") ||
               StartsWithTag(headText, "div") ||
               StartsWithTag(headText, "section") ||
               StartsWithTag(headText, "main") ||
               StartsWithTag(headText, "article") ||
               StartsWithTag(headText, "table");
    }

    private static bool StartsWithTag(string text, string tagName)
    {
        if (text.Length < tagName.Length + 2 || text[0] != '<')
        {
            return false;
        }

        if (!text.AsSpan(1).StartsWith(tagName, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var next = text[1 + tagName.Length];
        return next is '>' or '/' || char.IsWhiteSpace(next);
    }

    private static bool LooksLikeXmlElement(string headText)
    {
        if (headText.Length < 4 || headText[0] != '<' || !char.IsLetter(headText[1]))
        {
            return false;
        }

        var closeBracket = headText.IndexOf('>');
        return closeBracket > 1;
    }

    /// <summary>
    /// RFC 4180 quote-aware CSV record scanner supporting embedded newlines and escaped double quotes (WP04A-17).
    /// </summary>
    private static bool LooksLikeCsv(ReadOnlySpan<byte> trimmed)
    {
        var text = Encoding.UTF8.GetString(trimmed);
        var recordCommaCounts = new List<int>(4);
        var inQuotes = false;
        var commasInRecord = 0;
        var hasContentInRecord = false;

        for (var i = 0; i < text.Length; i++)
        {
            var ch = text[i];
            if (inQuotes)
            {
                if (ch == '"')
                {
                    if (i + 1 < text.Length && text[i + 1] == '"')
                    {
                        i++; // Escaped quote "" inside quoted field.
                    }
                    else
                    {
                        inQuotes = false;
                    }
                }

                continue;
            }

            if (ch == '"')
            {
                inQuotes = true;
                hasContentInRecord = true;
            }
            else if (ch == ',')
            {
                commasInRecord++;
                hasContentInRecord = true;
            }
            else if (ch is '\r' or '\n')
            {
                if (ch == '\r' && i + 1 < text.Length && text[i + 1] == '\n')
                {
                    i++;
                }

                if (hasContentInRecord)
                {
                    recordCommaCounts.Add(commasInRecord);
                    if (recordCommaCounts.Count >= 3)
                    {
                        break;
                    }
                }

                commasInRecord = 0;
                hasContentInRecord = false;
            }
            else if (!char.IsWhiteSpace(ch))
            {
                hasContentInRecord = true;
            }
        }

        // Capture final complete record if not terminated by newline and not mid-quote (bounded prefix may truncate last line).
        if (!inQuotes && hasContentInRecord && recordCommaCounts.Count < 3)
        {
            recordCommaCounts.Add(commasInRecord);
        }

        if (recordCommaCounts.Count < 2 || recordCommaCounts[0] < 1)
        {
            return false;
        }

        var expected = recordCommaCounts[0];
        for (var i = 1; i < recordCommaCounts.Count; i++)
        {
            if (recordCommaCounts[i] != expected)
            {
                return false;
            }
        }

        return true;
    }

    private static ReadOnlySpan<byte> StripBomAndLeadingWhitespace(ReadOnlySpan<byte> span)
    {
        if (span.Length >= 3 && span[0] == 0xEF && span[1] == 0xBB && span[2] == 0xBF)
        {
            span = span[3..];
        }

        var start = 0;
        while (start < span.Length && span[start] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
        {
            start++;
        }

        return span[start..];
    }
}
