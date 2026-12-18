using System.Collections.ObjectModel;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Xml;
using Crawler.Abstractions.Ports;
using Crawler.Parsing.Internal;

namespace Crawler.Parsing;

/// <summary>
/// Configuration bounds for <see cref="XmlForwardContentParser"/> enforcing XXE protection, depth caps, and size limits.
/// </summary>
public sealed class XmlParserOptions
{
    /// <summary>Gets the maximum permitted XML element nesting depth (default 64).</summary>
    public int MaxDepth { get; init; } = 64;

    /// <summary>Gets the maximum permitted character count across the XML document (default 16M chars).</summary>
    public long MaxCharactersInDocument { get; init; } = 16 * 1024 * 1024;

    /// <summary>Gets the maximum permitted input byte count (default 32 MiB).</summary>
    public long MaxStreamBytes { get; init; } = 32 * 1024 * 1024;

    /// <summary>Validates all configured bounds.</summary>
    public void Validate()
    {
        if (MaxDepth is < 1 or > 256)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxDepth), MaxDepth, "MaxDepth must be between 1 and 256.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxCharactersInDocument);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxStreamBytes);
    }
}

/// <summary>
/// Immutable projection of a matched XML element extracted forward-only without materializing an XML DOM.
/// </summary>
public sealed record XmlElementRecord(
    string LocalName,
    string NamespaceUri,
    string TextContent,
    IReadOnlyDictionary<string, string> Attributes,
    IReadOnlyDictionary<string, string> ChildElements);

/// <summary>
/// Hardened forward-only XML parser backed by <see cref="XmlReader"/> (TECHNICAL-SPEC.md §10.2).
/// Prohibits DTD processing (<see cref="DtdProcessing.Prohibit"/>), nulls <see cref="XmlReaderSettings.XmlResolver"/>,
/// caps entity expansion (<see cref="XmlReaderSettings.MaxCharactersFromEntities"/> = 1, never unlimited 0),
/// and enforces strict element depth and document length ceilings (XXE &amp; billion-laughs immune).
/// </summary>
public sealed class XmlForwardContentParser : IContentParser
{
    private static readonly IReadOnlyList<string> MediaTypes = Array.AsReadOnly(
    [
        "application/xml",
        "text/xml",
        "application/rss+xml",
        "application/atom+xml",
    ]);

    private readonly XmlParserOptions _options;

    /// <summary>Initializes an <see cref="XmlForwardContentParser"/>.</summary>
    public XmlForwardContentParser(XmlParserOptions? options = null)
    {
        _options = options ?? new XmlParserOptions();
        _options.Validate();
    }

    /// <inheritdoc />
    public string ParserId => "xml.forward";

    /// <inheritdoc />
    public IReadOnlyList<string> SupportedMediaTypes => MediaTypes;

    /// <inheritdoc />
    public bool CanParse(string? mediaType)
    {
        var normalized = MediaTypeHelper.Normalize(mediaType);
        if (normalized is null)
        {
            return false;
        }

        if (string.Equals(normalized, "application/xhtml+xml", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        for (var i = 0; i < MediaTypes.Count; i++)
        {
            if (string.Equals(normalized, MediaTypes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return normalized.EndsWith("+xml", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Streams all XML elements matching <paramref name="elementLocalName"/> forward-only from <paramref name="xmlStream"/>.
    /// </summary>
    public async IAsyncEnumerable<XmlElementRecord> ReadElementsAsync(
        Stream xmlStream,
        string elementLocalName,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(xmlStream);
        ArgumentException.ThrowIfNullOrWhiteSpace(elementLocalName);
        ct.ThrowIfCancellationRequested();

        using var bounded = new BoundedParserReadStream(xmlStream, _options.MaxStreamBytes, ParserId, "application/xml");
        using var reader = XmlReader.Create(bounded, CreateHardenedSettings());

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            bool moved;
            try
            {
                moved = await reader.ReadAsync().ConfigureAwait(false);
            }
            catch (XmlException ex)
            {
                throw new ContentParseException(ParserId, $"XML parsing failed: {ex.Message}", "application/xml", ex);
            }

            if (!moved)
            {
                break;
            }

            EnsureDepthWithinLimit(reader.Depth);

            if (reader.NodeType == XmlNodeType.Element &&
                string.Equals(reader.LocalName, elementLocalName, StringComparison.Ordinal))
            {
                yield return await ReadElementRecordAsync(reader, ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Synchronously reads all XML elements matching <paramref name="elementLocalName"/> from UTF-8/encoded XML bytes.
    /// </summary>
    public async ValueTask<IReadOnlyList<XmlElementRecord>> ReadElementsAsync(
        ReadOnlyMemory<byte> xmlBytes,
        string elementLocalName,
        CancellationToken ct = default)
    {
        if (xmlBytes.Length > _options.MaxStreamBytes)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"XML payload size ({xmlBytes.Length} bytes) exceeds MaxStreamBytes ({_options.MaxStreamBytes})."),
                "application/xml");
        }

        using var ms = new MemorySliceReadStream(xmlBytes);
        var list = new List<XmlElementRecord>();
        await foreach (var item in ReadElementsAsync(ms, elementLocalName, ct).ConfigureAwait(false))
        {
            list.Add(item);
        }

        return list;
    }

    private async ValueTask<XmlElementRecord> ReadElementRecordAsync(XmlReader reader, CancellationToken ct)
    {
        var localName = reader.LocalName;
        var namespaceUri = reader.NamespaceURI;
        var elementDepth = reader.Depth;
        var isEmptyElement = reader.IsEmptyElement;

        var attributes = new Dictionary<string, string>(StringComparer.Ordinal);
        if (reader.HasAttributes)
        {
            while (reader.MoveToNextAttribute())
            {
                attributes[reader.LocalName] = reader.Value;
            }

            reader.MoveToElement();
        }

        var children = new Dictionary<string, string>(StringComparer.Ordinal);
        var textBuilder = new StringBuilder();

        if (!isEmptyElement)
        {
            string? currentChildName = null;
            var childDepth = -1;
            var childText = new StringBuilder();

            while (true)
            {
                ct.ThrowIfCancellationRequested();

                bool moved;
                try
                {
                    moved = await reader.ReadAsync().ConfigureAwait(false);
                }
                catch (XmlException ex)
                {
                    throw new ContentParseException(ParserId, $"XML parsing failed inside <{localName}>: {ex.Message}", "application/xml", ex);
                }

                if (!moved)
                {
                    throw new ContentParseException(ParserId, $"Unexpected end of XML stream inside <{localName}>.", "application/xml");
                }

                EnsureDepthWithinLimit(reader.Depth);

                if (reader.NodeType == XmlNodeType.EndElement && reader.Depth == elementDepth)
                {
                    break;
                }

                if (reader.NodeType == XmlNodeType.Element && reader.Depth == elementDepth + 1)
                {
                    if (reader.IsEmptyElement)
                    {
                        children[reader.LocalName] = string.Empty;
                    }
                    else
                    {
                        currentChildName = reader.LocalName;
                        childDepth = reader.Depth;
                        childText.Clear();
                    }
                }
                else if (reader.NodeType == XmlNodeType.EndElement &&
                         currentChildName is not null &&
                         reader.Depth == childDepth)
                {
                    children[currentChildName] = childText.ToString().Trim();
                    currentChildName = null;
                    childDepth = -1;
                    childText.Clear();
                }
                else if (reader.NodeType is XmlNodeType.Text or XmlNodeType.CDATA or XmlNodeType.SignificantWhitespace)
                {
                    if (currentChildName is not null)
                    {
                        childText.Append(reader.Value);
                    }
                    else if (reader.Depth == elementDepth + 1)
                    {
                        textBuilder.Append(reader.Value);
                    }
                }
            }
        }

        return new XmlElementRecord(
            localName,
            namespaceUri,
            textBuilder.ToString().Trim(),
            new ReadOnlyDictionary<string, string>(attributes),
            new ReadOnlyDictionary<string, string>(children));
    }

    private XmlReaderSettings CreateHardenedSettings() => new()
    {
        Async = true,
        // Prohibits all DTD declarations (blocks XXE & external entities immediately).
        DtdProcessing = DtdProcessing.Prohibit,
        // Never allow network or filesystem external entity resolution.
        XmlResolver = null,
        // CRITICAL: In .NET XmlReaderSettings, 0 means UNLIMITED; 1 strictly caps entity expansion.
        MaxCharactersFromEntities = 1,
        MaxCharactersInDocument = _options.MaxCharactersInDocument,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
        CloseInput = false,
    };

    private void EnsureDepthWithinLimit(int depth)
    {
        if (depth > _options.MaxDepth)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"XML nesting depth ({depth}) exceeded MaxDepth ({_options.MaxDepth})."),
                "application/xml");
        }
    }
}
