using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;
using AngleSharp;
using AngleSharp.Dom;
using Crawler.Abstractions.Ports;
using Crawler.Parsing.Internal;

namespace Crawler.Parsing;

/// <summary>
/// Configuration bounds for <see cref="AngleSharpHtmlParser"/>.
/// </summary>
public sealed class HtmlContentParserOptions
{
    /// <summary>Gets the maximum HTML document payload size in bytes (default 16 MiB).</summary>
    public long MaxDocumentBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>Gets the maximum permitted CSS selector length in characters (default 1024).</summary>
    public int MaxSelectorLength { get; init; } = 1024;

    /// <summary>Validates all configured bounds.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxDocumentBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxSelectorLength);
    }
}

/// <summary>
/// Extracted HTML link containing the raw <c>href</c>, optional resolved absolute <see cref="Uri"/>, and anchor text.
/// </summary>
public sealed record HtmlLink(string RawHref, Uri? ResolvedUri, string Text);

/// <summary>
/// Explicit declarative field selector passed to <see cref="AngleSharpHtmlParser.ExtractFieldsAsync"/>.
/// </summary>
public sealed record HtmlFieldSelector(
    string CssSelector,
    string? AttributeName = null,
    bool ResolveAsUrl = false,
    bool AllMatches = false);

/// <summary>
/// Standards-compliant WHATWG HTML5 DOM and CSS selector parser backed by <see cref="AngleSharp"/>
/// (TECHNICAL-SPEC.md §10.2, §10.4). Executes strictly offline (no external resource loader) with malformed HTML5
/// recovery, charset/BOM sniffing, strict HTTP/HTTPS <c>&lt;base href&gt;</c> &amp; relative URL resolution (WP04A-10),
/// and strict selector/size error reporting.
/// </summary>
public sealed class AngleSharpHtmlParser : IHtmlDocumentParser
{
    private static readonly IReadOnlyList<string> MediaTypes = Array.AsReadOnly(
    [
        "text/html",
        "application/xhtml+xml",
    ]);

    // Strictly offline configuration: never enables WithDefaultLoader() so HTML documents cannot trigger outbound requests.
    private static readonly IConfiguration OfflineConfiguration = Configuration.Default;

    private readonly HtmlContentParserOptions _options;

    /// <summary>Initializes an <see cref="AngleSharpHtmlParser"/>.</summary>
    public AngleSharpHtmlParser(HtmlContentParserOptions? options = null)
    {
        _options = options ?? new HtmlContentParserOptions();
        _options.Validate();
    }

    /// <inheritdoc />
    public string ParserId => "html.anglesharp";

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

        return string.Equals(normalized, "text/html", StringComparison.OrdinalIgnoreCase) ||
               string.Equals(normalized, "application/xhtml+xml", StringComparison.OrdinalIgnoreCase);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<HtmlElementMatch>> SelectAllAsync(
        ReadOnlyMemory<byte> utf8Html,
        string cssSelector,
        CancellationToken ct = default)
    {
        ValidateDocumentAndSelector(utf8Html, cssSelector);

        using var context = BrowsingContext.New(OfflineConfiguration);
        using var document = await OpenDocumentAsync(context, utf8Html, baseUri: null, charset: "utf-8", ct).ConfigureAwait(false);
        var nodes = QuerySelectorAllStrict(document, cssSelector);

        var results = new List<HtmlElementMatch>(nodes.Length);
        for (var i = 0; i < nodes.Length; i++)
        {
            var element = nodes[i];
            var attrs = new Dictionary<string, string>(element.Attributes.Length, StringComparer.OrdinalIgnoreCase);
            foreach (var attr in element.Attributes)
            {
                attrs[attr.Name] = attr.Value;
            }

            results.Add(new HtmlElementMatch(
                element.TagName,
                (element.TextContent ?? string.Empty).Trim(),
                new ReadOnlyDictionary<string, string>(attrs)));
        }

        return results;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<string>> ExtractTextAsync(
        ReadOnlyMemory<byte> utf8Html,
        string cssSelector,
        CancellationToken ct = default) =>
        QueryAllTextAsync(utf8Html, cssSelector, charset: "utf-8", ct);

    /// <summary>Extracts trimmed text content for every element matching <paramref name="cssSelector"/>.</summary>
    public async ValueTask<IReadOnlyList<string>> QueryAllTextAsync(
        ReadOnlyMemory<byte> htmlBytes,
        string cssSelector,
        string? charset = null,
        CancellationToken ct = default)
    {
        ValidateDocumentAndSelector(htmlBytes, cssSelector);

        using var context = BrowsingContext.New(OfflineConfiguration);
        using var document = await OpenDocumentAsync(context, htmlBytes, baseUri: null, charset, ct).ConfigureAwait(false);
        var nodes = QuerySelectorAllStrict(document, cssSelector);

        var results = new List<string>(nodes.Length);
        for (var i = 0; i < nodes.Length; i++)
        {
            results.Add((nodes[i].TextContent ?? string.Empty).Trim());
        }

        return results;
    }

    /// <summary>Extracts non-null attribute values for every element matching <paramref name="cssSelector"/>.</summary>
    public async ValueTask<IReadOnlyList<string>> QueryAllAttributesAsync(
        ReadOnlyMemory<byte> htmlBytes,
        string cssSelector,
        string attributeName,
        string? charset = null,
        CancellationToken ct = default)
    {
        ValidateDocumentAndSelector(htmlBytes, cssSelector);
        if (string.IsNullOrWhiteSpace(attributeName))
        {
            throw new ContentParseException(ParserId, "Attribute name cannot be null or whitespace.", "text/html");
        }

        using var context = BrowsingContext.New(OfflineConfiguration);
        using var document = await OpenDocumentAsync(context, htmlBytes, baseUri: null, charset, ct).ConfigureAwait(false);
        var nodes = QuerySelectorAllStrict(document, cssSelector);

        var results = new List<string>(nodes.Length);
        for (var i = 0; i < nodes.Length; i++)
        {
            var value = nodes[i].GetAttribute(attributeName);
            if (value is not null)
            {
                results.Add(value.Trim());
            }
        }

        return results;
    }

    /// <summary>
    /// Extracts hyperlinks matching <paramref name="cssSelector"/> (default <c>a[href]</c>) and resolves relative URLs
    /// against any safe HTTP/HTTPS <c>&lt;base href&gt;</c> or <paramref name="baseUri"/>.
    /// </summary>
    public async ValueTask<IReadOnlyList<HtmlLink>> ExtractLinksAsync(
        ReadOnlyMemory<byte> htmlBytes,
        Uri? baseUri = null,
        string cssSelector = "a[href]",
        string? charset = null,
        CancellationToken ct = default)
    {
        ValidateDocumentAndSelector(htmlBytes, cssSelector);

        using var context = BrowsingContext.New(OfflineConfiguration);
        using var document = await OpenDocumentAsync(context, htmlBytes, baseUri, charset, ct).ConfigureAwait(false);
        var effectiveBase = ResolveEffectiveBaseUri(document, baseUri);
        var nodes = QuerySelectorAllStrict(document, cssSelector);

        var links = new List<HtmlLink>(nodes.Length);
        for (var i = 0; i < nodes.Length; i++)
        {
            var element = nodes[i];
            var rawHref = element.GetAttribute("href");
            if (string.IsNullOrWhiteSpace(rawHref))
            {
                continue;
            }

            var trimmedHref = rawHref.Trim();
            var resolved = effectiveBase is not null ? ResolveUrl(effectiveBase, trimmedHref) : null;
            links.Add(new HtmlLink(trimmedHref, resolved, (element.TextContent ?? string.Empty).Trim()));
        }

        return links;
    }

    /// <summary>
    /// Parses the HTML document once and extracts all named fields specified in <paramref name="fieldSelectors"/>.
    /// </summary>
    public async ValueTask<IReadOnlyDictionary<string, IReadOnlyList<string>>> ExtractFieldsAsync(
        ReadOnlyMemory<byte> htmlBytes,
        IReadOnlyDictionary<string, HtmlFieldSelector> fieldSelectors,
        Uri? baseUri = null,
        string? charset = null,
        CancellationToken ct = default)
    {
        ValidateDocumentSize(htmlBytes);
        ArgumentNullException.ThrowIfNull(fieldSelectors);

        foreach (var kvp in fieldSelectors)
        {
            ValidateSelector(kvp.Value.CssSelector);
        }

        using var context = BrowsingContext.New(OfflineConfiguration);
        using var document = await OpenDocumentAsync(context, htmlBytes, baseUri, charset, ct).ConfigureAwait(false);
        var effectiveBase = ResolveEffectiveBaseUri(document, baseUri);

        var extracted = new Dictionary<string, IReadOnlyList<string>>(fieldSelectors.Count, StringComparer.Ordinal);
        foreach (var (fieldName, selector) in fieldSelectors)
        {
            var nodes = QuerySelectorAllStrict(document, selector.CssSelector);
            var limit = selector.AllMatches ? nodes.Length : Math.Min(1, nodes.Length);
            var values = new List<string>(limit);

            for (var i = 0; i < limit; i++)
            {
                var raw = string.IsNullOrEmpty(selector.AttributeName)
                    ? (nodes[i].TextContent ?? string.Empty).Trim()
                    : nodes[i].GetAttribute(selector.AttributeName)?.Trim();

                if (raw is null)
                {
                    continue;
                }

                if (selector.ResolveAsUrl && effectiveBase is not null)
                {
                    var resolved = ResolveUrl(effectiveBase, raw);
                    if (resolved is not null)
                    {
                        values.Add(resolved.AbsoluteUri);
                    }
                }
                else
                {
                    values.Add(raw);
                }
            }

            extracted[fieldName] = values;
        }

        return new ReadOnlyDictionary<string, IReadOnlyList<string>>(extracted);
    }

    /// <summary>
    /// Resolves a relative, protocol-relative, or absolute URL against <paramref name="baseUri"/> in a cross-platform
    /// consistent manner, strictly permitting ONLY <c>http</c> and <c>https</c> resolved schemes (WP04A-10).
    /// </summary>
    public static Uri? ResolveUrl(Uri baseUri, string relativeOrAbsoluteUrl)
    {
        ArgumentNullException.ThrowIfNull(baseUri);
        if (!baseUri.IsAbsoluteUri)
        {
            throw new ArgumentException("Base URI must be absolute.", nameof(baseUri));
        }

        if (!IsHttpOrHttps(baseUri))
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(relativeOrAbsoluteUrl))
        {
            return null;
        }

        var trimmed = relativeOrAbsoluteUrl.Trim();
        if (trimmed.StartsWith("javascript:", StringComparison.OrdinalIgnoreCase) ||
            trimmed.StartsWith("vbscript:", StringComparison.OrdinalIgnoreCase) ||
            trimmed.StartsWith("data:", StringComparison.OrdinalIgnoreCase) ||
            trimmed.StartsWith("mailto:", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        // Cross-platform handling for protocol-relative URLs (prevents Windows UNC file:// parsing).
        if (trimmed.StartsWith("//", StringComparison.Ordinal))
        {
            var withScheme = string.Concat(baseUri.Scheme, ":", trimmed);
            return Uri.TryCreate(withScheme, UriKind.Absolute, out var protocolRelative) && IsHttpOrHttps(protocolRelative)
                ? protocolRelative
                : null;
        }

        if (!Uri.TryCreate(trimmed, UriKind.RelativeOrAbsolute, out var parsed))
        {
            return null;
        }

        if (parsed.IsAbsoluteUri)
        {
            return IsHttpOrHttps(parsed) ? parsed : null;
        }

        return Uri.TryCreate(baseUri, parsed, out var resolved) && IsHttpOrHttps(resolved)
            ? resolved
            : null;
    }

    private static bool IsHttpOrHttps(Uri uri) =>
        uri.IsAbsoluteUri &&
        (string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) ||
         string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase));

    private async ValueTask<IDocument> OpenDocumentAsync(
        IBrowsingContext context,
        ReadOnlyMemory<byte> htmlBytes,
        Uri? baseUri,
        string? charset,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using var stream = new MemorySliceReadStream(htmlBytes);
        var contentType = ResolveContentTypeHeader(htmlBytes.Span, charset);

        return await context.OpenAsync(
            req =>
            {
                req.Content(stream, shouldDispose: false);
                req.Header("Content-Type", contentType);
                if (baseUri is not null && IsHttpOrHttps(baseUri))
                {
                    req.Address(baseUri.AbsoluteUri);
                }
            },
            ct).ConfigureAwait(false);
    }

    private static string ResolveContentTypeHeader(ReadOnlySpan<byte> htmlBytes, string? explicitCharset)
    {
        if (!string.IsNullOrWhiteSpace(explicitCharset))
        {
            return $"text/html; charset={explicitCharset.Trim()}";
        }

        if (htmlBytes.Length >= 2 &&
            ((htmlBytes[0] == 0xFE && htmlBytes[1] == 0xFF) ||
             (htmlBytes[0] == 0xFF && htmlBytes[1] == 0xFE)))
        {
            return "text/html";
        }

        var headLen = Math.Min(htmlBytes.Length, 1024);
        if (headLen > 0)
        {
            var headAscii = Encoding.ASCII.GetString(htmlBytes[..headLen]);
            if (headAscii.Contains("charset", StringComparison.OrdinalIgnoreCase) &&
                headAscii.Contains("<meta", StringComparison.OrdinalIgnoreCase))
            {
                return "text/html";
            }
        }

        return "text/html; charset=utf-8";
    }

    private IHtmlCollection<IElement> QuerySelectorAllStrict(IDocument document, string cssSelector)
    {
        try
        {
            return document.QuerySelectorAll(cssSelector);
        }
        catch (DomException ex)
        {
            throw new ContentParseException(
                ParserId,
                $"Invalid CSS selector '{cssSelector}': {ex.Message}",
                "text/html",
                ex);
        }
    }

    private static Uri? ResolveEffectiveBaseUri(IDocument document, Uri? fallbackBaseUri)
    {
        var safeFallback = fallbackBaseUri is not null && IsHttpOrHttps(fallbackBaseUri)
            ? fallbackBaseUri
            : null;

        var baseElement = document.QuerySelector("base[href]");
        var baseHref = baseElement?.GetAttribute("href");
        if (string.IsNullOrWhiteSpace(baseHref))
        {
            return safeFallback;
        }

        var trimmed = baseHref.Trim();

        // Cross-platform protocol-relative <base href="//cdn.example.com/dir/"> handling (WP04A-10).
        if (trimmed.StartsWith("//", StringComparison.Ordinal))
        {
            if (safeFallback is null)
            {
                return null;
            }

            var withScheme = string.Concat(safeFallback.Scheme, ":", trimmed);
            return Uri.TryCreate(withScheme, UriKind.Absolute, out var protocolRelative) && IsHttpOrHttps(protocolRelative)
                ? protocolRelative
                : safeFallback;
        }

        if (Uri.TryCreate(trimmed, UriKind.RelativeOrAbsolute, out var parsed))
        {
            if (parsed.IsAbsoluteUri)
            {
                // Reject non-HTTP(S) <base href> such as file:///etc/ or javascript:alert(1) (WP04A-10).
                return IsHttpOrHttps(parsed) ? parsed : safeFallback;
            }

            if (safeFallback is not null &&
                Uri.TryCreate(safeFallback, parsed, out var resolved) &&
                IsHttpOrHttps(resolved))
            {
                return resolved;
            }
        }

        return safeFallback;
    }

    private void ValidateDocumentAndSelector(ReadOnlyMemory<byte> htmlBytes, string cssSelector)
    {
        ValidateDocumentSize(htmlBytes);
        ValidateSelector(cssSelector);
    }

    private void ValidateDocumentSize(ReadOnlyMemory<byte> htmlBytes)
    {
        if (htmlBytes.Length > _options.MaxDocumentBytes)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"HTML document size ({htmlBytes.Length} bytes) exceeds MaxDocumentBytes ({_options.MaxDocumentBytes})."),
                "text/html");
        }
    }

    private void ValidateSelector(string cssSelector)
    {
        if (string.IsNullOrWhiteSpace(cssSelector))
        {
            throw new ContentParseException(ParserId, "CSS selector cannot be null or whitespace.", "text/html");
        }

        if (cssSelector.Length > _options.MaxSelectorLength)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"CSS selector length ({cssSelector.Length}) exceeds MaxSelectorLength ({_options.MaxSelectorLength})."),
                "text/html");
        }
    }
}
