using System.Text.Json.Serialization.Metadata;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Base contract for content format parsers registered in <c>Crawler.Parsing</c> (TECHNICAL-SPEC.md §10.2, §10.4).
/// </summary>
public interface IContentParser
{
    /// <summary>Gets the stable parser identifier.</summary>
    string ParserId { get; }

    /// <summary>Gets the canonical media types handled by this parser.</summary>
    IReadOnlyList<string> SupportedMediaTypes { get; }

    /// <summary>Returns whether this parser can process the supplied media type.</summary>
    bool CanParse(string? mediaType);
}

/// <summary>
/// Immutable matched HTML element projection produced by <see cref="IHtmlDocumentParser"/>.
/// </summary>
public sealed record HtmlElementMatch(
    string TagName,
    string TextContent,
    IReadOnlyDictionary<string, string> Attributes);

/// <summary>
/// Port for standards-compliant and fast-path HTML document extraction (TECHNICAL-SPEC.md §10.2, §10.4).
/// </summary>
public interface IHtmlDocumentParser : IContentParser
{
    /// <summary>Selects all matching elements for a CSS selector from UTF-8 HTML bytes.</summary>
    ValueTask<IReadOnlyList<HtmlElementMatch>> SelectAllAsync(
        ReadOnlyMemory<byte> utf8Html,
        string cssSelector,
        CancellationToken ct = default);

    /// <summary>Extracts normalized text values matching a CSS selector from UTF-8 HTML bytes.</summary>
    ValueTask<IReadOnlyList<string>> ExtractTextAsync(
        ReadOnlyMemory<byte> utf8Html,
        string cssSelector,
        CancellationToken ct = default);
}

/// <summary>
/// Port for streaming UTF-8 JSON and NDJSON parsing (TECHNICAL-SPEC.md §10.2).
/// </summary>
public interface IJsonStreamParser : IContentParser
{
    /// <summary>Reads a single typed JSON object from a UTF-8 stream.</summary>
    ValueTask<T?> ReadAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        CancellationToken ct = default);

    /// <summary>Streams typed JSON items (JSON array or NDJSON) from a UTF-8 stream without buffering the entire response.</summary>
    IAsyncEnumerable<T> ReadSequenceAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        CancellationToken ct = default);
}

/// <summary>
/// Port for streaming CSV parsing (TECHNICAL-SPEC.md §10.2).
/// </summary>
public interface ICsvStreamParser : IContentParser
{
    /// <summary>Streams parsed CSV rows from a UTF-8 stream.</summary>
    IAsyncEnumerable<IReadOnlyList<string>> ReadRowsAsync(
        Stream utf8Stream,
        bool hasHeader = true,
        CancellationToken ct = default);
}
