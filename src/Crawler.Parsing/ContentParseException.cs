using Crawler.Abstractions.Execution;

namespace Crawler.Parsing;

/// <summary>
/// Typed parsing or schema violation exception raised by parsers in <c>Crawler.Parsing</c>
/// (TECHNICAL-SPEC.md §10.2, §10.4). Malformed payloads, unsafe XML/DTD inputs, depth violations,
/// and invalid CSS selectors MUST raise this exception rather than returning silent empty results.
/// </summary>
public sealed class ContentParseException : Exception
{
    /// <summary>Initializes a new <see cref="ContentParseException"/>.</summary>
    public ContentParseException()
        : this("unknown", "Content parsing failed.")
    {
    }

    /// <summary>Initializes a new <see cref="ContentParseException"/> with a message.</summary>
    public ContentParseException(string message)
        : this("unknown", message)
    {
    }

    /// <summary>Initializes a new <see cref="ContentParseException"/> with a message and inner exception.</summary>
    public ContentParseException(string message, Exception? innerException)
        : this("unknown", message, innerException: innerException)
    {
    }

    /// <summary>Initializes a classified <see cref="ContentParseException"/>.</summary>
    public ContentParseException(
        string parserId,
        string message,
        string? mediaType = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        ParserId = string.IsNullOrWhiteSpace(parserId) ? "unknown" : parserId.Trim();
        MediaType = mediaType;
    }

    /// <summary>Gets the identifier of the parser that rejected the payload.</summary>
    public string ParserId { get; }

    /// <summary>Gets the optional media type associated with the failed payload.</summary>
    public string? MediaType { get; }

    /// <summary>Gets the normalized error category (<see cref="ErrorCategory.ParseSchemaError"/>).</summary>
    public ErrorCategory Category => ErrorCategory.ParseSchemaError;
}
