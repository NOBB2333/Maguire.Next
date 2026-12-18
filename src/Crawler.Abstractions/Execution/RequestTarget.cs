using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Pre-admission target declaration required before acquiring resource permits for post-admission request signing (Design 02 §2).
/// </summary>
public sealed record RequestTarget
{
    /// <summary>
    /// Initializes a validated <see cref="RequestTarget"/>.
    /// </summary>
    public RequestTarget(
        string sourceId,
        Uri uri,
        string method = "GET",
        SessionId? sessionId = null,
        string? transportId = null,
        ResponseMode expectedResponseMode = ResponseMode.Auto)
    {
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        ArgumentNullException.ThrowIfNull(uri);
        if (sessionId is { IsValid: false })
        {
            throw new ArgumentException("SessionId, when specified, must be initialized.", nameof(sessionId));
        }

        Method = ValidateHttpMethod(method);
        Uri = uri;
        SessionId = sessionId;
        TransportId = string.IsNullOrWhiteSpace(transportId) ? null : IdentifierValidation.ValidateStringId(transportId, nameof(transportId));
        ExpectedResponseMode = expectedResponseMode;
    }

    /// <summary>Gets the authorized logical data source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the target relative or absolute URI.</summary>
    public Uri Uri { get; }

    /// <summary>Gets the HTTP method (uppercase token).</summary>
    public string Method { get; }

    /// <summary>Gets the optional authorization session affinity identifier.</summary>
    public SessionId? SessionId { get; }

    /// <summary>Gets the optional explicit transport identifier.</summary>
    public string? TransportId { get; }

    /// <summary>Gets the expected response body consumption mode.</summary>
    public ResponseMode ExpectedResponseMode { get; }

    /// <summary>
    /// Creates a <see cref="RequestTarget"/> for a named authorized source and relative or absolute URI string.
    /// </summary>
    public static RequestTarget ForSource(
        string sourceId,
        string uri,
        SessionId? sessionId = null,
        string method = "GET",
        string? transportId = null,
        ResponseMode expectedResponseMode = ResponseMode.Auto)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);
        return new RequestTarget(
            sourceId,
            new Uri(uri, UriKind.RelativeOrAbsolute),
            method,
            sessionId,
            transportId,
            expectedResponseMode);
    }

    internal static string ValidateHttpMethod(string method)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        var normalized = method.ToUpperInvariant();
        for (var i = 0; i < normalized.Length; i++)
        {
            var ch = normalized[i];
            if (!(ch is >= 'A' and <= 'Z' or >= '0' and <= '9' or '-' or '_'))
            {
                throw new ArgumentException($"Invalid HTTP method token '{method}'.", nameof(method));
            }
        }

        return normalized;
    }
}
