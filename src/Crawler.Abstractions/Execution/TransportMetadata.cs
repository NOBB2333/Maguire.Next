namespace Crawler.Abstractions.Execution;

/// <summary>
/// Monotonic timing breakdown captured for a single physical request (Design 11 §2).
/// </summary>
public readonly record struct TransportTimings
{
    /// <summary>
    /// Initializes a validated <see cref="TransportTimings"/> snapshot.
    /// </summary>
    public TransportTimings(
        TimeSpan admissionWait,
        TimeSpan connectAndHeaders,
        TimeSpan bodyRead,
        TimeSpan totalElapsed)
    {
        if (admissionWait < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(admissionWait));
        }

        if (connectAndHeaders < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(connectAndHeaders));
        }

        if (bodyRead < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(bodyRead));
        }

        if (totalElapsed < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(totalElapsed));
        }

        AdmissionWait = admissionWait;
        ConnectAndHeaders = connectAndHeaders;
        BodyRead = bodyRead;
        TotalElapsed = totalElapsed;
    }

    /// <summary>Gets zero timings.</summary>
    public static TransportTimings Zero => default;

    /// <summary>Gets the time spent waiting for resource admission permits.</summary>
    public TimeSpan AdmissionWait { get; }

    /// <summary>Gets the time spent connecting and receiving HTTP response headers.</summary>
    public TimeSpan ConnectAndHeaders { get; }

    /// <summary>Gets the time spent consuming the response body (may overlap with parsing).</summary>
    public TimeSpan BodyRead { get; }

    /// <summary>Gets the total physical request elapsed duration.</summary>
    public TimeSpan TotalElapsed { get; }
}

/// <summary>
/// Immutable transport response metadata separated from body representation ownership (TECHNICAL-SPEC.md §10.1).
/// </summary>
public sealed class TransportMetadata
{
    /// <summary>
    /// Initializes a validated <see cref="TransportMetadata"/> instance.
    /// </summary>
    public TransportMetadata(
        int statusCode,
        Uri finalUri,
        string protocolVersion = "1.1",
        string? mediaType = null,
        string? characterSet = null,
        long? contentLength = null,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        TransportTimings timings = default,
        bool supportsRange = false,
        string? eTag = null,
        DateTimeOffset? lastModified = null)
    {
        if (statusCode is < 100 or > 599)
        {
            throw new ArgumentOutOfRangeException(nameof(statusCode), statusCode, "HTTP status code must be between 100 and 599.");
        }

        ArgumentNullException.ThrowIfNull(finalUri);
        ArgumentException.ThrowIfNullOrWhiteSpace(protocolVersion);

        if (contentLength.HasValue && contentLength.Value < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(contentLength), "ContentLength cannot be negative.");
        }

        StatusCode = statusCode;
        FinalUri = finalUri;
        ProtocolVersion = protocolVersion;
        MediaType = mediaType;
        CharacterSet = characterSet;
        ContentLength = contentLength;
        Headers = headers is null || headers.Count == 0
            ? Array.AsReadOnly(Array.Empty<KeyValuePair<string, string>>())
            : Array.AsReadOnly([.. headers]);
        Timings = timings;
        SupportsRange = supportsRange;
        ETag = eTag;
        LastModified = lastModified?.ToUniversalTime();
    }

    /// <summary>Gets the HTTP status code.</summary>
    public int StatusCode { get; }

    /// <summary>Gets the final URI after any validated redirects.</summary>
    public Uri FinalUri { get; }

    /// <summary>Gets the negotiated HTTP protocol version (e.g., 1.1, 2.0, 3.0).</summary>
    public string ProtocolVersion { get; }

    /// <summary>Gets the normalized media type (e.g., <c>application/json</c>).</summary>
    public string? MediaType { get; }

    /// <summary>Gets the optional character set declared in Content-Type.</summary>
    public string? CharacterSet { get; }

    /// <summary>Gets the declared content length in bytes, if known.</summary>
    public long? ContentLength { get; }

    /// <summary>Gets the immutable ordered response headers.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers { get; }

    /// <summary>Gets the monotonic transport timing breakdown.</summary>
    public TransportTimings Timings { get; }

    /// <summary>Gets a value indicating whether the server advertised Range request support.</summary>
    public bool SupportsRange { get; }

    /// <summary>Gets the optional HTTP ETag validator.</summary>
    public string? ETag { get; }

    /// <summary>Gets the optional HTTP Last-Modified UTC timestamp.</summary>
    public DateTimeOffset? LastModified { get; }

    /// <summary>Gets a value indicating whether <see cref="StatusCode"/> is in the 2xx success range.</summary>
    public bool IsSuccessStatusCode => StatusCode is >= 200 and <= 299;

    /// <summary>
    /// Returns the first header value matching <paramref name="headerName"/> (case-insensitive), or <see langword="null"/>.
    /// </summary>
    public string? TryGetHeader(string headerName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(headerName);
        for (var i = 0; i < Headers.Count; i++)
        {
            if (string.Equals(Headers[i].Key, headerName, StringComparison.OrdinalIgnoreCase))
            {
                return Headers[i].Value;
            }
        }

        return null;
    }
}
