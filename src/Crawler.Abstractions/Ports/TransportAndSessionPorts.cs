using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Declared protocol and execution capabilities exposed by an <see cref="ITransport"/> implementation.
/// </summary>
[Flags]
public enum TransportCapabilities
{
    /// <summary>No capabilities declared.</summary>
    None = 0,

    /// <summary>Supports HTTP/1.1.</summary>
    Http11 = 1 << 0,

    /// <summary>Supports HTTP/2 multiplexing.</summary>
    Http2 = 1 << 1,

    /// <summary>Supports HTTP/3 / QUIC.</summary>
    Http3 = 1 << 2,

    /// <summary>Supports forward-only response streaming without full buffering.</summary>
    Streaming = 1 << 3,

    /// <summary>Supports HTTP byte-range partial requests.</summary>
    RangeRequests = 1 << 4,

    /// <summary>Supports streaming multipart uploads.</summary>
    MultipartUpload = 1 << 5,

    /// <summary>Supports isolated headless browser rendering.</summary>
    BrowserRendering = 1 << 6,

    /// <summary>Supports explicit proxy/egress routing.</summary>
    ProxySupport = 1 << 7,

    /// <summary>Supports explicit scoped session cookies.</summary>
    SessionCookies = 1 << 8,
}

/// <summary>
/// Attempt-scoped transport execution context supplied by the fixed RequestExecutor (Design 02 §2–§3).
/// </summary>
public sealed record TransportContext(
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptEpoch Attempt,
    TenantId TenantId,
    string SourceId,
    SessionId? SessionId,
    long MaxBufferedBytes,
    string? TraceId = null,
    bool DisableAutoRedirects = false);

/// <summary>
/// Core network/protocol transport contract (Design 02 §2).
/// Never exposes concrete <c>HttpClient</c> or <c>HttpResponseMessage</c> types.
/// </summary>
public interface ITransport
{
    /// <summary>Gets the stable unique transport identifier (e.g., <c>"http"</c>, <c>"downloader"</c>, <c>"playwright"</c>).</summary>
    string TransportId { get; }

    /// <summary>Gets the capabilities supported by this transport.</summary>
    TransportCapabilities Capabilities { get; }

    /// <summary>
    /// Executes an already admitted and prepared request and returns a single-owner <see cref="CrawlResponse"/>.
    /// </summary>
    ValueTask<CrawlResponse> SendAsync(
        PreparedRequest request,
        TransportContext context,
        CancellationToken ct = default);
}

/// <summary>
/// Immutable authorization-scoped session snapshot storing explicit cookies and tokens (Design 02 §4, Design 03 §2).
/// </summary>
public sealed record SessionSnapshot(
    SessionId SessionId,
    TenantId TenantId,
    string SourceId,
    IReadOnlyDictionary<string, string> Cookies,
    IReadOnlyDictionary<string, string> Tokens,
    DateTimeOffset? ExpiresAtUtc,
    long Version);

/// <summary>
/// Port for scoped, isolated session persistence and invalidation.
/// </summary>
public interface ISessionStore
{
    /// <summary>Loads an active session snapshot scoped to tenant and source, or <see langword="null"/> if absent/expired.</summary>
    ValueTask<SessionSnapshot?> GetAsync(
        TenantId tenantId,
        string sourceId,
        SessionId sessionId,
        CancellationToken ct = default);

    /// <summary>Persists an updated session snapshot with optimistic concurrency version checking.</summary>
    ValueTask SaveAsync(SessionSnapshot snapshot, CancellationToken ct = default);

    /// <summary>Invalidates and removes a session snapshot so subsequent attempts trigger clean re-authentication.</summary>
    ValueTask InvalidateAsync(
        TenantId tenantId,
        string sourceId,
        SessionId sessionId,
        CancellationToken ct = default);
}
