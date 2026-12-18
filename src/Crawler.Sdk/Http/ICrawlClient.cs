using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;

namespace Crawler.Sdk.Http;

/// <summary>
/// Controlled runtime HTTP client exposed to Spider code (Design 01 §2–§3, Design 02 §2–§3).
/// Every request passes through the fixed RequestExecutor, ResourceGovernor admission, and passive Request boundary observer.
/// </summary>
public interface ICrawlClient
{
    /// <summary>
    /// Sends an immutable <see cref="RequestSpec"/> through resource admission and returns a single-owner <see cref="CrawlResponse"/>.
    /// </summary>
    ValueTask<CrawlResponse> SendAsync(RequestSpec spec, CancellationToken ct = default);

    /// <summary>
    /// Acquires resource admission for <paramref name="target"/> first, then invokes the synchronous in-memory
    /// <paramref name="configureAndSign"/> callback to construct and sign the request immediately before transmission (Design 02 §2–§3).
    /// The callback is strictly attempt-local and is NEVER persisted.
    /// </summary>
    ValueTask<CrawlResponse> SendAsync(
        RequestTarget target,
        Action<RequestBuilder> configureAndSign,
        CancellationToken ct = default);

    /// <summary>
    /// Sends <paramref name="spec"/>, reads the JSON response within configured byte limits, disposes the response, and returns <typeparamref name="TResponse"/>.
    /// </summary>
    ValueTask<TResponse> SendJsonAsync<TResponse>(
        RequestSpec spec,
        JsonTypeInfo<TResponse>? typeInfo = null,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires resource admission for <paramref name="target"/>, invokes <paramref name="configureAndSign"/> post-admission,
    /// parses the JSON response, disposes the response, and returns <typeparamref name="TResponse"/>.
    /// </summary>
    ValueTask<TResponse> SendJsonAsync<TResponse>(
        RequestTarget target,
        Action<RequestBuilder> configureAndSign,
        JsonTypeInfo<TResponse>? typeInfo = null,
        CancellationToken ct = default);
}
