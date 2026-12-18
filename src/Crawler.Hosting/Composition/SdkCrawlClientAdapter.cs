using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;
using Crawler.Sdk.Http;

namespace Crawler.Hosting.Composition;

/// <summary>
/// Composition-root bridge adapting <see cref="ICrawlClient"/> (in <c>Crawler.Sdk</c>)
/// to <see cref="IRequestExecutor"/> (in <c>Crawler.Abstractions</c>) without creating horizontal dependencies
/// between <c>Crawler.Runtime</c> and <c>Crawler.Sdk</c> (TECHNICAL-SPEC.md §2.2, Design 02 §2–§3).
/// </summary>
public sealed class SdkCrawlClientAdapter : ICrawlClient
{
    private readonly IRequestExecutor _requestExecutor;
    private readonly RequestExecutionContext _executionContext;

    /// <summary>
    /// Initializes an attempt-scoped <see cref="SdkCrawlClientAdapter"/>.
    /// </summary>
    public SdkCrawlClientAdapter(IRequestExecutor requestExecutor, RequestExecutionContext executionContext)
    {
        ArgumentNullException.ThrowIfNull(requestExecutor);
        ArgumentNullException.ThrowIfNull(executionContext);

        _requestExecutor = requestExecutor;
        _executionContext = executionContext;
    }

    /// <inheritdoc />
    public ValueTask<CrawlResponse> SendAsync(RequestSpec spec, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(spec);
        return _requestExecutor.ExecuteAsync(spec, _executionContext, ct);
    }

    /// <inheritdoc />
    public ValueTask<CrawlResponse> SendAsync(
        RequestTarget target,
        Action<RequestBuilder> configureAndSign,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(configureAndSign);

        // ExecuteAsync invokes this synchronous factory ONLY AFTER resource admission succeeds
        // and RE-INVOKES it on every safe retry so signatures/timestamps/nonces are always freshly built post-admission!
        return _requestExecutor.ExecuteAsync(
            target,
            () =>
            {
                var builder = new RequestBuilder(target);
                configureAndSign(builder);
                return builder.BuildPreparedRequest();
            },
            _executionContext,
            ct: ct);
    }

    /// <inheritdoc />
    public async ValueTask<TResponse> SendJsonAsync<TResponse>(
        RequestSpec spec,
        JsonTypeInfo<TResponse>? typeInfo = null,
        CancellationToken ct = default)
    {
        await using var response = await SendAsync(spec, ct).ConfigureAwait(false);
        return await response.ReadJsonAsync(typeInfo, ct: ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<TResponse> SendJsonAsync<TResponse>(
        RequestTarget target,
        Action<RequestBuilder> configureAndSign,
        JsonTypeInfo<TResponse>? typeInfo = null,
        CancellationToken ct = default)
    {
        await using var response = await SendAsync(target, configureAndSign, ct).ConfigureAwait(false);
        return await response.ReadJsonAsync(typeInfo, ct: ct).ConfigureAwait(false);
    }
}
