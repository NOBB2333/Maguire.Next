using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Ports;

namespace Crawler.Runtime.Execution;

/// <summary>
/// Non-network <see cref="IRequestExecutor"/> injected into <see cref="TaskKind.OfflineCompute"/> tasks
/// so offline operations are guaranteed to make zero network calls or resource permit acquisitions (Design 03 §4).
/// </summary>
public sealed class RejectingNetworkRequestExecutor : IRequestExecutor
{
    /// <summary>Gets the singleton <see cref="RejectingNetworkRequestExecutor"/> instance.</summary>
    public static RejectingNetworkRequestExecutor Instance { get; } = new();

    private RejectingNetworkRequestExecutor()
    {
    }

    /// <inheritdoc />
    public ValueTask<CrawlResponse> ExecuteAsync(
        RequestSpec spec,
        RequestExecutionContext context,
        CancellationToken ct = default) =>
        throw new InvalidOperationException(
            "OfflineCompute tasks are strictly forbidden from issuing network requests (Design 03 §4).");

    /// <inheritdoc />
    public ValueTask<CrawlResponse> ExecuteAsync(
        RequestTarget target,
        Func<PreparedRequest> buildPreparedRequest,
        RequestExecutionContext context,
        RetryPolicy? retryPolicy = null,
        IdempotencyClass? idempotencyOverride = null,
        CancellationToken ct = default) =>
        throw new InvalidOperationException(
            "OfflineCompute tasks are strictly forbidden from issuing network requests (Design 03 §4).");
}
