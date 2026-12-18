using System.Runtime.CompilerServices;
using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Identifiers;
using Crawler.Sdk.Serialization;

namespace Crawler.Sdk.Spiders;

/// <summary>
/// Streaming initialization context passed to <see cref="Spider.SeedAsync"/> without requiring a known total task count
/// (TECHNICAL-SPEC.md §4.2, §4.4).
/// </summary>
public sealed class SpiderContext
{
    private readonly IAsyncEnumerable<ReadOnlyMemory<byte>>? _rawInputs;

    /// <summary>
    /// Initializes a <see cref="SpiderContext"/> for Run seeding.
    /// </summary>
    public SpiderContext(
        RunId runId,
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        string spiderVersionHash,
        IAsyncEnumerable<ReadOnlyMemory<byte>>? rawInputs = null,
        IReadOnlyDictionary<string, string>? parameters = null,
        CancellationToken cancellationToken = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        if (!solutionId.IsValid)
        {
            throw new ArgumentException("SolutionId must be initialized.", nameof(solutionId));
        }

        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be initialized.", nameof(spiderId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(spiderVersionHash);

        RunId = runId;
        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersionHash = spiderVersionHash.Trim();
        _rawInputs = rawInputs;
        Parameters = (parameters is null
            ? new Dictionary<string, string>(StringComparer.Ordinal)
            : new Dictionary<string, string>(parameters, StringComparer.Ordinal)).AsReadOnly();
        CancellationToken = cancellationToken;
    }

    /// <summary>Gets the active Run identifier.</summary>
    public RunId RunId { get; }

    /// <summary>Gets the tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the business solution scope.</summary>
    public SolutionId SolutionId { get; }

    /// <summary>Gets the Spider identifier.</summary>
    public SpiderId SpiderId { get; }

    /// <summary>Gets the pinned Spider package content hash.</summary>
    public string SpiderVersionHash { get; }

    /// <summary>Gets immutable string configuration parameters snapshotted for this Run.</summary>
    public IReadOnlyDictionary<string, string> Parameters { get; }

    /// <summary>Gets the cooperative cancellation token for seeding.</summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>
    /// Lazily streams and deserializes typed UTF-8 JSON seed inputs without requiring pre-known totals.
    /// </summary>
    public async IAsyncEnumerable<T> ReadInputAsync<T>(
        JsonTypeInfo<T>? typeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_rawInputs is null)
        {
            yield break;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(CancellationToken, ct);
        await foreach (var itemUtf8 in _rawInputs.WithCancellation(linked.Token).ConfigureAwait(false))
        {
            yield return SpiderJsonSerializer.Deserialize(itemUtf8, typeInfo);
        }
    }
}
