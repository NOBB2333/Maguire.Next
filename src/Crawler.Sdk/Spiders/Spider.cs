using System.Runtime.CompilerServices;
using Crawler.Abstractions.Execution;

namespace Crawler.Sdk.Spiders;

/// <summary>
/// Abstract base class for business Spider implementations (TECHNICAL-SPEC.md §4.1–§4.2, Design 01 §1–§3).
/// Spiders define seed discovery, ordinary C# business operations (<c>[SpiderOperation]</c>), and response handlers (<c>[CrawlHandler]</c>),
/// without owning runtime thread pools, schedulers, or raw <c>HttpClient</c> instances.
/// </summary>
public abstract class Spider
{
    /// <summary>
    /// Asynchronously yields initial durable <see cref="TaskSpec"/> seeds for a Run.
    /// Supports finite or continuous streaming inputs without requiring a pre-known task count.
    /// </summary>
    public virtual async IAsyncEnumerable<TaskSpec> SeedAsync(
        SpiderContext context,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ct.ThrowIfCancellationRequested();
        await Task.CompletedTask.ConfigureAwait(false);
        yield break;
    }
}
