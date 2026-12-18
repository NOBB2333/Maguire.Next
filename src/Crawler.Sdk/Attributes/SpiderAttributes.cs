using Crawler.Abstractions.Execution;

namespace Crawler.Sdk.Attributes;

/// <summary>
/// Marks a concrete <see cref="Spiders.Spider"/> class for static compile-time discovery and registration by <c>Crawler.Generators</c> (Design 01 §3).
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class SpiderAttribute : Attribute
{
    /// <summary>
    /// Initializes a <see cref="SpiderAttribute"/> with a stable spider identifier.
    /// </summary>
    /// <param name="id">Stable identifier (e.g., <c>"catalog"</c>, <c>"ecommerce.prices"</c>).</param>
    public SpiderAttribute(string id)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        Id = id;
    }

    /// <summary>Gets the stable spider identifier.</summary>
    public string Id { get; }

    /// <summary>Gets or sets the semantic spider version metadata.</summary>
    public string Version { get; init; } = "1.0.0";

    /// <summary>Gets or sets an optional human-readable spider description.</summary>
    public string? Description { get; init; }

    /// <summary>Gets or sets declared capability tokens (e.g., <c>"http"</c>, <c>"assets"</c>).</summary>
    public string[] Capabilities { get; init; } = [];
}

/// <summary>
/// Marks a public instance method on a <c>[Spider]</c> class as a registered durable business Operation (Design 01 §2–§3).
/// </summary>
[AttributeUsage(AttributeTargets.Method, Inherited = false, AllowMultiple = false)]
public sealed class SpiderOperationAttribute : Attribute
{
    /// <summary>
    /// Initializes a <see cref="SpiderOperationAttribute"/> with a stable operation identifier.
    /// </summary>
    /// <param name="id">Stable operation identifier unique within the Spider (e.g., <c>"price.query"</c>).</param>
    public SpiderOperationAttribute(string id)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        Id = id;
    }

    /// <summary>Gets the stable operation identifier.</summary>
    public string Id { get; }

    /// <summary>Gets or sets the input/output contract schema version (&gt;= 1).</summary>
    public int SchemaVersion { get; init; } = 1;

    /// <summary>Gets or sets whether this operation may be invoked through the external Runtime API.</summary>
    public bool IsPublic { get; init; } = true;

    /// <summary>Gets or sets the idempotency classification governing retries.</summary>
    public IdempotencyClass Idempotency { get; init; } = IdempotencyClass.SafeIdempotent;

    /// <summary>Gets or sets an optional description for API documentation and discovery.</summary>
    public string? Description { get; init; }
}

/// <summary>
/// Marks a public instance method on a <c>[Spider]</c> class as a registered declarative HTTP response Handler (Design 01 §2–§3).
/// </summary>
[AttributeUsage(AttributeTargets.Method, Inherited = false, AllowMultiple = false)]
public sealed class CrawlHandlerAttribute : Attribute
{
    /// <summary>
    /// Initializes a <see cref="CrawlHandlerAttribute"/> with a stable handler identifier.
    /// </summary>
    /// <param name="id">Stable handler identifier unique within the Spider (e.g., <c>"parse.page"</c>).</param>
    public CrawlHandlerAttribute(string id)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        Id = id;
    }

    /// <summary>Gets the stable handler identifier.</summary>
    public string Id { get; }

    /// <summary>Gets or sets an optional description.</summary>
    public string? Description { get; init; }
}
