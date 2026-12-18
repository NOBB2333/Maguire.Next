using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Ports;

/// <summary>
/// Immutable descriptor for a registered <c>[SpiderOperation]</c> business entrypoint (Design 01 §2).
/// </summary>
public sealed record OperationDescriptor(
    string OperationId,
    string InputTypeName,
    string OutputTypeName,
    int SchemaVersion,
    bool IsPublic,
    IdempotencyClass Idempotency,
    string? Description = null);

/// <summary>
/// Immutable descriptor for a registered <c>[CrawlHandler]</c> response callback (Design 01 §2).
/// </summary>
public sealed record HandlerDescriptor(
    string HandlerId,
    string? Description = null);

/// <summary>
/// Immutable metadata definition of a registered Spider and its operations, handlers, and declared capabilities (Design 01 §2).
/// </summary>
public sealed record SpiderDefinition(
    SpiderId SpiderId,
    PackageVersionKey PackageVersion,
    IReadOnlyList<OperationDescriptor> Operations,
    IReadOnlyList<HandlerDescriptor> Handlers,
    IReadOnlyList<string> Capabilities,
    string? ConfigurationSchemaPath = null,
    string? Description = null);

/// <summary>
/// Spider declaration entry within <see cref="SpiderPackageManifest"/> (Design 05 §2).
/// </summary>
public sealed record SpiderManifestEntry(
    SpiderId Id,
    IReadOnlyList<string> Operations,
    IReadOnlyList<string> Handlers);

/// <summary>
/// Serializable manifest (<c>spider.json</c>) describing a compiled Spider Package artifact (Design 05 §2).
/// </summary>
public sealed record SpiderPackageManifest(
    int ManifestVersion,
    string PackageId,
    string Version,
    string SdkVersion,
    string Runtime,
    string EntryAssembly,
    string EntryType,
    IReadOnlyList<SpiderManifestEntry> Spiders,
    IReadOnlyList<string> Capabilities,
    string? ConfigurationSchema = null);

/// <summary>
/// Read-only catalog of registered Spiders, Operations, and Handlers.
/// </summary>
public interface ISpiderCatalog
{
    /// <summary>Gets all registered Spider definitions in this catalog.</summary>
    IReadOnlyList<SpiderDefinition> GetSpiders();

    /// <summary>Attempts to retrieve a Spider definition by stable <see cref="SpiderId"/>.</summary>
    bool TryGetSpider(SpiderId spiderId, out SpiderDefinition? definition);

    /// <summary>Attempts to retrieve an Operation descriptor by Spider ID and Operation ID.</summary>
    bool TryGetOperation(SpiderId spiderId, string operationId, out OperationDescriptor? descriptor);

    /// <summary>Attempts to retrieve a Handler descriptor by Spider ID and Handler ID.</summary>
    bool TryGetHandler(SpiderId spiderId, string handlerId, out HandlerDescriptor? descriptor);
}
