using Microsoft.CodeAnalysis;

namespace Crawler.Generators;

/// <summary>
/// Compile-time diagnostic descriptors emitted by <see cref="SpiderRegistrationGenerator"/>.
/// </summary>
public static class SpiderGeneratorDiagnostics
{
    private const string Category = "Crawler.Sdk";

#pragma warning disable RS2008 // Pre-1.0 analyzer; AnalyzerReleases.Shipped/Unshipped.md tracking will be added when public NuGet packaging begins.

    /// <summary>CRAWL001: Duplicate [Spider] ID within the same compilation.</summary>
    public static readonly DiagnosticDescriptor DuplicateSpiderId = new(
        id: "CRAWL001",
        title: "Duplicate Spider identifier",
        messageFormat: "Duplicate [Spider] identifier '{0}' found in compilation; Spider IDs must be unique",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        customTags: WellKnownDiagnosticTags.CompilationEnd);

    /// <summary>CRAWL002: Duplicate [SpiderOperation] ID within a Spider.</summary>
    public static readonly DiagnosticDescriptor DuplicateOperationId = new(
        id: "CRAWL002",
        title: "Duplicate SpiderOperation identifier",
        messageFormat: "Duplicate [SpiderOperation] identifier '{0}' declared on Spider '{1}'",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    /// <summary>CRAWL003: Duplicate [CrawlHandler] ID within a Spider.</summary>
    public static readonly DiagnosticDescriptor DuplicateHandlerId = new(
        id: "CRAWL003",
        title: "Duplicate CrawlHandler identifier",
        messageFormat: "Duplicate [CrawlHandler] identifier '{0}' declared on Spider '{1}'",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    /// <summary>CRAWL004: Invalid [SpiderOperation] or [CrawlHandler] method signature.</summary>
    public static readonly DiagnosticDescriptor InvalidMethodSignature = new(
        id: "CRAWL004",
        title: "Invalid Operation or Handler method signature",
        messageFormat: "Method '{0}' has an invalid signature: {1}",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    /// <summary>CRAWL005: Empty or invalid Spider/Operation/Handler identifier format.</summary>
    public static readonly DiagnosticDescriptor InvalidIdentifierFormat = new(
        id: "CRAWL005",
        title: "Invalid Crawler identifier format",
        messageFormat: "{0} identifier '{1}' is empty or invalid; identifiers must start with an ASCII letter or digit and contain only [A-Za-z0-9._-] (1..128 chars)",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    /// <summary>CRAWL006: Invalid [Spider] class declaration (abstract, non-public, generic, non-Spider base, or missing public parameterless constructor).</summary>
    public static readonly DiagnosticDescriptor InvalidSpiderClass = new(
        id: "CRAWL006",
        title: "Invalid Spider class declaration",
        messageFormat: "[Spider] class '{0}' is invalid: {1}",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

#pragma warning restore RS2008
}
