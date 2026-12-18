namespace Crawler.Abstractions.Observability;

/// <summary>
/// The three fixed execution observation boundaries permitted in Crawler V7 (Design 04 §2, Design 11 §2).
/// </summary>
public enum ExecutionBoundaryKind
{
    /// <summary>Authoritative Run lifecycle boundary.</summary>
    Run = 0,

    /// <summary>Leased Task Attempt execution boundary.</summary>
    TaskAttempt = 1,

    /// <summary>Single physical network Request lifecycle boundary (admission through response body completion/disposal).</summary>
    Request = 2,
}
