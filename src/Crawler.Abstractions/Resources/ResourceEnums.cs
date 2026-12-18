namespace Crawler.Abstractions.Resources;

/// <summary>
/// Hierarchical and cross-cutting scope dimensions enforced concurrently by <see cref="IResourceGovernor"/> (Design 08 §1, §4).
/// </summary>
public enum ResourceScopeKind
{
    /// <summary>Cluster-wide hard global limit.</summary>
    Global = 0,

    /// <summary>Per-tenant hard limit.</summary>
    Tenant = 1,

    /// <summary>Per-solution hard limit.</summary>
    Solution = 2,

    /// <summary>Per-spider limit (scoped by tenant/solution or cross-tenant spider ceiling).</summary>
    Spider = 3,

    /// <summary>Per-run limit.</summary>
    Run = 4,

    /// <summary>Cross-cutting authorized data source limit shared across tenants and workers.</summary>
    Source = 5,

    /// <summary>Cross-cutting target domain limit.</summary>
    Domain = 6,

    /// <summary>Cross-cutting target IP address limit.</summary>
    IpAddress = 7,

    /// <summary>Per-worker physical capacity limit.</summary>
    Worker = 8,

    /// <summary>Per-task-class scheduling fairness scope.</summary>
    TaskClass = 9,
}

/// <summary>
/// Distinct resource classes whose concurrency, rate, memory, and execution stages are accounted independently (Design 08 §1, §4.2).
/// </summary>
public enum ResourceKind
{
    /// <summary>In-flight network request concurrency slots (released after response body completes/disposes).</summary>
    RequestConcurrency = 0,

    /// <summary>Physical request rate tokens (consumed on send; never refunded on HTTP failure).</summary>
    RequestRate = 1,

    /// <summary>Pooled in-flight buffered response/processing byte credits.</summary>
    BufferedBytes = 2,

    /// <summary>CPU compute/parsing execution slots (released while awaiting network/storage I/O).</summary>
    CpuSlot = 3,

    /// <summary>Database/sink storage commit slots.</summary>
    StorageSlot = 4,

    /// <summary>Large-file streaming/download pool slots.</summary>
    FileSlot = 5,

    /// <summary>Isolated browser engine execution slots.</summary>
    BrowserSlot = 6,

    /// <summary>Network/storage sustained bandwidth budget in bytes per second.</summary>
    BandwidthBytesPerSec = 7,
}

/// <summary>
/// Standardized diagnostic wait reasons explaining admission delays without serving as authorization truth (Design 11 §3).
/// </summary>
public enum WaitReason
{
    /// <summary>No admission wait occurred.</summary>
    None = 0,

    /// <summary>Delayed by global cluster concurrency limit.</summary>
    GlobalLimit = 1,

    /// <summary>Delayed by tenant concurrency limit.</summary>
    TenantLimit = 2,

    /// <summary>Delayed by solution concurrency limit.</summary>
    SolutionLimit = 3,

    /// <summary>Delayed by spider concurrency limit.</summary>
    SpiderLimit = 4,

    /// <summary>Delayed by run concurrency limit.</summary>
    RunLimit = 5,

    /// <summary>Delayed by cross-cutting source concurrency limit.</summary>
    SourceLimit = 6,

    /// <summary>Delayed by cross-cutting target domain limit.</summary>
    DomainLimit = 7,

    /// <summary>Delayed by cross-cutting target IP limit.</summary>
    IpLimit = 8,

    /// <summary>Delayed by local worker capacity ceiling.</summary>
    WorkerCapacity = 9,

    /// <summary>Delayed by token-bucket or sliding-window request rate limit.</summary>
    RateLimit = 10,

    /// <summary>Delayed by worker pooled byte credit budget.</summary>
    ByteBudget = 11,

    /// <summary>Delayed by downstream DB/storage/disk backpressure.</summary>
    StorageBackpressure = 12,

    /// <summary>Delayed because the Run or target scope is paused.</summary>
    Paused = 13,

    /// <summary>Delayed because authoritative distributed quota grants are temporarily unavailable.</summary>
    GrantUnavailable = 14,
}

/// <summary>
/// Convergence state for dynamically updated resource policies (Design 08 §2, §4.3).
/// </summary>
public enum PolicyEnforcementState
{
    /// <summary>Policy revision accepted and distributed to workers.</summary>
    Applied = 0,

    /// <summary>Limit was reduced; new admission is blocked while existing in-flight permits drain naturally.</summary>
    Draining = 1,

    /// <summary>Active in-flight usage is at or below the new policy limit across participating nodes.</summary>
    Satisfied = 2,
}
