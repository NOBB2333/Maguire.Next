using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Abstractions.Resources;

/// <summary>
/// Full multi-dimensional scope vector evaluated simultaneously during resource admission (Design 08 §1, §4).
/// Combines hierarchical scopes (Tenant/Solution/Spider/Run) with cross-cutting hard constraints (Source/Domain/IP/Worker).
/// </summary>
public sealed record ResourceScopeVector
{
    /// <summary>Initializes an immutable <see cref="ResourceScopeVector"/>.</summary>
    public ResourceScopeVector(
        TenantId? tenantId = null,
        SolutionId? solutionId = null,
        SpiderId? spiderId = null,
        RunId? runId = null,
        string? sourceId = null,
        string? domain = null,
        string? ipAddress = null,
        WorkerId? workerId = null,
        string? taskClass = null)
    {
        TenantId = tenantId is { IsValid: true } t ? t : null;
        SolutionId = solutionId is { IsValid: true } s ? s : null;
        SpiderId = spiderId is { IsValid: true } sp ? sp : null;
        RunId = runId is { IsValid: true } r ? r : null;
        SourceId = string.IsNullOrWhiteSpace(sourceId) ? null : sourceId.Trim();
        Domain = string.IsNullOrWhiteSpace(domain) ? null : domain.Trim().ToLowerInvariant();
        IpAddress = string.IsNullOrWhiteSpace(ipAddress) ? null : ipAddress.Trim();
        WorkerId = workerId is { IsValid: true } w ? w : null;
        TaskClass = string.IsNullOrWhiteSpace(taskClass) ? null : taskClass.Trim();
    }

    /// <summary>Gets the optional tenant scope.</summary>
    public TenantId? TenantId { get; }

    /// <summary>Gets the optional solution scope.</summary>
    public SolutionId? SolutionId { get; }

    /// <summary>Gets the optional spider scope.</summary>
    public SpiderId? SpiderId { get; }

    /// <summary>Gets the optional run scope.</summary>
    public RunId? RunId { get; }

    /// <summary>Gets the optional cross-cutting source identifier.</summary>
    public string? SourceId { get; }

    /// <summary>Gets the optional cross-cutting normalized domain.</summary>
    public string? Domain { get; }

    /// <summary>Gets the optional cross-cutting target IP address.</summary>
    public string? IpAddress { get; }

    /// <summary>Gets the optional worker scope.</summary>
    public WorkerId? WorkerId { get; }

    /// <summary>Gets the optional fair-scheduling task class.</summary>
    public string? TaskClass { get; }
}

/// <summary>
/// Versioned resource limit policy for a specific scope and resource kind (Design 08 §1–§2, §4.3).
/// A <see cref="Limit"/> of <c>0</c> explicitly blocks all new admission (never a magic unlimited sentinel).
/// </summary>
public sealed record ResourcePolicy
{
    /// <summary>Initializes a validated <see cref="ResourcePolicy"/>.</summary>
    public ResourcePolicy(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        long limit,
        long burstCapacity = 0,
        int windowSeconds = 1,
        PolicyRevision revision = default,
        PolicyEnforcementState enforcementState = PolicyEnforcementState.Applied)
    {
        var validatedId = IdentifierValidation.ValidateStringId(scopeId, nameof(scopeId), maxLength: 1024);
        ScopeId = ResourceScopeKey.NormalizeScopeId(scopeKind, validatedId);
        ArgumentOutOfRangeException.ThrowIfNegative(limit);
        ArgumentOutOfRangeException.ThrowIfNegative(burstCapacity);
        if (ResourceScopeKey.IsRateResource(resourceKind))
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(windowSeconds);
        }
        else
        {
            ArgumentOutOfRangeException.ThrowIfNegative(windowSeconds);
        }

        ScopeKind = scopeKind;
        ResourceKind = resourceKind;
        Limit = limit;
        BurstCapacity = burstCapacity;
        WindowSeconds = windowSeconds;
        Revision = revision;
        EnforcementState = enforcementState;
    }

    /// <summary>Gets the scope dimension targeted by this policy.</summary>
    public ResourceScopeKind ScopeKind { get; }

    /// <summary>Gets the scope key (e.g., <c>"global"</c>, tenant ID, source ID).</summary>
    public string ScopeId { get; }

    /// <summary>Gets the resource class governed by this policy.</summary>
    public ResourceKind ResourceKind { get; }

    /// <summary>Gets the hard upper limit (&gt;= 0; zero explicitly blocks new admission).</summary>
    public long Limit { get; }

    /// <summary>Gets the burst capacity for token-bucket rate limiters (&gt;= 0).</summary>
    public long BurstCapacity { get; }

    /// <summary>Gets the rate window duration in seconds (&gt;= 0).</summary>
    public int WindowSeconds { get; }

    /// <summary>Gets the monotonic policy revision.</summary>
    public PolicyRevision Revision { get; }

    /// <summary>Gets the current enforcement convergence state.</summary>
    public PolicyEnforcementState EnforcementState { get; }
}

/// <summary>
/// Reservation request submitted to <see cref="IResourceGovernor"/>.
/// </summary>
public sealed record ResourceReservationRequest
{
    /// <summary>Initializes a validated <see cref="ResourceReservationRequest"/>.</summary>
    public ResourceReservationRequest(
        ResourceScopeVector scope,
        ResourceKind resourceKind,
        long quantity = 1,
        PriorityClass priority = PriorityClass.Normal,
        TimeSpan? timeout = null,
        string? correlationId = null)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(quantity);
        if (timeout.HasValue && timeout.Value < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout cannot be negative.");
        }

        Scope = scope;
        ResourceKind = resourceKind;
        Quantity = quantity;
        Priority = priority;
        Timeout = timeout;
        CorrelationId = string.IsNullOrWhiteSpace(correlationId) ? null : correlationId.Trim();
    }

    /// <summary>Gets the multi-dimensional scope vector to satisfy simultaneously.</summary>
    public ResourceScopeVector Scope { get; }

    /// <summary>Gets the resource class requested.</summary>
    public ResourceKind ResourceKind { get; }

    /// <summary>Gets the strictly positive quantity requested.</summary>
    public long Quantity { get; }

    /// <summary>Gets the scheduling priority class.</summary>
    public PriorityClass Priority { get; }

    /// <summary>Gets the optional acquisition timeout.</summary>
    public TimeSpan? Timeout { get; }

    /// <summary>Gets an optional correlation ID for diagnostics.</summary>
    public string? CorrelationId { get; }
}

/// <summary>
/// Single-owner resource permit granted by <see cref="IResourceGovernor"/>.
/// Implementations MUST guarantee idempotent release on repeated or concurrent <see cref="IDisposable.Dispose"/> /
/// <see cref="IAsyncDisposable.DisposeAsync"/> calls (Design 08 §4.1).
/// </summary>
public interface IResourcePermit : IDisposable, IAsyncDisposable
{
    /// <summary>Gets the globally unique grant identifier for accounting and audit.</summary>
    string GrantId { get; }

    /// <summary>Gets the resource kind covered by this permit.</summary>
    ResourceKind ResourceKind { get; }

    /// <summary>Gets the granted resource quantity.</summary>
    long Quantity { get; }

    /// <summary>Gets the policy revision under which this permit was granted.</summary>
    PolicyRevision PolicyRevision { get; }

    /// <summary>Gets a value indicating whether this permit has already been released.</summary>
    bool IsReleased { get; }
}

/// <summary>
/// Optional diagnostic interface implemented by <see cref="IResourcePermit"/> instances to expose admission wait metadata
/// without altering authorization semantics (Design 04 §3, Design 11 §3).
/// </summary>
public interface IResourcePermitDiagnostics
{
    /// <summary>Gets the wait diagnostics recorded while acquiring this permit, or <see langword="null"/> if none.</summary>
    ResourceWaitDiagnostics? WaitDiagnostics { get; }
}

/// <summary>
/// Typed exception thrown when resource admission cannot be satisfied within configured timeout or policy limits.
/// </summary>
public sealed class ResourceAdmissionException : Exception, IClassifiedCrawlerException
{
    /// <summary>Initializes a new <see cref="ResourceAdmissionException"/>.</summary>
    public ResourceAdmissionException()
        : this(WaitReason.GlobalLimit, "Resource admission failed.")
    {
    }

    /// <summary>Initializes a new <see cref="ResourceAdmissionException"/> with a message.</summary>
    public ResourceAdmissionException(string message)
        : this(WaitReason.GlobalLimit, message)
    {
    }

    /// <summary>Initializes a new <see cref="ResourceAdmissionException"/> with a message and inner exception.</summary>
    public ResourceAdmissionException(string message, Exception? innerException)
        : this(WaitReason.GlobalLimit, message, innerException: innerException)
    {
    }

    /// <summary>Initializes a <see cref="ResourceAdmissionException"/>.</summary>
    public ResourceAdmissionException(
        WaitReason primaryWaitReason,
        string message,
        IReadOnlyList<WaitReason>? activeConstraints = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        PrimaryWaitReason = primaryWaitReason;
        ActiveConstraints = activeConstraints is null || activeConstraints.Count == 0
            ? [primaryWaitReason]
            : Array.AsReadOnly([.. activeConstraints]);
    }

    /// <summary>Gets the primary wait reason explaining why admission failed or timed out.</summary>
    public WaitReason PrimaryWaitReason { get; }

    /// <summary>Gets all constraining wait reasons active when admission failed.</summary>
    public IReadOnlyList<WaitReason> ActiveConstraints { get; }

    /// <inheritdoc />
    public ErrorCategory Category => ErrorCategory.ResourceExhausted;

    /// <inheritdoc />
    public int? StatusCode => null;

    /// <inheritdoc />
    public TimeSpan? RetryAfter => null;
}

/// <summary>
/// Diagnostic summary describing why and how long a reservation waited during admission (Design 11 §3).
/// </summary>
public sealed record ResourceWaitDiagnostics(
    WaitReason PrimaryReason,
    IReadOnlyList<WaitReason> ActiveConstraints,
    TimeSpan WaitDuration,
    PolicyRevision PolicyRevision);

/// <summary>
/// Target scope key paired with whether it may inherit a wildcard (<c>"*"</c>) default policy (Design 08 §4).
/// Bare cross-tenant Spider/Solution keys set <see cref="AllowWildcardDefault"/> to <see langword="false"/> so wildcard
/// defaults never silently merge separate tenants into a single shared cap.
/// </summary>
public readonly record struct ResourceScopeTarget(ResourceScopeKey Key, bool AllowWildcardDefault)
    : IComparable<ResourceScopeTarget>
{
    /// <inheritdoc />
    public int CompareTo(ResourceScopeTarget other) => Key.CompareTo(other.Key);
}

/// <summary>
/// Canonical composite key identifying a single governed resource policy scope in deterministic total order
/// (<see cref="ScopeKind"/>, <see cref="ScopeId"/>, <see cref="ResourceKind"/>) so distributed transactions can lock
/// multiple scopes deadlock-free (Design 08 §4.1, TECHNICAL-SPEC.md §12.3.4).
/// </summary>
public readonly record struct ResourceScopeKey : IComparable<ResourceScopeKey>
{
    /// <summary>Canonical global scope identifier.</summary>
    public const string GlobalScopeId = "global";

    /// <summary>Wildcard default-policy scope identifier for per-dimension defaults (Design 08 §4).</summary>
    public const string DefaultWildcardScopeId = "*";

    /// <summary>Initializes a validated, normalized <see cref="ResourceScopeKey"/>.</summary>
    public ResourceScopeKey(ResourceScopeKind scopeKind, string scopeId, ResourceKind resourceKind)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeId);
        ScopeKind = scopeKind;
        ScopeId = NormalizeScopeId(scopeKind, scopeId);
        ResourceKind = resourceKind;
    }

    /// <summary>Gets the scope dimension.</summary>
    public ResourceScopeKind ScopeKind { get; }

    /// <summary>Gets the normalized scope identifier.</summary>
    public string ScopeId { get; }

    /// <summary>Gets the governed resource class.</summary>
    public ResourceKind ResourceKind { get; }

    /// <inheritdoc />
    public int CompareTo(ResourceScopeKey other)
    {
        var kindCmp = ((int)ScopeKind).CompareTo((int)other.ScopeKind);
        if (kindCmp != 0)
        {
            return kindCmp;
        }

        var idCmp = string.CompareOrdinal(ScopeId, other.ScopeId);
        if (idCmp != 0)
        {
            return idCmp;
        }

        return ((int)ResourceKind).CompareTo((int)other.ResourceKind);
    }

    /// <summary>Normalizes a scope identifier according to its <see cref="ResourceScopeKind"/>.</summary>
    public static string NormalizeScopeId(ResourceScopeKind kind, string scopeId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeId);
        var trimmed = scopeId.Trim();
        return kind is ResourceScopeKind.Global or ResourceScopeKind.Domain
            ? trimmed.ToLowerInvariant()
            : trimmed;
    }

    /// <summary>Returns <see langword="true"/> when <paramref name="resourceKind"/> is a non-refundable rate resource.</summary>
    public static bool IsRateResource(ResourceKind resourceKind) =>
        resourceKind is ResourceKind.RequestRate or ResourceKind.BandwidthBytesPerSec;

    /// <summary>Maps a blocking scope dimension and resource kind to its standardized <see cref="WaitReason"/>.</summary>
    public static WaitReason MapWaitReason(ResourceScopeKind scopeKind, ResourceKind resourceKind)
    {
        if (resourceKind is ResourceKind.BufferedBytes or ResourceKind.DiskStagingBytes)
        {
            return WaitReason.ByteBudget;
        }

        if (resourceKind == ResourceKind.StorageSlot)
        {
            return WaitReason.StorageBackpressure;
        }

        if (IsRateResource(resourceKind))
        {
            return WaitReason.RateLimit;
        }

        return scopeKind switch
        {
            ResourceScopeKind.Global => WaitReason.GlobalLimit,
            ResourceScopeKind.Tenant => WaitReason.TenantLimit,
            ResourceScopeKind.Solution => WaitReason.SolutionLimit,
            ResourceScopeKind.Spider => WaitReason.SpiderLimit,
            ResourceScopeKind.Run => WaitReason.RunLimit,
            ResourceScopeKind.Source => WaitReason.SourceLimit,
            ResourceScopeKind.Domain => WaitReason.DomainLimit,
            ResourceScopeKind.IpAddress => WaitReason.IpLimit,
            ResourceScopeKind.Worker => WaitReason.WorkerCapacity,
            _ => WaitReason.GlobalLimit,
        };
    }

    /// <summary>
    /// Percent-escapes <c>%</c> and <c>/</c> within a single composite scope segment so distinct tuples such as
    /// <c>("a/b", "c")</c> and <c>("a", "b/c")</c> never collide.
    /// </summary>
    public static string EscapeScopeSegment(string segment)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(segment);
        if (!segment.Contains('%', StringComparison.Ordinal) && !segment.Contains('/', StringComparison.Ordinal))
        {
            return segment;
        }

        return segment.Replace("%", "%25", StringComparison.Ordinal).Replace("/", "%2F", StringComparison.Ordinal);
    }

    /// <summary>Formats a collision-safe tenant-scoped solution instance identifier.</summary>
    public static string FormatSolutionInstanceScope(TenantId tenantId, SolutionId solutionId) =>
        $"{EscapeScopeSegment(tenantId.Value)}/{EscapeScopeSegment(solutionId.Value)}";

    /// <summary>Formats a collision-safe tenant-and-solution-scoped spider instance identifier.</summary>
    public static string FormatSpiderInstanceScope(TenantId tenantId, SolutionId solutionId, SpiderId spiderId) =>
        $"{EscapeScopeSegment(tenantId.Value)}/{EscapeScopeSegment(solutionId.Value)}/{EscapeScopeSegment(spiderId.Value)}";

    /// <summary>Formats a collision-safe tenant-scoped spider instance identifier when no solution is supplied.</summary>
    public static string FormatSpiderInstanceScope(TenantId tenantId, SpiderId spiderId) =>
        $"{EscapeScopeSegment(tenantId.Value)}/{EscapeScopeSegment(spiderId.Value)}";

    /// <summary>Formats a collision-safe tenant/solution/spider-scoped run instance identifier.</summary>
    public static string FormatRunInstanceScope(TenantId tenantId, SolutionId solutionId, SpiderId spiderId, RunId runId) =>
        $"{EscapeScopeSegment(tenantId.Value)}/{EscapeScopeSegment(solutionId.Value)}/{EscapeScopeSegment(spiderId.Value)}/{EscapeScopeSegment(runId.Value)}";

    /// <summary>
    /// Determines whether an unmaterialized concrete scope key should fall back to a wildcard (<c>"*"</c>) template
    /// during point-in-time snapshot queries. Bare cross-tenant Spider/Solution keys do not inherit wildcards.
    /// </summary>
    public static bool IsSnapshotWildcardEligible(ResourceScopeKind scopeKind, string scopeId)
    {
        if (scopeKind == ResourceScopeKind.Global ||
            string.Equals(scopeId, DefaultWildcardScopeId, StringComparison.Ordinal))
        {
            return false;
        }

        if (scopeKind is ResourceScopeKind.Solution or ResourceScopeKind.Spider)
        {
            return scopeId.Contains('/', StringComparison.Ordinal);
        }

        return true;
    }

    /// <summary>
    /// Deterministically expands <paramref name="scope"/> into all applicable hierarchical and cross-cutting
    /// <see cref="ResourceScopeTarget"/> entries sorted in canonical lock order, flagging whether each entry
    /// is eligible for wildcard (<c>"*"</c>) default policy inheritance (Design 08 §4).
    /// </summary>
    public static IReadOnlyList<ResourceScopeTarget> ExpandTargets(ResourceScopeVector scope, ResourceKind resourceKind)
    {
        ArgumentNullException.ThrowIfNull(scope);

        var targets = new List<ResourceScopeTarget>(10)
        {
            new(new ResourceScopeKey(ResourceScopeKind.Global, GlobalScopeId, resourceKind), AllowWildcardDefault: false),
        };

        var hasTenant = scope.TenantId is { IsValid: true };
        var hasSolution = scope.SolutionId is { IsValid: true };
        var hasSpider = scope.SpiderId is { IsValid: true };

        if (hasTenant)
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.Tenant, scope.TenantId!.Value.Value, resourceKind),
                AllowWildcardDefault: true));
        }

        if (hasSolution)
        {
            var solId = scope.SolutionId!.Value;
            if (hasTenant)
            {
                var inst = FormatSolutionInstanceScope(scope.TenantId!.Value, solId);
                AddTwoTargetsOrdered(
                    targets,
                    new ResourceScopeTarget(new ResourceScopeKey(ResourceScopeKind.Solution, inst, resourceKind), AllowWildcardDefault: true),
                    new ResourceScopeTarget(new ResourceScopeKey(ResourceScopeKind.Solution, solId.Value, resourceKind), AllowWildcardDefault: false));
            }
            else
            {
                targets.Add(new ResourceScopeTarget(
                    new ResourceScopeKey(ResourceScopeKind.Solution, solId.Value, resourceKind),
                    AllowWildcardDefault: true));
            }
        }

        if (hasSpider)
        {
            var spiderId = scope.SpiderId!.Value;
            if (hasTenant && hasSolution)
            {
                var inst = FormatSpiderInstanceScope(scope.TenantId!.Value, scope.SolutionId!.Value, spiderId);
                AddTwoTargetsOrdered(
                    targets,
                    new ResourceScopeTarget(new ResourceScopeKey(ResourceScopeKind.Spider, inst, resourceKind), AllowWildcardDefault: true),
                    new ResourceScopeTarget(new ResourceScopeKey(ResourceScopeKind.Spider, spiderId.Value, resourceKind), AllowWildcardDefault: false));
            }
            else if (hasTenant)
            {
                var inst = FormatSpiderInstanceScope(scope.TenantId!.Value, spiderId);
                AddTwoTargetsOrdered(
                    targets,
                    new ResourceScopeTarget(new ResourceScopeKey(ResourceScopeKind.Spider, inst, resourceKind), AllowWildcardDefault: true),
                    new ResourceScopeTarget(new ResourceScopeKey(ResourceScopeKind.Spider, spiderId.Value, resourceKind), AllowWildcardDefault: false));
            }
            else
            {
                targets.Add(new ResourceScopeTarget(
                    new ResourceScopeKey(ResourceScopeKind.Spider, spiderId.Value, resourceKind),
                    AllowWildcardDefault: true));
            }
        }

        if (scope.RunId is { IsValid: true } run)
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.Run, run.Value, resourceKind),
                AllowWildcardDefault: true));
        }

        if (!string.IsNullOrWhiteSpace(scope.SourceId))
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.Source, scope.SourceId, resourceKind),
                AllowWildcardDefault: true));
        }

        if (!string.IsNullOrWhiteSpace(scope.Domain))
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.Domain, scope.Domain, resourceKind),
                AllowWildcardDefault: true));
        }

        if (!string.IsNullOrWhiteSpace(scope.IpAddress))
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.IpAddress, scope.IpAddress, resourceKind),
                AllowWildcardDefault: true));
        }

        if (scope.WorkerId is { IsValid: true } worker)
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.Worker, worker.Value, resourceKind),
                AllowWildcardDefault: true));
        }

        if (!string.IsNullOrWhiteSpace(scope.TaskClass))
        {
            targets.Add(new ResourceScopeTarget(
                new ResourceScopeKey(ResourceScopeKind.TaskClass, scope.TaskClass, resourceKind),
                AllowWildcardDefault: true));
        }

        return targets;
    }

    /// <summary>
    /// Deterministically expands <paramref name="scope"/> into all applicable hierarchical and cross-cutting
    /// <see cref="ResourceScopeKey"/> entries sorted in canonical lock order (Design 08 §4).
    /// </summary>
    public static IReadOnlyList<ResourceScopeKey> Expand(ResourceScopeVector scope, ResourceKind resourceKind)
    {
        var targets = ExpandTargets(scope, resourceKind);
        var keys = new ResourceScopeKey[targets.Count];
        for (var i = 0; i < targets.Count; i++)
        {
            keys[i] = targets[i].Key;
        }

        return Array.AsReadOnly(keys);
    }

    private static void AddTwoTargetsOrdered(
        List<ResourceScopeTarget> targets,
        ResourceScopeTarget first,
        ResourceScopeTarget second)
    {
        var cmp = string.CompareOrdinal(first.Key.ScopeId, second.Key.ScopeId);
        if (cmp == 0)
        {
            targets.Add(new ResourceScopeTarget(first.Key, first.AllowWildcardDefault || second.AllowWildcardDefault));
        }
        else if (cmp < 0)
        {
            targets.Add(first);
            targets.Add(second);
        }
        else
        {
            targets.Add(second);
            targets.Add(first);
        }
    }
}

/// <summary>
/// Authoritative quota grant acquisition request sent by a Worker to an <see cref="IQuotaGrantAuthority"/>
/// (Design 08 §4.1, TECHNICAL-SPEC.md §12.3.4).
/// </summary>
public sealed record QuotaGrantRequest
{
    /// <summary>Initializes a validated <see cref="QuotaGrantRequest"/>.</summary>
    public QuotaGrantRequest(
        WorkerId workerId,
        long workerIncarnation,
        ResourceKind resourceKind,
        ResourceScopeVector scopeVector,
        long requestedQuantity = 1,
        TimeSpan? leaseDuration = null,
        long requestedBytes = 0,
        string? idempotencyGrantId = null)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(workerIncarnation);
        ArgumentNullException.ThrowIfNull(scopeVector);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(requestedQuantity);
        ArgumentOutOfRangeException.ThrowIfNegative(requestedBytes);

        var effectiveLease = leaseDuration ?? TimeSpan.FromSeconds(30);
        if (effectiveLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), "LeaseDuration must be strictly positive.");
        }

        WorkerId = workerId;
        WorkerIncarnation = workerIncarnation;
        ResourceKind = resourceKind;
        ScopeVector = scopeVector;
        RequestedQuantity = requestedQuantity;
        LeaseDuration = effectiveLease;
        RequestedBytes = requestedBytes;
        IdempotencyGrantId = string.IsNullOrWhiteSpace(idempotencyGrantId) ? null : idempotencyGrantId.Trim();
    }

    /// <summary>Gets the requesting worker node identifier.</summary>
    public WorkerId WorkerId { get; }

    /// <summary>Gets the monotonic incarnation of the requesting worker.</summary>
    public long WorkerIncarnation { get; }

    /// <summary>Gets the governed resource class requested.</summary>
    public ResourceKind ResourceKind { get; }

    /// <summary>Gets the multi-dimensional scope vector evaluated atomically.</summary>
    public ResourceScopeVector ScopeVector { get; }

    /// <summary>Gets the strictly positive quantity requested.</summary>
    public long RequestedQuantity { get; }

    /// <summary>Gets the requested grant lease duration.</summary>
    public TimeSpan LeaseDuration { get; }

    /// <summary>Gets optional estimated bytes associated with this grant for telemetry and accounting.</summary>
    public long RequestedBytes { get; }

    /// <summary>Gets an optional caller-supplied idempotency grant identifier preventing double-deduction on RPC retries.</summary>
    public string? IdempotencyGrantId { get; }
}

/// <summary>
/// Authoritative grant record returned by <see cref="IQuotaGrantAuthority"/> capturing either an issued grant
/// or the exact blocking constraints when admission is denied (Design 08 §4.1, TECHNICAL-SPEC.md §12.3.4).
/// </summary>
public sealed record QuotaGrantRecord(
    string GrantId,
    ResourceKind ResourceKind,
    IReadOnlyList<ResourceScopeKey> ScopeKeys,
    WorkerId WorkerId,
    long WorkerIncarnation,
    PolicyRevision PolicyRevision,
    long GrantedQuantity,
    long ConsumedOrReturned,
    QuotaGrantState State,
    DateTimeOffset ExpiresAtUtc,
    WaitReason BlockingWaitReason = WaitReason.None,
    IReadOnlyList<WaitReason>? ActiveConstraints = null,
    TimeSpan? RetryAfterDelay = null,
    long PolicyCatalogVersion = 0)
{
    /// <summary>Gets a value indicating whether the authority granted the requested quantity.</summary>
    public bool IsGranted => GrantedQuantity > 0 && BlockingWaitReason == WaitReason.None;
}

/// <summary>
/// Point-in-time resource occupancy and enforcement snapshot for a single scope and resource class (Design 08 §2, §4.3).
/// </summary>
public sealed record ResourceSnapshot(
    ResourceScopeKind ScopeKind,
    string ScopeId,
    ResourceKind ResourceKind,
    long Limit,
    long InFlight,
    long Available,
    long Granted,
    long Pending,
    PolicyRevision Revision,
    PolicyEnforcementState EnforcementState,
    WaitReason PrimaryWaitReason,
    long FrozenInFlight = 0);

/// <summary>
/// Authoritative distributed quota grant store enforcing atomic multi-scope concurrency, rate-token,
/// dynamic policy revision, and fail-safe worker-freeze semantics (Design 08 §4.1, TECHNICAL-SPEC.md §12.3.4).
/// PostgreSQL is the default authority; SQLite serves single-node WAL deployments.
/// </summary>
public interface IQuotaGrantAuthority
{
    /// <summary>
    /// Atomically evaluates and acquires a single quota grant across all applicable scopes in <paramref name="request"/>.
    /// Returns a denied <see cref="QuotaGrantRecord"/> (<see cref="QuotaGrantRecord.IsGranted"/> == <see langword="false"/>)
    /// without mutating any scope when any constraint would be exceeded.
    /// </summary>
    ValueTask<QuotaGrantRecord> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default);

    /// <summary>
    /// Atomically evaluates and acquires all grants in <paramref name="requests"/> inside a single transaction
    /// with canonical deadlock-free scope locking. Either all requests succeed or none mutate state.
    /// </summary>
    ValueTask<IReadOnlyList<QuotaGrantRecord>> TryAcquireBatchGrantsAsync(
        IReadOnlyList<QuotaGrantRequest> requests,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently releases up to <paramref name="quantity"/> units of an <see cref="QuotaGrantState.Active"/>
    /// concurrency/stage grant and transitions draining scopes to <see cref="PolicyEnforcementState.Satisfied"/> once in-flight converges.
    /// Never underflows on duplicate release, never refunds rate tokens, and never releases <see cref="QuotaGrantState.Frozen"/> grants.
    /// </summary>
    /// <returns>The actual quantity released (0 when already released, unknown, frozen, or rate resource).</returns>
    ValueTask<long> ReleaseConcurrencyGrantAsync(string grantId, long quantity, CancellationToken ct = default);

    /// <summary>
    /// Marks all active concurrency/stage grants held by <paramref name="workerId"/> at <paramref name="workerIncarnation"/>
    /// as <see cref="QuotaGrantState.Frozen"/>, keeping their occupancy reserved until stop confirmation is proven (Design 08 §4.1).
    /// </summary>
    /// <returns>The number of grants transitioned to <see cref="QuotaGrantState.Frozen"/>.</returns>
    ValueTask<int> FreezeWorkerGrantsAsync(WorkerId workerId, long workerIncarnation, CancellationToken ct = default);

    /// <summary>
    /// Releases a previously <see cref="QuotaGrantState.Frozen"/> concurrency grant only after an explicit stop boundary
    /// has been proven or confirmed, transitioning it idempotently to <see cref="QuotaGrantState.ConfirmedStopped"/>.
    /// </summary>
    /// <returns><see langword="true"/> if a frozen grant was confirmed and reclaimed; <see langword="false"/> otherwise.</returns>
    ValueTask<bool> ConfirmGrantStoppedAsync(string grantId, CancellationToken ct = default);

    /// <summary>
    /// Lists grants held by <paramref name="workerId"/>, optionally filtered by incarnation and/or state.
    /// </summary>
    ValueTask<IReadOnlyList<QuotaGrantRecord>> ListWorkerGrantsAsync(
        WorkerId workerId,
        long? workerIncarnation = null,
        QuotaGrantState? state = null,
        CancellationToken ct = default);

    /// <summary>
    /// Upserts a versioned <see cref="ResourcePolicy"/>, rejecting stale revisions, applying drain semantics on reduction,
    /// and never injecting burst tokens on rate increases (Design 08 §4.3).
    /// </summary>
    ValueTask<ResourcePolicy> UpdatePolicyAsync(ResourcePolicy policy, CancellationToken ct = default);

    /// <summary>
    /// Retrieves the active <see cref="ResourcePolicy"/> for a scope, or <see langword="null"/> if unconfigured.
    /// </summary>
    ValueTask<ResourcePolicy?> GetPolicyAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default);

    /// <summary>
    /// Lists configured resource policies, optionally filtered by <paramref name="scopeKind"/>.
    /// </summary>
    ValueTask<IReadOnlyList<ResourcePolicy>> ListPoliciesAsync(
        ResourceScopeKind? scopeKind = null,
        CancellationToken ct = default);

    /// <summary>
    /// Returns a point-in-time occupancy, frozen-capacity, and convergence snapshot for a single scope.
    /// </summary>
    ValueTask<ResourceSnapshot> GetScopeSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default);

    /// <summary>
    /// Returns the strictly monotonic catalog version incremented on every authoritative policy update,
    /// allowing workers to immediately detect and revoke stale local bounded rate credits (Design 08 §4.3).
    /// </summary>
    ValueTask<long> GetPolicyCatalogVersionAsync(CancellationToken ct = default);
}

/// <summary>
/// Sole resource admission governor enforcing hierarchical and cross-cutting concurrency, rate, and stage budgets
/// independently of observability (TECHNICAL-SPEC.md §4.2, §8.2, Design 08 §4.1).
/// </summary>
public interface IResourceGovernor
{
    /// <summary>
    /// Acquires a permit satisfying all applicable scopes in <paramref name="request"/>.
    /// </summary>
    ValueTask<IResourcePermit> AcquireAsync(ResourceReservationRequest request, CancellationToken ct = default);

    /// <summary>
    /// Atomically reserves all requested resources or releases all partial grants on failure/cancellation (no partial-permit deadlocks).
    /// </summary>
    ValueTask<IReadOnlyList<IResourcePermit>> AcquireAllAsync(
        IReadOnlyList<ResourceReservationRequest> requests,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the current occupancy, enforcement state, and primary wait reason for a scope.
    /// </summary>
    ValueTask<ResourceSnapshot> GetSnapshotAsync(
        ResourceScopeKind scopeKind,
        string scopeId,
        ResourceKind resourceKind,
        CancellationToken ct = default);

    /// <summary>
    /// Applies a versioned dynamic policy update using drain semantics when reducing limits.
    /// </summary>
    ValueTask<ResourcePolicy> ApplyPolicyAsync(ResourcePolicy policy, CancellationToken ct = default);
}
