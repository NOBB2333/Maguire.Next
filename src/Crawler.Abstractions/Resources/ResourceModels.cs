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
        ScopeId = IdentifierValidation.ValidateStringId(scopeId, nameof(scopeId));
        ArgumentOutOfRangeException.ThrowIfNegative(limit);
        ArgumentOutOfRangeException.ThrowIfNegative(burstCapacity);
        ArgumentOutOfRangeException.ThrowIfNegative(windowSeconds);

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
    WaitReason PrimaryWaitReason);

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
