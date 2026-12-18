using Crawler.Abstractions.ControlPlane;
using Crawler.Transport.Http;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Configured API token credential binding an API secret to a tenant identity, scopes, and operator flag (§13.3).
/// </summary>
public sealed record ConfiguredTenantToken(
    string Token,
    string TenantId,
    string Subject,
    IReadOnlyCollection<string>? Scopes = null,
    bool IsOperator = false);

/// <summary>
/// Typed configuration options for Crawler V7's Open Control Plane Host (REST/SSE/gRPC, roles, auth, workers, and triggers).
/// </summary>
public sealed class ControlPlaneOptions
{
    /// <summary>Gets or sets the process execution role (<see cref="HostRole.All"/>, <c>Api</c>, <c>Coordinator</c>, or <c>Worker</c>).</summary>
    public HostRole Role { get; set; } = HostRole.All;

    /// <summary>Gets or sets the stable worker node identifier registered by this host instance.</summary>
    public string WorkerId { get; set; } = $"host-{Environment.MachineName.ToLowerInvariant()}-{Guid.NewGuid():N}"[..32];

    /// <summary>Gets or sets the monotonic incarnation number for this host process.</summary>
    public long WorkerIncarnation { get; set; } = 1;

    /// <summary>Gets or sets the failure-domain zone tag reported by this node.</summary>
    public string Zone { get; set; } = "local";

    /// <summary>Gets or sets the maximum permitted synchronous wait duration for <c>/invoke</c> (default 30s).</summary>
    public TimeSpan MaxSyncWaitTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the default synchronous wait duration when caller omits <c>waitTimeoutMs</c> (default 5s).</summary>
    public TimeSpan DefaultSyncWaitTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the maximum byte length returned inline in <c>/invoke</c> and <c>/invocations/{id}</c> responses (default 256 KiB).
    /// Larger results return an authorized result reference instead of buffering huge payloads inline (Design 09 §1).
    /// </summary>
    public int InlineResultMaxBytes { get; set; } = 256 * 1024;

    /// <summary>Gets or sets the task lease duration requested by <see cref="HostTaskWorkerService"/> (default 60s).</summary>
    public TimeSpan TaskLeaseDuration { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets or sets the worker polling interval when idle (default 40ms).</summary>
    public TimeSpan WorkerPollInterval { get; set; } = TimeSpan.FromMilliseconds(40);

    /// <summary>Gets or sets the bounded maximum concurrent tasks executed by this host worker (default 8).</summary>
    public int WorkerMaxConcurrentTasks { get; set; } = 8;

    /// <summary>Gets or sets the trigger engine evaluation poll interval in coordinator/all roles (default 250ms).</summary>
    public TimeSpan TriggerPollInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Gets or sets the SSE keep-alive heartbeat interval (default 15s).</summary>
    public TimeSpan SseHeartbeatInterval { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>Gets or sets the bounded wait time for in-progress duplicate idempotency requests (default 5s).</summary>
    public TimeSpan IdempotencyInProgressWaitTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the stale claim takeover TTL for incomplete <c>Idempotency-Key</c> entries abandoned by a crashed host (default 60s, WP09-06).
    /// </summary>
    public TimeSpan IdempotencyClaimTtl { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets or sets the strict allowlist of host filesystem roots permitted for server-side package path registration
    /// (<c>POST /v1/spiders</c> and operator local dev staging, WP09-03). Empty denies all arbitrary paths unless explicitly populated.
    /// </summary>
    public List<string> AllowedArtifactRoots { get; set; } = [];

    /// <summary>Gets or sets the maximum compressed upload size in bytes for <c>POST /v1/dev/sessions/{id}/packages</c> (default 64 MiB, WP09-03).</summary>
    public long MaxDevPackageUploadBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>Gets or sets webhook signing secrets keyed by <c>SecretRef</c> for <c>X-Crawler-Signature: sha256=...</c> (WP09-07).</summary>
    public Dictionary<string, string> WebhookSecrets { get; set; } = new(StringComparer.Ordinal);

    /// <summary>Gets or sets the maximum delivery attempts for a webhook event before marking <c>DeadLettered</c> (default 5, WP09-07).</summary>
    public int WebhookMaxAttempts { get; set; } = 5;

    /// <summary>Gets or sets the poll interval for the background async webhook delivery dispatcher (default 250ms, WP09-07).</summary>
    public TimeSpan WebhookPollInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Gets or sets the periodic cleanup interval for expiring stale development sessions (default 30s, WP09-14).</summary>
    public TimeSpan DevSessionCleanupInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets a value indicating whether tenant/operator authentication is enforced on <c>/v1/*</c> and <c>/metrics</c>.</summary>
    public bool EnableAuthentication { get; set; } = true;

    /// <summary>Gets or sets the configured tenant/operator API keys (never hardcoded production secrets).</summary>
    public List<ConfiguredTenantToken> AuthTokens { get; set; } = [];

    /// <summary>Gets or sets an optional HMAC-SHA256 signing key enabling stateless signed bearer tokens.</summary>
    public string? BearerHmacSigningKey { get; set; }

    /// <summary>
    /// Gets or sets the SSRF validation policy applied to Webhook subscription targets (blocks 169.254.169.254, RFC1918, metadata hosts by default).
    /// </summary>
    public SsrfPolicy WebhookSsrfPolicy { get; set; } = SsrfPolicy.Default;

    /// <summary>Gets or sets the persistence provider display name exposed by <c>GET /v1/capabilities</c>.</summary>
    public string StorageProviderName { get; set; } = "sqlite";

    /// <summary>Gets or sets the bounded execution timeout for isolated <c>/v1/dev/sessions/{id}/invoke</c> calls (default 30s).</summary>
    public TimeSpan DevInvokeTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Validates option invariants.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(WorkerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(WorkerIncarnation);
        if (MaxSyncWaitTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxSyncWaitTimeout), "MaxSyncWaitTimeout cannot be negative.");
        }

        if (DefaultSyncWaitTimeout < TimeSpan.Zero || DefaultSyncWaitTimeout > MaxSyncWaitTimeout)
        {
            throw new ArgumentOutOfRangeException(
                nameof(DefaultSyncWaitTimeout),
                "DefaultSyncWaitTimeout must be between 0 and MaxSyncWaitTimeout.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(InlineResultMaxBytes);
        if (TaskLeaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(TaskLeaseDuration), "TaskLeaseDuration must be positive.");
        }

        if (WorkerPollInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(WorkerPollInterval), "WorkerPollInterval must be positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(WorkerMaxConcurrentTasks);
        if (TriggerPollInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(TriggerPollInterval), "TriggerPollInterval must be positive.");
        }

        if (SseHeartbeatInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(SseHeartbeatInterval), "SseHeartbeatInterval must be positive.");
        }

        if (DevInvokeTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(DevInvokeTimeout), "DevInvokeTimeout must be positive.");
        }

        ArgumentNullException.ThrowIfNull(WebhookSsrfPolicy);
        WebhookSsrfPolicy.Validate();
    }
}
