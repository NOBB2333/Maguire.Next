using System.Globalization;
using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Sdk.Http;
using Crawler.Sdk.Serialization;

namespace Crawler.Sdk.Context;

/// <summary>
/// Attempt-scoped execution context passed to Spider Operations and Handlers (TECHNICAL-SPEC.md §4.2, Design 01 §2, Design 03 §2).
/// Collects composable typed effects without exposing underlying databases, Redis, MQ, or raw <c>HttpClient</c> instances.
/// </summary>
public sealed class CrawlContext
{
    private readonly Lock _effectsLock = new();
    private readonly List<ResultEmission> _results = [];
    private readonly List<TaskSpec> _childTasks = [];
    private readonly List<AssetRequest> _assetRequests = [];
    private readonly List<AssetContent> _assetContents = [];
    private readonly List<EventEmission> _events = [];
    private readonly List<CheckpointUpdate> _checkpoints = [];

    private long _nextChildOrdinal;
    private long _nextResultSequence;

    /// <summary>
    /// Initializes an attempt-scoped <see cref="CrawlContext"/>.
    /// </summary>
    public CrawlContext(
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch attempt,
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        string spiderVersionHash,
        ICrawlClient http,
        SessionContext session,
        string? businessKey = null,
        CancellationToken cancellationToken = default)
    {
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        if (!attempt.IsValid)
        {
            throw new ArgumentException("Attempt must be valid (> 0).", nameof(attempt));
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
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(session);

        RunId = runId;
        TaskId = taskId;
        Attempt = attempt;
        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersionHash = spiderVersionHash.Trim();
        BusinessKey = string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim();
        Http = http;
        Session = session;
        CancellationToken = cancellationToken;
    }

    /// <summary>Gets the active Run identifier.</summary>
    public RunId RunId { get; }

    /// <summary>Gets the current durable Task identifier.</summary>
    public GlobalTaskId TaskId { get; }

    /// <summary>Gets the current monotonic lease attempt epoch.</summary>
    public AttemptEpoch Attempt { get; }

    /// <summary>Gets the tenant scope identifier.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the business solution identifier.</summary>
    public SolutionId SolutionId { get; }

    /// <summary>Gets the executing Spider identifier.</summary>
    public SpiderId SpiderId { get; }

    /// <summary>Gets the pinned Spider package content hash.</summary>
    public string SpiderVersionHash { get; }

    /// <summary>Gets the optional business entity correlation key.</summary>
    public string? BusinessKey { get; }

    /// <summary>Gets the controlled HTTP client governed by RequestExecutor and ResourceGovernor.</summary>
    public ICrawlClient Http { get; }

    /// <summary>Gets the explicit attempt-scoped authorization session context.</summary>
    public SessionContext Session { get; }

    /// <summary>Gets the cooperative cancellation token bound to this task attempt.</summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>
    /// Emits a typed business result record into the Pipeline branch.
    /// </summary>
    public ValueTask EmitResultAsync<T>(
        T value,
        string? resultKey = null,
        int schemaVersion = 1,
        JsonTypeInfo<T>? typeInfo = null,
        string? businessKey = null,
        string? contentHash = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        CancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(value);

        var utf8 = SpiderJsonSerializer.SerializeToUtf8Bytes(value, typeInfo);
        var schemaName = typeof(T).FullName ?? typeof(T).Name;

        lock (_effectsLock)
        {
            var seq = _nextResultSequence++;
            var key = string.IsNullOrWhiteSpace(resultKey)
                ? $"{TaskId.Value.ToString(CultureInfo.InvariantCulture)}:{seq.ToString(CultureInfo.InvariantCulture)}"
                : resultKey.Trim();

            _results.Add(new ResultEmission(
                key,
                schemaName,
                schemaVersion,
                utf8,
                businessKey ?? BusinessKey,
                contentHash));
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a dynamically discovered durable child task, automatically pinning the active Spider version and deterministic lineage.
    /// </summary>
    public ValueTask EmitTaskAsync(TaskSpec taskSpec, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        CancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(taskSpec);

        lock (_effectsLock)
        {
            var ordinal = taskSpec.ChildOrdinal ?? _nextChildOrdinal++;
            if (ordinal >= _nextChildOrdinal)
            {
                _nextChildOrdinal = ordinal + 1;
            }

            var bound = taskSpec.WithBinding(
                taskSpec.SpiderId is { IsValid: true } explicitSpider ? explicitSpider : SpiderId,
                string.IsNullOrWhiteSpace(taskSpec.SpiderVersionHash) ? SpiderVersionHash : taskSpec.SpiderVersionHash,
                taskSpec.ParentTaskId ?? TaskId,
                ordinal);

            _childTasks.Add(bound);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits a remote binary/file download request for the Asset Engine.
    /// </summary>
    public ValueTask EmitAssetRequestAsync(AssetRequest request, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        CancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(request);

        lock (_effectsLock)
        {
            _assetRequests.Add(request);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits already-acquired binary content directly into asset storage without re-downloading.
    /// </summary>
    public ValueTask EmitAssetContentAsync(AssetContent content, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        CancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(content);

        lock (_effectsLock)
        {
            _assetContents.Add(content);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Emits an idempotent event into the transactional Outbox.
    /// </summary>
    public ValueTask EmitEventAsync(EventEmission emission, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        CancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(emission);

        lock (_effectsLock)
        {
            _events.Add(emission);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Records a durable checkpoint/cursor update to commit atomically with this task attempt.
    /// </summary>
    public ValueTask SaveCheckpointAsync(CheckpointUpdate checkpoint, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        CancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(checkpoint);

        lock (_effectsLock)
        {
            _checkpoints.Add(checkpoint);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Captures an immutable <see cref="CrawlEffects"/> snapshot of all effects emitted during this attempt.
    /// </summary>
    public CrawlEffects CollectEffects()
    {
        lock (_effectsLock)
        {
            if (_results.Count == 0 &&
                _childTasks.Count == 0 &&
                _assetRequests.Count == 0 &&
                _assetContents.Count == 0 &&
                _events.Count == 0 &&
                _checkpoints.Count == 0)
            {
                return CrawlEffects.Empty;
            }

            return new CrawlEffects(
                results: _results,
                childTasks: _childTasks,
                assetRequests: _assetRequests,
                assetContents: _assetContents,
                events: _events,
                checkpoints: _checkpoints);
        }
    }
}
