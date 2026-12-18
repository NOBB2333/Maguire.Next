using System.Text.Json.Serialization;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Immutable durable task specification persisted in the Frontier (TECHNICAL-SPEC.md §4.2, Design 01 §2).
/// Stores only stable Operation/Handler IDs, versioned UTF-8 business input, or serializable <see cref="RequestSpec"/>;
/// never stores CLR delegates, closures, streams, or live HTTP objects.
/// </summary>
public sealed class TaskSpec
{
    private readonly byte[] _inputPayloadUtf8;

    /// <summary>
    /// Initializes and validates an immutable <see cref="TaskSpec"/>.
    /// </summary>
    [JsonConstructor]
    public TaskSpec(
        TaskKind taskKind,
        SpiderId? spiderId = null,
        string? spiderVersionHash = null,
        string? operationId = null,
        string? handlerId = null,
        int inputSchemaVersion = 1,
        ReadOnlyMemory<byte> inputPayloadUtf8 = default,
        RequestSpec? request = null,
        string? businessKey = null,
        string? sourceId = null,
        SessionId? sessionId = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope,
        string? affinityKey = null,
        GlobalTaskId? parentTaskId = null,
        long? childOrdinal = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(inputSchemaVersion);

        var normalizedOp = string.IsNullOrWhiteSpace(operationId)
            ? null
            : IdentifierValidation.ValidateStringId(operationId, nameof(operationId), 128);
        var normalizedHandler = string.IsNullOrWhiteSpace(handlerId)
            ? null
            : IdentifierValidation.ValidateStringId(handlerId, nameof(handlerId), 128);

        switch (taskKind)
        {
            case TaskKind.Operation:
                if (normalizedOp is null)
                {
                    throw new ArgumentException("Operation tasks require a non-empty OperationId.", nameof(operationId));
                }

                if (normalizedHandler is not null)
                {
                    throw new ArgumentException("Operation tasks must not also specify a HandlerId.", nameof(handlerId));
                }

                break;

            case TaskKind.HandlerRequest:
                if (normalizedHandler is null)
                {
                    throw new ArgumentException("HandlerRequest tasks require a non-empty HandlerId.", nameof(handlerId));
                }

                if (normalizedOp is not null)
                {
                    throw new ArgumentException("HandlerRequest tasks must not also specify an OperationId.", nameof(operationId));
                }

                if (request is null)
                {
                    throw new ArgumentException("HandlerRequest tasks require a non-null RequestSpec.", nameof(request));
                }

                break;

            case TaskKind.AssetDownload:
                if (request is null)
                {
                    throw new ArgumentException("AssetDownload tasks require a non-null RequestSpec.", nameof(request));
                }

                break;

            case TaskKind.OfflineCompute:
                if (normalizedOp is null)
                {
                    throw new ArgumentException(
                        "OfflineCompute tasks require a non-empty OperationId.",
                        nameof(operationId));
                }

                if (normalizedHandler is not null)
                {
                    throw new ArgumentException(
                        "OfflineCompute tasks must not specify a HandlerId.",
                        nameof(handlerId));
                }

                if (request is not null)
                {
                    throw new ArgumentException(
                        "OfflineCompute tasks must not specify a network RequestSpec.",
                        nameof(request));
                }

                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(taskKind), taskKind, "Unknown TaskKind.");
        }

        if (dueAtUtc.HasValue && deadlineUtc.HasValue && deadlineUtc.Value < dueAtUtc.Value)
        {
            throw new ArgumentException("DeadlineUtc must be greater than or equal to DueAtUtc.", nameof(deadlineUtc));
        }

        if (childOrdinal.HasValue && childOrdinal.Value < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(childOrdinal), childOrdinal.Value, "ChildOrdinal must be non-negative.");
        }

        if (spiderId is { IsValid: false })
        {
            throw new ArgumentException("SpiderId, when specified, must be initialized.", nameof(spiderId));
        }

        if (sessionId is { IsValid: false })
        {
            throw new ArgumentException("SessionId, when specified, must be initialized.", nameof(sessionId));
        }

        if (parentTaskId is { IsValid: false })
        {
            throw new ArgumentException("ParentTaskId, when specified, must be valid (> 0).", nameof(parentTaskId));
        }

        TaskKind = taskKind;
        SpiderId = spiderId;
        SpiderVersionHash = string.IsNullOrWhiteSpace(spiderVersionHash)
            ? string.Empty
            : IdentifierValidation.ValidateStringId(spiderVersionHash, nameof(spiderVersionHash), 128);
        OperationId = normalizedOp;
        HandlerId = normalizedHandler;
        InputSchemaVersion = inputSchemaVersion;
        _inputPayloadUtf8 = inputPayloadUtf8.IsEmpty ? [] : inputPayloadUtf8.ToArray();
        Request = request;
        BusinessKey = string.IsNullOrWhiteSpace(businessKey)
            ? null
            : IdentifierValidation.ValidateStringId(businessKey, nameof(businessKey), 512);
        SourceId = string.IsNullOrWhiteSpace(sourceId)
            ? request?.SourceId
            : IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        SessionId = sessionId ?? request?.SessionId;
        Priority = priority;
        DueAtUtc = dueAtUtc?.ToUniversalTime();
        DeadlineUtc = deadlineUtc?.ToUniversalTime();
        DedupPolicy = dedupPolicy;
        AffinityKey = string.IsNullOrWhiteSpace(affinityKey)
            ? null
            : IdentifierValidation.ValidateStringId(affinityKey, nameof(affinityKey));
        ParentTaskId = parentTaskId;
        ChildOrdinal = childOrdinal;
    }

    /// <summary>Gets the logical task execution kind.</summary>
    public TaskKind TaskKind { get; }

    /// <summary>Gets the target Spider identifier (stamped when bound to a Run).</summary>
    public SpiderId? SpiderId { get; }

    /// <summary>Gets the pinned Spider package content hash (stamped when bound to a Run).</summary>
    public string SpiderVersionHash { get; }

    /// <summary>Gets the stable registered Operation ID (for Operation / OfflineCompute tasks).</summary>
    public string? OperationId { get; }

    /// <summary>Gets the stable registered Handler ID (for HandlerRequest / OfflineCompute tasks).</summary>
    public string? HandlerId { get; }

    /// <summary>Gets the version of the input schema (&gt;= 1).</summary>
    public int InputSchemaVersion { get; }

    /// <summary>Gets the immutable UTF-8 encoded business input payload.</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> InputPayloadUtf8 => _inputPayloadUtf8;

    /// <summary>Gets the optional declarative HTTP request snapshot.</summary>
    public RequestSpec? Request { get; }

    /// <summary>Gets the optional semantic business key separate from <see cref="GlobalTaskId"/>.</summary>
    public string? BusinessKey { get; }

    /// <summary>Gets the optional logical data source identifier.</summary>
    public string? SourceId { get; }

    /// <summary>Gets the optional authorization session affinity identifier.</summary>
    public SessionId? SessionId { get; }

    /// <summary>Gets the scheduling priority class.</summary>
    public PriorityClass Priority { get; }

    /// <summary>Gets the optional earliest UTC execution timestamp.</summary>
    public DateTimeOffset? DueAtUtc { get; }

    /// <summary>Gets the optional hard UTC deadline after which the task should expire.</summary>
    public DateTimeOffset? DeadlineUtc { get; }

    /// <summary>Gets the deduplication policy for this task.</summary>
    public DedupPolicy DedupPolicy { get; }

    /// <summary>Gets the optional routing/session affinity key.</summary>
    public string? AffinityKey { get; }

    /// <summary>Gets the optional parent task ID when dynamically spawned.</summary>
    public GlobalTaskId? ParentTaskId { get; }

    /// <summary>Gets the optional deterministic child ordinal under <see cref="ParentTaskId"/>.</summary>
    public long? ChildOrdinal { get; }

    /// <summary>
    /// Returns a copy of this <see cref="TaskSpec"/> pinned to a concrete Spider ID, version hash, and optional parent lineage.
    /// </summary>
    public TaskSpec WithBinding(
        SpiderId spiderId,
        string spiderVersionHash,
        GlobalTaskId? parentTaskId = null,
        long? childOrdinal = null)
    {
        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be initialized.", nameof(spiderId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(spiderVersionHash);

        return new TaskSpec(
            TaskKind,
            spiderId,
            spiderVersionHash,
            OperationId,
            HandlerId,
            InputSchemaVersion,
            _inputPayloadUtf8,
            Request,
            BusinessKey,
            SourceId,
            SessionId,
            Priority,
            DueAtUtc,
            DeadlineUtc,
            DedupPolicy,
            AffinityKey,
            parentTaskId ?? ParentTaskId,
            childOrdinal ?? ChildOrdinal);
    }

    /// <summary>
    /// Verifies that this task specification is bound to a concrete Spider ID and pinned package version hash prior to persistence.
    /// </summary>
    public void ValidateBoundForPersistence()
    {
        if (SpiderId is not { IsValid: true })
        {
            throw new InvalidOperationException("TaskSpec must be bound to a valid SpiderId before persistence.");
        }

        if (string.IsNullOrWhiteSpace(SpiderVersionHash))
        {
            throw new InvalidOperationException("TaskSpec must be pinned to a non-empty SpiderVersionHash before persistence.");
        }
    }
}
