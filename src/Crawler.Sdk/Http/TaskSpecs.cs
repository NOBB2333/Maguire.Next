using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Sdk.Serialization;

namespace Crawler.Sdk.Http;

/// <summary>
/// Ergonomic static factory helpers for constructing durable <see cref="TaskSpec"/> definitions without CLR closures or delegates.
/// </summary>
public static class TaskSpecs
{
    /// <summary>
    /// Creates a durable <see cref="TaskKind.Operation"/> task specification storing a stable Operation ID and serialized UTF-8 business input.
    /// </summary>
    public static TaskSpec Operation<TInput>(
        string operationId,
        TInput input,
        int inputSchemaVersion = 1,
        JsonTypeInfo<TInput>? typeInfo = null,
        string? businessKey = null,
        string? sourceId = null,
        SessionId? sessionId = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope,
        string? affinityKey = null)
    {
        var payload = SpiderJsonSerializer.SerializeToUtf8Bytes(input, typeInfo);
        return new TaskSpec(
            taskKind: TaskKind.Operation,
            operationId: operationId,
            inputSchemaVersion: inputSchemaVersion,
            inputPayloadUtf8: payload,
            businessKey: businessKey,
            sourceId: sourceId,
            sessionId: sessionId,
            priority: priority,
            dueAtUtc: dueAtUtc,
            deadlineUtc: deadlineUtc,
            dedupPolicy: dedupPolicy,
            affinityKey: affinityKey);
    }

    /// <summary>
    /// Creates a durable <see cref="TaskKind.Operation"/> task specification for an input-less operation.
    /// </summary>
    public static TaskSpec Operation(
        string operationId,
        string? businessKey = null,
        string? sourceId = null,
        SessionId? sessionId = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope,
        string? affinityKey = null) => new(
        taskKind: TaskKind.Operation,
        operationId: operationId,
        businessKey: businessKey,
        sourceId: sourceId,
        sessionId: sessionId,
        priority: priority,
        dueAtUtc: dueAtUtc,
        deadlineUtc: deadlineUtc,
        dedupPolicy: dedupPolicy,
        affinityKey: affinityKey);

    /// <summary>
    /// Creates a durable <see cref="TaskKind.HandlerRequest"/> task specification combining a declarative <see cref="RequestSpec"/> with a stable Handler ID.
    /// </summary>
    public static TaskSpec Handler(
        string handlerId,
        RequestSpec request,
        string? businessKey = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope,
        string? affinityKey = null) => new(
        taskKind: TaskKind.HandlerRequest,
        handlerId: handlerId,
        request: request,
        businessKey: businessKey,
        sourceId: request?.SourceId,
        sessionId: request?.SessionId,
        priority: priority,
        dueAtUtc: dueAtUtc,
        deadlineUtc: deadlineUtc,
        dedupPolicy: dedupPolicy,
        affinityKey: affinityKey);

    /// <summary>
    /// Creates a durable <see cref="TaskKind.AssetDownload"/> task specification routed to the Asset Engine.
    /// </summary>
    public static TaskSpec Asset(
        RequestSpec request,
        string? businessKey = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope,
        string? affinityKey = null) => new(
        taskKind: TaskKind.AssetDownload,
        request: request,
        businessKey: businessKey,
        sourceId: request?.SourceId,
        sessionId: request?.SessionId,
        priority: priority,
        dueAtUtc: dueAtUtc,
        deadlineUtc: deadlineUtc,
        dedupPolicy: dedupPolicy,
        affinityKey: affinityKey);

    /// <summary>
    /// Creates a durable <see cref="TaskKind.OfflineCompute"/> task specification requiring zero network transport (Design 03 §4).
    /// </summary>
    public static TaskSpec Offline<TInput>(
        string operationId,
        TInput input,
        int inputSchemaVersion = 1,
        JsonTypeInfo<TInput>? typeInfo = null,
        string? businessKey = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope)
    {
        var payload = SpiderJsonSerializer.SerializeToUtf8Bytes(input, typeInfo);
        return new TaskSpec(
            taskKind: TaskKind.OfflineCompute,
            operationId: operationId,
            inputSchemaVersion: inputSchemaVersion,
            inputPayloadUtf8: payload,
            businessKey: businessKey,
            priority: priority,
            dueAtUtc: dueAtUtc,
            deadlineUtc: deadlineUtc,
            dedupPolicy: dedupPolicy);
    }
}
