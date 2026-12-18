using System.Globalization;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Persistence.Sqlite;

internal static class SqliteTaskSerialization
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    internal static byte[] SerializeSpec(TaskSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);
        return JsonSerializer.SerializeToUtf8Bytes(spec, JsonOptions);
    }

    internal static TaskSpec DeserializeSpec(byte[] jsonUtf8)
    {
        var spec = JsonSerializer.Deserialize<TaskSpec>(jsonUtf8, JsonOptions);
        return spec ?? throw new JsonException("Deserialized TaskSpec was null.");
    }

    internal static byte[] SerializeReplayAuditPayload(
        GlobalTaskId taskId,
        TaskState previousState,
        int newMaxAttempts,
        string? auditReason)
    {
        var payload = new ReplayAuditEventPayload(
            taskId.Value.ToString(CultureInfo.InvariantCulture),
            previousState.ToString(),
            newMaxAttempts,
            auditReason ?? "manual_replay");
        return JsonSerializer.SerializeToUtf8Bytes(payload, JsonOptions);
    }

    internal static (long Hi, long Lo) SplitFingerprint(UInt128 fingerprint)
    {
        var hi = unchecked((long)(ulong)(fingerprint >> 64));
        var lo = unchecked((long)(ulong)fingerprint);
        return (hi, lo);
    }

    internal static DedupKey DeriveCanonicalDedupKey(TenantId tenantId, RunId runId, TaskSpec spec) =>
        CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, runId.Value, spec);

    private sealed record ReplayAuditEventPayload(
        string TaskId,
        string PreviousState,
        int NewMaxAttempts,
        string Reason);
}
