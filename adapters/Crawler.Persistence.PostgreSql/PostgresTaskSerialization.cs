using System.Globalization;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Persistence.PostgreSql;

internal static class PostgresTaskSerialization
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

    internal static string BuildDedupBucketLockKey(DedupKey key)
    {
        var (fpHi, fpLo) = SplitFingerprint(key.Fingerprint128);
        return BuildDedupBucketLockKey(
            key.TenantId.Value,
            key.Scope,
            key.SourceId,
            key.AuthorizationScope,
            (short)key.TaskKind,
            key.NormalizerVersion,
            fpHi,
            fpLo);
    }

    internal static string BuildDedupBucketLockKey(
        string tenantId,
        string scope,
        string sourceId,
        string authScope,
        short taskKind,
        int normalizerVersion,
        long fpHi,
        long fpLo) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{tenantId}\u001f{scope}\u001f{sourceId}\u001f{authScope}\u001f{taskKind}\u001f{normalizerVersion}\u001f{fpHi}\u001f{fpLo}");

    internal static DedupKey DeriveCanonicalDedupKey(TenantId tenantId, RunId runId, TaskSpec spec) =>
        CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, runId.Value, spec);

    private sealed record ReplayAuditEventPayload(
        string TaskId,
        string PreviousState,
        int NewMaxAttempts,
        string Reason);
}
