using System.Globalization;
using System.Text.Json;
using Google.Protobuf;

namespace Crawler.Sdk.Client;

/// <summary>
/// Byte-exact proto3 binary wire codec matching <c>crawler.v1.CrawlerControlService</c>
/// (<c>src/Crawler.Hosting/Protos/crawler_control.proto</c>) using <see cref="Google.Protobuf"/> directly
/// so <c>Crawler.Sdk</c> requires zero extra build/codegen packages while speaking authentic HTTP/2 gRPC!
/// </summary>
public static class CrawlerGrpcWireCodec
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    /// <summary>Serializes an empty proto3 message.</summary>
    public static byte[] EncodeEmpty() => [];

    /// <summary>Decodes <c>GetCapabilitiesResponse</c>.</summary>
    public static RemoteCapabilities DecodeCapabilities(byte[] data)
    {
        string apiVersion = string.Empty, role = string.Empty, workerId = string.Empty, storage = string.Empty, sdk = string.Empty;
        int maxWait = 0, maxInline = 0;
        var features = new List<string>();

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: apiVersion = input.ReadString(); break;
                case 18: role = input.ReadString(); break;
                case 26: workerId = input.ReadString(); break;
                case 34: storage = input.ReadString(); break;
                case 42: sdk = input.ReadString(); break;
                case 48: maxWait = input.ReadInt32(); break;
                case 56: maxInline = input.ReadInt32(); break;
                case 66: features.Add(input.ReadString()); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteCapabilities(apiVersion, role, workerId, storage, sdk, maxWait, maxInline, features);
    }

    /// <summary>Decodes <c>ListSpidersResponse</c>.</summary>
    public static IReadOnlyList<RemoteSpiderSummary> DecodeListSpiders(byte[] data)
    {
        var items = new List<RemoteSpiderSummary>();
        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            if (tag == 10)
            {
                items.Add(DecodeSpiderSummary(input.ReadBytes().ToByteArray()));
            }
            else
            {
                input.SkipLastField();
            }
        }

        return items;
    }

    /// <summary>Encodes <c>InvokeOperationGrpcRequest</c>.</summary>
    public static byte[] EncodeInvokeRequest(string spiderId, string operationName, RemoteInvokeRequest req) =>
        EncodeWith(output =>
        {
            WriteString(output, 1, spiderId);
            WriteString(output, 2, operationName);
            if (req.Input is not null)
            {
                WriteString(output, 3, JsonSerializer.Serialize(req.Input, WebJson));
            }

            WriteString(output, 4, req.BusinessKey);
            WriteString(output, 5, req.SourceId);
            if (req.WaitTimeoutMs.HasValue)
            {
                // Proto3 optional int32: emit tag even when 0 so explicit WaitTimeoutMs=0 differs from unset null (WP09-12).
                WriteOptionalInt32(output, 6, req.WaitTimeoutMs.Value);
            }

            WriteInt32(output, 7, req.MaxAttempts ?? 0);
            WriteString(output, 8, req.Version);
            WriteString(output, 9, req.IdempotencyKey);
        });

    /// <summary>Encodes <c>GetInvocationGrpcRequest</c>.</summary>
    public static byte[] EncodeGetInvocationRequest(string invocationId) =>
        EncodeWith(output => WriteString(output, 1, invocationId));

    /// <summary>Decodes <c>InvokeOperationGrpcResponse</c>.</summary>
    public static RemoteInvocationResponse DecodeInvokeResponse(byte[] data)
    {
        string invId = string.Empty, runId = string.Empty, taskId = string.Empty, tenantId = string.Empty;
        string spiderId = string.Empty, spiderVer = string.Empty, opName = string.Empty, bkey = string.Empty;
        string runState = string.Empty, taskState = string.Empty, resultJson = string.Empty, refUrl = string.Empty;
        string errCat = string.Empty, errSum = string.Empty, createdStr = string.Empty, completedStr = string.Empty;
        string refId = string.Empty, refSchema = string.Empty, refSha256 = string.Empty;
        int refBytes = 0;
        bool completed = false, inlineTrunc = false;
        int httpStatus = 200, attempts = 0;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: invId = input.ReadString(); break;
                case 18: runId = input.ReadString(); break;
                case 26: taskId = input.ReadString(); break;
                case 34: tenantId = input.ReadString(); break;
                case 42: spiderId = input.ReadString(); break;
                case 50: spiderVer = input.ReadString(); break;
                case 58: opName = input.ReadString(); break;
                case 66: bkey = input.ReadString(); break;
                case 74: runState = input.ReadString(); break;
                case 82: taskState = input.ReadString(); break;
                case 88: completed = input.ReadBool(); break;
                case 96: httpStatus = input.ReadInt32(); break;
                case 106: resultJson = input.ReadString(); break;
                case 114: refUrl = input.ReadString(); break;
                case 120: inlineTrunc = input.ReadBool(); break;
                case 130: errCat = input.ReadString(); break;
                case 138: errSum = input.ReadString(); break;
                case 144: attempts = input.ReadInt32(); break;
                case 154: createdStr = input.ReadString(); break;
                case 162: completedStr = input.ReadString(); break;
                case 170: refId = input.ReadString(); break;
                case 178: refSchema = input.ReadString(); break;
                case 184: refBytes = input.ReadInt32(); break;
                case 194: refSha256 = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        JsonElement? parsedResult = null;
        if (!string.IsNullOrWhiteSpace(resultJson))
        {
            using var doc = JsonDocument.Parse(resultJson);
            parsedResult = doc.RootElement.Clone();
        }

        RemoteResultReference? resultRef = !string.IsNullOrWhiteSpace(refUrl) || !string.IsNullOrWhiteSpace(refId)
            ? new RemoteResultReference(refId, refUrl, refSchema, refBytes, EmptyToNull(refSha256))
            : null;

        return new RemoteInvocationResponse(
            InvocationId: invId,
            RunId: runId,
            TaskId: taskId,
            TenantId: tenantId,
            SpiderId: spiderId,
            SpiderVersion: spiderVer,
            OperationName: opName,
            BusinessKey: EmptyToNull(bkey),
            RunState: runState,
            TaskState: taskState,
            Completed: completed,
            StatusCode: httpStatus,
            PollUrl: string.IsNullOrEmpty(invId) ? null : $"/v1/invocations/{invId}",
            CreatedAtUtc: ParseIso(createdStr) ?? default,
            CompletedAtUtc: ParseIso(completedStr),
            Result: parsedResult,
            ResultRef: resultRef,
            InlineTruncated: inlineTrunc,
            ErrorCategory: EmptyToNull(errCat),
            ErrorSummary: EmptyToNull(errSum),
            AttemptCount: attempts);
    }

    /// <summary>Encodes <c>CreateRunGrpcRequest</c>.</summary>
    public static byte[] EncodeCreateRunRequest(RemoteCreateRunRequest req) =>
        EncodeWith(output =>
        {
            WriteString(output, 1, req.SpiderId);
            WriteString(output, 2, req.Version);
            WriteString(output, 3, req.SolutionId);
            WriteBool(output, 4, req.IsContinuous);
            WriteBool(output, 5, req.Seal);
            WriteString(output, 6, req.IdempotencyKey);
            if (req.InitialTasks is not null)
            {
                foreach (var t in req.InitialTasks)
                {
                    WriteEmbedded(output, 7, EncodeTaskInput(t));
                }
            }

            WriteString(output, 8, req.ProducerId);
        });

    /// <summary>Decodes <c>RunGrpcView</c>.</summary>
    public static RemoteRunView DecodeRunView(byte[] data)
    {
        string runId = string.Empty, tenantId = string.Empty, solId = string.Empty, spiderId = string.Empty;
        string spiderVer = string.Empty, hash = string.Empty, state = string.Empty, createdStr = string.Empty;
        long rev = 0;
        bool isCont = false;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: runId = input.ReadString(); break;
                case 18: tenantId = input.ReadString(); break;
                case 26: solId = input.ReadString(); break;
                case 34: spiderId = input.ReadString(); break;
                case 42: spiderVer = input.ReadString(); break;
                case 50: hash = input.ReadString(); break;
                case 58: state = input.ReadString(); break;
                case 64: rev = input.ReadInt64(); break;
                case 72: isCont = input.ReadBool(); break;
                case 82: createdStr = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteRunView(runId, tenantId, solId, spiderId, spiderVer, hash, state, rev, isCont, ParseIso(createdStr) ?? default);
    }

    /// <summary>Encodes <c>SubmitTasksGrpcRequest</c>.</summary>
    public static byte[] EncodeSubmitTasksRequest(
        string runId,
        IReadOnlyList<RemoteTaskInput>? tasks,
        bool seal,
        string? producerId,
        string? idempotencyKey) =>
        EncodeWith(output =>
        {
            WriteString(output, 1, runId);
            if (tasks is not null)
            {
                foreach (var t in tasks)
                {
                    WriteEmbedded(output, 2, EncodeTaskInput(t));
                }
            }

            WriteBool(output, 3, seal);
            WriteString(output, 4, producerId);
            WriteString(output, 5, idempotencyKey);
        });

    /// <summary>Decodes <c>SubmitTasksGrpcResponse</c>.</summary>
    public static RemoteSubmitTasksResponse DecodeSubmitTasksResponse(byte[] data)
    {
        var runId = string.Empty;
        int accepted = 0, dup = 0, rej = 0;
        var sealedProd = false;
        var acks = new List<RemoteTaskSubmissionAck>();

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: runId = input.ReadString(); break;
                case 16: accepted = input.ReadInt32(); break;
                case 24: dup = input.ReadInt32(); break;
                case 32: rej = input.ReadInt32(); break;
                case 40: sealedProd = input.ReadBool(); break;
                case 50: acks.Add(DecodeAck(input.ReadBytes().ToByteArray())); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteSubmitTasksResponse(runId, accepted, dup, rej, sealedProd, acks);
    }

    /// <summary>Encodes <c>RunIdGrpcRequest</c>.</summary>
    public static byte[] EncodeRunIdRequest(string runId) => EncodeWith(o => WriteString(o, 1, runId));

    /// <summary>Decodes <c>RunProgressGrpcResponse</c>.</summary>
    public static RemoteRunProgress DecodeRunProgress(byte[] data)
    {
        string runId = string.Empty, state = string.Empty;
        long rev = 0, disc = 0, adm = 0, dup = 0, ready = 0, leased = 0, active = 0, retry = 0, succ = 0, dead = 0, canc = 0;
        var allSealed = false;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: runId = input.ReadString(); break;
                case 18: state = input.ReadString(); break;
                case 24: rev = input.ReadInt64(); break;
                case 32: disc = input.ReadInt64(); break;
                case 40: adm = input.ReadInt64(); break;
                case 48: dup = input.ReadInt64(); break;
                case 56: ready = input.ReadInt64(); break;
                case 64: leased = input.ReadInt64(); break;
                case 72: active = input.ReadInt64(); break;
                case 80: retry = input.ReadInt64(); break;
                case 88: succ = input.ReadInt64(); break;
                case 96: dead = input.ReadInt64(); break;
                case 104: canc = input.ReadInt64(); break;
                case 112: allSealed = input.ReadBool(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteRunProgress(runId, state, rev, disc, adm, dup, ready, leased, active, retry, succ, dead, canc, allSealed);
    }

    /// <summary>Encodes <c>PauseRunGrpcRequest</c>.</summary>
    public static byte[] EncodePauseRunRequest(string runId, string mode, long? expectedRevision) =>
        EncodeWith(o =>
        {
            WriteString(o, 1, runId);
            WriteString(o, 2, mode);
            if (expectedRevision.HasValue)
            {
                WriteInt64(o, 3, expectedRevision.Value);
                WriteBool(o, 4, true);
            }
        });

    /// <summary>Encodes <c>RevisionRunGrpcRequest</c>.</summary>
    public static byte[] EncodeRevisionRunRequest(string runId, long? expectedRevision) =>
        EncodeWith(o =>
        {
            WriteString(o, 1, runId);
            if (expectedRevision.HasValue)
            {
                WriteInt64(o, 2, expectedRevision.Value);
                WriteBool(o, 3, true);
            }
        });

    /// <summary>Decodes <c>ControlOperationGrpcResponse</c>.</summary>
    public static RemoteControlOperation DecodeControlOperation(byte[] data)
    {
        string opId = string.Empty, tenantId = string.Empty, kind = string.Empty, targetId = string.Empty, state = string.Empty, summary = string.Empty;
        long appliedRev = 0;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: opId = input.ReadString(); break;
                case 18: tenantId = input.ReadString(); break;
                case 26: kind = input.ReadString(); break;
                case 34: targetId = input.ReadString(); break;
                case 42: state = input.ReadString(); break;
                case 48: appliedRev = input.ReadInt64(); break;
                case 58: summary = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteControlOperation(opId, tenantId, kind, targetId, state, appliedRev, EmptyToNull(summary));
    }

    /// <summary>Encodes <c>TaskIdGrpcRequest</c>.</summary>
    public static byte[] EncodeTaskIdRequest(string taskId) => EncodeWith(o => WriteString(o, 1, taskId));

    /// <summary>Decodes <c>TaskAttemptsGrpcResponse</c>.</summary>
    public static IReadOnlyList<RemoteTaskAttemptView> DecodeTaskAttempts(byte[] data)
    {
        var items = new List<RemoteTaskAttemptView>();
        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            if (tag == 18)
            {
                items.Add(DecodeAttempt(input.ReadBytes().ToByteArray()));
            }
            else
            {
                input.SkipLastField();
            }
        }

        return items;
    }

    /// <summary>Encodes <c>ReplayTaskGrpcRequest</c>.</summary>
    public static byte[] EncodeReplayTaskRequest(string taskId, int additionalAttempts, string? auditReason) =>
        EncodeWith(o =>
        {
            WriteString(o, 1, taskId);
            WriteInt32(o, 2, additionalAttempts);
            WriteString(o, 3, auditReason);
        });

    /// <summary>Decodes <c>ReplayTaskGrpcResponse</c>.</summary>
    public static RemoteReplayTaskResponse DecodeReplayTaskResponse(byte[] data)
    {
        string taskId = string.Empty, state = string.Empty, reason = string.Empty;
        var replayed = false;
        var newMax = 0;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: taskId = input.ReadString(); break;
                case 16: replayed = input.ReadBool(); break;
                case 26: state = input.ReadString(); break;
                case 32: newMax = input.ReadInt32(); break;
                case 42: reason = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteReplayTaskResponse(taskId, replayed, state, newMax, EmptyToNull(reason));
    }

    /// <summary>Encodes <c>WatchRunEventsGrpcRequest</c>.</summary>
    public static byte[] EncodeWatchRunEventsRequest(string runId, long afterEventSeq, bool stopWhenTerminal) =>
        EncodeWith(o =>
        {
            WriteString(o, 1, runId);
            WriteInt64(o, 2, afterEventSeq);
            WriteBool(o, 3, stopWhenTerminal);
        });

    /// <summary>Decodes <c>RunEventGrpcMessage</c>.</summary>
    public static RemoteRunEvent DecodeRunEvent(byte[] data)
    {
        long seq = 0;
        string runId = string.Empty, eventType = string.Empty, payload = string.Empty, occurredStr = string.Empty;
        bool isSnap = false, resync = false;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 8: seq = input.ReadInt64(); break;
                case 18: runId = input.ReadString(); break;
                case 26: eventType = input.ReadString(); break;
                case 34: payload = input.ReadString(); break;
                case 42: occurredStr = input.ReadString(); break;
                case 48: isSnap = input.ReadBool(); break;
                case 56: resync = input.ReadBool(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteRunEvent(seq, runId, eventType, payload, ParseIso(occurredStr) ?? default, isSnap, resync);
    }

    private static byte[] EncodeTaskInput(RemoteTaskInput t) =>
        EncodeWith(o =>
        {
            WriteString(o, 1, t.TaskKind);
            WriteString(o, 2, t.OperationName);
            WriteString(o, 3, t.HandlerName);
            if (t.Input is not null)
            {
                WriteString(o, 4, JsonSerializer.Serialize(t.Input, WebJson));
            }

            WriteString(o, 5, t.Url);
            WriteString(o, 6, t.Method);
            WriteString(o, 7, t.BusinessKey);
            WriteString(o, 8, t.SourceId);
            WriteInt32(o, 9, t.MaxAttempts ?? 0);
            WriteString(o, 10, t.Priority);
            WriteString(o, 11, t.DedupPolicy);
        });

    private static RemoteSpiderSummary DecodeSpiderSummary(byte[] data)
    {
        string spiderId = string.Empty, pkgId = string.Empty, ver = string.Empty, hash = string.Empty, state = string.Empty;
        var ops = new List<RemoteOperationInfo>();

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: spiderId = input.ReadString(); break;
                case 18: pkgId = input.ReadString(); break;
                case 26: ver = input.ReadString(); break;
                case 34: hash = input.ReadString(); break;
                case 42: state = input.ReadString(); break;
                case 50: ops.Add(DecodeOperationInfo(input.ReadBytes().ToByteArray())); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteSpiderSummary(spiderId, pkgId, EmptyToNull(ver), EmptyToNull(hash), state, ops);
    }

    private static RemoteOperationInfo DecodeOperationInfo(byte[] data)
    {
        string opId = string.Empty, inType = string.Empty, outType = string.Empty, idem = string.Empty;
        int schemaVer = 0;
        var isPub = false;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: opId = input.ReadString(); break;
                case 18: inType = input.ReadString(); break;
                case 26: outType = input.ReadString(); break;
                case 32: schemaVer = input.ReadInt32(); break;
                case 40: isPub = input.ReadBool(); break;
                case 50: idem = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteOperationInfo(opId, inType, outType, schemaVer, isPub, idem);
    }

    private static RemoteTaskSubmissionAck DecodeAck(byte[] data)
    {
        string taskId = string.Empty, status = string.Empty, reason = string.Empty;
        bool accepted = false, dup = false;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: taskId = input.ReadString(); break;
                case 18: status = input.ReadString(); break;
                case 24: accepted = input.ReadBool(); break;
                case 32: dup = input.ReadBool(); break;
                case 42: reason = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteTaskSubmissionAck(EmptyToNull(taskId), status, accepted, dup, EmptyToNull(reason));
    }

    private static RemoteTaskAttemptView DecodeAttempt(byte[] data)
    {
        string taskId = string.Empty, runId = string.Empty, workerId = string.Empty, state = string.Empty;
        string errCat = string.Empty, errSum = string.Empty, started = string.Empty, completed = string.Empty;
        long epoch = 0;

        var input = new CodedInputStream(data);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            switch (tag)
            {
                case 10: taskId = input.ReadString(); break;
                case 16: epoch = input.ReadInt64(); break;
                case 26: runId = input.ReadString(); break;
                case 34: workerId = input.ReadString(); break;
                case 42: state = input.ReadString(); break;
                case 50: errCat = input.ReadString(); break;
                case 58: errSum = input.ReadString(); break;
                case 66: started = input.ReadString(); break;
                case 74: completed = input.ReadString(); break;
                default: input.SkipLastField(); break;
            }
        }

        return new RemoteTaskAttemptView(
            taskId,
            epoch,
            runId,
            workerId,
            state,
            errCat,
            EmptyToNull(errSum),
            ParseIso(started) ?? default,
            ParseIso(completed));
    }

    private static byte[] EncodeWith(Action<CodedOutputStream> writer)
    {
        using var ms = new MemoryStream();
        using (var cos = new CodedOutputStream(ms, leaveOpen: true))
        {
            writer(cos);
            cos.Flush();
        }

        return ms.ToArray();
    }

    private static void WriteString(CodedOutputStream output, int fieldNumber, string? value)
    {
        if (!string.IsNullOrEmpty(value))
        {
            output.WriteTag(fieldNumber, WireFormat.WireType.LengthDelimited);
            output.WriteString(value);
        }
    }

    private static void WriteInt32(CodedOutputStream output, int fieldNumber, int value)
    {
        if (value != 0)
        {
            output.WriteTag(fieldNumber, WireFormat.WireType.Varint);
            output.WriteInt32(value);
        }
    }

    private static void WriteOptionalInt32(CodedOutputStream output, int fieldNumber, int value)
    {
        output.WriteTag(fieldNumber, WireFormat.WireType.Varint);
        output.WriteInt32(value);
    }

    private static void WriteInt64(CodedOutputStream output, int fieldNumber, long value)
    {
        if (value != 0)
        {
            output.WriteTag(fieldNumber, WireFormat.WireType.Varint);
            output.WriteInt64(value);
        }
    }

    private static void WriteBool(CodedOutputStream output, int fieldNumber, bool value)
    {
        if (value)
        {
            output.WriteTag(fieldNumber, WireFormat.WireType.Varint);
            output.WriteBool(true);
        }
    }

    private static void WriteEmbedded(CodedOutputStream output, int fieldNumber, byte[] payload)
    {
        output.WriteTag(fieldNumber, WireFormat.WireType.LengthDelimited);
        output.WriteBytes(ByteString.CopyFrom(payload));
    }

    private static string? EmptyToNull(string s) => string.IsNullOrEmpty(s) ? null : s;

    private static DateTimeOffset? ParseIso(string s) =>
        !string.IsNullOrWhiteSpace(s) &&
        DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dto)
            ? dto
            : null;
}
