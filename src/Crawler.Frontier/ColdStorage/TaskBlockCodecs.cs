using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Honest physical write metrics reported after sealing a cold task block segment (W13, §7.4).
/// </summary>
public sealed record ColdSegmentWriteStats(
    long RecordCount,
    long PhysicalSegmentBytes,
    long UncompressedPageBytes,
    long CompressedPageBytes,
    int PagesCompressed,
    int PagesRawStored,
    int PagesRawFallback);

/// <summary>
/// Result of writing and sealing a cold task block segment.
/// </summary>
public sealed record SealedTaskBlockSegment(
    SegmentManifest Manifest,
    TaskStorageLayout Layout,
    string SchemaHash,
    ColdSegmentWriteStats Stats);

/// <summary>
/// Compact typed parameter value stored per column in a <see cref="TaskStorageLayout.TemplateBlock"/> row.
/// </summary>
public readonly struct TemplateParameterValue : IEquatable<TemplateParameterValue>
{
    private readonly byte _kind;
    private readonly long _int64Value;
    private readonly string? _stringValue;

    private TemplateParameterValue(long value)
    {
        _kind = 1;
        _int64Value = value;
        _stringValue = null;
    }

    private TemplateParameterValue(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        _kind = 2;
        _int64Value = 0;
        _stringValue = value;
    }

    /// <summary>Gets a value indicating whether this parameter stores a 64-bit integer.</summary>
    public bool IsInt64 => _kind == 1;

    /// <summary>Gets a value indicating whether this parameter stores a UTF-8 string.</summary>
    public bool IsString => _kind == 2;

    /// <summary>Gets the 64-bit integer value when <see cref="IsInt64"/> is <see langword="true"/>.</summary>
    public long Int64Value => _kind == 1
        ? _int64Value
        : throw new InvalidOperationException("TemplateParameterValue does not hold an Int64 value.");

    /// <summary>Gets the string value when <see cref="IsString"/> is <see langword="true"/>.</summary>
    public string StringValue => _kind == 2
        ? _stringValue!
        : throw new InvalidOperationException("TemplateParameterValue does not hold a string value.");

    /// <summary>Creates an Int64 parameter value (compact 9-byte on-disk representation).</summary>
    public static TemplateParameterValue FromInt64(long value) => new(value);

    /// <summary>Creates a UTF-8 string parameter value.</summary>
    public static TemplateParameterValue FromString(string value) => new(value);

    /// <summary>Formats this parameter deterministically for template substitution.</summary>
    public string FormatInvariant() => _kind switch
    {
        1 => _int64Value.ToString(CultureInfo.InvariantCulture),
        2 => _stringValue!,
        _ => throw new InvalidOperationException("TemplateParameterValue is uninitialized."),
    };

    /// <inheritdoc />
    public bool Equals(TemplateParameterValue other) =>
        _kind == other._kind &&
        _int64Value == other._int64Value &&
        string.Equals(_stringValue, other._stringValue, StringComparison.Ordinal);

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is TemplateParameterValue other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(_kind, _int64Value, _stringValue);

    /// <summary>Equality operator.</summary>
    public static bool operator ==(TemplateParameterValue left, TemplateParameterValue right) => left.Equals(right);

    /// <summary>Inequality operator.</summary>
    public static bool operator !=(TemplateParameterValue left, TemplateParameterValue right) => !left.Equals(right);
}

/// <summary>
/// Ordered per-ordinal parameter row matching <see cref="TemplateBlockDefinition.ParameterNames"/>.
/// </summary>
public sealed class TemplateParameterRow
{
    private readonly TemplateParameterValue[] _values;

    /// <summary>Initializes a parameter row with the given ordered values.</summary>
    public TemplateParameterRow(params TemplateParameterValue[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        _values = [.. values];
    }

    /// <summary>Gets the immutable ordered parameter values.</summary>
    public IReadOnlyList<TemplateParameterValue> Values => _values;
}

/// <summary>
/// Immutable shared template definition stored once per <see cref="TaskStorageLayout.TemplateBlock"/> or
/// <see cref="TaskStorageLayout.RangeBlock"/> segment (TECHNICAL-SPEC.md §7.4).
/// </summary>
public sealed record TemplateBlockDefinition
{
    /// <summary>Initializes a validated immutable <see cref="TemplateBlockDefinition"/>.</summary>
    public TemplateBlockDefinition(
        TenantId tenantId,
        string sourceId,
        string method,
        string uriTemplate,
        IReadOnlyList<string> parameterNames,
        string? handlerId = null,
        string? operationId = null,
        TaskKind taskKind = TaskKind.HandlerRequest,
        SpiderId? spiderId = null,
        string spiderVersionHash = "",
        string configVersion = "1",
        string authScope = "default",
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        PriorityClass priority = PriorityClass.Normal,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null,
        DedupPolicy dedupPolicy = DedupPolicy.StrictWithinScope,
        int inputSchemaVersion = 1,
        string? businessKeyTemplate = null,
        string? jsonBodyTemplate = null,
        string? inputPayloadTemplate = null,
        SessionId? sessionId = null,
        string? affinityKey = null,
        ResponseMode responseMode = ResponseMode.Auto,
        IdempotencyClass idempotency = IdempotencyClass.SafeIdempotent)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(uriTemplate);
        ArgumentNullException.ThrowIfNull(parameterNames);
        if (parameterNames.Count == 0 || parameterNames.Count > 255)
        {
            throw new ArgumentOutOfRangeException(nameof(parameterNames), "ParameterNames must contain between 1 and 255 names.");
        }

        var namesCopy = new string[parameterNames.Count];
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < parameterNames.Count; i++)
        {
            var name = parameterNames[i];
            ArgumentException.ThrowIfNullOrWhiteSpace(name, nameof(parameterNames));
            var trimmed = name.Trim();
            if (!seen.Add(trimmed))
            {
                throw new ArgumentException($"Duplicate template parameter name '{trimmed}'.", nameof(parameterNames));
            }

            namesCopy[i] = trimmed;
        }

        TenantId = tenantId;
        SourceId = sourceId.Trim();
        Method = ValidateHttpMethodToken(method);
        UriTemplate = uriTemplate;
        ParameterNames = Array.AsReadOnly(namesCopy);
        HandlerId = string.IsNullOrWhiteSpace(handlerId) ? null : handlerId.Trim();
        OperationId = string.IsNullOrWhiteSpace(operationId) ? null : operationId.Trim();
        TaskKind = taskKind;
        SpiderId = spiderId;
        SpiderVersionHash = spiderVersionHash ?? string.Empty;
        ConfigVersion = string.IsNullOrWhiteSpace(configVersion) ? "1" : configVersion.Trim();
        AuthScope = string.IsNullOrWhiteSpace(authScope) ? "default" : authScope.Trim();
        Headers = headers is null || headers.Count == 0
            ? Array.AsReadOnly(Array.Empty<KeyValuePair<string, string>>())
            : Array.AsReadOnly([.. headers]);
        Priority = priority;
        DueAtUtc = dueAtUtc?.ToUniversalTime();
        DeadlineUtc = deadlineUtc?.ToUniversalTime();
        DedupPolicy = dedupPolicy;
        InputSchemaVersion = inputSchemaVersion;
        BusinessKeyTemplate = businessKeyTemplate;
        JsonBodyTemplate = jsonBodyTemplate;
        InputPayloadTemplate = inputPayloadTemplate;
        SessionId = sessionId;
        AffinityKey = string.IsNullOrWhiteSpace(affinityKey) ? null : affinityKey.Trim();
        ResponseMode = responseMode;
        Idempotency = idempotency;
    }

    /// <summary>Gets the owning tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the authorized source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the uppercase HTTP method token.</summary>
    public string Method { get; }

    /// <summary>Gets the URI template containing <c>{param}</c> placeholders.</summary>
    public string UriTemplate { get; }

    /// <summary>Gets the ordered parameter names corresponding to each column of a <see cref="TemplateParameterRow"/>.</summary>
    public IReadOnlyList<string> ParameterNames { get; }

    /// <summary>Gets the optional stable Handler ID (required for <see cref="TaskKind.HandlerRequest"/>).</summary>
    public string? HandlerId { get; }

    /// <summary>Gets the optional stable Operation ID (required for <see cref="TaskKind.Operation"/>).</summary>
    public string? OperationId { get; }

    /// <summary>Gets the logical task kind produced by this template.</summary>
    public TaskKind TaskKind { get; }

    /// <summary>Gets the optional bound Spider ID.</summary>
    public SpiderId? SpiderId { get; }

    /// <summary>Gets the pinned Spider version hash.</summary>
    public string SpiderVersionHash { get; }

    /// <summary>Gets the immutable configuration version identifier.</summary>
    public string ConfigVersion { get; }

    /// <summary>Gets the authorization isolation scope used for canonical deduplication.</summary>
    public string AuthScope { get; }

    /// <summary>Gets the immutable shared HTTP headers.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers { get; }

    /// <summary>Gets the default scheduling priority class.</summary>
    public PriorityClass Priority { get; }

    /// <summary>Gets the optional default UTC due timestamp.</summary>
    public DateTimeOffset? DueAtUtc { get; }

    /// <summary>Gets the optional hard UTC deadline.</summary>
    public DateTimeOffset? DeadlineUtc { get; }

    /// <summary>Gets the task deduplication policy.</summary>
    public DedupPolicy DedupPolicy { get; }

    /// <summary>Gets the input payload schema version.</summary>
    public int InputSchemaVersion { get; }

    /// <summary>Gets the optional business key template (e.g., <c>"sku:{sku}"</c>).</summary>
    public string? BusinessKeyTemplate { get; }

    /// <summary>Gets the optional UTF-8 JSON body template (e.g., <c>"{\"sku\":{sku}}"</c>).</summary>
    public string? JsonBodyTemplate { get; }

    /// <summary>Gets the optional UTF-8 Operation input payload template.</summary>
    public string? InputPayloadTemplate { get; }

    /// <summary>Gets the optional session affinity identifier.</summary>
    public SessionId? SessionId { get; }

    /// <summary>Gets the optional routing affinity key.</summary>
    public string? AffinityKey { get; }

    /// <summary>Gets the requested HTTP response mode.</summary>
    public ResponseMode ResponseMode { get; }

    /// <summary>Gets the HTTP request idempotency class.</summary>
    public IdempotencyClass Idempotency { get; }

    private static string ValidateHttpMethodToken(string method)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        var trimmed = method.Trim().ToUpperInvariant();
        for (var i = 0; i < trimmed.Length; i++)
        {
            var c = trimmed[i];
            if (!(char.IsAsciiLetterUpper(c) || c == '-'))
            {
                throw new ArgumentException($"Invalid HTTP method token '{method}'.", nameof(method));
            }
        }

        return trimmed;
    }
}

/// <summary>
/// Explicit bounded integer range block specification (<c>[Start, EndInclusive]</c> with <c>Step &gt; 0</c>) plus
/// explicit immutable snapshot version (TECHNICAL-SPEC.md §7.4). Never guesses unknown cursors or unbounded ranges.
/// </summary>
public sealed record RangeBlockDefinition
{
    /// <summary>Initializes a validated bounded <see cref="RangeBlockDefinition"/>.</summary>
    public RangeBlockDefinition(
        long start,
        long endInclusive,
        long step,
        string snapshotVersion,
        TemplateBlockDefinition template)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(step);
        if (endInclusive < start)
        {
            throw new ArgumentOutOfRangeException(
                nameof(endInclusive),
                endInclusive,
                $"EndInclusive ({endInclusive}) must be >= Start ({start}).");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(snapshotVersion);
        ArgumentNullException.ThrowIfNull(template);
        if (template.ParameterNames.Count != 1)
        {
            throw new ArgumentException(
                $"RangeBlockDefinition template must declare exactly 1 parameter name (found {template.ParameterNames.Count}).",
                nameof(template));
        }

        // WP06-07: Compute span in unsigned 64-bit arithmetic so valid ranges spanning [long.MinValue, long.MaxValue] never overflow Int64!
        var span = unchecked((ulong)endInclusive - (ulong)start);
        var steps = span / (ulong)step;
        if (steps >= (ulong)long.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(endInclusive), "RangeBlock total ordinal count overflows Int64.");
        }

        Start = start;
        EndInclusive = endInclusive;
        Step = step;
        SnapshotVersion = snapshotVersion.Trim();
        Template = template;
        TotalOrdinals = (long)(steps + 1UL);
    }

    /// <summary>Gets the inclusive starting value.</summary>
    public long Start { get; }

    /// <summary>Gets the inclusive ending value.</summary>
    public long EndInclusive { get; }

    /// <summary>Gets the strictly positive deterministic step increment.</summary>
    public long Step { get; }

    /// <summary>Gets the explicit snapshot version pinning this bounded range.</summary>
    public string SnapshotVersion { get; }

    /// <summary>Gets the single-parameter template expanded deterministically for every ordinal.</summary>
    public TemplateBlockDefinition Template { get; }

    /// <summary>Gets the exact total number of deterministic ordinals in <c>[0, TotalOrdinals)</c>.</summary>
    public long TotalOrdinals { get; }

    /// <summary>Computes the exact deterministic range value for dense <paramref name="ordinal"/>.</summary>
    public long ValueAt(long ordinal)
    {
        if ((ulong)ordinal >= (ulong)TotalOrdinals)
        {
            throw new ArgumentOutOfRangeException(nameof(ordinal), ordinal, $"Ordinal must be in [0, {TotalOrdinals}).");
        }

        var delta = checked((ulong)ordinal * (ulong)Step);
        return unchecked((long)((ulong)Start + delta));
    }
}

/// <summary>
/// Portable binary encoder/decoder for <see cref="TaskStorageLayout.TemplateBlock"/> cold segments (TECHNICAL-SPEC.md §7.4).
/// </summary>
public static class TemplateBlockCodec
{
    private const int TemplateFormatVersion = 1;

    /// <summary>Serializes a <see cref="TemplateBlockDefinition"/> to portable little-endian bytes.</summary>
    public static byte[] SerializeTemplate(TemplateBlockDefinition def)
    {
        ArgumentNullException.ThrowIfNull(def);
        var buf = new ArrayBufferWriter<byte>(512);
        BinaryCodecPrimitives.WriteInt32(buf, TemplateFormatVersion);
        BinaryCodecPrimitives.WriteUtf8(buf, def.TenantId.Value);
        BinaryCodecPrimitives.WriteUtf8(buf, def.SourceId);
        BinaryCodecPrimitives.WriteUtf8(buf, def.Method);
        BinaryCodecPrimitives.WriteUtf8(buf, def.UriTemplate);
        BinaryCodecPrimitives.WriteInt32(buf, def.ParameterNames.Count);
        foreach (var p in def.ParameterNames)
        {
            BinaryCodecPrimitives.WriteUtf8(buf, p);
        }

        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.HandlerId);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.OperationId);
        BinaryCodecPrimitives.WriteInt32(buf, (int)def.TaskKind);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.SpiderId is { IsValid: true } sid ? sid.Value : null);
        BinaryCodecPrimitives.WriteUtf8(buf, def.SpiderVersionHash);
        BinaryCodecPrimitives.WriteUtf8(buf, def.ConfigVersion);
        BinaryCodecPrimitives.WriteUtf8(buf, def.AuthScope);

        BinaryCodecPrimitives.WriteInt32(buf, def.Headers.Count);
        foreach (var kvp in def.Headers)
        {
            BinaryCodecPrimitives.WriteUtf8(buf, kvp.Key);
            BinaryCodecPrimitives.WriteUtf8(buf, kvp.Value);
        }

        BinaryCodecPrimitives.WriteUInt16(buf, (ushort)def.Priority);
        BinaryCodecPrimitives.WriteNullableUtcTicks(buf, def.DueAtUtc);
        BinaryCodecPrimitives.WriteNullableUtcTicks(buf, def.DeadlineUtc);
        BinaryCodecPrimitives.WriteInt32(buf, (int)def.DedupPolicy);
        BinaryCodecPrimitives.WriteInt32(buf, def.InputSchemaVersion);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.BusinessKeyTemplate);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.JsonBodyTemplate);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.InputPayloadTemplate);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.SessionId is { IsValid: true } sess ? sess.Value : null);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, def.AffinityKey);
        BinaryCodecPrimitives.WriteInt32(buf, (int)def.ResponseMode);
        BinaryCodecPrimitives.WriteInt32(buf, (int)def.Idempotency);
        return buf.WrittenSpan.ToArray();
    }

    /// <summary>Deserializes a <see cref="TemplateBlockDefinition"/> from portable binary bytes.</summary>
    public static TemplateBlockDefinition DeserializeTemplate(ReadOnlySpan<byte> data)
    {
        try
        {
            var reader = new BinarySpanReader(data);
            var version = reader.ReadInt32();
            if (version != TemplateFormatVersion)
            {
                throw new InvalidDataException($"Unsupported TemplateBlockDefinition format version {version}.");
            }

            var tenantId = new TenantId(reader.ReadUtf8());
            var sourceId = reader.ReadUtf8();
            var method = reader.ReadUtf8();
            var uriTemplate = reader.ReadUtf8();
            var paramCount = reader.ReadInt32();
            if (paramCount is <= 0 or > 255)
            {
                throw new InvalidDataException($"Invalid TemplateBlockDefinition parameter count {paramCount}.");
            }

            var paramNames = new string[paramCount];
            for (var i = 0; i < paramCount; i++)
            {
                paramNames[i] = reader.ReadUtf8();
            }

            var handlerId = reader.ReadNullableUtf8();
            var operationId = reader.ReadNullableUtf8();
            var taskKind = (TaskKind)reader.ReadInt32();
            var spiderIdStr = reader.ReadNullableUtf8();
            SpiderId? spiderId = spiderIdStr is null ? null : new SpiderId(spiderIdStr);
            var spiderVersionHash = reader.ReadUtf8();
            var configVersion = reader.ReadUtf8();
            var authScope = reader.ReadUtf8();

            var headerCount = reader.ReadInt32();
            if (headerCount is < 0 or > 4096)
            {
                throw new InvalidDataException($"Invalid TemplateBlockDefinition header count {headerCount}.");
            }

            var headers = new KeyValuePair<string, string>[headerCount];
            for (var i = 0; i < headerCount; i++)
            {
                var k = reader.ReadUtf8();
                var v = reader.ReadUtf8();
                headers[i] = new KeyValuePair<string, string>(k, v);
            }

            var priority = (PriorityClass)reader.ReadUInt16();
            var dueAtUtc = reader.ReadNullableUtcTicks();
            var deadlineUtc = reader.ReadNullableUtcTicks();
            var dedupPolicy = (DedupPolicy)reader.ReadInt32();
            var inputSchemaVersion = reader.ReadInt32();
            var businessKeyTemplate = reader.ReadNullableUtf8();
            var jsonBodyTemplate = reader.ReadNullableUtf8();
            var inputPayloadTemplate = reader.ReadNullableUtf8();
            var sessionIdStr = reader.ReadNullableUtf8();
            SessionId? sessionId = sessionIdStr is null ? null : new SessionId(sessionIdStr);
            var affinityKey = reader.ReadNullableUtf8();
            var responseMode = (ResponseMode)reader.ReadInt32();
            var idempotency = (IdempotencyClass)reader.ReadInt32();
            reader.EnsureConsumed();

            return new TemplateBlockDefinition(
                tenantId,
                sourceId,
                method,
                uriTemplate,
                paramNames,
                handlerId,
                operationId,
                taskKind,
                spiderId,
                spiderVersionHash,
                configVersion,
                authScope,
                headers,
                priority,
                dueAtUtc,
                deadlineUtc,
                dedupPolicy,
                inputSchemaVersion,
                businessKeyTemplate,
                jsonBodyTemplate,
                inputPayloadTemplate,
                sessionId,
                affinityKey,
                responseMode,
                idempotency);
        }
        catch (Exception ex) when (ex is ArgumentException or OverflowException or DecoderFallbackException or UriFormatException)
        {
            throw new InvalidDataException($"Malformed TemplateBlockDefinition binary payload: {ex.Message}", ex);
        }
    }

    /// <summary>Computes the deterministic SHA-256 schema hash of <paramref name="def"/>.</summary>
    public static string ComputeSchemaHash(TemplateBlockDefinition def) =>
        Convert.ToHexStringLower(SHA256.HashData(SerializeTemplate(def)));

    /// <summary>Encodes a single parameter row into compact portable binary bytes.</summary>
    public static byte[] EncodeRow(TemplateParameterRow row, int expectedParamCount)
    {
        ArgumentNullException.ThrowIfNull(row);
        if (row.Values.Count != expectedParamCount)
        {
            throw new ArgumentException(
                $"TemplateParameterRow value count ({row.Values.Count}) does not match template ParameterNames count ({expectedParamCount}).",
                nameof(row));
        }

        var buf = new ArrayBufferWriter<byte>(expectedParamCount * 12);
        BinaryCodecPrimitives.WriteByte(buf, checked((byte)row.Values.Count));
        for (var i = 0; i < row.Values.Count; i++)
        {
            var val = row.Values[i];
            if (val.IsInt64)
            {
                BinaryCodecPrimitives.WriteByte(buf, 1);
                BinaryCodecPrimitives.WriteInt64(buf, val.Int64Value);
            }
            else if (val.IsString)
            {
                BinaryCodecPrimitives.WriteByte(buf, 2);
                BinaryCodecPrimitives.WriteUtf8(buf, val.StringValue);
            }
            else
            {
                throw new ArgumentException($"TemplateParameterRow value at index {i} is uninitialized.", nameof(row));
            }
        }

        return buf.WrittenSpan.ToArray();
    }

    /// <summary>Decodes a compact binary parameter row back into ordered <see cref="TemplateParameterValue"/>s.</summary>
    public static TemplateParameterValue[] DecodeRowValues(ReadOnlySpan<byte> rowBytes, int expectedParamCount)
    {
        var reader = new BinarySpanReader(rowBytes);
        var count = reader.ReadByte();
        if (count != expectedParamCount)
        {
            throw new InvalidDataException($"Encoded parameter row count ({count}) does not match template count ({expectedParamCount}).");
        }

        var values = new TemplateParameterValue[count];
        for (var i = 0; i < count; i++)
        {
            var tag = reader.ReadByte();
            values[i] = tag switch
            {
                1 => TemplateParameterValue.FromInt64(reader.ReadInt64()),
                2 => TemplateParameterValue.FromString(reader.ReadUtf8()),
                _ => throw new InvalidDataException($"Unknown TemplateParameterValue type tag {tag}."),
            };
        }

        reader.EnsureConsumed();
        return values;
    }

    /// <summary>
    /// Materializes an exact <see cref="DecodedBlockTask"/> from <paramref name="template"/> and decoded parameter values,
    /// using <see cref="CanonicalTaskKeyBuilder.Default"/> so deduplication is 100% identical to <see cref="TaskStorageLayout.ExplicitTask"/>.
    /// </summary>
    public static DecodedBlockTask MaterializeTask(
        TemplateBlockDefinition template,
        long ordinal,
        ReadOnlySpan<TemplateParameterValue> values,
        string dedupScope)
    {
        ArgumentNullException.ThrowIfNull(template);
        if (values.Length != template.ParameterNames.Count)
        {
            throw new ArgumentException("Parameter value count mismatch.", nameof(values));
        }

        var uriText = SubstituteSinglePass(template.UriTemplate, template.ParameterNames, values);
        var uri = new Uri(uriText, UriKind.RelativeOrAbsolute);

        BodySpec body = EmptyBodySpec.Instance;
        if (!string.IsNullOrEmpty(template.JsonBodyTemplate))
        {
            var renderedJson = SubstituteSinglePass(template.JsonBodyTemplate, template.ParameterNames, values);
            body = new JsonUtf8BodySpec(Encoding.UTF8.GetBytes(renderedJson));
        }

        var businessKey = string.IsNullOrEmpty(template.BusinessKeyTemplate)
            ? null
            : SubstituteSinglePass(template.BusinessKeyTemplate, template.ParameterNames, values);

        ReadOnlyMemory<byte> inputPayload = ReadOnlyMemory<byte>.Empty;
        if (!string.IsNullOrEmpty(template.InputPayloadTemplate))
        {
            var renderedInput = SubstituteSinglePass(template.InputPayloadTemplate, template.ParameterNames, values);
            inputPayload = Encoding.UTF8.GetBytes(renderedInput);
        }

        RequestSpec? request = template.TaskKind is TaskKind.HandlerRequest or TaskKind.AssetDownload
            ? new RequestSpec(
                template.Method,
                uri,
                template.SourceId,
                headers: template.Headers,
                body: body,
                responseMode: template.ResponseMode,
                sessionId: template.SessionId,
                idempotency: template.Idempotency)
            : null;

        var spec = new TaskSpec(
            taskKind: template.TaskKind,
            spiderId: template.SpiderId,
            spiderVersionHash: template.SpiderVersionHash,
            operationId: template.OperationId,
            handlerId: template.HandlerId,
            inputSchemaVersion: template.InputSchemaVersion,
            inputPayloadUtf8: inputPayload,
            request: request,
            businessKey: businessKey,
            sourceId: template.SourceId,
            sessionId: template.SessionId,
            priority: template.Priority,
            dueAtUtc: template.DueAtUtc,
            deadlineUtc: template.DeadlineUtc,
            dedupPolicy: template.DedupPolicy,
            affinityKey: template.AffinityKey);

        var dedupKey = CanonicalTaskKeyBuilder.Default.BuildKey(
            template.TenantId,
            dedupScope,
            spec,
            authorizationScope: template.AuthScope,
            sourceIdOverride: template.SourceId);

        return new DecodedBlockTask(ordinal, spec, dedupKey);
    }

    /// <summary>Decodes raw parameter row bytes from a segment page into an exact <see cref="DecodedBlockTask"/>.</summary>
    public static DecodedBlockTask DecodeRow(
        TemplateBlockDefinition template,
        long ordinal,
        ReadOnlySpan<byte> rowBytes,
        string dedupScope)
    {
        var values = DecodeRowValues(rowBytes, template.ParameterNames.Count);
        return MaterializeTask(template, ordinal, values, dedupScope);
    }

    /// <summary>Writes and seals a complete <see cref="TaskStorageLayout.TemplateBlock"/> cold segment.</summary>
    public static async ValueTask<SealedTaskBlockSegment> WriteSegmentAsync(
        ISegmentStore segmentStore,
        PartitionId partitionId,
        string segmentId,
        string dedupScope,
        TemplateBlockDefinition template,
        IReadOnlyList<TemplateParameterRow> rows,
        ColdSegmentWriterOptions? options = null,
        bool publishManifest = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(segmentStore);
        ArgumentNullException.ThrowIfNull(template);
        ArgumentNullException.ThrowIfNull(rows);

        var templateBytes = SerializeTemplate(template);
        var schemaHash = Convert.ToHexStringLower(SHA256.HashData(templateBytes));
        var effectiveOpts = options ?? new ColdSegmentWriterOptions();

        using var writer = new ColdSegmentWriter(
            segmentStore,
            partitionId,
            segmentId,
            TaskStorageLayout.TemplateBlock,
            schemaHash,
            templateBytes,
            effectiveOpts);

        for (var i = 0; i < rows.Count; i++)
        {
            var row = rows[i];
            var encoded = EncodeRow(row, template.ParameterNames.Count);
            ulong? filterKey = null;
            if (effectiveOpts.IncludeColdFilter)
            {
                var decoded = DecodeRow(template, i, encoded, dedupScope);
                filterKey = BinaryFuseFilter.HashKey(decoded.CanonicalKey.Fingerprint128);
            }

            await writer.AppendRecordAsync(encoded, filterKey, ct).ConfigureAwait(false);
        }

        var manifest = await writer.CompleteAndSealAsync(
            logicalRecordCountOverride: null,
            publishManifest: publishManifest,
            ct: ct).ConfigureAwait(false);

        return new SealedTaskBlockSegment(
            manifest,
            TaskStorageLayout.TemplateBlock,
            schemaHash,
            new ColdSegmentWriteStats(
                manifest.RecordCount,
                manifest.TotalBytes,
                writer.TotalUncompressedPageBytes,
                writer.TotalCompressedPageBytes,
                writer.PagesCompressedCount,
                writer.PagesRawStoredCount,
                writer.PagesRawFallbackCount));
    }

    internal static string SubstituteSinglePass(
        string template,
        IReadOnlyList<string> parameterNames,
        ReadOnlySpan<TemplateParameterValue> values)
    {
        var sb = new StringBuilder(template.Length + 32);
        var i = 0;
        while (i < template.Length)
        {
            var ch = template[i];
            if (ch == '{')
            {
                var close = template.IndexOf('}', i + 1);
                if (close > i + 1)
                {
                    var token = template.AsSpan(i + 1, close - i - 1);
                    var matchedIndex = -1;
                    for (var p = 0; p < parameterNames.Count; p++)
                    {
                        if (token.SequenceEqual(parameterNames[p].AsSpan()))
                        {
                            matchedIndex = p;
                            break;
                        }
                    }

                    if (matchedIndex >= 0)
                    {
                        sb.Append(values[matchedIndex].FormatInvariant());
                        i = close + 1;
                        continue;
                    }
                }
            }

            sb.Append(ch);
            i++;
        }

        return sb.ToString();
    }
}

/// <summary>
/// Portable binary encoder/decoder for bounded deterministic <see cref="TaskStorageLayout.RangeBlock"/> cold segments
/// (TECHNICAL-SPEC.md §7.4).
/// </summary>
public static class RangeBlockCodec
{
    private const int RangeFormatVersion = 1;

    /// <summary>Serializes a <see cref="RangeBlockDefinition"/> to portable little-endian bytes.</summary>
    public static byte[] SerializeDefinition(RangeBlockDefinition def)
    {
        ArgumentNullException.ThrowIfNull(def);
        var templateBytes = TemplateBlockCodec.SerializeTemplate(def.Template);
        var buf = new ArrayBufferWriter<byte>(templateBytes.Length + 64);
        BinaryCodecPrimitives.WriteInt32(buf, RangeFormatVersion);
        BinaryCodecPrimitives.WriteInt64(buf, def.Start);
        BinaryCodecPrimitives.WriteInt64(buf, def.EndInclusive);
        BinaryCodecPrimitives.WriteInt64(buf, def.Step);
        BinaryCodecPrimitives.WriteUtf8(buf, def.SnapshotVersion);
        BinaryCodecPrimitives.WriteBytes(buf, templateBytes);
        return buf.WrittenSpan.ToArray();
    }

    /// <summary>Deserializes a <see cref="RangeBlockDefinition"/> from portable binary bytes.</summary>
    public static RangeBlockDefinition DeserializeDefinition(ReadOnlySpan<byte> data)
    {
        try
        {
            var reader = new BinarySpanReader(data);
            var version = reader.ReadInt32();
            if (version != RangeFormatVersion)
            {
                throw new InvalidDataException($"Unsupported RangeBlockDefinition format version {version}.");
            }

            var start = reader.ReadInt64();
            var endInclusive = reader.ReadInt64();
            var step = reader.ReadInt64();
            var snapshotVersion = reader.ReadUtf8();
            var templateBytes = reader.ReadBytes();
            reader.EnsureConsumed();

            var template = TemplateBlockCodec.DeserializeTemplate(templateBytes);
            return new RangeBlockDefinition(start, endInclusive, step, snapshotVersion, template);
        }
        catch (Exception ex) when (ex is ArgumentException or OverflowException or DecoderFallbackException)
        {
            throw new InvalidDataException($"Malformed RangeBlockDefinition binary payload: {ex.Message}", ex);
        }
    }

    /// <summary>Computes the deterministic SHA-256 schema hash of <paramref name="def"/>.</summary>
    public static string ComputeSchemaHash(RangeBlockDefinition def) =>
        Convert.ToHexStringLower(SHA256.HashData(SerializeDefinition(def)));

    /// <summary>Decodes dense <paramref name="ordinal"/> into an exact <see cref="DecodedBlockTask"/> in O(1) CPU with zero page I/O.</summary>
    public static DecodedBlockTask DecodeOrdinal(RangeBlockDefinition def, long ordinal, string dedupScope)
    {
        ArgumentNullException.ThrowIfNull(def);
        var value = def.ValueAt(ordinal);
        ReadOnlySpan<TemplateParameterValue> single = [TemplateParameterValue.FromInt64(value)];
        return TemplateBlockCodec.MaterializeTask(def.Template, ordinal, single, dedupScope);
    }

    /// <summary>
    /// Writes and seals a compact metadata-only <see cref="TaskStorageLayout.RangeBlock"/> cold segment.
    /// Optionally embeds a <see cref="BinaryFuseFilter"/> when <see cref="ColdSegmentWriterOptions.IncludeColdFilter"/>
    /// is enabled and <see cref="RangeBlockDefinition.TotalOrdinals"/> does not exceed <paramref name="maxColdFilterOrdinals"/>.
    /// </summary>
    public static async ValueTask<SealedTaskBlockSegment> WriteSegmentAsync(
        ISegmentStore segmentStore,
        PartitionId partitionId,
        string segmentId,
        string dedupScope,
        RangeBlockDefinition rangeDef,
        ColdSegmentWriterOptions? options = null,
        long maxColdFilterOrdinals = 250_000,
        bool publishManifest = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(segmentStore);
        ArgumentNullException.ThrowIfNull(rangeDef);

        var defBytes = SerializeDefinition(rangeDef);
        var schemaHash = Convert.ToHexStringLower(SHA256.HashData(defBytes));
        var effectiveOpts = options ?? new ColdSegmentWriterOptions();

        using var writer = new ColdSegmentWriter(
            segmentStore,
            partitionId,
            segmentId,
            TaskStorageLayout.RangeBlock,
            schemaHash,
            defBytes,
            effectiveOpts);

        if (effectiveOpts.IncludeColdFilter && rangeDef.TotalOrdinals <= maxColdFilterOrdinals)
        {
            for (long ord = 0; ord < rangeDef.TotalOrdinals; ord++)
            {
                var decoded = DecodeOrdinal(rangeDef, ord, dedupScope);
                writer.AddColdFilterKey(BinaryFuseFilter.HashKey(decoded.CanonicalKey.Fingerprint128));
            }
        }

        var manifest = await writer.CompleteAndSealAsync(
            logicalRecordCountOverride: rangeDef.TotalOrdinals,
            publishManifest: publishManifest,
            ct: ct).ConfigureAwait(false);

        return new SealedTaskBlockSegment(
            manifest,
            TaskStorageLayout.RangeBlock,
            schemaHash,
            new ColdSegmentWriteStats(
                manifest.RecordCount,
                manifest.TotalBytes,
                writer.TotalUncompressedPageBytes,
                writer.TotalCompressedPageBytes,
                writer.PagesCompressedCount,
                writer.PagesRawStoredCount,
                writer.PagesRawFallbackCount));
    }
}

/// <summary>
/// Portable binary encoder/decoder for heterogeneous variable-length <see cref="TaskStorageLayout.PackedSpecBlock"/>
/// cold segments with 32-bit page-local offset tables and optional per-page Brotli compression (TECHNICAL-SPEC.md §7.4).
/// </summary>
public static class PackedSpecBlockCodec
{
    private const int PackedSpecFormatVersion = 1;

    /// <summary>Schema identifier hash for version 1 of the binary <see cref="TaskSpec"/> record encoding.</summary>
    public static string CurrentSchemaHash { get; } =
        Convert.ToHexStringLower(SHA256.HashData("crawler.v7.packed-spec.v1"u8));

    /// <summary>Serializes an immutable <see cref="TaskSpec"/> into compact portable little-endian binary bytes.</summary>
    public static byte[] EncodeSpec(TaskSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);
        var buf = new ArrayBufferWriter<byte>(256);
        BinaryCodecPrimitives.WriteByte(buf, PackedSpecFormatVersion);
        BinaryCodecPrimitives.WriteInt32(buf, (int)spec.TaskKind);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.SpiderId is { IsValid: true } sid ? sid.Value : null);
        BinaryCodecPrimitives.WriteUtf8(buf, spec.SpiderVersionHash);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.OperationId);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.HandlerId);
        BinaryCodecPrimitives.WriteInt32(buf, spec.InputSchemaVersion);
        BinaryCodecPrimitives.WriteBytes(buf, spec.InputPayloadUtf8.Span);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.BusinessKey);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.SourceId);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.SessionId is { IsValid: true } sess ? sess.Value : null);
        BinaryCodecPrimitives.WriteUInt16(buf, (ushort)spec.Priority);
        BinaryCodecPrimitives.WriteNullableUtcTicks(buf, spec.DueAtUtc);
        BinaryCodecPrimitives.WriteNullableUtcTicks(buf, spec.DeadlineUtc);
        BinaryCodecPrimitives.WriteInt32(buf, (int)spec.DedupPolicy);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, spec.AffinityKey);
        BinaryCodecPrimitives.WriteNullableInt64(buf, spec.ParentTaskId is { IsValid: true } pid ? pid.Value : null);
        BinaryCodecPrimitives.WriteNullableInt64(buf, spec.ChildOrdinal);

        if (spec.Request is null)
        {
            BinaryCodecPrimitives.WriteByte(buf, 0);
        }
        else
        {
            BinaryCodecPrimitives.WriteByte(buf, 1);
            WriteRequestSpec(buf, spec.Request);
        }

        return buf.WrittenSpan.ToArray();
    }

    /// <summary>Deserializes a compact portable binary record back into an exact immutable <see cref="TaskSpec"/>.</summary>
    public static TaskSpec DecodeSpec(ReadOnlySpan<byte> payload)
    {
        try
        {
            var reader = new BinarySpanReader(payload);
            var version = reader.ReadByte();
            if (version != PackedSpecFormatVersion)
            {
                throw new InvalidDataException($"Unsupported PackedSpecBlock record version {version}.");
            }

            var taskKind = (TaskKind)reader.ReadInt32();
            var spiderIdStr = reader.ReadNullableUtf8();
            SpiderId? spiderId = spiderIdStr is null ? null : new SpiderId(spiderIdStr);
            var spiderVersionHash = reader.ReadUtf8();
            var operationId = reader.ReadNullableUtf8();
            var handlerId = reader.ReadNullableUtf8();
            var inputSchemaVersion = reader.ReadInt32();
            var inputPayload = reader.ReadBytes();
            var businessKey = reader.ReadNullableUtf8();
            var sourceId = reader.ReadNullableUtf8();
            var sessionIdStr = reader.ReadNullableUtf8();
            SessionId? sessionId = sessionIdStr is null ? null : new SessionId(sessionIdStr);
            var priority = (PriorityClass)reader.ReadUInt16();
            var dueAtUtc = reader.ReadNullableUtcTicks();
            var deadlineUtc = reader.ReadNullableUtcTicks();
            var dedupPolicy = (DedupPolicy)reader.ReadInt32();
            var affinityKey = reader.ReadNullableUtf8();
            var parentIdVal = reader.ReadNullableInt64();
            GlobalTaskId? parentTaskId = parentIdVal.HasValue ? new GlobalTaskId(parentIdVal.Value) : null;
            var childOrdinal = reader.ReadNullableInt64();

            var hasRequest = reader.ReadByte();
            RequestSpec? request = hasRequest switch
            {
                0 => null,
                1 => ReadRequestSpec(ref reader),
                _ => throw new InvalidDataException($"Invalid RequestSpec presence marker {hasRequest}."),
            };

            reader.EnsureConsumed();

            return new TaskSpec(
                taskKind,
                spiderId,
                spiderVersionHash,
                operationId,
                handlerId,
                inputSchemaVersion,
                inputPayload,
                request,
                businessKey,
                sourceId,
                sessionId,
                priority,
                dueAtUtc,
                deadlineUtc,
                dedupPolicy,
                affinityKey,
                parentTaskId,
                childOrdinal);
        }
        catch (Exception ex) when (ex is ArgumentException or OverflowException or DecoderFallbackException or UriFormatException)
        {
            throw new InvalidDataException($"Malformed PackedSpecBlock binary payload: {ex.Message}", ex);
        }
    }

    /// <summary>Serializes versioned tenant &amp; authorization scope metadata stored in <see cref="TaskStorageLayout.PackedSpecBlock"/> headers (WP06-13).</summary>
    public static byte[] SerializeHeaderMetadata(TenantId tenantId, string? authorizationScope)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        var buf = new ArrayBufferWriter<byte>(64);
        BinaryCodecPrimitives.WriteInt32(buf, PackedSpecFormatVersion);
        BinaryCodecPrimitives.WriteUtf8(buf, tenantId.Value);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, string.IsNullOrWhiteSpace(authorizationScope) ? null : authorizationScope.Trim());
        return buf.WrittenSpan.ToArray();
    }

    /// <summary>Deserializes versioned tenant &amp; authorization scope metadata from a <see cref="TaskStorageLayout.PackedSpecBlock"/> header.</summary>
    public static (TenantId TenantId, string? AuthorizationScope) DeserializeHeaderMetadata(ReadOnlySpan<byte> data)
    {
        try
        {
            var reader = new BinarySpanReader(data);
            var version = reader.ReadInt32();
            if (version != PackedSpecFormatVersion)
            {
                throw new InvalidDataException($"Unsupported PackedSpecBlock metadata version {version}.");
            }

            var tenantId = new TenantId(reader.ReadUtf8());
            var authScope = reader.ReadNullableUtf8();
            reader.EnsureConsumed();
            return (tenantId, authScope);
        }
        catch (Exception ex) when (ex is ArgumentException or OverflowException or DecoderFallbackException)
        {
            throw new InvalidDataException($"Malformed PackedSpecBlock header metadata: {ex.Message}", ex);
        }
    }

    /// <summary>Decodes a single packed record into an exact <see cref="DecodedBlockTask"/>.</summary>
    public static DecodedBlockTask DecodeRecord(
        TenantId tenantId,
        string dedupScope,
        long ordinal,
        ReadOnlySpan<byte> payload,
        string? authorizationScope = null)
    {
        var spec = DecodeSpec(payload);
        var key = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, dedupScope, spec, authorizationScope);
        return new DecodedBlockTask(ordinal, spec, key);
    }

    /// <summary>Writes and seals a <see cref="TaskStorageLayout.PackedSpecBlock"/> cold segment.</summary>
    public static async ValueTask<SealedTaskBlockSegment> WriteSegmentAsync(
        ISegmentStore segmentStore,
        PartitionId partitionId,
        string segmentId,
        TenantId tenantId,
        string dedupScope,
        IReadOnlyList<TaskSpec> specs,
        string? authorizationScope = null,
        ColdSegmentWriterOptions? options = null,
        bool publishManifest = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(segmentStore);
        ArgumentNullException.ThrowIfNull(specs);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        var effectiveOpts = options ?? new ColdSegmentWriterOptions();
        var headerMetadata = SerializeHeaderMetadata(tenantId, authorizationScope);
        using var writer = new ColdSegmentWriter(
            segmentStore,
            partitionId,
            segmentId,
            TaskStorageLayout.PackedSpecBlock,
            CurrentSchemaHash,
            headerMetadata,
            effectiveOpts);

        for (var i = 0; i < specs.Count; i++)
        {
            var spec = specs[i] ?? throw new ArgumentException($"TaskSpec at index {i} is null.", nameof(specs));
            var encoded = EncodeSpec(spec);
            ulong? filterKey = null;
            if (effectiveOpts.IncludeColdFilter)
            {
                var dedupKey = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, dedupScope, spec, authorizationScope);
                filterKey = BinaryFuseFilter.HashKey(dedupKey.Fingerprint128);
            }

            await writer.AppendRecordAsync(encoded, filterKey, ct).ConfigureAwait(false);
        }

        var manifest = await writer.CompleteAndSealAsync(
            logicalRecordCountOverride: null,
            publishManifest: publishManifest,
            ct: ct).ConfigureAwait(false);

        return new SealedTaskBlockSegment(
            manifest,
            TaskStorageLayout.PackedSpecBlock,
            CurrentSchemaHash,
            new ColdSegmentWriteStats(
                manifest.RecordCount,
                manifest.TotalBytes,
                writer.TotalUncompressedPageBytes,
                writer.TotalCompressedPageBytes,
                writer.PagesCompressedCount,
                writer.PagesRawStoredCount,
                writer.PagesRawFallbackCount));
    }

    private static void WriteRequestSpec(ArrayBufferWriter<byte> buf, RequestSpec req)
    {
        BinaryCodecPrimitives.WriteUtf8(buf, req.Method);
        BinaryCodecPrimitives.WriteUtf8(buf, req.Uri.OriginalString);
        BinaryCodecPrimitives.WriteUtf8(buf, req.SourceId);

        BinaryCodecPrimitives.WriteInt32(buf, req.Headers.Count);
        foreach (var h in req.Headers)
        {
            BinaryCodecPrimitives.WriteUtf8(buf, h.Key);
            BinaryCodecPrimitives.WriteUtf8(buf, h.Value);
        }

        switch (req.Body)
        {
            case EmptyBodySpec:
                BinaryCodecPrimitives.WriteByte(buf, 0);
                break;

            case BytesBodySpec bytesBody:
                BinaryCodecPrimitives.WriteByte(buf, 1);
                BinaryCodecPrimitives.WriteUtf8(buf, bytesBody.ContentType);
                BinaryCodecPrimitives.WriteBytes(buf, bytesBody.Content.Span);
                break;

            case JsonUtf8BodySpec jsonBody:
                BinaryCodecPrimitives.WriteByte(buf, 2);
                BinaryCodecPrimitives.WriteUtf8(buf, jsonBody.ContentType);
                BinaryCodecPrimitives.WriteBytes(buf, jsonBody.Utf8Json.Span);
                break;

            case FormBodySpec formBody:
                BinaryCodecPrimitives.WriteByte(buf, 3);
                BinaryCodecPrimitives.WriteInt32(buf, formBody.Fields.Count);
                foreach (var f in formBody.Fields)
                {
                    BinaryCodecPrimitives.WriteUtf8(buf, f.Key);
                    BinaryCodecPrimitives.WriteUtf8(buf, f.Value);
                }

                break;

            case StoredAssetBodySpec assetBody:
                BinaryCodecPrimitives.WriteByte(buf, 4);
                BinaryCodecPrimitives.WriteUtf8(buf, assetBody.AssetId.Value);
                BinaryCodecPrimitives.WriteUtf8(buf, assetBody.ContentType);
                BinaryCodecPrimitives.WriteInt64(buf, assetBody.ContentLength);
                break;

            default:
                throw new InvalidOperationException($"Unsupported BodySpec runtime type '{req.Body.GetType().Name}'.");
        }

        BinaryCodecPrimitives.WriteInt32(buf, (int)req.ResponseMode);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, req.SessionId is { IsValid: true } sid ? sid.Value : null);
        BinaryCodecPrimitives.WriteNullableUtf8(buf, req.TransportId);
        BinaryCodecPrimitives.WriteInt64(buf, req.HeadersTimeout.Ticks);
        BinaryCodecPrimitives.WriteInt64(buf, req.ReadIdleTimeout.Ticks);
        BinaryCodecPrimitives.WriteInt64(buf, req.OverallDeadline.Ticks);

        BinaryCodecPrimitives.WriteInt32(buf, req.RetryPolicy.MaxAttempts);
        BinaryCodecPrimitives.WriteInt64(buf, req.RetryPolicy.BaseDelay.Ticks);
        BinaryCodecPrimitives.WriteInt64(buf, req.RetryPolicy.MaxDelay.Ticks);
        BinaryCodecPrimitives.WriteByte(buf, req.RetryPolicy.UseJitter ? (byte)1 : (byte)0);
        BinaryCodecPrimitives.WriteByte(buf, req.RetryPolicy.RespectRetryAfter ? (byte)1 : (byte)0);
        BinaryCodecPrimitives.WriteByte(buf, req.RetryPolicy.RetryNonIdempotent ? (byte)1 : (byte)0);

        BinaryCodecPrimitives.WriteInt32(buf, (int)req.Idempotency);
        BinaryCodecPrimitives.WriteByte(buf, req.IsSigned ? (byte)1 : (byte)0);
        BinaryCodecPrimitives.WriteInt32(buf, req.SignedHeaderNames.Count);
        foreach (var signedHeader in req.SignedHeaderNames)
        {
            BinaryCodecPrimitives.WriteUtf8(buf, signedHeader);
        }
    }

    private static RequestSpec ReadRequestSpec(ref BinarySpanReader reader)
    {
        var method = reader.ReadUtf8();
        var uriStr = reader.ReadUtf8();
        var sourceId = reader.ReadUtf8();

        var headerCount = reader.ReadInt32();
        if (headerCount is < 0 or > 4096)
        {
            throw new InvalidDataException($"Invalid packed RequestSpec header count {headerCount}.");
        }

        var headers = new KeyValuePair<string, string>[headerCount];
        for (var i = 0; i < headerCount; i++)
        {
            headers[i] = new KeyValuePair<string, string>(reader.ReadUtf8(), reader.ReadUtf8());
        }

        var bodyKind = reader.ReadByte();
        BodySpec body = bodyKind switch
        {
            0 => EmptyBodySpec.Instance,
            1 => new BytesBodySpec(reader.ReadBytesAfterString(out var ct1), ct1),
            2 => new JsonUtf8BodySpec(reader.ReadBytesAfterString(out var ct2), ct2),
            3 => ReadFormBody(ref reader),
            4 => new StoredAssetBodySpec(new AssetId(reader.ReadUtf8()), reader.ReadUtf8(), reader.ReadInt64()),
            _ => throw new InvalidDataException($"Unknown packed BodySpec discriminator {bodyKind}."),
        };

        var responseMode = (ResponseMode)reader.ReadInt32();
        var sessionIdStr = reader.ReadNullableUtf8();
        SessionId? sessionId = sessionIdStr is null ? null : new SessionId(sessionIdStr);
        var transportId = reader.ReadNullableUtf8();
        var headersTimeout = TimeSpan.FromTicks(reader.ReadInt64());
        var readIdleTimeout = TimeSpan.FromTicks(reader.ReadInt64());
        var overallDeadline = TimeSpan.FromTicks(reader.ReadInt64());

        var retryPolicy = new RetryPolicy(
            maxAttempts: reader.ReadInt32(),
            baseDelay: TimeSpan.FromTicks(reader.ReadInt64()),
            maxDelay: TimeSpan.FromTicks(reader.ReadInt64()),
            useJitter: reader.ReadByte() != 0,
            respectRetryAfter: reader.ReadByte() != 0,
            retryNonIdempotent: reader.ReadByte() != 0);

        var idempotency = (IdempotencyClass)reader.ReadInt32();
        var isSigned = reader.ReadByte() != 0;
        var signedCount = reader.ReadInt32();
        if (signedCount is < 0 or > 4096)
        {
            throw new InvalidDataException($"Invalid packed SignedHeaderNames count {signedCount}.");
        }

        var signedNames = new string[signedCount];
        for (var i = 0; i < signedCount; i++)
        {
            signedNames[i] = reader.ReadUtf8();
        }

        return new RequestSpec(
            method,
            new Uri(uriStr, UriKind.RelativeOrAbsolute),
            sourceId,
            headers,
            body,
            responseMode,
            sessionId,
            transportId,
            headersTimeout,
            readIdleTimeout,
            overallDeadline,
            retryPolicy,
            idempotency,
            isSigned,
            signedNames);
    }

    private static FormBodySpec ReadFormBody(ref BinarySpanReader reader)
    {
        var count = reader.ReadInt32();
        if (count is < 0 or > 16_384)
        {
            throw new InvalidDataException($"Invalid packed FormBodySpec field count {count}.");
        }

        var fields = new KeyValuePair<string, string>[count];
        for (var i = 0; i < count; i++)
        {
            fields[i] = new KeyValuePair<string, string>(reader.ReadUtf8(), reader.ReadUtf8());
        }

        return new FormBodySpec(fields);
    }
}

/// <summary>
/// Unified transparent task decoder dispatching across <see cref="TaskStorageLayout.TemplateBlock"/>,
/// <see cref="TaskStorageLayout.RangeBlock"/>, and <see cref="TaskStorageLayout.PackedSpecBlock"/> cold segments
/// and producing <see cref="DecodedBlockTask"/> outputs 100% identical to <see cref="TaskStorageLayout.ExplicitTask"/> (W14).
/// </summary>
public sealed class BlockTaskDecoder
{
    private readonly ColdSegmentReader _reader;
    private readonly TenantId _tenantId;
    private readonly string _dedupScope;
    private readonly string? _authorizationScope;
    private readonly TemplateBlockDefinition? _templateDef;
    private readonly RangeBlockDefinition? _rangeDef;

    /// <summary>
    /// Initializes a <see cref="BlockTaskDecoder"/> over an already-opened <see cref="ColdSegmentReader"/>.
    /// </summary>
    public BlockTaskDecoder(
        ColdSegmentReader reader,
        TenantId tenantId,
        string dedupScope,
        string? authorizationScope = null)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(dedupScope);

        _reader = reader;
        _tenantId = tenantId;
        _dedupScope = dedupScope;
        _authorizationScope = authorizationScope;

        switch (reader.Header.Layout)
        {
            case TaskStorageLayout.TemplateBlock:
                _templateDef = TemplateBlockCodec.DeserializeTemplate(reader.Header.MetadataBytes.Span);
                if (_templateDef.TenantId != tenantId)
                {
                    throw new InvalidOperationException(
                        $"TemplateBlock tenant '{_templateDef.TenantId}' does not match decoder tenant '{tenantId}'.");
                }

                break;

            case TaskStorageLayout.RangeBlock:
                _rangeDef = RangeBlockCodec.DeserializeDefinition(reader.Header.MetadataBytes.Span);
                if (_rangeDef.Template.TenantId != tenantId)
                {
                    throw new InvalidOperationException(
                        $"RangeBlock tenant '{_rangeDef.Template.TenantId}' does not match decoder tenant '{tenantId}'.");
                }

                break;

            case TaskStorageLayout.PackedSpecBlock:
                if (!reader.Header.MetadataBytes.IsEmpty)
                {
                    var (packedTenantId, packedAuthScope) = PackedSpecBlockCodec.DeserializeHeaderMetadata(reader.Header.MetadataBytes.Span);
                    if (packedTenantId != tenantId)
                    {
                        throw new InvalidOperationException(
                            $"PackedSpecBlock tenant '{packedTenantId}' does not match decoder tenant '{tenantId}'.");
                    }

                    if (!string.IsNullOrWhiteSpace(packedAuthScope))
                    {
                        if (!string.IsNullOrWhiteSpace(authorizationScope) &&
                            !string.Equals(packedAuthScope, authorizationScope.Trim(), StringComparison.Ordinal))
                        {
                            throw new InvalidOperationException(
                                $"PackedSpecBlock authorizationScope '{packedAuthScope}' does not match decoder scope '{authorizationScope}'.");
                        }

                        _authorizationScope = packedAuthScope;
                    }
                }

                break;

            default:
                throw new InvalidOperationException(
                    $"Cold segment '{reader.Manifest.SegmentId}' has unsupported cold block layout '{reader.Header.Layout}'.");
        }
    }

    /// <summary>Gets the underlying storage layout of this cold segment.</summary>
    public TaskStorageLayout Layout => _reader.Header.Layout;

    /// <summary>Gets the total deterministic ordinal count in this block.</summary>
    public long TotalOrdinals => _rangeDef?.TotalOrdinals ?? _reader.Footer.RecordCount;

    /// <summary>Decodes a single dense <paramref name="ordinal"/> into an exact <see cref="DecodedBlockTask"/>.</summary>
    public async ValueTask<DecodedBlockTask> DecodeOrdinalAsync(long ordinal, CancellationToken ct = default)
    {
        return Layout switch
        {
            TaskStorageLayout.RangeBlock => RangeBlockCodec.DecodeOrdinal(_rangeDef!, ordinal, _dedupScope),
            TaskStorageLayout.TemplateBlock => TemplateBlockCodec.DecodeRow(
                _templateDef!,
                ordinal,
                (await _reader.ReadRecordAsync(ordinal, ct).ConfigureAwait(false)).Span,
                _dedupScope),
            TaskStorageLayout.PackedSpecBlock => PackedSpecBlockCodec.DecodeRecord(
                _tenantId,
                _dedupScope,
                ordinal,
                (await _reader.ReadRecordAsync(ordinal, ct).ConfigureAwait(false)).Span,
                _authorizationScope),
            _ => throw new InvalidOperationException($"Unsupported layout '{Layout}'."),
        };
    }

    /// <summary>
    /// Decodes the contiguous range <c>[fromOrdinal, fromOrdinal + count)</c> reading ONLY the minimal overlapping
    /// segment page(s) (or zero pages for <see cref="TaskStorageLayout.RangeBlock"/>).
    /// </summary>
    public async ValueTask<IReadOnlyList<DecodedBlockTask>> DecodeRangeAsync(
        long fromOrdinal,
        int count,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromOrdinal);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count == 0)
        {
            return [];
        }

        var toExclusive = checked(fromOrdinal + count);
        if (toExclusive > TotalOrdinals)
        {
            throw new ArgumentOutOfRangeException(
                nameof(count),
                count,
                $"Requested decode range [{fromOrdinal}, {toExclusive}) exceeds TotalOrdinals ({TotalOrdinals}).");
        }

        if (Layout == TaskStorageLayout.RangeBlock)
        {
            var rangeResult = new DecodedBlockTask[count];
            for (var i = 0; i < count; i++)
            {
                rangeResult[i] = RangeBlockCodec.DecodeOrdinal(_rangeDef!, fromOrdinal + i, _dedupScope);
            }

            return rangeResult;
        }

        var rawRecords = await _reader.ReadRecordRangeAsync(fromOrdinal, count, ct).ConfigureAwait(false);
        var decoded = new DecodedBlockTask[rawRecords.Count];
        for (var i = 0; i < rawRecords.Count; i++)
        {
            var (ord, payload) = rawRecords[i];
            decoded[i] = Layout == TaskStorageLayout.TemplateBlock
                ? TemplateBlockCodec.DecodeRow(_templateDef!, ord, payload.Span, _dedupScope)
                : PackedSpecBlockCodec.DecodeRecord(_tenantId, _dedupScope, ord, payload.Span, _authorizationScope);
        }

        return decoded;
    }
}

internal static class BinaryCodecPrimitives
{
    public static void WriteByte(ArrayBufferWriter<byte> buf, byte value)
    {
        var span = buf.GetSpan(1);
        span[0] = value;
        buf.Advance(1);
    }

    public static void WriteUInt16(ArrayBufferWriter<byte> buf, ushort value)
    {
        var span = buf.GetSpan(2);
        BinaryPrimitives.WriteUInt16LittleEndian(span, value);
        buf.Advance(2);
    }

    public static void WriteInt32(ArrayBufferWriter<byte> buf, int value)
    {
        var span = buf.GetSpan(4);
        BinaryPrimitives.WriteInt32LittleEndian(span, value);
        buf.Advance(4);
    }

    public static void WriteInt64(ArrayBufferWriter<byte> buf, long value)
    {
        var span = buf.GetSpan(8);
        BinaryPrimitives.WriteInt64LittleEndian(span, value);
        buf.Advance(8);
    }

    public static void WriteNullableInt64(ArrayBufferWriter<byte> buf, long? value)
    {
        if (value.HasValue)
        {
            WriteByte(buf, 1);
            WriteInt64(buf, value.Value);
        }
        else
        {
            WriteByte(buf, 0);
        }
    }

    public static void WriteNullableUtcTicks(ArrayBufferWriter<byte> buf, DateTimeOffset? value) =>
        WriteNullableInt64(buf, value?.ToUniversalTime().UtcTicks);

    public static void WriteBytes(ArrayBufferWriter<byte> buf, ReadOnlySpan<byte> bytes)
    {
        WriteInt32(buf, bytes.Length);
        if (!bytes.IsEmpty)
        {
            var dest = buf.GetSpan(bytes.Length);
            bytes.CopyTo(dest);
            buf.Advance(bytes.Length);
        }
    }

    public static void WriteUtf8(ArrayBufferWriter<byte> buf, string value)
    {
        var byteCount = ColdSegmentFormat.StrictUtf8.GetByteCount(value);
        WriteInt32(buf, byteCount);
        if (byteCount > 0)
        {
            var dest = buf.GetSpan(byteCount);
            var written = ColdSegmentFormat.StrictUtf8.GetBytes(value.AsSpan(), dest);
            buf.Advance(written);
        }
    }

    public static void WriteNullableUtf8(ArrayBufferWriter<byte> buf, string? value)
    {
        if (value is null)
        {
            WriteInt32(buf, -1);
            return;
        }

        WriteUtf8(buf, value);
    }
}

internal ref struct BinarySpanReader(ReadOnlySpan<byte> span)
{
    private readonly ReadOnlySpan<byte> _span = span;
    private int _offset = 0;

    public byte ReadByte()
    {
        EnsureAvailable(1);
        return _span[_offset++];
    }

    public ushort ReadUInt16()
    {
        EnsureAvailable(2);
        var v = BinaryPrimitives.ReadUInt16LittleEndian(_span.Slice(_offset, 2));
        _offset += 2;
        return v;
    }

    public int ReadInt32()
    {
        EnsureAvailable(4);
        var v = BinaryPrimitives.ReadInt32LittleEndian(_span.Slice(_offset, 4));
        _offset += 4;
        return v;
    }

    public long ReadInt64()
    {
        EnsureAvailable(8);
        var v = BinaryPrimitives.ReadInt64LittleEndian(_span.Slice(_offset, 8));
        _offset += 8;
        return v;
    }

    public long? ReadNullableInt64()
    {
        var marker = ReadByte();
        return marker switch
        {
            0 => null,
            1 => ReadInt64(),
            _ => throw new InvalidDataException($"Invalid nullable Int64 marker {marker}."),
        };
    }

    public DateTimeOffset? ReadNullableUtcTicks()
    {
        var ticks = ReadNullableInt64();
        return ticks.HasValue ? new DateTimeOffset(ticks.Value, TimeSpan.Zero) : null;
    }

    public byte[] ReadBytes()
    {
        var len = ReadInt32();
        if (len < 0)
        {
            throw new InvalidDataException($"Invalid negative byte payload length {len}.");
        }

        EnsureAvailable(len);
        var result = len == 0 ? [] : _span.Slice(_offset, len).ToArray();
        _offset += len;
        return result;
    }

    public byte[] ReadBytesAfterString(out string str)
    {
        str = ReadUtf8();
        return ReadBytes();
    }

    public string ReadUtf8()
    {
        var len = ReadInt32();
        if (len < 0)
        {
            throw new InvalidDataException($"Invalid negative UTF-8 string length {len}.");
        }

        EnsureAvailable(len);
        var value = len == 0 ? string.Empty : ColdSegmentFormat.StrictUtf8.GetString(_span.Slice(_offset, len));
        _offset += len;
        return value;
    }

    public string? ReadNullableUtf8()
    {
        var len = ReadInt32();
        if (len == -1)
        {
            return null;
        }

        if (len < 0)
        {
            throw new InvalidDataException($"Invalid nullable UTF-8 string length {len}.");
        }

        EnsureAvailable(len);
        var value = len == 0 ? string.Empty : ColdSegmentFormat.StrictUtf8.GetString(_span.Slice(_offset, len));
        _offset += len;
        return value;
    }

    public void EnsureConsumed()
    {
        if (_offset != _span.Length)
        {
            throw new InvalidDataException($"Binary record has {_span.Length - _offset} unexpected trailing bytes.");
        }
    }

    private void EnsureAvailable(int count)
    {
        // WP06-07: Overflow-safe subtraction bounds check.
        if (count < 0 || count > _span.Length - _offset)
        {
            throw new InvalidDataException("Binary record payload is truncated.");
        }
    }
}
