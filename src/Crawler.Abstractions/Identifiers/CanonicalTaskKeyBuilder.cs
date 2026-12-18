using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using Crawler.Abstractions.Execution;

namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Single authoritative versioned canonical deduplication key builder shared by Frontier and all L2 persistence adapters
/// (TECHNICAL-SPEC.md §6.2–§6.3, R10).
/// Guarantees 100% bit-identical <see cref="DedupKey.CanonicalKey"/> bytes and <see cref="DedupKey.Fingerprint128"/>
/// across explicit normalizer calls, <c>SubmitAsync</c>, and atomic child fan-out in <c>CommitBatchAsync</c>.
/// Strictly preserves query parameter order, duplicate query keys, signatures, IPv6 host brackets, HTTP method,
/// request body bytes, authorization scope, and task kind.
/// </summary>
public sealed class CanonicalTaskKeyBuilder
{
    /// <summary>Gets the current canonicalization schema version.</summary>
    public const int CurrentVersion = 1;

    /// <summary>Gets the default maximum allowed canonical key byte length guarding against hostile unbounded inputs (§6.2.1).</summary>
    public const int DefaultMaxCanonicalKeyBytes = 64 * 1024;

    /// <summary>Gets the singleton default canonical task key builder.</summary>
    public static CanonicalTaskKeyBuilder Default { get; } = new();

    private readonly int _maxCanonicalKeyBytes;

    /// <summary>
    /// Initializes a new <see cref="CanonicalTaskKeyBuilder"/>.
    /// </summary>
    /// <param name="maxCanonicalKeyBytes">Hard upper bound on emitted canonical key byte length (&gt; 0).</param>
    public CanonicalTaskKeyBuilder(int maxCanonicalKeyBytes = DefaultMaxCanonicalKeyBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCanonicalKeyBytes);
        _maxCanonicalKeyBytes = maxCanonicalKeyBytes;
    }

    /// <summary>Gets the hard upper bound on canonical key length in bytes.</summary>
    public int MaxCanonicalKeyBytes => _maxCanonicalKeyBytes;

    /// <summary>
    /// Builds an exact, versioned <see cref="DedupKey"/> from a durable <see cref="TaskSpec"/> and explicit isolation scopes.
    /// Uses <see cref="DedupKey"/>'s canonical 128-bit fingerprint so every caller and persistence adapter lands in the exact same bucket.
    /// </summary>
    public DedupKey BuildKey(
        TenantId tenantId,
        string dedupScope,
        TaskSpec spec,
        string? authorizationScope = null,
        string? sourceIdOverride = null)
    {
        ArgumentNullException.ThrowIfNull(spec);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        var resolvedSource = string.IsNullOrWhiteSpace(sourceIdOverride)
            ? (string.IsNullOrWhiteSpace(spec.SourceId) ? "default" : spec.SourceId)
            : sourceIdOverride;

        var resolvedAuth = string.IsNullOrWhiteSpace(authorizationScope)
            ? (spec.SessionId is { IsValid: true } sid ? sid.Value : "default")
            : authorizationScope;

        var buffer = new ArrayBufferWriter<byte>(256);
        WriteInt32(buffer, CurrentVersion);
        WriteInt32(buffer, (int)spec.TaskKind);
        WriteNullableUtf8(buffer, spec.OperationId);
        WriteNullableUtf8(buffer, spec.HandlerId);
        WriteInt32(buffer, spec.InputSchemaVersion);
        WriteBytes(buffer, spec.InputPayloadUtf8.Span);
        WriteNullableUtf8(buffer, spec.BusinessKey);

        if (spec.Request is not null)
        {
            WriteByte(buffer, 1);
            WriteCanonicalRequest(buffer, spec.Request);
        }
        else
        {
            WriteByte(buffer, 0);
        }

        var canonicalSpan = buffer.WrittenSpan;
        if (canonicalSpan.Length > _maxCanonicalKeyBytes)
        {
            throw new InvalidOperationException(
                $"Canonical dedup key length ({canonicalSpan.Length} bytes) exceeds configured limit ({_maxCanonicalKeyBytes} bytes).");
        }

        return new DedupKey(
            tenantId,
            dedupScope,
            resolvedSource,
            resolvedAuth,
            spec.TaskKind,
            CurrentVersion,
            canonicalSpan);
    }

    /// <summary>
    /// Canonicalizes a <see cref="Uri"/> while strictly preserving exact path, query parameter order, duplicate query keys,
    /// percent-encoding, signature parameters, and IPv6 host brackets (only normalizing scheme/host casing, default ports,
    /// and stripping client-only fragments).
    /// </summary>
    public static string CanonicalizeUriPreservingQuery(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);

        if (!uri.IsAbsoluteUri)
        {
            var raw = uri.OriginalString;
            var hashIndex = raw.IndexOf('#', StringComparison.Ordinal);
            return hashIndex >= 0 ? raw[..hashIndex] : raw;
        }

        var scheme = uri.Scheme.ToLowerInvariant();
        var rawHost = uri.IdnHost.ToLowerInvariant();
        var host = uri.HostNameType == UriHostNameType.IPv6 && !rawHost.StartsWith('[')
            ? $"[{rawHost}]"
            : rawHost;
        var portPart = uri.IsDefaultPort ? string.Empty : $":{uri.Port}";
        var pathAndQuery = ExtractRawPathAndQuery(uri, uri.OriginalString);
        return $"{scheme}://{host}{portPart}{pathAndQuery}";
    }

    private static string ExtractRawPathAndQuery(Uri uri, string original)
    {
        var schemeDelimiter = original.IndexOf("://", StringComparison.Ordinal);
        if (schemeDelimiter >= 0)
        {
            var afterScheme = schemeDelimiter + 3;
            var pathStart = original.IndexOfAny(['/', '?', '#'], afterScheme);
            if (pathStart < 0)
            {
                return "/";
            }

            var fragmentIndex = original.IndexOf('#', pathStart);
            var slice = fragmentIndex >= 0 ? original[pathStart..fragmentIndex] : original[pathStart..];
            if (slice.Length == 0 || slice[0] == '?')
            {
                return "/" + slice;
            }

            return slice;
        }

        return uri.PathAndQuery;
    }

    private static void WriteCanonicalRequest(ArrayBufferWriter<byte> buffer, RequestSpec request)
    {
        WriteUtf8(buffer, request.Method);
        WriteUtf8(buffer, CanonicalizeUriPreservingQuery(request.Uri));

        switch (request.Body)
        {
            case EmptyBodySpec:
                WriteByte(buffer, 0);
                break;

            case BytesBodySpec bytesBody:
                WriteByte(buffer, 1);
                WriteUtf8(buffer, bytesBody.ContentType);
                WriteBytes(buffer, bytesBody.Content.Span);
                break;

            case JsonUtf8BodySpec jsonBody:
                WriteByte(buffer, 2);
                WriteUtf8(buffer, jsonBody.ContentType);
                WriteBytes(buffer, jsonBody.Utf8Json.Span);
                break;

            case FormBodySpec formBody:
                WriteByte(buffer, 3);
                WriteInt32(buffer, formBody.Fields.Count);
                foreach (var field in formBody.Fields)
                {
                    WriteUtf8(buffer, field.Key);
                    WriteUtf8(buffer, field.Value);
                }

                break;

            case StoredAssetBodySpec assetBody:
                WriteByte(buffer, 4);
                WriteUtf8(buffer, assetBody.AssetId.Value);
                WriteUtf8(buffer, assetBody.ContentType);
                WriteInt64(buffer, assetBody.ContentLength);
                break;

            default:
                WriteByte(buffer, 255);
                WriteNullableUtf8(buffer, request.Body.ContentType);
                break;
        }
    }

    private static void WriteByte(ArrayBufferWriter<byte> buffer, byte value)
    {
        var span = buffer.GetSpan(1);
        span[0] = value;
        buffer.Advance(1);
    }

    private static void WriteInt32(ArrayBufferWriter<byte> buffer, int value)
    {
        var span = buffer.GetSpan(4);
        BinaryPrimitives.WriteInt32LittleEndian(span, value);
        buffer.Advance(4);
    }

    private static void WriteInt64(ArrayBufferWriter<byte> buffer, long value)
    {
        var span = buffer.GetSpan(8);
        BinaryPrimitives.WriteInt64LittleEndian(span, value);
        buffer.Advance(8);
    }

    private static void WriteBytes(ArrayBufferWriter<byte> buffer, ReadOnlySpan<byte> bytes)
    {
        WriteInt32(buffer, bytes.Length);
        if (!bytes.IsEmpty)
        {
            var dest = buffer.GetSpan(bytes.Length);
            bytes.CopyTo(dest);
            buffer.Advance(bytes.Length);
        }
    }

    private static void WriteNullableUtf8(ArrayBufferWriter<byte> buffer, string? value)
    {
        if (value is null)
        {
            WriteInt32(buffer, -1);
            return;
        }

        WriteUtf8(buffer, value);
    }

    private static void WriteUtf8(ArrayBufferWriter<byte> buffer, string value)
    {
        var byteCount = Encoding.UTF8.GetByteCount(value);
        WriteInt32(buffer, byteCount);
        if (byteCount > 0)
        {
            var dest = buffer.GetSpan(byteCount);
            var written = Encoding.UTF8.GetBytes(value.AsSpan(), dest);
            buffer.Advance(written);
        }
    }
}
