using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Frontier.Indexing;

/// <summary>
/// Versioned canonical deduplication key builder delegating to the single authoritative
/// <see cref="CanonicalTaskKeyBuilder"/> in <c>Crawler.Abstractions</c> so Frontier, SQLite, and PostgreSQL
/// always produce 100% bit-identical <see cref="DedupKey.CanonicalKey"/> and <see cref="DedupKey.Fingerprint128"/>
/// (TECHNICAL-SPEC.md §6.2–§6.3, R10). Also exposes fast <see cref="XxHash128"/> routing/filter hashing.
/// </summary>
public sealed class DedupKeyNormalizer
{
    /// <summary>Gets the current canonicalization schema version.</summary>
    public const int CurrentVersion = CanonicalTaskKeyBuilder.CurrentVersion;

    /// <summary>Gets the default maximum allowed canonical key byte length guarding against hostile unbounded inputs (§6.2.1).</summary>
    public const int DefaultMaxCanonicalKeyBytes = CanonicalTaskKeyBuilder.DefaultMaxCanonicalKeyBytes;

    /// <summary>Gets the singleton default normalizer instance.</summary>
    public static DedupKeyNormalizer Default { get; } = new();

    private readonly CanonicalTaskKeyBuilder _builder;

    /// <summary>
    /// Initializes a new <see cref="DedupKeyNormalizer"/>.
    /// </summary>
    /// <param name="maxCanonicalKeyBytes">Hard upper bound on emitted canonical key byte length (&gt; 0).</param>
    public DedupKeyNormalizer(int maxCanonicalKeyBytes = DefaultMaxCanonicalKeyBytes)
    {
        _builder = new CanonicalTaskKeyBuilder(maxCanonicalKeyBytes);
    }

    /// <summary>Gets the hard upper bound on canonical key length in bytes.</summary>
    public int MaxCanonicalKeyBytes => _builder.MaxCanonicalKeyBytes;

    /// <summary>
    /// Builds an exact, versioned <see cref="DedupKey"/> from a durable <see cref="TaskSpec"/> and explicit isolation scopes.
    /// Bit-identical to <see cref="CanonicalTaskKeyBuilder.BuildKey"/> used by SQLite and PostgreSQL persistence adapters.
    /// </summary>
    public DedupKey BuildKey(
        TenantId tenantId,
        string dedupScope,
        TaskSpec spec,
        string? authorizationScope = null,
        string? sourceIdOverride = null) =>
        _builder.BuildKey(tenantId, dedupScope, spec, authorizationScope, sourceIdOverride);

    /// <summary>
    /// Computes a fast non-cryptographic <see cref="XxHash128"/> routing or L3-segment-filter hash over scope fields
    /// and canonical bytes. Used for in-memory shard routing and L3 negative-lookup acceleration — NEVER as sole proof of equality.
    /// </summary>
    public static UInt128 ComputeXxHash128Fingerprint(
        TenantId tenantId,
        string scope,
        string sourceId,
        string authorizationScope,
        TaskKind taskKind,
        int normalizerVersion,
        ReadOnlySpan<byte> canonicalKey)
    {
        var hasher = new XxHash128();
        AppendLengthPrefixedUtf8(hasher, tenantId.Value);
        AppendLengthPrefixedUtf8(hasher, scope);
        AppendLengthPrefixedUtf8(hasher, sourceId);
        AppendLengthPrefixedUtf8(hasher, authorizationScope);

        Span<byte> meta = stackalloc byte[12];
        BinaryPrimitives.WriteInt32LittleEndian(meta[..4], (int)taskKind);
        BinaryPrimitives.WriteInt32LittleEndian(meta[4..8], normalizerVersion);
        BinaryPrimitives.WriteInt32LittleEndian(meta[8..12], canonicalKey.Length);
        hasher.Append(meta);
        hasher.Append(canonicalKey);

        return hasher.GetCurrentHashAsUInt128();
    }

    /// <summary>
    /// Canonicalizes a <see cref="Uri"/> while strictly preserving exact path, query parameter order, duplicate query keys,
    /// percent-encoding, signature parameters, and IPv6 host brackets.
    /// </summary>
    public static string CanonicalizeUriPreservingQuery(Uri uri) =>
        CanonicalTaskKeyBuilder.CanonicalizeUriPreservingQuery(uri);

    private static void AppendLengthPrefixedUtf8(XxHash128 hasher, string value)
    {
        const int stackThreshold = 512;
        var maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        Span<byte> len = stackalloc byte[4];

        if (maxBytes <= stackThreshold)
        {
            Span<byte> stackBuf = stackalloc byte[stackThreshold];
            var written = Encoding.UTF8.GetBytes(value.AsSpan(), stackBuf);
            BinaryPrimitives.WriteInt32LittleEndian(len, written);
            hasher.Append(len);
            hasher.Append(stackBuf[..written]);
            return;
        }

        var rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            var written = Encoding.UTF8.GetBytes(value.AsSpan(), rented);
            BinaryPrimitives.WriteInt32LittleEndian(len, written);
            hasher.Append(len);
            hasher.Append(rented.AsSpan(0, written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
