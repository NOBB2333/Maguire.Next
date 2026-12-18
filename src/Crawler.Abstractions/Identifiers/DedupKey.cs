using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Execution;

namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Semantic exact deduplication key combining scoped identity fields and exact canonical key bytes.
/// Equality strictly compares scope fields and exact <see cref="CanonicalKey"/> bytes via <c>SequenceEqual</c>,
/// never trusting <see cref="Fingerprint128"/> alone (TECHNICAL-SPEC.md §6.2–§6.3, R10).
/// </summary>
public sealed class DedupKey : IEquatable<DedupKey>
{
    private readonly byte[] _canonicalKey;
    private readonly int _cachedHashCode;

    /// <summary>
    /// Initializes a <see cref="DedupKey"/> and computes a deterministic 128-bit fingerprint from its canonical representation.
    /// </summary>
    public DedupKey(
        TenantId tenantId,
        string scope,
        string sourceId,
        string authorizationScope,
        TaskKind taskKind,
        int normalizerVersion,
        ReadOnlySpan<byte> canonicalKey)
        : this(
            tenantId,
            scope,
            sourceId,
            authorizationScope,
            taskKind,
            normalizerVersion,
            canonicalKey,
            explicitFingerprint128: null)
    {
    }

    /// <summary>
    /// Initializes a <see cref="DedupKey"/> with an explicitly provided 128-bit fingerprint (for index partitioning or collision testing).
    /// </summary>
    public DedupKey(
        TenantId tenantId,
        string scope,
        string sourceId,
        string authorizationScope,
        TaskKind taskKind,
        int normalizerVersion,
        ReadOnlySpan<byte> canonicalKey,
        UInt128 fingerprint128)
        : this(
            tenantId,
            scope,
            sourceId,
            authorizationScope,
            taskKind,
            normalizerVersion,
            canonicalKey,
            explicitFingerprint128: fingerprint128)
    {
    }

    private DedupKey(
        TenantId tenantId,
        string scope,
        string sourceId,
        string authorizationScope,
        TaskKind taskKind,
        int normalizerVersion,
        ReadOnlySpan<byte> canonicalKey,
        UInt128? explicitFingerprint128)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(normalizerVersion);
        if (canonicalKey.IsEmpty)
        {
            throw new ArgumentException("CanonicalKey must not be empty.", nameof(canonicalKey));
        }

        TenantId = tenantId;
        Scope = IdentifierValidation.ValidateStringId(scope, nameof(scope));
        SourceId = IdentifierValidation.ValidateStringId(sourceId, nameof(sourceId));
        AuthorizationScope = IdentifierValidation.ValidateStringId(authorizationScope, nameof(authorizationScope));
        TaskKind = taskKind;
        NormalizerVersion = normalizerVersion;
        _canonicalKey = canonicalKey.ToArray();
        Fingerprint128 = explicitFingerprint128 ?? ComputeDefaultFingerprint128(
            TenantId,
            Scope,
            SourceId,
            AuthorizationScope,
            TaskKind,
            NormalizerVersion,
            _canonicalKey);

        var hash = new HashCode();
        hash.Add(TenantId);
        hash.Add(Scope, StringComparer.Ordinal);
        hash.Add(SourceId, StringComparer.Ordinal);
        hash.Add(AuthorizationScope, StringComparer.Ordinal);
        hash.Add(TaskKind);
        hash.Add(NormalizerVersion);
        hash.AddBytes(_canonicalKey);
        _cachedHashCode = hash.ToHashCode();
    }

    /// <summary>Gets the tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the deduplication scope (e.g., Run ID or declared cross-run scope).</summary>
    public string Scope { get; }

    /// <summary>Gets the target source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets the authorization scope preventing cross-credential deduplication leaks.</summary>
    public string AuthorizationScope { get; }

    /// <summary>Gets the task kind.</summary>
    public TaskKind TaskKind { get; }

    /// <summary>Gets the normalizer schema version (&gt; 0).</summary>
    public int NormalizerVersion { get; }

    /// <summary>Gets the immutable exact canonical key bytes.</summary>
    public ReadOnlyMemory<byte> CanonicalKey => _canonicalKey;

    /// <summary>
    /// Gets the 128-bit bucketing fingerprint used ONLY for shard routing and index bucket probing,
    /// NEVER as sole proof of key equality.
    /// </summary>
    public UInt128 Fingerprint128 { get; }

    /// <inheritdoc />
    public bool Equals(DedupKey? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return other is not null &&
               TenantId == other.TenantId &&
               TaskKind == other.TaskKind &&
               NormalizerVersion == other.NormalizerVersion &&
               string.Equals(Scope, other.Scope, StringComparison.Ordinal) &&
               string.Equals(SourceId, other.SourceId, StringComparison.Ordinal) &&
               string.Equals(AuthorizationScope, other.AuthorizationScope, StringComparison.Ordinal) &&
               _canonicalKey.AsSpan().SequenceEqual(other._canonicalKey);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is DedupKey other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() => _cachedHashCode;

    /// <summary>Equality operator.</summary>
    public static bool operator ==(DedupKey? left, DedupKey? right) => Equals(left, right);

    /// <summary>Inequality operator.</summary>
    public static bool operator !=(DedupKey? left, DedupKey? right) => !Equals(left, right);

    private static UInt128 ComputeDefaultFingerprint128(
        TenantId tenantId,
        string scope,
        string sourceId,
        string authorizationScope,
        TaskKind taskKind,
        int normalizerVersion,
        ReadOnlySpan<byte> canonicalKey)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendLengthPrefixedUtf8(hasher, tenantId.Value);
        AppendLengthPrefixedUtf8(hasher, scope);
        AppendLengthPrefixedUtf8(hasher, sourceId);
        AppendLengthPrefixedUtf8(hasher, authorizationScope);

        Span<byte> meta = stackalloc byte[12];
        BinaryPrimitives.WriteInt32LittleEndian(meta[..4], (int)taskKind);
        BinaryPrimitives.WriteInt32LittleEndian(meta[4..8], normalizerVersion);
        BinaryPrimitives.WriteInt32LittleEndian(meta[8..12], canonicalKey.Length);
        hasher.AppendData(meta);
        hasher.AppendData(canonicalKey);

        Span<byte> digest = stackalloc byte[32];
        hasher.GetHashAndReset(digest);

        var upper = BinaryPrimitives.ReadUInt64LittleEndian(digest[..8]);
        var lower = BinaryPrimitives.ReadUInt64LittleEndian(digest[8..16]);
        return new UInt128(upper, lower);
    }

    private static void AppendLengthPrefixedUtf8(IncrementalHash hasher, string value)
    {
        const int stackThreshold = 512;
        var maxByteCount = Encoding.UTF8.GetMaxByteCount(value.Length);
        Span<byte> len = stackalloc byte[4];

        if (maxByteCount <= stackThreshold)
        {
            Span<byte> stackBuf = stackalloc byte[stackThreshold];
            var written = Encoding.UTF8.GetBytes(value.AsSpan(), stackBuf);
            BinaryPrimitives.WriteInt32LittleEndian(len, written);
            hasher.AppendData(len);
            hasher.AppendData(stackBuf[..written]);
            return;
        }

        var rented = ArrayPool<byte>.Shared.Rent(maxByteCount);
        try
        {
            var written = Encoding.UTF8.GetBytes(value.AsSpan(), rented);
            BinaryPrimitives.WriteInt32LittleEndian(len, written);
            hasher.AppendData(len);
            hasher.AppendData(rented.AsSpan(0, written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
