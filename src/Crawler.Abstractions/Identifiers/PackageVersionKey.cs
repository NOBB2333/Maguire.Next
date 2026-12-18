namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Immutable unique identity of a deployed Spider Package version: (PackageId, Version, ContentHash).
/// Official versions with identical (PackageId, Version) must never carry different ContentHash values (Design 05 §1).
/// </summary>
public sealed class PackageVersionKey : IEquatable<PackageVersionKey>
{
    /// <summary>
    /// Initializes a validated <see cref="PackageVersionKey"/>.
    /// </summary>
    /// <param name="packageId">Stable package identifier.</param>
    /// <param name="version">Semantic or development package version.</param>
    /// <param name="contentHash">Cryptographic content digest (e.g. SHA-256 hex) of the sealed package.</param>
    public PackageVersionKey(string packageId, string version, string contentHash)
    {
        PackageId = IdentifierValidation.ValidateStringId(packageId, nameof(packageId), 128);
        Version = IdentifierValidation.ValidateStringId(version, nameof(version), 128);
        ContentHash = IdentifierValidation.ValidateStringId(contentHash, nameof(contentHash), 128);
    }

    /// <summary>Gets the package identifier.</summary>
    public string PackageId { get; }

    /// <summary>Gets the package version string.</summary>
    public string Version { get; }

    /// <summary>Gets the package content digest.</summary>
    public string ContentHash { get; }

    /// <inheritdoc />
    public bool Equals(PackageVersionKey? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return other is not null &&
               string.Equals(PackageId, other.PackageId, StringComparison.Ordinal) &&
               string.Equals(Version, other.Version, StringComparison.Ordinal) &&
               string.Equals(ContentHash, other.ContentHash, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is PackageVersionKey other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(
        StringComparer.Ordinal.GetHashCode(PackageId),
        StringComparer.Ordinal.GetHashCode(Version),
        StringComparer.Ordinal.GetHashCode(ContentHash));

    /// <inheritdoc />
    public override string ToString() => $"{PackageId}@{Version}#{ContentHash}";

    /// <summary>Equality operator.</summary>
    public static bool operator ==(PackageVersionKey? left, PackageVersionKey? right) => Equals(left, right);

    /// <summary>Inequality operator.</summary>
    public static bool operator !=(PackageVersionKey? left, PackageVersionKey? right) => !Equals(left, right);
}
