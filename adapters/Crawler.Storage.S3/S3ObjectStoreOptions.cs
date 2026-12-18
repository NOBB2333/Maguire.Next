using Crawler.Abstractions.Assets;

namespace Crawler.Storage.S3;

/// <summary>
/// S3-compatible provider profile governing default addressing style and capability advertisement
/// (TECHNICAL-SPEC.md §12.5.2).
/// </summary>
public enum S3ProviderProfile
{
    /// <summary>Amazon S3 (virtual-hosted or path style, full conditional create &amp; versioning support).</summary>
    AwsS3 = 0,

    /// <summary>SeaweedFS S3 gateway (path-style, independent volume aggregation).</summary>
    SeaweedFS = 1,

    /// <summary>
    /// Means S3-compatible pool (single-namespace explicit <c>StoreId</c> routing ONLY;
    /// NEVER statelessly round-robined across independent namespaces per TECHNICAL-SPEC.md §12.1, §12.5.2).
    /// </summary>
    Means = 2,

    /// <summary>MinIO-compatible S3 endpoint (legacy/isolated comparison deployments per §3, §12.5.2).</summary>
    MinIoCompat = 3,
}

/// <summary>
/// Typed configuration options for <see cref="S3ObjectStore"/>.
/// Credentials are never emitted to logs or exception messages (R12).
/// </summary>
public sealed class S3ObjectStoreOptions
{
    /// <summary>
    /// Gets or sets the explicit unique storage pool / namespace identifier recorded in durable manifests
    /// (required for §12.5.2 Means single-namespace routing).
    /// </summary>
    public required string StoreId { get; init; }

    /// <summary>Gets or sets the optional custom S3 endpoint URL (required for SeaweedFS, Means, MinIO-compat, and local servers).</summary>
    public string? ServiceUrl { get; init; }

    /// <summary>Gets or sets the target S3 bucket name.</summary>
    public required string BucketName { get; init; }

    /// <summary>Gets or sets the AWS SigV4 signing region (default <c>"us-east-1"</c>).</summary>
    public string Region { get; init; } = "us-east-1";

    /// <summary>Gets or sets the S3 access key identifier.</summary>
    public required string AccessKeyId { get; init; }

    /// <summary>Gets or sets the S3 secret access key (never logged).</summary>
    public required string SecretAccessKey { get; init; }

    /// <summary>Gets or sets whether path-style addressing (<c>/{bucket}/{key}</c>) is forced (default <see langword="true"/>).</summary>
    public bool ForcePathStyle { get; init; } = true;

    /// <summary>Gets or sets the S3 provider compatibility profile.</summary>
    public S3ProviderProfile Profile { get; init; } = S3ProviderProfile.AwsS3;

    /// <summary>Gets or sets the durability class advertised for this storage pool (default <see cref="StorageDurabilityClass.ObjectStandard"/>).</summary>
    public StorageDurabilityClass DurabilityClass { get; init; } = StorageDurabilityClass.ObjectStandard;

    /// <summary>Gets or sets whether atomic conditional create (<c>If-None-Match: *</c>) is enabled and advertised (default <see langword="true"/>).</summary>
    public bool EnableConditionalCreate { get; init; } = true;

    /// <summary>Gets or sets whether object versioning is enabled on the target bucket and advertised (default <see langword="false"/>).</summary>
    public bool EnableVersioning { get; init; }

    /// <summary>
    /// Gets or sets whether AWS chunked payload signing/streaming checksums are enabled (default <see langword="false"/>
    /// for broad S3-compatible server interoperability).
    /// </summary>
    public bool UseChunkedPayloadSigning { get; init; }

    /// <summary>Gets or sets the hard single-object size ceiling in bytes (default 5 GiB).</summary>
    public long MaxObjectBytes { get; init; } = 5L * 1024 * 1024 * 1024;

    /// <summary>Gets or sets the maximum in-memory buffering threshold for non-seekable streams before spooling to temp disk (default 4 MiB).</summary>
    public int NonSeekableMemorySpoolThresholdBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>Gets or sets the SDK retry count on transient failures (default 2).</summary>
    public int MaxRetries { get; init; } = 2;

    /// <summary>Gets or sets the per-request HTTP timeout (default 30s).</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(StoreId);
        ArgumentException.ThrowIfNullOrWhiteSpace(BucketName);
        ArgumentException.ThrowIfNullOrWhiteSpace(Region);
        ArgumentException.ThrowIfNullOrWhiteSpace(AccessKeyId);
        ArgumentException.ThrowIfNullOrWhiteSpace(SecretAccessKey);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxObjectBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(NonSeekableMemorySpoolThresholdBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxRetries);
        if (RequestTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RequestTimeout), "RequestTimeout must be strictly positive.");
        }

        if (Profile is S3ProviderProfile.SeaweedFS or S3ProviderProfile.Means or S3ProviderProfile.MinIoCompat &&
            string.IsNullOrWhiteSpace(ServiceUrl))
        {
            throw new ArgumentException(
                $"ServiceUrl is required when Profile is '{Profile}'.",
                nameof(ServiceUrl));
        }
    }
}
