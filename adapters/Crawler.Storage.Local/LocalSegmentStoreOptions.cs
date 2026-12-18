using Crawler.Abstractions.Assets;

namespace Crawler.Storage.Local;

/// <summary>
/// Configuration options for <see cref="LocalSegmentStore"/> (TECHNICAL-SPEC.md §7.3, §12.5.2, R11, R12).
/// </summary>
public sealed class LocalSegmentStoreOptions
{
    /// <summary>Gets or sets the unique storage backend identifier (default <c>"local-segments"</c>).</summary>
    public string StoreId { get; init; } = "local-segments";

    /// <summary>Gets or sets the root directory under which all partition staging, sealed segments, and manifests are stored.</summary>
    public required string RootDirectory { get; init; }

    /// <summary>Gets or sets the minimum free disk space required before accepting appends or seals (default 16 MiB).</summary>
    public long MinFreeDiskBytes { get; init; } = 16L * 1024 * 1024;

    /// <summary>Gets or sets the hard upper bound on a single segment's total size in bytes (default 512 MiB).</summary>
    public long MaxSegmentBytes { get; init; } = 512L * 1024 * 1024;

    /// <summary>Gets or sets whether seals and manifest publishes call <c>Flush(flushToDisk: true)</c> before atomic move (default <see langword="true"/>).</summary>
    public bool FlushToDisk { get; init; } = true;

    /// <summary>Gets or sets the clock provider.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Gets or sets an optional override returning available free disk bytes for deterministic disk-full tests.</summary>
    public Func<long>? FreeDiskSpaceProvider { get; init; }

    /// <summary>Gets or sets the durability class advertised by this local segment store.</summary>
    public StorageDurabilityClass DurabilityClass { get; init; } = StorageDurabilityClass.LocalFsync;

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(StoreId);
        ArgumentException.ThrowIfNullOrWhiteSpace(RootDirectory);
        ArgumentOutOfRangeException.ThrowIfNegative(MinFreeDiskBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxSegmentBytes);
        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}
