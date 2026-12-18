using Crawler.Abstractions.Assets;

namespace Crawler.Storage.Local;

/// <summary>
/// Configuration options for <see cref="LocalFileSystemObjectStore"/> (TECHNICAL-SPEC.md §12.5.2, R12).
/// </summary>
public sealed class LocalObjectStoreOptions
{
    /// <summary>Gets or sets the unique storage backend identifier (default <c>"local-fs"</c>).</summary>
    public string StoreId { get; init; } = "local-fs";

    /// <summary>Gets or sets the root directory under which all tenant objects and staging files are contained.</summary>
    public required string RootDirectory { get; init; }

    /// <summary>Gets or sets the minimum free disk space in bytes required before accepting new writes (R12 backpressure; default 16 MiB).</summary>
    public long MinFreeDiskBytes { get; init; } = 16L * 1024 * 1024;

    /// <summary>Gets or sets an optional hard maximum single-object size in bytes (default 2 GiB).</summary>
    public long MaxObjectBytes { get; init; } = 2L * 1024 * 1024 * 1024;

    /// <summary>Gets or sets the durability class advertised by this local store (default <see cref="StorageDurabilityClass.LocalFsync"/>).</summary>
    public StorageDurabilityClass DurabilityClass { get; init; } = StorageDurabilityClass.LocalFsync;

    /// <summary>Gets or sets whether writes call <c>Flush(flushToDisk: true)</c> prior to atomic rename (default <see langword="true"/>).</summary>
    public bool FlushToDisk { get; init; } = true;

    /// <summary>Gets or sets the clock provider (injectable for deterministic orphan GC tests).</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Gets or sets an optional override returning available free disk bytes for deterministic disk-full backpressure testing (R12).
    /// When <see langword="null"/>, queries <see cref="DriveInfo.AvailableFreeSpace"/> for <see cref="RootDirectory"/>.
    /// </summary>
    public Func<long>? FreeDiskSpaceProvider { get; init; }

    /// <summary>Validates configured options.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(StoreId);
        ArgumentException.ThrowIfNullOrWhiteSpace(RootDirectory);
        ArgumentOutOfRangeException.ThrowIfNegative(MinFreeDiskBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxObjectBytes);
        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}
