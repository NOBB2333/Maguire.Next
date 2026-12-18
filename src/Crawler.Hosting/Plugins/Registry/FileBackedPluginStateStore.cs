using System.Text.Json;
using System.Text.Json.Serialization;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Plugins.Packaging;

namespace Crawler.Hosting.Plugins.Registry;

/// <summary>
/// Atomic, schema-versioned, cross-process file-locked persistence store for formal plugin version records,
/// default routes, and Run pins (OC-07).
/// </summary>
public sealed class FileBackedPluginStateStore
{
    /// <summary>Supported schema version for <c>registry-state.json</c>.</summary>
    public const int SupportedSchemaVersion = 1;

    private static readonly TimeSpan StateLockTimeout = TimeSpan.FromSeconds(15);

    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true,
        Converters = { new JsonStringEnumConverter() },
    };

    private readonly string _stateFilePath;
    private readonly string _lockFilePath;
    private readonly string _expectedSdkVersion;

    /// <summary>
    /// Initializes a <see cref="FileBackedPluginStateStore"/> backed by <paramref name="stateFilePath"/>.
    /// </summary>
    public FileBackedPluginStateStore(
        string stateFilePath,
        string expectedSdkVersion = PluginPackagingOptions.DefaultSdkVersion)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stateFilePath);
        _stateFilePath = Path.GetFullPath(stateFilePath);
        _lockFilePath = _stateFilePath + ".lock";
        _expectedSdkVersion = expectedSdkVersion;
    }

    /// <summary>Gets the full file path of the persisted registry state JSON.</summary>
    public string StateFilePath => _stateFilePath;

    /// <summary>
    /// Loads and strictly validates the persisted <see cref="PluginRegistrySnapshot"/>,
    /// returning an empty snapshot if no state file exists yet.
    /// </summary>
    public async ValueTask<PluginRegistrySnapshot> LoadAsync(CancellationToken ct = default)
    {
        if (!File.Exists(_stateFilePath))
        {
            return new PluginRegistrySnapshot(
                0,
                Array.Empty<PluginVersionRecord>(),
                Array.Empty<PluginRouteEntry>(),
                Array.Empty<RunPackagePin>());
        }

        using var osLock = await SpiderPackageStagingInstaller.AcquireCrossProcessFileLockAsync(
            _lockFilePath,
            StateLockTimeout,
            ct).ConfigureAwait(false);

        if (!File.Exists(_stateFilePath))
        {
            return new PluginRegistrySnapshot(
                0,
                Array.Empty<PluginVersionRecord>(),
                Array.Empty<PluginRouteEntry>(),
                Array.Empty<RunPackagePin>());
        }

        PersistedRegistryDto? dto;
        try
        {
            await using var fs = new FileStream(
                _stateFilePath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read | FileShare.Delete,
                16 * 1024,
                useAsync: true);

            dto = await JsonSerializer.DeserializeAsync<PersistedRegistryDto>(fs, SerializerOptions, ct).ConfigureAwait(false);
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException($"Corrupted plugin registry state file '{_stateFilePath}': {ex.Message}", ex);
        }

        return ValidateAndConvertDto(dto);
    }

    /// <summary>
    /// Atomically persists <paramref name="snapshot"/> to disk with fsync durability (<c>Flush(flushToDisk: true)</c>)
    /// and cross-process file lock serialization.
    /// </summary>
    public async ValueTask SaveAsync(PluginRegistrySnapshot snapshot, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        var dir = Path.GetDirectoryName(_stateFilePath)!;
        Directory.CreateDirectory(dir);

        using var osLock = await SpiderPackageStagingInstaller.AcquireCrossProcessFileLockAsync(
            _lockFilePath,
            StateLockTimeout,
            ct).ConfigureAwait(false);

        var dto = new PersistedRegistryDto
        {
            SchemaVersion = SupportedSchemaVersion,
            RouteRevision = snapshot.RouteRevision,
            Versions = snapshot.Versions.Select(static v => new PersistedVersionDto
            {
                PackageId = v.VersionKey.PackageId,
                Version = v.VersionKey.Version,
                ContentHash = v.VersionKey.ContentHash,
                State = v.State,
                Manifest = v.Manifest,
                ArtifactPath = v.ArtifactPath,
                DiscoveredAtUtc = v.DiscoveredAtUtc,
                UpdatedAtUtc = v.UpdatedAtUtc,
                FailureReason = v.FailureReason,
            }).ToList(),
            Routes = snapshot.Routes.Select(static r => new PersistedRouteDto
            {
                SpiderId = r.SpiderId.Value,
                PackageId = r.VersionKey.PackageId,
                Version = r.VersionKey.Version,
                ContentHash = r.VersionKey.ContentHash,
                RouteRevision = r.RouteRevision,
                ActivatedAtUtc = r.ActivatedAtUtc,
            }).ToList(),
            RunPins = snapshot.RunPins.Select(static p => new PersistedRunPinDto
            {
                RunId = p.RunId.Value,
                PackageId = p.VersionKey.PackageId,
                Version = p.VersionKey.Version,
                ContentHash = p.VersionKey.ContentHash,
                Status = p.Status,
                PinnedAtUtc = p.PinnedAtUtc,
                UpdatedAtUtc = p.UpdatedAtUtc,
            }).ToList(),
        };

        var tempFile = Path.Combine(dir, $".registry-state-{Guid.NewGuid():N}.tmp");
        try
        {
            await using (var fs = new FileStream(
                tempFile,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                16 * 1024,
                useAsync: true))
            {
                await JsonSerializer.SerializeAsync(fs, dto, SerializerOptions, ct).ConfigureAwait(false);
                await fs.FlushAsync(ct).ConfigureAwait(false);
                fs.Flush(flushToDisk: true);
            }

            File.Move(tempFile, _stateFilePath, overwrite: true);
        }
        catch
        {
            try
            {
                if (File.Exists(tempFile))
                {
                    File.Delete(tempFile);
                }
            }
            catch (IOException)
            {
                // Best-effort temp cleanup.
            }
            catch (UnauthorizedAccessException)
            {
                // Best-effort temp cleanup.
            }

            throw;
        }
    }

    private PluginRegistrySnapshot ValidateAndConvertDto(PersistedRegistryDto? dto)
    {
        if (dto is null)
        {
            throw new InvalidDataException($"Plugin registry state file '{_stateFilePath}' deserialized to null.");
        }

        if (dto.SchemaVersion != SupportedSchemaVersion)
        {
            throw new InvalidDataException(
                $"Unsupported plugin registry state schemaVersion '{dto.SchemaVersion}'; expected {SupportedSchemaVersion}.");
        }

        if (dto.RouteRevision < 0)
        {
            throw new InvalidDataException($"Invalid negative routeRevision '{dto.RouteRevision}' in registry state.");
        }

        if (dto.Versions is null || dto.Routes is null || dto.RunPins is null)
        {
            throw new InvalidDataException("Plugin registry state file is missing required 'versions', 'routes', or 'runPins' collections.");
        }

        var versions = new List<PluginVersionRecord>(dto.Versions.Count);
        var seenVersionKeys = new HashSet<PackageVersionKey>();
        foreach (var v in dto.Versions)
        {
            if (v is null)
            {
                throw new InvalidDataException("Encountered null version entry in plugin registry state.");
            }

            if (!Enum.IsDefined(v.State))
            {
                throw new InvalidDataException($"Encountered undefined PluginVersionState '{v.State}' in plugin registry state.");
            }

            if (v.Manifest is null)
            {
                throw new InvalidDataException($"Version '{v.PackageId}@{v.Version}' has null manifest in plugin registry state.");
            }

            if (string.IsNullOrWhiteSpace(v.ArtifactPath) ||
                v.ArtifactPath.Any(static c => c == '\0' || char.IsControl(c)) ||
                !Path.IsPathRooted(v.ArtifactPath))
            {
                throw new InvalidDataException($"Version '{v.PackageId}@{v.Version}' has invalid artifactPath '{v.ArtifactPath}'.");
            }

            var manifestCheck = SpiderManifestValidator.ValidateManifest(v.Manifest, _expectedSdkVersion);
            if (!manifestCheck.IsValid)
            {
                throw new InvalidDataException(
                    $"Version '{v.PackageId}@{v.Version}' has invalid persisted manifest: {string.Join("; ", manifestCheck.Errors)}");
            }

            PackageVersionKey key;
            try
            {
                key = new PackageVersionKey(v.PackageId, v.Version, v.ContentHash);
            }
            catch (ArgumentException ex)
            {
                throw new InvalidDataException($"Invalid persisted PackageVersionKey: {ex.Message}", ex);
            }

            if (!seenVersionKeys.Add(key))
            {
                throw new InvalidDataException($"Duplicate persisted PackageVersionKey '{key}' in plugin registry state.");
            }

            versions.Add(new PluginVersionRecord(
                key,
                v.State,
                v.Manifest,
                Path.GetFullPath(v.ArtifactPath),
                v.DiscoveredAtUtc,
                v.UpdatedAtUtc,
                v.FailureReason));
        }

        var routes = new List<PluginRouteEntry>(dto.Routes.Count);
        foreach (var r in dto.Routes)
        {
            if (r is null)
            {
                throw new InvalidDataException("Encountered null route entry in plugin registry state.");
            }

            try
            {
                var spiderId = new SpiderId(r.SpiderId);
                var key = new PackageVersionKey(r.PackageId, r.Version, r.ContentHash);
                routes.Add(new PluginRouteEntry(spiderId, key, r.RouteRevision, r.ActivatedAtUtc));
            }
            catch (ArgumentException ex)
            {
                throw new InvalidDataException($"Invalid persisted route entry: {ex.Message}", ex);
            }
        }

        var pins = new List<RunPackagePin>(dto.RunPins.Count);
        foreach (var p in dto.RunPins)
        {
            if (p is null)
            {
                throw new InvalidDataException("Encountered null run pin entry in plugin registry state.");
            }

            if (!Enum.IsDefined(p.Status))
            {
                throw new InvalidDataException($"Encountered undefined PluginPinStatus '{p.Status}' in plugin registry state.");
            }

            try
            {
                var runId = new RunId(p.RunId);
                var key = new PackageVersionKey(p.PackageId, p.Version, p.ContentHash);
                pins.Add(new RunPackagePin(runId, key, p.Status, p.PinnedAtUtc, p.UpdatedAtUtc));
            }
            catch (ArgumentException ex)
            {
                throw new InvalidDataException($"Invalid persisted run pin entry: {ex.Message}", ex);
            }
        }

        return new PluginRegistrySnapshot(dto.RouteRevision, versions, routes, pins);
    }

    private sealed class PersistedRegistryDto
    {
        public int SchemaVersion { get; set; }
        public long RouteRevision { get; set; }
        public List<PersistedVersionDto>? Versions { get; set; }
        public List<PersistedRouteDto>? Routes { get; set; }
        public List<PersistedRunPinDto>? RunPins { get; set; }
    }

    private sealed class PersistedVersionDto
    {
        public string PackageId { get; set; } = string.Empty;
        public string Version { get; set; } = string.Empty;
        public string ContentHash { get; set; } = string.Empty;
        public PluginVersionState State { get; set; }
        public SpiderPackageManifest? Manifest { get; set; }
        public string ArtifactPath { get; set; } = string.Empty;
        public DateTimeOffset DiscoveredAtUtc { get; set; }
        public DateTimeOffset UpdatedAtUtc { get; set; }
        public string? FailureReason { get; set; }
    }

    private sealed class PersistedRouteDto
    {
        public string SpiderId { get; set; } = string.Empty;
        public string PackageId { get; set; } = string.Empty;
        public string Version { get; set; } = string.Empty;
        public string ContentHash { get; set; } = string.Empty;
        public long RouteRevision { get; set; }
        public DateTimeOffset ActivatedAtUtc { get; set; }
    }

    private sealed class PersistedRunPinDto
    {
        public string RunId { get; set; } = string.Empty;
        public string PackageId { get; set; } = string.Empty;
        public string Version { get; set; } = string.Empty;
        public string ContentHash { get; set; } = string.Empty;
        public PluginPinStatus Status { get; set; }
        public DateTimeOffset PinnedAtUtc { get; set; }
        public DateTimeOffset UpdatedAtUtc { get; set; }
    }
}
