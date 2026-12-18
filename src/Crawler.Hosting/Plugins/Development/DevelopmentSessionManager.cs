using System.Globalization;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;

namespace Crawler.Hosting.Plugins.Development;

/// <summary>
/// Configuration options governing isolated development sessions (<c>dev.&lt;session&gt;.&lt;seq&gt;</c>) (Design 07 §2).
/// </summary>
public sealed class DevelopmentSessionOptions
{
    /// <summary>Gets or sets the default session lifetime before automatic expiration.</summary>
    public TimeSpan DefaultTtl { get; set; } = TimeSpan.FromHours(2);

    /// <summary>Gets or sets the maximum number of concurrent active development sessions.</summary>
    public int MaxActiveSessions { get; set; } = 64;

    /// <summary>
    /// Gets or sets the root directory hosting isolated per-session temporary test workspaces.
    /// When null, defaults to <c>{StoreRootPath}/dev-workspaces</c>.
    /// </summary>
    public string? WorkspaceRootPath { get; set; }

    /// <summary>Validates option invariants.</summary>
    public void Validate()
    {
        if (DefaultTtl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(DefaultTtl), DefaultTtl, "DefaultTtl must be positive.");
        }

        if (MaxActiveSessions <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxActiveSessions), MaxActiveSessions, "MaxActiveSessions must be positive.");
        }
    }
}

/// <summary>
/// Immutable snapshot of an isolated Spider development session (Design 07 §2).
/// </summary>
public sealed record DevelopmentSession(
    string SessionId,
    string DeveloperId,
    string WorkspaceDirectory,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset ExpiresAtUtc,
    int SequenceNumber,
    PackageVersionKey? ActiveDevVersion,
    IReadOnlyList<PackageVersionKey> InstalledDevVersions,
    bool IsExpired,
    string TenantId = "default");

/// <summary>
/// Manages isolated development sessions (<c>dev.&lt;sessionId&gt;.&lt;seq&gt;</c>), per-session workspaces,
/// TTL expiration, disk artifact cleanup under <c>dev-packages/</c>, and an isolated collectible ALC loader
/// completely decoupled from the formal plugin registry so development builds can NEVER pollute formal default routes
/// or formal production runs (Design 05 §1, Design 07 §2, OC-10).
/// </summary>
public sealed partial class DevelopmentSessionManager : IDisposable
{
    private readonly SpiderPackageStagingInstaller _installer;
    private readonly CollectibleAlcPluginLoader _devLoader;
    private readonly DevelopmentSessionOptions _options;
    private readonly string _workspaceRoot;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Dictionary<string, MutableDevSession> _sessions = new(StringComparer.Ordinal);
    private readonly Dictionary<PackageVersionKey, string> _failedDevUnloads = new();

    [GeneratedRegex(@"^[A-Za-z0-9_-]{1,64}$", RegexOptions.CultureInvariant)]
    private static partial Regex SessionIdPattern();

    /// <summary>
    /// Initializes a <see cref="DevelopmentSessionManager"/> with its own isolated dev plugin loader.
    /// </summary>
    public DevelopmentSessionManager(
        SpiderPackageStagingInstaller installer,
        DevelopmentSessionOptions? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(installer);

        _installer = installer;
        _options = options ?? new DevelopmentSessionOptions();
        _options.Validate();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _devLoader = new CollectibleAlcPluginLoader(installer.Options, _timeProvider);
        _workspaceRoot = string.IsNullOrWhiteSpace(_options.WorkspaceRootPath)
            ? Path.Combine(installer.Options.ResolvedStoreRootPath, "dev-workspaces")
            : Path.GetFullPath(_options.WorkspaceRootPath);
    }

    /// <summary>
    /// Gets the list of development package version keys whose ALC unload previously failed and await retry/cleanup.
    /// </summary>
    public async ValueTask<IReadOnlyList<PackageVersionKey>> ListFailedDevUnloadsAsync(CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            return _failedDevUnloads.Keys.ToArray();
        }
        finally
        {
            _gate.Release();
        }
    }

    internal SpiderPackageStagingInstaller Installer => _installer;

    /// <summary>
    /// Creates a new isolated <see cref="DevelopmentSession"/> with its own workspace directory, immutable owner tenant, and TTL.
    /// </summary>
    public async ValueTask<DevelopmentSession> CreateSessionAsync(
        string developerId,
        TimeSpan? ttl = null,
        string? requestedSessionId = null,
        CancellationToken ct = default,
        string tenantId = "default")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(developerId);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);

        var effectiveTtl = ttl ?? _options.DefaultTtl;
        if (effectiveTtl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ttl), effectiveTtl, "Session TTL must be positive.");
        }

        var sessionId = string.IsNullOrWhiteSpace(requestedSessionId)
            ? $"s{Guid.NewGuid():N}"[..17]
            : requestedSessionId.Trim();

        if (!SessionIdPattern().IsMatch(sessionId) || SpiderManifestValidator.IsWindowsReservedDeviceName(sessionId))
        {
            throw new ArgumentException(
                $"SessionId '{sessionId}' must match [A-Za-z0-9_-]{{1,64}} and must not be a reserved device name.",
                nameof(requestedSessionId));
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            var activeCount = _sessions.Values.Count(s => s.ExpiresAtUtc > now);
            if (activeCount >= _options.MaxActiveSessions)
            {
                throw new InvalidOperationException(
                    $"Maximum concurrent active development sessions ({_options.MaxActiveSessions}) reached.");
            }

            if (_sessions.ContainsKey(sessionId))
            {
                throw new InvalidOperationException($"Development session '{sessionId}' already exists.");
            }

            var workspaceDir = Path.Combine(_workspaceRoot, sessionId);
            Directory.CreateDirectory(workspaceDir);

            var session = new MutableDevSession(
                sessionId,
                developerId.Trim(),
                workspaceDir,
                now,
                now.Add(effectiveTtl),
                tenantId.Trim());
            _sessions[sessionId] = session;

            return session.ToSnapshot(now);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Allocates the next monotonic isolated development version identifier (<c>dev.&lt;sessionId&gt;.&lt;seq&gt;</c>).
    /// </summary>
    public async ValueTask<string> AllocateNextDevVersionAsync(string sessionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            var session = GetValidNonExpiredSessionLocked(sessionId, now);
            session.SequenceNumber++;
            return string.Create(CultureInfo.InvariantCulture, $"dev.{session.SessionId}.{session.SequenceNumber}");
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Stages, validates, and loads an isolated development package (<c>dev.&lt;sessionId&gt;.&lt;seq&gt;</c>)
    /// into this session's isolated ALC without mutating formal registry routes.
    /// Rolls back the loaded ALC and artifact if the session expires or closes concurrently (OC-10).
    /// </summary>
    public async ValueTask<PluginLoadResult> InstallAndLoadDevPackageAsync(
        string sessionId,
        string sourcePath,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            _ = GetValidNonExpiredSessionLocked(sessionId, now);
        }
        finally
        {
            _gate.Release();
        }

        var installed = await _installer.InstallAsync(sourcePath, ct).ConfigureAwait(false);
        if (!installed.IsDevelopmentPackage)
        {
            throw new InvalidOperationException(
                $"Development sessions only accept development versions ('dev.{sessionId}.<seq>'); received formal version '{installed.VersionKey}'.");
        }

        var expectedPrefix = $"dev.{sessionId}.";
        if (!installed.VersionKey.Version.StartsWith(expectedPrefix, StringComparison.Ordinal))
        {
            if (!installed.WasAlreadyInstalled)
            {
                SpiderPackageStagingInstaller.TryDeleteDirectory(installed.InstalledDirectory);
            }

            throw new InvalidOperationException(
                $"Development package version '{installed.VersionKey.Version}' does not belong to session '{sessionId}' (expected prefix '{expectedPrefix}').");
        }

        var loadResult = await _devLoader.LoadAsync(
            installed.InstalledDirectory,
            installed.Manifest,
            installed.VersionKey,
            ct).ConfigureAwait(false);

        if (!loadResult.Succeeded)
        {
            return loadResult;
        }

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            if (!_sessions.TryGetValue(sessionId, out var session) || session.ExpiresAtUtc <= now)
            {
                // Session expired or closed concurrently during staging/load: roll back freshly loaded ALC cleanly!
                var rollbackResult = await _devLoader.UnloadAsync(installed.VersionKey, CancellationToken.None)
                    .ConfigureAwait(false);
                if (rollbackResult.Succeeded)
                {
                    if (!installed.WasAlreadyInstalled)
                    {
                        SpiderPackageStagingInstaller.TryDeleteDirectory(installed.InstalledDirectory);
                    }
                }
                else
                {
                    _failedDevUnloads[installed.VersionKey] = installed.InstalledDirectory;
                }

                throw new InvalidOperationException(
                    $"Development session '{sessionId}' expired or was closed while installing '{installed.VersionKey}'.");
            }

            session.InstalledArtifacts[installed.VersionKey] = installed.InstalledDirectory;
            session.ActiveVersion = installed.VersionKey;
            return loadResult;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Acquires an execution lease against the active development version of <paramref name="sessionId"/>.
    /// </summary>
    public async ValueTask<PluginExecutionLease?> TryAcquireDevExecutionLeaseAsync(
        string sessionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            if (!_sessions.TryGetValue(sessionId, out var session) ||
                session.ExpiresAtUtc <= now ||
                session.ActiveVersion is null)
            {
                return null;
            }

            return _devLoader.TryAcquireExecutionLease(session.ActiveVersion, out var lease) ? lease : null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Gets a development session snapshot by ID, or <see langword="null"/> if not found.
    /// </summary>
    public async ValueTask<DevelopmentSession?> GetSessionAsync(string sessionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            return _sessions.TryGetValue(sessionId, out var session) ? session.ToSnapshot(now) : null;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Lists registered development sessions.
    /// </summary>
    public async ValueTask<IReadOnlyList<DevelopmentSession>> ListSessionsAsync(
        bool includeExpired = false,
        CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            return _sessions.Values
                .Where(s => includeExpired || s.ExpiresAtUtc > now)
                .OrderBy(static s => s.SessionId, StringComparer.Ordinal)
                .Select(s => s.ToSnapshot(now))
                .ToArray();
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Expires and cleans up all sessions whose TTL has elapsed, unloading their dev ALCs,
    /// deleting confirmed unloaded <c>dev-packages/</c> artifacts on disk, and removing isolated workspaces.
    /// Retains any version whose ALC fails cooperative unload in <see cref="ListFailedDevUnloadsAsync"/> for retry.
    /// </summary>
    public async ValueTask<IReadOnlyList<string>> ExpireStaleSessionsAsync(CancellationToken ct = default)
    {
        var expiredIds = new List<string>();
        var artifactsToUnload = new List<(PackageVersionKey Key, string ArtifactDir)>();
        var dirsToDelete = new List<string>();

        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var now = _timeProvider.GetUtcNow();
            foreach (var (id, session) in _sessions)
            {
                if (session.ExpiresAtUtc <= now)
                {
                    expiredIds.Add(id);
                    foreach (var kv in session.InstalledArtifacts)
                    {
                        artifactsToUnload.Add((kv.Key, kv.Value));
                    }

                    dirsToDelete.Add(session.WorkspaceDirectory);
                }
            }

            foreach (var id in expiredIds)
            {
                _sessions.Remove(id);
            }
        }
        finally
        {
            _gate.Release();
        }

        await UnloadAndCleanupDevArtifactsAsync(artifactsToUnload, ct).ConfigureAwait(false);

        foreach (var dir in dirsToDelete)
        {
            SpiderPackageStagingInstaller.TryDeleteDirectory(dir);
        }

        return expiredIds;
    }

    /// <summary>
    /// Explicitly closes a development session, unloading all its dev ALCs, cleaning up confirmed unloaded
    /// <c>dev-packages/</c> artifacts, and removing its isolated workspace.
    /// </summary>
    public async ValueTask CloseSessionAsync(string sessionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);

        MutableDevSession? removed;
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            _sessions.Remove(sessionId, out removed);
        }
        finally
        {
            _gate.Release();
        }

        if (removed is null)
        {
            return;
        }

        var artifacts = removed.InstalledArtifacts.Select(static kv => (kv.Key, kv.Value)).ToList();
        await UnloadAndCleanupDevArtifactsAsync(artifacts, ct).ConfigureAwait(false);
        SpiderPackageStagingInstaller.TryDeleteDirectory(removed.WorkspaceDirectory);
    }

    /// <summary>
    /// Retries cooperative unload and disk cleanup for any previously failed development package unloads.
    /// </summary>
    public async ValueTask<int> RetryFailedDevUnloadsAsync(CancellationToken ct = default)
    {
        List<(PackageVersionKey Key, string ArtifactDir)> pending;
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            pending = _failedDevUnloads.Select(static kv => (kv.Key, kv.Value)).ToList();
        }
        finally
        {
            _gate.Release();
        }

        var reclaimed = 0;
        foreach (var (key, artifactDir) in pending)
        {
            var result = await _devLoader.UnloadAsync(key, ct).ConfigureAwait(false);
            if (result.Succeeded)
            {
                await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                try
                {
                    _failedDevUnloads.Remove(key);
                }
                finally
                {
                    _gate.Release();
                }

                DeleteDevArtifactAndEmptyParents(artifactDir);
                reclaimed++;
            }
        }

        return reclaimed;
    }

    /// <summary>
    /// Disposes synchronization resources held by this session manager.
    /// </summary>
    public void Dispose() => _gate.Dispose();

    private async ValueTask UnloadAndCleanupDevArtifactsAsync(
        List<(PackageVersionKey Key, string ArtifactDir)> artifacts,
        CancellationToken ct)
    {
        foreach (var (versionKey, artifactDir) in artifacts)
        {
            var result = await _devLoader.UnloadAsync(versionKey, ct).ConfigureAwait(false);
            if (result.Succeeded)
            {
                await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                try
                {
                    _failedDevUnloads.Remove(versionKey);
                }
                finally
                {
                    _gate.Release();
                }

                DeleteDevArtifactAndEmptyParents(artifactDir);
            }
            else
            {
                await _gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                try
                {
                    _failedDevUnloads[versionKey] = artifactDir;
                }
                finally
                {
                    _gate.Release();
                }
            }
        }
    }

    private void DeleteDevArtifactAndEmptyParents(string artifactDir)
    {
        if (!SpiderManifestValidator.IsPathStrictlyContainedIn(_installer.Options.DevPackagesDirectory, artifactDir))
        {
            return;
        }

        SpiderPackageStagingInstaller.TryDeleteDirectory(artifactDir);

        // Clean empty version/package parent directories up to dev-packages root.
        var parent = Path.GetDirectoryName(artifactDir);
        while (!string.IsNullOrWhiteSpace(parent) &&
               SpiderManifestValidator.IsPathStrictlyContainedIn(_installer.Options.DevPackagesDirectory, parent))
        {
            try
            {
                if (Directory.Exists(parent) && !Directory.EnumerateFileSystemEntries(parent).Any())
                {
                    Directory.Delete(parent);
                    parent = Path.GetDirectoryName(parent);
                    continue;
                }
            }
            catch (IOException)
            {
                // Best-effort parent pruning.
            }
            catch (UnauthorizedAccessException)
            {
                // Best-effort parent pruning.
            }

            break;
        }
    }

    private MutableDevSession GetValidNonExpiredSessionLocked(string sessionId, DateTimeOffset now)
    {
        if (!_sessions.TryGetValue(sessionId, out var session))
        {
            throw new KeyNotFoundException($"Development session '{sessionId}' does not exist.");
        }

        if (session.ExpiresAtUtc <= now)
        {
            throw new InvalidOperationException($"Development session '{sessionId}' has expired at {session.ExpiresAtUtc:O}.");
        }

        return session;
    }

    /// <summary>
    /// Closes and unloads ALL active development sessions (used during graceful host shutdown, WP09-14).
    /// </summary>
    public async ValueTask CloseAllSessionsAsync(CancellationToken ct = default)
    {
        string[] ids;
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ids = [.. _sessions.Keys];
        }
        finally
        {
            _gate.Release();
        }

        foreach (var id in ids)
        {
            await CloseSessionAsync(id, ct).ConfigureAwait(false);
        }
    }

    private sealed class MutableDevSession(
        string sessionId,
        string developerId,
        string workspaceDirectory,
        DateTimeOffset createdAtUtc,
        DateTimeOffset expiresAtUtc,
        string tenantId)
    {
        public string SessionId { get; } = sessionId;
        public string DeveloperId { get; } = developerId;
        public string WorkspaceDirectory { get; } = workspaceDirectory;
        public DateTimeOffset CreatedAtUtc { get; } = createdAtUtc;
        public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;
        public string TenantId { get; } = tenantId;
        public int SequenceNumber { get; set; }
        public PackageVersionKey? ActiveVersion { get; set; }
        public Dictionary<PackageVersionKey, string> InstalledArtifacts { get; } = new();

        public DevelopmentSession ToSnapshot(DateTimeOffset now) => new(
            SessionId,
            DeveloperId,
            WorkspaceDirectory,
            CreatedAtUtc,
            ExpiresAtUtc,
            SequenceNumber,
            ActiveVersion,
            InstalledArtifacts.Keys.ToArray(),
            ExpiresAtUtc <= now,
            TenantId);
    }
}
