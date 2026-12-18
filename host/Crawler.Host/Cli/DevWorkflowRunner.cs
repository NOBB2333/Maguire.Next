using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Runtime.Observability;
using Crawler.Sdk.Client;

namespace Crawler.Host.Cli;

/// <summary>
/// Per-phase timing and diagnostic outcome of one D07 incremental <c>crawler dev</c> build-pack-sync-load cycle (Design 07 §2–§3).
/// </summary>
public sealed record DevSyncCycleResult(
    bool Succeeded,
    bool BuildSucceeded,
    bool UploadSucceeded,
    string SessionId,
    string? DevVersion,
    string? ContentHash,
    double BuildMs,
    double PackMs,
    double SyncMs,
    double LoadMs,
    double TotalMs,
    string? CompilerDiagnostics,
    string? ErrorMessage,
    bool PreviousVersionPreserved,
    RemoteDevInvokeResult? InvokeResult = null);

/// <summary>
/// Options controlling <see cref="DevWorkflowRunner"/> incremental build, staging, sync, and optional invoke steps.
/// </summary>
public sealed class DevWorkflowOptions
{
    /// <summary>Gets or sets the path to a Spider project directory or <c>.csproj</c> file.</summary>
    public required string ProjectPath { get; init; }

    /// <summary>Gets or sets the target <c>Crawler.Host</c> HTTP base URI.</summary>
    public required Uri Endpoint { get; init; }

    /// <summary>Gets or sets the optional Bearer/API token (never logged or returned in outputs).</summary>
    public string? BearerToken { get; init; }

    /// <summary>Gets or sets an optional existing development session ID to reuse.</summary>
    public string? SessionId { get; init; }

    /// <summary>Gets or sets the MSBuild configuration (default <c>Debug</c> for fast inner-loop compilation with PDBs).</summary>
    public string Configuration { get; init; } = "Debug";

    /// <summary>Gets or sets an optional Spider ID to invoke immediately after sync.</summary>
    public string? InvokeSpiderId { get; init; }

    /// <summary>Gets or sets an optional Operation name to invoke immediately after sync.</summary>
    public string? InvokeOperationName { get; init; }

    /// <summary>Gets or sets optional raw JSON input payload for the post-sync invoke.</summary>
    public string? InvokeInputJson { get; init; }

    /// <summary>Gets or sets the watch debounce duration (default 200ms).</summary>
    public TimeSpan WatchDebounce { get; init; } = TimeSpan.FromMilliseconds(200);
}

/// <summary>
/// Implements Crawler V7's D07 incremental local-to-host development inner loop (Design 07 §2–§3):
/// incremental <c>dotnet build</c> (with <c>--no-restore</c> when assets are already restored) -> deterministic
/// <c>.spider</c> packaging with PDB -> HTTP upload to isolated <c>/v1/dev/sessions/{id}/packages</c> ->
/// structured per-phase timings (<c>buildMs</c>, <c>packMs</c>, <c>syncMs</c>, <c>loadMs</c>).
/// Compilation or validation errors return raw compiler diagnostics while strictly preserving the previous live dev version.
/// </summary>
public sealed class DevWorkflowRunner
{
    private readonly DevWorkflowOptions _options;
    private readonly string _csprojPath;
    private readonly string _projectDirectory;
    private string? _cachedTargetDir;

    /// <summary>Initializes a <see cref="DevWorkflowRunner"/>.</summary>
    public DevWorkflowRunner(DevWorkflowOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;

        var full = Path.GetFullPath(options.ProjectPath);
        if (File.Exists(full) && full.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase))
        {
            _csprojPath = full;
            _projectDirectory = Path.GetDirectoryName(full)!;
        }
        else if (Directory.Exists(full))
        {
            var csprojs = Directory.GetFiles(full, "*.csproj", SearchOption.TopDirectoryOnly);
            if (csprojs.Length != 1)
            {
                throw new InvalidOperationException(
                    $"Expected exactly 1 .csproj file in '{full}', found {csprojs.Length}.");
            }

            _csprojPath = csprojs[0];
            _projectDirectory = full;
        }
        else
        {
            throw new DirectoryNotFoundException($"Spider project path '{full}' does not exist.");
        }
    }

    /// <summary>Gets the resolved <c>.csproj</c> path.</summary>
    public string CsprojPath => _csprojPath;

    /// <summary>Gets the resolved project root directory.</summary>
    public string ProjectDirectory => _projectDirectory;

    /// <summary>
    /// Ensures a development session exists on the target Host (creating one if <see cref="DevWorkflowOptions.SessionId"/> was omitted).
    /// </summary>
    public async ValueTask<string> EnsureSessionAsync(CrawlerRemoteHttpClient client, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        if (!string.IsNullOrWhiteSpace(_options.SessionId))
        {
            return _options.SessionId.Trim();
        }

        var created = await client.CreateDevSessionAsync(
            developerId: Environment.UserName,
            requestedSessionId: null,
            ttlMinutes: 120,
            ct: ct).ConfigureAwait(false);
        return created.SessionId;
    }

    /// <summary>
    /// Executes a single incremental build -> pack -> sync -> load (and optional invoke) cycle with separated timing metrics.
    /// </summary>
    public async ValueTask<DevSyncCycleResult> RunSyncCycleAsync(
        CrawlerRemoteHttpClient client,
        string sessionId,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);

        var totalSw = Stopwatch.StartNew();

        // 1. Incremental MSBuild compilation: only pass --no-restore when project.assets.json is strictly up-to-date
        //    with .csproj and directory build/package props, with automatic fallback retry on NETSDK1004/NETSDK1064 (WP09-13).
        var buildSw = Stopwatch.StartNew();
        var assetsFile = Path.Combine(_projectDirectory, "obj", "project.assets.json");
        var canSkipRestore = CanSkipRestore(assetsFile);

        var (buildCode, buildStdout, buildStderr) = await RunBuildAttemptAsync(noRestore: canSkipRestore, ct)
            .ConfigureAwait(false);
        if (buildCode != 0 && canSkipRestore && IsRestoreRequiredDiagnostic(buildStdout, buildStderr))
        {
            // Automatic fallback retry WITH restore when package graph changed out-of-band.
            (buildCode, buildStdout, buildStderr) = await RunBuildAttemptAsync(noRestore: false, ct)
                .ConfigureAwait(false);
        }

        buildSw.Stop();

        if (buildCode != 0)
        {
            totalSw.Stop();
            var rawDiagnostics = string.IsNullOrWhiteSpace(buildStderr)
                ? buildStdout.Trim()
                : $"{buildStdout.Trim()}\n{buildStderr.Trim()}".Trim();
            var sanitizedDiagnostics = SanitizeMultilineDiagnostics(rawDiagnostics);
            return new DevSyncCycleResult(
                Succeeded: false,
                BuildSucceeded: false,
                UploadSucceeded: false,
                SessionId: sessionId,
                DevVersion: null,
                ContentHash: null,
                BuildMs: Math.Round(buildSw.Elapsed.TotalMilliseconds, 3),
                PackMs: 0,
                SyncMs: 0,
                LoadMs: 0,
                TotalMs: Math.Round(totalSw.Elapsed.TotalMilliseconds, 3),
                CompilerDiagnostics: sanitizedDiagnostics,
                ErrorMessage: "Compilation failed; previous working dev version preserved.",
                PreviousVersionPreserved: true);
        }

        var outputDir = await ResolveTargetDirAsync(ct).ConfigureAwait(false);

        // 2. Deterministic .spider ZIP packing (includes DLL, PDB, deps.json, spider.json, schemas).
        var packSw = Stopwatch.StartNew();
        var tempPackDir = Path.Combine(Path.GetTempPath(), $"crawler-dev-pack-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempPackDir);
        string archivePath;
        try
        {
            var packer = new SpiderPackagePacker(new PluginPackagingOptions());
            var artifact = await packer.PackDirectoryAsync(outputDir, tempPackDir, ct).ConfigureAwait(false);
            archivePath = artifact.ArchivePath;
            packSw.Stop();

            // 3. Upload archive to Host isolated dev session endpoint (sync + server load).
            var syncSw = Stopwatch.StartNew();
            var uploadResult = await client.UploadDevPackageArchiveAsync(sessionId, archivePath, ct)
                .ConfigureAwait(false);
            syncSw.Stop();

            var loadMs = uploadResult.LoadMs;
            var networkSyncMs = Math.Max(0, syncSw.Elapsed.TotalMilliseconds - loadMs);

            if (!uploadResult.Succeeded)
            {
                totalSw.Stop();
                return new DevSyncCycleResult(
                    Succeeded: false,
                    BuildSucceeded: true,
                    UploadSucceeded: false,
                    SessionId: sessionId,
                    DevVersion: uploadResult.Version,
                    ContentHash: uploadResult.ContentHash,
                    BuildMs: Math.Round(buildSw.Elapsed.TotalMilliseconds, 3),
                    PackMs: Math.Round(packSw.Elapsed.TotalMilliseconds, 3),
                    SyncMs: Math.Round(networkSyncMs, 3),
                    LoadMs: Math.Round(loadMs, 3),
                    TotalMs: Math.Round(totalSw.Elapsed.TotalMilliseconds, 3),
                    CompilerDiagnostics: null,
                    ErrorMessage: uploadResult.ErrorMessage ?? "Remote dev package load failed; previous version preserved.",
                    PreviousVersionPreserved: true);
            }

            RemoteDevInvokeResult? invokeResult = null;
            if (!string.IsNullOrWhiteSpace(_options.InvokeSpiderId) &&
                !string.IsNullOrWhiteSpace(_options.InvokeOperationName))
            {
                object? inputObj = null;
                if (!string.IsNullOrWhiteSpace(_options.InvokeInputJson))
                {
                    using var doc = JsonDocument.Parse(_options.InvokeInputJson);
                    inputObj = doc.RootElement.Clone();
                }

                invokeResult = await client.InvokeDevSessionAsync(
                    sessionId,
                    _options.InvokeSpiderId,
                    _options.InvokeOperationName,
                    inputObj,
                    ct).ConfigureAwait(false);
            }

            totalSw.Stop();
            return new DevSyncCycleResult(
                Succeeded: true,
                BuildSucceeded: true,
                UploadSucceeded: true,
                SessionId: sessionId,
                DevVersion: uploadResult.Version,
                ContentHash: uploadResult.ContentHash,
                BuildMs: Math.Round(buildSw.Elapsed.TotalMilliseconds, 3),
                PackMs: Math.Round(packSw.Elapsed.TotalMilliseconds, 3),
                SyncMs: Math.Round(networkSyncMs, 3),
                LoadMs: Math.Round(loadMs, 3),
                TotalMs: Math.Round(totalSw.Elapsed.TotalMilliseconds, 3),
                CompilerDiagnostics: null,
                ErrorMessage: null,
                PreviousVersionPreserved: false,
                InvokeResult: invokeResult);
        }
        finally
        {
            TryDeleteDirectory(tempPackDir);
        }
    }

    /// <summary>
    /// Runs an initial sync cycle and then watches <c>.cs</c>, <c>.csproj</c>, and <c>spider.json</c> changes
    /// with debounced coalescing until <paramref name="ct"/> is cancelled.
    /// </summary>
    public async Task WatchAsync(
        CrawlerRemoteHttpClient client,
        string sessionId,
        Action<DevSyncCycleResult> onCycleCompleted,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(onCycleCompleted);

        var initial = await RunSyncCycleAsync(client, sessionId, ct).ConfigureAwait(false);
        onCycleCompleted(initial);

        var changeSignal = new SemaphoreSlim(0, 1);
        void NotifyChange(object sender, FileSystemEventArgs e)
        {
            if (IsWatchedSourceFile(e.FullPath) && changeSignal.CurrentCount == 0)
            {
                try
                {
                    changeSignal.Release();
                }
                catch (SemaphoreFullException)
                {
                    // Coalesced.
                }
                catch (ObjectDisposedException)
                {
                    // Shutting down.
                }
            }
        }

        using var watcher = new FileSystemWatcher(_projectDirectory)
        {
            IncludeSubdirectories = true,
            NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.FileName | NotifyFilters.Size,
            EnableRaisingEvents = true,
        };
        watcher.Changed += NotifyChange;
        watcher.Created += NotifyChange;
        watcher.Renamed += NotifyChange;
        watcher.Deleted += NotifyChange;

        try
        {
            while (!ct.IsCancellationRequested)
            {
                await changeSignal.WaitAsync(ct).ConfigureAwait(false);
                // Debounce rapid IDE saves.
                await Task.Delay(_options.WatchDebounce, ct).ConfigureAwait(false);
                while (changeSignal.CurrentCount > 0)
                {
                    await changeSignal.WaitAsync(0, ct).ConfigureAwait(false);
                }

                var cycle = await RunSyncCycleAsync(client, sessionId, ct).ConfigureAwait(false);
                onCycleCompleted(cycle);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Clean stop.
        }
        finally
        {
            watcher.EnableRaisingEvents = false;
            changeSignal.Dispose();
        }
    }

    private bool IsWatchedSourceFile(string fullPath)
    {
        if (string.IsNullOrWhiteSpace(fullPath))
        {
            return false;
        }

        var normalized = fullPath.Replace('\\', '/');
        if (normalized.Contains("/bin/", StringComparison.OrdinalIgnoreCase) ||
            normalized.Contains("/obj/", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return normalized.EndsWith(".cs", StringComparison.OrdinalIgnoreCase) ||
               normalized.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase) ||
               normalized.EndsWith("spider.json", StringComparison.OrdinalIgnoreCase);
    }

    private Task<(int ExitCode, string Stdout, string Stderr)> RunBuildAttemptAsync(bool noRestore, CancellationToken ct)
    {
        var buildArgs = new List<string>
        {
            "build",
            _csprojPath,
            "-c",
            _options.Configuration,
            "-v",
            "minimal",
            "--nologo",
            "--disable-build-servers",
            "-p:UseSharedCompilation=false",
        };
        if (noRestore)
        {
            buildArgs.Add("--no-restore");
        }

        return RunDotnetAsync([.. buildArgs], TimeSpan.FromMinutes(3), ct);
    }

    private bool CanSkipRestore(string assetsFile)
    {
        if (!File.Exists(assetsFile))
        {
            return false;
        }

        var assetsTime = File.GetLastWriteTimeUtc(assetsFile);
        if (File.Exists(_csprojPath) && File.GetLastWriteTimeUtc(_csprojPath) > assetsTime)
        {
            return false;
        }

        var dir = new DirectoryInfo(_projectDirectory);
        while (dir is not null)
        {
            foreach (var propFileName in new[] { "Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props" })
            {
                var candidate = Path.Combine(dir.FullName, propFileName);
                if (File.Exists(candidate) && File.GetLastWriteTimeUtc(candidate) > assetsTime)
                {
                    return false;
                }
            }

            dir = dir.Parent;
        }

        return true;
    }

    private static bool IsRestoreRequiredDiagnostic(string stdout, string stderr) =>
        stdout.Contains("NETSDK1004", StringComparison.OrdinalIgnoreCase) ||
        stdout.Contains("NETSDK1064", StringComparison.OrdinalIgnoreCase) ||
        stderr.Contains("NETSDK1004", StringComparison.OrdinalIgnoreCase) ||
        stderr.Contains("NETSDK1064", StringComparison.OrdinalIgnoreCase);

    private static string SanitizeMultilineDiagnostics(string rawDiagnostics)
    {
        if (string.IsNullOrWhiteSpace(rawDiagnostics))
        {
            return string.Empty;
        }

        var lines = rawDiagnostics.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        var sb = new StringBuilder(Math.Min(rawDiagnostics.Length, 16_384));
        for (var i = 0; i < lines.Length && sb.Length < 16_384; i++)
        {
            if (i > 0)
            {
                sb.Append('\n');
            }

            sb.Append(SensitiveDataRedactor.SanitizeInlineText(lines[i], 1024));
        }

        return sb.ToString();
    }

    private async ValueTask<string> ResolveTargetDirAsync(CancellationToken ct)
    {
        if (!string.IsNullOrWhiteSpace(_cachedTargetDir) && Directory.Exists(_cachedTargetDir))
        {
            return _cachedTargetDir;
        }

        // Query authoritative MSBuild TargetDir FIRST (and cache it) so custom OutputPath/TargetFramework projects work cleanly (WP09-13).
        var (code, stdout, _) = await RunDotnetAsync(
            ["msbuild", _csprojPath, $"-p:Configuration={_options.Configuration}", "-getProperty:TargetDir", "--nologo", "--disable-build-servers"],
            TimeSpan.FromSeconds(30),
            ct).ConfigureAwait(false);
        if (code == 0)
        {
            var resolved = stdout.Trim().TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            if (!string.IsNullOrWhiteSpace(resolved) && Directory.Exists(resolved))
            {
                _cachedTargetDir = resolved;
                return resolved;
            }
        }

        var standardDir = Path.Combine(_projectDirectory, "bin", _options.Configuration, "net11.0");
        if (Directory.Exists(standardDir))
        {
            _cachedTargetDir = standardDir;
            return standardDir;
        }

        throw new DirectoryNotFoundException($"Could not locate build output directory for '{_csprojPath}'.");
    }

    private static async Task<(int ExitCode, string Stdout, string Stderr)> RunDotnetAsync(
        string[] args,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var startInfo = new ProcessStartInfo(ResolveDotnetExe())
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        foreach (var arg in args)
        {
            startInfo.ArgumentList.Add(arg);
        }

        using var proc = Process.Start(startInfo)
            ?? throw new InvalidOperationException("Failed to launch dotnet CLI process.");

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(timeout);

        var stdoutTask = proc.StandardOutput.ReadToEndAsync(CancellationToken.None);
        var stderrTask = proc.StandardError.ReadToEndAsync(CancellationToken.None);

        try
        {
            await proc.WaitForExitAsync(timeoutCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            try
            {
                if (!proc.HasExited)
                {
                    proc.Kill(entireProcessTree: true);
                }
            }
            catch
            {
                // Ignore already exited.
            }

            if (ct.IsCancellationRequested)
            {
                throw;
            }

            return (-1, string.Empty, $"dotnet build timed out after {timeout.TotalSeconds:F0}s.");
        }

        return (proc.ExitCode, await stdoutTask.ConfigureAwait(false), await stderrTask.ConfigureAwait(false));
    }

    private static string ResolveDotnetExe()
    {
        var exeName = OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet";
        var dotnetRoot = Environment.GetEnvironmentVariable("DOTNET_ROOT");
        if (!string.IsNullOrWhiteSpace(dotnetRoot))
        {
            var candidate = Path.Combine(dotnetRoot, exeName);
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }

        if (!string.IsNullOrWhiteSpace(Environment.ProcessPath) &&
            string.Equals(Path.GetFileName(Environment.ProcessPath), exeName, StringComparison.OrdinalIgnoreCase))
        {
            return Environment.ProcessPath;
        }

        return "dotnet";
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
            // Best-effort cleanup of temp staging folder.
        }
    }
}
