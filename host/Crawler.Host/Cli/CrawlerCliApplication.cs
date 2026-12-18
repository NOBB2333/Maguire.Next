using System.CommandLine;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Api;
using Crawler.Hosting.Composition;
using Crawler.Hosting.ControlPlane;
using Crawler.Hosting.Logging;
using Crawler.Hosting.Plugins.Development;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Hosting.Plugins.Registry;
using Crawler.Persistence.PostgreSql;
using Crawler.Persistence.Sqlite;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Scheduling.Triggers;
using Crawler.Sdk.Client;
using Crawler.Transport.Http;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;

namespace Crawler.Host.Cli;

/// <summary>
/// <c>System.CommandLine</c> CLI and Host entry point for <c>Crawler.Host</c> (Design 05 §3, TECHNICAL-SPEC.md §13.1).
/// Emits machine-readable JSON payloads and deterministic exit codes (0 = success, 1 = runtime/validation error, 2 = invalid args).
/// </summary>
public static partial class CrawlerCliApplication
{
    private const int MaxPreviewBytes = 4096;
    private static readonly TimeSpan DotnetBuildTimeout = TimeSpan.FromMinutes(5);

    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$", RegexOptions.CultureInvariant)]
    private static partial Regex BuildConfigurationPattern();

    /// <summary>
    /// Parses and executes a <c>Crawler.Host</c> CLI invocation against the provided output writers.
    /// </summary>
    public static async Task<int> RunAsync(
        string[] args,
        TextWriter? stdout = null,
        TextWriter? stderr = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(args);

        var output = stdout ?? Console.Out;
        var errorOutput = stderr ?? Console.Error;

        if (args.Length == 1 && string.Equals(args[0], "--version", StringComparison.Ordinal))
        {
            output.WriteLine(HostAssemblyMarker.AssemblyName);
            return CliJsonOutput.ExitSuccess;
        }

        var rootCommand = BuildRootCommand(output, errorOutput);
        var parseResult = rootCommand.Parse(args);

        if (parseResult.Errors.Count > 0)
        {
            var errorMessages = parseResult.Errors.Select(static e => e.Message).ToArray();
            return CliJsonOutput.WriteError(
                output,
                command: parseResult.CommandResult.Command.Name,
                code: "INVALID_ARGUMENTS",
                message: string.Join("; ", errorMessages),
                exitCode: CliJsonOutput.ExitInvalidArguments,
                details: errorMessages);
        }

        var invocationConfig = new InvocationConfiguration
        {
            Output = output,
            Error = errorOutput,
            EnableDefaultExceptionHandler = false,
        };

        try
        {
            return await parseResult.InvokeAsync(invocationConfig, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return CliJsonOutput.WriteError(
                output,
                command: parseResult.CommandResult.Command.Name,
                code: "CANCELLED",
                message: "Operation was cancelled.",
                exitCode: CliJsonOutput.ExitRuntimeError);
        }
#pragma warning disable CA1031 // Top-level CLI isolation boundary converts unexpected failures into deterministic JSON error envelopes and exit code 1.
        catch (Exception ex)
        {
            return CliJsonOutput.WriteError(
                output,
                command: parseResult.CommandResult.Command.Name,
                code: "UNHANDLED_ERROR",
                message: ex.Message,
                exitCode: CliJsonOutput.ExitRuntimeError);
        }
#pragma warning restore CA1031
    }

    /// <summary>
    /// Options for assembling a full <c>Crawler.Host</c> ASP.NET Core Open Control Plane instance
    /// across <c>api</c>/<c>coordinator</c>/<c>worker</c>/<c>all</c> roles, SQLite/PostgreSQL persistence,
    /// HTTP/1.1 + HTTP/2 (h2c gRPC) listeners, and tenant authentication.
    /// </summary>
    public sealed class ServeHostOptions
    {
        /// <summary>Gets or sets the host role (<c>all</c>, <c>api</c>, <c>coordinator</c>, <c>worker</c>).</summary>
        public string Role { get; set; } = "all";

        /// <summary>Gets or sets the persistence provider (<c>sqlite</c> or <c>postgres</c>).</summary>
        public string Storage { get; set; } = "sqlite";

        /// <summary>Gets or sets the persistence connection string or SQLite DB path.</summary>
        public string? ConnectionString { get; set; }

        /// <summary>Gets or sets the primary HTTP/1.1 (or HTTPS HTTP/1.1+HTTP/2) listener URL(s).</summary>
        public string Urls { get; set; } = "http://127.0.0.1:5080";

        /// <summary>Gets or sets an optional dedicated HTTP/2 (h2c) gRPC listener URL (e.g. <c>http://127.0.0.1:5081</c>).</summary>
        public string? GrpcUrls { get; set; }

        /// <summary>Gets or sets the immutable plugin package store root directory.</summary>
        public string StorePath { get; set; } = Path.Combine(Environment.CurrentDirectory, ".crawler-store");

        /// <summary>Gets or sets an optional directory of Spider packages to auto-install/load/activate on startup.</summary>
        public string? PackagesPath { get; set; }

        /// <summary>Gets or sets configured tenant/operator API tokens.</summary>
        public List<ConfiguredTenantToken> AuthTokens { get; set; } = [];

        /// <summary>Gets or sets whether authentication is enforced (default <see langword="true"/>).</summary>
        public bool EnableAuthentication { get; set; } = true;

        /// <summary>Gets or sets explicit authorized loopback target ports for Spider HTTP requests (local test server only).</summary>
        public List<int> AllowedLoopbackTargetPorts { get; set; } = [];

        /// <summary>Gets or sets explicit authorized loopback ports for Webhook subscription deliveries (local test server only).</summary>
        public List<int> AllowedLoopbackWebhookPorts { get; set; } = [];

        /// <summary>Gets or sets maximum inline result bytes before returning authorized result references.</summary>
        public int InlineResultMaxBytes { get; set; } = 256 * 1024;

        /// <summary>Gets or sets maximum synchronous <c>/invoke</c> wait duration in milliseconds.</summary>
        public int MaxSyncWaitTimeoutMs { get; set; } = 30_000;

        /// <summary>Gets or sets an optional explicit worker identifier.</summary>
        public string? WorkerId { get; set; }

        /// <summary>Gets or sets allowed server-side artifact roots for operator package registration/staging (WP09-03).</summary>
        public List<string> AllowedArtifactRoots { get; set; } = [];

        /// <summary>Gets or sets webhook HMAC-SHA256 secrets keyed by <c>SecretRef</c> (WP09-07).</summary>
        public Dictionary<string, string> WebhookSecrets { get; set; } = new(StringComparer.Ordinal);

        /// <summary>Gets or sets the Frontier task lease duration in milliseconds (default 60s).</summary>
        public int TaskLeaseDurationMs { get; set; } = 60_000;

        /// <summary>Gets or sets a value indicating whether to start worker and trigger background services (default <see langword="true"/>).</summary>
        public bool StartBackgroundServices { get; set; } = true;
    }

    /// <summary>
    /// Builds the configured ASP.NET Core <see cref="WebApplication"/> for <c>crawler serve</c> with
    /// real SQLite WAL persistence, Open Control Plane <c>/v1/*</c>, gRPC, SSE, OpenAPI, native Prometheus <c>/metrics</c>,
    /// and graceful-stopping readiness semantics.
    /// </summary>
    public static WebApplication BuildServeWebApplication(
        string role,
        string urls,
        string storePath,
        Action<WebApplicationBuilder>? configureBuilder = null) =>
        BuildServeWebApplicationAsync(
            new ServeHostOptions
            {
                Role = role,
                Urls = urls,
                StorePath = storePath,
                Storage = "sqlite",
                EnableAuthentication = false,
            },
            configureBuilder,
            CancellationToken.None).AsTask().GetAwaiter().GetResult();

    /// <summary>
    /// Builds the full production <see cref="WebApplication"/> asynchronously for <c>crawler serve</c>
    /// from <see cref="ServeHostOptions"/> without sync-over-async DB migration blocking (WP09-14).
    /// </summary>
    public static async ValueTask<WebApplication> BuildServeWebApplicationAsync(
        ServeHostOptions serveOptions,
        Action<WebApplicationBuilder>? configureBuilder = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(serveOptions);
        ArgumentException.ThrowIfNullOrWhiteSpace(serveOptions.Role);
        ArgumentException.ThrowIfNullOrWhiteSpace(serveOptions.Urls);
        ArgumentException.ThrowIfNullOrWhiteSpace(serveOptions.StorePath);

        var resolvedStore = Path.GetFullPath(serveOptions.StorePath);
        Directory.CreateDirectory(resolvedStore);

        var hostRole = ParseHostRole(serveOptions.Role);
        var storageKind = NormalizeStorageProvider(serveOptions.Storage);

        var builder = WebApplication.CreateBuilder();
        ConfigureKestrelListeners(builder, serveOptions.Urls, serveOptions.GrpcUrls);

        // Configure persistence adapters (SQLite WAL or PostgreSQL 16).
        if (storageKind == "sqlite")
        {
            var dbConn = string.IsNullOrWhiteSpace(serveOptions.ConnectionString)
                ? SqlitePersistenceOptions.FromDatabasePath(Path.Combine(resolvedStore, "crawler-host.db"))
                : BuildSqliteOptions(serveOptions.ConnectionString);

            var frontierStore = new SqliteFrontierStore(dbConn);
            await frontierStore.MigrateAsync(ct).ConfigureAwait(false);

            var controlStore = frontierStore.CreateControlPlaneStore();
            var quotaAuthority = frontierStore.CreateQuotaGrantAuthority();
            var planStore = frontierStore.CreateSchedulePlanStore();
            var clusterStore = frontierStore.CreateClusterStateStore();

            builder.Services.AddSingleton(_ => frontierStore);
            builder.Services.AddSingleton<IFrontierStore>(sp => sp.GetRequiredService<SqliteFrontierStore>());
            builder.Services.AddSingleton<IControlPlaneStore>(controlStore);
            builder.Services.AddSingleton<IQuotaGrantAuthority>(quotaAuthority);
            builder.Services.AddSingleton<ISchedulePlanStore>(planStore);
            builder.Services.AddSingleton<IClusterStateStore>(clusterStore);
            builder.Services.AddSingleton<IClusterCoordinator>(clusterStore);
        }
        else
        {
            if (string.IsNullOrWhiteSpace(serveOptions.ConnectionString))
            {
                throw new ArgumentException("PostgreSQL storage requires --connection or CRAWLER_DB_CONNECTION_STRING.");
            }

            var pgOpts = new PostgresPersistenceOptions { ConnectionString = serveOptions.ConnectionString };
            var frontierStore = new PostgresFrontierStore(pgOpts);
            await frontierStore.MigrateAsync(ct).ConfigureAwait(false);

            var controlStore = frontierStore.CreateControlPlaneStore();
            var quotaAuthority = frontierStore.CreateQuotaGrantAuthority();
            var planStore = frontierStore.CreateSchedulePlanStore();
            var clusterStore = frontierStore.CreateClusterStateStore();

            builder.Services.AddSingleton(_ => frontierStore);
            builder.Services.AddSingleton<IFrontierStore>(sp => sp.GetRequiredService<PostgresFrontierStore>());
            builder.Services.AddSingleton<IControlPlaneStore>(controlStore);
            builder.Services.AddSingleton<IQuotaGrantAuthority>(quotaAuthority);
            builder.Services.AddSingleton<ISchedulePlanStore>(planStore);
            builder.Services.AddSingleton<IClusterStateStore>(clusterStore);
            builder.Services.AddSingleton<IClusterCoordinator>(clusterStore);
        }

        builder.Services.AddCrawlerVerticalSlice(slice =>
        {
            slice.Logging = new CrawlerLoggingOptions
            {
                EnableConsole = false,
            };

            if (serveOptions.AllowedLoopbackTargetPorts.Count > 0)
            {
                slice.HttpTransport = new HttpTransportOptions
                {
                    SsrfPolicy = SsrfPolicy.ForLocalTestServer([.. serveOptions.AllowedLoopbackTargetPorts]),
                };
            }
        });

        builder.Services.AddCrawlerScheduling(sched =>
        {
            sched.TriggerEngine = new CronosTriggerEngineOptions
            {
                CoordinatorId = serveOptions.WorkerId ?? $"coord-{Environment.MachineName.ToLowerInvariant()}",
            };
        });

        builder.Services.AddCrawlerPluginRuntime(p => p.StoreRootPath = resolvedStore);

        var allowedRoots = new List<string>(serveOptions.AllowedArtifactRoots.Count + 1);
        foreach (var root in serveOptions.AllowedArtifactRoots)
        {
            if (!string.IsNullOrWhiteSpace(root))
            {
                allowedRoots.Add(Path.GetFullPath(root));
            }
        }

        if (!string.IsNullOrWhiteSpace(serveOptions.PackagesPath))
        {
            var resolvedPackages = Path.GetFullPath(serveOptions.PackagesPath);
            if (!allowedRoots.Contains(resolvedPackages, StringComparer.OrdinalIgnoreCase))
            {
                allowedRoots.Add(resolvedPackages);
            }
        }

        builder.Services.AddCrawlerOpenControlPlane(
            cp =>
            {
                cp.Role = hostRole;
                cp.StorageProviderName = storageKind;
                cp.EnableAuthentication = serveOptions.EnableAuthentication;
                cp.AuthTokens = [.. serveOptions.AuthTokens];
                cp.AllowedArtifactRoots = allowedRoots;
                cp.WebhookSecrets = new Dictionary<string, string>(serveOptions.WebhookSecrets, StringComparer.Ordinal);
                cp.TaskLeaseDuration = TimeSpan.FromMilliseconds(Math.Max(500, serveOptions.TaskLeaseDurationMs));
                cp.InlineResultMaxBytes = serveOptions.InlineResultMaxBytes;
                cp.MaxSyncWaitTimeout = TimeSpan.FromMilliseconds(Math.Max(100, serveOptions.MaxSyncWaitTimeoutMs));
                cp.DefaultSyncWaitTimeout = TimeSpan.FromMilliseconds(Math.Min(5000, Math.Max(100, serveOptions.MaxSyncWaitTimeoutMs)));
                if (!string.IsNullOrWhiteSpace(serveOptions.WorkerId))
                {
                    cp.WorkerId = serveOptions.WorkerId.Trim();
                }

                if (serveOptions.AllowedLoopbackWebhookPorts.Count > 0)
                {
                    cp.WebhookSsrfPolicy = SsrfPolicy.ForLocalTestServer([.. serveOptions.AllowedLoopbackWebhookPorts]);
                }
            },
            startBackgroundServices: serveOptions.StartBackgroundServices);

        configureBuilder?.Invoke(builder);

        var app = builder.Build();
        _ = app.Services.GetRequiredService<IFrontierStore>();
        app.MapCrawlerControlPlane(additionalReadinessProbe: () => TryProbeStoreWritable(resolvedStore, out _));
        return app;
    }

    /// <summary>Synchronous compatibility wrapper over <see cref="BuildServeWebApplicationAsync"/>.</summary>
    public static WebApplication BuildServeWebApplication(
        ServeHostOptions serveOptions,
        Action<WebApplicationBuilder>? configureBuilder = null) =>
        BuildServeWebApplicationAsync(serveOptions, configureBuilder, CancellationToken.None)
            .AsTask()
            .GetAwaiter()
            .GetResult();

    private static RootCommand BuildRootCommand(TextWriter output, TextWriter errorOutput)
    {
        var root = new RootCommand("Crawler V7 Framework Host & CLI");

        root.Add(BuildNewCommand(output));
        root.Add(BuildPackCommand(output));
        root.Add(BuildInstallCommand(output));
        root.Add(BuildListCommand(output));
        root.Add(BuildActivateCommand(output));
        root.Add(BuildDrainCommand(output));
        root.Add(BuildUnloadCommand(output));
        root.Add(BuildTestCommand(output));
        root.Add(BuildDoctorCommand(output));
        root.Add(BuildServeCommand(output, errorOutput));
        root.Add(BuildRunCommand(output));
        root.Add(BuildStatusCommand(output));
        root.Add(BuildPauseCommand(output));
        root.Add(BuildResumeCommand(output));
        root.Add(BuildCancelCommand(output));
        root.Add(BuildMigrateCommand(output));
        root.Add(BuildWorkerCommand(output));
        root.Add(BuildDevCommand(output));

        return root;
    }

    private static Command BuildNewCommand(TextWriter output)
    {
        var newCmd = new Command("new", "Scaffold new Spider projects.");
        var spiderCmd = new Command("spider", "Generate a standard .NET 11 C# Spider project.");

        var nameArg = new Argument<string>("name") { Description = "Canonical spider project name (e.g., ProductCatalog)." };
        var outputOpt = new Option<string>("--output", "-o")
        {
            Description = "Target output parent directory.",
            DefaultValueFactory = _ => Environment.CurrentDirectory,
        };
        var sdkRootOpt = new Option<string?>("--sdk-root")
        {
            Description = "Optional local Crawler.Framework repository root for ProjectReference generation.",
        };

        spiderCmd.Add(nameArg);
        spiderCmd.Add(outputOpt);
        spiderCmd.Add(sdkRootOpt);

        spiderCmd.SetAction(parseResult =>
        {
            var name = parseResult.GetRequiredValue(nameArg);
            var outDir = parseResult.GetRequiredValue(outputOpt);
            var sdkRoot = parseResult.GetValue(sdkRootOpt);

            try
            {
                var scaffolded = SpiderProjectScaffolder.CreateSpiderProject(name, outDir, sdkRoot);
                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "new spider",
                    projectDirectory = scaffolded.ProjectDirectory,
                    projectFile = scaffolded.ProjectFilePath,
                    spiderSourceFile = scaffolded.SpiderSourceFilePath,
                    manifestFile = scaffolded.ManifestFilePath,
                    configSchemaFile = scaffolded.ConfigSchemaFilePath,
                    sampleFixtureFile = scaffolded.SampleFixtureFilePath,
                    launchSettingsFile = scaffolded.LaunchSettingsFilePath,
                    packageId = scaffolded.PackageId,
                    spiderId = scaffolded.SpiderId,
                    assemblyName = scaffolded.AssemblyName,
                });
            }
            catch (ArgumentException ex)
            {
                return CliJsonOutput.WriteError(
                    output,
                    "new spider",
                    "INVALID_ARGUMENTS",
                    ex.Message,
                    CliJsonOutput.ExitInvalidArguments);
            }
            catch (Exception ex) when (ex is InvalidOperationException or IOException)
            {
                return CliJsonOutput.WriteError(output, "new spider", "SCAFFOLD_FAILED", ex.Message);
            }
        });

        newCmd.Add(spiderCmd);
        return newCmd;
    }

    private static Command BuildPackCommand(TextWriter output)
    {
        var cmd = new Command("pack", "Validate and deterministically pack a Spider project or build output directory into a .spider archive.");

        var projectOpt = new Option<string>("--project", "-p")
        {
            Description = "Path to a Spider .csproj file or compiled build output directory.",
            Required = true,
        };
        var configOpt = new Option<string>("--configuration", "-c")
        {
            Description = "Build configuration when --project points to a .csproj file.",
            DefaultValueFactory = _ => "Release",
        };
        var outputOpt = new Option<string>("--output", "-o")
        {
            Description = "Output directory or explicit .spider file path.",
            DefaultValueFactory = _ => Environment.CurrentDirectory,
        };

        cmd.Add(projectOpt);
        cmd.Add(configOpt);
        cmd.Add(outputOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var projectPath = parseResult.GetRequiredValue(projectOpt);
            var configuration = parseResult.GetRequiredValue(configOpt);
            var outPath = parseResult.GetRequiredValue(outputOpt);

            if (!BuildConfigurationPattern().IsMatch(configuration))
            {
                return CliJsonOutput.WriteError(
                    output,
                    "pack",
                    "INVALID_ARGUMENTS",
                    $"Invalid --configuration '{configuration}'; expected [A-Za-z0-9][A-Za-z0-9_-]{{0,63}}.",
                    CliJsonOutput.ExitInvalidArguments);
            }

            try
            {
                var fullProjectPath = Path.GetFullPath(projectPath);
                string buildOutputDir;

                if (File.Exists(fullProjectPath) && fullProjectPath.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase))
                {
                    var (buildOk, outputDir, diagMessage) = await BuildCsprojAsync(fullProjectPath, configuration, ct)
                        .ConfigureAwait(false);
                    if (!buildOk || string.IsNullOrWhiteSpace(outputDir))
                    {
                        return CliJsonOutput.WriteError(output, "pack", "BUILD_FAILED", diagMessage ?? "dotnet build failed.");
                    }

                    buildOutputDir = outputDir;
                }
                else if (Directory.Exists(fullProjectPath))
                {
                    buildOutputDir = fullProjectPath;
                }
                else
                {
                    return CliJsonOutput.WriteError(
                        output,
                        "pack",
                        "SOURCE_NOT_FOUND",
                        $"Project or build output path '{fullProjectPath}' does not exist.");
                }

                var packer = new SpiderPackagePacker(new PluginPackagingOptions());
                var artifact = await packer.PackDirectoryAsync(buildOutputDir, outPath, ct).ConfigureAwait(false);

                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "pack",
                    archivePath = artifact.ArchivePath,
                    packageId = artifact.VersionKey.PackageId,
                    version = artifact.VersionKey.Version,
                    contentHash = artifact.VersionKey.ContentHash,
                    fileCount = artifact.FileCount,
                    totalBytes = artifact.TotalBytes,
                    spiders = artifact.Manifest.Spiders.Select(static s => new
                    {
                        id = s.Id.Value,
                        operations = s.Operations,
                        handlers = s.Handlers,
                    }),
                });
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or ArgumentException)
            {
                return CliJsonOutput.WriteError(output, "pack", "PACK_FAILED", ex.Message);
            }
        });

        return cmd;
    }

    private static Command BuildInstallCommand(TextWriter output)
    {
        var cmd = new Command("install", "Stage, validate, hash, and atomically install a directory or .spider package.");

        var pathArg = new Argument<string>("path") { Description = "Path to a Spider Package directory or .spider archive." };
        var storeOpt = CreateStoreOption();

        cmd.Add(pathArg);
        cmd.Add(storeOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var sourcePath = parseResult.GetRequiredValue(pathArg);
            var storePath = parseResult.GetRequiredValue(storeOpt);

            try
            {
                var options = new PluginPackagingOptions { StoreRootPath = storePath };
                using var installer = new SpiderPackageStagingInstaller(options);
                var loader = new CollectibleAlcPluginLoader(options);
                var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
                using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);
                await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

                var installed = await installer.InstallAsync(sourcePath, ct).ConfigureAwait(false);
                if (installed.IsDevelopmentPackage)
                {
                    return CliJsonOutput.WriteSuccess(output, new
                    {
                        ok = true,
                        command = "install",
                        packageId = installed.VersionKey.PackageId,
                        version = installed.VersionKey.Version,
                        contentHash = installed.VersionKey.ContentHash,
                        state = PluginVersionState.Validated.ToString(),
                        installedDirectory = installed.InstalledDirectory,
                        wasAlreadyInstalled = installed.WasAlreadyInstalled,
                        isDevelopmentPackage = true,
                        fileCount = installed.FileCount,
                        totalBytes = installed.TotalBytes,
                    });
                }

                var record = await lifecycle.RegisterInstalledVersionAsync(installed, ct).ConfigureAwait(false);

                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "install",
                    packageId = record.VersionKey.PackageId,
                    version = record.VersionKey.Version,
                    contentHash = record.VersionKey.ContentHash,
                    state = record.State.ToString(),
                    installedDirectory = record.ArtifactPath,
                    wasAlreadyInstalled = installed.WasAlreadyInstalled,
                    isDevelopmentPackage = false,
                    fileCount = installed.FileCount,
                    totalBytes = installed.TotalBytes,
                });
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or ArgumentException)
            {
                return CliJsonOutput.WriteError(output, "install", "INSTALL_FAILED", ex.Message);
            }
        });

        return cmd;
    }

    private static Command BuildListCommand(TextWriter output)
    {
        var cmd = new Command("list", "List installed formal Spider Packages, versions, hashes, and default routes.");

        var storeOpt = CreateStoreOption();
        var packageOpt = new Option<string?>("--package", "-p") { Description = "Optional filter by packageId." };

        cmd.Add(storeOpt);
        cmd.Add(packageOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var storePath = parseResult.GetRequiredValue(storeOpt);
            var packageFilter = parseResult.GetValue(packageOpt);

            try
            {
                var options = new PluginPackagingOptions { StoreRootPath = storePath };
                using var installer = new SpiderPackageStagingInstaller(options);
                var loader = new CollectibleAlcPluginLoader(options);
                var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
                using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);
                await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

                var versions = await lifecycle.ListVersionsAsync(packageFilter, ct).ConfigureAwait(false);
                var routes = await lifecycle.ListActiveRoutesAsync(ct).ConfigureAwait(false);

                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "list",
                    storeRoot = options.ResolvedStoreRootPath,
                    count = versions.Count,
                    packages = versions.Select(static v => new
                    {
                        packageId = v.VersionKey.PackageId,
                        version = v.VersionKey.Version,
                        contentHash = v.VersionKey.ContentHash,
                        state = v.State.ToString(),
                        artifactPath = v.ArtifactPath,
                        spiders = v.Manifest.Spiders.Select(static s => s.Id.Value),
                        updatedAtUtc = v.UpdatedAtUtc,
                        failureReason = v.FailureReason,
                    }),
                    activeRoutes = routes.Select(static r => new
                    {
                        spiderId = r.SpiderId.Value,
                        packageId = r.VersionKey.PackageId,
                        version = r.VersionKey.Version,
                        contentHash = r.VersionKey.ContentHash,
                        routeRevision = r.RouteRevision,
                    }),
                });
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or JsonException)
            {
                return CliJsonOutput.WriteError(output, "list", "LIST_FAILED", ex.Message);
            }
        });

        return cmd;
    }

    private static Command BuildActivateCommand(TextWriter output)
    {
        var cmd = new Command("activate", "Load, self-check, and activate an installed formal Spider Package version.");

        var pkgArg = new Argument<string>("packageId") { Description = "Formal package identifier." };
        var verArg = new Argument<string>("version") { Description = "Semantic package version." };
        var hashOpt = new Option<string?>("--hash") { Description = "Optional exact SHA-256 content hash." };
        var exclusiveOpt = new Option<bool>("--exclusive") { Description = "Require exclusive switch (freeze prior active version)." };
        var storeOpt = CreateStoreOption();

        cmd.Add(pkgArg);
        cmd.Add(verArg);
        cmd.Add(hashOpt);
        cmd.Add(exclusiveOpt);
        cmd.Add(storeOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var pkgId = parseResult.GetRequiredValue(pkgArg);
            var version = parseResult.GetRequiredValue(verArg);
            var hash = parseResult.GetValue(hashOpt);
            var exclusive = parseResult.GetValue(exclusiveOpt);
            var storePath = parseResult.GetRequiredValue(storeOpt);

            try
            {
                var options = new PluginPackagingOptions { StoreRootPath = storePath };
                using var installer = new SpiderPackageStagingInstaller(options);
                var loader = new CollectibleAlcPluginLoader(options);
                var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
                using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);
                await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

                var found = await lifecycle.FindVersionAsync(pkgId, version, hash, ct).ConfigureAwait(false);
                if (found is null)
                {
                    return CliJsonOutput.WriteError(
                        output,
                        "activate",
                        "VERSION_NOT_FOUND",
                        $"Package '{pkgId}' version '{version}' was not found in store '{options.ResolvedStoreRootPath}'.");
                }

                var loadResult = await lifecycle.LoadVersionAsync(found.VersionKey, ct).ConfigureAwait(false);
                if (!loadResult.Succeeded)
                {
                    return CliJsonOutput.WriteError(
                        output,
                        "activate",
                        "LOAD_FAILED",
                        loadResult.ErrorMessage ?? "Failed to load and verify package assembly.");
                }

                try
                {
                    var activated = await lifecycle.ActivateVersionAsync(found.VersionKey, exclusive, ct).ConfigureAwait(false);
                    return CliJsonOutput.WriteSuccess(output, new
                    {
                        ok = true,
                        command = "activate",
                        packageId = activated.VersionKey.PackageId,
                        version = activated.VersionKey.Version,
                        contentHash = activated.VersionKey.ContentHash,
                        state = activated.State.ToString(),
                        exclusiveSwitch = exclusive,
                        spiders = loadResult.Spiders.Select(static s => s.SpiderId.Value),
                    });
                }
                finally
                {
                    await loader.UnloadAsync(found.VersionKey, CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or KeyNotFoundException or InvalidStateTransitionException)
            {
                return CliJsonOutput.WriteError(output, "activate", "ACTIVATE_FAILED", ex.Message);
            }
        });

        return cmd;
    }

    private static Command BuildDrainCommand(TextWriter output)
    {
        var cmd = new Command("drain", "Transition an active Spider Package version into GracefulDrain.");

        var pkgArg = new Argument<string>("packageId") { Description = "Formal package identifier." };
        var verArg = new Argument<string>("version") { Description = "Semantic package version." };
        var hashOpt = new Option<string?>("--hash") { Description = "Optional exact SHA-256 content hash." };
        var storeOpt = CreateStoreOption();

        cmd.Add(pkgArg);
        cmd.Add(verArg);
        cmd.Add(hashOpt);
        cmd.Add(storeOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var pkgId = parseResult.GetRequiredValue(pkgArg);
            var version = parseResult.GetRequiredValue(verArg);
            var hash = parseResult.GetValue(hashOpt);
            var storePath = parseResult.GetRequiredValue(storeOpt);

            try
            {
                var options = new PluginPackagingOptions { StoreRootPath = storePath };
                using var installer = new SpiderPackageStagingInstaller(options);
                var loader = new CollectibleAlcPluginLoader(options);
                var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
                using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);
                await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

                var found = await lifecycle.FindVersionAsync(pkgId, version, hash, ct).ConfigureAwait(false);
                if (found is null)
                {
                    return CliJsonOutput.WriteError(output, "drain", "VERSION_NOT_FOUND", $"Package '{pkgId}@{version}' was not found.");
                }

                var drained = await lifecycle.DrainVersionAsync(found.VersionKey, ct).ConfigureAwait(false);
                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "drain",
                    packageId = drained.VersionKey.PackageId,
                    version = drained.VersionKey.Version,
                    contentHash = drained.VersionKey.ContentHash,
                    state = drained.State.ToString(),
                });
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or KeyNotFoundException or InvalidStateTransitionException)
            {
                return CliJsonOutput.WriteError(output, "drain", "DRAIN_FAILED", ex.Message);
            }
        });

        return cmd;
    }

    private static Command BuildUnloadCommand(TextWriter output)
    {
        var cmd = new Command("unload", "Unload a drained, frozen, or loaded Spider Package version (optionally deleting retained disk artifact).");

        var pkgArg = new Argument<string>("packageId") { Description = "Formal package identifier." };
        var verArg = new Argument<string>("version") { Description = "Semantic package version." };
        var hashOpt = new Option<string?>("--hash") { Description = "Optional exact SHA-256 content hash." };
        var deleteOpt = new Option<bool>("--delete-artifact") { Description = "Delete immutable disk artifact if zero pinned Runs reference it." };
        var storeOpt = CreateStoreOption();

        cmd.Add(pkgArg);
        cmd.Add(verArg);
        cmd.Add(hashOpt);
        cmd.Add(deleteOpt);
        cmd.Add(storeOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var pkgId = parseResult.GetRequiredValue(pkgArg);
            var version = parseResult.GetRequiredValue(verArg);
            var hash = parseResult.GetValue(hashOpt);
            var deleteArtifact = parseResult.GetValue(deleteOpt);
            var storePath = parseResult.GetRequiredValue(storeOpt);

            try
            {
                var options = new PluginPackagingOptions { StoreRootPath = storePath };
                using var installer = new SpiderPackageStagingInstaller(options);
                var loader = new CollectibleAlcPluginLoader(options);
                var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
                using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);
                await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

                var found = await lifecycle.FindVersionAsync(pkgId, version, hash, ct).ConfigureAwait(false);
                if (found is null)
                {
                    return CliJsonOutput.WriteError(output, "unload", "VERSION_NOT_FOUND", $"Package '{pkgId}@{version}' was not found.");
                }

                var result = await lifecycle.UnloadVersionAsync(found.VersionKey, deleteArtifact, ct).ConfigureAwait(false);
                if (!result.Succeeded)
                {
                    return CliJsonOutput.WriteError(
                        output,
                        "unload",
                        "UNLOAD_FAILED",
                        result.ErrorMessage ?? "Cooperative unload failed.");
                }

                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "unload",
                    packageId = result.VersionKey.PackageId,
                    version = result.VersionKey.Version,
                    contentHash = result.VersionKey.ContentHash,
                    state = result.ResultingState.ToString(),
                    artifactDeleted = deleteArtifact,
                });
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or KeyNotFoundException or InvalidStateTransitionException)
            {
                return CliJsonOutput.WriteError(output, "unload", "UNLOAD_FAILED", ex.Message);
            }
        });

        return cmd;
    }

    private static Command BuildTestCommand(TextWriter output)
    {
        var cmd = new Command("test", "Execute a Spider operation locally against fixture/inline input and emit a sanitized JSON summary.");

        var spiderOpt = new Option<string>("--spider") { Description = "Stable Spider ID.", Required = true };
        var opOpt = new Option<string>("--operation") { Description = "Stable Operation ID.", Required = true };
        var inputOpt = new Option<string?>("--input") { Description = "Path to a JSON input file or inline JSON payload." };
        var packageOpt = new Option<string?>("--package") { Description = "Optional path to a local directory or .spider archive to test in an ephemeral store." };
        var storeOpt = CreateStoreOption();

        cmd.Add(spiderOpt);
        cmd.Add(opOpt);
        cmd.Add(inputOpt);
        cmd.Add(packageOpt);
        cmd.Add(storeOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var spiderIdRaw = parseResult.GetRequiredValue(spiderOpt);
            var operationId = parseResult.GetRequiredValue(opOpt);
            var inputArg = parseResult.GetValue(inputOpt);
            var packagePath = parseResult.GetValue(packageOpt);
            var storePath = parseResult.GetRequiredValue(storeOpt);

            string? ephemeralStoreDir = null;
            try
            {
                var spiderId = new SpiderId(spiderIdRaw);
                var inputBytes = ReadInputBytes(inputArg);

                PackageVersionKey targetKey;
                string artifactDir;
                SpiderPackageManifest manifest;
                CollectibleAlcPluginLoader loader;

                if (!string.IsNullOrWhiteSpace(packagePath))
                {
                    // Stage ad-hoc --package tests in an ephemeral directory so formal --store/packages/ is NEVER polluted (OC-09).
                    ephemeralStoreDir = Path.Combine(Path.GetTempPath(), $"crawler-cli-test-{Guid.NewGuid():N}");
                    var ephemeralOptions = new PluginPackagingOptions { StoreRootPath = ephemeralStoreDir };
                    using var ephemeralInstaller = new SpiderPackageStagingInstaller(ephemeralOptions);
                    loader = new CollectibleAlcPluginLoader(ephemeralOptions);

                    var installed = await ephemeralInstaller.InstallAsync(packagePath, ct).ConfigureAwait(false);
                    targetKey = installed.VersionKey;
                    artifactDir = installed.InstalledDirectory;
                    manifest = installed.Manifest;
                }
                else
                {
                    var options = new PluginPackagingOptions { StoreRootPath = storePath };
                    using var installer = new SpiderPackageStagingInstaller(options);
                    loader = new CollectibleAlcPluginLoader(options);
                    var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
                    using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);
                    await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

                    var active = await lifecycle.GetActiveVersionAsync(spiderId, ct).ConfigureAwait(false);
                    if (active is null)
                    {
                        return CliJsonOutput.WriteError(
                            output,
                            "test",
                            "SPIDER_NOT_ACTIVE",
                            $"No active package version found for Spider '{spiderId}'. Pass --package or activate a version first.");
                    }

                    targetKey = active.VersionKey;
                    artifactDir = active.ArtifactPath;
                    manifest = active.Manifest;
                }

                var loadResult = await loader.LoadAsync(artifactDir, manifest, targetKey, ct).ConfigureAwait(false);
                if (!loadResult.Succeeded)
                {
                    return CliJsonOutput.WriteError(
                        output,
                        "test",
                        "LOAD_FAILED",
                        loadResult.ErrorMessage ?? "Failed to load target package.");
                }

                try
                {
                    var sw = Stopwatch.StartNew();
                    TaskExecutionOutcome outcome;
                    using (var lease = AcquireRequiredLease(loader, targetKey))
                    {
                        var sessionStore = new InMemorySessionStore();
                        var dispatcher = new SdkSpiderDispatcher(lease.Registry, sessionStore);
                        using var transport = new StandardHttpTransport(new HttpTransportOptions());
                        var governor = new LocalBaselineResourceGovernor();
                        using var observer = new ExecutionObserverDispatcher(new RuntimeObservabilityOptions());
                        var executor = new FixedRequestExecutor(
                            [transport],
                            governor,
                            sessionStore,
                            observer,
                            new FixedRequestExecutorOptions());

                        var taskSpec = new TaskSpec(
                            taskKind: TaskKind.Operation,
                            spiderId: spiderId,
                            spiderVersionHash: targetKey.ContentHash,
                            operationId: operationId,
                            inputPayloadUtf8: inputBytes);

                        var dispatchContext = new TaskDispatchContext(
                            RunId: new RunId("cli-test-run"),
                            TaskId: new GlobalTaskId(1),
                            Attempt: AttemptEpoch.Initial,
                            TenantId: new TenantId("cli-dev"),
                            SolutionId: new SolutionId(targetKey.PackageId),
                            SpiderId: spiderId,
                            SpiderVersionHash: targetKey.ContentHash,
                            TaskSpec: taskSpec,
                            PolicyRevision: PolicyRevision.Zero);

                        outcome = await dispatcher.DispatchOperationAsync(dispatchContext, executor, ct).ConfigureAwait(false);
                    }

                    sw.Stop();

                    var succeeded = outcome.OutcomeKind == TaskOutcomeKind.Succeeded;
                    var effects = outcome.Effects;
                    return CliJsonOutput.WriteResult(
                        output,
                        new
                        {
                            ok = succeeded,
                            command = "test",
                            spiderId = spiderId.Value,
                            operationId,
                            version = targetKey.ToString(),
                            elapsedMs = Math.Round(sw.Elapsed.TotalMilliseconds, 3),
                            status = outcome.OutcomeKind.ToString(),
                            errorCategory = outcome.ErrorCategory == ErrorCategory.None ? null : outcome.ErrorCategory.ToString(),
                            errorMessage = string.IsNullOrWhiteSpace(outcome.ErrorMessage)
                                ? null
                                : SensitiveDataRedactor.SanitizeInlineText(outcome.ErrorMessage, MaxPreviewBytes),
                            resultCount = effects.Results.Count,
                            results = effects.Results.Select(static r => new
                            {
                                resultKey = r.ResultKey,
                                schemaName = r.SchemaName,
                                schemaVersion = r.SchemaVersion,
                                payloadPreview = TruncateAndRedactUtf8(r.PayloadUtf8.Span),
                                byteLength = r.PayloadUtf8.Length,
                            }),
                            childTaskCount = effects.ChildTasks.Count,
                            assetRequestCount = effects.AssetRequests.Count,
                            eventCount = effects.Events.Count,
                        },
                        succeeded ? CliJsonOutput.ExitSuccess : CliJsonOutput.ExitRuntimeError);
                }
                finally
                {
                    await loader.UnloadAsync(targetKey, CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or InvalidOperationException or ArgumentException or JsonException)
            {
                return CliJsonOutput.WriteError(output, "test", "TEST_FAILED", ex.Message);
            }
            finally
            {
                if (!string.IsNullOrWhiteSpace(ephemeralStoreDir))
                {
                    TryDeleteDirectory(ephemeralStoreDir);
                }
            }
        });

        return cmd;
    }

    private static Command BuildDoctorCommand(TextWriter output)
    {
        var cmd = new Command("doctor", "Verify .NET 11 runtime, store directory writability, and registered host capabilities.");
        var storeOpt = CreateStoreOption();
        cmd.Add(storeOpt);

        cmd.SetAction(parseResult =>
        {
            var storePath = parseResult.GetRequiredValue(storeOpt);
            var checks = new List<object>();
            var allHealthy = true;

            var dotnetMajor = Environment.Version.Major;
            var runtimeOk = dotnetMajor >= 11;
            if (!runtimeOk)
            {
                allHealthy = false;
            }

            checks.Add(new
            {
                name = "dotnet_runtime",
                ok = runtimeOk,
                frameworkDescription = RuntimeInformation.FrameworkDescription,
                runtimeVersion = Environment.Version.ToString(),
                osArchitecture = RuntimeInformation.OSArchitecture.ToString(),
                processArchitecture = RuntimeInformation.ProcessArchitecture.ToString(),
            });

            var resolvedStore = Path.GetFullPath(storePath);
            var storageOk = TryProbeStoreWritable(resolvedStore, out var storageError);
            if (!storageOk)
            {
                allHealthy = false;
            }

            checks.Add(new
            {
                name = "store_writability",
                ok = storageOk,
                storeRoot = resolvedStore,
                error = storageError,
            });

            string[] capabilities =
            [
                "runtime.execution",
                "transport.http",
                "parsing.utf8-json",
                "parsing.html-anglesharp",
                "parsing.xml",
                "parsing.csv",
                "plugins.collectible-alc",
                "observability.three-boundary",
                "logging.serilog-bounded",
                "telemetry.otel",
            ];

            checks.Add(new
            {
                name = "host_capabilities",
                ok = true,
                sdkVersion = PluginPackagingOptions.DefaultSdkVersion,
                hostAssembly = HostAssemblyMarker.AssemblyName,
                capabilities,
            });

            return CliJsonOutput.WriteResult(
                output,
                new
                {
                    ok = allHealthy,
                    command = "doctor",
                    sdkVersion = PluginPackagingOptions.DefaultSdkVersion,
                    checks,
                },
                allHealthy ? CliJsonOutput.ExitSuccess : CliJsonOutput.ExitRuntimeError);
        });

        return cmd;
    }

    private static Command BuildServeCommand(TextWriter output, TextWriter errorOutput)
    {
        var cmd = new Command("serve", "Start Crawler.Host as an ASP.NET Core Open Control Plane Host (REST/SSE/gRPC).");

        var roleOpt = new Option<string>("--role")
        {
            Description = "Host execution role: api, coordinator, worker, or all.",
            DefaultValueFactory = _ => "all",
        };
        roleOpt.AcceptOnlyFromAmong("api", "coordinator", "worker", "all");

        var storageOpt = new Option<string>("--storage")
        {
            Description = "Persistence backend: sqlite or postgres.",
            DefaultValueFactory = _ => "sqlite",
        };
        storageOpt.AcceptOnlyFromAmong("sqlite", "postgres", "postgresql");

        var connOpt = new Option<string?>("--connection")
        {
            Description = "Database connection string or SQLite DB path (or set CRAWLER_DB_CONNECTION_STRING).",
        };

        var urlsOpt = new Option<string>("--urls")
        {
            Description = "HTTP/1.1 (or HTTPS HTTP/1.1+HTTP/2) listener URL(s) (e.g., http://127.0.0.1:5080).",
            DefaultValueFactory = _ => "http://127.0.0.1:5080",
        };

        var grpcUrlsOpt = new Option<string?>("--grpc-urls")
        {
            Description = "Optional dedicated HTTP/2 (h2c) gRPC listener URL (e.g., http://127.0.0.1:5081).",
        };

        var storeOpt = CreateStoreOption();
        var packagesOpt = new Option<string?>("--packages")
        {
            Description = "Optional directory of Spider packages (.spider archives or package dirs) to auto-install and activate on startup.",
        };

        var authTokenOpt = new Option<string[]>("--auth-token")
        {
            Description = "Configured API token in format '<tenantId>:<token>:<tenant|operator>' (repeatable, or CRAWLER_AUTH_TOKENS).",
            AllowMultipleArgumentsPerToken = true,
            DefaultValueFactory = _ => [],
        };

        var disableAuthOpt = new Option<bool>("--disable-auth")
        {
            Description = "Disable authentication for local development/testing (default: auth enabled when tokens configured).",
        };

        var loopbackPortOpt = new Option<int[]>("--allow-loopback-port")
        {
            Description = "Explicit authorized loopback target port for local synthetic HTTP servers (repeatable).",
            AllowMultipleArgumentsPerToken = true,
            DefaultValueFactory = _ => [],
        };

        var loopbackWebhookPortOpt = new Option<int[]>("--allow-loopback-webhook-port")
        {
            Description = "Explicit authorized loopback port for local synthetic webhook receivers (repeatable).",
            AllowMultipleArgumentsPerToken = true,
            DefaultValueFactory = _ => [],
        };

        var inlineMaxOpt = new Option<int>("--inline-result-max-bytes")
        {
            Description = "Max inline result payload bytes in /invoke responses before returning resultRef.",
            DefaultValueFactory = _ => 256 * 1024,
        };

        var maxWaitOpt = new Option<int>("--max-sync-wait-ms")
        {
            Description = "Maximum permitted /invoke waitTimeoutMs.",
            DefaultValueFactory = _ => 30_000,
        };

        var workerIdOpt = new Option<string?>("--worker-id")
        {
            Description = "Optional explicit worker node identifier.",
        };

        var artifactRootOpt = new Option<string[]>("--allow-artifact-root")
        {
            Description = "Allowed server-side directory root for operator package registration/staging (repeatable; WP09-03).",
            AllowMultipleArgumentsPerToken = true,
            DefaultValueFactory = _ => [],
        };

        var webhookSecretOpt = new Option<string[]>("--webhook-secret")
        {
            Description = "Webhook HMAC signing secret in format '<secretRef>=<secret>' (repeatable; WP09-07).",
            AllowMultipleArgumentsPerToken = true,
            DefaultValueFactory = _ => [],
        };

        var taskLeaseOpt = new Option<int>("--task-lease-ms")
        {
            Description = "Frontier task lease duration in milliseconds (default 60000).",
            DefaultValueFactory = _ => 60_000,
        };

        cmd.Add(roleOpt);
        cmd.Add(storageOpt);
        cmd.Add(connOpt);
        cmd.Add(urlsOpt);
        cmd.Add(grpcUrlsOpt);
        cmd.Add(storeOpt);
        cmd.Add(packagesOpt);
        cmd.Add(authTokenOpt);
        cmd.Add(disableAuthOpt);
        cmd.Add(loopbackPortOpt);
        cmd.Add(loopbackWebhookPortOpt);
        cmd.Add(inlineMaxOpt);
        cmd.Add(maxWaitOpt);
        cmd.Add(workerIdOpt);
        cmd.Add(artifactRootOpt);
        cmd.Add(webhookSecretOpt);
        cmd.Add(taskLeaseOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var role = parseResult.GetRequiredValue(roleOpt);
            var storage = parseResult.GetRequiredValue(storageOpt);
            var connection = parseResult.GetValue(connOpt) ?? Environment.GetEnvironmentVariable("CRAWLER_DB_CONNECTION_STRING");
            var urls = parseResult.GetRequiredValue(urlsOpt);
            var grpcUrls = parseResult.GetValue(grpcUrlsOpt);
            var storePath = parseResult.GetRequiredValue(storeOpt);
            var packagesPath = parseResult.GetValue(packagesOpt);
            var rawTokens = parseResult.GetValue(authTokenOpt) ?? [];
            var disableAuth = parseResult.GetValue(disableAuthOpt);
            var loopbackPorts = parseResult.GetValue(loopbackPortOpt) ?? [];
            var loopbackWebhookPorts = parseResult.GetValue(loopbackWebhookPortOpt) ?? [];
            var inlineMax = parseResult.GetRequiredValue(inlineMaxOpt);
            var maxWait = parseResult.GetRequiredValue(maxWaitOpt);
            var workerId = parseResult.GetValue(workerIdOpt);
            var artifactRoots = parseResult.GetValue(artifactRootOpt) ?? [];
            var rawWebhookSecrets = parseResult.GetValue(webhookSecretOpt) ?? [];
            var taskLeaseMs = parseResult.GetRequiredValue(taskLeaseOpt);

            List<ConfiguredTenantToken> parsedTokens;
            Dictionary<string, string> webhookSecrets;
            try
            {
                parsedTokens = ParseConfiguredTokens(rawTokens, Environment.GetEnvironmentVariable("CRAWLER_AUTH_TOKENS"));
                webhookSecrets = ParseWebhookSecrets(rawWebhookSecrets);
            }
            catch (ArgumentException argEx)
            {
                return CliJsonOutput.WriteError(
                    output,
                    "serve",
                    "INVALID_ARGUMENTS",
                    argEx.Message,
                    CliJsonOutput.ExitInvalidArguments);
            }

            var enableAuth = !disableAuth;

            _ = errorOutput;
            var serveOpts = new ServeHostOptions
            {
                Role = role,
                Storage = storage,
                ConnectionString = connection,
                Urls = urls,
                GrpcUrls = grpcUrls,
                StorePath = storePath,
                PackagesPath = packagesPath,
                AuthTokens = parsedTokens,
                EnableAuthentication = enableAuth,
                AllowedLoopbackTargetPorts = [.. loopbackPorts],
                AllowedLoopbackWebhookPorts = [.. loopbackWebhookPorts],
                AllowedArtifactRoots = [.. artifactRoots],
                WebhookSecrets = webhookSecrets,
                TaskLeaseDurationMs = taskLeaseMs,
                InlineResultMaxBytes = inlineMax,
                MaxSyncWaitTimeoutMs = maxWait,
                WorkerId = workerId,
            };

            await using var app = await BuildServeWebApplicationAsync(serveOpts, ct: ct).ConfigureAwait(false);
            var lifecycle = app.Services.GetRequiredService<PluginLifecycleManager>();
            await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);
            await AutoLoadStartupPackagesAsync(lifecycle, packagesPath, ct).ConfigureAwait(false);

            // Emit startup JSON ONLY after Kestrel successfully binds (preventing double JSON on bind failure, OC-09).
            using var startedReg = app.Lifetime.ApplicationStarted.Register(() =>
            {
                var boundAddresses = app.Services.GetRequiredService<IServer>()
                    .Features.Get<IServerAddressesFeature>()?.Addresses.ToArray()
                    ?? (app.Urls.Count > 0 ? app.Urls.ToArray() : [urls]);

                var httpUrl = boundAddresses.Length > 0 ? boundAddresses[0] : urls;
                var grpcUrl = !string.IsNullOrWhiteSpace(grpcUrls) && boundAddresses.Length > 1
                    ? boundAddresses[^1]
                    : null;

                CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "serve",
                    status = "started",
                    role,
                    storage = NormalizeStorageProvider(storage),
                    urls = boundAddresses,
                    httpUrl,
                    grpcUrl,
                    authenticationEnabled = enableAuth,
                    storeRoot = Path.GetFullPath(storePath),
                });
            });

            try
            {
                await app.RunAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                var devSessions = app.Services.GetService<DevelopmentSessionManager>();
                if (devSessions is not null)
                {
                    await devSessions.CloseAllSessionsAsync(CancellationToken.None).ConfigureAwait(false);
                }

                var loader = app.Services.GetRequiredService<CollectibleAlcPluginLoader>();
                var versions = await lifecycle.ListVersionsAsync(ct: CancellationToken.None).ConfigureAwait(false);
                foreach (var version in versions)
                {
                    if (loader.TryGetActiveHandle(version.VersionKey, out _))
                    {
                        await loader.UnloadAsync(version.VersionKey, CancellationToken.None).ConfigureAwait(false);
                    }
                }
            }

            return CliJsonOutput.ExitSuccess;
        });

        return cmd;
    }

    private static Command BuildRunCommand(TextWriter output)
    {
        var cmd = new Command("run", "Submit a new Spider Run to a running Crawler.Host API endpoint.");
        var spiderOpt = new Option<string>("--spider") { Description = "Target Spider ID.", Required = true };
        var opOpt = new Option<string?>("--operation") { Description = "Optional Operation ID." };
        var inputOpt = new Option<string?>("--input") { Description = "Optional JSON payload or file path." };
        var sealOpt = new Option<bool>("--seal") { Description = "Seal producer immediately upon Run creation." };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();

        cmd.Add(spiderOpt);
        cmd.Add(opOpt);
        cmd.Add(inputOpt);
        cmd.Add(sealOpt);
        cmd.Add(endpointOpt);
        cmd.Add(tokenOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "run");
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var spiderId = parseResult.GetRequiredValue(spiderOpt);
            var operationId = parseResult.GetValue(opOpt);
            var inputRaw = parseResult.GetValue(inputOpt);
            var seal = parseResult.GetValue(sealOpt);

            object? initialTasks = null;
            if (!string.IsNullOrWhiteSpace(operationId))
            {
                JsonElement? parsedInput = null;
                if (!string.IsNullOrWhiteSpace(inputRaw))
                {
                    using var doc = JsonDocument.Parse(ReadInputBytes(inputRaw));
                    parsedInput = doc.RootElement.Clone();
                }

                initialTasks = new[]
                {
                    new
                    {
                        taskKind = "Operation",
                        operationName = operationId,
                        input = parsedInput,
                    },
                };
            }

            var body = new
            {
                spiderId,
                seal,
                initialTasks,
            };

            return await SendRemoteControlRequestAsync(output, "run", HttpMethod.Post, endpoint, "/v1/runs", body, token, ct)
                .ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildStatusCommand(TextWriter output)
    {
        var cmd = new Command("status", "Query Run status and progress from a running Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();

        cmd.Add(runOpt);
        cmd.Add(endpointOpt);
        cmd.Add(tokenOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "status");
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var runId = parseResult.GetRequiredValue(runOpt);
            var redactedEndpoint = SensitiveDataRedactor.RedactUri(endpoint);
            try
            {
                using var client = new HttpClient { BaseAddress = endpoint, Timeout = TimeSpan.FromSeconds(15) };
                if (!string.IsNullOrWhiteSpace(token))
                {
                    client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
                }

                var escapedId = Uri.EscapeDataString(runId);
                using var runResp = await client.GetAsync($"/v1/runs/{escapedId}", ct).ConfigureAwait(false);
                var runBody = await runResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
                if (!runResp.IsSuccessStatusCode)
                {
                    return CliJsonOutput.WriteError(
                        output,
                        "status",
                        $"HTTP_{(int)runResp.StatusCode}",
                        $"Remote Host '{redactedEndpoint}' returned HTTP {(int)runResp.StatusCode}: {TruncateAndRedactString(runBody)}");
                }

                using var progResp = await client.GetAsync($"/v1/runs/{escapedId}/progress", ct).ConfigureAwait(false);
                var progBody = await progResp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);

                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "status",
                    statusCode = (int)runResp.StatusCode,
                    endpoint = redactedEndpoint,
                    response = TruncateAndRedactString(runBody),
                    progress = progResp.IsSuccessStatusCode ? TruncateAndRedactString(progBody) : null,
                });
            }
            catch (HttpRequestException ex)
            {
                return CliJsonOutput.WriteError(
                    output,
                    "status",
                    "ENDPOINT_UNREACHABLE",
                    $"Failed reaching '{redactedEndpoint}': {ex.Message}");
            }
        });

        return cmd;
    }

    private static Command BuildPauseCommand(TextWriter output)
    {
        var cmd = new Command("pause", "Request durable pause of an active Run on a Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var modeOpt = new Option<string>("--mode")
        {
            Description = "Pause mode: drain or hard.",
            DefaultValueFactory = _ => "drain",
        };
        modeOpt.AcceptOnlyFromAmong("drain", "hard");
        var revOpt = new Option<long?>("--expected-revision") { Description = "Optional optimistic Run revision fence." };
        var idemOpt = new Option<string?>("--idempotency-key") { Description = "Optional Idempotency-Key header." };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();

        cmd.Add(runOpt);
        cmd.Add(modeOpt);
        cmd.Add(revOpt);
        cmd.Add(idemOpt);
        cmd.Add(endpointOpt);
        cmd.Add(tokenOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "pause");
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var runId = parseResult.GetRequiredValue(runOpt);
            var mode = parseResult.GetRequiredValue(modeOpt);
            var expectedRevision = parseResult.GetValue(revOpt);
            var idempotencyKey = parseResult.GetValue(idemOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "pause",
                HttpMethod.Post,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}/pause",
                new { mode, expectedRevision },
                token,
                ct,
                idempotencyKey).ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildResumeCommand(TextWriter output)
    {
        var cmd = new Command("resume", "Resume a paused Run on a Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var revOpt = new Option<long?>("--expected-revision") { Description = "Optional optimistic Run revision fence." };
        var idemOpt = new Option<string?>("--idempotency-key") { Description = "Optional Idempotency-Key header." };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();

        cmd.Add(runOpt);
        cmd.Add(revOpt);
        cmd.Add(idemOpt);
        cmd.Add(endpointOpt);
        cmd.Add(tokenOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "resume");
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var runId = parseResult.GetRequiredValue(runOpt);
            var expectedRevision = parseResult.GetValue(revOpt);
            var idempotencyKey = parseResult.GetValue(idemOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "resume",
                HttpMethod.Post,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}/resume",
                new { expectedRevision },
                token,
                ct,
                idempotencyKey).ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildCancelCommand(TextWriter output)
    {
        var cmd = new Command("cancel", "Cancel a Run on a Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var revOpt = new Option<long?>("--expected-revision") { Description = "Optional optimistic Run revision fence." };
        var idemOpt = new Option<string?>("--idempotency-key") { Description = "Optional Idempotency-Key header." };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();

        cmd.Add(runOpt);
        cmd.Add(revOpt);
        cmd.Add(idemOpt);
        cmd.Add(endpointOpt);
        cmd.Add(tokenOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "cancel");
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var runId = parseResult.GetRequiredValue(runOpt);
            var expectedRevision = parseResult.GetValue(revOpt);
            var idempotencyKey = parseResult.GetValue(idemOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "cancel",
                HttpMethod.Post,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}/cancel",
                new { expectedRevision },
                token,
                ct,
                idempotencyKey).ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildMigrateCommand(TextWriter output)
    {
        var cmd = new Command("migrate", "Execute idempotent V001-V003 database schema migrations for SQLite or PostgreSQL.");
        var storageOpt = new Option<string>("--storage", "--provider")
        {
            Description = "Persistence backend: sqlite, postgres, or postgresql.",
            DefaultValueFactory = _ => "sqlite",
        };
        storageOpt.AcceptOnlyFromAmong("sqlite", "postgres", "postgresql");

        var csOpt = new Option<string?>("--connection", "--connection-string")
        {
            Description = "Database connection string or SQLite DB path (or set CRAWLER_DB_CONNECTION_STRING).",
        };

        cmd.Add(storageOpt);
        cmd.Add(csOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var provider = NormalizeStorageProvider(parseResult.GetRequiredValue(storageOpt));
            var connectionString = parseResult.GetValue(csOpt)
                ?? Environment.GetEnvironmentVariable("CRAWLER_DB_CONNECTION_STRING");

            if (string.IsNullOrWhiteSpace(connectionString))
            {
                return CliJsonOutput.WriteError(
                    output,
                    "migrate",
                    "MISSING_CONNECTION_STRING",
                    $"Provider '{provider}' requires --connection / --connection-string or CRAWLER_DB_CONNECTION_STRING.",
                    CliJsonOutput.ExitInvalidArguments);
            }

            try
            {
                IReadOnlyList<string> applied;
                if (provider == "sqlite")
                {
                    var runner = new SqliteMigrationRunner(BuildSqliteOptions(connectionString));
                    applied = await runner.MigrateAsync(ct).ConfigureAwait(false);
                }
                else
                {
                    var runner = new PostgresMigrationRunner(new PostgresPersistenceOptions { ConnectionString = connectionString });
                    applied = await runner.MigrateAsync(ct).ConfigureAwait(false);
                }

                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "migrate",
                    provider,
                    appliedCount = applied.Count,
                    appliedMigrations = applied,
                });
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return CliJsonOutput.WriteError(
                    output,
                    "migrate",
                    "MIGRATION_FAILED",
                    SensitiveDataRedactor.SanitizeExceptionSummary(ex, 512));
            }
        });

        return cmd;
    }

    private static Command BuildWorkerCommand(TextWriter output)
    {
        var workerCmd = new Command("worker", "Manage Worker node lifecycle operations.");
        var drainCmd = new Command("drain", "Request graceful drain of a Worker node via Crawler.Host API.");

        var workerOpt = new Option<string>("--worker") { Description = "Worker node identifier.", Required = true };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();

        drainCmd.Add(workerOpt);
        drainCmd.Add(endpointOpt);
        drainCmd.Add(tokenOpt);

        drainCmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "worker drain");
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var workerId = parseResult.GetRequiredValue(workerOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "worker drain",
                HttpMethod.Post,
                endpoint,
                $"/v1/workers/{Uri.EscapeDataString(workerId)}/drain",
                new { },
                token,
                ct).ConfigureAwait(false);
        });

        workerCmd.Add(drainCmd);
        return workerCmd;
    }

    private static Command BuildDevCommand(TextWriter output)
    {
        var cmd = new Command("dev", "Incremental local-to-host Spider development workflow (Design 07).");
        var projectOpt = new Option<string>("--project", "-p")
        {
            Description = "Path to a Spider project directory or .csproj file.",
            DefaultValueFactory = _ => Environment.CurrentDirectory,
        };
        var endpointOpt = CreateEndpointOption();
        var tokenOpt = CreateTokenOption();
        var sessionOpt = new Option<string?>("--session") { Description = "Optional existing development session ID." };
        var configOpt = new Option<string>("--configuration", "-c")
        {
            Description = "MSBuild configuration (default Debug).",
            DefaultValueFactory = _ => "Debug",
        };
        var watchOpt = new Option<bool>("--watch") { Description = "Watch source files and incrementally sync changes." };
        var onceOpt = new Option<bool>("--once") { Description = "Run a single build-pack-sync-load cycle and exit." };
        var spiderOpt = new Option<string?>("--spider") { Description = "Optional Spider ID to invoke immediately after sync." };
        var opOpt = new Option<string?>("--operation") { Description = "Optional Operation name to invoke immediately after sync." };
        var inputOpt = new Option<string?>("--input") { Description = "Optional JSON payload or file path for post-sync invoke." };

        cmd.Add(projectOpt);
        cmd.Add(endpointOpt);
        cmd.Add(tokenOpt);
        cmd.Add(sessionOpt);
        cmd.Add(configOpt);
        cmd.Add(watchOpt);
        cmd.Add(onceOpt);
        cmd.Add(spiderOpt);
        cmd.Add(opOpt);
        cmd.Add(inputOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "dev");
            }

            var configuration = parseResult.GetRequiredValue(configOpt);
            if (!BuildConfigurationPattern().IsMatch(configuration))
            {
                return CliJsonOutput.WriteError(
                    output,
                    "dev",
                    "INVALID_ARGUMENTS",
                    $"Invalid --configuration '{configuration}'.",
                    CliJsonOutput.ExitInvalidArguments);
            }

            var token = ResolveToken(parseResult.GetValue(tokenOpt));
            var inputArg = parseResult.GetValue(inputOpt);
            var inputJson = string.IsNullOrWhiteSpace(inputArg) ? null : Encoding.UTF8.GetString(ReadInputBytes(inputArg));

            var devOptions = new DevWorkflowOptions
            {
                ProjectPath = parseResult.GetRequiredValue(projectOpt),
                Endpoint = endpoint,
                BearerToken = token,
                SessionId = parseResult.GetValue(sessionOpt),
                Configuration = configuration,
                InvokeSpiderId = parseResult.GetValue(spiderOpt),
                InvokeOperationName = parseResult.GetValue(opOpt),
                InvokeInputJson = inputJson,
            };

            var watch = parseResult.GetValue(watchOpt) && !parseResult.GetValue(onceOpt);

            try
            {
                var runner = new DevWorkflowRunner(devOptions);
                using var client = new CrawlerRemoteHttpClient(endpoint, token);
                var sessionId = await runner.EnsureSessionAsync(client, ct).ConfigureAwait(false);

                if (watch)
                {
                    await runner.WatchAsync(
                        client,
                        sessionId,
                        cycle => CliJsonOutput.WriteResult(output, new
                        {
                            ok = cycle.Succeeded,
                            command = "dev",
                            mode = "watch",
                            sessionId = cycle.SessionId,
                            devVersion = cycle.DevVersion,
                            contentHash = cycle.ContentHash,
                            buildSucceeded = cycle.BuildSucceeded,
                            previousVersionPreserved = cycle.PreviousVersionPreserved,
                            timings = new
                            {
                                buildMs = cycle.BuildMs,
                                packMs = cycle.PackMs,
                                syncMs = cycle.SyncMs,
                                loadMs = cycle.LoadMs,
                                totalMs = cycle.TotalMs,
                            },
                            compilerDiagnostics = cycle.CompilerDiagnostics,
                            errorMessage = cycle.ErrorMessage,
                            invoke = cycle.InvokeResult,
                        }, CliJsonOutput.ExitSuccess),
                        ct).ConfigureAwait(false);
                    return CliJsonOutput.ExitSuccess;
                }

                var result = await runner.RunSyncCycleAsync(client, sessionId, ct).ConfigureAwait(false);
                return CliJsonOutput.WriteResult(
                    output,
                    new
                    {
                        ok = result.Succeeded,
                        command = "dev",
                        mode = "once",
                        sessionId = result.SessionId,
                        devVersion = result.DevVersion,
                        contentHash = result.ContentHash,
                        buildSucceeded = result.BuildSucceeded,
                        previousVersionPreserved = result.PreviousVersionPreserved,
                        timings = new
                        {
                            buildMs = result.BuildMs,
                            packMs = result.PackMs,
                            syncMs = result.SyncMs,
                            loadMs = result.LoadMs,
                            totalMs = result.TotalMs,
                        },
                        compilerDiagnostics = result.CompilerDiagnostics,
                        errorMessage = result.ErrorMessage,
                        invoke = result.InvokeResult,
                    },
                    result.Succeeded ? CliJsonOutput.ExitSuccess : CliJsonOutput.ExitRuntimeError);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return CliJsonOutput.WriteError(
                    output,
                    "dev",
                    "DEV_SYNC_FAILED",
                    SensitiveDataRedactor.SanitizeExceptionSummary(ex, 512));
            }
        });

        return cmd;
    }

    private static Option<string> CreateStoreOption() =>
        new("--store", "-s")
        {
            Description = "Immutable package store root directory.",
            DefaultValueFactory = _ => Path.Combine(Environment.CurrentDirectory, ".crawler-store"),
        };

    private static Option<string?> CreateEndpointOption() =>
        new("--endpoint", "-e")
        {
            Description = "Crawler.Host HTTP API base URL (or set CRAWLER_HOST_ENDPOINT).",
        };

    private static Option<string?> CreateTokenOption() =>
        new("--token")
        {
            Description = "Bearer/API authentication token (or set CRAWLER_API_TOKEN).",
        };

    private static string? ResolveToken(string? optionValue) =>
        !string.IsNullOrWhiteSpace(optionValue)
            ? optionValue.Trim()
            : Environment.GetEnvironmentVariable("CRAWLER_API_TOKEN");

    private static Uri? ResolveEndpoint(string? optionValue)
    {
        var raw = !string.IsNullOrWhiteSpace(optionValue)
            ? optionValue
            : Environment.GetEnvironmentVariable("CRAWLER_HOST_ENDPOINT");
        return Uri.TryCreate(raw, UriKind.Absolute, out var uri) &&
               (string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
            ? uri
            : null;
    }

    private static int WriteMissingEndpointError(TextWriter output, string command) =>
        CliJsonOutput.WriteError(
            output,
            command,
            "MISSING_ENDPOINT",
            "Remote control command requires --endpoint <http(s)://host:port> or CRAWLER_HOST_ENDPOINT.",
            CliJsonOutput.ExitInvalidArguments);

    private static async Task<int> SendRemoteControlRequestAsync(
        TextWriter output,
        string command,
        HttpMethod method,
        Uri baseEndpoint,
        string relativePath,
        object? payload,
        string? bearerToken,
        CancellationToken ct,
        string? idempotencyKey = null)
    {
        var redactedEndpoint = SensitiveDataRedactor.RedactUri(baseEndpoint);
        try
        {
            using var client = new HttpClient { BaseAddress = baseEndpoint, Timeout = TimeSpan.FromSeconds(15) };
            using var request = new HttpRequestMessage(method, relativePath);
            if (!string.IsNullOrWhiteSpace(bearerToken))
            {
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);
            }

            if (!string.IsNullOrWhiteSpace(idempotencyKey))
            {
                request.Headers.TryAddWithoutValidation("Idempotency-Key", idempotencyKey.Trim());
            }

            if (payload is not null)
            {
                request.Content = JsonContent.Create(payload);
            }

            using var response = await client.SendAsync(request, ct).ConfigureAwait(false);
            var responseBody = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            var preview = TruncateAndRedactString(responseBody);

            if (response.IsSuccessStatusCode)
            {
                return CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command,
                    statusCode = (int)response.StatusCode,
                    endpoint = redactedEndpoint,
                    response = preview,
                });
            }

            return CliJsonOutput.WriteError(
                output,
                command,
                $"HTTP_{(int)response.StatusCode}",
                $"Remote Host '{redactedEndpoint}' returned HTTP {(int)response.StatusCode}: {preview}");
        }
        catch (HttpRequestException ex)
        {
            return CliJsonOutput.WriteError(
                output,
                command,
                "ENDPOINT_UNREACHABLE",
                $"Failed reaching '{redactedEndpoint}': {ex.Message}");
        }
    }

    private static HostRole ParseHostRole(string role) => role.Trim().ToLowerInvariant() switch
    {
        "all" => HostRole.All,
        "api" => HostRole.Api,
        "coordinator" => HostRole.Coordinator,
        "worker" => HostRole.Worker,
        _ => throw new ArgumentException($"Unsupported host role '{role}'. Expected all, api, coordinator, or worker.", nameof(role)),
    };

    private static string NormalizeStorageProvider(string storage) => storage.Trim().ToLowerInvariant() switch
    {
        "sqlite" => "sqlite",
        "postgres" or "postgresql" => "postgres",
        _ => throw new ArgumentException($"Unsupported storage provider '{storage}'. Expected sqlite or postgres.", nameof(storage)),
    };

    private static SqlitePersistenceOptions BuildSqliteOptions(string connectionOrPath)
    {
        if (connectionOrPath.Contains('=', StringComparison.Ordinal))
        {
            return new SqlitePersistenceOptions { ConnectionString = connectionOrPath };
        }

        return SqlitePersistenceOptions.FromDatabasePath(connectionOrPath);
    }

    private static void ConfigureKestrelListeners(WebApplicationBuilder builder, string urls, string? grpcUrls)
    {
        if (string.IsNullOrWhiteSpace(grpcUrls))
        {
            builder.WebHost.UseUrls(urls);
            return;
        }

        // Configure explicit HTTP/1.1 listener + dedicated HTTP/2 (h2c) gRPC listener on Kestrel.
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            foreach (var rawUrl in urls.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                ListenOnUrl(kestrel, rawUrl, HttpProtocols.Http1);
            }

            foreach (var rawGrpc in grpcUrls.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                ListenOnUrl(kestrel, rawGrpc, HttpProtocols.Http2);
            }
        });
    }

    private static void ListenOnUrl(KestrelServerOptions kestrel, string rawUrl, HttpProtocols protocols)
    {
        var uri = new Uri(rawUrl, UriKind.Absolute);
        var ip = IPAddress.TryParse(uri.Host, out var parsedIp)
            ? parsedIp
            : string.Equals(uri.Host, "localhost", StringComparison.OrdinalIgnoreCase)
                ? IPAddress.Loopback
                : IPAddress.Any;
        kestrel.Listen(ip, uri.Port, listenOptions =>
        {
            listenOptions.Protocols = string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase)
                ? HttpProtocols.Http1AndHttp2
                : protocols;
        });
    }

    /// <summary>
    /// Strictly parses configured <c>--auth-token</c> / <c>CRAWLER_AUTH_TOKENS</c> entries, failing fast with
    /// <see cref="ArgumentException"/> on malformed definitions while unambiguously supporting secrets containing <c>:</c>
    /// and explicit <c>scopes=</c> lists (WP09-14).
    /// Supported formats:
    /// 1) Structured: <c>tenant=&lt;id&gt;;token=&lt;secret&gt;[;role=operator|tenant][;scopes=s1,s2][;subject=&lt;sub&gt;]</c>
    /// 2) Legacy colon-delimited: <c>&lt;tenant&gt;:&lt;secret&gt;[:tenant|operator]</c> (splits from first <c>:</c> and last <c>:</c>).
    /// </summary>
    public static List<ConfiguredTenantToken> ParseConfiguredTokens(string[] cliTokens, string? envTokens)
    {
        var list = new List<ConfiguredTenantToken>();
        var allRaw = new List<string>(cliTokens);
        if (!string.IsNullOrWhiteSpace(envTokens))
        {
            if (envTokens.Contains('\n', StringComparison.Ordinal))
            {
                allRaw.AddRange(envTokens.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
            }
            else if (envTokens.TrimStart().StartsWith("tenant=", StringComparison.OrdinalIgnoreCase))
            {
                allRaw.Add(envTokens.Trim());
            }
            else
            {
                allRaw.AddRange(envTokens.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
            }
        }

        foreach (var rawEntry in allRaw)
        {
            if (string.IsNullOrWhiteSpace(rawEntry))
            {
                throw new ArgumentException("Empty --auth-token entry is not allowed.");
            }

            var entry = rawEntry.Trim();
            if (entry.StartsWith("tenant=", StringComparison.OrdinalIgnoreCase))
            {
                list.Add(ParseStructuredTokenEntry(entry));
                continue;
            }

            // Colon-delimited format: "<tenantId>:<token>[:<tenant|operator|admin>]"
            // Split on FIRST ':' (tenantId) and LAST ':' (role) so secrets containing ':' work cleanly!
            var firstColon = entry.IndexOf(':');
            if (firstColon <= 0 || firstColon == entry.Length - 1)
            {
                throw new ArgumentException(
                    "Malformed --auth-token entry. Expected '<tenantId>:<token>[:tenant|operator]' or 'tenant=<id>;token=<secret>;role=<role>;scopes=<s1,s2>'.");
            }

            var tenantId = entry[..firstColon].Trim();
            var rest = entry[(firstColon + 1)..];
            string token;
            bool isOp;

            var lastColon = rest.LastIndexOf(':');
            if (lastColon < 0)
            {
                token = rest.Trim();
                isOp = false;
            }
            else
            {
                var roleSegment = rest[(lastColon + 1)..].Trim();
                if (string.Equals(roleSegment, "operator", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(roleSegment, "admin", StringComparison.OrdinalIgnoreCase))
                {
                    isOp = true;
                    token = rest[..lastColon].Trim();
                }
                else if (string.Equals(roleSegment, "tenant", StringComparison.OrdinalIgnoreCase))
                {
                    isOp = false;
                    token = rest[..lastColon].Trim();
                }
                else
                {
                    throw new ArgumentException(
                        $"Malformed --auth-token role '{roleSegment}'. Expected 'tenant' or 'operator' (or use structured syntax 'tenant=<id>;token=<secret>;role=<role>;scopes=<s1,s2>').");
                }
            }

            if (string.IsNullOrWhiteSpace(tenantId) || string.IsNullOrWhiteSpace(token))
            {
                throw new ArgumentException("Malformed --auth-token entry: tenant and token must both be non-empty.");
            }

            list.Add(new ConfiguredTenantToken(token, tenantId, $"{tenantId}-api-key", ["*"], isOp));
        }

        return list;
    }

    private static ConfiguredTenantToken ParseStructuredTokenEntry(string entry)
    {
        string? tenantId = null;
        string? token = null;
        string? subject = null;
        var isOp = false;
        string[] scopes = ["*"];

        foreach (var segment in entry.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var eq = segment.IndexOf('=');
            if (eq <= 0 || eq == segment.Length - 1)
            {
                throw new ArgumentException($"Malformed --auth-token segment '{segment}'. Expected 'key=value'.");
            }

            var key = segment[..eq].Trim().ToLowerInvariant();
            var value = segment[(eq + 1)..].Trim();
            switch (key)
            {
                case "tenant":
                    tenantId = value;
                    break;
                case "token":
                    token = value;
                    break;
                case "subject":
                    subject = value;
                    break;
                case "role":
                    if (string.Equals(value, "operator", StringComparison.OrdinalIgnoreCase) ||
                        string.Equals(value, "admin", StringComparison.OrdinalIgnoreCase))
                    {
                        isOp = true;
                    }
                    else if (string.Equals(value, "tenant", StringComparison.OrdinalIgnoreCase))
                    {
                        isOp = false;
                    }
                    else
                    {
                        throw new ArgumentException($"Unsupported --auth-token role '{value}'. Expected 'tenant' or 'operator'.");
                    }

                    break;
                case "scopes":
                    var parsedScopes = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
                    if (parsedScopes.Length == 0)
                    {
                        throw new ArgumentException("--auth-token 'scopes' must contain at least one scope.");
                    }

                    scopes = parsedScopes;
                    break;
                default:
                    throw new ArgumentException($"Unknown --auth-token key '{key}'. Allowed keys: tenant, token, role, scopes, subject.");
            }
        }

        if (string.IsNullOrWhiteSpace(tenantId) || string.IsNullOrWhiteSpace(token))
        {
            throw new ArgumentException("Structured --auth-token entry requires both 'tenant=' and 'token='.");
        }

        return new ConfiguredTenantToken(token, tenantId, string.IsNullOrWhiteSpace(subject) ? $"{tenantId}-api-key" : subject, scopes, isOp);
    }

    private static Dictionary<string, string> ParseWebhookSecrets(string[] rawEntries)
    {
        var dict = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var raw in rawEntries)
        {
            if (string.IsNullOrWhiteSpace(raw))
            {
                throw new ArgumentException("Empty --webhook-secret entry is not allowed.");
            }

            var eq = raw.IndexOf('=');
            if (eq <= 0 || eq == raw.Length - 1)
            {
                throw new ArgumentException("Malformed --webhook-secret entry. Expected '<secretRef>=<secret>'.");
            }

            dict[raw[..eq].Trim()] = raw[(eq + 1)..];
        }

        return dict;
    }

    private static async ValueTask AutoLoadStartupPackagesAsync(
        PluginLifecycleManager lifecycle,
        string? packagesPath,
        CancellationToken ct)
    {
        // Reload any already-registered active/draining versions into memory on startup.
        var existing = await lifecycle.ListVersionsAsync(ct: ct).ConfigureAwait(false);
        foreach (var rec in existing)
        {
            if (rec.State is PluginVersionState.Active or PluginVersionState.Draining)
            {
                _ = await lifecycle.LoadVersionAsync(rec.VersionKey, ct).ConfigureAwait(false);
            }
        }

        if (string.IsNullOrWhiteSpace(packagesPath) || !Directory.Exists(packagesPath))
        {
            return;
        }

        var fullPkgDir = Path.GetFullPath(packagesPath);
        var candidates = new List<string>();
        if (File.Exists(Path.Combine(fullPkgDir, SpiderManifestValidator.ManifestFileName)))
        {
            candidates.Add(fullPkgDir);
        }
        else
        {
            candidates.AddRange(Directory.GetFiles(fullPkgDir, "*.spider", SearchOption.TopDirectoryOnly));
            foreach (var sub in Directory.GetDirectories(fullPkgDir))
            {
                if (File.Exists(Path.Combine(sub, SpiderManifestValidator.ManifestFileName)))
                {
                    candidates.Add(sub);
                }
            }
        }

        foreach (var candidate in candidates)
        {
            var (rec, _) = await lifecycle.RegisterVersionDetailedAsync(candidate, ct).ConfigureAwait(false);
            var loaded = await lifecycle.LoadVersionAsync(rec.VersionKey, ct).ConfigureAwait(false);
            if (loaded.Succeeded && loaded.Record.State != PluginVersionState.Active)
            {
                _ = await lifecycle.ActivateVersionAsync(rec.VersionKey, exclusiveSwitch: false, ct).ConfigureAwait(false);
            }
        }
    }

    private static async Task<(bool Ok, string? OutputDirectory, string? Diagnostics)> BuildCsprojAsync(
        string csprojPath,
        string configuration,
        CancellationToken ct)
    {
        var (buildCode, buildStdout, buildStderr) = await RunDotnetProcessAsync(
            [
                "build",
                csprojPath,
                "-c",
                configuration,
                "--disable-build-servers",
                "-p:UseSharedCompilation=false",
            ],
            DotnetBuildTimeout,
            ct).ConfigureAwait(false);

        if (buildCode != 0)
        {
            var combined = string.IsNullOrWhiteSpace(buildStderr) ? buildStdout : $"{buildStdout}\n{buildStderr}";
            return (false, null, TruncateAndRedactString(combined));
        }

        // Resolve the true MSBuild TargetDir instead of hardcoding bin/<configuration>/net11.0 (OC-03).
        var (propCode, propStdout, propStderr) = await RunDotnetProcessAsync(
            [
                "msbuild",
                csprojPath,
                $"-p:Configuration={configuration}",
                "-getProperty:TargetDir",
                "--disable-build-servers",
            ],
            TimeSpan.FromSeconds(60),
            ct).ConfigureAwait(false);

        if (propCode == 0)
        {
            var resolvedTargetDir = propStdout.Trim().TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            if (!string.IsNullOrWhiteSpace(resolvedTargetDir) && Directory.Exists(resolvedTargetDir))
            {
                return (true, resolvedTargetDir, null);
            }
        }

        var fallbackOutDir = Path.Combine(Path.GetDirectoryName(csprojPath)!, "bin", configuration, "net11.0");
        if (Directory.Exists(fallbackOutDir))
        {
            return (true, fallbackOutDir, null);
        }

        return (false, null, $"Could not resolve build output directory for '{csprojPath}': {TruncateAndRedactString(propStderr)}");
    }

    private static async Task<(int ExitCode, string Stdout, string Stderr)> RunDotnetProcessAsync(
        string[] arguments,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var startInfo = new ProcessStartInfo(ResolveDotnetExecutable())
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };

        foreach (var arg in arguments)
        {
            startInfo.ArgumentList.Add(arg);
        }

        using var process = Process.Start(startInfo)
            ?? throw new InvalidOperationException("Failed to start dotnet CLI process.");

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(timeout);

        using var killRegistration = timeoutCts.Token.Register(() =>
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }
            }
            catch (InvalidOperationException)
            {
                // Process already exited.
            }
        });

        var stdoutTask = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
        var stderrTask = process.StandardError.ReadToEndAsync(CancellationToken.None);

        try
        {
            await process.WaitForExitAsync(timeoutCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }
            }
            catch (InvalidOperationException)
            {
                // Process already exited.
            }

            if (ct.IsCancellationRequested)
            {
                throw;
            }

            return (-1, string.Empty, $"dotnet process timed out after {timeout.TotalSeconds:F0}s.");
        }

        var stdoutText = await stdoutTask.ConfigureAwait(false);
        var stderrText = await stderrTask.ConfigureAwait(false);
        return (process.ExitCode, stdoutText, stderrText);
    }

    private static bool TryProbeStoreWritable(string resolvedStore, out string? error)
    {
        try
        {
            Directory.CreateDirectory(resolvedStore);
            var probeFile = Path.Combine(resolvedStore, $".health-probe-{Guid.NewGuid():N}.tmp");
            File.WriteAllText(probeFile, "ok", Encoding.UTF8);
            File.Delete(probeFile);
            error = null;
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            error = ex.Message;
            return false;
        }
    }

    private static string ResolveDotnetExecutable()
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

    private static PluginExecutionLease AcquireRequiredLease(CollectibleAlcPluginLoader loader, PackageVersionKey key)
    {
        if (!loader.TryAcquireExecutionLease(key, out var lease) || lease is null)
        {
            throw new InvalidOperationException($"Failed to acquire execution lease for '{key}'.");
        }

        return lease;
    }

    private static byte[] ReadInputBytes(string? inputArg)
    {
        if (string.IsNullOrWhiteSpace(inputArg))
        {
            return [];
        }

        if (File.Exists(inputArg))
        {
            return File.ReadAllBytes(inputArg);
        }

        return Encoding.UTF8.GetBytes(inputArg);
    }

    private static string TruncateAndRedactUtf8(ReadOnlySpan<byte> utf8)
    {
        var truncated = utf8.Length > MaxPreviewBytes;
        var slice = truncated ? utf8[..MaxPreviewBytes] : utf8;
        var text = Encoding.UTF8.GetString(slice);
        var redacted = SensitiveDataRedactor.SanitizeInlineText(text, MaxPreviewBytes);
        return truncated
            ? string.Create(CultureInfo.InvariantCulture, $"{redacted}... [truncated {utf8.Length - MaxPreviewBytes} bytes]")
            : redacted;
    }

    private static string TruncateAndRedactString(string text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return string.Empty;
        }

        return SensitiveDataRedactor.SanitizeInlineText(text, MaxPreviewBytes);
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
        catch (IOException)
        {
            // Best-effort cleanup of ephemeral test store.
        }
        catch (UnauthorizedAccessException)
        {
            // Best-effort cleanup of ephemeral test store.
        }
    }
}
