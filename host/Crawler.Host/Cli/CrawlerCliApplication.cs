using System.CommandLine;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Json;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.Composition;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Hosting.Plugins.Registry;
using Crawler.Runtime.Execution;
using Crawler.Runtime.Observability;
using Crawler.Transport.Http;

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
    /// Builds the configured ASP.NET Core <see cref="WebApplication"/> for <c>crawler serve</c> with
    /// real store-health and graceful-stopping readiness semantics (<c>/health/live</c>, <c>/health/ready</c>, <c>/v1/capabilities</c>).
    /// </summary>
    public static WebApplication BuildServeWebApplication(
        string role,
        string urls,
        string storePath,
        Action<WebApplicationBuilder>? configureBuilder = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(role);
        ArgumentException.ThrowIfNullOrWhiteSpace(urls);
        ArgumentException.ThrowIfNullOrWhiteSpace(storePath);

        var resolvedStore = Path.GetFullPath(storePath);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls(urls);
        builder.Services.AddCrawlerVerticalSlice();
        builder.Services.AddCrawlerPluginRuntime(p => p.StoreRootPath = resolvedStore);
        configureBuilder?.Invoke(builder);

        var app = builder.Build();

        app.MapGet("/health/live", () => Results.Ok(new { status = "live", role }));
        app.MapGet("/health/ready", (IHostApplicationLifetime lifetime) =>
        {
            if (lifetime.ApplicationStopping.IsCancellationRequested)
            {
                return Results.Json(
                    new { status = "not_ready", reason = "host_stopping", role },
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }

            if (!TryProbeStoreWritable(resolvedStore, out var probeError))
            {
                return Results.Json(
                    new
                    {
                        status = "not_ready",
                        reason = "store_unwritable",
                        role,
                        error = SensitiveDataRedactor.SanitizeInlineText(probeError, 256),
                    },
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }

            return Results.Ok(new { status = "ready", role });
        });
        app.MapGet("/v1/capabilities", () => Results.Ok(new
        {
            host = HostAssemblyMarker.AssemblyName,
            role,
            sdkVersion = PluginPackagingOptions.DefaultSdkVersion,
            runtime = RuntimeInformation.FrameworkDescription,
            plugins = "collectible-alc",
        }));

        return app;
    }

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
        var cmd = new Command("serve", "Start Crawler.Host as an ASP.NET Core Host service.");

        var roleOpt = new Option<string>("--role")
        {
            Description = "Host execution role: api, coordinator, worker, or all.",
            DefaultValueFactory = _ => "all",
        };
        roleOpt.AcceptOnlyFromAmong("api", "coordinator", "worker", "all");

        var urlsOpt = new Option<string>("--urls")
        {
            Description = "HTTP listener URLs (e.g., http://127.0.0.1:5080).",
            DefaultValueFactory = _ => "http://127.0.0.1:5080",
        };
        var storeOpt = CreateStoreOption();

        cmd.Add(roleOpt);
        cmd.Add(urlsOpt);
        cmd.Add(storeOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var role = parseResult.GetRequiredValue(roleOpt);
            var urls = parseResult.GetRequiredValue(urlsOpt);
            var storePath = parseResult.GetRequiredValue(storeOpt);

            _ = errorOutput;
            await using var app = BuildServeWebApplication(role, urls, storePath);
            var lifecycle = app.Services.GetRequiredService<PluginLifecycleManager>();
            await lifecycle.InitializeFromStoreAsync(ct).ConfigureAwait(false);

            // Emit startup JSON ONLY after Kestrel successfully binds (preventing double JSON on bind failure, OC-09).
            using var startedReg = app.Lifetime.ApplicationStarted.Register(() =>
            {
                CliJsonOutput.WriteSuccess(output, new
                {
                    ok = true,
                    command = "serve",
                    status = "started",
                    role,
                    urls = app.Urls.Count > 0 ? app.Urls.ToArray() : [urls],
                    storeRoot = Path.GetFullPath(storePath),
                });
            });

            try
            {
                await app.RunAsync(ct).ConfigureAwait(false);
            }
            finally
            {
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
        var endpointOpt = CreateEndpointOption();

        cmd.Add(spiderOpt);
        cmd.Add(opOpt);
        cmd.Add(inputOpt);
        cmd.Add(endpointOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "run");
            }

            var spiderId = parseResult.GetRequiredValue(spiderOpt);
            var operationId = parseResult.GetValue(opOpt);
            var inputRaw = parseResult.GetValue(inputOpt);
            var body = new
            {
                spiderId,
                operationId,
                input = string.IsNullOrWhiteSpace(inputRaw) ? null : Encoding.UTF8.GetString(ReadInputBytes(inputRaw)),
            };

            return await SendRemoteControlRequestAsync(output, "run", HttpMethod.Post, endpoint, "/v1/runs", body, ct)
                .ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildStatusCommand(TextWriter output)
    {
        var cmd = new Command("status", "Query Run status and progress from a running Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var endpointOpt = CreateEndpointOption();

        cmd.Add(runOpt);
        cmd.Add(endpointOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "status");
            }

            var runId = parseResult.GetRequiredValue(runOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "status",
                HttpMethod.Get,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}",
                payload: null,
                ct).ConfigureAwait(false);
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
        var endpointOpt = CreateEndpointOption();

        cmd.Add(runOpt);
        cmd.Add(modeOpt);
        cmd.Add(endpointOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "pause");
            }

            var runId = parseResult.GetRequiredValue(runOpt);
            var mode = parseResult.GetRequiredValue(modeOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "pause",
                HttpMethod.Post,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}/pause",
                new { mode },
                ct).ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildResumeCommand(TextWriter output)
    {
        var cmd = new Command("resume", "Resume a paused Run on a Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var endpointOpt = CreateEndpointOption();

        cmd.Add(runOpt);
        cmd.Add(endpointOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "resume");
            }

            var runId = parseResult.GetRequiredValue(runOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "resume",
                HttpMethod.Post,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}/resume",
                new { },
                ct).ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildCancelCommand(TextWriter output)
    {
        var cmd = new Command("cancel", "Cancel a Run on a Crawler.Host API endpoint.");
        var runOpt = new Option<string>("--run") { Description = "Run identifier.", Required = true };
        var endpointOpt = CreateEndpointOption();

        cmd.Add(runOpt);
        cmd.Add(endpointOpt);

        cmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "cancel");
            }

            var runId = parseResult.GetRequiredValue(runOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "cancel",
                HttpMethod.Post,
                endpoint,
                $"/v1/runs/{Uri.EscapeDataString(runId)}/cancel",
                new { },
                ct).ConfigureAwait(false);
        });

        return cmd;
    }

    private static Command BuildMigrateCommand(TextWriter output)
    {
        var cmd = new Command("migrate", "Execute database schema migrations for the configured persistence adapter.");
        var providerOpt = new Option<string>("--provider")
        {
            Description = "Persistence provider: sqlite or postgresql.",
            DefaultValueFactory = _ => "sqlite",
        };
        providerOpt.AcceptOnlyFromAmong("sqlite", "postgresql");

        var csOpt = new Option<string?>("--connection-string")
        {
            Description = "Database connection string (or set CRAWLER_DB_CONNECTION_STRING).",
        };

        cmd.Add(providerOpt);
        cmd.Add(csOpt);

        cmd.SetAction(parseResult =>
        {
            var provider = parseResult.GetRequiredValue(providerOpt);
            var connectionString = parseResult.GetValue(csOpt)
                ?? Environment.GetEnvironmentVariable("CRAWLER_DB_CONNECTION_STRING");

            if (string.IsNullOrWhiteSpace(connectionString))
            {
                return CliJsonOutput.WriteError(
                    output,
                    "migrate",
                    "MISSING_CONNECTION_STRING",
                    $"Provider '{provider}' requires --connection-string or CRAWLER_DB_CONNECTION_STRING.",
                    CliJsonOutput.ExitInvalidArguments);
            }

            return CliJsonOutput.WriteError(
                output,
                "migrate",
                "MIGRATIONS_PENDING_WP02",
                $"Persistence schema migrations for provider '{provider}' are scheduled in WP02 (SQLite/PostgreSQL runtime/frontier schema).",
                CliJsonOutput.ExitRuntimeError);
        });

        return cmd;
    }

    private static Command BuildWorkerCommand(TextWriter output)
    {
        var workerCmd = new Command("worker", "Manage Worker node lifecycle operations.");
        var drainCmd = new Command("drain", "Request graceful drain of a Worker node via Crawler.Host API.");

        var workerOpt = new Option<string>("--worker") { Description = "Worker node identifier.", Required = true };
        var endpointOpt = CreateEndpointOption();

        drainCmd.Add(workerOpt);
        drainCmd.Add(endpointOpt);

        drainCmd.SetAction(async (parseResult, ct) =>
        {
            var endpoint = ResolveEndpoint(parseResult.GetValue(endpointOpt));
            if (endpoint is null)
            {
                return WriteMissingEndpointError(output, "worker drain");
            }

            var workerId = parseResult.GetRequiredValue(workerOpt);
            return await SendRemoteControlRequestAsync(
                output,
                "worker drain",
                HttpMethod.Post,
                endpoint,
                $"/v1/workers/{Uri.EscapeDataString(workerId)}/drain",
                new { },
                ct).ConfigureAwait(false);
        });

        workerCmd.Add(drainCmd);
        return workerCmd;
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
        CancellationToken ct)
    {
        var redactedEndpoint = SensitiveDataRedactor.RedactUri(baseEndpoint);
        try
        {
            using var client = new HttpClient { BaseAddress = baseEndpoint, Timeout = TimeSpan.FromSeconds(15) };
            using var request = new HttpRequestMessage(method, relativePath);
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
