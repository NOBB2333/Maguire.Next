using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Generators;
using Crawler.Hosting.Plugins.Development;
using Crawler.Hosting.Plugins.Discovery;
using Crawler.Hosting.Plugins.Lifecycle;
using Crawler.Hosting.Plugins.Loading;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Hosting.Plugins.Registry;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Serialization;
using Crawler.Sdk.Spiders;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Emit;
using Xunit;
using Xunit.Abstractions;

namespace Crawler.Tests.Unit;

/// <summary>
/// Host-side interface residing in <see cref="System.Runtime.Loader.AssemblyLoadContext.Default"/>
/// used to verify polymorphic plugin DTO serialization without ALC pinning (OC-01).
/// </summary>
public interface IHostPolymorphicPayload
{
    string Sku { get; }
}

public sealed class PluginPackagingAndLifecycleTests : IDisposable
{
    private readonly ITestOutputHelper _output;
    private readonly string _tempRoot;
    private readonly List<MetadataReference> _baseReferences;

    public PluginPackagingAndLifecycleTests(ITestOutputHelper output)
    {
        _output = output;
        _tempRoot = Path.Combine(Path.GetTempPath(), $"crawler-d05-d06-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempRoot);
        _baseReferences = CollectBaseMetadataReferences();
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempRoot))
        {
            Directory.Delete(_tempRoot, recursive: true);
        }
    }

    [Fact]
    public async Task D05_DirectoryPackage_And_SpiderZip_ProduceIdenticalSha256Hash_Registrations_AndPdbSymbols()
    {
        var buildDir = Path.Combine(_tempRoot, "pkg-build");
        var archivePath = Path.Combine(_tempRoot, "out", "product.catalog-1.0.0.spider");
        var storeFromDir = Path.Combine(_tempRoot, "store-dir");
        var storeFromZip = Path.Combine(_tempRoot, "store-zip");

        CompileSpiderPackage(
            outputDir: buildDir,
            packageId: "product.catalog",
            version: "1.0.0",
            spiderId: "catalog",
            assemblyName: "Product.Catalog.Spider",
            returnTag: "from-v1",
            includeConfigSchema: true);

        var packer = new SpiderPackagePacker(new PluginPackagingOptions());
        var packed = await packer.PackDirectoryAsync(buildDir, archivePath);

        using var dirInstaller = new SpiderPackageStagingInstaller(new PluginPackagingOptions { StoreRootPath = storeFromDir });
        using var zipInstaller = new SpiderPackageStagingInstaller(new PluginPackagingOptions { StoreRootPath = storeFromZip });

        var installedFromDir = await dirInstaller.InstallAsync(buildDir);
        var installedFromZip = await zipInstaller.InstallAsync(packed.ArchivePath);

        Assert.Equal(packed.VersionKey.ContentHash, installedFromDir.VersionKey.ContentHash);
        Assert.Equal(installedFromDir.VersionKey, installedFromZip.VersionKey);
        Assert.Equal(installedFromDir.FileCount, installedFromZip.FileCount);
        Assert.Equal(installedFromDir.TotalBytes, installedFromZip.TotalBytes);

        var loaderA = new CollectibleAlcPluginLoader(new PluginPackagingOptions { StoreRootPath = storeFromDir });
        var loaderB = new CollectibleAlcPluginLoader(new PluginPackagingOptions { StoreRootPath = storeFromZip });

        var loadA = await loaderA.LoadAsync(installedFromDir.InstalledDirectory, installedFromDir.Manifest, installedFromDir.VersionKey);
        var loadB = await loaderB.LoadAsync(installedFromZip.InstalledDirectory, installedFromZip.Manifest, installedFromZip.VersionKey);

        Assert.True(loadA.Succeeded, loadA.ErrorMessage);
        Assert.True(loadB.Succeeded, loadB.ErrorMessage);
        Assert.Single(loadA.Spiders);
        Assert.Single(loadB.Spiders);
        Assert.Equal(loadA.Spiders[0].SpiderId, loadB.Spiders[0].SpiderId);
        Assert.Equal(loadA.Spiders[0].PackageVersion, loadB.Spiders[0].PackageVersion);
        Assert.Equal(
            loadA.Spiders[0].Operations.Select(static o => o.OperationId),
            loadB.Spiders[0].Operations.Select(static o => o.OperationId));
        Assert.Equal(
            loadA.Spiders[0].Handlers.Select(static h => h.HandlerId),
            loadB.Spiders[0].Handlers.Select(static h => h.HandlerId));

        var traceOutput = await ExecuteEchoOperationNoInlineAsync(loaderB, installedFromZip.VersionKey, new SpiderId("catalog"), "sku-1");
        Assert.Contains("from-v1", traceOutput, StringComparison.Ordinal);
        Assert.Contains("Product.Catalog.Spider.cs:", traceOutput, StringComparison.Ordinal);

        var unloadA = await loaderA.UnloadAsync(installedFromDir.VersionKey);
        var unloadB = await loaderB.UnloadAsync(installedFromZip.VersionKey);
        Assert.True(unloadA.Succeeded, unloadA.ErrorMessage);
        Assert.True(unloadB.Succeeded, unloadB.ErrorMessage);
        Assert.False(loaderA.IsUnloadStillAlive(installedFromDir.VersionKey));
        Assert.False(loaderB.IsUnloadStillAlive(installedFromZip.VersionKey));
    }

    [Fact]
    public async Task D05_ConflictingSameNamedPrivateDependencies_V1AndV2_LoadAndExecuteSimultaneouslyWithoutCollision()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-dep-isolation");
        var pkgAlphaDir = Path.Combine(_tempRoot, "pkg-alpha");
        var pkgBetaDir = Path.Combine(_tempRoot, "pkg-beta");

        var helperV1Path = CompilePrivateHelperDll(pkgAlphaDir, assemblyVersion: "1.0.0.0", helperReturnTag: "helper-v1");
        var helperV2Path = CompilePrivateHelperDll(pkgBetaDir, assemblyVersion: "2.0.0.0", helperReturnTag: "helper-v2");

        CompileSpiderPackageWithHelper(
            outputDir: pkgAlphaDir,
            packageId: "alpha.pkg",
            version: "1.0.0",
            spiderId: "alpha.spider",
            assemblyName: "Alpha.Plugin",
            helperDllPath: helperV1Path);

        CompileSpiderPackageWithHelper(
            outputDir: pkgBetaDir,
            packageId: "beta.pkg",
            version: "1.0.0",
            spiderId: "beta.spider",
            assemblyName: "Beta.Plugin",
            helperDllPath: helperV2Path);

        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var alphaReg = await lifecycle.RegisterVersionAsync(pkgAlphaDir);
        var betaReg = await lifecycle.RegisterVersionAsync(pkgBetaDir);

        var alphaLoad = await lifecycle.LoadVersionAsync(alphaReg.VersionKey);
        var betaLoad = await lifecycle.LoadVersionAsync(betaReg.VersionKey);
        Assert.True(alphaLoad.Succeeded, alphaLoad.ErrorMessage);
        Assert.True(betaLoad.Succeeded, betaLoad.ErrorMessage);

        await lifecycle.ActivateVersionAsync(alphaReg.VersionKey);
        await lifecycle.ActivateVersionAsync(betaReg.VersionKey);

        var (alphaOut, betaOut) = await ExecuteTwoHelperPluginsConcurrentlyNoInlineAsync(
            loader,
            alphaReg.VersionKey,
            new SpiderId("alpha.spider"),
            betaReg.VersionKey,
            new SpiderId("beta.spider"));

        Assert.Contains("helper-v1", alphaOut, StringComparison.Ordinal);
        Assert.DoesNotContain("helper-v2", alphaOut, StringComparison.Ordinal);
        Assert.Contains("helper-v2", betaOut, StringComparison.Ordinal);
        Assert.DoesNotContain("helper-v1", betaOut, StringComparison.Ordinal);

        await lifecycle.DrainVersionAsync(alphaReg.VersionKey);
        await lifecycle.DrainVersionAsync(betaReg.VersionKey);
        var unloadAlpha = await lifecycle.UnloadVersionAsync(alphaReg.VersionKey);
        var unloadBeta = await lifecycle.UnloadVersionAsync(betaReg.VersionKey);

        Assert.True(unloadAlpha.Succeeded, unloadAlpha.ErrorMessage);
        Assert.True(unloadBeta.Succeeded, unloadBeta.ErrorMessage);
    }

    [Fact]
    public async Task D05_HostileMalformedCorruptAndDuplicateHashPackages_AreRejectedCleanly()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-security");
        var options = new PluginPackagingOptions
        {
            StoreRootPath = storeRoot,
            MaxArchiveEntries = 32,
            MaxSingleEntryBytes = 64 * 1024,
            MaxUncompressedArchiveBytes = 128 * 1024,
        };

        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        // 1. Corrupt ZIP bytes.
        var corruptZip = Path.Combine(_tempRoot, "corrupt.spider");
        await File.WriteAllBytesAsync(corruptZip, "NOT_A_VALID_ZIP_ARCHIVE_0123456789"u8.ToArray());
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(corruptZip));

        // 2. Zip-slip traversal attack (../escape.dll).
        var zipSlipPath = Path.Combine(_tempRoot, "zipslip.spider");
        CreateRawZip(zipSlipPath, ("../escaped.dll", "MZ_EVIL"u8.ToArray()));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(zipSlipPath));
        Assert.False(File.Exists(Path.Combine(options.ResolvedStagingRootPath, "escaped.dll")));

        // 3. Single-entry zip-bomb exceeding MaxSingleEntryBytes (256 KiB zeros compresses to <1 KiB).
        var zipBombPath = Path.Combine(_tempRoot, "zipbomb.spider");
        CreateRawZip(zipBombPath, ("bomb.bin", new byte[256 * 1024]));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(zipBombPath));

        // 4. Multi-entry cumulative zip-bomb (4 x 40 KiB = 160 KiB > 128 KiB total cap, each < 64 KiB single cap).
        var multiBombPath = Path.Combine(_tempRoot, "multibomb.spider");
        CreateRawZip(
            multiBombPath,
            ("a.bin", new byte[40 * 1024]),
            ("b.bin", new byte[40 * 1024]),
            ("c.bin", new byte[40 * 1024]),
            ("d.bin", new byte[40 * 1024]));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(multiBombPath));

        // 5. Directory-entry bomb exceeding MaxArchiveEntries (OC-04).
        var dirBombPath = Path.Combine(_tempRoot, "dirbomb.spider");
        CreateRawZip(
            dirBombPath,
            Enumerable.Range(0, 40).Select(i => ($"d{i}/", Array.Empty<byte>())).ToArray());
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(dirBombPath));

        // 6. Root "/" archive entry rejected (OC-04).
        var rootEntryZip = Path.Combine(_tempRoot, "rootentry.spider");
        CreateRawZip(rootEntryZip, ("/", Array.Empty<byte>()));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(rootEntryZip));

        // 7. Unix symlink ZIP entry (S_IFLNK = 0xA000) rejected (OC-04).
        var symlinkZipPath = Path.Combine(_tempRoot, "symlink.spider");
        CreateRawZipWithExternalAttributes(symlinkZipPath, ("link.dll", "target"u8.ToArray(), 0xA1FF << 16));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(symlinkZipPath));

        // 8. Windows reserved device names & trailing dot/space segments rejected (OC-04).
        var reservedZipPath = Path.Combine(_tempRoot, "reserved.spider");
        CreateRawZip(reservedZipPath, ("CON.dll", new byte[128]));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(reservedZipPath));

        var trailingDotZipPath = Path.Combine(_tempRoot, "trailingdot.spider");
        CreateRawZip(trailingDotZipPath, ("sub./file.dll", new byte[128]));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(trailingDotZipPath));

        // 9. Non-managed PE fake "MZ" DLL rejected via PEReader (OC-11).
        var fakeMzDir = Path.Combine(_tempRoot, "fake-mz");
        Directory.CreateDirectory(fakeMzDir);
        var fakeMzBytes = new byte[128];
        fakeMzBytes[0] = (byte)'M';
        fakeMzBytes[1] = (byte)'Z';
        await File.WriteAllBytesAsync(Path.Combine(fakeMzDir, "Fake.dll"), fakeMzBytes);
        await File.WriteAllTextAsync(
            Path.Combine(fakeMzDir, "spider.json"),
            """{"manifestVersion":1,"packageId":"bad.fakemz","version":"1.0.0","sdkVersion":"0.1.0","runtime":"managed","entryAssembly":"Fake.dll","entryType":"Bad.Reg","spiders":[{"id":"s1","operations":["op1"]}]}""");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(fakeMzDir));

        // 10. Missing spider.json & missing entryAssembly.
        var noManifestDir = Path.Combine(_tempRoot, "no-manifest");
        Directory.CreateDirectory(noManifestDir);
        await File.WriteAllBytesAsync(Path.Combine(noManifestDir, "Empty.dll"), new byte[128]);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(noManifestDir));

        var missingEntryDir = Path.Combine(_tempRoot, "missing-entry");
        Directory.CreateDirectory(missingEntryDir);
        await File.WriteAllTextAsync(
            Path.Combine(missingEntryDir, "spider.json"),
            """{"manifestVersion":1,"packageId":"bad.missing","version":"1.0.0","sdkVersion":"0.1.0","runtime":"managed","entryAssembly":"Missing.dll","entryType":"Bad.Reg","spiders":[{"id":"s1","operations":["op1"]}]}""");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(missingEntryDir));

        // 11. Incompatible sdkVersion, traversal schema, and host runtime dump.
        var badSdkDir = Path.Combine(_tempRoot, "bad-sdk");
        CompileSpiderPackage(badSdkDir, "bad.sdk", "1.0.0", "bad.sdk.spider", "Bad.Sdk.Spider", "x", sdkVersionOverride: "9.9.9");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(badSdkDir));

        var badSchemaDir = Path.Combine(_tempRoot, "bad-schema");
        CompileSpiderPackage(badSchemaDir, "bad.schema", "1.0.0", "bad.schema.spider", "Bad.Schema.Spider", "x", configSchemaOverride: "../outside.json");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(badSchemaDir));

        var runtimeDumpDir = Path.Combine(_tempRoot, "runtime-dump");
        CompileSpiderPackage(runtimeDumpDir, "bad.runtime", "1.0.0", "bad.rt.spider", "Bad.Rt.Spider", "x");
        await File.WriteAllBytesAsync(Path.Combine(runtimeDumpDir, "System.Private.CoreLib.dll"), new byte[128]);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await installer.InstallAsync(runtimeDumpDir));

        // 12. Duplicate (PackageId, Version) with DIFFERENT hash rejected; IDENTICAL hash idempotent; case-collision rejected (OC-04).
        var validV1A = Path.Combine(_tempRoot, "dup-v1-a");
        var validV1B = Path.Combine(_tempRoot, "dup-v1-b");
        var caseCollideDir = Path.Combine(_tempRoot, "dup-v1-case");
        CompileSpiderPackage(validV1A, "Dup.Pkg", "1.0.0", "dup.spider", "Dup.Spider", "payload-A");
        CompileSpiderPackage(validV1B, "Dup.Pkg", "1.0.0", "dup.spider", "Dup.Spider", "payload-B");
        CompileSpiderPackage(caseCollideDir, "dup.pkg", "1.0.0", "dup.spider", "Dup.Spider", "payload-A");

        var firstInstall = await installer.InstallAsync(validV1A);
        Assert.False(firstInstall.WasAlreadyInstalled);

        var idempotentInstall = await installer.InstallAsync(validV1A);
        Assert.True(idempotentInstall.WasAlreadyInstalled);
        Assert.Equal(firstInstall.VersionKey, idempotentInstall.VersionKey);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await installer.InstallAsync(validV1B));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await installer.InstallAsync(caseCollideDir));

        // 13. Staging directory MUST be completely clean (zero leftover stage-* dirs after all failures).
        Assert.Empty(Directory.EnumerateDirectories(options.ResolvedStagingRootPath));

        // 14. Manifest-vs-Assembly mismatch fails load cleanly and unloads temporary ALC.
        var mismatchDir = Path.Combine(_tempRoot, "mismatch-pkg");
        CompileSpiderPackage(
            mismatchDir,
            "mismatch.pkg",
            "1.0.0",
            "mismatch.spider",
            "Mismatch.Spider",
            "x",
            manifestOperationsOverride: ["echo", "undeclared.ghost.op"]);
        var mismatchRec = await lifecycle.RegisterVersionAsync(mismatchDir);
        var mismatchLoad = await lifecycle.LoadVersionAsync(mismatchRec.VersionKey);
        Assert.False(mismatchLoad.Succeeded);
        Assert.Equal(PluginVersionState.LoadFailed, mismatchLoad.Record.State);
        Assert.Contains("do not match registered operations", mismatchLoad.ErrorMessage, StringComparison.OrdinalIgnoreCase);

        // 15. Reconciler ignores .tmp/.crdownload half-written files & loose .dlls and preserves previously active version.
        var dropDir = Path.Combine(_tempRoot, "drop");
        Directory.CreateDirectory(dropDir);
        await File.WriteAllBytesAsync(Path.Combine(dropDir, "half-written.spider.tmp"), "partial"u8.ToArray());
        await File.WriteAllBytesAsync(Path.Combine(dropDir, "downloading.spider.crdownload"), "partial"u8.ToArray());
        await File.WriteAllBytesAsync(Path.Combine(dropDir, "random-loose.dll"), "MZ_LOOSE"u8.ToArray());
        await File.WriteAllBytesAsync(Path.Combine(dropDir, "broken.spider"), "CORRUPT_ZIP"u8.ToArray());

        var goodV1Dir = Path.Combine(_tempRoot, "reconcile-good");
        CompileSpiderPackage(goodV1Dir, "reconcile.pkg", "1.0.0", "reconcile.spider", "Reconcile.Spider", "good-v1");
        var packer = new SpiderPackagePacker(options);
        await packer.PackDirectoryAsync(goodV1Dir, dropDir);

        var reconciler = new PackageDirectoryReconciler(lifecycle, new PackageReconciliationOptions { AutoActivate = true });
        var report = await reconciler.ReconcileAsync(dropDir);
        Assert.Equal(1, report.InstalledCount);
        Assert.Equal(1, report.ActivatedCount);
        Assert.Equal(3, report.SkippedCount); // .tmp, .crdownload, loose .dll
        Assert.Equal(1, report.FailedCount); // broken.spider

        var activeGood = await lifecycle.GetActiveVersionAsync(new SpiderId("reconcile.spider"));
        Assert.NotNull(activeGood);
        Assert.Equal("1.0.0", activeGood!.VersionKey.Version);

        // Second reconcile pass after draining MUST NOT re-activate Draining version (OC-08 no flapping)!
        await lifecycle.DrainVersionAsync(activeGood.VersionKey);
        var secondReport = await reconciler.ReconcileAsync(dropDir);
        Assert.Equal(0, secondReport.InstalledCount);
        Assert.Equal(0, secondReport.ActivatedCount);
        Assert.Equal(PluginVersionState.Draining, (await lifecycle.GetVersionAsync(activeGood.VersionKey))!.State);

        var unloaded = await lifecycle.UnloadVersionAsync(activeGood.VersionKey);
        Assert.True(unloaded.Succeeded, unloaded.ErrorMessage);
    }

    [Fact]
    public async Task D05_DevelopmentPackages_AndSessions_StayIsolatedFromFormalRegistry_AndCleanupDiskArtifacts()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-dev-iso");
        var fakeTime = new MutableTimeProvider(new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero));
        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };

        using var installer = new SpiderPackageStagingInstaller(options);
        var formalLoader = new CollectibleAlcPluginLoader(options, fakeTime);
        using var formalRegistry = new PluginLifecycleManager(formalLoader, installer, timeProvider: fakeTime);
        using var devManager = new DevelopmentSessionManager(installer, new DevelopmentSessionOptions { DefaultTtl = TimeSpan.FromMinutes(30) }, fakeTime);

        var session = await devManager.CreateSessionAsync("alice", requestedSessionId: "sess01");
        var devVersion = await devManager.AllocateNextDevVersionAsync(session.SessionId);
        Assert.Equal("dev.sess01.1", devVersion);

        var devPkgDir = Path.Combine(_tempRoot, "dev-pkg-1");
        CompileSpiderPackage(devPkgDir, "catalog.dev", devVersion, "catalog.spider", "Catalog.Dev.Spider", "dev-tag-1");

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await formalRegistry.RegisterVersionAsync(devPkgDir));
        Assert.Empty(await formalRegistry.ListVersionsAsync());
        Assert.Empty(await formalRegistry.ListActiveRoutesAsync());

        var devLoad = await devManager.InstallAndLoadDevPackageAsync(session.SessionId, devPkgDir);
        Assert.True(devLoad.Succeeded, devLoad.ErrorMessage);
        Assert.Contains("dev-packages", devLoad.Record.ArtifactPath, StringComparison.OrdinalIgnoreCase);
        var devArtifactDir = devLoad.Record.ArtifactPath;
        Assert.True(Directory.Exists(devArtifactDir));

        var devResult = await ExecuteDevSessionEchoNoInlineAsync(devManager, session.SessionId, new SpiderId("catalog.spider"), "item-dev");
        Assert.Contains("dev-tag-1", devResult, StringComparison.Ordinal);

        Assert.Empty(await formalRegistry.ListVersionsAsync());
        Assert.Empty(await formalRegistry.ListActiveRoutesAsync());

        // Advance time past TTL -> ExpireStaleSessionsAsync unloads ALC, deletes dev-packages artifact, and removes workspace (OC-10).
        fakeTime.Advance(TimeSpan.FromMinutes(31));
        var expired = await devManager.ExpireStaleSessionsAsync();
        Assert.Contains("sess01", expired);
        Assert.Null(await devManager.GetSessionAsync("sess01"));
        Assert.False(Directory.Exists(session.WorkspaceDirectory));
        Assert.False(Directory.Exists(devArtifactDir));
        Assert.Empty(await devManager.ListFailedDevUnloadsAsync());
    }

    [Fact]
    public async Task D06_MultiVersionCoexistence_GracefulDrain_Rollback_AndExclusiveSwitch()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-multiversion");
        var v1Dir = Path.Combine(_tempRoot, "mv-v1");
        var v2Dir = Path.Combine(_tempRoot, "mv-v2");

        CompileSpiderPackage(v1Dir, "product.catalog", "1.0.0", "catalog", "Product.Catalog.Spider", "v1-impl");
        CompileSpiderPackage(v2Dir, "product.catalog", "2.0.0", "catalog", "Product.Catalog.Spider", "v2-impl");

        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var spiderId = new SpiderId("catalog");

        var v1Reg = await lifecycle.RegisterVersionAsync(v1Dir);
        Assert.True((await lifecycle.LoadVersionAsync(v1Reg.VersionKey)).Succeeded);
        await lifecycle.ActivateVersionAsync(v1Reg.VersionKey);

        var runV1 = new RunId("run-v1");
        var pinV1 = await lifecycle.PinNewRunToDefaultRouteAsync(runV1, spiderId);
        Assert.Equal(v1Reg.VersionKey, pinV1.VersionKey);

        var v2Reg = await lifecycle.RegisterVersionAsync(v2Dir);
        Assert.True((await lifecycle.LoadVersionAsync(v2Reg.VersionKey)).Succeeded);
        await lifecycle.ActivateVersionAsync(v2Reg.VersionKey, exclusiveSwitch: false);

        Assert.Equal(PluginVersionState.Draining, (await lifecycle.GetVersionAsync(v1Reg.VersionKey))!.State);
        Assert.Equal(PluginVersionState.Active, (await lifecycle.GetVersionAsync(v2Reg.VersionKey))!.State);
        Assert.Equal(v2Reg.VersionKey, (await lifecycle.GetActiveVersionAsync(spiderId))!.VersionKey);

        var runV2 = new RunId("run-v2");
        var pinV2 = await lifecycle.PinNewRunToDefaultRouteAsync(runV2, spiderId);
        Assert.Equal(v2Reg.VersionKey, pinV2.VersionKey);

        var (v1OpOut, v1ChildOut) = await ExecuteRunOpAndChildHandlerNoInlineAsync(lifecycle, runV1, spiderId, "sku-old");
        Assert.Contains("v1-impl", v1OpOut, StringComparison.Ordinal);
        Assert.Contains("v1-impl:child", v1ChildOut, StringComparison.Ordinal);

        var (v2OpOut, v2ChildOut) = await ExecuteRunOpAndChildHandlerNoInlineAsync(lifecycle, runV2, spiderId, "sku-new");
        Assert.Contains("v2-impl", v2OpOut, StringComparison.Ordinal);
        Assert.Contains("v2-impl:child", v2ChildOut, StringComparison.Ordinal);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await lifecycle.UnloadVersionAsync(v1Reg.VersionKey));
        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await lifecycle.ActivateVersionAsync(v1Reg.VersionKey, exclusiveSwitch: true));

        await lifecycle.UnpinRunAsync(runV1);
        var unloadV1 = await lifecycle.UnloadVersionAsync(v1Reg.VersionKey);
        Assert.True(unloadV1.Succeeded, unloadV1.ErrorMessage);
        Assert.Equal(PluginVersionState.Unloaded, unloadV1.ResultingState);
        Assert.False(loader.IsUnloadStillAlive(v1Reg.VersionKey));

        var (v2PostUnloadOp, v2PostUnloadChild) = await ExecuteRunOpAndChildHandlerNoInlineAsync(lifecycle, runV2, spiderId, "sku-after-v1-unload");
        Assert.Contains("v2-impl", v2PostUnloadOp, StringComparison.Ordinal);
        Assert.Contains("v2-impl:child", v2PostUnloadChild, StringComparison.Ordinal);

        Assert.True((await lifecycle.LoadVersionAsync(v1Reg.VersionKey)).Succeeded);
        await lifecycle.RollbackDefaultRouteAsync(spiderId, v1Reg.VersionKey);
        Assert.Equal(v1Reg.VersionKey, (await lifecycle.GetActiveVersionAsync(spiderId))!.VersionKey);
        Assert.Equal(v2Reg.VersionKey, (await lifecycle.GetRunPinAsync(runV2))!.VersionKey);

        await lifecycle.UnpinRunAsync(runV2);
        await lifecycle.DrainVersionAsync(v1Reg.VersionKey);
        Assert.True((await lifecycle.UnloadVersionAsync(v1Reg.VersionKey)).Succeeded);
        Assert.True((await lifecycle.UnloadVersionAsync(v2Reg.VersionKey)).Succeeded);
    }

    [Fact]
    public async Task D06_Freeze_UnloadMemory_RetainDiskArtifact_ThenReloadAndResumePausedOrFrozenRun()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-freeze-reload");
        var v1Dir = Path.Combine(_tempRoot, "freeze-v1");
        CompileSpiderPackage(v1Dir, "paused.pkg", "1.0.0", "paused.spider", "Paused.Spider", "resumed-v1");

        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var spiderId = new SpiderId("paused.spider");
        var reg = await lifecycle.RegisterVersionAsync(v1Dir);
        Assert.True((await lifecycle.LoadVersionAsync(reg.VersionKey)).Succeeded);
        await lifecycle.ActivateVersionAsync(reg.VersionKey);

        // Pin an ACTIVE run directly and Freeze without manual pause (verifies OC-06 Freeze transitions Active pin -> Frozen!).
        var frozenRun = new RunId("run-active-then-frozen");
        await lifecycle.PinNewRunToDefaultRouteAsync(frozenRun, spiderId);

        var frozen = await lifecycle.FreezeVersionAsync(reg.VersionKey);
        Assert.Equal(PluginVersionState.Frozen, frozen.State);
        Assert.Equal(PluginPinStatus.Frozen, (await lifecycle.GetRunPinAsync(frozenRun))!.Status);
        Assert.Null(await lifecycle.TryAcquireRunExecutionLeaseAsync(frozenRun));

        // Disk deletion MUST be refused while frozenRun references this version!
        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await lifecycle.UnloadVersionAsync(reg.VersionKey, deleteArtifactFromDisk: true));

        // Memory-only unload MUST succeed for Frozen version once in-flight leases are 0, retaining disk artifact!
        var unloaded = await lifecycle.UnloadVersionAsync(reg.VersionKey, deleteArtifactFromDisk: false);
        Assert.True(unloaded.Succeeded, unloaded.ErrorMessage);
        Assert.Equal(PluginVersionState.Unloaded, unloaded.ResultingState);
        Assert.False(loader.IsUnloadStillAlive(reg.VersionKey));
        Assert.True(Directory.Exists(reg.ArtifactPath));

        // Reload retained artifact: Unloaded -> Loaded -> Active, then resume frozenRun cleanly!
        var reloaded = await lifecycle.LoadVersionAsync(reg.VersionKey);
        Assert.True(reloaded.Succeeded, reloaded.ErrorMessage);
        Assert.Equal(PluginVersionState.Loaded, reloaded.Record.State);

        var reactivated = await lifecycle.ActivateVersionAsync(reg.VersionKey);
        Assert.Equal(PluginVersionState.Active, reactivated.State);

        await lifecycle.MarkRunResumedAsync(frozenRun);
        var (resumedOut, _) = await ExecuteRunOpAndChildHandlerNoInlineAsync(lifecycle, frozenRun, spiderId, "after-resume");
        Assert.Contains("resumed-v1", resumedOut, StringComparison.Ordinal);

        await lifecycle.UnpinRunAsync(frozenRun);
        await lifecycle.DrainVersionAsync(reg.VersionKey);
        var finalUnload = await lifecycle.UnloadVersionAsync(reg.VersionKey, deleteArtifactFromDisk: true);
        Assert.True(finalUnload.Succeeded, finalUnload.ErrorMessage);
        Assert.False(Directory.Exists(reg.ArtifactPath));
    }

    [Fact]
    public async Task D06_IntentionalStrongReferenceLeak_HonestlyReportsUnloadFailed_ThenSucceedsOnceCleared()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-leak-detect");
        var pkgDir = Path.Combine(_tempRoot, "leak-pkg");
        CompileSpiderPackage(pkgDir, "leak.pkg", "1.0.0", "leak.spider", "Leak.Spider", "leak-check");

        var options = new PluginPackagingOptions
        {
            StoreRootPath = storeRoot,
            MaxUnloadVerificationAttempts = 5,
        };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var reg = await lifecycle.RegisterVersionAsync(pkgDir);
        Assert.True((await lifecycle.LoadVersionAsync(reg.VersionKey)).Succeeded);
        await lifecycle.ActivateVersionAsync(reg.VersionKey);

        var leakBox = new StrongRefBox();
        CapturePluginStrongReferenceNoInline(loader, reg.VersionKey, new SpiderId("leak.spider"), leakBox);
        Assert.NotNull(leakBox.HeldReference);

        await lifecycle.DrainVersionAsync(reg.VersionKey);
        var failedUnload = await lifecycle.UnloadVersionAsync(reg.VersionKey);

        GC.KeepAlive(leakBox.HeldReference);
        Assert.False(failedUnload.Succeeded);
        Assert.Equal(PluginVersionState.UnloadFailed, failedUnload.ResultingState);
        Assert.Equal(PluginVersionState.UnloadFailed, (await lifecycle.GetVersionAsync(reg.VersionKey))!.State);
        Assert.True(loader.IsUnloadStillAlive(reg.VersionKey));

        leakBox.HeldReference = null;
        var retryUnload = await lifecycle.UnloadVersionAsync(reg.VersionKey);
        Assert.True(retryUnload.Succeeded, retryUnload.ErrorMessage);
        Assert.Equal(PluginVersionState.Unloaded, retryUnload.ResultingState);
        Assert.Equal(PluginVersionState.Unloaded, (await lifecycle.GetVersionAsync(reg.VersionKey))!.State);
        Assert.False(loader.IsUnloadStillAlive(reg.VersionKey));
    }

    [Fact]
    public async Task OC01_ConcurrentMultiThreadedJsonSerialization_WhileSiblingPluginUnloads50Times_AndPolymorphicHostDto_ZeroLeaks()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-oc01");
        var pkgV1Dir = Path.Combine(_tempRoot, "oc01-v1");
        var pkgV2Dir = Path.Combine(_tempRoot, "oc01-v2");
        var polyDir = Path.Combine(_tempRoot, "oc01-poly");

        var helperV1 = CompilePrivateHelperDll(pkgV1Dir, "1.0.0.0", "concurrent-v1");
        var helperV2 = CompilePrivateHelperDll(pkgV2Dir, "2.0.0.0", "concurrent-v2");
        CompileSpiderPackageWithHelper(pkgV1Dir, "conc.v1", "1.0.0", "conc.v1.spider", "Conc.V1.Plugin", helperV1);
        CompileSpiderPackageWithHelper(pkgV2Dir, "conc.v2", "1.0.0", "conc.v2.spider", "Conc.V2.Plugin", helperV2);
        CompilePolymorphicDtoPlugin(polyDir, "poly.pkg", "1.0.0", "poly.spider", "Poly.Plugin");

        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var v1Reg = await lifecycle.RegisterVersionAsync(pkgV1Dir);
        var v2Reg = await lifecycle.RegisterVersionAsync(pkgV2Dir);
        Assert.True((await lifecycle.LoadVersionAsync(v2Reg.VersionKey)).Succeeded);
        await lifecycle.ActivateVersionAsync(v2Reg.VersionKey);

        // 4 worker threads continuously serialize/deserialize Plugin v2 DTOs while thread 5 unloads Plugin v1 50 times!
        using var stopCts = new CancellationTokenSource();
        long v2OperationsCompleted = 0;
        var v2SpiderId = new SpiderId("conc.v2.spider");
        var v1SpiderId = new SpiderId("conc.v1.spider");

        var workers = Enumerable.Range(0, 4).Select(workerIdx => Task.Run(async () =>
        {
            var iter = 0;
            while (!stopCts.Token.IsCancellationRequested)
            {
                var text = await ExecuteHelperEchoNoInlineAsync(loader, v2Reg.VersionKey, v2SpiderId, $"w{workerIdx}-{iter++}");
                Assert.Contains("concurrent-v2", text, StringComparison.Ordinal);
                Interlocked.Increment(ref v2OperationsCompleted);
            }
        })).ToArray();

        try
        {
            const int unloadIterations = 50;
            for (var i = 0; i < unloadIterations; i++)
            {
                var loadV1 = await lifecycle.LoadVersionAsync(v1Reg.VersionKey);
                Assert.True(loadV1.Succeeded, loadV1.ErrorMessage);
                var outV1 = await ExecuteHelperEchoNoInlineAsync(loader, v1Reg.VersionKey, v1SpiderId, $"u-{i}");
                Assert.Contains("concurrent-v1", outV1, StringComparison.Ordinal);

                var unloadV1 = await lifecycle.UnloadVersionAsync(v1Reg.VersionKey);
                Assert.True(unloadV1.Succeeded, $"Iteration {i} unload failed: {unloadV1.ErrorMessage}");
                Assert.False(loader.IsUnloadStillAlive(v1Reg.VersionKey));
            }
        }
        finally
        {
            await stopCts.CancelAsync();
            await Task.WhenAll(workers);
        }

        Assert.True(Volatile.Read(ref v2OperationsCompleted) > 100, $"Expected >100 concurrent v2 JSON ops, got {v2OperationsCompleted}.");

        // Polymorphic host-interface DTO (EmitResultAsync<IHostPolymorphicPayload>(pluginDto) + object boxing): ZERO ALC leak!
        var polyReg = await lifecycle.RegisterVersionAsync(polyDir);
        var polyLoad = await lifecycle.LoadVersionAsync(polyReg.VersionKey);
        Assert.True(polyLoad.Succeeded, polyLoad.ErrorMessage);

        var (ifaceJson, boxedJson) = await ExecutePolymorphicPluginNoInlineAsync(loader, polyReg.VersionKey, new SpiderId("poly.spider"));
        Assert.Contains("POLY-SKU-77", ifaceJson, StringComparison.Ordinal);
        Assert.Contains("POLY-SKU-77", boxedJson, StringComparison.Ordinal);

        var polyUnload = await lifecycle.UnloadVersionAsync(polyReg.VersionKey);
        Assert.True(polyUnload.Succeeded, polyUnload.ErrorMessage);
        Assert.False(loader.IsUnloadStillAlive(polyReg.VersionKey));

        await lifecycle.DrainVersionAsync(v2Reg.VersionKey);
        Assert.True((await lifecycle.UnloadVersionAsync(v2Reg.VersionKey)).Succeeded);
    }

    [Fact]
    public async Task OC02_ConcurrentLeaseVsUnload_ConcurrentDoubleUnload_CancelMidUnload_AndSingleAttemptGc()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-oc02");
        var pkgDir = Path.Combine(_tempRoot, "oc02-pkg");
        CompileSpiderPackage(pkgDir, "oc02.pkg", "1.0.0", "oc02.spider", "Oc02.Spider", "oc02-tag");

        // Subtest D: MaxUnloadVerificationAttempts == 1 collects deterministically!
        var options = new PluginPackagingOptions
        {
            StoreRootPath = storeRoot,
            MaxUnloadVerificationAttempts = 1,
        };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var reg = await lifecycle.RegisterVersionAsync(pkgDir);
        Assert.True((await lifecycle.LoadVersionAsync(reg.VersionKey)).Succeeded);
        await lifecycle.ActivateVersionAsync(reg.VersionKey);
        await lifecycle.DrainVersionAsync(reg.VersionKey);

        // Subtest A: Holding an execution lease MUST refuse unload cleanly without bricking state into Unloading!
        Assert.True(loader.TryAcquireExecutionLease(reg.VersionKey, out var activeLease));
        Assert.NotNull(activeLease);
        using (activeLease)
        {
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await lifecycle.UnloadVersionAsync(reg.VersionKey));
            Assert.Equal(PluginVersionState.Draining, (await lifecycle.GetVersionAsync(reg.VersionKey))!.State);
        }

        // Now lease is released -> unload with MaxUnloadVerificationAttempts == 1 succeeds deterministically!
        var firstUnload = await lifecycle.UnloadVersionAsync(reg.VersionKey);
        Assert.True(firstUnload.Succeeded, firstUnload.ErrorMessage);
        Assert.Equal(PluginVersionState.Unloaded, firstUnload.ResultingState);
        Assert.False(loader.IsUnloadStillAlive(reg.VersionKey));

        // Subtest B: Concurrent double UnloadAsync while strong ref is held -> NEITHER falsely reports Unloaded!
        Assert.True((await lifecycle.LoadVersionAsync(reg.VersionKey)).Succeeded);
        var leakBox = new StrongRefBox();
        CapturePluginStrongReferenceNoInline(loader, reg.VersionKey, new SpiderId("oc02.spider"), leakBox);

        var t1 = loader.UnloadAsync(reg.VersionKey).AsTask();
        var t2 = loader.UnloadAsync(reg.VersionKey).AsTask();
        var results = await Task.WhenAll(t1, t2);
        GC.KeepAlive(leakBox.HeldReference);

        Assert.All(results, static r =>
        {
            Assert.False(r.Succeeded);
            Assert.Equal(PluginVersionState.UnloadFailed, r.ResultingState);
        });

        // Subtest C: Cancellation mid-unload in PluginLifecycleManager transitions cleanly to UnloadFailed (NEVER stuck in Unloading)!
        leakBox.HeldReference = null;
        Assert.True((await loader.UnloadAsync(reg.VersionKey)).Succeeded);
        Assert.True((await lifecycle.UnloadVersionAsync(reg.VersionKey)).Succeeded);

        var cancelOptions = new PluginPackagingOptions
        {
            StoreRootPath = Path.Combine(_tempRoot, "store-oc02-cancel"),
            MaxUnloadVerificationAttempts = 500,
        };
        using var cancelInstaller = new SpiderPackageStagingInstaller(cancelOptions);
        var cancelLoader = new CollectibleAlcPluginLoader(cancelOptions);
        using var cancelLifecycle = new PluginLifecycleManager(cancelLoader, cancelInstaller);
        var cancelReg = await cancelLifecycle.RegisterVersionAsync(pkgDir);
        Assert.True((await cancelLifecycle.LoadVersionAsync(cancelReg.VersionKey)).Succeeded);
        CapturePluginStrongReferenceNoInline(cancelLoader, cancelReg.VersionKey, new SpiderId("oc02.spider"), leakBox);

        using var midCancelCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(25));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await cancelLifecycle.UnloadVersionAsync(cancelReg.VersionKey, ct: midCancelCts.Token));

        // State MUST recover cleanly to UnloadFailed (never permanently stuck in Unloading), preserving WeakReference for retry!
        GC.KeepAlive(leakBox.HeldReference);
        Assert.Equal(PluginVersionState.UnloadFailed, (await cancelLifecycle.GetVersionAsync(cancelReg.VersionKey))!.State);
        Assert.True(cancelLoader.IsUnloadStillAlive(cancelReg.VersionKey));

        // Clear leak and retry -> recovers from UnloadFailed -> Unloading -> Unloaded!
        leakBox.HeldReference = null;
        var recovered = await cancelLifecycle.UnloadVersionAsync(cancelReg.VersionKey);
        Assert.True(recovered.Succeeded, recovered.ErrorMessage);
        Assert.Equal(PluginVersionState.Unloaded, recovered.ResultingState);
        Assert.False(cancelLoader.IsUnloadStillAlive(cancelReg.VersionKey));
    }

    [Fact]
    public async Task OC05_PrivateDependencyNamedSystemCustomPluginDep_ResolvesPrivatelyViaDepsJson()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-oc05");
        var pkgDir = Path.Combine(_tempRoot, "oc05-pkg");
        var libDir = Path.Combine(pkgDir, "private-libs");
        Directory.CreateDirectory(libDir);

        // Compile a private dependency whose name starts with "System." (NOT in host TPA!).
        Assert.False(PluginLoadContext.IsSharedHostAssembly(new AssemblyName("System.CustomPluginDep")));

        var depSource = """
            using System.Reflection;
            [assembly: AssemblyVersion("1.2.3.0")]
            namespace System.CustomPluginDep;
            public static class CustomDepInfo
            {
                public static string GetMarker() => "private-system-dep-ok";
            }
            """;
        var depTree = CSharpSyntaxTree.ParseText(depSource, CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview));
        var depComp = CSharpCompilation.Create(
            "System.CustomPluginDep",
            [depTree],
            _baseReferences,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        var depDllPath = Path.Combine(libDir, "System.CustomPluginDep.dll");
        EmitToDisk(depComp, depDllPath, Path.Combine(libDir, "System.CustomPluginDep.pdb"));

        // Compile plugin referencing System.CustomPluginDep.dll placed ONLY in private-libs/ via .deps.json!
        var pluginSource = """
            using System.CustomPluginDep;
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace Oc05Plugin;

            [Spider("oc05.spider", Version = "1.0.0")]
            public sealed class Oc05Spider : Spider
            {
                [SpiderOperation("check")]
                public ValueTask<string> CheckAsync(CrawlContext ctx, CancellationToken ct) =>
                    ValueTask.FromResult(CustomDepInfo.GetMarker());
            }
            """;

        var pluginRefs = new List<MetadataReference>(_baseReferences) { MetadataReference.CreateFromFile(depDllPath) };
        var parseOpts = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var pluginComp = CSharpCompilation.Create(
            "Oc05.Plugin",
            [CSharpSyntaxTree.ParseText(pluginSource, parseOpts)],
            pluginRefs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        IIncrementalGenerator gen = new SpiderRegistrationGenerator();
        CSharpGeneratorDriver.Create([gen.AsSourceGenerator()], parseOptions: parseOpts)
            .RunGeneratorsAndUpdateCompilation(pluginComp, out var outComp, out var genDiags);
        Assert.Empty(genDiags.Where(static d => d.Severity == DiagnosticSeverity.Error));

        EmitToDisk(outComp, Path.Combine(pkgDir, "Oc05.Plugin.dll"), Path.Combine(pkgDir, "Oc05.Plugin.pdb"));

        // Write canonical .deps.json with localPath mapping System.CustomPluginDep to private-libs/System.CustomPluginDep.dll!
        const string depsJson = """
            {
              "runtimeTarget": { "name": ".NETCoreApp,Version=v11.0", "signature": "" },
              "compilationOptions": {},
              "targets": {
                ".NETCoreApp,Version=v11.0": {
                  "Oc05.Plugin/1.0.0": {
                    "dependencies": { "System.CustomPluginDep": "1.2.3" },
                    "runtime": { "Oc05.Plugin.dll": {} }
                  },
                  "System.CustomPluginDep/1.2.3": {
                    "runtime": {
                      "lib/net11.0/System.CustomPluginDep.dll": {
                        "assemblyVersion": "1.2.3.0",
                        "fileVersion": "1.2.3.0",
                        "localPath": "private-libs/System.CustomPluginDep.dll"
                      }
                    }
                  }
                }
              },
              "libraries": {
                "Oc05.Plugin/1.0.0": { "type": "project", "serviceable": false, "sha512": "" },
                "System.CustomPluginDep/1.2.3": { "type": "package", "serviceable": false, "sha512": "", "path": "system.customplugindep/1.2.3" }
              }
            }
            """;
        await File.WriteAllTextAsync(Path.Combine(pkgDir, "Oc05.Plugin.deps.json"), depsJson);

        var manifest = new SpiderPackageManifest(
            1, "oc05.pkg", "1.0.0", PluginPackagingOptions.DefaultSdkVersion, "managed",
            "Oc05.Plugin.dll", "Crawler.Generated.Oc05_Plugin.GeneratedSpiderRegistry",
            [new SpiderManifestEntry(new SpiderId("oc05.spider"), ["check"], Array.Empty<string>())],
            Array.Empty<string>());
        await File.WriteAllTextAsync(Path.Combine(pkgDir, "spider.json"), SpiderManifestValidator.SerializeCanonical(manifest));

        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var reg = await lifecycle.RegisterVersionAsync(pkgDir);
        var load = await lifecycle.LoadVersionAsync(reg.VersionKey);
        Assert.True(load.Succeeded, load.ErrorMessage);

        var output = await ExecuteNoInputOpNoInlineAsync(loader, reg.VersionKey, new SpiderId("oc05.spider"), "check");
        Assert.Contains("private-system-dep-ok", output, StringComparison.Ordinal);

        var unload = await lifecycle.UnloadVersionAsync(reg.VersionKey);
        Assert.True(unload.Succeeded, unload.ErrorMessage);
        Assert.False(loader.IsUnloadStillAlive(reg.VersionKey));
    }

    [Fact]
    public async Task OC06_OC07_OC08_MultiSpiderNoOrphaning_StateStoreRecoveryAndValidation_AndPluginExceptionIsolation()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-oc06-08");
        var multiDir = Path.Combine(_tempRoot, "multi-spider-v1");
        var singleDir = Path.Combine(_tempRoot, "single-spider-v2");
        var throwingDir = Path.Combine(_tempRoot, "throwing-reg");

        CompileMultiSpiderPackage(multiDir, "suite.pkg", "1.0.0", "Suite.Pkg", "suite.alpha", "suite.beta");
        CompileSpiderPackage(singleDir, "alpha.only", "2.0.0", "suite.alpha", "Alpha.Only", "v2-alpha");
        CompileThrowingRegistrationPlugin(throwingDir, "throw.pkg", "1.0.0", "throw.spider", "Throw.Plugin");

        var options = new PluginPackagingOptions { StoreRootPath = storeRoot };
        var stateStore = new FileBackedPluginStateStore(options.RegistryStateFilePath, options.CurrentSdkVersion);
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer, stateStore);

        // 1. Multi-spider partial superseding MUST NOT orphan suite.beta or drain suite.pkg!
        var suiteReg = await lifecycle.RegisterVersionAsync(multiDir);
        var alphaV2Reg = await lifecycle.RegisterVersionAsync(singleDir);
        Assert.True((await lifecycle.LoadVersionAsync(suiteReg.VersionKey)).Succeeded);
        Assert.True((await lifecycle.LoadVersionAsync(alphaV2Reg.VersionKey)).Succeeded);

        await lifecycle.ActivateVersionAsync(suiteReg.VersionKey);
        Assert.Equal(suiteReg.VersionKey, (await lifecycle.GetActiveVersionAsync(new SpiderId("suite.alpha")))!.VersionKey);
        Assert.Equal(suiteReg.VersionKey, (await lifecycle.GetActiveVersionAsync(new SpiderId("suite.beta")))!.VersionKey);

        // Exclusive switch for suite.alpha ONLY MUST be refused because suite.pkg still serves suite.beta!
        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await lifecycle.ActivateVersionAsync(alphaV2Reg.VersionKey, exclusiveSwitch: true));

        // Normal switch activates alphaV2 for suite.alpha while suite.pkg stays Active for suite.beta!
        await lifecycle.ActivateVersionAsync(alphaV2Reg.VersionKey, exclusiveSwitch: false);
        Assert.Equal(alphaV2Reg.VersionKey, (await lifecycle.GetActiveVersionAsync(new SpiderId("suite.alpha")))!.VersionKey);
        Assert.Equal(suiteReg.VersionKey, (await lifecycle.GetActiveVersionAsync(new SpiderId("suite.beta")))!.VersionKey);
        Assert.Equal(PluginVersionState.Active, (await lifecycle.GetVersionAsync(suiteReg.VersionKey))!.State);

        // Rollback suite.alpha back to suite.pkg -> alphaV2 has 0 remaining routes so it transitions to Draining!
        await lifecycle.RollbackDefaultRouteAsync(new SpiderId("suite.alpha"), suiteReg.VersionKey);
        Assert.Equal(suiteReg.VersionKey, (await lifecycle.GetActiveVersionAsync(new SpiderId("suite.alpha")))!.VersionKey);
        Assert.Equal(PluginVersionState.Draining, (await lifecycle.GetVersionAsync(alphaV2Reg.VersionKey))!.State);

        // 2. Arbitrary exception thrown by plugin during Register() is isolated, sanitized, and ALC unloads cleanly (OC-08).
        var throwReg = await lifecycle.RegisterVersionAsync(throwingDir);
        var throwLoad = await lifecycle.LoadVersionAsync(throwReg.VersionKey);
        Assert.False(throwLoad.Succeeded);
        Assert.Equal(PluginVersionState.LoadFailed, throwLoad.Record.State);
        Assert.DoesNotContain("my-secret-token-xyz", throwLoad.ErrorMessage ?? string.Empty, StringComparison.Ordinal);

        // 3. FileBackedPluginStateStore restart recovery into a brand-new PluginLifecycleManager (OC-07).
        var restartedLoader = new CollectibleAlcPluginLoader(options);
        using var restartedLifecycle = new PluginLifecycleManager(restartedLoader, installer, stateStore);
        await restartedLifecycle.InitializeFromStoreAsync();

        var recoveredVersions = await restartedLifecycle.ListVersionsAsync();
        Assert.Equal(3, recoveredVersions.Count);
        Assert.Equal(suiteReg.VersionKey, (await restartedLifecycle.GetActiveVersionAsync(new SpiderId("suite.alpha")))!.VersionKey);
        Assert.Equal(suiteReg.VersionKey, (await restartedLifecycle.GetActiveVersionAsync(new SpiderId("suite.beta")))!.VersionKey);

        // 4. FileBackedPluginStateStore rejects bad schemaVersion, corrupt JSON, and undefined enum (OC-07).
        var badSchemaStore = new FileBackedPluginStateStore(Path.Combine(_tempRoot, "bad-schema-state.json"));
        await File.WriteAllTextAsync(badSchemaStore.StateFilePath, """{"schemaVersion":99,"routeRevision":0,"versions":[],"routes":[],"runPins":[]}""");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await badSchemaStore.LoadAsync());

        var corruptStateStore = new FileBackedPluginStateStore(Path.Combine(_tempRoot, "corrupt-state.json"));
        await File.WriteAllTextAsync(corruptStateStore.StateFilePath, "{ broken json");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await corruptStateStore.LoadAsync());

        var nullManifestStore = new FileBackedPluginStateStore(Path.Combine(_tempRoot, "null-manifest-state.json"));
        await File.WriteAllTextAsync(
            nullManifestStore.StateFilePath,
            """{"schemaVersion":1,"routeRevision":0,"versions":[{"packageId":"p","version":"1.0.0","contentHash":"abc","state":"Validated","manifest":null,"artifactPath":"C:\\tmp\\a"}],"routes":[],"runPins":[]}""");
        await Assert.ThrowsAsync<InvalidDataException>(async () => await nullManifestStore.LoadAsync());

        // Clean up active ALCs.
        await lifecycle.DrainVersionAsync(suiteReg.VersionKey);
        Assert.True((await lifecycle.UnloadVersionAsync(suiteReg.VersionKey)).Succeeded);
        Assert.True((await lifecycle.UnloadVersionAsync(alphaV2Reg.VersionKey)).Succeeded);
    }

    [Fact]
    public async Task D06_Stress_100DistinctPlugins_And_1000SequentialLoadUnloadCycles_ZeroLeakedAlcs()
    {
        var storeRoot = Path.Combine(_tempRoot, "store-stress");
        var options = new PluginPackagingOptions
        {
            StoreRootPath = storeRoot,
            MaxUnloadVerificationAttempts = 10,
        };
        using var installer = new SpiderPackageStagingInstaller(options);
        var loader = new CollectibleAlcPluginLoader(options);
        using var lifecycle = new PluginLifecycleManager(loader, installer);

        var helperDirV1 = Path.Combine(_tempRoot, "helpers-v1");
        var helperDirV2 = Path.Combine(_tempRoot, "helpers-v2");
        var helperV1Path = CompilePrivateHelperDll(helperDirV1, "1.0.0.0", "helper-v1");
        var helperV2Path = CompilePrivateHelperDll(helperDirV2, "2.0.0.0", "helper-v2");

        const int distinctPluginCount = 100;
        var registeredKeys = new List<(PackageVersionKey Key, SpiderId SpiderId, string ExpectedTag)>(distinctPluginCount);

        var compileSw = Stopwatch.StartNew();
        for (var i = 0; i < distinctPluginCount; i++)
        {
            var useV2 = (i % 2) == 1;
            var expectedHelperTag = useV2 ? "helper-v2" : "helper-v1";
            var pkgDir = Path.Combine(_tempRoot, "stress-100", $"plugin-{i:D3}");
            Directory.CreateDirectory(pkgDir);

            var destHelperPath = Path.Combine(pkgDir, "SharedHelper.dll");
            File.Copy(useV2 ? helperV2Path : helperV1Path, destHelperPath, overwrite: true);

            var pkgId = $"stress.plugin.{i:D3}";
            var spiderIdStr = $"stress.spider.{i:D3}";
            var asmName = $"Stress.Plugin.{i:D3}";

            CompileSpiderPackageWithHelper(
                outputDir: pkgDir,
                packageId: pkgId,
                version: "1.0.0",
                spiderId: spiderIdStr,
                assemblyName: asmName,
                helperDllPath: destHelperPath);

            var reg = await lifecycle.RegisterVersionAsync(pkgDir);
            registeredKeys.Add((reg.VersionKey, new SpiderId(spiderIdStr), expectedHelperTag));
        }

        compileSw.Stop();

        GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        var (heapBefore100, rssBefore100, handlesBefore100, threadsBefore100) = SampleProcessMetrics();

        var partASw = Stopwatch.StartNew();
        foreach (var (key, spiderId, expectedTag) in registeredKeys)
        {
            var load = await lifecycle.LoadVersionAsync(key);
            Assert.True(load.Succeeded, load.ErrorMessage);
            await lifecycle.ActivateVersionAsync(key);

            var result = await ExecuteHelperEchoNoInlineAsync(loader, key, spiderId, "ping");
            Assert.Contains(expectedTag, result, StringComparison.Ordinal);
        }

        Assert.Equal(distinctPluginCount, loader.LoadedCount);

        var collected100 = 0;
        foreach (var (key, _, _) in registeredKeys)
        {
            await lifecycle.DrainVersionAsync(key);
            var unload = await lifecycle.UnloadVersionAsync(key);
            Assert.True(unload.Succeeded, $"Plugin {key} failed to unload: {unload.ErrorMessage}");
            Assert.False(loader.IsUnloadStillAlive(key));
            collected100++;
        }

        partASw.Stop();

        GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        var (heapAfter100, rssAfter100, handlesAfter100, threadsAfter100) = SampleProcessMetrics();

        Assert.Equal(distinctPluginCount, collected100);
        Assert.Equal(0, loader.LoadedCount);

        const int cycleCount = 1000;
        var cycleTarget = registeredKeys[0];

        GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        var (heapBefore1000, rssBefore1000, handlesBefore1000, threadsBefore1000) = SampleProcessMetrics();

        var partBSw = Stopwatch.StartNew();
        var collected1000 = 0;
        for (var cycle = 0; cycle < cycleCount; cycle++)
        {
            var load = await lifecycle.LoadVersionAsync(cycleTarget.Key);
            Assert.True(load.Succeeded, $"Cycle {cycle} load failed: {load.ErrorMessage}");

            var outText = await ExecuteHelperEchoNoInlineAsync(loader, cycleTarget.Key, cycleTarget.SpiderId, $"c-{cycle}");
            Assert.Contains(cycleTarget.ExpectedTag, outText, StringComparison.Ordinal);

            var unload = await lifecycle.UnloadVersionAsync(cycleTarget.Key);
            Assert.True(unload.Succeeded, $"Cycle {cycle} unload failed: {unload.ErrorMessage}");
            Assert.False(loader.IsUnloadStillAlive(cycleTarget.Key));
            collected1000++;
        }

        partBSw.Stop();

        GC.Collect(GC.MaxGeneration, GCCollectionMode.Aggressive, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        var (heapAfter1000, rssAfter1000, handlesAfter1000, threadsAfter1000) = SampleProcessMetrics();
        var heapDelta1000Bytes = heapAfter1000 - heapBefore1000;

        Assert.Equal(cycleCount, collected1000);
        Assert.Equal(0, loader.LoadedCount);
        Assert.True(
            heapDelta1000Bytes < 32L * 1024 * 1024,
            $"Managed heap grew unexpectedly over 1000 ALC cycles: {heapDelta1000Bytes} bytes.");

        _output.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"[D06-100-PLUGINS] compileMs={compileSw.Elapsed.TotalMilliseconds:F1} loadExecUnloadMs={partASw.Elapsed.TotalMilliseconds:F1} collected={collected100}/{distinctPluginCount} heapMB={heapBefore100 / (1024.0 * 1024.0):F2}->{heapAfter100 / (1024.0 * 1024.0):F2} rssMB={rssBefore100 / (1024.0 * 1024.0):F2}->{rssAfter100 / (1024.0 * 1024.0):F2} handles={handlesBefore100}->{handlesAfter100} threads={threadsBefore100}->{threadsAfter100}"));
        _output.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"[D06-1000-CYCLES] totalMs={partBSw.Elapsed.TotalMilliseconds:F1} avgMsPerCycle={partBSw.Elapsed.TotalMilliseconds / cycleCount:F3} collected={collected1000}/{cycleCount} heapMB={heapBefore1000 / (1024.0 * 1024.0):F2}->{heapAfter1000 / (1024.0 * 1024.0):F2} heapDeltaKB={heapDelta1000Bytes / 1024.0:F1} rssMB={rssBefore1000 / (1024.0 * 1024.0):F2}->{rssAfter1000 / (1024.0 * 1024.0):F2} handles={handlesBefore1000}->{handlesAfter1000} threads={threadsBefore1000}->{threadsAfter1000}"));
    }

    // ===== Process Telemetry & NoInlining Execution Helpers =====

    private static (long ManagedHeapBytes, long WorkingSetBytes, int HandleCount, int ThreadCount) SampleProcessMetrics()
    {
        var heap = GC.GetTotalMemory(forceFullCollection: true);
        using var proc = Process.GetCurrentProcess();
        proc.Refresh();
        return (heap, proc.WorkingSet64, proc.HandleCount, proc.Threads.Count);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<string> ExecuteEchoOperationNoInlineAsync(
        CollectibleAlcPluginLoader loader,
        PackageVersionKey key,
        SpiderId spiderId,
        string sku)
    {
        Assert.True(loader.TryAcquireExecutionLease(key, out var lease));
        Assert.NotNull(lease);
        using (lease)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var spider = spiderReg!.Factory(null);
            var ctx = CreateTestCrawlContext(spiderId, key.ContentHash);
            var inputBytes = Encoding.UTF8.GetBytes($"{{\"sku\":\"{sku}\"}}");
            var outputBytes = await spiderReg.Operations["echo"].Invoker(spider, inputBytes, ctx, CancellationToken.None);
            return Encoding.UTF8.GetString(outputBytes.Span);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<string> ExecuteHelperEchoNoInlineAsync(
        CollectibleAlcPluginLoader loader,
        PackageVersionKey key,
        SpiderId spiderId,
        string value)
    {
        Assert.True(loader.TryAcquireExecutionLease(key, out var lease));
        Assert.NotNull(lease);
        using (lease)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var spider = spiderReg!.Factory(null);
            var ctx = CreateTestCrawlContext(spiderId, key.ContentHash);
            var inputBytes = Encoding.UTF8.GetBytes($"{{\"value\":\"{value}\"}}");
            var outputBytes = await spiderReg.Operations["echo"].Invoker(spider, inputBytes, ctx, CancellationToken.None);
            return Encoding.UTF8.GetString(outputBytes.Span);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<string> ExecuteNoInputOpNoInlineAsync(
        CollectibleAlcPluginLoader loader,
        PackageVersionKey key,
        SpiderId spiderId,
        string operationId)
    {
        Assert.True(loader.TryAcquireExecutionLease(key, out var lease));
        Assert.NotNull(lease);
        using (lease)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var spider = spiderReg!.Factory(null);
            var ctx = CreateTestCrawlContext(spiderId, key.ContentHash);
            var outputBytes = await spiderReg.Operations[operationId].Invoker(spider, ReadOnlyMemory<byte>.Empty, ctx, CancellationToken.None);
            return Encoding.UTF8.GetString(outputBytes.Span);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<(string InterfaceJson, string BoxedJson)> ExecutePolymorphicPluginNoInlineAsync(
        CollectibleAlcPluginLoader loader,
        PackageVersionKey key,
        SpiderId spiderId)
    {
        Assert.True(loader.TryAcquireExecutionLease(key, out var lease));
        Assert.NotNull(lease);
        using (lease)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var spider = spiderReg!.Factory(null);
            var ctx = CreateTestCrawlContext(spiderId, key.ContentHash);
            await spiderReg.Operations["emit.poly"].Invoker(spider, ReadOnlyMemory<byte>.Empty, ctx, CancellationToken.None);
            var effects = ctx.CollectEffects();
            Assert.Equal(2, effects.Results.Count);
            return (
                Encoding.UTF8.GetString(effects.Results[0].PayloadUtf8.Span),
                Encoding.UTF8.GetString(effects.Results[1].PayloadUtf8.Span));
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<(string AlphaOut, string BetaOut)> ExecuteTwoHelperPluginsConcurrentlyNoInlineAsync(
        CollectibleAlcPluginLoader loader,
        PackageVersionKey alphaKey,
        SpiderId alphaId,
        PackageVersionKey betaKey,
        SpiderId betaId)
    {
        Assert.True(loader.TryAcquireExecutionLease(alphaKey, out var leaseA));
        Assert.True(loader.TryAcquireExecutionLease(betaKey, out var leaseB));
        Assert.NotNull(leaseA);
        Assert.NotNull(leaseB);
        using (leaseA)
        using (leaseB)
        {
            Assert.True(leaseA.Registry.TryGetRegisteredSpider(alphaId, out var regA));
            Assert.True(leaseB.Registry.TryGetRegisteredSpider(betaId, out var regB));

            var spiderA = regA!.Factory(null);
            var spiderB = regB!.Factory(null);

            Assert.Same(typeof(Spider), spiderA.GetType().BaseType);
            Assert.Same(typeof(Spider), spiderB.GetType().BaseType);

            var taskA = regA.Operations["echo"].Invoker(
                spiderA,
                "{\"value\":\"req-a\"}"u8.ToArray(),
                CreateTestCrawlContext(alphaId, alphaKey.ContentHash),
                CancellationToken.None).AsTask();
            var taskB = regB.Operations["echo"].Invoker(
                spiderB,
                "{\"value\":\"req-b\"}"u8.ToArray(),
                CreateTestCrawlContext(betaId, betaKey.ContentHash),
                CancellationToken.None).AsTask();

            var results = await Task.WhenAll(taskA, taskB);
            return (Encoding.UTF8.GetString(results[0].Span), Encoding.UTF8.GetString(results[1].Span));
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<(string OpOutput, string ChildHandlerOutput)> ExecuteRunOpAndChildHandlerNoInlineAsync(
        PluginLifecycleManager lifecycle,
        RunId runId,
        SpiderId spiderId,
        string sku)
    {
        var lease = await lifecycle.TryAcquireRunExecutionLeaseAsync(runId);
        Assert.NotNull(lease);
        using (lease!)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var spider = spiderReg!.Factory(null);
            var ctx = CreateTestCrawlContext(spiderId, lease.VersionKey.ContentHash);

            var opOutBytes = await spiderReg.Operations["echo"].Invoker(
                spider,
                Encoding.UTF8.GetBytes($"{{\"sku\":\"{sku}\"}}"),
                ctx,
                CancellationToken.None);

            var childCtx = CreateTestCrawlContext(spiderId, lease.VersionKey.ContentHash);
            using var ms = new MemoryStream(Encoding.UTF8.GetBytes(sku));
            await using var response = new CrawlResponse(
                new TransportMetadata(200, new Uri("https://source.local/detail")),
                new StreamingResponseBody(ms));
            await spiderReg.Handlers["parse.detail"].Invoker(spider, response, childCtx, CancellationToken.None);

            var childEffects = childCtx.CollectEffects();
            var childPayload = Encoding.UTF8.GetString(childEffects.Results[0].PayloadUtf8.Span);
            return (Encoding.UTF8.GetString(opOutBytes.Span), childPayload);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<string> ExecuteDevSessionEchoNoInlineAsync(
        DevelopmentSessionManager devManager,
        string sessionId,
        SpiderId spiderId,
        string sku)
    {
        var lease = await devManager.TryAcquireDevExecutionLeaseAsync(sessionId);
        Assert.NotNull(lease);
        using (lease!)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var spider = spiderReg!.Factory(null);
            var ctx = CreateTestCrawlContext(spiderId, lease.VersionKey.ContentHash);
            var outputBytes = await spiderReg.Operations["echo"].Invoker(
                spider,
                Encoding.UTF8.GetBytes($"{{\"sku\":\"{sku}\"}}"),
                ctx,
                CancellationToken.None);
            return Encoding.UTF8.GetString(outputBytes.Span);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void CapturePluginStrongReferenceNoInline(
        CollectibleAlcPluginLoader loader,
        PackageVersionKey key,
        SpiderId spiderId,
        StrongRefBox box)
    {
        Assert.True(loader.TryAcquireExecutionLease(key, out var lease));
        Assert.NotNull(lease);
        using (lease)
        {
            Assert.True(lease.Registry.TryGetRegisteredSpider(spiderId, out var spiderReg));
            var instance = spiderReg!.Factory(null);
            box.HeldReference = instance.GetType();
        }
    }

    // ===== Roslyn Real On-Disk Plugin & Dependency Compilers =====

    private string CompilePrivateHelperDll(string outputDir, string assemblyVersion, string helperReturnTag)
    {
        Directory.CreateDirectory(outputDir);
        var source = $$"""
            using System.Reflection;

            [assembly: AssemblyVersion("{{assemblyVersion}}")]

            namespace SharedHelper;

            public static class HelperInfo
            {
                public static string GetTag() => "{{helperReturnTag}}";
            }
            """;

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var tree = CSharpSyntaxTree.ParseText(source, parseOptions, path: "SharedHelper.cs", encoding: Encoding.UTF8);
        var compilation = CSharpCompilation.Create(
            assemblyName: "SharedHelper",
            syntaxTrees: [tree],
            references: _baseReferences,
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                nullableContextOptions: NullableContextOptions.Enable,
                optimizationLevel: OptimizationLevel.Debug));

        var dllPath = Path.Combine(outputDir, "SharedHelper.dll");
        var pdbPath = Path.Combine(outputDir, "SharedHelper.pdb");
        EmitToDisk(compilation, dllPath, pdbPath);
        return dllPath;
    }

    private void CompileSpiderPackageWithHelper(
        string outputDir,
        string packageId,
        string version,
        string spiderId,
        string assemblyName,
        string helperDllPath)
    {
        Directory.CreateDirectory(outputDir);
        var sanitizedNs = SanitizeNamespaceSegment(assemblyName);
        var source = $$"""
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;
            using SharedHelper;

            namespace PluginNs_{{sanitizedNs}};

            public sealed record HelperEchoInput(string Value);
            public sealed record HelperEchoOutput(string Tag, string Value, string PackageId);

            [Spider("{{spiderId}}", Version = "{{version}}", Capabilities = new[] { "http" })]
            public sealed class HelperBackedSpider : Spider
            {
                [SpiderOperation("echo", SchemaVersion = 1, Idempotency = IdempotencyClass.SafeIdempotent)]
                public ValueTask<HelperEchoOutput> EchoAsync(HelperEchoInput input, CrawlContext ctx, CancellationToken ct)
                {
                    ct.ThrowIfCancellationRequested();
                    return ValueTask.FromResult(new HelperEchoOutput(HelperInfo.GetTag(), input.Value, "{{packageId}}"));
                }
            }
            """;

        var refs = new List<MetadataReference>(_baseReferences)
        {
            MetadataReference.CreateFromFile(helperDllPath),
        };

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var tree = CSharpSyntaxTree.ParseText(source, parseOptions, path: $"{assemblyName}.cs", encoding: Encoding.UTF8);
        var compilation = CSharpCompilation.Create(
            assemblyName: assemblyName,
            syntaxTrees: [tree],
            references: refs,
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                nullableContextOptions: NullableContextOptions.Enable,
                optimizationLevel: OptimizationLevel.Debug));

        IIncrementalGenerator generator = new SpiderRegistrationGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [generator.AsSourceGenerator()],
            parseOptions: parseOptions);
        driver.RunGeneratorsAndUpdateCompilation(compilation, out var outputCompilation, out var genDiags);
        Assert.Empty(genDiags.Where(static d => d.Severity == DiagnosticSeverity.Error));

        var dllPath = Path.Combine(outputDir, $"{assemblyName}.dll");
        var pdbPath = Path.Combine(outputDir, $"{assemblyName}.pdb");
        EmitToDisk(outputCompilation, dllPath, pdbPath);

        var manifest = new SpiderPackageManifest(
            ManifestVersion: 1,
            PackageId: packageId,
            Version: version,
            SdkVersion: PluginPackagingOptions.DefaultSdkVersion,
            Runtime: "managed",
            EntryAssembly: $"{assemblyName}.dll",
            EntryType: $"Crawler.Generated.{sanitizedNs}.GeneratedSpiderRegistry",
            Spiders: [new SpiderManifestEntry(new SpiderId(spiderId), Operations: ["echo"], Handlers: Array.Empty<string>())],
            Capabilities: ["http"]);

        File.WriteAllText(
            Path.Combine(outputDir, SpiderManifestValidator.ManifestFileName),
            SpiderManifestValidator.SerializeCanonical(manifest),
            new UTF8Encoding(false));
    }

    private void CompilePolymorphicDtoPlugin(
        string outputDir,
        string packageId,
        string version,
        string spiderId,
        string assemblyName)
    {
        Directory.CreateDirectory(outputDir);
        var sanitizedNs = SanitizeNamespaceSegment(assemblyName);
        var source = $$"""
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;
            using Crawler.Tests.Unit;

            namespace PolyNs_{{sanitizedNs}};

            public sealed record PluginConcretePayload(string Sku, decimal Price) : IHostPolymorphicPayload;

            [Spider("{{spiderId}}", Version = "{{version}}")]
            public sealed class PolySpider : Spider
            {
                [SpiderOperation("emit.poly")]
                public async ValueTask EmitPolyAsync(CrawlContext ctx, CancellationToken ct)
                {
                    IHostPolymorphicPayload ifaceDto = new PluginConcretePayload("POLY-SKU-77", 19.99m);
                    object boxedDto = new PluginConcretePayload("POLY-SKU-77", 19.99m);
                    await ctx.EmitResultAsync<IHostPolymorphicPayload>(ifaceDto, ct: ct).ConfigureAwait(false);
                    await ctx.EmitResultAsync<object>(boxedDto, ct: ct).ConfigureAwait(false);
                }
            }
            """;

        var refs = new List<MetadataReference>(_baseReferences)
        {
            MetadataReference.CreateFromFile(typeof(IHostPolymorphicPayload).Assembly.Location),
        };

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var tree = CSharpSyntaxTree.ParseText(source, parseOptions, path: $"{assemblyName}.cs", encoding: Encoding.UTF8);
        var compilation = CSharpCompilation.Create(
            assemblyName,
            [tree],
            refs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        IIncrementalGenerator generator = new SpiderRegistrationGenerator();
        CSharpGeneratorDriver.Create([generator.AsSourceGenerator()], parseOptions: parseOptions)
            .RunGeneratorsAndUpdateCompilation(compilation, out var outComp, out var genDiags);
        Assert.Empty(genDiags.Where(static d => d.Severity == DiagnosticSeverity.Error));

        EmitToDisk(outComp, Path.Combine(outputDir, $"{assemblyName}.dll"), Path.Combine(outputDir, $"{assemblyName}.pdb"));

        var manifest = new SpiderPackageManifest(
            1, packageId, version, PluginPackagingOptions.DefaultSdkVersion, "managed",
            $"{assemblyName}.dll", $"Crawler.Generated.{sanitizedNs}.GeneratedSpiderRegistry",
            [new SpiderManifestEntry(new SpiderId(spiderId), ["emit.poly"], Array.Empty<string>())],
            Array.Empty<string>());
        File.WriteAllText(Path.Combine(outputDir, "spider.json"), SpiderManifestValidator.SerializeCanonical(manifest), new UTF8Encoding(false));
    }

    private void CompileMultiSpiderPackage(
        string outputDir,
        string packageId,
        string version,
        string assemblyName,
        string spiderIdA,
        string spiderIdB)
    {
        Directory.CreateDirectory(outputDir);
        var sanitizedNs = SanitizeNamespaceSegment(assemblyName);
        var source = $$"""
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace SuiteNs_{{sanitizedNs}};

            [Spider("{{spiderIdA}}", Version = "{{version}}")]
            public sealed class AlphaSpider : Spider
            {
                [SpiderOperation("ping")]
                public ValueTask<string> PingAsync(CrawlContext ctx, CancellationToken ct) => ValueTask.FromResult("alpha-v1");
            }

            [Spider("{{spiderIdB}}", Version = "{{version}}")]
            public sealed class BetaSpider : Spider
            {
                [SpiderOperation("ping")]
                public ValueTask<string> PingAsync(CrawlContext ctx, CancellationToken ct) => ValueTask.FromResult("beta-v1");
            }
            """;

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var compilation = CSharpCompilation.Create(
            assemblyName,
            [CSharpSyntaxTree.ParseText(source, parseOptions)],
            _baseReferences,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        IIncrementalGenerator gen = new SpiderRegistrationGenerator();
        CSharpGeneratorDriver.Create([gen.AsSourceGenerator()], parseOptions: parseOptions)
            .RunGeneratorsAndUpdateCompilation(compilation, out var outComp, out var genDiags);
        Assert.Empty(genDiags.Where(static d => d.Severity == DiagnosticSeverity.Error));

        EmitToDisk(outComp, Path.Combine(outputDir, $"{assemblyName}.dll"), Path.Combine(outputDir, $"{assemblyName}.pdb"));

        var manifest = new SpiderPackageManifest(
            1, packageId, version, PluginPackagingOptions.DefaultSdkVersion, "managed",
            $"{assemblyName}.dll", $"Crawler.Generated.{sanitizedNs}.GeneratedSpiderRegistry",
            [
                new SpiderManifestEntry(new SpiderId(spiderIdA), ["ping"], Array.Empty<string>()),
                new SpiderManifestEntry(new SpiderId(spiderIdB), ["ping"], Array.Empty<string>()),
            ],
            Array.Empty<string>());
        File.WriteAllText(Path.Combine(outputDir, "spider.json"), SpiderManifestValidator.SerializeCanonical(manifest), new UTF8Encoding(false));
    }

    private void CompileThrowingRegistrationPlugin(
        string outputDir,
        string packageId,
        string version,
        string spiderId,
        string assemblyName)
    {
        Directory.CreateDirectory(outputDir);
        var source = """
            using System;
            using Crawler.Abstractions.Identifiers;
            using Crawler.Sdk.Registration;

            namespace ThrowNs;

            public sealed class CustomPluginBoomException(string msg) : Exception(msg);

            public sealed class ExplodingRegistration : ISpiderRegistration
            {
                public void Register(SpiderRegistrationRegistry registry, PackageVersionKey? packageVersionOverride = null) =>
                    throw new CustomPluginBoomException("Boom with Authorization: Bearer my-secret-token-xyz");
            }
            """;

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var compilation = CSharpCompilation.Create(
            assemblyName,
            [CSharpSyntaxTree.ParseText(source, parseOptions)],
            _baseReferences,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        EmitToDisk(compilation, Path.Combine(outputDir, $"{assemblyName}.dll"), Path.Combine(outputDir, $"{assemblyName}.pdb"));

        var manifest = new SpiderPackageManifest(
            1, packageId, version, PluginPackagingOptions.DefaultSdkVersion, "managed",
            $"{assemblyName}.dll", "ThrowNs.ExplodingRegistration",
            [new SpiderManifestEntry(new SpiderId(spiderId), ["op"], Array.Empty<string>())],
            Array.Empty<string>());
        File.WriteAllText(Path.Combine(outputDir, "spider.json"), SpiderManifestValidator.SerializeCanonical(manifest), new UTF8Encoding(false));
    }

    private void CompileSpiderPackage(
        string outputDir,
        string packageId,
        string version,
        string spiderId,
        string assemblyName,
        string returnTag,
        bool includeConfigSchema = false,
        string? sdkVersionOverride = null,
        string? configSchemaOverride = null,
        IReadOnlyList<string>? manifestOperationsOverride = null)
    {
        Directory.CreateDirectory(outputDir);
        var sanitizedNs = SanitizeNamespaceSegment(assemblyName);
        var sourceFileName = $"{assemblyName}.cs";
        var source = $$"""
            using System;
            using System.Diagnostics;
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Http;
            using Crawler.Sdk.Spiders;

            namespace PluginNs_{{sanitizedNs}};

            public sealed record EchoInput(string Sku);
            public sealed record EchoOutput(string Sku, string Tag, string PdbFrame);

            [Spider("{{spiderId}}", Version = "{{version}}", Capabilities = new[] { "http" })]
            public sealed class SyntheticSpider : Spider
            {
                [SpiderOperation("echo", SchemaVersion = 1, Idempotency = IdempotencyClass.SafeIdempotent)]
                public ValueTask<EchoOutput> EchoAsync(EchoInput input, CrawlContext ctx, CancellationToken ct)
                {
                    ct.ThrowIfCancellationRequested();
                    var frame = new StackFrame(0, needFileInfo: true);
                    var pdbInfo = $"{frame.GetFileName()}:{frame.GetFileLineNumber()}";
                    return ValueTask.FromResult(new EchoOutput(input.Sku, "{{returnTag}}", pdbInfo));
                }

                [CrawlHandler("parse.detail")]
                public async ValueTask ParseDetailAsync(CrawlResponse response, CrawlContext ctx, CancellationToken ct)
                {
                    var text = await response.ReadUtf8StringAsync(ct: ct).ConfigureAwait(false);
                    await ctx.EmitResultAsync(new EchoOutput(text, "{{returnTag}}:child", "handler"), ct: ct).ConfigureAwait(false);
                }
            }
            """;

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var tree = CSharpSyntaxTree.ParseText(source, parseOptions, path: sourceFileName, encoding: Encoding.UTF8);
        var compilation = CSharpCompilation.Create(
            assemblyName: assemblyName,
            syntaxTrees: [tree],
            references: _baseReferences,
            options: new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                nullableContextOptions: NullableContextOptions.Enable,
                optimizationLevel: OptimizationLevel.Debug));

        IIncrementalGenerator generator = new SpiderRegistrationGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [generator.AsSourceGenerator()],
            parseOptions: parseOptions);
        driver.RunGeneratorsAndUpdateCompilation(compilation, out var outputCompilation, out var genDiags);
        Assert.Empty(genDiags.Where(static d => d.Severity == DiagnosticSeverity.Error));

        var dllPath = Path.Combine(outputDir, $"{assemblyName}.dll");
        var pdbPath = Path.Combine(outputDir, $"{assemblyName}.pdb");
        EmitToDisk(outputCompilation, dllPath, pdbPath);

        string? configSchema = configSchemaOverride;
        if (includeConfigSchema && configSchema is null)
        {
            var schemasDir = Path.Combine(outputDir, "schemas");
            Directory.CreateDirectory(schemasDir);
            File.WriteAllText(Path.Combine(schemasDir, "config.json"), """{"type":"object"}""", new UTF8Encoding(false));
            configSchema = "schemas/config.json";
        }

        var manifest = new SpiderPackageManifest(
            ManifestVersion: 1,
            PackageId: packageId,
            Version: version,
            SdkVersion: sdkVersionOverride ?? PluginPackagingOptions.DefaultSdkVersion,
            Runtime: "managed",
            EntryAssembly: $"{assemblyName}.dll",
            EntryType: $"Crawler.Generated.{sanitizedNs}.GeneratedSpiderRegistry",
            Spiders:
            [
                new SpiderManifestEntry(
                    new SpiderId(spiderId),
                    Operations: manifestOperationsOverride ?? ["echo"],
                    Handlers: ["parse.detail"]),
            ],
            Capabilities: ["http"],
            ConfigurationSchema: configSchema);

        File.WriteAllText(
            Path.Combine(outputDir, SpiderManifestValidator.ManifestFileName),
            SpiderManifestValidator.SerializeCanonical(manifest),
            new UTF8Encoding(false));
    }

    private static void EmitToDisk(Compilation compilation, string dllPath, string pdbPath)
    {
        using var peStream = new FileStream(dllPath, FileMode.Create, FileAccess.Write, FileShare.None);
        using var pdbStream = new FileStream(pdbPath, FileMode.Create, FileAccess.Write, FileShare.None);
        var emitOptions = new EmitOptions(debugInformationFormat: DebugInformationFormat.PortablePdb);
        var result = compilation.Emit(peStream, pdbStream, options: emitOptions);
        Assert.True(
            result.Success,
            string.Join(Environment.NewLine, result.Diagnostics.Select(static d => d.ToString())));
    }

    private static void CreateRawZip(string zipPath, params (string EntryName, byte[] Content)[] entries)
    {
        using var fs = new FileStream(zipPath, FileMode.Create, FileAccess.Write, FileShare.None);
        using var zip = new ZipArchive(fs, ZipArchiveMode.Create);
        foreach (var (name, content) in entries)
        {
            var entry = zip.CreateEntry(name, CompressionLevel.SmallestSize);
            if (content.Length > 0)
            {
                using var es = entry.Open();
                es.Write(content, 0, content.Length);
            }
        }
    }

    private static void CreateRawZipWithExternalAttributes(
        string zipPath,
        params (string EntryName, byte[] Content, int ExternalAttributes)[] entries)
    {
        using var fs = new FileStream(zipPath, FileMode.Create, FileAccess.Write, FileShare.None);
        using var zip = new ZipArchive(fs, ZipArchiveMode.Create);
        foreach (var (name, content, extAttr) in entries)
        {
            var entry = zip.CreateEntry(name, CompressionLevel.SmallestSize);
            entry.ExternalAttributes = extAttr;
            using var es = entry.Open();
            es.Write(content, 0, content.Length);
        }
    }

    private static List<MetadataReference> CollectBaseMetadataReferences()
    {
        var refs = new List<MetadataReference>();
        var loadedPaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        void AddAssembly(Assembly asm)
        {
            if (!asm.IsDynamic && !string.IsNullOrEmpty(asm.Location) && loadedPaths.Add(asm.Location))
            {
                refs.Add(MetadataReference.CreateFromFile(asm.Location));
            }
        }

        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (var path in tpa.Split(Path.PathSeparator))
            {
                var fileName = Path.GetFileName(path);
                if (fileName.StartsWith("System.", StringComparison.OrdinalIgnoreCase) ||
                    fileName.Equals("netstandard.dll", StringComparison.OrdinalIgnoreCase) ||
                    fileName.Equals("mscorlib.dll", StringComparison.OrdinalIgnoreCase))
                {
                    if (loadedPaths.Add(path))
                    {
                        refs.Add(MetadataReference.CreateFromFile(path));
                    }
                }
            }
        }

        AddAssembly(typeof(GlobalTaskId).Assembly);
        AddAssembly(typeof(SpiderAttribute).Assembly);
        AddAssembly(typeof(SpiderJsonSerializer).Assembly);

        return refs;
    }

    private static string SanitizeNamespaceSegment(string assemblyName)
    {
        var sb = new StringBuilder(assemblyName.Length);
        foreach (var c in assemblyName)
        {
            sb.Append(char.IsLetterOrDigit(c) || c == '_' ? c : '_');
        }

        if (sb.Length == 0 || char.IsDigit(sb[0]))
        {
            sb.Insert(0, '_');
        }

        return sb.ToString();
    }

    private static CrawlContext CreateTestCrawlContext(SpiderId spiderId, string versionHash)
    {
        var tenant = new TenantId("tenant-plugin-test");
        return new CrawlContext(
            new RunId("run-plugin-test"),
            new GlobalTaskId(42),
            AttemptEpoch.Initial,
            tenant,
            new SolutionId("sol-plugin-test"),
            spiderId,
            versionHash,
            new DummyCrawlClient(),
            new SessionContext(tenant, "plugin-test"));
    }

    private sealed class StrongRefBox
    {
        public object? HeldReference { get; set; }
    }

    private sealed class MutableTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc;

        public void Advance(TimeSpan delta) => _now = _now.Add(delta);

        public override DateTimeOffset GetUtcNow() => _now;
    }

    private sealed class DummyCrawlClient : ICrawlClient
    {
        public ValueTask<CrawlResponse> SendAsync(RequestSpec spec, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<CrawlResponse> SendAsync(RequestTarget target, Action<RequestBuilder> configureAndSign, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<TResponse> SendJsonAsync<TResponse>(RequestSpec spec, System.Text.Json.Serialization.Metadata.JsonTypeInfo<TResponse>? typeInfo = null, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<TResponse> SendJsonAsync<TResponse>(RequestTarget target, Action<RequestBuilder> configureAndSign, System.Text.Json.Serialization.Metadata.JsonTypeInfo<TResponse>? typeInfo = null, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }
}
