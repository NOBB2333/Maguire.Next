using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Assets;
using Crawler.Assets.Catalog;
using Crawler.Assets.GarbageCollection;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Persistence.PostgreSql;
using Crawler.Persistence.Sqlite;
using Crawler.Scheduling.Resources;
using Crawler.Storage.Local;
using Crawler.Transport.Downloader;
using Crawler.Transport.Http;
using Crawler.Transport.Playwright;
using Xunit;
using Xunit.Abstractions;

namespace Crawler.Tests.Integration;

[Collection(PostgresIntegrationCollection.Name)]
public sealed class AssetDownloadAcceptanceTests(
    PostgresContainerFixture postgresFixture,
    ITestOutputHelper output)
{
    private readonly PostgresContainerFixture _postgres = postgresFixture;
    private readonly ITestOutputHelper _output = output;

    [Fact]
    public async Task R09_PartialDownloadCrash_ResumesViaRangeAndIfRange206_WithExactSha256AndFlushedCheckpointInvariant()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("r09-resume");
        try
        {
            const long totalSize = 256 * 1024;
            const int seed = 77;
            const string assetToken = "r09-resume-file";
            var expectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed, assetToken, totalSize);
            var url = new Uri(server.BaseAddress, $"/api/assets/file?id={assetToken}&size={totalSize}&seed={seed}&chunkBytes=16384");

            var storeDir = Path.Combine(tempRoot, "objects");
            var stagingDir = Path.Combine(tempRoot, "staging");
            var dbPath = Path.Combine(tempRoot, "catalog.db");

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-r09",
                RootDirectory = storeDir,
                MinFreeDiskBytes = 1024,
            });

            using var catalog = new SqliteAssetCatalogStore(SqlitePersistenceOptions.FromDatabasePath(dbPath));
            await catalog.MigrateAsync();

            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var engineOpts = new AssetDownloadEngineOptions
            {
                StagingDirectory = stagingDir,
                SmallFileThresholdBytes = 1024, // Force disk-staged resumable path
                ChunkBufferBytes = 16 * 1024,
                CheckpointFlushIntervalBytes = 32 * 1024,
                MinFreeDiskBytes = 1024,
            };

            var assetId = new AssetId("asset-r09-crash-resume");
            var tenant = new TenantId("tenant-r09");
            long flushedBeforeCrash = 0;

            // Phase 1: Start download, simulate hard crash right after checkpoint >= 64 KiB is flushed to disk!
            var engine1 = new AssetDownloadEngine(http, objectStore, catalog, governor, ssrf, options: engineOpts);
            using var crashCts = new CancellationTokenSource();

            var crashReq = new AssetDownloadRequest(
                assetId: assetId,
                tenantId: tenant,
                sourceId: "src-r09",
                uri: url,
                preferredStrategy: AssetDownloadStrategy.ResumableRange,
                onCheckpointSavedAsync: (cp, _) =>
                {
                    if (cp.FlushedBytes >= 64 * 1024)
                    {
                        // Verify R09 hard invariant: durable FlushedBytes NEVER exceeds bytes actually on disk!
                        Assert.NotNull(cp.StagingFilePath);
                        Assert.True(File.Exists(cp.StagingFilePath!));
                        var onDiskBytes = new FileInfo(cp.StagingFilePath!).Length;
                        Assert.True(
                            cp.FlushedBytes <= onDiskBytes,
                            $"Durable checkpoint FlushedBytes ({cp.FlushedBytes}) exceeded disk file length ({onDiskBytes})!");
                        flushedBeforeCrash = cp.FlushedBytes;
                        crashCts.Cancel();
                    }

                    return ValueTask.CompletedTask;
                });

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await engine1.DownloadAsync(crashReq, crashCts.Token));

            Assert.True(flushedBeforeCrash >= 64 * 1024);

            // Verify durable checkpoint survived in SQLite and matches flushed bytes <= on-disk length.
            var persistedCp = await catalog.GetCheckpointAsync(tenant, assetId);
            Assert.NotNull(persistedCp);
            Assert.Equal(flushedBeforeCrash, persistedCp!.FlushedBytes);
            Assert.True(AssetDownloadEngine.IsStrongETag(persistedCp.StrongETag));

            // Phase 2: Brand-new AssetDownloadEngine instance resumes cleanly via Range + If-Range -> 206 Partial Content!
            var engine2 = new AssetDownloadEngine(http, objectStore, catalog, governor, ssrf, options: engineOpts);
            var resumeReq = new AssetDownloadRequest(
                assetId: assetId,
                tenantId: tenant,
                sourceId: "src-r09",
                uri: url,
                expectedSha256: expectedSha,
                preferredStrategy: AssetDownloadStrategy.ResumableRange);

            var outcome = await engine2.DownloadAsync(resumeReq);
            Assert.Equal(AssetDownloadStatus.Completed, outcome.Status);
            Assert.True(outcome.UsedRangeResume);
            Assert.Equal(flushedBeforeCrash, outcome.ResumedFromOffset);
            Assert.False(outcome.RestartedFromScratch);
            Assert.Equal(expectedSha, outcome.ContentSha256);
            Assert.NotNull(outcome.Object);
            Assert.Equal(totalSize, outcome.Object!.SizeBytes);
            Assert.Equal(totalSize - flushedBeforeCrash, outcome.BytesTransferred);

            // Checkpoint must be deleted after atomic publish.
            Assert.Null(await catalog.GetCheckpointAsync(tenant, assetId));

            // Verify stored object bytes on disk hash to exact expected SHA-256!
            Assert.True(ObjectKey.TryParseFullPath(outcome.Object.ObjectKey, out var objKey));
            await using var storedStream = await objectStore.GetRangeAsync(objKey!);
            var storedBytes = await ReadAllBytesAsync(storedStream);
            Assert.Equal(totalSize, storedBytes.Length);
            Assert.Equal(expectedSha, Convert.ToHexStringLower(SHA256.HashData(storedBytes)));

            // All resource permits must return cleanly to 0 in-flight!
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task R09_NoRangeServerReturns200Ok_RestartsFromScratchWithoutAppending_WithExactSha256()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("r09-norange");
        try
        {
            const long totalSize = 160 * 1024;
            const int seed = 88;
            const string token = "r09-norange-file";
            var expectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed, token, totalSize);
            var url = new Uri(server.BaseAddress, $"/api/assets/file?id={token}&size={totalSize}&seed={seed}&noRange=true&chunkBytes=16384");

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-norange",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var engine = new AssetDownloadEngine(
                http,
                objectStore,
                catalog,
                governor,
                ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 16 * 1024,
                    CheckpointFlushIntervalBytes = 32 * 1024,
                    MinFreeDiskBytes = 1024,
                });

            var assetId = new AssetId("asset-r09-norange");
            var tenant = new TenantId("tenant-r09");

            // Phase 1: Crash halfway through to create a flushed partial file + checkpoint with strong ETag.
            using var crashCts = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await engine.DownloadAsync(new AssetDownloadRequest(
                    assetId,
                    tenant,
                    "src-norange",
                    url,
                    preferredStrategy: AssetDownloadStrategy.ResumableRange,
                    onCheckpointSavedAsync: (cp, _) =>
                    {
                        if (cp.FlushedBytes >= 64 * 1024)
                        {
                            crashCts.Cancel();
                        }

                        return ValueTask.CompletedTask;
                    }),
                    crashCts.Token));

            var cpBeforeResume = await catalog.GetCheckpointAsync(tenant, assetId);
            Assert.NotNull(cpBeforeResume);
            Assert.True(cpBeforeResume!.FlushedBytes >= 64 * 1024);

            // Phase 2: Resume sends Range + If-Range, server ignores Range and returns 200 OK full body ->
            // Engine MUST NOT append onto existing 64 KiB! Must truncate to 0 and download exact 160 KiB!
            var outcome = await engine.DownloadAsync(new AssetDownloadRequest(
                assetId,
                tenant,
                "src-norange",
                url,
                expectedSha256: expectedSha,
                preferredStrategy: AssetDownloadStrategy.ResumableRange));

            Assert.Equal(AssetDownloadStatus.Completed, outcome.Status);
            Assert.False(outcome.UsedRangeResume);
            Assert.True(outcome.RestartedFromScratch);
            Assert.Equal(totalSize, outcome.BytesTransferred);
            Assert.Equal(totalSize, outcome.Object!.SizeBytes);
            Assert.Equal(expectedSha, outcome.ContentSha256);

            // Weak ETag (W/"...") MUST NEVER be persisted as StrongETag or used for Range resume (RFC 9110 §13.1.5 / R09)!
            var weakToken = "r09-weak-etag-file";
            var weakExpectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(89, weakToken, totalSize);
            var weakUrl = new Uri(server.BaseAddress, $"/api/assets/file?id={weakToken}&size={totalSize}&seed=89&weakEtag=true&chunkBytes=16384");
            var weakAssetId = new AssetId("asset-r09-weak");

            using var weakCrashCts = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await engine.DownloadAsync(new AssetDownloadRequest(
                    weakAssetId,
                    tenant,
                    "src-weak",
                    weakUrl,
                    preferredStrategy: AssetDownloadStrategy.ResumableRange,
                    onCheckpointSavedAsync: (cp, _) =>
                    {
                        Assert.Null(cp.StrongETag); // Weak ETag MUST NOT be stored as StrongETag!
                        if (cp.FlushedBytes >= 64 * 1024)
                        {
                            weakCrashCts.Cancel();
                        }

                        return ValueTask.CompletedTask;
                    }),
                    weakCrashCts.Token));

            var weakOutcome = await engine.DownloadAsync(new AssetDownloadRequest(
                weakAssetId,
                tenant,
                "src-weak",
                weakUrl,
                expectedSha256: weakExpectedSha,
                preferredStrategy: AssetDownloadStrategy.ResumableRange));
            Assert.Equal(AssetDownloadStatus.Completed, weakOutcome.Status);
            Assert.False(weakOutcome.UsedRangeResume);
            Assert.Equal(weakExpectedSha, weakOutcome.ContentSha256);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false)] // RFC-compliant server: If-Range fails -> returns 200 OK with v2
    [InlineData(true)]  // Broken server: ignores If-Range and illegally sends 206 with v2 ETag -> Engine rejects 206 and restarts clean!
    public async Task R09_RotatingETagMidResume_PreventsMixedVersionCorruption_AndMatchesNewVersionSha256(bool brokenServerIgnoresIfRange)
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory($"r09-rotate-{brokenServerIgnoresIfRange}");
        try
        {
            const long totalSize = 192 * 1024;
            const int seed1 = 101;
            const int seed2 = 202;
            var key = $"rot-{Guid.NewGuid():N}";
            var expectedV2Sha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed2, $"{key}-v2", totalSize);
            var url = new Uri(
                server.BaseAddress,
                $"/api/assets/rotating?key={key}&size={totalSize}&seed1={seed1}&seed2={seed2}&rotateAfter=1&ignoreIfRange={(brokenServerIgnoresIfRange ? "true" : "false")}");

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-rotate",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var engine = new AssetDownloadEngine(
                http,
                objectStore,
                catalog,
                governor,
                ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 16 * 1024,
                    CheckpointFlushIntervalBytes = 32 * 1024,
                    MinFreeDiskBytes = 1024,
                });

            var assetId = new AssetId($"asset-rotate-{Guid.NewGuid():N}");
            var tenant = new TenantId("tenant-rotate");

            // Hit #1 serves version 1 (seed1) -> crash after 64 KiB flushed.
            using var crashCts = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await engine.DownloadAsync(new AssetDownloadRequest(
                    assetId,
                    tenant,
                    "src-rotate",
                    url,
                    preferredStrategy: AssetDownloadStrategy.ResumableRange,
                    onCheckpointSavedAsync: (cp, _) =>
                    {
                        if (cp.FlushedBytes >= 64 * 1024)
                        {
                            crashCts.Cancel();
                        }

                        return ValueTask.CompletedTask;
                    }),
                    crashCts.Token));

            // Hit #2 rotates to version 2 (seed2) with brand-new strong ETag!
            var outcome = await engine.DownloadAsync(new AssetDownloadRequest(
                assetId,
                tenant,
                "src-rotate",
                url,
                expectedSha256: expectedV2Sha,
                preferredStrategy: AssetDownloadStrategy.ResumableRange));

            Assert.Equal(AssetDownloadStatus.Completed, outcome.Status);
            Assert.False(outcome.UsedRangeResume);
            Assert.True(outcome.RestartedFromScratch);
            Assert.Equal(totalSize, outcome.Object!.SizeBytes);
            Assert.Equal(expectedV2Sha, outcome.ContentSha256);

            Assert.True(ObjectKey.TryParseFullPath(outcome.Object.ObjectKey, out var objKey));
            await using var readBack = await objectStore.GetRangeAsync(objKey!);
            var bytes = await ReadAllBytesAsync(readBack);
            Assert.Equal(expectedV2Sha, Convert.ToHexStringLower(SHA256.HashData(bytes)));
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task R09_UnknownLengthChunkedStream_SucceedsWithinCap_AndRejectsOversizedStreamAtExpectedMaxBytes()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("r09-unknown");
        try
        {
            const long size = 128 * 1024;
            const int seed = 55;
            var expectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed, "chunked-asset", size);
            var url = new Uri(server.BaseAddress, $"/api/assets/unknown-length?id=chunked-asset&size={size}&seed={seed}&chunkBytes=16384");

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-unknown",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var engine = new AssetDownloadEngine(
                http,
                objectStore,
                catalog,
                governor,
                ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    ChunkBufferBytes = 16 * 1024,
                    CheckpointFlushIntervalBytes = 32 * 1024,
                    MinFreeDiskBytes = 1024,
                });

            var tenant = new TenantId("tenant-unknown");

            // 1. Oversized unknown-length stream MUST be aborted as soon as ExpectedMaxBytes is exceeded!
            var cappedOutcome = await engine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-over-cap"),
                tenant,
                "src-unknown",
                url,
                expectedMaxBytes: 40 * 1024));

            Assert.Equal(AssetDownloadStatus.Failed, cappedOutcome.Status);
            Assert.Equal(ErrorCategory.ResourceExhausted, cappedOutcome.ErrorCategory);
            Assert.Null(cappedOutcome.Object);
            Assert.Null(await catalog.GetCheckpointAsync(tenant, new AssetId("asset-over-cap")));

            // 2. Within ExpectedMaxBytes succeeds with exact SHA-256!
            var okOutcome = await engine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-under-cap"),
                tenant,
                "src-unknown",
                url,
                expectedSha256: expectedSha,
                expectedMaxBytes: 256 * 1024));

            Assert.Equal(AssetDownloadStatus.Completed, okOutcome.Status);
            Assert.Equal(size, okOutcome.Object!.SizeBytes);
            Assert.Equal(expectedSha, okOutcome.ContentSha256);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task CasPerTenantDeduplication_AndZeroCrossTenantLeakage_VerifiedOnRealPostgres16AndSqlite()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("cas-pg-sqlite");
        try
        {
            // Verify against REAL Docker PostgreSQL 16 (V001–V004)!
            await using var pgCatalog = new PostgresAssetCatalogStore(new PostgresPersistenceOptions
            {
                ConnectionString = _postgres.ConnectionString,
            });
            await pgCatalog.MigrateAsync();

            await RunCasAndValidatorSuiteAsync(server, pgCatalog, Path.Combine(tempRoot, "pg-store"), "pg16");

            // Also verify identically against REAL on-disk SQLite WAL (V001–V004)!
            using var sqliteCatalog = new SqliteAssetCatalogStore(
                SqlitePersistenceOptions.FromDatabasePath(Path.Combine(tempRoot, "sqlite-cas.db")));
            await sqliteCatalog.MigrateAsync();

            await RunCasAndValidatorSuiteAsync(server, sqliteCatalog, Path.Combine(tempRoot, "sqlite-store"), "sqlite");
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task LargeSlowDownload_AndConcurrentShortJsonFairness_PreventHeadOfLineBlocking()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("fairness");
        try
        {
            // Separate FileSlot (limit 2) vs RequestConcurrency (limit 8):
            // 4 concurrent slow asset downloads can occupy AT MOST 2 RequestConcurrency slots (capped by FileSlot=2),
            // leaving 6 RequestConcurrency slots immediately free for 20 short JSON requests!
            var authority = new InMemoryQuotaGrantAuthority();
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 2));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 8));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 500, burstCapacity: 500, windowSeconds: 1));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 32L * 1024 * 1024));
            await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.DiskStagingBytes, limit: 32L * 1024 * 1024));

            using var governor = new ClusterResourceGovernor(authority);
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-fairness",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            var engine = new AssetDownloadEngine(
                http,
                objectStore,
                catalog,
                governor,
                ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 16 * 1024,
                    CheckpointFlushIntervalBytes = 64 * 1024,
                    MinFreeDiskBytes = 1024,
                });

            var tenant = new TenantId("tenant-fair");
            var slowAssetUrl = new Uri(server.BaseAddress, "/api/assets/file?id=slow-big&size=262144&seed=7&chunkBytes=16384&delayPerChunkMs=40");
            var shortJsonUrl = new Uri(server.BaseAddress, "/api/catalog?pageSize=5&totalItems=5");

            // Launch 4 slow asset downloads (~640ms each, 2 concurrent -> ~1300ms total).
            var slowAssetTasks = Enumerable.Range(0, 4)
                .Select(i => Task.Run(async () => await engine.DownloadAsync(new AssetDownloadRequest(
                    new AssetId($"slow-asset-{i}"),
                    tenant,
                    "src-assets",
                    slowAssetUrl,
                    resourceScope: new ResourceScopeVector(tenantId: tenant, sourceId: "src-assets", taskClass: "asset"),
                    useConditionalValidators: false))))
                .ToArray();

            // Give slow assets a brief head start so both FileSlot permits are saturated.
            await Task.Delay(80);

            // Launch 20 concurrent short JSON requests while slow assets are saturating FileSlot!
            var jsonSw = Stopwatch.StartNew();
            var jsonTasks = Enumerable.Range(0, 20)
                .Select(i => Task.Run(async () =>
                {
                    var jsonScope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-json", taskClass: "json");
                    var permits = await governor.AcquireAllAsync([
                        new ResourceReservationRequest(jsonScope, ResourceKind.RequestConcurrency, 1),
                        new ResourceReservationRequest(jsonScope, ResourceKind.RequestRate, 1),
                    ]);
                    try
                    {
                        using var prep = new PreparedRequest("GET", shortJsonUrl, "src-json", responseMode: ResponseMode.Buffer);
                        var ctx = new TransportContext(new RunId("run-json"), new GlobalTaskId(i + 1), AttemptEpoch.Initial, tenant, "src-json", null, 64 * 1024);
                        await using var resp = await http.SendAsync(prep, ctx);
                        Assert.Equal(200, resp.StatusCode);
                    }
                    finally
                    {
                        for (var p = permits.Count - 1; p >= 0; p--)
                        {
                            await permits[p].DisposeAsync();
                        }
                    }
                }))
                .ToArray();

            await Task.WhenAll(jsonTasks);
            jsonSw.Stop();

            // Verify short JSON tasks finished BEFORE the slow asset queue drained (zero head-of-line blocking!).
            var slowAssetsStillRunning = slowAssetTasks.Any(static t => !t.IsCompleted);
            Assert.True(
                slowAssetsStillRunning || jsonSw.ElapsedMilliseconds < 500,
                $"Short JSON tasks experienced head-of-line blocking behind slow assets (elapsed={jsonSw.ElapsedMilliseconds} ms).");

            var slowOutcomes = await Task.WhenAll(slowAssetTasks);
            Assert.All(slowOutcomes, o => Assert.True(o.Status is AssetDownloadStatus.Completed or AssetDownloadStatus.DeduplicatedCas));

            // All permits return cleanly to 0!
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task R12_DiskFullAndStagingQuotaBackpressure_HaltsCleanlyWithZeroCorruptionOfCommittedState()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("r12-diskfull");
        try
        {
            var urlSmall = new Uri(server.BaseAddress, "/api/assets/file?id=committed-ok&size=32768&seed=1");
            var urlLarge = new Uri(server.BaseAddress, "/api/assets/file?id=too-big-staging&size=262144&seed=2");
            var expectedSmallSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(1, "committed-ok", 32768);

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-r12",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));
            var stagingDir = Path.Combine(tempRoot, "staging");

            // 1. Commit a valid baseline object first.
            var healthyEngine = new AssetDownloadEngine(
                http, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = stagingDir,
                    MinFreeDiskBytes = 1024,
                });

            var tenant = new TenantId("tenant-r12");
            var committed = await healthyEngine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-committed"), tenant, "src-r12", urlSmall));
            Assert.Equal(AssetDownloadStatus.Completed, committed.Status);

            // Also persist an existing checkpoint that must NOT be corrupted by disk-full backpressure on another asset!
            var preservedCp = new AssetCheckpointRecord(
                new AssetId("asset-preserved-cp"), tenant, "src-r12", "https://example.test/preserved",
                "\"e1\"", DateTimeOffset.UtcNow, 100_000, 16_384, null, null, null, "[]", "[]", Version: 3, DateTimeOffset.UtcNow);
            Assert.True(await catalog.SaveCheckpointAsync(preservedCp));

            // 2. Trigger deterministic disk-full / staging-quota backpressure via MaxStagingBytes = 32 KiB!
            var constrainedEngine = new AssetDownloadEngine(
                http, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = stagingDir,
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 16 * 1024,
                    CheckpointFlushIntervalBytes = 16 * 1024,
                    MaxStagingBytes = 32 * 1024, // Tighter than 256 KiB download!
                    MinFreeDiskBytes = 1024,
                });

            var backpressureOutcome = await constrainedEngine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-disk-full"), tenant, "src-r12", urlLarge, preferredStrategy: AssetDownloadStrategy.ResumableRange));

            Assert.Equal(AssetDownloadStatus.DiskFullBackpressure, backpressureOutcome.Status);
            Assert.Equal(ErrorCategory.ResourceExhausted, backpressureOutcome.ErrorCategory);

            // 3. Also test FreeDiskSpaceProvider simulating 0 free bytes!
            var zeroFreeEngine = new AssetDownloadEngine(
                http, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = stagingDir,
                    SmallFileThresholdBytes = 1024,
                    MinFreeDiskBytes = 64L * 1024 * 1024,
                    FreeDiskSpaceProvider = static () => 512,
                });
            var zeroFreeOutcome = await zeroFreeEngine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-zero-free"), tenant, "src-r12", urlLarge, preferredStrategy: AssetDownloadStrategy.ResumableRange));
            Assert.Equal(AssetDownloadStatus.DiskFullBackpressure, zeroFreeOutcome.Status);

            // 4. Verify baseline committed object & preserved checkpoint remain 100% uncorrupted!
            Assert.True(ObjectKey.TryParseFullPath(committed.Object!.ObjectKey, out var committedKey));
            await using var readBack = await objectStore.GetRangeAsync(committedKey!);
            var bytes = await ReadAllBytesAsync(readBack);
            Assert.Equal(expectedSmallSha, Convert.ToHexStringLower(SHA256.HashData(bytes)));

            var cpCheck = await catalog.GetCheckpointAsync(preservedCp.TenantId, preservedCp.AssetId);
            Assert.NotNull(cpCheck);
            Assert.Equal(preservedCp.FlushedBytes, cpCheck!.FlushedBytes);
            Assert.Equal(preservedCp.Version, cpCheck.Version);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task AssetOrphanGarbageCollector_SparesActiveGraceUploadsAndReferencedObjects_SweepsExpiredOrphans()
    {
        var tempRoot = CreateTempDirectory("orphan-gc");
        try
        {
            var storeDir = Path.Combine(tempRoot, "objects");
            var store = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-gc",
                RootDirectory = storeDir,
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            var tenant = new TenantId("tenant-gc");
            var now = DateTimeOffset.UtcNow;

            // 1. Active in-grace staging upload (modified now) -> MUST BE SPARED!
            var activeStagingKey = new ObjectKey(tenant, "staging", "active-upload.bin");
            using (var ms = new MemoryStream(Encoding.UTF8.GetBytes("active-in-grace")))
            {
                await store.PutAsync(activeStagingKey, ms);
            }

            // 2. Expired uncommitted staging orphan (modified 2 hours ago) -> MUST BE DELETED!
            var expiredStagingKey = new ObjectKey(tenant, "staging", "stale-orphan.bin");
            using (var ms = new MemoryStream(Encoding.UTF8.GetBytes("expired-orphan")))
            {
                await store.PutAsync(expiredStagingKey, ms);
            }

            File.SetLastWriteTimeUtc(
                Path.Combine(storeDir, expiredStagingKey.FullObjectPath.Replace('/', Path.DirectorySeparatorChar)),
                DateTime.UtcNow.AddHours(-2));

            // 3. Expired incomplete multipart upload -> MUST BE ABORTED!
            var staleMpKey = new ObjectKey(tenant, "staging", "stale-mp.bin");
            var staleMpSession = await store.BeginMultipartAsync(staleMpKey);
            using (var mpPart = new MemoryStream(Encoding.UTF8.GetBytes("stale-part-1")))
            {
                await store.UploadPartAsync(staleMpSession, 1, mpPart, 12);
            }

            var mpDir = Path.Combine(storeDir, ".multipart", staleMpSession.UploadId);
            foreach (var f in Directory.EnumerateFiles(mpDir))
            {
                File.SetLastWriteTimeUtc(f, DateTime.UtcNow.AddHours(-2));
            }

            // 4. Committed & REFERENCED CAS object (even with expired retention & old timestamp) -> MUST BE SPARED!
            var referencedKey = new ObjectKey(tenant, "staging", "committed-referenced.bin");
            var refBytes = Encoding.UTF8.GetBytes("still-referenced-content");
            var refSha = Convert.ToHexStringLower(SHA256.HashData(refBytes));
            using (var ms = new MemoryStream(refBytes))
            {
                await store.PutAsync(referencedKey, ms);
            }

            File.SetLastWriteTimeUtc(
                Path.Combine(storeDir, referencedKey.FullObjectPath.Replace('/', Path.DirectorySeparatorChar)),
                DateTime.UtcNow.AddHours(-2));

            var refObj = new AssetObjectRecord(
                "obj-referenced", tenant, refSha, refBytes.Length, "text/plain", store.StoreId,
                referencedKey.FullObjectPath, StorageDurabilityClass.LocalFsync, $"\"{refSha}\"",
                now.AddHours(-3), now.AddMinutes(-10));
            var activeRef = new AssetReferenceRecord(
                "ref-keep", refObj.ObjectId, tenant, new RunId("run-gc"), new GlobalTaskId(1), "src-gc", "https://example.test/keep", now);
            await catalog.PublishObjectAndReferenceAsync(refObj, activeRef);

            // 5. Committed & UNREFERENCED expired CAS object -> MUST BE SWEPT from both catalog AND object store!
            var unrefKey = new ObjectKey(tenant, "staging", "committed-unreferenced.bin");
            var unrefBytes = Encoding.UTF8.GetBytes("unreferenced-expired-content");
            var unrefSha = Convert.ToHexStringLower(SHA256.HashData(unrefBytes));
            using (var ms = new MemoryStream(unrefBytes))
            {
                await store.PutAsync(unrefKey, ms);
            }

            var unrefObj = new AssetObjectRecord(
                "obj-unreferenced", tenant, unrefSha, unrefBytes.Length, "text/plain", store.StoreId,
                unrefKey.FullObjectPath, StorageDurabilityClass.LocalFsync, $"\"{unrefSha}\"",
                now.AddHours(-3), now.AddMinutes(-10));
            var tempRef = new AssetReferenceRecord(
                "ref-temp", unrefObj.ObjectId, tenant, new RunId("run-gc"), new GlobalTaskId(2), "src-gc", "https://example.test/temp", now);
            await catalog.PublishObjectAndReferenceAsync(unrefObj, tempRef);
            Assert.True(await catalog.DeleteReferenceAsync(tempRef.ReferenceId));

            // Execute GC sweep with 30-minute staging grace period.
            var gc = new AssetOrphanGarbageCollector(store, catalog, stagingGracePeriod: TimeSpan.FromMinutes(30));
            var report = await gc.SweepAsync(batchLimit: 100);

            Assert.Equal(1, report.StagingOrphansDeleted);
            Assert.Equal(1, report.MultipartUploadsAborted);
            Assert.Equal(1, report.CommittedStagingObjectsSpared);
            Assert.Equal(1, report.ExpiredUnreferencedObjectsDeleted);

            // Verify exact physical & catalog survivors:
            Assert.NotNull(await store.HeadAsync(activeStagingKey));   // Spared (within grace period)
            Assert.Null(await store.HeadAsync(expiredStagingKey));     // Swept
            Assert.False(Directory.Exists(mpDir));                     // Aborted
            Assert.NotNull(await store.HeadAsync(referencedKey));      // Spared (refcount > 0)
            Assert.NotNull(await catalog.GetObjectAsync(refObj.ObjectId));
            Assert.Null(await store.HeadAsync(unrefKey));              // Swept (refcount == 0 & expired)
            Assert.Null(await catalog.GetObjectAsync(unrefObj.ObjectId));
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task BezzadDownloaderTransportAdapter_LiveKestrel_VerifiesSha256_GovernorMetering_CancelRelease_AndSsrf()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("downloader-live");
        try
        {
            const long size = 256 * 1024;
            const int seed = 91;
            const string id = "dl-live-file";
            var expectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed, id, size);
            var url = new Uri(server.BaseAddress, $"/api/assets/file?id={id}&size={size}&seed={seed}");
            var slowUrl = new Uri(server.BaseAddress, $"/api/assets/file?id=dl-slow&size=524288&seed=92&chunkBytes=16384&delayPerChunkMs=60");
            var ssrfRedirectUrl = new Uri(server.BaseAddress, "/api/redirect/ssrf");

            using var governor = await CreateGovernorAsync(fileSlots: 2, requestConcurrency: 8);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));
            var downloader = new BezzadDownloaderTransportAdapter(
                governor,
                ssrf,
                new DownloaderAdapterOptions
                {
                    DefaultChunks = 2,
                    MaxChunks = 3,
                    MinimumSizeOfChunking = 16 * 1024,
                    MaxRetries = 0,
                });

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-dl",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            using var http = CreateLoopbackTransport(server.Port);
            var engine = new AssetDownloadEngine(
                http,
                objectStore,
                catalog,
                governor,
                ssrf,
                downloaderAdapter: downloader,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    MinFreeDiskBytes = 1024,
                });

            var tenant = new TenantId("tenant-dl-live");

            // 1. Live chunked download via AssetDownloadEngine -> BezzadDownloaderTransportAdapter -> LocalObjectStore -> CAS!
            var outcome = await engine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-dl-1"),
                tenant,
                "src-dl",
                url,
                expectedSha256: expectedSha,
                preferredStrategy: AssetDownloadStrategy.DownloaderAdapter,
                requestedChunks: 10)); // Clamped to MaxChunks=3!

            Assert.Equal(AssetDownloadStatus.Completed, outcome.Status);
            Assert.Equal(AssetDownloadStrategy.DownloaderAdapter, outcome.ExecutedStrategy);
            Assert.Equal(size, outcome.BytesTransferred);
            Assert.Equal(expectedSha, outcome.ContentSha256);

            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes)).InFlight);

            // 2. Mid-flight cancellation against slow live Kestrel stream MUST cancel cleanly AND release all permits back to 0!
            using var cancelCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(180));
            var cancelFile = Path.Combine(tempRoot, "cancelled.bin");
            var cancelReq = new AssetDownloadTransportRequest(
                slowUrl,
                tenant,
                "src-dl",
                new ResourceScopeVector(tenantId: tenant, sourceId: "src-dl", taskClass: "asset"),
                Headers: [],
                MaxBytes: 2 * 1024 * 1024,
                RequestedChunks: 2,
                Timeout: TimeSpan.FromSeconds(15));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await downloader.DownloadToFileAsync(cancelReq, cancelFile, cancelCts.Token));

            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes)).InFlight);

            // 3. Redirect to cloud metadata IP (169.254.169.254) MUST be rejected by SSRF handler AND release permits!
            var ssrfFile = Path.Combine(tempRoot, "ssrf.bin");
            var ssrfReq = new AssetDownloadTransportRequest(
                ssrfRedirectUrl,
                tenant,
                "src-dl",
                new ResourceScopeVector(tenantId: tenant, sourceId: "src-dl", taskClass: "asset"),
                Headers: [],
                MaxBytes: 1024 * 1024,
                RequestedChunks: 1,
                Timeout: TimeSpan.FromSeconds(10));

            var ssrfEx = await Assert.ThrowsAnyAsync<Exception>(
                async () => await downloader.DownloadToFileAsync(ssrfReq, ssrfFile));
            Assert.True(
                ssrfEx is IClassifiedCrawlerException { Category: ErrorCategory.SsrfBlocked },
                $"Expected SsrfBlocked exception on metadata redirect, got {ssrfEx.GetType().Name}: {ssrfEx.Message}");
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task PlaywrightBrowserTransport_LiveProbe_RunsRealNavigationWhenInstalled_OrHonestlyVerifiesUnavailableBinary()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var governor = await CreateGovernorAsync();
        var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

        await using var browser = new PlaywrightBrowserTransport(
            governor,
            ssrf,
            new PlaywrightBrowserOptions
            {
                MaxConcurrentContexts = 2,
                Headless = true,
            });

        var probe = await browser.ProbeBrowserAvailabilityAsync();
        var tenant = new TenantId("tenant-browser");
        var pageUrl = new Uri(server.BaseAddress, "/api/assets/page-with-ssrf-subresource");

        if (probe.IsAvailable)
        {
            _output.WriteLine($"PLAYWRIGHT_BROWSER_BINARY=INSTALLED ({probe.ExecutablePath})");

            var request = new BrowserFetchRequest(
                pageUrl,
                tenant,
                "src-browser",
                options: new BrowserFetchOptions(
                    navigationTimeout: TimeSpan.FromSeconds(15),
                    overallDeadline: TimeSpan.FromSeconds(25),
                    maxResponseBytes: 2 * 1024 * 1024,
                    waitUntil: BrowserWaitUntil.Load));

            await using var response = await browser.FetchAsync(request);
            Assert.Equal(200, response.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(response.Body);
            var html = Encoding.UTF8.GetString(buffered.Payload.Span);
            Assert.Contains("Crawler V7 Browser Sandbox", html, StringComparison.Ordinal);
            Assert.True(browser.BlockedSubresourceCount >= 1, "Expected 169.254.169.254 subresource to be aborted by RouteAsync SSRF guard.");
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BrowserSlot)).InFlight);
            Assert.Equal(0, browser.ActiveContexts);
        }
        else
        {
            _output.WriteLine($"PLAYWRIGHT_BROWSER_BINARY=NOT_INSTALLED ({probe.Reason})");

            var request = new BrowserFetchRequest(pageUrl, tenant, "src-browser");
            var ex = await Assert.ThrowsAsync<BrowserBinaryUnavailableException>(
                async () => await browser.FetchAsync(request));
            Assert.Equal(ErrorCategory.ResourceExhausted, ex.Category);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BrowserSlot)).InFlight);
            Assert.Equal(0, browser.ActiveContexts);
        }
    }

    [Fact]
    public async Task WP05_01_ConcurrentGcDuringInFlight304_RetriesUnconditionallyAndNeverResurrectsGhostObject()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("wp0501-304-gc");
        try
        {
            const long size = 32 * 1024;
            const int seed = 501;
            const string token = "wp0501-304-race";
            var expectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed, token, size);
            var url = new Uri(server.BaseAddress, $"/api/assets/file?id={token}&size={size}&seed={seed}");

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-wp0501",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            using var catalog = new SqliteAssetCatalogStore(
                SqlitePersistenceOptions.FromDatabasePath(Path.Combine(tempRoot, "catalog.db")));
            await catalog.MigrateAsync();

            using var governor = await CreateGovernorAsync();
            using var realHttp = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var tenant = new TenantId("tenant-wp0501");
            var engineBaseline = new AssetDownloadEngine(
                realHttp, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions { StagingDirectory = Path.Combine(tempRoot, "staging"), MinFreeDiskBytes = 1024 });

            // 1. Seed initial object + URL validator (with expired retention).
            var first = await engineBaseline.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-304-first"), tenant, "src-304", url,
                retentionPeriod: TimeSpan.FromSeconds(-10), useConditionalValidators: true));
            Assert.Equal(AssetDownloadStatus.Completed, first.Status);
            var originalObjectId = first.Object!.ObjectId;
            var originalRefId = first.Reference!.ReferenceId;
            Assert.True(await catalog.DeleteReferenceAsync(originalRefId));

            // 2. Intercept the conditional GET: RIGHT WHILE the server responds 304 Not Modified, run Orphan GC to delete originalObject!
            var gc = new AssetOrphanGarbageCollector(objectStore, catalog, stagingGracePeriod: TimeSpan.FromMinutes(30));
            var gcTriggeredDuring304 = false;
            var interceptTransport = new InterceptingTransport(realHttp, async (req, resp) =>
            {
                if (resp.StatusCode == 304 && !gcTriggeredDuring304)
                {
                    gcTriggeredDuring304 = true;
                    var sweep = await gc.SweepAsync(batchLimit: 50);
                    Assert.Equal(1, sweep.ExpiredUnreferencedObjectsDeleted);
                    Assert.Null(await catalog.GetObjectAsync(originalObjectId));
                }
            });

            var engineRace = new AssetDownloadEngine(
                interceptTransport, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions { StagingDirectory = Path.Combine(tempRoot, "staging"), MinFreeDiskBytes = 1024 });

            // 3. Engine MUST see TryAddReferenceToExistingObjectAsync == null on 304, retry unconditionally, download fresh bytes,
            //    and NEVER resurrect originalObjectId or create a dangling reference!
            var second = await engineRace.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-304-second"), tenant, "src-304", url, useConditionalValidators: true));

            Assert.True(gcTriggeredDuring304);
            Assert.Equal(AssetDownloadStatus.Completed, second.Status);
            Assert.NotEqual(originalObjectId, second.Object!.ObjectId);
            Assert.Equal(expectedSha, second.ContentSha256);
            Assert.Null(await catalog.GetObjectAsync(originalObjectId));
            Assert.Empty(await catalog.ListReferencesByObjectAsync(originalObjectId));

            // Verify new physical object actually exists on disk and hashes to expectedSha!
            Assert.True(ObjectKey.TryParseFullPath(second.Object.ObjectKey, out var newKey));
            await using var readBack = await objectStore.GetRangeAsync(newKey!);
            Assert.Equal(expectedSha, Convert.ToHexStringLower(SHA256.HashData(await ReadAllBytesAsync(readBack))));
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task WP05_02_14_CrossTenantIdenticalAssetId_CheckpointsAndStagingFilesStayIsolated_OnPostgres16ViaFrontierStore()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("wp0502-pg-tenant");
        try
        {
            const long size = 160 * 1024;
            var expectedShaA = WorkloadGoldenData.ComputeDeterministicSha256Hex(11, "tenant-a-doc", size);
            var expectedShaB = WorkloadGoldenData.ComputeDeterministicSha256Hex(22, "tenant-b-doc", size);
            var urlA = new Uri(server.BaseAddress, $"/api/assets/file?id=tenant-a-doc&size={size}&seed=11&chunkBytes=16384");
            var urlB = new Uri(server.BaseAddress, $"/api/assets/file?id=tenant-b-doc&size={size}&seed=22&chunkBytes=16384");

            // WP05-14: Compose PostgresAssetCatalogStore directly from PostgresFrontierStore sharing NpgsqlDataSource!
            await using var frontier = new PostgresFrontierStore(new PostgresPersistenceOptions
            {
                ConnectionString = _postgres.ConnectionString,
            });
            await frontier.MigrateAsync();
            await using var catalog = frontier.CreateAssetCatalogStore();

            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-wp0502",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var engine = new AssetDownloadEngine(
                http, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 16 * 1024,
                    CheckpointFlushIntervalBytes = 32 * 1024,
                    MinFreeDiskBytes = 1024,
                });

            // BOTH tenants use the EXACT SAME AssetId!
            var sharedAssetId = new AssetId($"shared-asset-{Guid.NewGuid():N}");
            var tenantA = new TenantId($"tenant-iso-a-{Guid.NewGuid():N}");
            var tenantB = new TenantId($"tenant-iso-b-{Guid.NewGuid():N}");

            using var ctsA = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await engine.DownloadAsync(new AssetDownloadRequest(
                    sharedAssetId, tenantA, "src-iso", urlA,
                    preferredStrategy: AssetDownloadStrategy.ResumableRange,
                    onCheckpointSavedAsync: (cp, _) =>
                    {
                        if (cp.FlushedBytes >= 64 * 1024)
                        {
                            ctsA.Cancel();
                        }

                        return ValueTask.CompletedTask;
                    }),
                    ctsA.Token));

            using var ctsB = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await engine.DownloadAsync(new AssetDownloadRequest(
                    sharedAssetId, tenantB, "src-iso", urlB,
                    preferredStrategy: AssetDownloadStrategy.ResumableRange,
                    onCheckpointSavedAsync: (cp, _) =>
                    {
                        if (cp.FlushedBytes >= 64 * 1024)
                        {
                            ctsB.Cancel();
                        }

                        return ValueTask.CompletedTask;
                    }),
                    ctsB.Token));

            var cpA = await catalog.GetCheckpointAsync(tenantA, sharedAssetId);
            var cpB = await catalog.GetCheckpointAsync(tenantB, sharedAssetId);
            Assert.NotNull(cpA);
            Assert.NotNull(cpB);
            Assert.NotEqual(cpA!.StagingFilePath, cpB!.StagingFilePath);
            Assert.NotEqual(cpA.StrongETag, cpB.StrongETag);

            // Resume both independently -> both use Range resume AND produce exact distinct SHA-256s!
            var resA = await engine.DownloadAsync(new AssetDownloadRequest(
                sharedAssetId, tenantA, "src-iso", urlA,
                expectedSha256: expectedShaA,
                preferredStrategy: AssetDownloadStrategy.ResumableRange));
            var resB = await engine.DownloadAsync(new AssetDownloadRequest(
                sharedAssetId, tenantB, "src-iso", urlB,
                expectedSha256: expectedShaB,
                preferredStrategy: AssetDownloadStrategy.ResumableRange));

            Assert.Equal(AssetDownloadStatus.Completed, resA.Status);
            Assert.Equal(AssetDownloadStatus.Completed, resB.Status);
            Assert.True(resA.UsedRangeResume);
            Assert.True(resB.UsedRangeResume);
            Assert.Equal(expectedShaA, resA.ContentSha256);
            Assert.Equal(expectedShaB, resB.ContentSha256);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task WP05_04_DownloaderAdapter_Exact1To1RateParity_UnknownLengthStreamingMaxBytesAbort_AndRotatingEtagRejection()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("wp0504-dl");
        try
        {
            using var governor = await CreateGovernorAsync(fileSlots: 4, requestConcurrency: 8);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));
            var adapter = new BezzadDownloaderTransportAdapter(
                governor,
                ssrf,
                new DownloaderAdapterOptions
                {
                    DefaultChunks = 2,
                    MaxChunks = 3,
                    MinimumSizeOfChunking = 16 * 1024,
                    MaxRetries = 0,
                });

            var tenant = new TenantId("tenant-wp0504");
            var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-04", taskClass: "asset");

            // 1. Exact 1:1 parity between WorkloadServer Telemetry.TotalRequests and governor.TotalRateTokensConsumed!
            var reqsBefore = server.Telemetry.GetSnapshot().TotalPhysicalRequests;
            var tokensBefore = governor.TotalRateTokensConsumed;
            var fileOk = Path.Combine(tempRoot, "parity.bin");
            var okResult = await adapter.DownloadToFileAsync(
                new AssetDownloadTransportRequest(
                    new Uri(server.BaseAddress, "/api/assets/file?id=parity-04&size=131072&seed=4"),
                    tenant, "src-04", scope, Headers: [], MaxBytes: 1024 * 1024, RequestedChunks: 3, Timeout: TimeSpan.FromSeconds(15)),
                fileOk);
            Assert.Equal(131072, okResult.SizeBytes);

            var physicalServerRequests = server.Telemetry.GetSnapshot().TotalPhysicalRequests - reqsBefore;
            var consumedRateTokens = governor.TotalRateTokensConsumed - tokensBefore;
            Assert.True(physicalServerRequests >= 2, $"Expected probe + chunk requests, saw {physicalServerRequests}");
            Assert.Equal(physicalServerRequests, consumedRateTokens);

            // Also verify 1:1 parity across a 2-hop redirect (/api/redirect/safe -> /api/echo-headers)!
            var reqsBeforeRedir = server.Telemetry.GetSnapshot().TotalPhysicalRequests;
            var tokensBeforeRedir = governor.TotalRateTokensConsumed;
            var fileRedir = Path.Combine(tempRoot, "redir.json");
            await adapter.DownloadToFileAsync(
                new AssetDownloadTransportRequest(
                    new Uri(server.BaseAddress, "/api/redirect/safe"),
                    tenant, "src-04", scope,
                    Headers:
                    [
                        new KeyValuePair<string, string>("Authorization", "Bearer secret-tok"),
                        new KeyValuePair<string, string>("Proxy-Authorization", "Basic c2VjcmV0"),
                        new KeyValuePair<string, string>("Cookie", "sid=secret-cookie"),
                    ],
                    MaxBytes: 1024 * 1024, RequestedChunks: 1, Timeout: TimeSpan.FromSeconds(15)),
                fileRedir);
            var redirServerReqs = server.Telemetry.GetSnapshot().TotalPhysicalRequests - reqsBeforeRedir;
            var redirTokens = governor.TotalRateTokensConsumed - tokensBeforeRedir;
            Assert.Equal(redirServerReqs, redirTokens);
            var echoedJson = await File.ReadAllTextAsync(fileRedir);
            Assert.DoesNotContain("secret-tok", echoedJson, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("c2VjcmV0", echoedJson, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("secret-cookie", echoedJson, StringComparison.OrdinalIgnoreCase);

            // 2. Unknown-length chunked stream exceeding MaxBytes MUST abort immediately during streaming!
            var fileOverCap = Path.Combine(tempRoot, "overcap.bin");
            var capEx = await Assert.ThrowsAnyAsync<Exception>(async () =>
                await adapter.DownloadToFileAsync(
                    new AssetDownloadTransportRequest(
                        new Uri(server.BaseAddress, "/api/assets/unknown-length?id=dl-cap&size=524288&seed=41&chunkBytes=16384"),
                        tenant, "src-04", scope, Headers: [], MaxBytes: 32 * 1024, RequestedChunks: 1, Timeout: TimeSpan.FromSeconds(15)),
                    fileOverCap));
            Assert.True(
                capEx is IClassifiedCrawlerException { Category: ErrorCategory.ResourceExhausted },
                $"Expected ResourceExhausted on unknown-length streaming MaxBytes cap, got {capEx.GetType().Name}: {capEx.Message}");
            Assert.False(File.Exists(fileOverCap));

            // 3. Rotating ETag across chunked 206 responses MUST be rejected with ParseSchemaError!
            var fileRotating = Path.Combine(tempRoot, "rotating.bin");
            var rotEx = await Assert.ThrowsAnyAsync<Exception>(async () =>
                await adapter.DownloadToFileAsync(
                    new AssetDownloadTransportRequest(
                        new Uri(server.BaseAddress, $"/api/assets/rotating?key=dl-rot-{Guid.NewGuid():N}&size=262144&rotateAfter=1&ignoreIfRange=true"),
                        tenant, "src-04", scope, Headers: [], MaxBytes: 1024 * 1024, RequestedChunks: 3, Timeout: TimeSpan.FromSeconds(15)),
                    fileRotating));
            Assert.True(
                rotEx is IClassifiedCrawlerException { Category: ErrorCategory.ParseSchemaError },
                $"Expected ParseSchemaError on rotating ETag across 206 chunks, got {rotEx.GetType().Name}: {rotEx.Message}");
            Assert.False(File.Exists(fileRotating));
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task WP05_05_OrphanGc_ZeroStarvationWith150AgedCommittedObjects_ProtectsActiveCheckpointMultipart_AndRecoversPendingDeletes()
    {
        var tempRoot = CreateTempDirectory("wp0505-gc");
        try
        {
            var storeDir = Path.Combine(tempRoot, "objects");
            var store = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-wp0505",
                RootDirectory = storeDir,
                MinFreeDiskBytes = 1024,
            });
            using var catalog = new SqliteAssetCatalogStore(
                SqlitePersistenceOptions.FromDatabasePath(Path.Combine(tempRoot, "catalog.db")));
            await catalog.MigrateAsync();

            var tenant = new TenantId("tenant-wp0505");
            var now = DateTimeOffset.UtcNow;

            // 1. Seed 150 (> batchLimit=50) aged committed objects under "assets" namespace!
            for (var i = 0; i < 150; i++)
            {
                var payload = Encoding.UTF8.GetBytes($"committed-aged-asset-{i:D4}");
                var sha = Convert.ToHexStringLower(SHA256.HashData(payload));
                var assetKey = new ObjectKey(tenant, "assets", $"{sha[..2]}/{sha}-{i:D4}");
                using (var ms = new MemoryStream(payload))
                {
                    await store.PutAsync(assetKey, ms);
                }

                File.SetLastWriteTimeUtc(
                    Path.Combine(storeDir, assetKey.FullObjectPath.Replace('/', Path.DirectorySeparatorChar)),
                    DateTime.UtcNow.AddHours(-5));

                var obj = new AssetObjectRecord(
                    $"obj-aged-{i:D4}", tenant, sha, payload.Length, "application/octet-stream",
                    store.StoreId, assetKey.FullObjectPath, StorageDurabilityClass.LocalFsync, $"\"{sha}\"",
                    now.AddHours(-5), now.AddHours(24));
                var r = new AssetReferenceRecord(
                    $"ref-aged-{i:D4}", obj.ObjectId, tenant, null, null, "src-gc", $"https://example.test/{i}", now.AddHours(-5));
                await catalog.PublishObjectAndReferenceAsync(obj, r);
            }

            // 2. Seed 3 expired staging orphans -> MUST ALL be swept even with batchLimit = 50 (< 150 aged committed objects)!
            var orphanKeys = new List<ObjectKey>();
            for (var i = 0; i < 3; i++)
            {
                var ok = new ObjectKey(tenant, "staging", $"expired-orphan-{i}.bin");
                using (var ms = new MemoryStream(Encoding.UTF8.GetBytes($"orphan-{i}")))
                {
                    await store.PutAsync(ok, ms);
                }

                File.SetLastWriteTimeUtc(
                    Path.Combine(storeDir, ok.FullObjectPath.Replace('/', Path.DirectorySeparatorChar)),
                    DateTime.UtcNow.AddHours(-3));
                orphanKeys.Add(ok);
            }

            // 3. Seed an aged (>2h) multipart upload referenced by an ACTIVE checkpoint -> MUST BE SPARED by GC!
            var activeMpKey = new ObjectKey(tenant, "assets", "active-long-upload.bin");
            var activeMpSession = await store.BeginMultipartAsync(activeMpKey);
            using (var msPart = new MemoryStream(Encoding.UTF8.GetBytes("part-data-in-progress")))
            {
                await store.UploadPartAsync(activeMpSession, 1, msPart, 21);
            }

            var activeMpDir = Path.Combine(storeDir, ".multipart", activeMpSession.UploadId);
            foreach (var f in Directory.EnumerateFiles(activeMpDir))
            {
                File.SetLastWriteTimeUtc(f, DateTime.UtcNow.AddHours(-2));
            }

            Assert.True(await catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                new AssetId("asset-active-mp"), tenant, "src-gc", "https://example.test/huge.bin",
                "\"e\"", now, 10_000_000, 10_000_000, activeMpKey.FullObjectPath, null,
                activeMpSession.UploadId, "[]", "[]", Version: 1, now)));

            // 4. Simulate a crash AFTER catalog TryDeleteUnreferencedObjectAsync committed assets_pending_delete
            //    but BEFORE physical IObjectStore.DeleteAsync ran!
            var crashKey = new ObjectKey(tenant, "assets", "crashed-before-physical-delete.bin");
            var crashBytes = Encoding.UTF8.GetBytes("pending-delete-recovery");
            var crashSha = Convert.ToHexStringLower(SHA256.HashData(crashBytes));
            using (var ms = new MemoryStream(crashBytes))
            {
                await store.PutAsync(crashKey, ms);
            }

            var crashObj = new AssetObjectRecord(
                "obj-crash-pending", tenant, crashSha, crashBytes.Length, "application/octet-stream",
                store.StoreId, crashKey.FullObjectPath, StorageDurabilityClass.LocalFsync, $"\"{crashSha}\"",
                now.AddHours(-2), now.AddMinutes(-10));
            var crashRef = new AssetReferenceRecord(
                "ref-crash-pending", crashObj.ObjectId, tenant, null, null, "src-gc", "https://example.test/crash", now);
            await catalog.PublishObjectAndReferenceAsync(crashObj, crashRef);
            Assert.True(await catalog.DeleteReferenceAsync(crashRef.ReferenceId));
            // Enqueue durable tombstone & delete catalog row directly, simulating worker crash prior to store.DeleteAsync!
            Assert.True(await catalog.TryDeleteUnreferencedObjectAsync(crashObj.ObjectId));
            Assert.NotNull(await store.HeadAsync(crashKey)); // Physical file still stranded on disk!
            Assert.Single(await catalog.ListPendingDeletesAsync(store.StoreId));

            // 5. Run SweepAsync(batchLimit: 50) -> sweeps all 3 staging orphans, spares active checkpoint multipart, recovers stranded pending_delete!
            var gc = new AssetOrphanGarbageCollector(store, catalog, stagingGracePeriod: TimeSpan.FromMinutes(30));
            var report = await gc.SweepAsync(batchLimit: 50);

            Assert.Equal(3, report.StagingOrphansDeleted);
            Assert.Equal(0, report.MultipartUploadsAborted);
            Assert.Equal(1, report.ExpiredUnreferencedObjectsDeleted);
            Assert.True(report.ReferencedOrActiveObjectsSkipped >= 1);

            foreach (var ok in orphanKeys)
            {
                Assert.Null(await store.HeadAsync(ok));
            }

            Assert.True(Directory.Exists(activeMpDir)); // Active checkpoint multipart SPARED!
            Assert.Null(await store.HeadAsync(crashKey)); // Crash-stranded physical object RECOVERED & SWEPT!
            Assert.Empty(await catalog.ListPendingDeletesAsync(store.StoreId));
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task WP05_06_AssetDownloadEngine_PerHopRedirectMetering_HeaderStripping_AndSsrfRedirectBlocking()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        var tempRoot = CreateTempDirectory("wp0506-redirect");
        try
        {
            var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-wp0506",
                RootDirectory = Path.Combine(tempRoot, "objects"),
                MinFreeDiskBytes = 1024,
            });
            var catalog = new InMemoryAssetCatalogStore();
            using var governor = await CreateGovernorAsync();
            using var http = CreateLoopbackTransport(server.Port);
            var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

            var engine = new AssetDownloadEngine(
                http, objectStore, catalog, governor, ssrf,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = Path.Combine(tempRoot, "staging"),
                    MinFreeDiskBytes = 1024,
                });

            var tenant = new TenantId("tenant-wp0506");

            // 1. 2-hop redirect (/api/redirect/safe -> /api/echo-headers) MUST consume 2 RequestRate tokens AND strip sensitive headers!
            var reqsBefore = server.Telemetry.GetSnapshot().TotalPhysicalRequests;
            var tokensBefore = governor.TotalRateTokensConsumed;

            var outcome = await engine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-redir-safe"),
                tenant,
                "src-redir",
                new Uri(server.BaseAddress, "/api/redirect/safe"),
                headers:
                [
                    new KeyValuePair<string, string>("Authorization", "Bearer top-secret"),
                    new KeyValuePair<string, string>("Cookie", "sid=super-secret"),
                    new KeyValuePair<string, string>("Proxy-Authorization", "Basic c2VjcmV0"),
                    new KeyValuePair<string, string>("X-Custom-Safe", "keep-me"),
                ]));

            Assert.Equal(AssetDownloadStatus.Completed, outcome.Status);
            Assert.Equal(2, server.Telemetry.GetSnapshot().TotalPhysicalRequests - reqsBefore);
            Assert.Equal(2, governor.TotalRateTokensConsumed - tokensBefore);

            Assert.True(ObjectKey.TryParseFullPath(outcome.Object!.ObjectKey, out var objKey));
            await using var readBack = await objectStore.GetRangeAsync(objKey!);
            var echoed = Encoding.UTF8.GetString(await ReadAllBytesAsync(readBack));
            Assert.Contains("keep-me", echoed, StringComparison.Ordinal);
            Assert.DoesNotContain("top-secret", echoed, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("super-secret", echoed, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("c2VjcmV0", echoed, StringComparison.OrdinalIgnoreCase);

            // 2. Redirect to SSRF metadata IP (/api/redirect/ssrf -> 169.254.169.254) MUST be blocked BEFORE outbound connect!
            var ssrfEx = await Assert.ThrowsAnyAsync<Exception>(async () =>
                await engine.DownloadAsync(new AssetDownloadRequest(
                    new AssetId("asset-redir-ssrf"),
                    tenant,
                    "src-redir",
                    new Uri(server.BaseAddress, "/api/redirect/ssrf"))));
            Assert.True(
                ssrfEx is IClassifiedCrawlerException { Category: ErrorCategory.SsrfBlocked },
                $"Expected SsrfBlocked on metadata redirect, got {ssrfEx.GetType().Name}: {ssrfEx.Message}");
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    private sealed class InterceptingTransport(
        ITransport inner,
        Func<PreparedRequest, CrawlResponse, Task> onResponseAsync) : ITransport
    {
        public string TransportId => inner.TransportId;
        public TransportCapabilities Capabilities => inner.Capabilities;

        public async ValueTask<CrawlResponse> SendAsync(
            PreparedRequest request,
            TransportContext context,
            CancellationToken ct = default)
        {
            var resp = await inner.SendAsync(request, context, ct).ConfigureAwait(false);
            await onResponseAsync(request, resp).ConfigureAwait(false);
            return resp;
        }
    }

    private async Task RunCasAndValidatorSuiteAsync(
        WorkloadServerApp server,
        IAssetCatalogStore catalog,
        string storeRoot,
        string tag)
    {
        var token = $"cas-{tag}-{Guid.NewGuid():N}";
        const long size = 48 * 1024;
        const int seed = 123;
        var expectedSha = WorkloadGoldenData.ComputeDeterministicSha256Hex(seed, token, size);
        var url1 = new Uri(server.BaseAddress, $"/api/assets/file?id={token}&size={size}&seed={seed}");
        var url2SameBytes = new Uri(server.BaseAddress, $"/api/assets/file?id={token}&size={size}&seed={seed}&alias=2");

        var objectStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
        {
            StoreId = $"local-cas-{tag}",
            RootDirectory = Path.Combine(storeRoot, "objects"),
            MinFreeDiskBytes = 1024,
        });
        using var governor = await CreateGovernorAsync();
        using var http = CreateLoopbackTransport(server.Port);
        var ssrf = new SsrfValidator(CreateLoopbackPolicy(server.Port));

        var engine = new AssetDownloadEngine(
            http,
            objectStore,
            catalog,
            governor,
            ssrf,
            options: new AssetDownloadEngineOptions
            {
                StagingDirectory = Path.Combine(storeRoot, "staging"),
                MinFreeDiskBytes = 1024,
            });

        var tenantA = new TenantId($"tenant-a-{tag}-{Guid.NewGuid():N}");
        var tenantB = new TenantId($"tenant-b-{tag}-{Guid.NewGuid():N}");
        var runId = new RunId($"run-cas-{tag}");

        // 1. Concurrent 8-way downloads of identical bytes for Tenant A -> ONLY 1 physical object remains on disk!
        var concurrentA = Enumerable.Range(0, 8)
            .Select(i => Task.Run(async () => await engine.DownloadAsync(new AssetDownloadRequest(
                new AssetId($"asset-a-{tag}-{i}"),
                tenantA,
                "src-cas",
                i % 2 == 0 ? url1 : url2SameBytes,
                runId: runId,
                taskId: new GlobalTaskId(i + 1),
                useConditionalValidators: false))))
            .ToArray();

        var resultsA = await Task.WhenAll(concurrentA);
        Assert.Equal(1, resultsA.Count(static r => r.Status == AssetDownloadStatus.Completed));
        Assert.Equal(7, resultsA.Count(static r => r.Status == AssetDownloadStatus.DeduplicatedCas));

        var winningObjA = resultsA.Single(static r => r.Status == AssetDownloadStatus.Completed).Object!;
        Assert.All(resultsA, r => Assert.Equal(winningObjA.ObjectId, r.Object!.ObjectId));
        Assert.All(resultsA, r => Assert.Equal(expectedSha, r.ContentSha256));

        // Physically count files under tenants/<tenantA>/staging -> MUST BE EXACTLY 1 (all 7 duplicates deleted!).
        var tenantAFiles = Directory.GetFiles(
            Path.Combine(storeRoot, "objects", "tenants", ObjectKey.EscapeTenantSegment(tenantA.Value)),
            "*",
            SearchOption.AllDirectories);
        Assert.Single(tenantAFiles);

        // 2. Tenant B downloads the EXACT SAME bytes -> MUST get its OWN isolated ObjectId and physical object (zero cross-tenant leakage)!
        var resultB = await engine.DownloadAsync(new AssetDownloadRequest(
            new AssetId($"asset-b-{tag}-0"),
            tenantB,
            "src-cas",
            url1,
            runId: runId,
            taskId: new GlobalTaskId(100),
            useConditionalValidators: true));

        Assert.Equal(AssetDownloadStatus.Completed, resultB.Status);
        Assert.NotEqual(winningObjA.ObjectId, resultB.Object!.ObjectId);
        Assert.NotEqual(winningObjA.ObjectKey, resultB.Object.ObjectKey);
        Assert.StartsWith($"tenants/{ObjectKey.EscapeTenantSegment(tenantB.Value)}/", resultB.Object.ObjectKey, StringComparison.Ordinal);

        // 3. Conditional 304 Not Modified on repeat download for Tenant B -> 0 bytes transferred!
        var resultB304 = await engine.DownloadAsync(new AssetDownloadRequest(
            new AssetId($"asset-b-{tag}-304"),
            tenantB,
            "src-cas",
            url1,
            runId: runId,
            taskId: new GlobalTaskId(101),
            useConditionalValidators: true));

        Assert.Equal(AssetDownloadStatus.NotModified, resultB304.Status);
        Assert.Equal(0, resultB304.BytesTransferred);
        Assert.Equal(resultB.Object.ObjectId, resultB304.Object!.ObjectId);
    }

    private static async Task<ClusterResourceGovernor> CreateGovernorAsync(int fileSlots = 8, int requestConcurrency = 32)
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: fileSlots));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BrowserSlot, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: requestConcurrency));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 1000, burstCapacity: 1000, windowSeconds: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 512L * 1024 * 1024));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.DiskStagingBytes, limit: 512L * 1024 * 1024));
        return new ClusterResourceGovernor(authority);
    }

    private static SsrfPolicy CreateLoopbackPolicy(int port) =>
        new()
        {
            AllowLoopback = true,
            AllowedLoopbackPorts = new HashSet<int> { port },
            AllowedPorts = new HashSet<int> { 80, 443, port },
        };

    private static StandardHttpTransport CreateLoopbackTransport(int port) =>
        new(new HttpTransportOptions
        {
            SsrfPolicy = CreateLoopbackPolicy(port),
            MaxBufferedResponseBytes = 4 * 1024 * 1024,
        });

    private static async Task<byte[]> ReadAllBytesAsync(Stream stream)
    {
        using var ms = new MemoryStream();
        await stream.CopyToAsync(ms);
        return ms.ToArray();
    }

    private static string CreateTempDirectory(string prefix)
    {
        var dir = Path.Combine(Path.GetTempPath(), $"crawler-v7-it-{prefix}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        return dir;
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
            // Best-effort temp cleanup.
        }
    }
}
