using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.ColdStorage;
using Crawler.Persistence.PostgreSql;
using Crawler.Persistence.Sqlite;
using Crawler.Storage.Local;
using Xunit;

namespace Crawler.Tests.Fault;

public sealed class ColdStorageFaultInjectionTests(FaultPostgresContainerFixture pgFixture)
    : IClassFixture<FaultPostgresContainerFixture>
{
    private readonly FaultPostgresContainerFixture _pgFixture = pgFixture;

    [Fact]
    public async Task Fault1_UnsealedStagingSegmentCrash_RecoverIgnoresOrphan_ZeroPhantomConfirmed_R11()
    {
        var tempRoot = CreateTempDir("fault1-unsealed");
        var localSegDir = Path.Combine(tempRoot, "local-seg");
        var objDir = Path.Combine(tempRoot, "obj-backing");
        var objStageDir = Path.Combine(tempRoot, "obj-stage");
        try
        {
            var part = new PartitionId(0);
            var tenantId = new TenantId("tenant-fault1");

            // 1A. LocalSegmentStore: write half a cold segment, crash before SealAsync!
            using (var writerStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = localSegDir, MinFreeDiskBytes = 1024 }))
            {
                using var writer = new ColdSegmentWriter(
                    writerStore, part, "seg-crashed-half", TaskStorageLayout.PackedSpecBlock, "schema-f1");
                await writer.AppendRecordAsync(Encoding.UTF8.GetBytes("record-before-crash-1"));
                await writer.AppendRecordAsync(Encoding.UTF8.GetBytes("record-before-crash-2"));
                // Crash! Never call CompleteAndSealAsync().
                Assert.True(File.Exists(writerStore.GetStagingSegmentPath(part, "seg-crashed-half")));
                Assert.False(File.Exists(writerStore.GetSealedSegmentPath(part, "seg-crashed-half")));
            }

            // Reopen after crash: RecoverManifestsAsync MUST return 0 confirmed segments!
            using (var recoveredStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = localSegDir, MinFreeDiskBytes = 1024 }))
            {
                var manifests = await recoveredStore.RecoverManifestsAsync(part);
                Assert.Empty(manifests);
            }

            // 1B. ObjectStoreSegmentStore: crash mid-append before SealAsync!
            var objStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions { RootDirectory = objDir, MinFreeDiskBytes = 1024 });
            using (var objSegStore = new ObjectStoreSegmentStore(objStore, tenantId, objStageDir))
            {
                await objSegStore.AppendAsync(part, "objseg-crashed-half", Encoding.UTF8.GetBytes("partial-bytes"));
                // Crash before SealAsync!
            }

            using (var reopenedObjSeg = new ObjectStoreSegmentStore(objStore, tenantId, objStageDir))
            {
                Assert.Empty(await reopenedObjSeg.RecoverManifestsAsync(part));
            }
        }
        finally
        {
            TryDeleteDir(tempRoot);
        }
    }

    [Fact]
    public async Task Fault2_PostSealPreManifestPublishCrash_OrphanDetectedAndIdempotentRetrySucceeds_R11()
    {
        var tempRoot = CreateTempDir("fault2-postseal");
        var segDir = Path.Combine(tempRoot, "segments");
        var dbPath = Path.Combine(tempRoot, "fault2.db");
        try
        {
            var part = new PartitionId(0);
            var tenantId = new TenantId("tenant-fault2");
            var spiderId = new SpiderId("fault2-spider");
            var pkg = new PackageVersionKey("pkg-f2", "1.0.0", "sha256:f2");

            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = segDir, MinFreeDiskBytes = 1024 });
            var templateDef = new TemplateBlockDefinition(
                tenantId, "src-f2", "GET", "https://f2.example.test/item/{sku}", ["sku"],
                handlerId: "ParseAsync", spiderId: spiderId, spiderVersionHash: pkg.ContentHash);
            var rows = Enumerable.Range(1, 20)
                .Select(i => new TemplateParameterRow(TemplateParameterValue.FromInt64(i)))
                .ToArray();

            // Write & SEAL segment, but simulate crash BEFORE PublishManifestAsync and BEFORE DB RegisterSealedBlockAsync!
            var sealedSeg = await TemplateBlockCodec.WriteSegmentAsync(
                segStore, part, "seg-postseal-crash", "run-f2", templateDef, rows, publishManifest: false);

            // Sealed physical file exists (detectable orphan), yet RecoverManifestsAsync returns EMPTY!
            Assert.True(File.Exists(segStore.GetSealedSegmentPath(part, sealedSeg.Manifest.SegmentId)));
            Assert.Empty(await segStore.RecoverManifestsAsync(part));

            // Now retry cleanly: publish manifest + idempotently register block TWICE -> zero duplicate unexpanded count!
            await segStore.PublishManifestAsync(sealedSeg.Manifest);
            var recovered = await segStore.RecoverManifestsAsync(part);
            Assert.Single(recovered);

            using var frontier = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(dbPath));
            await frontier.MigrateAsync();
            var blockStore = frontier.CreateTaskBlockStore();
            var run = await frontier.CreateRunAsync(new CreateRunRequest(
                tenantId, new SolutionId("sol-f2"), spiderId, pkg, "idem-f2"));

            var now = DateTimeOffset.UtcNow;
            var blockManifest = new TaskBlockManifest(
                "blk-f2-retry", run.RunId, tenantId, part, "src-f2", TaskStorageLayout.TemplateBlock,
                sealedSeg.Manifest.SegmentId, segStore.StoreId, 1, 20, 0, PriorityClass.Normal, null,
                sealedSeg.Manifest.Sha256Hex, sealedSeg.SchemaHash, TaskBlockStatus.Sealed, now, now);

            var r1 = await blockStore.RegisterSealedBlockAsync(blockManifest);
            var r2 = await blockStore.RegisterSealedBlockAsync(blockManifest);
            Assert.Equal(r1.BlockId, r2.BlockId);

            var progress = await frontier.GetProgressAsync(run.RunId);
            Assert.Equal(20, progress.Unexpanded);
        }
        finally
        {
            TryDeleteDir(tempRoot);
        }
    }

    [Fact]
    public async Task Fault3_MidExpansionRollbackAndRetry_ZeroDuplicatesAndExactCursor_SqliteAndPostgres16_R11()
    {
        var tempRoot = CreateTempDir("fault3-midexpand");
        var dbPath = Path.Combine(tempRoot, "fault3.db");
        var segDir = Path.Combine(tempRoot, "segments");
        try
        {
            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = segDir, MinFreeDiskBytes = 1024 });

            // 3A. Real SQLite WAL fault injection at both mid-expansion stages!
            using (var sqliteFrontier = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(dbPath)))
            {
                await sqliteFrontier.MigrateAsync();
                await RunMidExpansionFaultScenarioAsync(
                    sqliteFrontier,
                    hook => sqliteFrontier.CreateTaskBlockStore(hook),
                    segStore,
                    prefix: "sqlite");
            }

            // 3B. Real Docker PostgreSQL 16 fault injection at both mid-expansion stages!
            var pgOpts = new PostgresPersistenceOptions
            {
                ConnectionString = _pgFixture.ConnectionString,
                BulkCopyThreshold = 16, // Exercise binary COPY rollback + retry on real PG 16!
            };
            await using (var pgFrontier = new PostgresFrontierStore(pgOpts))
            {
                await pgFrontier.MigrateAsync();
                await RunMidExpansionFaultScenarioAsync(
                    pgFrontier,
                    hook => pgFrontier.CreateTaskBlockStore(hook),
                    segStore,
                    prefix: $"pg-{Guid.NewGuid():N}"[..11]);
            }
        }
        finally
        {
            TryDeleteDir(tempRoot);
        }
    }

    [Fact]
    public async Task Fault4_CompactionMigrationCrashAndActiveReaderEpochProtection_Postgres16_R16()
    {
        var tempRoot = CreateTempDir("fault4-compaction");
        var srcDir = Path.Combine(tempRoot, "src-store");
        var dstDir = Path.Combine(tempRoot, "dst-store");
        try
        {
            var pgOpts = new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString };
            await using var pgFrontier = new PostgresFrontierStore(pgOpts);
            await pgFrontier.MigrateAsync();
            var blockStore = pgFrontier.CreateTaskBlockStore();

            var clock = new ManualFaultTimeProvider(new DateTimeOffset(2026, 12, 18, 15, 0, 0, TimeSpan.Zero));
            using var srcStore = new LocalSegmentStore(new LocalSegmentStoreOptions { StoreId = "src-nvme", RootDirectory = srcDir, MinFreeDiskBytes = 1024, TimeProvider = clock });
            using var dstStore = new LocalSegmentStore(new LocalSegmentStoreOptions { StoreId = "dst-archive", RootDirectory = dstDir, MinFreeDiskBytes = 1024, TimeProvider = clock });

            var part = new PartitionId(0);
            var tenantId = new TenantId("tenant-fault4-r16");
            var spiderId = new SpiderId("r16-spider");
            var suffix = Guid.NewGuid().ToString("N")[..8];
            var logicalSegId = $"logical-seg-r16-{suffix}";
            var gen1PhysicalId = $"phys-g1-{suffix}";

            // Write initial generation 1 as a REAL TemplateBlock segment with 40 SKU tasks and canonical DedupKey BinaryFuseFilter!
            var templateDef = new TemplateBlockDefinition(
                tenantId,
                "src-r16",
                "GET",
                "https://r16.example.test/products/{sku}",
                ["sku"],
                handlerId: "ParseR16Async",
                spiderId: spiderId,
                spiderVersionHash: "sha256:r16-v1",
                businessKeyTemplate: "r16-sku:{sku}");
            var rows = Enumerable.Range(0, 40)
                .Select(i => new TemplateParameterRow(TemplateParameterValue.FromInt64(500_000L + i)))
                .ToArray();
            var dedupScope = $"scope-r16-{suffix}";

            var sealedGen1 = await TemplateBlockCodec.WriteSegmentAsync(
                srcStore,
                part,
                gen1PhysicalId,
                dedupScope,
                templateDef,
                rows,
                new ColdSegmentWriterOptions { IncludeColdFilter = true, TimeProvider = clock },
                publishManifest: true);
            var gen1Physical = sealedGen1.Manifest;

            // Precompute canonical DedupKeys for all 40 tasks to verify ZERO false negatives after migration (WP06-01)!
            var expectedDedupKeys = new DedupKey[40];
            for (var i = 0; i < 40; i++)
            {
                expectedDedupKeys[i] = TemplateBlockCodec.MaterializeTask(templateDef, i, rows[i].Values.ToArray(), dedupScope).CanonicalKey;
            }

            // Register generation 1 manifest in real PostgreSQL 16 (including TenantId per WP06-13).
            var gen1Record = new ColdSegmentManifestRecord(
                logicalSegId, part, srcStore.StoreId, srcStore.GetSealedSegmentPath(part, gen1PhysicalId),
                gen1Physical.FormatVersion, gen1Physical.RecordCount, gen1Physical.TotalBytes, gen1Physical.Sha256Hex,
                Generation: 1, ColdSegmentStatus.Active, gen1Physical.SealedAtUtc, clock.GetUtcNow(), tenantId);
            Assert.True(await blockStore.TrySwitchSegmentManifestAsync(logicalSegId, 0, gen1Record));

            var coordinator = new SegmentCompactionCoordinator(blockStore, clock);
            var tombstones = new HashSet<long> { 0, 5, 10, 15, 20, 25, 30, 35 };

            // WP06-01 (§7.4): Tombstone compaction MUST BE REJECTED by default on active TaskBlock segments!
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await coordinator.CompactOrMigrateSegmentAsync(
                    logicalSegId, srcStore, gen1Physical, dstStore, dstStore.StoreId, $"phys-reject-tomb-{suffix}", "dst/reject.seg",
                    tombstones));

            // WP06-01: Mismatched sourcePhysicalManifest MUST BE REJECTED before copying!
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await coordinator.CompactOrMigrateSegmentAsync(
                    logicalSegId, srcStore, gen1Physical with { Sha256Hex = new string('0', 64) },
                    dstStore, dstStore.StoreId, $"phys-bad-src-{suffix}", "dst/bad.seg"));

            // 1. Crash BEFORE seal -> authoritative manifest stays at generation 1, source uncorrupted!
            await Assert.ThrowsAsync<IOException>(async () =>
                await coordinator.CompactOrMigrateSegmentAsync(
                    logicalSegId, srcStore, gen1Physical, dstStore, dstStore.StoreId, $"phys-crash1-{suffix}", "dst/crash1.seg",
                    faultInjectionHook: (stage, _) => stage == "compact.after_write_before_seal"
                        ? ValueTask.FromException(new IOException("Simulated crash before seal"))
                        : ValueTask.CompletedTask));
            Assert.Equal(1, (await blockStore.GetSegmentManifestAsync(logicalSegId))!.Generation);
            Assert.True(File.Exists(srcStore.GetSealedSegmentPath(part, gen1PhysicalId)));

            // 2. Crash AFTER seal BEFORE manifest CAS -> authoritative manifest STILL generation 1 AND uncommitted target cleaned up (WP06-06)!
            var crash2PhysId = $"phys-crash2-{suffix}";
            await Assert.ThrowsAsync<IOException>(async () =>
                await coordinator.CompactOrMigrateSegmentAsync(
                    logicalSegId, srcStore, gen1Physical, dstStore, dstStore.StoreId, crash2PhysId, "dst/crash2.seg",
                    faultInjectionHook: (stage, _) => stage == "compact.after_seal_before_cas"
                        ? ValueTask.FromException(new IOException("Simulated crash before CAS"))
                        : ValueTask.CompletedTask));
            Assert.Equal(1, (await blockStore.GetSegmentManifestAsync(logicalSegId))!.Generation);
            Assert.False(File.Exists(dstStore.GetSealedSegmentPath(part, crash2PhysId)));

            // 3. Active Reader Epoch Lease Protection + REAL TemplateBlock Migration (WP06-01, WP06-06, R16):
            // Reader holds SegmentReadEpochLease on generation 1 WHILE migration CAS-switches to generation 2!
            var readerLeaseGen1 = coordinator.AcquireReadLease(logicalSegId, generation: 1);
            var gen1Reader = await ColdSegmentReader.OpenAsync(srcStore, gen1Physical);
            Assert.Equal(1, coordinator.GetActiveReaderCount(logicalSegId, 1));

            var gen2PhysicalId = $"phys-g2-{suffix}";
            var deleteCallbackEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowDeleteFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var compactResult = await coordinator.CompactOrMigrateSegmentAsync(
                logicalSegId,
                srcStore,
                gen1Physical,
                dstStore,
                dstStore.StoreId,
                gen2PhysicalId,
                dstStore.GetSealedSegmentPath(part, gen2PhysicalId),
                gracePeriod: TimeSpan.FromSeconds(30),
                deleteOldSegmentCallback: async (oldManifest, token) =>
                {
                    deleteCallbackEntered.TrySetResult();
                    await allowDeleteFinish.Task.WaitAsync(token);
                    return await srcStore.DeleteSealedSegmentAsync(oldManifest, token);
                });

            Assert.True(compactResult.SwitchedManifest);
            Assert.Equal(2, compactResult.ActiveManifest.Generation);
            Assert.Equal(40, compactResult.LiveRecordsWritten);
            Assert.Equal(0, compactResult.SkippedTombstoneRecords);
            Assert.True(compactResult.OldSegmentQueuedForDelayedGc);

            // Authoritative PG 16 manifest is now generation 2 AND durable PendingDelete tombstone exists for gen 1 (WP06-06)!
            var activePgManifest = await blockStore.GetSegmentManifestAsync(logicalSegId);
            Assert.NotNull(activePgManifest);
            Assert.Equal(2, activePgManifest!.Generation);
            Assert.Equal(dstStore.StoreId, activePgManifest.StoreId);
            Assert.Equal(tenantId, activePgManifest.TenantId);

            var pendingManifestId = SegmentCompactionCoordinator.GetPendingDeleteManifestId(logicalSegId, 1);
            var pendingInPg = await blockStore.ListSegmentManifestsAsync(part, ColdSegmentStatus.PendingDelete, tenantId: tenantId);
            Assert.Contains(pendingInPg, s => s.SegmentId == pendingManifestId && s.Generation == 1);

            // Even after advancing past grace period, reclamation MUST NOT delete gen 1 while readerLeaseGen1 is held!
            clock.Advance(TimeSpan.FromSeconds(45));
            Assert.Equal(0, await coordinator.TryReclaimEligibleOldSegmentsAsync());
            Assert.True(File.Exists(srcStore.GetSealedSegmentPath(part, gen1PhysicalId)));

            // Active reader finishes decoding EVERY generation 1 TemplateBlock task uncorrupted!
            await gen1Reader.VerifyIntegrityAsync(verifyAllPages: true);
            var gen1Decoder = new BlockTaskDecoder(gen1Reader, tenantId, dedupScope);
            var gen1Decoded = await gen1Decoder.DecodeRangeAsync(0, 40);
            Assert.Equal(40, gen1Decoded.Count);
            for (var i = 0; i < 40; i++)
            {
                Assert.Equal(expectedDedupKeys[i], gen1Decoded[i].CanonicalKey);
            }

            // Release generation 1 lease -> start reclamation -> verify concurrent AcquireReadLease on retiring gen 1 is REJECTED (WP06-06)!
            readerLeaseGen1.Dispose();
            Assert.Equal(0, coordinator.GetActiveReaderCount(logicalSegId, 1));

            var reclaimTask = coordinator.TryReclaimEligibleOldSegmentsAsync().AsTask();
            await deleteCallbackEntered.Task;
            Assert.Throws<InvalidOperationException>(() => coordinator.AcquireReadLease(logicalSegId, generation: 1));

            allowDeleteFinish.TrySetResult();
            Assert.Equal(1, await reclaimTask);
            Assert.False(File.Exists(srcStore.GetSealedSegmentPath(part, gen1PhysicalId)));
            Assert.Null(await blockStore.GetSegmentManifestAsync(pendingManifestId));

            // WP06-01: Generation 2 TemplateBlock segment in target store MUST preserve 0% false negatives on canonical DedupKey Fingerprint128!
            var gen2Reader = await ColdSegmentReader.OpenAsync(dstStore, compactResult.NewPhysicalManifest!);
            await gen2Reader.VerifyIntegrityAsync(verifyAllPages: true);
            Assert.Equal(40, gen2Reader.Footer.RecordCount);
            Assert.True(gen2Reader.HasColdFilter);
            var gen2Filter = await gen2Reader.ReadColdFilterAsync();
            Assert.NotNull(gen2Filter);
            for (var i = 0; i < 40; i++)
            {
                Assert.True(
                    gen2Filter!.MightContain(expectedDedupKeys[i].Fingerprint128),
                    $"False negative on migrated TemplateBlock BinaryFuseFilter for ordinal {i}!");
            }

            // 4. Crash at compact.after_cas_before_gc -> durable PendingDelete tombstone persists in PG 16!
            var gen3PhysicalId = $"phys-g3-{suffix}";
            await Assert.ThrowsAsync<IOException>(async () =>
                await coordinator.CompactOrMigrateSegmentAsync(
                    logicalSegId,
                    dstStore,
                    compactResult.NewPhysicalManifest!,
                    srcStore,
                    srcStore.StoreId,
                    gen3PhysicalId,
                    srcStore.GetSealedSegmentPath(part, gen3PhysicalId),
                    faultInjectionHook: (stage, _) => stage == "compact.after_cas_before_gc"
                        ? ValueTask.FromException(new IOException("Simulated crash after CAS before GC"))
                        : ValueTask.CompletedTask));
            Assert.Equal(3, (await blockStore.GetSegmentManifestAsync(logicalSegId))!.Generation);
            var gen2PendingId = SegmentCompactionCoordinator.GetPendingDeleteManifestId(logicalSegId, 2);
            Assert.Equal(ColdSegmentStatus.PendingDelete, (await blockStore.GetSegmentManifestAsync(gen2PendingId))?.Status);

            // 5. Archive-only compaction (allowOrdinalRenumberingForArchiveOnly: true) with AND without filterKeyExtractor (WP06-01):
            // 5A. With explicit filterKeyExtractor -> 32 live records, 0 false negatives on live canonical keys!
            var gen3Physical = (await srcStore.RecoverManifestsAsync(part)).Single(m => m.SegmentId == gen3PhysicalId);
            var gen4PhysicalId = $"phys-g4-arch-{suffix}";
            var archWithExtractor = await coordinator.CompactOrMigrateSegmentAsync(
                logicalSegId,
                srcStore,
                gen3Physical,
                dstStore,
                dstStore.StoreId,
                gen4PhysicalId,
                dstStore.GetSealedSegmentPath(part, gen4PhysicalId),
                tombstonedOrdinals: tombstones,
                filterKeyExtractor: (ord, _) => BinaryFuseFilter.HashKey(expectedDedupKeys[ord].Fingerprint128),
                allowOrdinalRenumberingForArchiveOnly: true);
            Assert.Equal(32, archWithExtractor.LiveRecordsWritten);
            Assert.Equal(8, archWithExtractor.SkippedTombstoneRecords);

            var gen4Reader = await ColdSegmentReader.OpenAsync(dstStore, archWithExtractor.NewPhysicalManifest!);
            var gen4Filter = await gen4Reader.ReadColdFilterAsync();
            Assert.NotNull(gen4Filter);
            for (var i = 0; i < 40; i++)
            {
                if (!tombstones.Contains(i))
                {
                    Assert.True(gen4Filter!.MightContain(expectedDedupKeys[i].Fingerprint128));
                }
            }

            // 5B. Without filterKeyExtractor -> safely OMITS cold filter rather than hashing raw payload bytes (WP06-01)!
            var gen5PhysicalId = $"phys-g5-nofilter-{suffix}";
            var archNoExtractor = await coordinator.CompactOrMigrateSegmentAsync(
                logicalSegId,
                dstStore,
                archWithExtractor.NewPhysicalManifest!,
                srcStore,
                srcStore.StoreId,
                gen5PhysicalId,
                srcStore.GetSealedSegmentPath(part, gen5PhysicalId),
                tombstonedOrdinals: new HashSet<long> { 0, 1 },
                filterKeyExtractor: null,
                allowOrdinalRenumberingForArchiveOnly: true);
            var gen5Reader = await ColdSegmentReader.OpenAsync(srcStore, archNoExtractor.NewPhysicalManifest!);
            Assert.False(gen5Reader.HasColdFilter);
            Assert.Null(await gen5Reader.ReadColdFilterAsync());

            // 6. WP06-06: Failing first item in TryReclaimEligibleOldSegmentsAsync MUST requeue ALL remaining eligible items (never drop eligible[i+1..])!
            var requeueCoord = new SegmentCompactionCoordinator(blockStore, clock);
            var failFirst = 1;
            var deletedIds = new List<string>();
            for (var k = 0; k < 2; k++)
            {
                var segKey = $"requeue-seg-{k}-{suffix}";
                var physId = $"rq-g1-{k}-{suffix}";
                var phys2Id = $"rq-g2-{k}-{suffix}";
                using var w = new ColdSegmentWriter(srcStore, part, physId, TaskStorageLayout.PackedSpecBlock, "s", options: new ColdSegmentWriterOptions { IncludeColdFilter = false, TimeProvider = clock });
                await w.AppendRecordAsync(Encoding.UTF8.GetBytes($"rq-{k}"));
                var m1 = await w.CompleteAndSealAsync(publishManifest: true);
                await blockStore.TrySwitchSegmentManifestAsync(segKey, 0, new ColdSegmentManifestRecord(
                    segKey, part, srcStore.StoreId, srcStore.GetSealedSegmentPath(part, physId), 1, 1, m1.TotalBytes, m1.Sha256Hex, 1, ColdSegmentStatus.Active, m1.SealedAtUtc, clock.GetUtcNow(), tenantId));
                await requeueCoord.CompactOrMigrateSegmentAsync(
                    segKey, srcStore, m1, dstStore, dstStore.StoreId, phys2Id, dstStore.GetSealedSegmentPath(part, phys2Id),
                    deleteOldSegmentCallback: (oldM, token) =>
                    {
                        if (Interlocked.Exchange(ref failFirst, 0) == 1)
                        {
                            return ValueTask.FromException<bool>(new IOException("Transient delete error on first eligible item"));
                        }

                        deletedIds.Add(oldM.SegmentId);
                        return srcStore.DeleteSealedSegmentAsync(oldM, token);
                    });
            }

            Assert.Equal(2, requeueCoord.PendingReclamationCount);
            await Assert.ThrowsAsync<IOException>(async () => await requeueCoord.TryReclaimEligibleOldSegmentsAsync());
            // BOTH items MUST remain queued (zero dropped)!
            Assert.Equal(2, requeueCoord.PendingReclamationCount);
            Assert.Equal(2, await requeueCoord.TryReclaimEligibleOldSegmentsAsync());
            Assert.Equal(0, requeueCoord.PendingReclamationCount);
            Assert.Equal(2, deletedIds.Count);
        }
        finally
        {
            TryDeleteDir(tempRoot);
        }
    }

    [Fact]
    public async Task Fault5_LocalSpoolDuringL2Outage_RecoveryCommitsValidAndRejectsExpiredFencedLeases_SqliteAndPostgres16_R11()
    {
        var tempRoot = CreateTempDir("fault5-spool");
        var dbPath = Path.Combine(tempRoot, "fault5.db");
        try
        {
            // 5A. SQLite WAL
            using (var sqliteStore = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(dbPath)))
            {
                await sqliteStore.MigrateAsync();
                await RunSpoolOutageRecoveryScenarioAsync(sqliteStore, Path.Combine(tempRoot, "sqlite.spool"), "sqlite");
            }

            // 5B. Real Docker PostgreSQL 16
            var pgOpts = new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString };
            await using (var pgStore = new PostgresFrontierStore(pgOpts))
            {
                await pgStore.MigrateAsync();
                await RunSpoolOutageRecoveryScenarioAsync(pgStore, Path.Combine(tempRoot, "pg.spool"), $"pg-{Guid.NewGuid():N}"[..11]);
            }
        }
        finally
        {
            TryDeleteDir(tempRoot);
        }
    }

    private static async Task RunMidExpansionFaultScenarioAsync(
        IFrontierStore frontier,
        Func<Func<string, CancellationToken, ValueTask>?, ITaskBlockStore> createBlockStore,
        LocalSegmentStore segStore,
        string prefix)
    {
        var tenantId = new TenantId($"tenant-f3-{prefix}");
        var spiderId = new SpiderId("f3-spider");
        var pkg = new PackageVersionKey("pkg-f3", "1.0.0", "sha256:f3");
        var part = new PartitionId(0);

        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenantId, new SolutionId("sol-f3"), spiderId, pkg, $"idem-f3-{prefix}"));

        const int totalCount = 50;
        var templateDef = new TemplateBlockDefinition(
            tenantId, "src-f3", "GET", $"https://f3.example.test/{prefix}/{{sku}}", ["sku"],
            handlerId: "ParseF3Async", spiderId: spiderId, spiderVersionHash: pkg.ContentHash,
            businessKeyTemplate: $"{prefix}-sku:{{sku}}");
        var rows = Enumerable.Range(1, totalCount)
            .Select(i => new TemplateParameterRow(TemplateParameterValue.FromInt64(i)))
            .ToArray();

        var sealedSeg = await TemplateBlockCodec.WriteSegmentAsync(
            segStore, part, $"seg-f3-{prefix}", run.RunId.Value, templateDef, rows);

        var blockId = $"blk-f3-{prefix}";
        var now = DateTimeOffset.UtcNow;
        var cleanBlockStore = createBlockStore(null);
        await cleanBlockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
            blockId, run.RunId, tenantId, part, "src-f3", TaskStorageLayout.TemplateBlock,
            sealedSeg.Manifest.SegmentId, segStore.StoreId, 1, totalCount, 0, PriorityClass.Normal, null,
            sealedSeg.Manifest.Sha256Hex, sealedSeg.SchemaHash, TaskBlockStatus.Sealed, now, now));

        var reader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest);
        var decoder = new BlockTaskDecoder(reader, tenantId, run.RunId.Value);

        // Batch 1 (ordinals 0..24): inject crash AFTER task insert BEFORE cursor update!
        var batch1 = await decoder.DecodeRangeAsync(0, 25);
        var faultyAfterInsert = createBlockStore((stage, _) => stage == "expand.after_insert_before_cursor"
            ? ValueTask.FromException(new IOException("Injected crash after insert before cursor"))
            : ValueTask.CompletedTask);

        await Assert.ThrowsAsync<IOException>(async () =>
            await faultyAfterInsert.ExpandBlockBatchAsync(tenantId, blockId, expectedGeneration: 1, fromOrdinal: 0, batch1));

        // Transaction rolled back completely: 0 tasks inserted, cursor still 0, generation still 1, unexpanded still 50!
        Assert.Empty(await frontier.QueryTasksAsync(new TaskQueryFilter(run.RunId, Limit: 100)));
        var afterFault1 = await cleanBlockStore.GetBlockAsync(tenantId, blockId);
        Assert.Equal(0, afterFault1!.CursorOrdinal);
        Assert.Equal(1, afterFault1.Generation);
        Assert.Equal(50, (await frontier.GetProgressAsync(run.RunId)).Unexpanded);

        // Retry batch 1 cleanly -> succeeds!
        var res1 = await cleanBlockStore.ExpandBlockBatchAsync(tenantId, blockId, expectedGeneration: 1, fromOrdinal: 0, batch1);
        Assert.Equal(25, res1.MaterializedTaskIds.Count);
        Assert.Equal(25, res1.NewCursorOrdinal);
        Assert.Equal(2, res1.NewGeneration);

        // Batch 2 (ordinals 25..49): inject crash RIGHT BEFORE tx commit!
        var batch2 = await decoder.DecodeRangeAsync(25, 25);
        var faultyBeforeCommit = createBlockStore((stage, _) => stage == "expand.before_tx_commit"
            ? ValueTask.FromException(new IOException("Injected crash right before commit"))
            : ValueTask.CompletedTask);

        await Assert.ThrowsAsync<IOException>(async () =>
            await faultyBeforeCommit.ExpandBlockBatchAsync(tenantId, blockId, expectedGeneration: 2, fromOrdinal: 25, batch2));

        // Still strictly 25 tasks, cursor still 25, generation still 2, unexpanded still 25!
        Assert.Equal(25, (await frontier.QueryTasksAsync(new TaskQueryFilter(run.RunId, Limit: 100))).Count);
        var afterFault2 = await cleanBlockStore.GetBlockAsync(tenantId, blockId);
        Assert.Equal(25, afterFault2!.CursorOrdinal);
        Assert.Equal(2, afterFault2.Generation);
        Assert.Equal(25, (await frontier.GetProgressAsync(run.RunId)).Unexpanded);

        // Retry batch 2 cleanly -> 50 unique tasks total, 0 duplicates, block Completed, unexpanded == 0!
        var res2 = await cleanBlockStore.ExpandBlockBatchAsync(tenantId, blockId, expectedGeneration: 2, fromOrdinal: 25, batch2);
        Assert.Equal(25, res2.MaterializedTaskIds.Count);
        Assert.Equal(0, res2.SkippedDuplicateCount);
        Assert.True(res2.BlockCompleted);

        var finalTasks = await frontier.QueryTasksAsync(new TaskQueryFilter(run.RunId, Limit: 100));
        Assert.Equal(50, finalTasks.Count);
        Assert.Equal(50, finalTasks.Select(static t => t.Spec.BusinessKey).Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(0, (await frontier.GetProgressAsync(run.RunId)).Unexpanded);
    }

    private static async Task RunSpoolOutageRecoveryScenarioAsync(
        IFrontierStore frontier,
        string spoolPath,
        string prefix)
    {
        var tenantId = new TenantId($"tenant-f5-{prefix}");
        var spiderId = new SpiderId("f5-spider");
        var pkg = new PackageVersionKey("pkg-f5", "1.0.0", "sha256:f5");
        var part = new PartitionId(0);
        var worker1 = new WorkerId("worker-outage-1");
        var worker2 = new WorkerId("worker-takeover-2");

        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenantId, new SolutionId("sol-f5"), spiderId, pkg, $"idem-f5-{prefix}"));

        // Submit 2 tasks: Task A (will keep valid lease) and Task B (lease will expire during simulated L2 outage!).
        var submitAck = await frontier.SubmitAsync(run.RunId, part,
        [
            new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, spiderId, pkg.ContentHash, operationId: "op.spool", businessKey: $"{prefix}-A")),
            new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, spiderId, pkg.ContentHash, operationId: "op.spool", businessKey: $"{prefix}-B")),
        ]);
        Assert.All(submitAck, static r => Assert.True(r.Accepted));

        // Claim Task A with long 60s lease, then claim Task B with short 150ms lease.
        var claimA = await frontier.ClaimBatchAsync(run.RunId, part, worker1, maxCount: 1, leaseDuration: TimeSpan.FromSeconds(60));
        var claimB = await frontier.ClaimBatchAsync(run.RunId, part, worker1, maxCount: 1, leaseDuration: TimeSpan.FromMilliseconds(150));
        var taskA = Assert.Single(claimA);
        var taskB = Assert.Single(claimB);

        // Simulate L2 unreachable: Worker 1 spools BOTH completions locally + simulate partial torn tail write!
        using (var spoolWriter = new LocalSpoolWriter(spoolPath, maxSpoolBytes: 64 * 1024, flushToDisk: true))
        {
            await spoolWriter.AppendAsync(
                run.RunId, taskA.TaskId, taskA.LeaseEpoch, worker1, TaskState.Succeeded,
                resultPayloadJson: """{"winner":"worker1-spooled-A"}""",
                partitionId: part,
                expectedRunRevision: taskA.RunRevision);
            await spoolWriter.AppendAsync(
                run.RunId, taskB.TaskId, taskB.LeaseEpoch, worker1, TaskState.Succeeded,
                resultPayloadJson: """{"winner":"stale-worker1-B"}""",
                partitionId: part,
                expectedRunRevision: taskB.RunRevision);
        }

        var tornTail = Encoding.ASCII.GetBytes("SPOL\x20\x00\x00\x00torn-tail");
        await using (var fs = new FileStream(spoolPath, FileMode.Append, FileAccess.Write, FileShare.None))
        {
            await fs.WriteAsync(tornTail);
        }

        // Wait for Task B's 150ms lease to expire, recover it, and let Worker 2 authoritatively complete Task B at epoch 2!
        await Task.Delay(350);
        var recoveredCount = await frontier.RecoverExpiredLeasesAsync(part, maxCount: 10);
        Assert.True(recoveredCount >= 1);

        var reclaimB = await frontier.ClaimBatchAsync(run.RunId, part, worker2, maxCount: 5, leaseDuration: TimeSpan.FromSeconds(60));
        var taskBEpoch2 = Assert.Single(reclaimB, t => t.TaskId == taskB.TaskId);
        Assert.Equal(new AttemptEpoch(taskB.LeaseEpoch.Value + 1), taskBEpoch2.LeaseEpoch);

        var w2Effects = new CrawlEffects(results:
        [
            new ResultEmission("auth-b-res", "crawler.spool.result", 1, Encoding.UTF8.GetBytes("""{"winner":"worker2-authoritative-B"}""")),
        ]);
        var w2Commit = await frontier.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            part,
            taskBEpoch2.RunRevision,
            [new CommitBatchItem(taskBEpoch2.TaskId, taskBEpoch2.LeaseEpoch, worker2, TaskExecutionOutcome.Succeeded(w2Effects), "idem-w2-b")]));
        Assert.Equal(CommitItemStatus.Accepted, Assert.Single(w2Commit).Status);

        // Now L2 recovers for Worker 1 -> run LocalSpoolReconciler!
        var reconciler = new LocalSpoolReconciler(flushToDisk: true);
        var summary = await reconciler.ReconcileAsync(spoolPath, frontier);

        Assert.Equal(2, summary.TotalFrames);
        Assert.Equal(1, summary.CommittedCount);       // Task A (valid epoch 1 lease) committed!
        Assert.Equal(1, summary.FencedRejectedCount);  // Task B (stale epoch 1 lease) fenced-rejected!
        Assert.Equal(tornTail.Length, summary.TruncatedCorruptTailBytes);
        Assert.False(File.Exists(spoolPath));
        Assert.False(File.Exists(spoolPath + ".reconciling"));

        // Verify authoritative L2 state & results:
        // Task A succeeded with Worker 1's spooled result; Task B retains ONLY Worker 2's authoritative result!
        var storedA = await frontier.GetTaskAsync(taskA.TaskId);
        var storedB = await frontier.GetTaskAsync(taskB.TaskId);
        Assert.Equal(TaskState.Succeeded, storedA!.State);
        Assert.Equal(TaskState.Succeeded, storedB!.State);

        var resultsA = await frontier.QueryResultsAsync(new ResultQueryFilter(run.RunId, TaskId: taskA.TaskId));
        var resultsB = await frontier.QueryResultsAsync(new ResultQueryFilter(run.RunId, TaskId: taskB.TaskId));
        Assert.Single(resultsA);
        Assert.Contains("worker1-spooled-A", Encoding.UTF8.GetString(resultsA[0].PayloadUtf8.Span), StringComparison.Ordinal);

        Assert.Single(resultsB);
        Assert.Contains("worker2-authoritative-B", Encoding.UTF8.GetString(resultsB[0].PayloadUtf8.Span), StringComparison.Ordinal);
        Assert.DoesNotContain("stale-worker1-B", Encoding.UTF8.GetString(resultsB[0].PayloadUtf8.Span), StringComparison.Ordinal);
    }

    private static string CreateTempDir(string prefix)
    {
        var dir = Path.Combine(Path.GetTempPath(), $"crawler-v7-{prefix}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static void TryDeleteDir(string path)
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
            // Best-effort temp cleanup.
        }
    }

    private sealed class ManualFaultTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private long _utcTicks = initialUtc.ToUniversalTime().UtcTicks;

        public void Advance(TimeSpan delta) => Interlocked.Add(ref _utcTicks, delta.Ticks);

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);
    }
}
