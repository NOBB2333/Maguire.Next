using System.Diagnostics;
using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.ColdStorage;
using Crawler.Persistence.Sqlite;
using Crawler.Storage.Local;
using Crawler.Storage.S3;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class ColdStorageContractTests
{
    [Fact]
    public async Task LocalSegmentStore_PassesSharedSegmentStoreContract_AndSecurityPathDiskGuards()
    {
        var rootDir = CreateTempDir("local-seg-contract");
        var outsideDir = CreateTempDir("local-seg-outside");
        try
        {
            LocalSegmentStore CreateStore() => new(new LocalSegmentStoreOptions
            {
                StoreId = "local-seg-pool",
                RootDirectory = rootDir,
                MinFreeDiskBytes = 1024,
                FlushToDisk = true,
            });

            await RunSharedSegmentStoreContractAsync(CreateStore);

            using var store = CreateStore();
            var part = new PartitionId(9);

            // Reject traversal & Windows reserved segment IDs.
            await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await store.AppendAsync(part, "../escape", new byte[] { 1, 2, 3 }));
            await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await store.AppendAsync(part, "CON", new byte[] { 1, 2, 3 }));
            await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await store.AppendAsync(part, "NUL.seg", new byte[] { 1, 2, 3 }));

            // Reject reparse point / NTFS junction inside partition directory.
            var evilPartDir = Path.Combine(rootDir, "p-77");
            Directory.CreateDirectory(evilPartDir);
            var junctionDir = Path.Combine(evilPartDir, "staging");
            CreateDirectoryReparsePoint(junctionDir, outsideDir);

            var repEx = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await store.AppendAsync(new PartitionId(77), "escape-seg", Encoding.UTF8.GetBytes("nope")));
            Assert.Equal(ObjectStoreErrorKind.PathViolation, repEx.ErrorKind);

            // Deterministic disk-full backpressure guard.
            using var diskFullStore = new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                StoreId = "local-seg-full",
                RootDirectory = rootDir,
                MinFreeDiskBytes = 64L * 1024 * 1024,
                FreeDiskSpaceProvider = static () => 512,
            });
            var dfEx = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await diskFullStore.AppendAsync(new PartitionId(5), "blocked-seg", Encoding.UTF8.GetBytes("blocked")));
            Assert.Equal(ObjectStoreErrorKind.DiskFull, dfEx.ErrorKind);
        }
        finally
        {
            TryDeleteDir(rootDir);
            TryDeleteDir(outsideDir);
        }
    }

    [Fact]
    public async Task ObjectStoreSegmentStore_OverLocalFileSystemObjectStore_PassesSharedSegmentStoreContract()
    {
        var objRoot = CreateTempDir("objseg-local-obj");
        var stagingRoot = CreateTempDir("objseg-local-stage");
        try
        {
            var tenantId = new TenantId("tenant-objseg-local");
            var objStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-obj-backing",
                RootDirectory = objRoot,
                MinFreeDiskBytes = 1024,
                FlushToDisk = true,
            });

            ObjectStoreSegmentStore CreateStore() => new(objStore, tenantId, stagingRoot);

            await RunSharedSegmentStoreContractAsync(CreateStore);
        }
        finally
        {
            TryDeleteDir(objRoot);
            TryDeleteDir(stagingRoot);
        }
    }

    [Fact]
    public async Task ObjectStoreSegmentStore_OverRealLoopbackKestrelSigV4S3_PassesSharedSegmentStoreContract()
    {
        var stagingRoot = CreateTempDir("objseg-s3-stage");
        try
        {
            await using var s3Server = await StorageAndAssetContractTests.LoopbackS3WireServer.StartAsync();
            using var s3Store = new S3ObjectStore(new S3ObjectStoreOptions
            {
                StoreId = "s3-seg-pool",
                ServiceUrl = s3Server.BaseAddress.AbsoluteUri.TrimEnd('/'),
                BucketName = "crawler-v7-segments",
                Region = "us-east-1",
                AccessKeyId = "AKIAV7SEGKEY",
                SecretAccessKey = "super-secret-s3-seg-key",
                ForcePathStyle = true,
                Profile = S3ProviderProfile.Means,
                DurabilityClass = StorageDurabilityClass.ObjectStandard,
                EnableConditionalCreate = true,
                EnableVersioning = true,
                UseChunkedPayloadSigning = false,
                MaxRetries = 0,
            });

            var tenantId = new TenantId("tenant-objseg-s3");
            ObjectStoreSegmentStore CreateStore() => new(s3Store, tenantId, stagingRoot);

            await RunSharedSegmentStoreContractAsync(CreateStore);

            // Prove genuine SigV4-authenticated HTTP wire traffic occurred for segment Put/Head/Range-Get/Delete!
            Assert.True(s3Server.TotalRequests >= 15, $"Expected >= 15 real S3 wire calls, saw {s3Server.TotalRequests}.");
            Assert.Equal(s3Server.TotalRequests, s3Server.SigV4AuthorizedRequests);
        }
        finally
        {
            TryDeleteDir(stagingRoot);
        }
    }

    [Fact]
    public async Task SqliteTaskBlockStore_V005Contract_BlockRegistrationExpansionConcurrentOverridesAndManifestCas()
    {
        var tempDir = CreateTempDir("sqlite-v005-contract");
        var segDir = Path.Combine(tempDir, "segments");
        var dbPath = Path.Combine(tempDir, "v005-blocks.db");
        var opts = SqlitePersistenceOptions.FromDatabasePath(dbPath);
        try
        {
            var tenantId = new TenantId("tenant-sqlite-v005");
            var spiderId = new SpiderId("catalog-spider");
            var pkg = new PackageVersionKey("pkg-catalog", "1.0.0", "sha256:pkg-v1");
            var partition = new PartitionId(0);
            var baseDue = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);

            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                RootDirectory = segDir,
                MinFreeDiskBytes = 1024,
            });

            RunId blockRunId;
            RunId explicitRunId;
            SealedTaskBlockSegment sealedTemplate;
            const int totalOrdinals = 120;

            using (var frontier = new SqliteFrontierStore(opts))
            {
                var applied1 = await frontier.MigrateAsync();
                Assert.Contains(SqliteMigrationRunner.ColdStorageSchemaVersion, applied1);
                Assert.Empty(await frontier.MigrateAsync());

                var blockStore = frontier.CreateTaskBlockStore();

                var blockRun = await frontier.CreateRunAsync(new CreateRunRequest(
                    tenantId, new SolutionId("sol-1"), spiderId, pkg, "idem-sqlite-block"));
                var explicitRun = await frontier.CreateRunAsync(new CreateRunRequest(
                    tenantId, new SolutionId("sol-1"), spiderId, pkg, "idem-sqlite-explicit"));
                blockRunId = blockRun.RunId;
                explicitRunId = explicitRun.RunId;

                var templateDef = new TemplateBlockDefinition(
                    tenantId,
                    "src-sqlite",
                    "GET",
                    "https://sqlite.example.test/sku/{sku}",
                    ["sku"],
                    handlerId: "ParseSkuAsync",
                    spiderId: spiderId,
                    spiderVersionHash: pkg.ContentHash,
                    priority: PriorityClass.Normal,
                    dueAtUtc: baseDue,
                    businessKeyTemplate: "sku:{sku}");

                var rows = Enumerable.Range(0, totalOrdinals)
                    .Select(i => new TemplateParameterRow(TemplateParameterValue.FromInt64(10_000L + i)))
                    .ToArray();

                sealedTemplate = await TemplateBlockCodec.WriteSegmentAsync(
                    segStore, partition, "seg-sqlite-120", blockRunId.Value, templateDef, rows);

                var now = DateTimeOffset.UtcNow;
                var blockManifest = new TaskBlockManifest(
                    "blk-sqlite-1",
                    blockRunId,
                    tenantId,
                    partition,
                    "src-sqlite",
                    TaskStorageLayout.TemplateBlock,
                    sealedTemplate.Manifest.SegmentId,
                    segStore.StoreId,
                    Generation: 1,
                    TotalOrdinals: totalOrdinals,
                    CursorOrdinal: 0,
                    PriorityClass: PriorityClass.Normal,
                    DefaultDueAtUtc: baseDue,
                    Sha256Hex: sealedTemplate.Manifest.Sha256Hex,
                    SchemaHash: sealedTemplate.SchemaHash,
                    Status: TaskBlockStatus.Sealed,
                    CreatedAtUtc: now,
                    UpdatedAtUtc: now);

                // Idempotent registration: second identical call returns existing without double-counting Unexpanded!
                var reg1 = await blockStore.RegisterSealedBlockAsync(blockManifest);
                var reg2 = await blockStore.RegisterSealedBlockAsync(blockManifest);
                Assert.Equal(reg1.BlockId, reg2.BlockId);

                var preProgress = await frontier.GetProgressAsync(blockRunId);
                Assert.Equal(totalOrdinals, preProgress.Unexpanded);

                // TryFinalizeRunAsync MUST refuse while unexpanded work remains!
                await frontier.SealProducerAsync(blockRunId, "seed");
                var earlyFinalize = await frontier.TryFinalizeRunAsync(blockRunId);
                Assert.False(earlyFinalize.Finalized);

                // Deterministic override schedule: cancel multiples of 10, reprioritize multiples of 4 (not 10), defer multiples of 6 (not 10).
                var deferredDue = baseDue.AddMinutes(30);
                var overrideOps = new List<BlockOrdinalOverride>();
                for (var ord = 0; ord < totalOrdinals; ord++)
                {
                    if (ord % 10 == 0)
                    {
                        overrideOps.Add(new BlockOrdinalOverride("blk-sqlite-1", tenantId, ord, BlockOrdinalOverrideKind.Cancel, null, null, 1, now));
                    }
                    else
                    {
                        if (ord % 4 == 0)
                        {
                            overrideOps.Add(new BlockOrdinalOverride("blk-sqlite-1", tenantId, ord, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.High, null, 1, now));
                        }

                        if (ord % 6 == 0)
                        {
                            overrideOps.Add(new BlockOrdinalOverride("blk-sqlite-1", tenantId, ord, BlockOrdinalOverrideKind.DeferDue, null, deferredDue, 2, now));
                        }
                    }
                }

                // Run concurrent expansion + concurrent overrides against SQLite WAL single-writer gate!
                var segReader = await ColdSegmentReader.OpenAsync(segStore, sealedTemplate.Manifest);
                var decoder = new BlockTaskDecoder(segReader, tenantId, blockRunId.Value);

                var expanderTask = Task.Run(async () =>
                {
                    while (true)
                    {
                        var cur = await blockStore.GetBlockAsync(tenantId, "blk-sqlite-1");
                        Assert.NotNull(cur);
                        if (cur!.CursorOrdinal >= cur.TotalOrdinals)
                        {
                            break;
                        }

                        var batchLen = (int)Math.Min(15, cur.TotalOrdinals - cur.CursorOrdinal);
                        var batch = await decoder.DecodeRangeAsync(cur.CursorOrdinal, batchLen);
                        await blockStore.ExpandBlockBatchAsync(tenantId, cur.BlockId, cur.Generation, cur.CursorOrdinal, batch);
                    }
                });

                var overrideTask = Task.Run(async () =>
                {
                    foreach (var ov in overrideOps)
                    {
                        await blockStore.ApplyOrdinalOverrideAsync(ov);
                    }
                });

                await Task.WhenAll(expanderTask, overrideTask);

                // Build ExplicitTask baseline for non-cancelled ordinals with matching final priority & due time.
                var explicitItems = new List<TaskSubmissionItem>();
                for (var ord = 0; ord < totalOrdinals; ord++)
                {
                    if (ord % 10 == 0)
                    {
                        continue;
                    }

                    var prio = ord % 4 == 0 ? PriorityClass.High : PriorityClass.Normal;
                    var due = ord % 6 == 0 ? deferredDue : baseDue;
                    var decoded = await decoder.DecodeOrdinalAsync(ord);
                    var adjustedSpec = new TaskSpec(
                        decoded.Spec.TaskKind,
                        decoded.Spec.SpiderId,
                        decoded.Spec.SpiderVersionHash,
                        decoded.Spec.OperationId,
                        decoded.Spec.HandlerId,
                        decoded.Spec.InputSchemaVersion,
                        decoded.Spec.InputPayloadUtf8,
                        decoded.Spec.Request,
                        decoded.Spec.BusinessKey,
                        decoded.Spec.SourceId,
                        decoded.Spec.SessionId,
                        prio,
                        due,
                        decoded.Spec.DeadlineUtc,
                        decoded.Spec.DedupPolicy,
                        decoded.Spec.AffinityKey);
                    explicitItems.Add(new TaskSubmissionItem(adjustedSpec));
                }

                var expAck = await frontier.SubmitAsync(explicitRunId, partition, explicitItems);
                Assert.All(expAck, static r => Assert.True(r.Accepted));

                // Segment manifest CAS switching + PendingDelete lifecycle.
                var sm1 = new ColdSegmentManifestRecord(
                    "seg-cas-sqlite", partition, "local", "segments/seg-cas-sqlite-g1.seg",
                    1, 120, 4096, sealedTemplate.Manifest.Sha256Hex, 1, ColdSegmentStatus.Active, now, now);
                Assert.True(await blockStore.TrySwitchSegmentManifestAsync("seg-cas-sqlite", 0, sm1));
                Assert.False(await blockStore.TrySwitchSegmentManifestAsync("seg-cas-sqlite", 0, sm1));

                var sm2 = sm1 with { Generation = 2, ObjectKey = "segments/seg-cas-sqlite-g2.seg", TotalBytes = 3500 };
                Assert.True(await blockStore.TrySwitchSegmentManifestAsync("seg-cas-sqlite", 1, sm2));
                Assert.False(await blockStore.TrySwitchSegmentManifestAsync("seg-cas-sqlite", 1, sm2 with { Generation = 3 }));

                Assert.False(await blockStore.DeletePendingSegmentManifestAsync("seg-cas-sqlite", 2)); // Not PendingDelete yet!
                Assert.True(await blockStore.MarkSegmentPendingDeleteAsync("seg-cas-sqlite", 2));
                var pendingList = await blockStore.ListSegmentManifestsAsync(partition, ColdSegmentStatus.PendingDelete);
                Assert.Contains(pendingList, static s => s.SegmentId == "seg-cas-sqlite" && s.Generation == 2);
                Assert.True(await blockStore.DeletePendingSegmentManifestAsync("seg-cas-sqlite", 2));
                Assert.Null(await blockStore.GetSegmentManifestAsync("seg-cas-sqlite"));
            }

            // Reopen SQLite WAL database to prove full durability across restart!
            using (var reopened = new SqliteFrontierStore(opts))
            {
                var reopenedBlocks = reopened.CreateTaskBlockStore();
                var block = await reopenedBlocks.GetBlockAsync(tenantId, "blk-sqlite-1");
                Assert.NotNull(block);
                Assert.Equal(TaskBlockStatus.Completed, block!.Status);
                Assert.Equal(totalOrdinals, block.CursorOrdinal);

                var postProgress = await reopened.GetProgressAsync(blockRunId);
                Assert.Equal(0, postProgress.Unexpanded);

                var blockReadyTasks = await reopened.QueryTasksAsync(new TaskQueryFilter(blockRunId, TaskState.Ready, Limit: 500));
                var explicitReadyTasks = await reopened.QueryTasksAsync(new TaskQueryFilter(explicitRunId, TaskState.Ready, Limit: 500));

                Assert.Equal(explicitReadyTasks.Count, blockReadyTasks.Count);
                Assert.Equal(totalOrdinals - (totalOrdinals / 10), blockReadyTasks.Count);

                var expByKey = explicitReadyTasks.ToDictionary(static t => t.Spec.BusinessKey!, StringComparer.Ordinal);
                foreach (var actual in blockReadyTasks)
                {
                    Assert.True(expByKey.TryGetValue(actual.Spec.BusinessKey!, out var expected));
                    Assert.Equal(expected!.Spec.Priority, actual.Spec.Priority);
                    Assert.Equal(expected.AvailableAtUtc, actual.AvailableAtUtc);
                    Assert.Equal(expected.Spec.Request!.Uri.AbsoluteUri, actual.Spec.Request!.Uri.AbsoluteUri);
                }
            }
        }
        finally
        {
            TryDeleteDir(tempDir);
        }
    }

    [Fact]
    public async Task ObjectStoreSegmentStore_TransientErrorNeverWipesCatalog_ConcurrentPublishersZeroLostUpdates_AndNoConditionalCreateFallback_WP06_02_WP06_12()
    {
        var objRoot = CreateTempDir("objseg-adv-local");
        var stage1 = CreateTempDir("objseg-adv-stage1");
        var stage2 = CreateTempDir("objseg-adv-stage2");
        var fallbackRoot = CreateTempDir("objseg-adv-fallback");
        var fallbackStage = CreateTempDir("objseg-adv-fallback-stage");
        try
        {
            var tenantId = new TenantId("tenant-wp06-02");
            var part = new PartitionId(4);

            // 1A. Two independent concurrent ObjectStoreSegmentStore instances over LocalFileSystemObjectStore -> ZERO lost updates!
            var localObjStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-concurrent-pool",
                RootDirectory = objRoot,
                MinFreeDiskBytes = 1024,
                FlushToDisk = true,
            });
            using (var publisherA = new ObjectStoreSegmentStore(localObjStore, tenantId, stage1))
            using (var publisherB = new ObjectStoreSegmentStore(localObjStore, tenantId, stage2))
            {
                var tasksA = Enumerable.Range(0, 8).Select(async i =>
                {
                    var id = $"pubA-seg-{i:D2}";
                    await publisherA.AppendAsync(part, id, Encoding.UTF8.GetBytes($"payload-A-{i}"));
                    var m = await publisherA.SealAsync(part, id);
                    await publisherA.PublishManifestAsync(m);
                });
                var tasksB = Enumerable.Range(0, 8).Select(async i =>
                {
                    var id = $"pubB-seg-{i:D2}";
                    await publisherB.AppendAsync(part, id, Encoding.UTF8.GetBytes($"payload-B-{i}"));
                    var m = await publisherB.SealAsync(part, id);
                    await publisherB.PublishManifestAsync(m);
                });
                await Task.WhenAll(tasksA.Concat(tasksB));
            }

            using (var verifier = new ObjectStoreSegmentStore(localObjStore, tenantId, stage1))
            {
                var recovered = await verifier.RecoverManifestsAsync(part);
                Assert.Equal(16, recovered.Count);
            }

            // 1B. Two independent concurrent ObjectStoreSegmentStore instances over real loopback Kestrel SigV4 S3 -> ZERO lost updates!
            await using (var s3Server = await StorageAndAssetContractTests.LoopbackS3WireServer.StartAsync())
            using (var s3Store = new S3ObjectStore(new S3ObjectStoreOptions
            {
                StoreId = "s3-concurrent-pool",
                ServiceUrl = s3Server.BaseAddress.AbsoluteUri.TrimEnd('/'),
                BucketName = "crawler-v7-concurrent-seg",
                Region = "us-east-1",
                AccessKeyId = "AKIAV7CONC",
                SecretAccessKey = "super-secret-s3-conc-key",
                ForcePathStyle = true,
                Profile = S3ProviderProfile.Means,
                DurabilityClass = StorageDurabilityClass.ObjectStandard,
                EnableConditionalCreate = true,
                MaxRetries = 0,
            }))
            using (var s3PubA = new ObjectStoreSegmentStore(s3Store, tenantId, stage1))
            using (var s3PubB = new ObjectStoreSegmentStore(s3Store, tenantId, stage2))
            {
                var s3Tasks = Enumerable.Range(0, 4).Select(async i =>
                {
                    var idA = $"s3-pubA-{i}";
                    await s3PubA.AppendAsync(part, idA, Encoding.UTF8.GetBytes($"s3-A-{i}"));
                    await s3PubA.PublishManifestAsync(await s3PubA.SealAsync(part, idA));
                }).Concat(Enumerable.Range(0, 4).Select(async i =>
                {
                    var idB = $"s3-pubB-{i}";
                    await s3PubB.AppendAsync(part, idB, Encoding.UTF8.GetBytes($"s3-B-{i}"));
                    await s3PubB.PublishManifestAsync(await s3PubB.SealAsync(part, idB));
                }));
                await Task.WhenAll(s3Tasks);

                var s3Recovered = await s3PubA.RecoverManifestsAsync(part);
                Assert.Equal(8, s3Recovered.Count);
            }

            // 2. Non-listing fallback IObjectStore: transient 503/Throttled MUST propagate and NEVER wipe manifest-catalog.json!
            // Also strips ObjectStoreCapabilities.ConditionalCreate to prove capability-aware SealAsync fallback (WP06-12)!
            var fallbackBacking = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "fallback-no-list-no-cond",
                RootDirectory = fallbackRoot,
                MinFreeDiskBytes = 1024,
            });
            var faultWrapper = new FaultyNonListingObjectStoreWrapper(
                fallbackBacking,
                stripConditionalCreate: true);

            using var fallbackSegStore = new ObjectStoreSegmentStore(faultWrapper, tenantId, fallbackStage);
            await fallbackSegStore.AppendAsync(part, "seg-keep-1", Encoding.UTF8.GetBytes("keep-one"));
            var m1 = await fallbackSegStore.SealAsync(part, "seg-keep-1");
            await fallbackSegStore.PublishManifestAsync(m1);

            await fallbackSegStore.AppendAsync(part, "seg-keep-2", Encoding.UTF8.GetBytes("keep-two"));
            var m2 = await fallbackSegStore.SealAsync(part, "seg-keep-2");
            await fallbackSegStore.PublishManifestAsync(m2);

            // Capability-aware fallback (WP06-12): conflicting content on existing segment rejected with AlreadyExists!
            await fallbackSegStore.AppendAsync(part, "seg-keep-1", Encoding.UTF8.GetBytes("DIFFERENT-CONTENT"));
            var conflictEx = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await fallbackSegStore.SealAsync(part, "seg-keep-1"));
            Assert.Equal(ObjectStoreErrorKind.AlreadyExists, conflictEx.ErrorKind);

            // Inject transient Throttled fault on catalog reads!
            await fallbackSegStore.AppendAsync(part, "seg-during-503", Encoding.UTF8.GetBytes("during-outage"));
            var m3 = await fallbackSegStore.SealAsync(part, "seg-during-503");

            faultWrapper.InjectTransientOnCatalogRead = true;
            var pubEx = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await fallbackSegStore.PublishManifestAsync(m3));
            Assert.Equal(ObjectStoreErrorKind.Throttled, pubEx.ErrorKind);

            var recEx = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                await fallbackSegStore.RecoverManifestsAsync(part));
            Assert.Equal(ObjectStoreErrorKind.Throttled, recEx.ErrorKind);

            // Clear transient fault: BOTH original segments MUST still be intact (catalog NEVER wiped!)
            faultWrapper.InjectTransientOnCatalogRead = false;
            var afterOutage = await fallbackSegStore.RecoverManifestsAsync(part);
            Assert.Equal(2, afterOutage.Count);
            Assert.Contains(afterOutage, static m => m.SegmentId == "seg-keep-1");
            Assert.Contains(afterOutage, static m => m.SegmentId == "seg-keep-2");
        }
        finally
        {
            TryDeleteDir(objRoot);
            TryDeleteDir(stage1);
            TryDeleteDir(stage2);
            TryDeleteDir(fallbackRoot);
            TryDeleteDir(fallbackStage);
        }
    }

    [Fact]
    public async Task LocalSegmentStore_IdempotentSealRetry_AndCorruptManifestMissingSha256DoesNotCrashRecovery_WP06_10_WP06_11()
    {
        var rootDir = CreateTempDir("local-seg-idem-corrupt");
        try
        {
            using var store = new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                StoreId = "local-idem-test",
                RootDirectory = rootDir,
                MinFreeDiskBytes = 1024,
            });
            var part = new PartitionId(2);

            // 1. Idempotent SealAsync retry after staging file moved to sealed (WP06-11).
            await store.AppendAsync(part, "seg-idem-1", Encoding.UTF8.GetBytes("immutable-payload-12345"));
            var sealed1 = await store.SealAsync(part, "seg-idem-1");
            var sealed2 = await store.SealAsync(part, "seg-idem-1");
            Assert.Equal(sealed1.Sha256Hex, sealed2.Sha256Hex);
            Assert.Equal(sealed1.TotalBytes, sealed2.TotalBytes);
            await store.PublishManifestAsync(sealed1);

            // 2. Corrupt manifest JSON with missing/null sha256Hex MUST NOT throw NullReferenceException or block healthy recovery (WP06-10)!
            var corruptManifestPath = store.GetManifestPath(part, "seg-corrupt-null-sha");
            Directory.CreateDirectory(Path.GetDirectoryName(corruptManifestPath)!);
            await File.WriteAllTextAsync(
                corruptManifestPath,
                """{"segmentId":"seg-corrupt-null-sha","partitionId":{"value":2},"formatVersion":1,"recordCount":1,"totalBytes":10,"sha256Hex":null,"generation":1}""");

            var recovered = await store.RecoverManifestsAsync(part);
            var onlyHealthy = Assert.Single(recovered);
            Assert.Equal("seg-idem-1", onlyHealthy.SegmentId);
        }
        finally
        {
            TryDeleteDir(rootDir);
        }
    }

    [Fact]
    public async Task SqliteTaskBlockStore_DeferDuePastDeadlineClamps_CancelRunReconcilesUnexpanded_AndRejectsOverrideOnCancelledRun_WP06_03_04_10()
    {
        var tempDir = CreateTempDir("sqlite-wp06-adv");
        var segDir = Path.Combine(tempDir, "segments");
        var dbPath = Path.Combine(tempDir, "wp06-adv.db");
        try
        {
            var tenantId = new TenantId("tenant-sqlite-adv");
            var spiderId = new SpiderId("sp-adv");
            var pkg = new PackageVersionKey("pkg-adv", "1.0.0", "sha256:adv");
            var part = new PartitionId(0);
            var baseDue = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
            var deadline = baseDue.AddHours(1);
            var pastDeadline = baseDue.AddHours(6);

            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = segDir, MinFreeDiskBytes = 1024 });
            using var frontier = new SqliteFrontierStore(SqlitePersistenceOptions.FromDatabasePath(dbPath));
            await frontier.MigrateAsync();
            var blockStore = frontier.CreateTaskBlockStore();

            // Run 1: DeferDue past DeadlineUtc clamps identically for cold AND already-expanded ordinals + pre-expansion Cancel counted in progress.Cancelled!
            var run1 = await frontier.CreateRunAsync(new CreateRunRequest(tenantId, new SolutionId("sol"), spiderId, pkg, "idem-adv-1"));
            var specs = Enumerable.Range(0, 3).Select(i => new TaskSpec(
                TaskKind.HandlerRequest, spiderId, pkg.ContentHash, handlerId: "H",
                request: new RequestSpec("GET", new Uri($"https://adv.example.test/item/{i}"), "src-adv"),
                businessKey: $"adv:{i}", sourceId: "src-adv", priority: PriorityClass.Normal,
                dueAtUtc: baseDue, deadlineUtc: deadline, dedupPolicy: DedupPolicy.StrictWithinScope)).ToArray();
            var sealedPacked = await PackedSpecBlockCodec.WriteSegmentAsync(segStore, part, "seg-adv-1", tenantId, run1.RunId.Value, specs);
            var now = DateTimeOffset.UtcNow;
            await blockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
                "blk-adv-1", run1.RunId, tenantId, part, "src-adv", TaskStorageLayout.PackedSpecBlock,
                sealedPacked.Manifest.SegmentId, segStore.StoreId, 1, 3, 0, PriorityClass.Normal, baseDue,
                sealedPacked.Manifest.Sha256Hex, sealedPacked.SchemaHash, TaskBlockStatus.Sealed, now, now));

            // Apply DeferDue > DeadlineUtc on cold ordinal 1, and Cancel on cold ordinal 2!
            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride("blk-adv-1", tenantId, 1, BlockOrdinalOverrideKind.DeferDue, null, pastDeadline, 1, now));
            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride("blk-adv-1", tenantId, 2, BlockOrdinalOverrideKind.Cancel, null, null, 1, now));

            var reader = await ColdSegmentReader.OpenAsync(segStore, sealedPacked.Manifest);
            var decoder = new BlockTaskDecoder(reader, tenantId, run1.RunId.Value);
            var allDecoded = await decoder.DecodeRangeAsync(0, 3);
            var expRes = await blockStore.ExpandBlockBatchAsync(tenantId, "blk-adv-1", 1, 0, allDecoded);
            Assert.Equal(2, expRes.MaterializedTaskIds.Count);
            Assert.Equal(1, expRes.SkippedCancelledCount);

            // Apply DeferDue > DeadlineUtc on ALREADY-EXPANDED ordinal 0!
            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride("blk-adv-1", tenantId, 0, BlockOrdinalOverrideKind.DeferDue, null, pastDeadline, 1, now));

            var tasks = await frontier.QueryTasksAsync(new TaskQueryFilter(run1.RunId, Limit: 20));
            Assert.Equal(2, tasks.Count);
            Assert.All(tasks, t =>
            {
                Assert.Equal(deadline, t.AvailableAtUtc);
                Assert.Equal(deadline, t.Spec.DueAtUtc);
            });

            // Progress MUST count pre-expansion skipped cancel in Cancelled!
            var p1 = await frontier.GetProgressAsync(run1.RunId);
            Assert.Equal(0, p1.Unexpanded);
            Assert.Equal(1, p1.Cancelled);

            // Run 2: CancelRunAsync with unexpanded block transitions block -> Cancelled, reconciles Unexpanded -> 0, excludes from ListExpandableBlocksAsync, rejects overrides!
            var run2 = await frontier.CreateRunAsync(new CreateRunRequest(tenantId, new SolutionId("sol"), spiderId, pkg, "idem-adv-2"));
            await blockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
                "blk-adv-cancel", run2.RunId, tenantId, part, "src-adv", TaskStorageLayout.PackedSpecBlock,
                sealedPacked.Manifest.SegmentId, segStore.StoreId, 1, 30, 0, PriorityClass.Normal, baseDue,
                sealedPacked.Manifest.Sha256Hex, sealedPacked.SchemaHash, TaskBlockStatus.Sealed, now, now));

            Assert.Single(await blockStore.ListExpandableBlocksAsync(run2.RunId));
            await frontier.CancelRunAsync(run2.RunId, run2.Revision);

            var p2 = await frontier.GetProgressAsync(run2.RunId);
            Assert.Equal(0, p2.Unexpanded);
            Assert.Equal(30, p2.Cancelled);
            Assert.Empty(await blockStore.ListExpandableBlocksAsync(run2.RunId));
            var blk2 = await blockStore.GetBlockAsync(tenantId, "blk-adv-cancel");
            Assert.Equal(TaskBlockStatus.Cancelled, blk2!.Status);

            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await blockStore.ApplyOrdinalOverrideAsync(
                    new BlockOrdinalOverride("blk-adv-cancel", tenantId, 0, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.High, null, 1, now)));
        }
        finally
        {
            TryDeleteDir(tempDir);
        }
    }

    private sealed class FaultyNonListingObjectStoreWrapper(IObjectStore inner, bool stripConditionalCreate) : IObjectStore
    {
        public bool InjectTransientOnCatalogRead { get; set; }

        public string StoreId => inner.StoreId;
        public ObjectStoreCapabilities Capabilities => stripConditionalCreate
            ? inner.Capabilities & ~ObjectStoreCapabilities.ConditionalCreate
            : inner.Capabilities;
        public StorageDurabilityClass DurabilityClass => inner.DurabilityClass;

        public ValueTask<ObjectWriteReceipt> PutAsync(ObjectKey key, Stream content, ObjectWriteOptions? options = null, CancellationToken ct = default) =>
            inner.PutAsync(key, content, options, ct);

        public ValueTask<Stream> GetRangeAsync(ObjectKey key, long offset = 0, long? length = null, CancellationToken ct = default)
        {
            if (InjectTransientOnCatalogRead && key.Key.EndsWith("manifest-catalog.json", StringComparison.Ordinal))
            {
                throw new ObjectStoreException(ObjectStoreErrorKind.Throttled, "Simulated 503 transient outage on catalog GET", statusCode: 503);
            }

            return inner.GetRangeAsync(key, offset, length, ct);
        }

        public ValueTask<ObjectMetadata?> HeadAsync(ObjectKey key, CancellationToken ct = default)
        {
            if (InjectTransientOnCatalogRead && key.Key.EndsWith("manifest-catalog.json", StringComparison.Ordinal))
            {
                throw new ObjectStoreException(ObjectStoreErrorKind.Throttled, "Simulated 503 transient outage on catalog HEAD", statusCode: 503);
            }

            return inner.HeadAsync(key, ct);
        }

        public ValueTask<bool> DeleteAsync(ObjectKey key, CancellationToken ct = default) => inner.DeleteAsync(key, ct);
        public ValueTask<MultipartUploadSession> BeginMultipartAsync(ObjectKey key, string? contentType = null, CancellationToken ct = default) => inner.BeginMultipartAsync(key, contentType, ct);
        public ValueTask<UploadedPartInfo> UploadPartAsync(MultipartUploadSession session, int partNumber, Stream content, long? expectedLength = null, CancellationToken ct = default) => inner.UploadPartAsync(session, partNumber, content, expectedLength, ct);
        public ValueTask<ObjectWriteReceipt> CompleteMultipartAsync(MultipartUploadSession session, IReadOnlyList<UploadedPartInfo> parts, CancellationToken ct = default) => inner.CompleteMultipartAsync(session, parts, ct);
        public ValueTask AbortMultipartAsync(MultipartUploadSession session, CancellationToken ct = default) => inner.AbortMultipartAsync(session, ct);
        public ValueTask<IReadOnlyList<StagedObjectInfo>> ListStagingOrphansAsync(DateTimeOffset olderThanUtc, int limit = 100, CancellationToken ct = default) => inner.ListStagingOrphansAsync(olderThanUtc, limit, ct);
    }

    private static async Task RunSharedSegmentStoreContractAsync<TStore>(Func<TStore> createStore)
        where TStore : ISegmentStore, ISegmentReclaimer, IDisposable
    {
        var part = new PartitionId(3);
        var chunk1 = Encoding.UTF8.GetBytes("segment-chunk-alpha-0123456789|");
        var chunk2 = Encoding.UTF8.GetBytes("segment-chunk-beta-ABCDEFGHIJ|");
        var chunk3 = Encoding.UTF8.GetBytes("segment-chunk-gamma-9876543210");
        var fullPayload = chunk1.Concat(chunk2).Concat(chunk3).ToArray();

        SegmentManifest publishedManifest;
        SegmentManifest coldSegManifest;

        using (var store = createStore())
        {
            // 1. Unsealed staging segment MUST NOT appear in RecoverManifestsAsync!
            var orphanOff = await store.AppendAsync(part, "orphan-unsealed", Encoding.UTF8.GetBytes("half-written"));
            Assert.Equal(0L, orphanOff);
            Assert.Empty(await store.RecoverManifestsAsync(part));

            // 2. Append 3 chunks, verify exact offsets, then SealAsync.
            var o1 = await store.AppendAsync(part, "seg-raw-1", chunk1);
            var o2 = await store.AppendAsync(part, "seg-raw-1", chunk2);
            var o3 = await store.AppendAsync(part, "seg-raw-1", chunk3);
            Assert.Equal(0L, o1);
            Assert.Equal(chunk1.Length, o2);
            Assert.Equal(chunk1.Length + chunk2.Length, o3);

            var sealedManifest = await store.SealAsync(part, "seg-raw-1");
            Assert.Equal("seg-raw-1", sealedManifest.SegmentId);
            Assert.Equal(part, sealedManifest.PartitionId);
            Assert.Equal(3L, sealedManifest.RecordCount);
            Assert.Equal(fullPayload.LongLength, sealedManifest.TotalBytes);
            Assert.Equal(64, sealedManifest.Sha256Hex.Length);

            // Sealed but NOT published yet -> RecoverManifestsAsync MUST still be empty!
            Assert.Empty(await store.RecoverManifestsAsync(part));

            // 3. Verified random range reads (start, middle, end, 1-byte, 0-length, out-of-bounds).
            var sliceStart = await store.ReadRangeAsync(sealedManifest, 0, chunk1.Length);
            var sliceMid = await store.ReadRangeAsync(sealedManifest, chunk1.Length, chunk2.Length);
            var sliceEnd = await store.ReadRangeAsync(sealedManifest, chunk1.Length + chunk2.Length, chunk3.Length);
            var sliceSingleByte = await store.ReadRangeAsync(sealedManifest, 5, 1);
            var sliceEmpty = await store.ReadRangeAsync(sealedManifest, 5, 0);

            Assert.Equal(chunk1, sliceStart.ToArray());
            Assert.Equal(chunk2, sliceMid.ToArray());
            Assert.Equal(chunk3, sliceEnd.ToArray());
            Assert.Equal(fullPayload[5], sliceSingleByte.Span[0]);
            Assert.Equal(0, sliceEmpty.Length);

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await store.ReadRangeAsync(sealedManifest, sealedManifest.TotalBytes - 1, 5));

            // 4. PublishManifestAsync commits durability!
            await store.PublishManifestAsync(sealedManifest);
            publishedManifest = sealedManifest;

            // 5. Full ColdSegmentWriter -> ColdSegmentReader round-trip on this backend!
            using var coldWriter = new ColdSegmentWriter(
                store,
                part,
                "seg-cold-format",
                TaskStorageLayout.PackedSpecBlock,
                "schema-contract",
                options: new ColdSegmentWriterOptions
                {
                    PageSizeBytes = ColdSegmentFormat.MinPageSizeBytes,
                    Codec = ColdSegmentCodec.Brotli,
                    IncludeColdFilter = true,
                });

            for (var i = 0; i < 25; i++)
            {
                var rec = Encoding.UTF8.GetBytes($"contract-record-{i:D4}-payload");
                await coldWriter.AppendRecordAsync(rec, BinaryFuseFilter.HashKey(rec));
            }

            coldSegManifest = await coldWriter.CompleteAndSealAsync(publishManifest: true);
        }

        // Reopen brand-new store instance to prove crash/restart recovery honesty!
        using (var reopened = createStore())
        {
            var recovered = await reopened.RecoverManifestsAsync(part);
            Assert.Equal(2, recovered.Count);
            Assert.Contains(recovered, m => m.SegmentId == "seg-raw-1" && m.Sha256Hex == publishedManifest.Sha256Hex);
            Assert.Contains(recovered, m => m.SegmentId == "seg-cold-format" && m.Sha256Hex == coldSegManifest.Sha256Hex);
            Assert.DoesNotContain(recovered, static m => m.SegmentId == "orphan-unsealed");

            var coldReader = await ColdSegmentReader.OpenAsync(reopened, coldSegManifest);
            await coldReader.VerifyIntegrityAsync(verifyAllPages: true);
            var rec17 = await coldReader.ReadRecordAsync(17);
            Assert.Equal("contract-record-0017-payload", Encoding.UTF8.GetString(rec17.Span));

            // Reclaim one segment and confirm RecoverManifestsAsync reflects deletion cleanly!
            Assert.True(await reopened.DeleteSealedSegmentAsync(publishedManifest));
            var afterDelete = await reopened.RecoverManifestsAsync(part);
            Assert.Single(afterDelete);
            Assert.Equal("seg-cold-format", afterDelete[0].SegmentId);
        }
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

    private static void CreateDirectoryReparsePoint(string linkPath, string targetDir)
    {
        if (OperatingSystem.IsWindows())
        {
            using var proc = Process.Start(new ProcessStartInfo
            {
                FileName = Environment.GetEnvironmentVariable("ComSpec") ?? "cmd.exe",
                Arguments = $"/d /c mklink /J \"{linkPath}\" \"{targetDir}\"",
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            })!;
            proc.WaitForExit();
            if (proc.ExitCode != 0)
            {
                throw new InvalidOperationException($"mklink /J failed: {proc.StandardError.ReadToEnd()}");
            }
        }
        else
        {
            Directory.CreateSymbolicLink(linkPath, targetDir);
        }
    }
}
