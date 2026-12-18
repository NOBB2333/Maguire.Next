using System.Collections.Concurrent;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.ColdStorage;
using Crawler.Persistence.PostgreSql;
using Crawler.Storage.Local;
using Xunit;

namespace Crawler.Tests.Integration;

[Collection(PostgresIntegrationCollection.Name)]
public sealed class ColdStorageAndExpansionIntegrationTests(PostgresContainerFixture fixture)
{
    private readonly PostgresContainerFixture _fixture = fixture;

    [Fact]
    public async Task W14_Postgres16_FourLayouts_520RandomSkuTasksWithDuplicates_100PercentGoldenEquivalence()
    {
        var tempSegDir = Path.Combine(Path.GetTempPath(), $"crawler-w14-pg-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempSegDir);
        try
        {
            var pgOpts = new PostgresPersistenceOptions
            {
                ConnectionString = _fixture.ConnectionString,
                BulkCopyThreshold = 64, // Exercise real Npgsql binary COPY path during expansion!
            };

            await using var frontier = new PostgresFrontierStore(pgOpts);
            await frontier.MigrateAsync();
            // Confirm V005 idempotency.
            Assert.Empty(await frontier.MigrateAsync());

            var blockStore = frontier.CreateTaskBlockStore();
            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                StoreId = "local-w14-pg",
                RootDirectory = tempSegDir,
                MinFreeDiskBytes = 1024,
            });

            var tenantId = new TenantId("tenant-w14-pg");
            var solutionId = new SolutionId("sol-w14");
            var spiderId = new SpiderId("sku-spider");
            var pkg = new PackageVersionKey("pkg-sku", "1.0.0", "sha256:sku-v1");
            var partition = new PartitionId(0);
            var baseDue = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
            var suffix = Guid.NewGuid().ToString("N")[..8];

            // Generate 500 unique random 64-bit SKUs + 20 intentional duplicate SKUs = 520 total tasks!
            const int uniqueSkuCount = 500;
            const int duplicateCount = 20;
            var rng = new Random(20260614);
            var seenSkus = new HashSet<long>(uniqueSkuCount);
            var skuSequence = new List<long>(uniqueSkuCount + duplicateCount);
            while (skuSequence.Count < uniqueSkuCount)
            {
                var sku = 1_000_000_000L + rng.NextInt64(0, 8_999_999_999L);
                if (seenSkus.Add(sku))
                {
                    skuSequence.Add(sku);
                }
            }

            for (var d = 0; d < duplicateCount; d++)
            {
                skuSequence.Add(skuSequence[d * 17 % uniqueSkuCount]);
            }

            var sharedHeaders = new KeyValuePair<string, string>[]
            {
                new("Accept", "application/json"),
                new("X-Crawler-Case", "W14"),
            };

            TaskSpec BuildSkuSpec(long sku)
            {
                var req = new RequestSpec(
                    "GET",
                    new Uri($"https://catalog.example.test/v1/items/{sku}?currency=USD&region=us"),
                    "src-catalog",
                    headers: sharedHeaders);
                return new TaskSpec(
                    TaskKind.HandlerRequest,
                    spiderId: spiderId,
                    spiderVersionHash: pkg.ContentHash,
                    handlerId: "ParseSkuDetailAsync",
                    request: req,
                    businessKey: $"sku:{sku}",
                    sourceId: "src-catalog",
                    priority: PriorityClass.Normal,
                    dueAtUtc: baseDue,
                    dedupPolicy: DedupPolicy.StrictWithinScope);
            }

            // 1. Golden Baseline: ExplicitTask Run
            var explicitRun = await frontier.CreateRunAsync(
                new CreateRunRequest(tenantId, solutionId, spiderId, pkg, $"idem-w14-explicit-{suffix}"));
            var explicitItems = skuSequence.Select(sku => new TaskSubmissionItem(BuildSkuSpec(sku))).ToArray();
            var explicitAck = await frontier.SubmitAsync(explicitRun.RunId, partition, explicitItems);
            Assert.Equal(uniqueSkuCount, explicitAck.Count(static r => r.Accepted));
            Assert.Equal(duplicateCount, explicitAck.Count(static r => r.IsDuplicate));

            // 2. TemplateBlock Run (520 random SKU parameter rows, expanded in batches of 75 -> hits Binary COPY!).
            var templateRun = await frontier.CreateRunAsync(
                new CreateRunRequest(tenantId, solutionId, spiderId, pkg, $"idem-w14-template-{suffix}"));
            var templateDef = new TemplateBlockDefinition(
                tenantId,
                "src-catalog",
                "GET",
                "https://catalog.example.test/v1/items/{sku}?currency=USD&region=us",
                ["sku"],
                handlerId: "ParseSkuDetailAsync",
                spiderId: spiderId,
                spiderVersionHash: pkg.ContentHash,
                headers: sharedHeaders,
                priority: PriorityClass.Normal,
                dueAtUtc: baseDue,
                dedupPolicy: DedupPolicy.StrictWithinScope,
                businessKeyTemplate: "sku:{sku}");
            var templateRows = skuSequence
                .Select(static sku => new TemplateParameterRow(TemplateParameterValue.FromInt64(sku)))
                .ToArray();
            var sealedTemplate = await TemplateBlockCodec.WriteSegmentAsync(
                segStore, partition, $"seg-w14-tpl-{suffix}", templateRun.RunId.Value, templateDef, templateRows);

            await RegisterAndExpandFullBlockAsync(
                frontier,
                blockStore,
                segStore,
                tenantId,
                templateRun.RunId,
                partition,
                $"blk-w14-tpl-{suffix}",
                "src-catalog",
                baseDue,
                sealedTemplate,
                batchSize: 75);

            // 3. PackedSpecBlock Run (520 full TaskSpecs packed with Brotli, expanded in batches of 75).
            var packedRun = await frontier.CreateRunAsync(
                new CreateRunRequest(tenantId, solutionId, spiderId, pkg, $"idem-w14-packed-{suffix}"));
            var packedSpecs = skuSequence.Select(BuildSkuSpec).ToArray();
            var sealedPacked = await PackedSpecBlockCodec.WriteSegmentAsync(
                segStore, partition, $"seg-w14-packed-{suffix}", tenantId, packedRun.RunId.Value, packedSpecs);

            await RegisterAndExpandFullBlockAsync(
                frontier,
                blockStore,
                segStore,
                tenantId,
                packedRun.RunId,
                partition,
                $"blk-w14-packed-{suffix}",
                "src-catalog",
                baseDue,
                sealedPacked,
                batchSize: 75);

            // Compare TemplateBlock & PackedSpecBlock 100% against ExplicitTask Golden Set!
            var goldenTasks = await QueryAllRunTasksAsync(frontier, explicitRun.RunId);
            var templateTasks = await QueryAllRunTasksAsync(frontier, templateRun.RunId);
            var packedTasks = await QueryAllRunTasksAsync(frontier, packedRun.RunId);

            Assert.Equal(uniqueSkuCount, goldenTasks.Count);
            AssertTaskSetsGoldenEquivalent(tenantId, goldenTasks, templateTasks);
            AssertTaskSetsGoldenEquivalent(tenantId, goldenTasks, packedTasks);

            var templateProgress = await frontier.GetProgressAsync(templateRun.RunId);
            var packedProgress = await frontier.GetProgressAsync(packedRun.RunId);
            Assert.Equal(uniqueSkuCount, templateProgress.Admitted);
            Assert.Equal(duplicateCount, templateProgress.Duplicate);
            Assert.Equal(0, templateProgress.Unexpanded);
            Assert.Equal(uniqueSkuCount, packedProgress.Admitted);
            Assert.Equal(duplicateCount, packedProgress.Duplicate);
            Assert.Equal(0, packedProgress.Unexpanded);

            // 4. RangeBlock Run: bounded deterministic range [200_000, 200_998] step 2 (500 SKUs) vs ExplicitTask golden set!
            var rangeExplicitRun = await frontier.CreateRunAsync(
                new CreateRunRequest(tenantId, solutionId, spiderId, pkg, $"idem-w14-range-exp-{suffix}"));
            var rangeRun = await frontier.CreateRunAsync(
                new CreateRunRequest(tenantId, solutionId, spiderId, pkg, $"idem-w14-range-blk-{suffix}"));

            var rangeExplicitItems = Enumerable.Range(0, 500)
                .Select(i => new TaskSubmissionItem(BuildSkuSpec(200_000L + (i * 2L))))
                .ToArray();
            var rangeExpAck = await frontier.SubmitAsync(rangeExplicitRun.RunId, partition, rangeExplicitItems);
            Assert.All(rangeExpAck, static r => Assert.True(r.Accepted));

            var rangeDef = new RangeBlockDefinition(200_000L, 200_998L, step: 2L, snapshotVersion: "snap-w14-v1", templateDef);
            var sealedRange = await RangeBlockCodec.WriteSegmentAsync(
                segStore, partition, $"seg-w14-range-{suffix}", rangeRun.RunId.Value, rangeDef);

            // Verify RangeBlock physical storage is tiny (< 40 KiB including embedded filter for 500 SKUs!).
            Assert.True(sealedRange.Stats.PhysicalSegmentBytes < 40 * 1024);

            await RegisterAndExpandFullBlockAsync(
                frontier,
                blockStore,
                segStore,
                tenantId,
                rangeRun.RunId,
                partition,
                $"blk-w14-range-{suffix}",
                "src-catalog",
                baseDue,
                sealedRange,
                batchSize: 80);

            var rangeGoldenTasks = await QueryAllRunTasksAsync(frontier, rangeExplicitRun.RunId);
            var rangeActualTasks = await QueryAllRunTasksAsync(frontier, rangeRun.RunId);
            Assert.Equal(500, rangeGoldenTasks.Count);
            AssertTaskSetsGoldenEquivalent(tenantId, rangeGoldenTasks, rangeActualTasks);
        }
        finally
        {
            try
            {
                Directory.Delete(tempSegDir, recursive: true);
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }

    [Fact]
    public async Task R18_Postgres16_ConcurrentExpansionAndRandomOverrideCancelStorm_MatchesReferenceModel100Percent()
    {
        var tempSegDir = Path.Combine(Path.GetTempPath(), $"crawler-r18-pg-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempSegDir);
        try
        {
            var pgOpts = new PostgresPersistenceOptions
            {
                ConnectionString = _fixture.ConnectionString,
                BulkCopyThreshold = 32,
            };

            await using var frontier = new PostgresFrontierStore(pgOpts);
            await frontier.MigrateAsync();
            var blockStore = frontier.CreateTaskBlockStore();

            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                StoreId = "local-r18-pg",
                RootDirectory = tempSegDir,
                MinFreeDiskBytes = 1024,
            });

            var tenantId = new TenantId("tenant-r18-pg");
            var spiderId = new SpiderId("r18-spider");
            var pkg = new PackageVersionKey("pkg-r18", "1.0.0", "sha256:r18-v1");
            var partition = new PartitionId(0);
            var baseDue = new DateTimeOffset(
                (DateTimeOffset.UtcNow.AddHours(-4).UtcTicks / TimeSpan.TicksPerSecond) * TimeSpan.TicksPerSecond,
                TimeSpan.Zero);
            var suffix = Guid.NewGuid().ToString("N")[..8];

            var run = await frontier.CreateRunAsync(new CreateRunRequest(
                tenantId, new SolutionId("sol-r18"), spiderId, pkg, $"idem-r18-{suffix}"));

            const int totalOrdinals = 400;
            var templateDef = new TemplateBlockDefinition(
                tenantId,
                "src-r18",
                "GET",
                "https://r18.example.test/products/{sku}",
                ["sku"],
                handlerId: "ParseR18Async",
                spiderId: spiderId,
                spiderVersionHash: pkg.ContentHash,
                priority: PriorityClass.Normal,
                dueAtUtc: baseDue,
                dedupPolicy: DedupPolicy.StrictWithinScope,
                businessKeyTemplate: "r18-sku:{sku}");

            var rows = Enumerable.Range(0, totalOrdinals)
                .Select(i => new TemplateParameterRow(TemplateParameterValue.FromInt64(900_000L + i)))
                .ToArray();

            var sealedSeg = await TemplateBlockCodec.WriteSegmentAsync(
                segStore, partition, $"seg-r18-{suffix}", run.RunId.Value, templateDef, rows);

            var blockId = $"blk-r18-{suffix}";
            var now = DateTimeOffset.UtcNow;
            await blockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
                blockId,
                run.RunId,
                tenantId,
                partition,
                "src-r18",
                TaskStorageLayout.TemplateBlock,
                sealedSeg.Manifest.SegmentId,
                segStore.StoreId,
                Generation: 1,
                TotalOrdinals: totalOrdinals,
                CursorOrdinal: 0,
                PriorityClass: PriorityClass.Normal,
                DefaultDueAtUtc: baseDue,
                Sha256Hex: sealedSeg.Manifest.Sha256Hex,
                SchemaHash: sealedSeg.SchemaHash,
                Status: TaskBlockStatus.Sealed,
                CreatedAtUtc: now,
                UpdatedAtUtc: now));

            // Deterministic reference model: each ordinal receives a random combination of commuting field overrides
            // (Reprioritize + DeferDue) and/or sticky terminal Cancel, shuffled across 8 concurrent override workers!
            var rng = new Random(20260618);
            var expectedCancelled = new bool[totalOrdinals];
            var expectedPriority = new PriorityClass[totalOrdinals];
            var expectedDue = new DateTimeOffset[totalOrdinals];
            var overrideOps = new List<BlockOrdinalOverride>();

            for (var ord = 0; ord < totalOrdinals; ord++)
            {
                expectedPriority[ord] = PriorityClass.Normal;
                expectedDue[ord] = baseDue;

                var roll = rng.Next(100);
                if (roll < 20)
                {
                    // Pure Cancel
                    expectedCancelled[ord] = true;
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.Cancel, null, null, 1, now));
                }
                else if (roll < 45)
                {
                    // Reprioritize only
                    var p = (ord % 2 == 0) ? PriorityClass.High : PriorityClass.Realtime;
                    expectedPriority[ord] = p;
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.Reprioritize, p, null, 1, now));
                }
                else if (roll < 65)
                {
                    // DeferDue only
                    var d = baseDue.AddMinutes(10 + (ord % 50));
                    expectedDue[ord] = d;
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.DeferDue, null, d, 1, now));
                }
                else if (roll < 80)
                {
                    // BOTH Reprioritize AND DeferDue (commute on disjoint fields!)
                    var p = PriorityClass.Background;
                    var d = baseDue.AddMinutes(90 + (ord % 30));
                    expectedPriority[ord] = p;
                    expectedDue[ord] = d;
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.Reprioritize, p, null, 1, now));
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.DeferDue, null, d, 2, now));
                }
                else if (roll < 88)
                {
                    // Reprioritize + Cancel (sticky Cancel MUST dominate regardless of execution order!)
                    expectedCancelled[ord] = true;
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.Realtime, null, 1, now));
                    overrideOps.Add(new BlockOrdinalOverride(blockId, tenantId, ord, BlockOrdinalOverrideKind.Cancel, null, null, 2, now));
                }
            }

            // Shuffle override operations so already-expanded and cold ordinals are hit concurrently in random order!
            for (var i = overrideOps.Count - 1; i > 0; i--)
            {
                var j = rng.Next(i + 1);
                (overrideOps[i], overrideOps[j]) = (overrideOps[j], overrideOps[i]);
            }

            var overrideQueue = new ConcurrentQueue<BlockOrdinalOverride>(overrideOps);
            var segReader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest);
            var decoder = new BlockTaskDecoder(segReader, tenantId, run.RunId.Value);

            var skippedCancelledTotal = 0;
            var casRetries = 0;

            // Launch 3 concurrent expanders (racing optimistic generation CAS!) + 8 concurrent override workers!
            var expanderWorkers = Enumerable.Range(0, 3).Select(workerIdx => Task.Run(async () =>
            {
                var batchSize = workerIdx == 0 ? 17 : workerIdx == 1 ? 23 : 35;
                while (true)
                {
                    var cur = await blockStore.GetBlockAsync(tenantId, blockId);
                    Assert.NotNull(cur);
                    if (cur!.CursorOrdinal >= cur.TotalOrdinals)
                    {
                        break;
                    }

                    var take = (int)Math.Min(batchSize, cur.TotalOrdinals - cur.CursorOrdinal);
                    var batch = await decoder.DecodeRangeAsync(cur.CursorOrdinal, take);
                    try
                    {
                        var res = await blockStore.ExpandBlockBatchAsync(
                            tenantId, blockId, cur.Generation, cur.CursorOrdinal, batch);
                        Interlocked.Add(ref skippedCancelledTotal, res.SkippedCancelledCount);
                    }
                    catch (InvalidOperationException ex) when (
                        ex.Message.Contains("generation mismatch", StringComparison.OrdinalIgnoreCase) ||
                        ex.Message.Contains("cursor mismatch", StringComparison.OrdinalIgnoreCase))
                    {
                        Interlocked.Increment(ref casRetries);
                    }
                }
            })).ToArray();

            var overrideWorkers = Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
            {
                while (overrideQueue.TryDequeue(out var ov))
                {
                    await blockStore.ApplyOrdinalOverrideAsync(ov);
                }
            })).ToArray();

            await Task.WhenAll(expanderWorkers.Concat(overrideWorkers));

            // Verify final block state & progress counters.
            var finalBlock = await blockStore.GetBlockAsync(tenantId, blockId);
            Assert.NotNull(finalBlock);
            Assert.Equal(TaskBlockStatus.Completed, finalBlock!.Status);
            Assert.Equal(totalOrdinals, finalBlock.CursorOrdinal);

            var progress = await frontier.GetProgressAsync(run.RunId);
            Assert.Equal(0, progress.Unexpanded);
            Assert.Equal(totalOrdinals, progress.Discovered);
            Assert.Equal(0, progress.Duplicate);

            // Query EVERY materialized row in PostgreSQL 16 and compare 100% against the reference model!
            var allTasks = await QueryAllRunTasksAsync(frontier, run.RunId);
            var byBusinessKey = new Dictionary<string, TaskRecord>(StringComparer.Ordinal);
            foreach (var t in allTasks)
            {
                // ZERO duplicate tasks!
                Assert.True(byBusinessKey.TryAdd(t.Spec.BusinessKey!, t), $"Duplicate task found for {t.Spec.BusinessKey}.");
            }

            var expectedReadyCount = 0;
            var materializedCancelledCount = 0;
            for (var ord = 0; ord < totalOrdinals; ord++)
            {
                var bkey = $"r18-sku:{900_000L + ord}";
                if (expectedCancelled[ord])
                {
                    if (byBusinessKey.TryGetValue(bkey, out var cancelledTask))
                    {
                        // Cancelled AFTER expansion -> MUST be in terminal Cancelled state (NEVER Ready!).
                        Assert.Equal(TaskState.Cancelled, cancelledTask.State);
                        materializedCancelledCount++;
                    }
                }
                else
                {
                    expectedReadyCount++;
                    Assert.True(byBusinessKey.TryGetValue(bkey, out var readyTask), $"Missing non-cancelled task for ordinal {ord}.");
                    Assert.Equal(TaskState.Ready, readyTask!.State);
                    Assert.Equal(expectedPriority[ord], readyTask.Spec.Priority);
                    Assert.Equal(expectedDue[ord], readyTask.AvailableAtUtc);
                    Assert.Equal(expectedDue[ord], readyTask.Spec.DueAtUtc);
                }
            }

            Assert.Equal(expectedReadyCount, allTasks.Count(static t => t.State == TaskState.Ready));
            Assert.Equal(totalOrdinals, expectedReadyCount + materializedCancelledCount + skippedCancelledTotal);

            // WP06-04: Progress.Cancelled MUST equal materializedCancelled + skippedCancelled deterministically!
            Assert.Equal(materializedCancelledCount + skippedCancelledTotal, progress.Cancelled);
            Assert.True(progress.Cancelled > 0);

            // Complete all remaining Ready tasks and verify deterministic TryFinalizeRunAsync -> CompletedWithErrors!
            var workerId = new WorkerId($"w-r18-{suffix}");
            var completedReady = 0;
            while (completedReady < expectedReadyCount)
            {
                var claimed = await frontier.ClaimBatchAsync(run.RunId, partition, workerId, maxCount: 100, leaseDuration: TimeSpan.FromMinutes(1));
                if (claimed.Count == 0)
                {
                    break;
                }

                var commitItems = claimed.Select(c => new CommitBatchItem(
                    c.TaskId,
                    c.LeaseEpoch,
                    workerId,
                    TaskExecutionOutcome.Succeeded(CrawlEffects.Empty),
                    $"r18-done-{c.TaskId.Value}")).ToArray();
                var res = await frontier.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, claimed[0].RunRevision, commitItems));
                Assert.All(res, static r => Assert.Equal(CommitItemStatus.Accepted, r.Status));
                completedReady += claimed.Count;
            }

            Assert.Equal(expectedReadyCount, completedReady);
            await frontier.SealProducerAsync(run.RunId, "seed");
            var finalization = await frontier.TryFinalizeRunAsync(run.RunId);
            Assert.True(finalization.Finalized);
            Assert.Equal(RunState.CompletedWithErrors, finalization.ResultingState);
        }
        finally
        {
            try
            {
                Directory.Delete(tempSegDir, recursive: true);
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }

    [Fact]
    public async Task Postgres16_CancelLeasedTaskFencesWorker_StickyCancelPreservesReplayedTask_DeferPastDeadlineClamps_CancelRunReconcilesUnexpanded_AndTenantIsolation_WP06_03_04_10_13()
    {
        var tempSegDir = Path.Combine(Path.GetTempPath(), $"crawler-wp06-pg-adv-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempSegDir);
        try
        {
            var pgOpts = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
            await using var frontier = new PostgresFrontierStore(pgOpts);
            await frontier.MigrateAsync();
            var blockStore = frontier.CreateTaskBlockStore();

            using var segStore = new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                StoreId = "local-pg-adv",
                RootDirectory = tempSegDir,
                MinFreeDiskBytes = 1024,
            });

            var suffix = Guid.NewGuid().ToString("N")[..8];
            var tenantA = new TenantId($"tenant-pg-a-{suffix}");
            var tenantB = new TenantId($"tenant-pg-b-{suffix}");
            var spiderId = new SpiderId("pg-adv-spider");
            var pkg = new PackageVersionKey("pkg-pg-adv", "1.0.0", "sha256:pg-adv");
            var part = new PartitionId(0);
            var baseDue = new DateTimeOffset(
                (DateTimeOffset.UtcNow.AddHours(-2).UtcTicks / TimeSpan.TicksPerSecond) * TimeSpan.TicksPerSecond,
                TimeSpan.Zero);
            var deadline = baseDue.AddHours(1);
            var pastDeadline = deadline.AddHours(10);
            var now = DateTimeOffset.UtcNow;

            var run = await frontier.CreateRunAsync(new CreateRunRequest(
                tenantA, new SolutionId("sol-adv"), spiderId, pkg, $"idem-pg-adv-{suffix}"));

            var specs = Enumerable.Range(0, 4).Select(i => new TaskSpec(
                TaskKind.HandlerRequest, spiderId, pkg.ContentHash, handlerId: "H",
                request: new RequestSpec("GET", new Uri($"https://pgadv.example.test/{suffix}/{i}"), "src-pg-adv"),
                businessKey: $"pgadv:{suffix}:{i}", sourceId: "src-pg-adv", priority: PriorityClass.Normal,
                dueAtUtc: baseDue, deadlineUtc: deadline, dedupPolicy: DedupPolicy.StrictWithinScope)).ToArray();

            var sealedSeg = await PackedSpecBlockCodec.WriteSegmentAsync(
                segStore, part, $"seg-pg-adv-{suffix}", tenantA, run.RunId.Value, specs);
            var blockId = $"blk-pg-adv-{suffix}";
            await blockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
                blockId, run.RunId, tenantA, part, "src-pg-adv", TaskStorageLayout.PackedSpecBlock,
                sealedSeg.Manifest.SegmentId, segStore.StoreId, 1, 4, 0, PriorityClass.Normal, baseDue,
                sealedSeg.Manifest.Sha256Hex, sealedSeg.SchemaHash, TaskBlockStatus.Sealed, now, now));

            var reader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest);
            var decoder = new BlockTaskDecoder(reader, tenantA, run.RunId.Value);

            // Expand first 3 ordinals [0, 1, 2]; keep ordinal 3 cold!
            var batch0 = await decoder.DecodeRangeAsync(0, 3);
            var exp0 = await blockStore.ExpandBlockBatchAsync(tenantA, blockId, expectedGeneration: 1, fromOrdinal: 0, batch0);
            Assert.Equal(3, exp0.MaterializedTaskIds.Count);
            var taskId0 = exp0.MaterializedTaskIds[0];
            var taskId1 = exp0.MaterializedTaskIds[1];
            var taskId2 = exp0.MaterializedTaskIds[2];

            // 1. Claim tasks 0 & 1 -> Cancel override on actively Leased task 0 fences worker & closes runtime.attempt!
            var worker1 = new WorkerId($"w-pg-adv-{suffix}");
            var claimed = await frontier.ClaimBatchAsync(run.RunId, part, worker1, maxCount: 2, leaseDuration: TimeSpan.FromMinutes(2));
            Assert.Equal(2, claimed.Count);
            var claim0 = Assert.Single(claimed, c => c.TaskId == taskId0);
            var claim1 = Assert.Single(claimed, c => c.TaskId == taskId1);

            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride(blockId, tenantA, 0, BlockOrdinalOverrideKind.Cancel, null, null, 1, now));

            var cancelledTask0 = await frontier.GetTaskAsync(taskId0);
            Assert.Equal(TaskState.Cancelled, cancelledTask0!.State);
            Assert.Equal(claim0.LeaseEpoch.Value + 1, cancelledTask0.LeaseEpoch);

            var attempts0 = await frontier.QueryAttemptsAsync(taskId0);
            var attempt0 = Assert.Single(attempts0);
            Assert.Equal(TaskState.Cancelled, attempt0.ResultingState);
            Assert.Equal(ErrorCategory.Cancelled, attempt0.ErrorCategory);
            Assert.NotNull(attempt0.CompletedAtUtc);

            // Stale worker commit on cancelled task 0 MUST be FencedRejected!
            var staleCommit = await frontier.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                part,
                claim0.RunRevision,
                [new CommitBatchItem(claim0.TaskId, claim0.LeaseEpoch, worker1, TaskExecutionOutcome.Succeeded(CrawlEffects.Empty), $"stale-{suffix}")]));
            Assert.Equal(CommitItemStatus.FencedRejected, Assert.Single(staleCommit).Status);

            // 2. Complete task 1 (Succeeded) -> subsequent Cancel override leaves terminal Succeeded untouched!
            var okCommit = await frontier.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                part,
                claim1.RunRevision,
                [new CommitBatchItem(claim1.TaskId, claim1.LeaseEpoch, worker1, TaskExecutionOutcome.Succeeded(CrawlEffects.Empty), $"ok1-{suffix}")]));
            Assert.Equal(CommitItemStatus.Accepted, Assert.Single(okCommit).Status);

            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride(blockId, tenantA, 1, BlockOrdinalOverrideKind.Cancel, null, null, 1, now));
            Assert.Equal(TaskState.Succeeded, (await frontier.GetTaskAsync(taskId1))!.State);

            // 3. Replay cancelled task 0 -> subsequent Reprioritize on ordinal 0 (sticky Cancel in block_override)
            // MUST NOT silently re-cancel the replayed task (WP06-13)!
            var replayRes = await frontier.ReplayTaskAsync(taskId0, additionalAttempts: 1, auditReason: "operator-replay-wp06-13");
            Assert.True(replayRes.Replayed);
            Assert.Equal(TaskState.Ready, (await frontier.GetTaskAsync(taskId0))!.State);

            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride(blockId, tenantA, 0, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.High, null, 2, now));
            Assert.Equal(TaskState.Ready, (await frontier.GetTaskAsync(taskId0))!.State);

            // 4. DeferDue past DeadlineUtc clamps identically on materialized ordinal 2 AND cold ordinal 3 (WP06-03)!
            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride(blockId, tenantA, 2, BlockOrdinalOverrideKind.DeferDue, null, pastDeadline, 1, now));
            await blockStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride(blockId, tenantA, 3, BlockOrdinalOverrideKind.DeferDue, null, pastDeadline, 1, now));

            var batch1 = await decoder.DecodeRangeAsync(3, 1);
            var exp1 = await blockStore.ExpandBlockBatchAsync(tenantA, blockId, expectedGeneration: exp0.NewGeneration, fromOrdinal: 3, batch1);
            var taskId3 = Assert.Single(exp1.MaterializedTaskIds);

            var task2 = await frontier.GetTaskAsync(taskId2);
            var task3 = await frontier.GetTaskAsync(taskId3);
            Assert.Equal(deadline, task2!.AvailableAtUtc);
            Assert.Equal(deadline, task2.Spec.DueAtUtc);
            Assert.Equal(deadline, task3!.AvailableAtUtc);
            Assert.Equal(deadline, task3.Spec.DueAtUtc);

            // 5. Cross-tenant rejection & ColdSegmentManifestRecord tenant filtering (WP06-13)!
            await Assert.ThrowsAsync<KeyNotFoundException>(async () =>
                await blockStore.ApplyOrdinalOverrideAsync(
                    new BlockOrdinalOverride(blockId, tenantB, 2, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.High, null, 2, now)));
            await Assert.ThrowsAsync<KeyNotFoundException>(async () =>
                await blockStore.ExpandBlockBatchAsync(tenantB, blockId, exp1.NewGeneration, 4, []));

            var segRecA = new ColdSegmentManifestRecord(
                $"seg-ten-a-{suffix}", part, "local", "a.seg", 1, 10, 1024, sealedSeg.Manifest.Sha256Hex, 1, ColdSegmentStatus.Active, now, now, tenantA);
            var segRecB = new ColdSegmentManifestRecord(
                $"seg-ten-b-{suffix}", part, "local", "b.seg", 1, 10, 1024, sealedSeg.Manifest.Sha256Hex, 1, ColdSegmentStatus.Active, now, now, tenantB);
            Assert.True(await blockStore.TrySwitchSegmentManifestAsync(segRecA.SegmentId, 0, segRecA));
            Assert.True(await blockStore.TrySwitchSegmentManifestAsync(segRecB.SegmentId, 0, segRecB));

            var tenantASegments = await blockStore.ListSegmentManifestsAsync(partitionId: part, tenantId: tenantA);
            var onlyA = Assert.Single(tenantASegments, s => s.SegmentId == segRecA.SegmentId);
            Assert.Equal(tenantA, onlyA.TenantId);
            Assert.DoesNotContain(tenantASegments, s => s.SegmentId == segRecB.SegmentId);

            // 6. CancelRunAsync on unexpanded block reconciles Unexpanded == 0, cancels block, excludes from ListExpandableBlocksAsync, rejects overrides (WP06-04, WP06-10)!
            var cancelRun = await frontier.CreateRunAsync(new CreateRunRequest(
                tenantA, new SolutionId("sol-adv"), spiderId, pkg, $"idem-pg-cancel-unexp-{suffix}"));
            var cancelBlockId = $"blk-pg-cancel-{suffix}";
            await blockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
                cancelBlockId, cancelRun.RunId, tenantA, part, "src-pg-adv", TaskStorageLayout.PackedSpecBlock,
                sealedSeg.Manifest.SegmentId, segStore.StoreId, 1, 50, 0, PriorityClass.Normal, baseDue,
                sealedSeg.Manifest.Sha256Hex, sealedSeg.SchemaHash, TaskBlockStatus.Sealed, now, now));

            Assert.Single(await blockStore.ListExpandableBlocksAsync(cancelRun.RunId));
            await frontier.CancelRunAsync(cancelRun.RunId, cancelRun.Revision);

            var cancelProgress = await frontier.GetProgressAsync(cancelRun.RunId);
            Assert.Equal(0, cancelProgress.Unexpanded);
            Assert.Equal(50, cancelProgress.Cancelled);
            Assert.Empty(await blockStore.ListExpandableBlocksAsync(cancelRun.RunId));
            Assert.Equal(TaskBlockStatus.Cancelled, (await blockStore.GetBlockAsync(tenantA, cancelBlockId))!.Status);
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await blockStore.ApplyOrdinalOverrideAsync(
                    new BlockOrdinalOverride(cancelBlockId, tenantA, 0, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.High, null, 1, now)));
        }
        finally
        {
            try
            {
                Directory.Delete(tempSegDir, recursive: true);
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }

    private static async Task RegisterAndExpandFullBlockAsync(
        PostgresFrontierStore frontier,
        PostgresTaskBlockStore blockStore,
        ISegmentStore segStore,
        TenantId tenantId,
        RunId runId,
        PartitionId partition,
        string blockId,
        string sourceId,
        DateTimeOffset defaultDue,
        SealedTaskBlockSegment sealedSeg,
        int batchSize)
    {
        var now = DateTimeOffset.UtcNow;
        await blockStore.RegisterSealedBlockAsync(new TaskBlockManifest(
            blockId,
            runId,
            tenantId,
            partition,
            sourceId,
            sealedSeg.Layout,
            sealedSeg.Manifest.SegmentId,
            "local-w14-pg",
            Generation: 1,
            TotalOrdinals: sealedSeg.Manifest.RecordCount,
            CursorOrdinal: 0,
            PriorityClass: PriorityClass.Normal,
            DefaultDueAtUtc: defaultDue,
            Sha256Hex: sealedSeg.Manifest.Sha256Hex,
            SchemaHash: sealedSeg.SchemaHash,
            Status: TaskBlockStatus.Sealed,
            CreatedAtUtc: now,
            UpdatedAtUtc: now));

        // Verify TryFinalizeRunAsync blocks while unexpanded work remains!
        await frontier.SealProducerAsync(runId, "block-producer");
        var blockedFinalize = await frontier.TryFinalizeRunAsync(runId);
        Assert.False(blockedFinalize.Finalized);

        var reader = await ColdSegmentReader.OpenAsync(segStore, sealedSeg.Manifest);
        var decoder = new BlockTaskDecoder(reader, tenantId, runId.Value);

        while (true)
        {
            var expandable = await blockStore.ListExpandableBlocksAsync(runId);
            if (expandable.Count == 0)
            {
                break;
            }

            var cur = expandable[0];
            var take = (int)Math.Min(batchSize, cur.TotalOrdinals - cur.CursorOrdinal);
            var batch = await decoder.DecodeRangeAsync(cur.CursorOrdinal, take);
            var res = await blockStore.ExpandBlockBatchAsync(tenantId, cur.BlockId, cur.Generation, cur.CursorOrdinal, batch);
            Assert.Equal(cur.CursorOrdinal + take, res.NewCursorOrdinal);
        }
    }

    private static async Task<List<TaskRecord>> QueryAllRunTasksAsync(IFrontierStore store, RunId runId)
    {
        var all = new List<TaskRecord>();
        GlobalTaskId? after = null;
        while (true)
        {
            var page = await store.QueryTasksAsync(new TaskQueryFilter(runId, AfterTaskId: after, Limit: 200));
            if (page.Count == 0)
            {
                break;
            }

            all.AddRange(page);
            after = page[^1].TaskId;
        }

        return all;
    }

    private static void AssertTaskSetsGoldenEquivalent(
        TenantId tenantId,
        IReadOnlyList<TaskRecord> expected,
        IReadOnlyList<TaskRecord> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        var expectedByKey = expected.ToDictionary(static t => t.Spec.BusinessKey!, StringComparer.Ordinal);

        foreach (var act in actual)
        {
            Assert.True(expectedByKey.TryGetValue(act.Spec.BusinessKey!, out var exp), $"Unexpected BusinessKey '{act.Spec.BusinessKey}'.");
            Assert.Equal(exp!.State, act.State);
            Assert.Equal(exp.Spec.TaskKind, act.Spec.TaskKind);
            Assert.Equal(exp.Spec.HandlerId, act.Spec.HandlerId);
            Assert.Equal(exp.Spec.SourceId, act.Spec.SourceId);
            Assert.Equal(exp.Spec.Priority, act.Spec.Priority);
            Assert.Equal(exp.Spec.Request!.Method, act.Spec.Request!.Method);
            Assert.Equal(exp.Spec.Request.Uri.AbsoluteUri, act.Spec.Request.Uri.AbsoluteUri);
            Assert.Equal(exp.Spec.Request.Headers.Count, act.Spec.Request.Headers.Count);

            // Verify bit-identical canonical dedup keys (same normalized scope)!
            var expDedup = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, "compare-scope", exp.Spec);
            var actDedup = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, "compare-scope", act.Spec);
            Assert.Equal(expDedup, actDedup);
            Assert.Equal(expDedup.Fingerprint128, actDedup.Fingerprint128);
        }
    }
}
