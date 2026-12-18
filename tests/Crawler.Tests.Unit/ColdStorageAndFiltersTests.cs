using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.ColdStorage;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class ColdStorageAndFiltersTests
{
    [Fact]
    public void DenseOrdinalBitmap_100MillionOrdinals_Within16MiB_AndExactOver1Million_P06_W13()
    {
        // P06: 100,000,000 dense ordinals MUST fit within 16 MiB (theoretical 11.92 MiB = 12,500,000 bytes).
        var huge = new DenseOrdinalBitmap(100_000_000L);
        Assert.Equal(100_000_000L, huge.OrdinalCount);
        Assert.Equal(12_500_000L, huge.ByteLength);
        Assert.True(huge.ByteLength <= 16L * 1024 * 1024, $"Expected <= 16 MiB, got {huge.ByteLength} bytes.");

        Assert.True(huge.Set(0));
        Assert.False(huge.Set(0));
        Assert.True(huge.Set(63));
        Assert.True(huge.Set(64));
        Assert.True(huge.Set(99_999_999L));
        Assert.True(huge.Contains(0));
        Assert.True(huge.Contains(63));
        Assert.True(huge.Contains(64));
        Assert.True(huge.Contains(99_999_999L));
        Assert.False(huge.Contains(99_999_998L));
        Assert.Equal(4L, huge.CountSetBits());

        Assert.Throws<ArgumentOutOfRangeException>(() => huge.Set(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => huge.Set(100_000_000L));
        Assert.Throws<ArgumentOutOfRangeException>(() => huge.Contains(100_000_000L));

        // Bit-exact Set/Clear/Contains/PopCount over 1,000,000 dense ordinals + binary round-trip.
        const int count = 1_000_000;
        var bitmap = new DenseOrdinalBitmap(count);
        long expectedSet = 0;

        for (var i = 0; i < count; i++)
        {
            if ((i % 3 == 0) || (i % 7 == 0))
            {
                Assert.True(bitmap.Set(i));
                Assert.False(bitmap.Set(i));
                expectedSet++;
            }
        }

        Assert.Equal(expectedSet, bitmap.CountSetBits());
        for (var i = 0; i < count; i++)
        {
            var shouldBeSet = (i % 3 == 0) || (i % 7 == 0);
            Assert.Equal(shouldBeSet, bitmap.Contains(i));
        }

        // Clear multiples of 7 and verify exact count.
        for (var i = 0; i < count; i += 7)
        {
            if (bitmap.Clear(i))
            {
                expectedSet--;
            }

            Assert.False(bitmap.Clear(i));
        }

        Assert.Equal(expectedSet, bitmap.CountSetBits());

        // Round-trip serialization + CRC/corrupt rejection.
        var serialized = bitmap.Serialize();
        var roundTripped = DenseOrdinalBitmap.Deserialize(serialized);
        Assert.Equal(bitmap.OrdinalCount, roundTripped.OrdinalCount);
        Assert.Equal(expectedSet, roundTripped.CountSetBits());
        Assert.Equal(bitmap.Contains(3), roundTripped.Contains(3));
        Assert.Equal(bitmap.Contains(7), roundTripped.Contains(7));

        serialized[^5] ^= 0xFF;
        Assert.Throws<InvalidDataException>(() => DenseOrdinalBitmap.Deserialize(serialized));
        Assert.Throws<InvalidDataException>(() => DenseOrdinalBitmap.Deserialize(serialized.AsSpan(0, 10)));
    }

    [Fact]
    public void BinaryFuseFilter_100kRandomKeys_ZeroFalseNegatives_LowFalsePositiveRate_RoundTripAndCorruption_P08_R10()
    {
        const int keyCount = 100_000;
        const int probeCount = 100_000;

        var rng = new Random(20261218);
        var insertedSet = new HashSet<ulong>(keyCount);
        var insertedKeys = new ulong[keyCount];
        var filled = 0;
        while (filled < keyCount)
        {
            var next = unchecked(((ulong)(uint)rng.Next() << 32) | (uint)rng.Next());
            if (insertedSet.Add(next))
            {
                insertedKeys[filled++] = next;
            }
        }

        var disjointProbes = new ulong[probeCount];
        filled = 0;
        while (filled < probeCount)
        {
            var next = unchecked(((ulong)(uint)rng.Next() << 32) | (uint)rng.Next());
            if (!insertedSet.Contains(next))
            {
                disjointProbes[filled++] = next;
            }
        }

        // 16-bit Binary Fuse Filter: 0% false negatives AND empirical FP <= 0.1% (~0.0015% theoretical).
        var filter16 = BinaryFuseFilter.Build(insertedKeys, bitsPerFingerprint: 16);
        Assert.Equal(keyCount, filter16.KeyCount);
        Assert.Equal(16, filter16.BitsPerFingerprint);
        Assert.True(filter16.TargetFalsePositiveRate <= 0.001);

        var falseNegatives16 = 0;
        for (var i = 0; i < insertedKeys.Length; i++)
        {
            if (!filter16.MightContain(insertedKeys[i]))
            {
                falseNegatives16++;
            }
        }

        Assert.Equal(0, falseNegatives16);

        var falsePositives16 = 0;
        for (var i = 0; i < disjointProbes.Length; i++)
        {
            if (filter16.MightContain(disjointProbes[i]))
            {
                falsePositives16++;
            }
        }

        var empiricalFpRate16 = (double)falsePositives16 / probeCount;
        Assert.True(
            empiricalFpRate16 <= 0.001,
            $"16-bit BinaryFuseFilter empirical FP rate {empiricalFpRate16:P4} ({falsePositives16}/{probeCount}) exceeded 0.1%.");

        // Round-trip binary serialization preserves identical lookup behavior.
        var bytes16 = filter16.Serialize();
        var restored16 = BinaryFuseFilter.Deserialize(bytes16);
        Assert.Equal(filter16.KeyCount, restored16.KeyCount);
        Assert.Equal(filter16.BitsPerFingerprint, restored16.BitsPerFingerprint);
        for (var i = 0; i < 10_000; i++)
        {
            Assert.True(restored16.MightContain(insertedKeys[i]));
            Assert.Equal(filter16.MightContain(disjointProbes[i]), restored16.MightContain(disjointProbes[i]));
        }

        // 8-bit Binary Fuse Filter: 0% false negatives AND ~0.39% empirical FP (< 1.0%).
        var filter8 = BinaryFuseFilter.Build(insertedKeys, bitsPerFingerprint: 8);
        Assert.Equal(8, filter8.BitsPerFingerprint);
        for (var i = 0; i < insertedKeys.Length; i++)
        {
            Assert.True(filter8.MightContain(insertedKeys[i]));
        }

        var falsePositives8 = 0;
        for (var i = 0; i < disjointProbes.Length; i++)
        {
            if (filter8.MightContain(disjointProbes[i]))
            {
                falsePositives8++;
            }
        }

        Assert.True(
            (double)falsePositives8 / probeCount < 0.01,
            $"8-bit BinaryFuseFilter empirical FP rate {(double)falsePositives8 / probeCount:P4} was unexpectedly high.");
        var restored8 = BinaryFuseFilter.Deserialize(filter8.Serialize());
        Assert.True(restored8.MightContain(insertedKeys[0]));

        // Edge cases: empty filter, single key, duplicate input keys, and IReadOnlySegmentFilter UInt128 API.
        var empty = BinaryFuseFilter.Build(ReadOnlySpan<ulong>.Empty, 16);
        Assert.Equal(0, empty.KeyCount);
        Assert.False(empty.MightContain(12345UL));
        Assert.False(BinaryFuseFilter.Deserialize(empty.Serialize()).MightContain(12345UL));

        var withDuplicates = BinaryFuseFilter.Build([42UL, 42UL, 99UL, 42UL], 16);
        Assert.Equal(2, withDuplicates.KeyCount);
        Assert.True(withDuplicates.MightContain(42UL));
        Assert.True(withDuplicates.MightContain(99UL));

        UInt128 fp1 = new(0x1122334455667788UL, 0x99AABBCCDDEEFF00UL);
        UInt128 fp2 = new(0xCAFEBABE12345678UL, 0xDEADBEEF87654321UL);
        IReadOnlySegmentFilter fpFilter = BinaryFuseFilter.BuildFromFingerprints([fp1, fp2]);
        Assert.True(fpFilter.MightContain(fp1));
        Assert.True(fpFilter.MightContain(fp2));

        // Corrupt/truncated/malformed payload rejection.
        Assert.Throws<InvalidDataException>(() => BinaryFuseFilter.Deserialize(bytes16.AsSpan(0, 12)));
        Assert.Throws<InvalidDataException>(() => BinaryFuseFilter.Deserialize(bytes16.AsSpan(0, bytes16.Length - 1)));

        var badCrc = (byte[])bytes16.Clone();
        badCrc[50] ^= 0x01;
        Assert.Throws<InvalidDataException>(() => BinaryFuseFilter.Deserialize(badCrc));

        var badMagic = (byte[])bytes16.Clone();
        badMagic[0] ^= 0xFF;
        Assert.Throws<InvalidDataException>(() => BinaryFuseFilter.Deserialize(badMagic));
    }

    [Fact]
    public async Task ColdSegmentAndFourLayouts_1000Tasks_GoldenEquivalence_CompressionRawFallback_AndSinglePageReadSpy_W13_W14()
    {
        var tenantId = new TenantId("tenant-w14");
        var spiderId = new SpiderId("shop-spider");
        const string versionHash = "sha256:v1-golden";
        const string dedupScope = "run-golden-1000";
        const string sourceId = "src-shop";
        var partition = new PartitionId(0);
        var baseDue = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);

        // Build 1,000 deterministic golden ExplicitTask specs (SKU range [50000, 51998] step 2 -> works for all 4 layouts!).
        const int taskCount = 1000;
        var sharedHeaders = new KeyValuePair<string, string>[]
        {
            new("Accept", "application/json"),
            new("X-Tenant-Tier", "standard"),
        };

        var goldenTasks = new List<(TaskSpec Spec, DedupKey Key)>(taskCount);
        var templateRows = new List<TemplateParameterRow>(taskCount);
        var explicitJsonBytesTotal = 0L;

        for (var i = 0; i < taskCount; i++)
        {
            var sku = 50_000L + (i * 2L);
            var uri = new Uri($"https://shop.example.test/api/v1/products/{sku}?include=pricing,inventory&sort=asc");
            var req = new RequestSpec(
                "GET",
                uri,
                sourceId,
                headers: sharedHeaders,
                responseMode: ResponseMode.Auto,
                idempotency: IdempotencyClass.SafeIdempotent);
            var spec = new TaskSpec(
                TaskKind.HandlerRequest,
                spiderId: spiderId,
                spiderVersionHash: versionHash,
                handlerId: "ParseProductAsync",
                request: req,
                businessKey: $"sku:{sku}",
                sourceId: sourceId,
                priority: PriorityClass.Normal,
                dueAtUtc: baseDue,
                dedupPolicy: DedupPolicy.StrictWithinScope);
            var key = CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, dedupScope, spec, authorizationScope: "default", sourceIdOverride: sourceId);
            goldenTasks.Add((spec, key));
            templateRows.Add(new TemplateParameterRow(TemplateParameterValue.FromInt64(sku)));
            explicitJsonBytesTotal += JsonSerializer.SerializeToUtf8Bytes(spec).Length;
        }

        var spyStore = new SpyInMemorySegmentStore();
        var writerOpts = new ColdSegmentWriterOptions
        {
            PageSizeBytes = ColdSegmentFormat.MinPageSizeBytes, // 64 KiB -> multiple pages for 1,000 PackedSpecs!
            Codec = ColdSegmentCodec.Brotli,
            IncludeColdFilter = true,
        };

        // 1. TemplateBlock
        var templateDef = new TemplateBlockDefinition(
            tenantId: tenantId,
            sourceId: sourceId,
            method: "GET",
            uriTemplate: "https://shop.example.test/api/v1/products/{sku}?include=pricing,inventory&sort=asc",
            parameterNames: ["sku"],
            handlerId: "ParseProductAsync",
            taskKind: TaskKind.HandlerRequest,
            spiderId: spiderId,
            spiderVersionHash: versionHash,
            configVersion: "cfg-1",
            authScope: "default",
            headers: sharedHeaders,
            priority: PriorityClass.Normal,
            dueAtUtc: baseDue,
            dedupPolicy: DedupPolicy.StrictWithinScope,
            businessKeyTemplate: "sku:{sku}");

        var templateSealed = await TemplateBlockCodec.WriteSegmentAsync(
            spyStore, partition, "seg-template-1k", dedupScope, templateDef, templateRows, writerOpts);

        // 2. RangeBlock
        var rangeDef = new RangeBlockDefinition(50_000L, 51_998L, step: 2L, snapshotVersion: "snap-2026-12-18", templateDef);
        var rangeSealed = await RangeBlockCodec.WriteSegmentAsync(
            spyStore, partition, "seg-range-1k", dedupScope, rangeDef, writerOpts);

        // 3. PackedSpecBlock (Brotli AND None for honest physical size comparison W13)
        var goldenSpecs = goldenTasks.Select(static g => g.Spec).ToArray();
        var packedBrotli = await PackedSpecBlockCodec.WriteSegmentAsync(
            spyStore, partition, "seg-packed-brotli-1k", dedupScope: dedupScope, tenantId: tenantId, specs: goldenSpecs, options: writerOpts);
        var packedRaw = await PackedSpecBlockCodec.WriteSegmentAsync(
            spyStore,
            partition,
            "seg-packed-raw-1k",
            tenantId: tenantId,
            dedupScope: dedupScope,
            specs: goldenSpecs,
            options: new ColdSegmentWriterOptions
            {
                PageSizeBytes = ColdSegmentFormat.MinPageSizeBytes,
                Codec = ColdSegmentCodec.None,
                IncludeColdFilter = true,
            });

        // Honest physical storage size ordering check (W13, §7.4):
        // RangeBlock & TemplateBlock << PackedSpec(Brotli) < PackedSpec(None) < raw JSON ExplicitTask!
        Assert.True(packedBrotli.Stats.PhysicalSegmentBytes < packedRaw.Stats.PhysicalSegmentBytes);
        Assert.True(templateSealed.Stats.PhysicalSegmentBytes < packedBrotli.Stats.PhysicalSegmentBytes);
        Assert.True(packedRaw.Stats.PhysicalSegmentBytes < explicitJsonBytesTotal);
        Assert.True(packedBrotli.Stats.PagesCompressed > 0);

        // Verify 100% golden equivalence across TemplateBlock, RangeBlock, and PackedSpecBlock!
        foreach (var sealedSeg in new[] { templateSealed, rangeSealed, packedBrotli })
        {
            var reader = await ColdSegmentReader.OpenAsync(spyStore, sealedSeg.Manifest);
            await reader.VerifyIntegrityAsync(chunkSizeBytes: 1024, verifyAllPages: true);

            // Verify embedded BinaryFuseFilter has 0 false negatives across all 1,000 keys!
            var filter = await reader.ReadColdFilterAsync();
            Assert.NotNull(filter);
            for (var i = 0; i < taskCount; i++)
            {
                Assert.True(filter!.MightContain(goldenTasks[i].Key.Fingerprint128));
            }

            var decoder = new BlockTaskDecoder(reader, tenantId, dedupScope);
            var decodedAll = await decoder.DecodeRangeAsync(0, taskCount);
            Assert.Equal(taskCount, decodedAll.Count);

            for (var i = 0; i < taskCount; i++)
            {
                var expected = goldenTasks[i];
                var actual = decodedAll[i];
                Assert.Equal(i, actual.Ordinal);
                Assert.Equal(expected.Key, actual.CanonicalKey);
                Assert.Equal(expected.Key.Fingerprint128, actual.CanonicalKey.Fingerprint128);
                Assert.Equal(expected.Spec.HandlerId, actual.Spec.HandlerId);
                Assert.Equal(expected.Spec.BusinessKey, actual.Spec.BusinessKey);
                Assert.Equal(expected.Spec.Priority, actual.Spec.Priority);
                Assert.Equal(expected.Spec.DueAtUtc, actual.Spec.DueAtUtc);
                Assert.Equal(expected.Spec.Request!.Method, actual.Spec.Request!.Method);
                Assert.Equal(expected.Spec.Request.Uri.AbsoluteUri, actual.Spec.Request.Uri.AbsoluteUri);
                Assert.Equal(expected.Spec.Request.Headers.Count, actual.Spec.Request.Headers.Count);
            }
        }

        // Verify SPY single-page random access on multi-page PackedSpecBlock (>= 3 pages at 64 KiB!).
        var multiPageReader = await ColdSegmentReader.OpenAsync(spyStore, packedRaw.Manifest);
        Assert.True(
            multiPageReader.PageIndex.Count >= 3,
            $"Expected >= 3 pages in 64 KiB PackedSpecBlock, got {multiPageReader.PageIndex.Count}.");

        var targetPageEntry = multiPageReader.PageIndex[2];
        var targetOrdinal = targetPageEntry.FirstOrdinal + (targetPageEntry.RecordCount / 2);

        spyStore.ResetReadLog();
        var decoderSpy = new BlockTaskDecoder(multiPageReader, tenantId, dedupScope);
        var singleDecoded = await decoderSpy.DecodeOrdinalAsync(targetOrdinal);
        Assert.Equal(goldenTasks[(int)targetOrdinal].Key, singleDecoded.CanonicalKey);

        // Spy MUST observe EXACTLY ONE ReadRangeAsync covering ONLY target page 2 (never full segment!).
        var reads = spyStore.SnapshotReads();
        Assert.Single(reads);
        Assert.Equal(targetPageEntry.FileOffset, reads[0].Offset);
        Assert.Equal(targetPageEntry.FrameByteLength, reads[0].Length);
        Assert.True(reads[0].Length < packedRaw.Manifest.TotalBytes);

        // Verify 1-byte chunked full-segment integrity verification on RangeBlock (small segment for fast 1-byte test!).
        var smallRangeDef = new RangeBlockDefinition(1, 5, 1, "snap-small", templateDef);
        var smallRange = await RangeBlockCodec.WriteSegmentAsync(
            spyStore, partition, "seg-1byte-verify", dedupScope, smallRangeDef, new ColdSegmentWriterOptions { IncludeColdFilter = false });
        var smallReader = await ColdSegmentReader.OpenAsync(spyStore, smallRange.Manifest);
        await smallReader.VerifyIntegrityAsync(chunkSizeBytes: 1, verifyAllPages: true);

        // Verify HIGH-ENTROPY auto-fallback: incompressible random payloads MUST automatically fall back to ColdSegmentCodec.None!
        var highEntropyRng = new Random(99999);
        using var entropyWriter = new ColdSegmentWriter(
            spyStore,
            partition,
            "seg-high-entropy",
            TaskStorageLayout.PackedSpecBlock,
            PackedSpecBlockCodec.CurrentSchemaHash,
            options: new ColdSegmentWriterOptions
            {
                PageSizeBytes = ColdSegmentFormat.MinPageSizeBytes,
                Codec = ColdSegmentCodec.Brotli,
                IncludeColdFilter = false,
            });

        var randomRecords = new List<byte[]>();
        for (var i = 0; i < 40; i++)
        {
            var blob = new byte[4096];
            highEntropyRng.NextBytes(blob);
            randomRecords.Add(blob);
            await entropyWriter.AppendRecordAsync(blob);
        }

        var entropyManifest = await entropyWriter.CompleteAndSealAsync();
        Assert.True(
            entropyWriter.PagesRawFallbackCount >= 2,
            $"Expected high-entropy pages to auto-fallback to raw storage, got PagesRawFallbackCount={entropyWriter.PagesRawFallbackCount}.");
        Assert.Equal(0, entropyWriter.PagesCompressedCount);

        var entropyReader = await ColdSegmentReader.OpenAsync(spyStore, entropyManifest);
        for (var p = 0; p < entropyReader.PageIndex.Count; p++)
        {
            var page = await entropyReader.ReadPageAsync(p);
            Assert.Equal(ColdSegmentCodec.None, page.StoredCodec);
        }

        for (var i = 0; i < randomRecords.Count; i++)
        {
            var readBack = await entropyReader.ReadRecordAsync(i);
            Assert.Equal(randomRecords[i], readBack.ToArray());
        }
    }

    [Fact]
    public async Task ColdSegmentReader_RejectsCorruptCrc_FooterSha_Truncated_AndDecompressionCap()
    {
        var store = new SpyInMemorySegmentStore();
        var partition = new PartitionId(0);
        using var writer = new ColdSegmentWriter(
            store,
            partition,
            "seg-corrupt-test",
            TaskStorageLayout.PackedSpecBlock,
            "schema-1",
            options: new ColdSegmentWriterOptions
            {
                PageSizeBytes = ColdSegmentFormat.MinPageSizeBytes,
                Codec = ColdSegmentCodec.Brotli,
                IncludeColdFilter = false,
            });

        // Highly compressible repeated text so Brotli compresses heavily (~100:1) to test decompression cap!
        var repeatedPayload = Encoding.UTF8.GetBytes(new string('A', 20_000));
        for (var i = 0; i < 4; i++)
        {
            await writer.AppendRecordAsync(repeatedPayload);
        }

        var manifest = await writer.CompleteAndSealAsync();
        Assert.True(writer.PagesCompressedCount >= 1);

        // 1. Decompression cap enforcement (protecting against zip-bomb!).
        var capReader = await ColdSegmentReader.OpenAsync(store, manifest, maxUncompressedPageBytes: 4096);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await capReader.ReadPageAsync(0));

        // 2. Corrupt page byte -> CRC-32 mismatch on ReadPageAsync!
        var validReader = await ColdSegmentReader.OpenAsync(store, manifest);
        var page0Offset = validReader.PageIndex[0].FileOffset;
        var originalBytes = store.GetRawBytes(partition, manifest.SegmentId);

        var corruptPageBytes = (byte[])originalBytes.Clone();
        corruptPageBytes[page0Offset + ColdSegmentFormat.PageHeaderBytes + 2] ^= 0x5A;
        store.OverwriteRawBytes(partition, manifest.SegmentId, corruptPageBytes);

        await Assert.ThrowsAsync<InvalidDataException>(async () => await validReader.ReadPageAsync(0));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await validReader.VerifyIntegrityAsync());

        // 3. Corrupt footer magic -> rejected on OpenAsync!
        var corruptFooter = (byte[])originalBytes.Clone();
        corruptFooter[^1] ^= 0xFF;
        store.OverwriteRawBytes(partition, manifest.SegmentId, corruptFooter);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await ColdSegmentReader.OpenAsync(store, manifest));

        // 4. Corrupt segment header magic -> rejected on OpenAsync!
        var corruptHeader = (byte[])originalBytes.Clone();
        corruptHeader[0] ^= 0xFF;
        store.OverwriteRawBytes(partition, manifest.SegmentId, corruptHeader);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await ColdSegmentReader.OpenAsync(store, manifest));

        // 5. Truncated segment -> rejected!
        var truncatedManifest = manifest with { TotalBytes = 32 };
        await Assert.ThrowsAsync<InvalidDataException>(async () => await ColdSegmentReader.OpenAsync(store, truncatedManifest));
    }

    [Fact]
    public async Task LocalSpool_EnforcesHardQuota_TruncatesCorruptTail_AndReconcilesValidVsFencedLeases_R11()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-spool-unit-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var spoolPath = Path.Combine(tempDir, "worker.spool");
            var runId = new RunId("run-spool-1");
            var workerId = new WorkerId("worker-1");
            var taskValid = new GlobalTaskId(101);
            var taskFenced = new GlobalTaskId(102);

            // Hard MaxSpoolBytes cap: fits 2 frames cleanly, rejects 3rd frame with DiskFull without corrupting existing frames!
            using (var writer = new LocalSpoolWriter(spoolPath, maxSpoolBytes: 900, flushToDisk: true))
            {
                var r1 = await writer.AppendAsync(
                    runId, taskValid, new AttemptEpoch(1), workerId, TaskState.Succeeded,
                    resultPayloadJson: """{"ok":true,"id":101}""",
                    partitionId: new PartitionId(0),
                    expectedRunRevision: PolicyRevision.Zero);
                Assert.Equal(1, r1.SpoolSeq);

                var r2 = await writer.AppendAsync(
                    runId, taskFenced, new AttemptEpoch(1), workerId, TaskState.Succeeded,
                    resultPayloadJson: """{"ok":true,"id":102}""",
                    partitionId: new PartitionId(0),
                    expectedRunRevision: PolicyRevision.Zero);
                Assert.Equal(2, r2.SpoolSeq);

                var sizeBeforeReject = writer.CurrentBytes;
                var ex = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
                    await writer.AppendAsync(
                        runId, new GlobalTaskId(103), new AttemptEpoch(1), workerId, TaskState.Succeeded,
                        resultPayloadJson: new string('x', 800)));
                Assert.Equal(ObjectStoreErrorKind.DiskFull, ex.ErrorKind);
                Assert.Equal(sizeBeforeReject, writer.CurrentBytes);
            }

            // Simulate power-loss torn write at tail of spool file!
            var garbageTail = Encoding.ASCII.GetBytes("SPOL\x99\x00\x00\x00corrupt-half-frame");
            await using (var appendGarbage = new FileStream(spoolPath, FileMode.Append, FileAccess.Write, FileShare.None))
            {
                await appendGarbage.WriteAsync(garbageTail);
            }

            // First simulate L2 still down: CommitBatchAsync throws -> active file was atomically rotated to .reconciling,
            // tail truncated, and valid frames MUST remain safely on disk in .reconciling until authoritative ack!
            var reconciler = new LocalSpoolReconciler(flushToDisk: true);
            var failingStore = new StubCommitFrontierStore(_ => throw new IOException("L2 transiently unreachable"));
            await Assert.ThrowsAsync<IOException>(async () => await reconciler.ReconcileAsync(spoolPath, failingStore));
            var reconcilingPath = spoolPath + ".reconciling";
            Assert.True(
                File.Exists(reconcilingPath) && new FileInfo(reconcilingPath).Length > 0,
                "Rotated .reconciling spool file MUST retain valid frames when L2 commit fails.");

            // Now L2 recovers: Task 101 (epoch 1) commits; Task 102 (stale epoch 1) is FencedRejected!
            var observedItems = new List<CommitBatchItem>();
            var recoveringStore = new StubCommitFrontierStore(req =>
            {
                observedItems.AddRange(req.Items);
                return req.Items.Select(item =>
                    item.TaskId == taskValid
                        ? new CommitItemResult(item.TaskId, true, TaskState.Succeeded, 0, 0, null, CommitItemStatus.Accepted)
                        : new CommitItemResult(item.TaskId, false, TaskState.Succeeded, 0, 0, "Stale lease epoch", CommitItemStatus.FencedRejected))
                    .ToArray();
            });

            // Re-append garbage tail to .reconciling to verify TruncatedCorruptTailBytes reporting on the successful recovery pass.
            await using (var appendGarbage2 = new FileStream(reconcilingPath, FileMode.Append, FileAccess.Write, FileShare.None))
            {
                await appendGarbage2.WriteAsync(garbageTail);
            }

            var summary = await reconciler.ReconcileAsync(spoolPath, recoveringStore);
            Assert.Equal(2, summary.TotalFrames);
            Assert.Equal(1, summary.CommittedCount);
            Assert.Equal(1, summary.FencedRejectedCount);
            Assert.Equal(garbageTail.Length, summary.TruncatedCorruptTailBytes);
            Assert.Equal(2, observedItems.Count);
            Assert.Equal(new AttemptEpoch(1), observedItems[0].LeaseEpoch);
            Assert.Equal(workerId, observedItems[0].WorkerId);

            // Both active spool and rotated .reconciling files are cleanly deleted ONLY after authoritative ack!
            Assert.False(File.Exists(spoolPath));
            Assert.False(File.Exists(reconcilingPath));
        }
        finally
        {
            try
            {
                Directory.Delete(tempDir, recursive: true);
            }
            catch
            {
                // Best-effort temp cleanup.
            }
        }
    }

    [Fact]
    public async Task ColdSegmentBinaryParsers_RejectOverflowFooter_OverlappingPageIndex_UncappedCompressedLenOom_AndZipBomb_WP06_07()
    {
        var store = new SpyInMemorySegmentStore();
        var part = new PartitionId(0);

        // Build a valid baseline 2-page segment first.
        using var writer = new ColdSegmentWriter(
            store,
            part,
            "seg-adv-base",
            TaskStorageLayout.PackedSpecBlock,
            "schema-adv",
            options: new ColdSegmentWriterOptions
            {
                PageSizeBytes = ColdSegmentFormat.MinPageSizeBytes,
                Codec = ColdSegmentCodec.Brotli,
                IncludeColdFilter = false,
            });
        var payload = Encoding.UTF8.GetBytes(new string('Z', 30_000));
        for (var i = 0; i < 6; i++)
        {
            await writer.AppendRecordAsync(payload);
        }

        var manifest = await writer.CompleteAndSealAsync();
        var originalBytes = store.GetRawBytes(part, manifest.SegmentId);
        var baselineReader = await ColdSegmentReader.OpenAsync(store, manifest);
        Assert.True(baselineReader.PageIndex.Count >= 2);

        // 1. Crafted Footer with long.MaxValue overflow (pageIndexOffset = long.MaxValue - 4, pageIndexLen = 100) -> InvalidDataException!
        var overflowFooterBytes = (byte[])originalBytes.Clone();
        var footerStart = overflowFooterBytes.Length - ColdSegmentFormat.FooterBytes;
        BinaryPrimitives.WriteInt64LittleEndian(overflowFooterBytes.AsSpan(footerStart + 0, 8), long.MaxValue - 4);
        BinaryPrimitives.WriteInt32LittleEndian(overflowFooterBytes.AsSpan(footerStart + 8, 4), 100);
        store.OverwriteRawBytes(part, manifest.SegmentId, overflowFooterBytes);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await ColdSegmentReader.OpenAsync(store, manifest));

        // 2. Crafted PageIndex with overlapping page offsets (page 1 FileOffset == page 0 FileOffset) -> InvalidDataException!
        var overlapBytes = (byte[])originalBytes.Clone();
        var pageIndexOffset = (int)baselineReader.Footer.PageIndexOffset;
        // PageIndex format: pageCount(4) + N * 28 bytes (fileOffset:8, compLen:4, uncompLen:4, firstOrd:8, recCount:4).
        var page0Off = BinaryPrimitives.ReadInt64LittleEndian(overlapBytes.AsSpan(pageIndexOffset + 4, 8));
        BinaryPrimitives.WriteInt64LittleEndian(overlapBytes.AsSpan(pageIndexOffset + 4 + 28, 8), page0Off);
        store.OverwriteRawBytes(part, manifest.SegmentId, overlapBytes);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await ColdSegmentReader.OpenAsync(store, manifest));

        // 3. Crafted PageIndex with page 0 FileOffset inside segment header (< HeaderTotalBytes) -> InvalidDataException!
        var headerOverlapBytes = (byte[])originalBytes.Clone();
        BinaryPrimitives.WriteInt64LittleEndian(headerOverlapBytes.AsSpan(pageIndexOffset + 4, 8), 8L);
        store.OverwriteRawBytes(part, manifest.SegmentId, headerOverlapBytes);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await ColdSegmentReader.OpenAsync(store, manifest));

        // 4. Crafted PageIndex with CompressedLen = 200_000_000 (> _maxCompressedPageBytes) inside a valid-bounds segment ->
        // OpenAsync succeeds, then ReadPageAsync(0) rejects BEFORE calling ReadRangeAsync (zero OOM DoS!).
        var fakeLargeTotalBytes = 500_000_000L;
        var fakePageIndexOffset = 400_000_000L;
        var fakePageIndex = new byte[32];
        BinaryPrimitives.WriteInt32LittleEndian(fakePageIndex.AsSpan(0, 4), 1); // pageCount = 1
        BinaryPrimitives.WriteInt64LittleEndian(fakePageIndex.AsSpan(4, 8), baselineReader.Header.HeaderTotalBytes); // fileOffset
        BinaryPrimitives.WriteInt32LittleEndian(fakePageIndex.AsSpan(12, 4), 200_000_000); // compressedLen = 200 MB (> cap!)
        BinaryPrimitives.WriteInt32LittleEndian(fakePageIndex.AsSpan(16, 4), 1024); // uncompressedLen
        BinaryPrimitives.WriteInt64LittleEndian(fakePageIndex.AsSpan(20, 8), 0L); // firstOrdinal
        BinaryPrimitives.WriteInt32LittleEndian(fakePageIndex.AsSpan(28, 4), 6); // recordCount = 6 (matches footer)

        var hugeFooter = (byte[])originalBytes.AsSpan(footerStart, ColdSegmentFormat.FooterBytes).ToArray();
        BinaryPrimitives.WriteInt64LittleEndian(hugeFooter.AsSpan(0, 8), fakePageIndexOffset);
        BinaryPrimitives.WriteInt32LittleEndian(hugeFooter.AsSpan(8, 4), fakePageIndex.Length);
        BinaryPrimitives.WriteInt64LittleEndian(hugeFooter.AsSpan(32, 8), fakeLargeTotalBytes);

        var oomGuardStore = new FakeHugeManifestSegmentStore(originalBytes, fakeLargeTotalBytes, fakePageIndexOffset, fakePageIndex, hugeFooter);
        var fakeHugeManifest = manifest with { TotalBytes = fakeLargeTotalBytes };
        var oomReader = await ColdSegmentReader.OpenAsync(oomGuardStore, fakeHugeManifest);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await oomReader.ReadPageAsync(0));
        Assert.Equal(0, oomGuardStore.OversizedReadAttempts);

        // 5. Crafted Brotli zip-bomb expanding past declared UncompressedLen (even with valid CRC32!) -> InvalidDataException!
        var zipBombBytes = (byte[])originalBytes.Clone();
        var p0Entry = baselineReader.PageIndex[0];
        var p0Off = (int)p0Entry.FileOffset;
        // Declare UncompressedLen = 100 in both sparse page index (+12) and 32-byte CRWLPG01 page header (+20);
        // CRC-32 covers compressed payload bytes only, so execution genuinely reaches DecompressBrotliBounded!
        BinaryPrimitives.WriteInt32LittleEndian(zipBombBytes.AsSpan(pageIndexOffset + 4 + 12, 4), 100);
        BinaryPrimitives.WriteInt32LittleEndian(zipBombBytes.AsSpan(p0Off + 20, 4), 100);
        store.OverwriteRawBytes(part, manifest.SegmentId, zipBombBytes);
        var bombReader = await ColdSegmentReader.OpenAsync(store, manifest);
        var bombEx = await Assert.ThrowsAsync<InvalidDataException>(async () => await bombReader.ReadPageAsync(0));
        Assert.Contains("zip bomb", bombEx.Message, StringComparison.OrdinalIgnoreCase);

        // 6. RangeBlockDefinition spanning [long.MinValue, long.MaxValue] using unsigned ulong arithmetic (zero Int64 overflow!).
        var tpl = new TemplateBlockDefinition(
            new TenantId("t-range-edge"),
            "src-edge",
            "GET",
            "https://edge.example.test/{id}",
            ["id"],
            handlerId: "H",
            spiderId: new SpiderId("sp-edge"),
            spiderVersionHash: "v1");
        var extremeRange = new RangeBlockDefinition(long.MinValue, long.MaxValue, step: long.MaxValue, snapshotVersion: "s1", tpl);
        Assert.Equal(3L, extremeRange.TotalOrdinals);
        Assert.Equal(long.MinValue, extremeRange.ValueAt(0));
        Assert.Equal(-1L, extremeRange.ValueAt(1));
        Assert.Equal(long.MaxValue - 1, extremeRange.ValueAt(2));

        var extremeBytes = RangeBlockCodec.SerializeDefinition(extremeRange);
        var extremeRestored = RangeBlockCodec.DeserializeDefinition(extremeBytes);
        Assert.Equal(3L, extremeRestored.TotalOrdinals);
        Assert.Equal(long.MinValue, extremeRestored.ValueAt(0));
        Assert.Equal(long.MaxValue - 1, extremeRestored.ValueAt(2));

        // 7. DenseOrdinalBitmap(0) empty round-trip + crafted ordinalCount = long.MaxValue -> InvalidDataException (never OverflowException!).
        var zeroBitmap = new DenseOrdinalBitmap(0);
        Assert.Equal(0L, zeroBitmap.ByteLength);
        Assert.Equal(0L, zeroBitmap.CountSetBits());
        var zeroRoundTrip = DenseOrdinalBitmap.Deserialize(zeroBitmap.Serialize());
        Assert.Equal(0L, zeroRoundTrip.OrdinalCount);
        Assert.Equal(0L, zeroRoundTrip.CountSetBits());

        var craftedBitmap = zeroBitmap.Serialize();
        // Patch OrdinalCount at exact header offset 12..20 and recompute trailing CRC-32 so execution genuinely hits the overflow guard!
        BinaryPrimitives.WriteInt64LittleEndian(craftedBitmap.AsSpan(12, 8), long.MaxValue);
        BinaryPrimitives.WriteUInt32LittleEndian(
            craftedBitmap.AsSpan(craftedBitmap.Length - 4, 4),
            System.IO.Hashing.Crc32.HashToUInt32(craftedBitmap.AsSpan(0, craftedBitmap.Length - 4)));
        var bmEx = Assert.Throws<InvalidDataException>(() => DenseOrdinalBitmap.Deserialize(craftedBitmap));
        Assert.Contains("exceeds", bmEx.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task BinaryFuseFilter_SingleKey_PartialFilterOmission_PackedSpecCrossTenantRejection_AndInMemoryBlockParity_WP06_05_13()
    {
        // 1. Single-key BinaryFuseFilter (8-bit and 16-bit) round-trip and 0 false negatives.
        foreach (var bits in new[] { 8, 16 })
        {
            var single = BinaryFuseFilter.Build([0xDEADBEEFCAFEBABEUL], bitsPerFingerprint: bits);
            Assert.Equal(1, single.KeyCount);
            Assert.True(single.MightContain(0xDEADBEEFCAFEBABEUL));
            var restored = BinaryFuseFilter.Deserialize(single.Serialize());
            Assert.Equal(1, restored.KeyCount);
            Assert.True(restored.MightContain(0xDEADBEEFCAFEBABEUL));
        }

        // 2. ColdSegmentWriter MUST NEVER emit a partial BinaryFuseFilter when any record omits canonicalFilterKey64 (WP06-05)!
        var store = new SpyInMemorySegmentStore();
        var part = new PartitionId(0);
        using (var mixedWriter = new ColdSegmentWriter(
            store,
            part,
            "seg-mixed-filter",
            TaskStorageLayout.PackedSpecBlock,
            "schema-mixed",
            options: new ColdSegmentWriterOptions { IncludeColdFilter = true }))
        {
            await mixedWriter.AppendRecordAsync(Encoding.UTF8.GetBytes("rec-with-key"), canonicalFilterKey64: 12345UL);
            await mixedWriter.AppendRecordAsync(Encoding.UTF8.GetBytes("rec-without-key"), canonicalFilterKey64: null);

            var mixedManifest = await mixedWriter.CompleteAndSealAsync(publishManifest: true);
            Assert.True(mixedWriter.ColdFilterFallbackOccurred);

            var mixedReader = await ColdSegmentReader.OpenAsync(store, mixedManifest);
            Assert.False(mixedReader.HasColdFilter);
            Assert.Null(await mixedReader.ReadColdFilterAsync());
        }

        // 3. PackedSpecBlock embeds versioned (TenantId, AuthorizationScope) header metadata; cross-tenant decode rejected (WP06-13)!
        var tenantA = new TenantId("tenant-alpha");
        var tenantB = new TenantId("tenant-beta");
        var spiderId = new SpiderId("sp-packed");
        var baseDue = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var deadline = baseDue.AddHours(1);
        var specWithDeadline = new TaskSpec(
            TaskKind.HandlerRequest,
            spiderId,
            "v1",
            handlerId: "H",
            request: new RequestSpec("GET", new Uri("https://packed.example.test/1"), "src-p"),
            businessKey: "p:1",
            sourceId: "src-p",
            priority: PriorityClass.Normal,
            dueAtUtc: baseDue,
            deadlineUtc: deadline,
            dedupPolicy: DedupPolicy.StrictWithinScope);

        var packedSeg = await PackedSpecBlockCodec.WriteSegmentAsync(
            store, part, "seg-packed-tenant", tenantA, "scope-a", [specWithDeadline], authorizationScope: "auth-a");
        var packedReader = await ColdSegmentReader.OpenAsync(store, packedSeg.Manifest);

        // Wrong tenant rejected!
        Assert.Throws<InvalidOperationException>(() => new BlockTaskDecoder(packedReader, tenantB, "scope-a", "auth-a"));
        // Wrong auth scope rejected!
        Assert.Throws<InvalidOperationException>(() => new BlockTaskDecoder(packedReader, tenantA, "scope-a", "auth-other"));
        // Matching tenant + auth scope succeeds!
        var validDecoder = new BlockTaskDecoder(packedReader, tenantA, "scope-a", "auth-a");
        var decoded = await validDecoder.DecodeRangeAsync(0, 1);
        Assert.Single(decoded);

        // 4. InMemoryTaskBlockStore parity (WP06-03, WP06-04, WP06-10, WP06-13):
        var memStore = new InMemoryTaskBlockStore();
        var runId = new RunId("run-mem-parity");
        var now = DateTimeOffset.UtcNow;
        var manifest = new TaskBlockManifest(
            "blk-mem-1", runId, tenantA, part, "src-p", TaskStorageLayout.PackedSpecBlock,
            packedSeg.Manifest.SegmentId, "mem-store", 1, 1, 0, PriorityClass.Normal, baseDue,
            packedSeg.Manifest.Sha256Hex, packedSeg.SchemaHash, TaskBlockStatus.Sealed, now, now);
        await memStore.RegisterSealedBlockAsync(manifest);

        // Empty batch preserves generation without spurious bump (WP06-13).
        var emptyRes = await memStore.ExpandBlockBatchAsync(tenantA, "blk-mem-1", 1, 0, []);
        Assert.Equal(1, emptyRes.NewGeneration);

        // DeferDue past DeadlineUtc clamps cleanly without throwing ArgumentException (WP06-03)!
        await memStore.ApplyOrdinalOverrideAsync(
            new BlockOrdinalOverride("blk-mem-1", tenantA, 0, BlockOrdinalOverrideKind.DeferDue, null, deadline.AddHours(10), 1, now));
        var expRes = await memStore.ExpandBlockBatchAsync(tenantA, "blk-mem-1", 1, 0, decoded);
        Assert.Single(expRes.MaterializedTaskIds);
        var snap = Assert.Single(memStore.SnapshotMaterializedTasks());
        Assert.Equal(deadline, snap.Spec.DueAtUtc);

        // Terminal Run rejects ApplyOrdinalOverrideAsync (WP06-10)!
        memStore.SetRunState(runId, RunState.Cancelled);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await memStore.ApplyOrdinalOverrideAsync(
                new BlockOrdinalOverride("blk-mem-1", tenantA, 0, BlockOrdinalOverrideKind.Reprioritize, PriorityClass.High, null, 2, now)));
    }

    [Fact]
    public async Task LocalSpool_ReopenOverTornTail_CrashAfterCommitBeforeDelete_AndConcurrentAppendDuringReconcile_WP06_08()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-spool-wp06-08-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var spoolPath = Path.Combine(tempDir, "worker-adv.spool");
            var runId = new RunId("run-spool-adv");
            var workerId = new WorkerId("worker-adv");

            // 1. Write 2 frames, append corrupt/torn tail + corrupt-field JSON frame, reopen LocalSpoolWriter ->
            // constructor MUST truncate torn tail and resume monotonic SpoolSeq == 3!
            using (var w1 = new LocalSpoolWriter(spoolPath, maxSpoolBytes: 64 * 1024, flushToDisk: true))
            {
                var r1 = await w1.AppendAsync(runId, new GlobalTaskId(1), new AttemptEpoch(1), workerId, TaskState.Succeeded, """{"n":1}""");
                var r2 = await w1.AppendAsync(runId, new GlobalTaskId(2), new AttemptEpoch(1), workerId, TaskState.Succeeded, """{"n":2}""");
                Assert.Equal(1, r1.SpoolSeq);
                Assert.Equal(2, r2.SpoolSeq);
            }

            // Append valid-CRC frame with invalid negative PartitionId (tests defensive DTO validation -> truncates cleanly, no ArgumentException!).
            var badDtoJson = Encoding.UTF8.GetBytes("""{"spoolSeq":3,"runId":"run-spool-adv","taskId":3,"leaseEpoch":1,"workerId":"worker-adv","outcomeState":4,"sha256Hex":"00","writtenAtUtc":"2026-12-18T00:00:00Z","partitionId":-5,"expectedRunRevision":0,"idempotencyKey":"k","errorCategory":0}""");
            var badFrame = new byte[12 + badDtoJson.Length];
            "SPOL"u8.CopyTo(badFrame.AsSpan(0, 4));
            BinaryPrimitives.WriteInt32LittleEndian(badFrame.AsSpan(4, 4), badDtoJson.Length);
            BinaryPrimitives.WriteUInt32LittleEndian(badFrame.AsSpan(8, 4), System.IO.Hashing.Crc32.HashToUInt32(badDtoJson));
            badDtoJson.CopyTo(badFrame.AsSpan(12));
            await using (var fs = new FileStream(spoolPath, FileMode.Append, FileAccess.Write, FileShare.None))
            {
                await fs.WriteAsync(badFrame);
            }

            using var w2 = new LocalSpoolWriter(spoolPath, maxSpoolBytes: 64 * 1024, flushToDisk: true);
            var r3 = await w2.AppendAsync(runId, new GlobalTaskId(3), new AttemptEpoch(1), workerId, TaskState.Succeeded, """{"n":3}""");
            Assert.Equal(3, r3.SpoolSeq); // Resumed cleanly at 3 after truncating bad tail!

            // 2. Crash-after-commit-before-delete + concurrent AppendAsync while ReconcileAsync is in-flight!
            var committedKeys = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
            var commitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowCommitFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstCall = 1;

            var concurrentStore = new AsyncStubCommitFrontierStore(async req =>
            {
                if (Interlocked.Exchange(ref firstCall, 0) == 1)
                {
                    commitEntered.TrySetResult();
                    await allowCommitFinish.Task;
                }

                return req.Items.Select(item =>
                {
                    var newlyAdded = committedKeys.TryAdd(item.IdempotencyKey, 0);
                    return new CommitItemResult(
                        item.TaskId,
                        true,
                        TaskState.Succeeded,
                        0,
                        0,
                        null,
                        newlyAdded ? CommitItemStatus.Accepted : CommitItemStatus.IdempotentReplay);
                }).ToArray();
            });

            var reconciler = new LocalSpoolReconciler(flushToDisk: true);
            var reconcileTask = Task.Run(async () =>
                await Assert.ThrowsAsync<IOException>(async () =>
                    await reconciler.ReconcileAsync(
                        spoolPath,
                        concurrentStore,
                        faultInjectionHook: (stage, _) => stage == "spool.after_commit_before_delete"
                            ? ValueTask.FromException(new IOException("Simulated crash after commit before delete"))
                            : ValueTask.CompletedTask)));

            // Wait until active spool has rotated to .reconciling and CommitBatchAsync is paused mid-flight!
            await commitEntered.Task;

            // Concurrently append Frame 4 to active spoolPath while reconciliation is running!
            var r4 = await w2.AppendAsync(runId, new GlobalTaskId(4), new AttemptEpoch(1), workerId, TaskState.Succeeded, """{"n":4}""");
            Assert.Equal(4, r4.SpoolSeq);
            Assert.True(File.Exists(spoolPath), "Concurrent append MUST create a fresh active spool file untouched by reconciliation.");

            // Resume first reconcile -> commits 1..3 then crashes at spool.after_commit_before_delete!
            allowCommitFinish.TrySetResult();
            await reconcileTask;
            Assert.True(File.Exists(spoolPath + ".reconciling"), ".reconciling must survive crash before delete.");
            Assert.True(File.Exists(spoolPath), "Fresh active spool with Frame 4 must remain intact.");

            // Now run recovery ReconcileAsync cleanly:
            // Step 1 replays .reconciling (Frames 1..3 as IdempotentReplay) and deletes .reconciling;
            // Step 2 rotates active spool (Frame 4 as Accepted) and deletes it!
            var finalSummary = await reconciler.ReconcileAsync(spoolPath, concurrentStore);
            Assert.Equal(4, finalSummary.TotalFrames);
            Assert.Equal(4, finalSummary.CommittedCount);
            Assert.Equal(3, finalSummary.IdempotentReplayCount);
            Assert.Equal(0, finalSummary.FencedRejectedCount);
            Assert.Equal(4, committedKeys.Count);
            Assert.False(File.Exists(spoolPath));
            Assert.False(File.Exists(spoolPath + ".reconciling"));
        }
        finally
        {
            try
            {
                Directory.Delete(tempDir, recursive: true);
            }
            catch
            {
                // Best-effort temp cleanup.
            }
        }
    }

    private sealed class SpyInMemorySegmentStore : ISegmentStore
    {
        private readonly ConcurrentDictionary<(int Part, string SegId), MemoryStream> _staging = new();
        private readonly ConcurrentDictionary<(int Part, string SegId), byte[]> _sealed = new();
        private readonly ConcurrentDictionary<(int Part, string SegId), SegmentManifest> _manifests = new();
        private readonly Lock _readLock = new();
        private readonly List<(long Offset, int Length)> _readLog = [];

        public void ResetReadLog()
        {
            using (_readLock.EnterScope())
            {
                _readLog.Clear();
            }
        }

        public IReadOnlyList<(long Offset, int Length)> SnapshotReads()
        {
            using (_readLock.EnterScope())
            {
                return [.. _readLog];
            }
        }

        public byte[] GetRawBytes(PartitionId partitionId, string segmentId) =>
            (byte[])_sealed[(partitionId.Value, segmentId)].Clone();

        public void OverwriteRawBytes(PartitionId partitionId, string segmentId, byte[] bytes) =>
            _sealed[(partitionId.Value, segmentId)] = bytes;

        public ValueTask<long> AppendAsync(
            PartitionId partitionId,
            string segmentId,
            ReadOnlyMemory<byte> recordBytes,
            CancellationToken ct = default)
        {
            var ms = _staging.GetOrAdd((partitionId.Value, segmentId), static _ => new MemoryStream());
            lock (ms)
            {
                var offset = ms.Length;
                ms.Position = offset;
                ms.Write(recordBytes.Span);
                return ValueTask.FromResult(offset);
            }
        }

        public ValueTask<SegmentManifest> SealAsync(
            PartitionId partitionId,
            string segmentId,
            CancellationToken ct = default)
        {
            if (!_staging.TryRemove((partitionId.Value, segmentId), out var ms))
            {
                throw new KeyNotFoundException($"Staging segment '{segmentId}' not found.");
            }

            var bytes = ms.ToArray();
            _sealed[(partitionId.Value, segmentId)] = bytes;
            var sha = Convert.ToHexStringLower(SHA256.HashData(bytes));
            return ValueTask.FromResult(new SegmentManifest(
                segmentId,
                partitionId,
                ColdSegmentFormat.CurrentFormatVersion,
                0,
                bytes.LongLength,
                sha,
                1,
                DateTimeOffset.UtcNow));
        }

        public ValueTask<ReadOnlyMemory<byte>> ReadRangeAsync(
            SegmentManifest manifest,
            long offset,
            int length,
            CancellationToken ct = default)
        {
            using (_readLock.EnterScope())
            {
                _readLog.Add((offset, length));
            }

            var bytes = _sealed[(manifest.PartitionId.Value, manifest.SegmentId)];
            if (offset < 0 || length < 0 || offset + length > bytes.LongLength)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }

            return ValueTask.FromResult<ReadOnlyMemory<byte>>(bytes.AsMemory((int)offset, length).ToArray());
        }

        public ValueTask PublishManifestAsync(SegmentManifest manifest, CancellationToken ct = default)
        {
            _manifests[(manifest.PartitionId.Value, manifest.SegmentId)] = manifest;
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<SegmentManifest>> RecoverManifestsAsync(
            PartitionId partitionId,
            CancellationToken ct = default)
        {
            IReadOnlyList<SegmentManifest> list = _manifests
                .Where(kvp => kvp.Key.Part == partitionId.Value)
                .Select(static kvp => kvp.Value)
                .ToArray();
            return ValueTask.FromResult(list);
        }
    }

    private sealed class FakeHugeManifestSegmentStore(
        byte[] realHeaderBytes,
        long fakeTotalBytes,
        long fakePageIndexOffset,
        byte[] fakePageIndexBytes,
        byte[] fakeFooterBytes) : ISegmentStore
    {
        public int OversizedReadAttempts { get; private set; }

        public ValueTask<long> AppendAsync(PartitionId partitionId, string segmentId, ReadOnlyMemory<byte> recordBytes, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<SegmentManifest> SealAsync(PartitionId partitionId, string segmentId, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<ReadOnlyMemory<byte>> ReadRangeAsync(SegmentManifest manifest, long offset, int length, CancellationToken ct = default)
        {
            if (length >= 1_000_000)
            {
                OversizedReadAttempts++;
                throw new InvalidOperationException($"OOM DoS guard failed: ReadRangeAsync called with length={length}!");
            }

            if (offset == fakeTotalBytes - ColdSegmentFormat.FooterBytes && length == fakeFooterBytes.Length)
            {
                return ValueTask.FromResult<ReadOnlyMemory<byte>>(fakeFooterBytes.ToArray());
            }

            if (offset == fakePageIndexOffset && length == fakePageIndexBytes.Length)
            {
                return ValueTask.FromResult<ReadOnlyMemory<byte>>(fakePageIndexBytes.ToArray());
            }

            return ValueTask.FromResult<ReadOnlyMemory<byte>>(realHeaderBytes.AsMemory((int)offset, length).ToArray());
        }

        public ValueTask PublishManifestAsync(SegmentManifest manifest, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask<IReadOnlyList<SegmentManifest>> RecoverManifestsAsync(PartitionId partitionId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<SegmentManifest>>([]);
    }

    private sealed class AsyncStubCommitFrontierStore(Func<CommitBatchRequest, Task<IReadOnlyList<CommitItemResult>>> commitHandler)
        : IFrontierStore
    {
        public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(CommitBatchRequest request, CancellationToken ct = default) =>
            await commitHandler(request).ConfigureAwait(false);

        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, RunId? explicitRunId = null, bool startImmediately = true, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> PauseRunAsync(RunId runId, PauseMode mode, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> CancelRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ProducerRecord> RegisterProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ProducerRecord> SealProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitAsync(RunId runId, PartitionId partitionId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(RunId runId, PartitionId partitionId, WorkerId workerId, int maxCount, TimeSpan leaseDuration, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, TimeSpan leaseExtension, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> ReleaseAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> RecoverExpiredLeasesAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> PromoteDueRetryTasksAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<TaskRecord>> QueryTasksAsync(TaskQueryFilter filter, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<StoredResultRecord>> QueryResultsAsync(ResultQueryFilter filter, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<AttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<StoredCheckpointRecord>> QueryCheckpointsAsync(GlobalTaskId taskId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<OutboxMessage>> QueryOutboxAsync(RunId runId, int limit = 100, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ReplayTaskResult> ReplayTaskAsync(GlobalTaskId taskId, int additionalAttempts = 1, string? auditReason = null, CancellationToken ct = default) => throw new NotSupportedException();
    }

    private sealed class StubCommitFrontierStore(Func<CommitBatchRequest, IReadOnlyList<CommitItemResult>> commitHandler)
        : IFrontierStore
    {
        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(CommitBatchRequest request, CancellationToken ct = default) =>
            ValueTask.FromResult(commitHandler(request));

        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, RunId? explicitRunId = null, bool startImmediately = true, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> PauseRunAsync(RunId runId, PauseMode mode, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> CancelRunAsync(RunId runId, PolicyRevision expectedRevision, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ProducerRecord> RegisterProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ProducerRecord> SealProducerAsync(RunId runId, string producerId, long generation = 1, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunFinalizationResult> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<TaskSubmissionResult>> SubmitAsync(RunId runId, PartitionId partitionId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<ClaimedTask>> ClaimBatchAsync(RunId runId, PartitionId partitionId, WorkerId workerId, int maxCount, TimeSpan leaseDuration, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, TimeSpan leaseExtension, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> ReleaseAsync(WorkerId workerId, IReadOnlyList<LeaseRenewalItem> items, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> RecoverExpiredLeasesAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<int> PromoteDueRetryTasksAsync(PartitionId partitionId, int maxCount, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<FrontierProgressSnapshot> GetProgressAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<TaskRecord?> GetTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<TaskRecord>> QueryTasksAsync(TaskQueryFilter filter, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<StoredResultRecord>> QueryResultsAsync(ResultQueryFilter filter, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<AttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<StoredCheckpointRecord>> QueryCheckpointsAsync(GlobalTaskId taskId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<OutboxMessage>> QueryOutboxAsync(RunId runId, int limit = 100, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ReplayTaskResult> ReplayTaskAsync(GlobalTaskId taskId, int additionalAttempts = 1, string? auditReason = null, CancellationToken ct = default) => throw new NotSupportedException();
    }
}
