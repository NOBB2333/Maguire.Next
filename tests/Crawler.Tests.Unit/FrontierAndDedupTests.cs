using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Frontier.Identity;
using Crawler.Frontier.Indexing;
using Crawler.Frontier.Queues;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class FrontierAndDedupTests
{
    [Fact]
    public async Task BoundedL1TaskQueue_EnforcesCountAndByteCaps_AndReleasesImmediatelyOnDequeue()
    {
        Assert.True(Unsafe.SizeOf<TaskDescriptor>() <= 48, $"TaskDescriptor size {Unsafe.SizeOf<TaskDescriptor>()} exceeds 48B.");
        Assert.Equal(48, BoundedL1TaskQueue.DescriptorByteSize);

        // Cap: max 4 descriptors, max 200 bytes.
        var queue = new BoundedL1TaskQueue(maxDescriptors: 4, maxAccountedBytes: 200);

        var d1 = MakeDescriptor(1);
        var d2 = MakeDescriptor(2);
        var d3 = MakeDescriptor(3);
        var d4 = MakeDescriptor(4);

        // Two items of 90 bytes each = 180 bytes (within 200 bytes, within 4 descriptors).
        Assert.True(queue.TryEnqueue(in d1, accountedBytes: 90));
        Assert.True(queue.TryEnqueue(in d2, accountedBytes: 90));
        Assert.Equal(2, queue.Count);
        Assert.Equal(180, queue.AccountedBytes);

        // Third item of 50 bytes would push accounted bytes to 230 > 200 -> rejected despite free descriptor slots!
        Assert.False(queue.TryEnqueue(in d3, accountedBytes: 50));
        Assert.Equal(2, queue.Count);
        Assert.Equal(180, queue.AccountedBytes);

        // Async EnqueueAsync applies backpressure until dequeue frees bytes.
        using var cancelBlocked = new CancellationTokenSource();
        var blockedWrite = queue.EnqueueAsync(d3, accountedBytes: 50, cancelBlocked.Token).AsTask();
        await Task.Delay(25);
        Assert.False(blockedWrite.IsCompleted);

        // Dequeue d1 immediately frees 90 bytes -> unblocks d3 (90 + 50 = 140 bytes).
        Assert.True(queue.TryDequeue(out var popped1));
        Assert.Equal(d1, popped1);
        await blockedWrite.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(2, queue.Count);
        Assert.Equal(140, queue.AccountedBytes);

        // Cancellation of a byte-blocked producer must never leak AccountedBytes.
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await queue.EnqueueAsync(d4, accountedBytes: 100, cts.Token));
        Assert.Equal(2, queue.Count);
        Assert.Equal(140, queue.AccountedBytes);

        // Drain remaining items -> 0 count and 0 accounted bytes.
        var popped2 = await queue.DequeueAsync();
        var popped3 = await queue.DequeueAsync();
        Assert.Equal(d2, popped2);
        Assert.Equal(d3, popped3);
        Assert.Equal(0, queue.Count);
        Assert.Equal(0, queue.AccountedBytes);

        // Descriptor count cap test (when bytes are generous).
        var countCapped = new BoundedL1TaskQueue(maxDescriptors: 2, maxAccountedBytes: 10_000);
        Assert.True(countCapped.TryEnqueue(in d1));
        Assert.True(countCapped.TryEnqueue(in d2));
        Assert.False(countCapped.TryEnqueue(in d3));
        Assert.Equal(2, countCapped.Count);
    }

    [Fact]
    public void SlotHandleTable_StrictlyDefendsAgainstAbaAfterSlotRecycle_R17()
    {
        var table = new SlotHandleTable<string>(capacity: 1);

        Assert.True(table.TryAllocate("occupant-A", out var handleA));
        Assert.Equal(0, handleA.Index);
        Assert.Equal(1u, handleA.Generation);
        Assert.False(table.TryAllocate("overflow", out _));

        // Pack/unpack round-trip preserves exact index + generation.
        var packed = SlotHandleTable<string>.PackHandle(handleA);
        Assert.True(SlotHandleTable<string>.TryUnpackHandle(packed, out var unpacked));
        Assert.Equal(handleA, unpacked);

        // Release slot A -> slot 0 is recycled with generation 2.
        Assert.True(table.TryRelease(handleA, out var releasedA));
        Assert.Equal("occupant-A", releasedA);
        Assert.Equal(0, table.Count);

        // Reallocate slot 0 for occupant B -> same index, incremented generation.
        Assert.True(table.TryAllocate("occupant-B", out var handleB));
        Assert.Equal(handleA.Index, handleB.Index);
        Assert.Equal(2u, handleB.Generation);
        Assert.NotEqual(handleA, handleB);

        // R17: ALL stale operations using handleA must fail without reading, corrupting, or releasing occupant-B!
        Assert.False(table.TryGet(handleA, out _));
        Assert.False(table.TryUpdate(handleA, "stale-corrupted-write"));
        Assert.False(table.TryRelease(handleA, out _));

        // Occupant B remains completely intact and mutable only via handleB.
        Assert.True(table.TryGet(handleB, out var currentB));
        Assert.Equal("occupant-B", currentB);
        Assert.True(table.TryUpdate(handleB, "occupant-B-v2"));
        Assert.True(table.TryGet(handleB, out var updatedB));
        Assert.Equal("occupant-B-v2", updatedB);

        // Clear invalidates all active handles cleanly.
        table.Clear();
        Assert.Equal(0, table.Count);
        Assert.False(table.TryGet(handleB, out _));
        Assert.True(table.TryAllocate("occupant-C", out var handleC));
        Assert.Equal(3u, handleC.Generation);
    }

    [Fact]
    public async Task HiLoIdAllocator_MultiThreadedUniqueness_80000Ids_WithPrefetch()
    {
        var authority = new InMemoryRangeAuthority();
        await using var allocator = new HiLoIdAllocator(
            authority,
            new HiLoIdAllocatorOptions { BlockSize = 1024, PrefetchThresholdFraction = 0.25 });

        const int threads = 16;
        const int idsPerThread = 5_000;
        const int expectedTotal = threads * idsPerThread;

        var bag = new ConcurrentBag<long>();
        var workers = Enumerable.Range(0, threads).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < idsPerThread; i++)
            {
                var id = await allocator.NextTaskIdAsync("tasks");
                Assert.True(id.IsValid);
                bag.Add(id.Value);
            }
        })).ToArray();

        await Task.WhenAll(workers);

        Assert.Equal(expectedTotal, bag.Count);
        var unique = new HashSet<long>(bag);
        Assert.Equal(expectedTotal, unique.Count);
        Assert.All(unique, static id => Assert.True(id > 0));
        Assert.True(authority.CallCount >= expectedTotal / 1024);

        // Batch allocation crossing block boundaries also produces strictly unique positive IDs.
        var batch = await allocator.AllocateTaskIdsAsync("tasks", 2_500);
        Assert.Equal(2_500, batch.Count);
        foreach (var id in batch)
        {
            Assert.True(unique.Add(id.Value), $"Batch allocated duplicate ID {id.Value}.");
        }
    }

    [Fact]
    public async Task HiLoIdAllocator_AuthorityFailureAndRegression_NeverReusesHistoricalRanges()
    {
        var authority = new FaultableRangeAuthority();
        await using var allocator = new HiLoIdAllocator(
            authority,
            new HiLoIdAllocatorOptions { BlockSize = 8, PrefetchThresholdFraction = 0.0 });

        var seen = new HashSet<long>();
        for (var i = 0; i < 8; i++)
        {
            var id = await allocator.NextTaskIdAsync("tasks");
            Assert.True(seen.Add(id.Value));
        }

        // Next refill fails transiently: must throw and NEVER reissue 1..8!
        authority.FailNextCall = true;
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await allocator.NextTaskIdAsync("tasks"));

        // Recovery succeeds with fresh monotonic range [9, 17).
        var recovered = await allocator.NextTaskIdAsync("tasks");
        Assert.True(recovered.Value >= 9);
        Assert.True(seen.Add(recovered.Value));

        // Exhaust block [9..16].
        for (var i = 0; i < 7; i++)
        {
            var id = await allocator.NextTaskIdAsync("tasks");
            Assert.True(seen.Add(id.Value));
        }

        // Simulate DB restore regression returning overlapping range [5, 13): strictly rejected!
        authority.InjectedRegressedRange = new IdRange(5, 13);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await allocator.NextTaskIdAsync("tasks"));
        Assert.Contains("regression", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void DedupKeyNormalizer_PreservesQueryOrderDuplicateKeysSignaturesBodyAndAuthScope()
    {
        var normalizer = DedupKeyNormalizer.Default;
        var tenant = new TenantId("tenant-1");

        TaskSpec MakeHttpTask(string method, string url, BodySpec? body = null, SessionId? session = null) =>
            new(
                TaskKind.HandlerRequest,
                handlerId: "parse.detail",
                request: new RequestSpec(method, new Uri(url), "source-a", body: body, sessionId: session));

        // 1. Query order preserved (NEVER blindly sorted).
        var kOrder1 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/items?a=1&b=2"));
        var kOrder2 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/items?b=2&a=1"));
        Assert.NotEqual(kOrder1, kOrder2);

        // 2. Duplicate query keys preserved.
        var kDup1 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/items?tag=a&tag=b"));
        var kDup2 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/items?tag=a"));
        Assert.NotEqual(kDup1, kDup2);

        // 3. Signature query parameters preserved (NEVER stripped).
        var kSig1 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/file?id=9&sig=aaa"));
        var kSig2 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/file?id=9&sig=bbb"));
        Assert.NotEqual(kSig1, kSig2);

        // 4. Distinct authorization scopes produce distinct DedupKeys even for identical URL.
        var kAuthA = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/me", session: new SessionId("sess-a")));
        var kAuthB = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/me", session: new SessionId("sess-b")));
        Assert.NotEqual(kAuthA, kAuthB);

        // 5. Distinct HTTP methods or POST bodies produce distinct keys.
        var kPost1 = normalizer.BuildKey(
            tenant,
            "run-1",
            MakeHttpTask("POST", "https://api.test.local/search", new JsonUtf8BodySpec("{\"page\":1}"u8.ToArray())));
        var kPost2 = normalizer.BuildKey(
            tenant,
            "run-1",
            MakeHttpTask("POST", "https://api.test.local/search", new JsonUtf8BodySpec("{\"page\":2}"u8.ToArray())));
        Assert.NotEqual(kPost1, kPost2);

        // 6. Scheme/host casing and client-only fragment normalize identically.
        var kCase1 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "HTTPS://API.TEST.LOCAL:443/items?a=1#top"));
        var kCase2 = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "https://api.test.local/items?a=1#bottom"));
        Assert.Equal(kCase1, kCase2);
        Assert.Equal(kCase1.Fingerprint128, kCase2.Fingerprint128);

        // 7. IPv6 brackets preserved so [2001:db8::1]:8080 and [2001:db8::1:8080] NEVER collide (WP02-F13).
        var kIpv6WithPort = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "http://[2001:db8::1]:8080/a"));
        var kIpv6NoPort = normalizer.BuildKey(tenant, "run-1", MakeHttpTask("GET", "http://[2001:db8::1:8080]/a"));
        Assert.NotEqual(kIpv6WithPort, kIpv6NoPort);
        Assert.Equal("http://[2001:db8::1]:8080/a", DedupKeyNormalizer.CanonicalizeUriPreservingQuery(new Uri("http://[2001:db8::1]:8080/a")));
        Assert.Equal("http://[2001:db8::1:8080]/a", DedupKeyNormalizer.CanonicalizeUriPreservingQuery(new Uri("http://[2001:db8::1:8080]/a")));

        // 8. DedupKeyNormalizer and CanonicalTaskKeyBuilder emit 100% bit-identical CanonicalKey & Fingerprint128 (WP02-F01).
        var sampleTask = MakeHttpTask("POST", "https://api.test.local/v1?x=1&x=2&sig=abc", new JsonUtf8BodySpec("{\"k\":1}"u8.ToArray()));
        var fromNormalizer = normalizer.BuildKey(tenant, "run-1", sampleTask);
        var fromBuilder = CanonicalTaskKeyBuilder.Default.BuildKey(tenant, "run-1", sampleTask);
        Assert.Equal(fromBuilder, fromNormalizer);
        Assert.Equal(fromBuilder.Fingerprint128, fromNormalizer.Fingerprint128);
        Assert.True(fromBuilder.CanonicalKey.Span.SequenceEqual(fromNormalizer.CanonicalKey.Span));

        // 9. Oversized hostile canonical key rejected.
        var smallNormalizer = new DedupKeyNormalizer(maxCanonicalKeyBytes: 64);
        var hugePayload = Encoding.UTF8.GetBytes(new string('x', 200));
        var hugeSpec = new TaskSpec(TaskKind.Operation, operationId: "op.big", inputPayloadUtf8: hugePayload);
        Assert.Throws<InvalidOperationException>(() => smallNormalizer.BuildKey(tenant, "run-1", hugeSpec));
    }

    [Fact]
    public async Task BoundedL1TaskQueue_ConcurrentCancelVsDequeue_NeverLeaksBytesOrNegativeCount_WP02F05_F14()
    {
        var queue = new BoundedL1TaskQueue(maxDescriptors: 8, maxAccountedBytes: 256);
        var sawNegativeCount = 0;
        var produced = 0;
        var consumed = 0;
        using var stopConsumers = new CancellationTokenSource();

        // 4 consumers continually draining.
        var consumers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (!stopConsumers.IsCancellationRequested)
            {
                if (queue.Count < 0)
                {
                    Interlocked.Increment(ref sawNegativeCount);
                }

                if (queue.TryDequeue(out var _))
                {
                    Interlocked.Increment(ref consumed);
                }
                else
                {
                    await Task.Delay(1);
                }
            }
        })).ToArray();

        // 8 producers aggressively racing short-timeout EnqueueAsync cancellations against consumer wakes.
        var producers = Enumerable.Range(0, 8).Select(p => Task.Run(async () =>
        {
            var rng = new Random(1000 + p);
            for (var i = 0; i < 200; i++)
            {
                var desc = MakeDescriptor(p * 10_000L + i + 1);
                using var cts = new CancellationTokenSource(rng.Next(0, 4));
                try
                {
                    await queue.EnqueueAsync(desc, accountedBytes: 96, cts.Token);
                    Interlocked.Increment(ref produced);
                }
                catch (OperationCanceledException)
                {
                    // Expected under cancellation storm.
                }
            }
        })).ToArray();

        await Task.WhenAll(producers);
        await stopConsumers.CancelAsync();
        await Task.WhenAll(consumers);

        while (queue.TryDequeue(out _))
        {
            Interlocked.Increment(ref consumed);
        }

        Assert.Equal(0, sawNegativeCount);
        Assert.Equal(produced, consumed);
        Assert.Equal(0, queue.Count);
        Assert.Equal(0L, queue.AccountedBytes);
    }

    [Fact]
    public async Task HiLoIdAllocator_PrefetchEnabled_StillThrowsOnAuthorityRegression_WP02F08()
    {
        var authority = new FaultableRangeAuthority();
        await using var allocator = new HiLoIdAllocator(
            authority,
            new HiLoIdAllocatorOptions { BlockSize = 8, PrefetchThresholdFraction = 0.25 });

        // First 5 IDs consume [1..5] without triggering prefetch (remaining 3 > threshold 2).
        for (var i = 0; i < 5; i++)
        {
            _ = await allocator.NextTaskIdAsync("tasks");
        }

        // Arm a regressed overlapping range [2, 10) right before ID 6 triggers background prefetch!
        authority.InjectedRegressedRange = new IdRange(2, 10);

        // Consume IDs 6, 7, 8 (ID 6 triggers background prefetch returning regressed [2, 10)).
        for (var i = 0; i < 3; i++)
        {
            _ = await allocator.NextTaskIdAsync("tasks");
        }

        // Next ID consumes the prefetched block -> MUST throw regression error, NEVER swallow it!
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await allocator.NextTaskIdAsync("tasks"));
        Assert.Contains("regression", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task InMemoryExactKeyIndex_TryAddBatchAsync_ValidatesAllEntriesBeforeMutatingShards_WP02F20()
    {
        var index = new InMemoryExactKeyIndex(shardCount: 4);
        var key = new DedupKey(new TenantId("t1"), "s1", "src1", "auth1", TaskKind.Operation, 1, "k1"u8);

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await index.TryAddBatchAsync([(key, new GlobalTaskId(1)), (key, default)]));

        Assert.Equal(0L, index.Count);
        Assert.False(await index.ContainsAsync(key));
    }

    [Fact]
    public async Task BoundedExactKeyCache_And_InMemoryExactKeyIndex_HandleForced128BitCollision_R10()
    {
        var forcedFingerprint = new UInt128(0xDEAD_BEEF_CAFE_0001UL, 0x1122_3344_5566_7788UL);
        var tenant = new TenantId("tenant-1");

        var keyA = new DedupKey(tenant, "run-1", "src-1", "auth-1", TaskKind.HandlerRequest, 1, "url:/item/A"u8, forcedFingerprint);
        var keyB = new DedupKey(tenant, "run-1", "src-1", "auth-1", TaskKind.HandlerRequest, 1, "url:/item/B"u8, forcedFingerprint);

        Assert.Equal(keyA.Fingerprint128, keyB.Fingerprint128);
        Assert.NotEqual(keyA, keyB);

        // BoundedExactKeyCache distinguishes colliding fingerprints via exact CanonicalKey bytes AND enforces capacity.
        var cache = new BoundedExactKeyCache(capacity: 32, shardCount: 4);
        cache.Put(keyA, new GlobalTaskId(101));
        cache.Put(keyB, new GlobalTaskId(202));

        Assert.True(cache.TryGet(keyA, out var foundA));
        Assert.Equal(101L, foundA.Value);
        Assert.True(cache.TryGet(keyB, out var foundB));
        Assert.Equal(202L, foundB.Value);

        // WP02-F01: Equal DedupKeys with different custom fingerprints still route to the same shard and hit!
        var keyAAltFp = new DedupKey(
            tenant,
            "run-1",
            "src-1",
            "auth-1",
            TaskKind.HandlerRequest,
            1,
            "url:/item/A"u8,
            new UInt128(0x9999UL, 0x8888UL));
        Assert.Equal(keyA, keyAAltFp);
        Assert.True(cache.TryGet(keyAAltFp, out var foundViaAltFp));
        Assert.Equal(101L, foundViaAltFp.Value);

        // Insert 500 keys -> Count never exceeds Capacity (32).
        for (var i = 0; i < 500; i++)
        {
            var k = new DedupKey(tenant, "run-1", "src-1", "auth-1", TaskKind.Operation, 1, Encoding.UTF8.GetBytes($"k-{i}"));
            cache.Put(k, new GlobalTaskId(1000 + i));
            Assert.True(cache.Count <= cache.Capacity);
        }

        // InMemoryExactKeyIndex preserves both colliding keys in the same UInt128 bucket.
        var index = new InMemoryExactKeyIndex(shardCount: 4);
        Assert.True(await index.TryAddAsync(keyA, new GlobalTaskId(101)));
        Assert.True(await index.TryAddAsync(keyB, new GlobalTaskId(202)));
        Assert.False(await index.TryAddAsync(keyA, new GlobalTaskId(999)));
        Assert.False(await index.TryAddAsync(keyB, new GlobalTaskId(999)));

        Assert.True(await index.ContainsAsync(keyA));
        Assert.True(await index.ContainsAsync(keyB));
        Assert.True(index.TryGetTaskId(keyA, out var idxA) && idxA.Value == 101);
        Assert.True(index.TryGetTaskId(keyB, out var idxB) && idxB.Value == 202);
        Assert.Equal(2L, index.Count);
    }

    private static TaskDescriptor MakeDescriptor(long taskId) =>
        new(
            new GlobalTaskId(taskId),
            AttemptEpoch.Initial,
            bodyRefOrOrdinal: 0,
            dueTicks: DateTimeOffset.UtcNow.UtcTicks,
            routeKey: 1,
            TaskDescriptorFlags.None,
            PriorityClass.Normal,
            new PartitionId(0));

    private sealed class InMemoryRangeAuthority : IIdRangeAuthority
    {
        private long _next = 1;
        private int _calls;

        public int CallCount => Volatile.Read(ref _calls);

        public ValueTask<IdRange> AllocateRangeAsync(string idNamespace, long blockSize, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _calls);
            var end = Interlocked.Add(ref _next, blockSize);
            return ValueTask.FromResult(new IdRange(end - blockSize, end));
        }
    }

    private sealed class FaultableRangeAuthority : IIdRangeAuthority
    {
        private long _next = 1;

        public bool FailNextCall { get; set; }

        public IdRange? InjectedRegressedRange { get; set; }

        public ValueTask<IdRange> AllocateRangeAsync(string idNamespace, long blockSize, CancellationToken ct = default)
        {
            if (FailNextCall)
            {
                FailNextCall = false;
                throw new InvalidOperationException("Simulated ID authority failure.");
            }

            if (InjectedRegressedRange.HasValue)
            {
                var bad = InjectedRegressedRange.Value;
                InjectedRegressedRange = null;
                return ValueTask.FromResult(bad);
            }

            var end = Interlocked.Add(ref _next, blockSize);
            return ValueTask.FromResult(new IdRange(end - blockSize, end));
        }
    }
}
