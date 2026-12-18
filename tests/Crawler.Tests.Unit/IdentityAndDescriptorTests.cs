using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class IdentityAndDescriptorTests
{
    [Theory]
    [InlineData(1L)]
    [InlineData(42L)]
    [InlineData(9007199254740993L)] // 2^53 + 1 (exceeds JS IEEE-754 safe integer precision)
    [InlineData(long.MaxValue)]
    public void GlobalTaskId_SerializesAsDecimalJsonString_AndRoundTripsWithoutPrecisionLoss(long rawValue)
    {
        var id = new GlobalTaskId(rawValue);
        var json = JsonSerializer.Serialize(id);

        using var doc = JsonDocument.Parse(json);
        Assert.Equal(JsonValueKind.String, doc.RootElement.ValueKind);
        Assert.Equal(rawValue.ToString(System.Globalization.CultureInfo.InvariantCulture), doc.RootElement.GetString());

        var deserialized = JsonSerializer.Deserialize<GlobalTaskId>(json);
        Assert.Equal(id, deserialized);
        Assert.Equal(rawValue, deserialized.Value);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(long.MinValue)]
    public void GlobalTaskId_RejectsNonPositiveValues(long invalidValue)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new GlobalTaskId(invalidValue));
    }

    [Fact]
    public void GlobalTaskId_AndMonotonicIds_DictionaryKeys_RoundTripAsJsonStringProperties()
    {
        var key = new GlobalTaskId(9007199254740993L);
        var map = new Dictionary<GlobalTaskId, string> { [key] = "ok" };

        var json = JsonSerializer.Serialize(map);
        Assert.Contains("\"9007199254740993\":\"ok\"", json, StringComparison.Ordinal);

        var restored = JsonSerializer.Deserialize<Dictionary<GlobalTaskId, string>>(json);
        Assert.NotNull(restored);
        Assert.Equal("ok", restored![key]);

        var epochMap = new Dictionary<AttemptEpoch, int> { [new AttemptEpoch(3)] = 1 };
        var restoredEpoch = JsonSerializer.Deserialize<Dictionary<AttemptEpoch, int>>(JsonSerializer.Serialize(epochMap));
        Assert.Equal(1, restoredEpoch![new AttemptEpoch(3)]);

        var revMap = new Dictionary<PolicyRevision, int> { [new PolicyRevision(9)] = 2 };
        var restoredRev = JsonSerializer.Deserialize<Dictionary<PolicyRevision, int>>(JsonSerializer.Serialize(revMap));
        Assert.Equal(2, restoredRev![new PolicyRevision(9)]);

        var ordMap = new Dictionary<LocalOrdinal, int> { [new LocalOrdinal(15)] = 3 };
        var restoredOrd = JsonSerializer.Deserialize<Dictionary<LocalOrdinal, int>>(JsonSerializer.Serialize(ordMap));
        Assert.Equal(3, restoredOrd![new LocalOrdinal(15)]);
    }

    [Fact]
    public void StronglyTypedIdentifiers_ValidateAndRoundTripJsonStrings()
    {
        AssertRoundTrip(new RunId("run-2026-001"), "\"run-2026-001\"");
        AssertRoundTrip(new PlanId("plan-daily"), "\"plan-daily\"");
        AssertRoundTrip(new InvocationId("inv-0001"), "\"inv-0001\"");
        AssertRoundTrip(new WorkerId("worker-eu-1"), "\"worker-eu-1\"");
        AssertRoundTrip(new AssetId("sha256-abcdef123456"), "\"sha256-abcdef123456\"");
        AssertRoundTrip(new EventId("evt-9988"), "\"evt-9988\"");
        AssertRoundTrip(new PartitionId(1023), "\"1023\"");
        AssertRoundTrip(new ShardId("shard-01"), "\"shard-01\"");
        AssertRoundTrip(new TenantId("tenant-acme"), "\"tenant-acme\"");
        AssertRoundTrip(new SolutionId("sol-commerce"), "\"sol-commerce\"");
        AssertRoundTrip(new SpiderId("catalog.prices"), "\"catalog.prices\"");
        AssertRoundTrip(new SessionId("sess-xyz"), "\"sess-xyz\"");

        Assert.Throws<ArgumentException>(() => new TenantId(" leading"));
        Assert.Throws<ArgumentException>(() => new SpiderId("bad\nctrl"));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PartitionId(-1));

        var pkg = new PackageVersionKey("product.catalog", "1.2.3", "e3b0c44298fc1c149afbf4c8996fb924");
        Assert.Equal(pkg, new PackageVersionKey("product.catalog", "1.2.3", "e3b0c44298fc1c149afbf4c8996fb924"));
        Assert.NotEqual(pkg, new PackageVersionKey("product.catalog", "1.2.3", "differenthash"));
    }

    [Fact]
    public void DedupKey_ExactCollisionResistance_AndInputValidationBeforeHashing()
    {
        var forcedCollisionFingerprint = new UInt128(0x0123456789ABCDEFUL, 0xFEDCBA9876543210UL);
        var tenant = new TenantId("tenant-a");

        var key1Bytes = Encoding.UTF8.GetBytes("GET|https://api.example.local/item/1001");
        var key2Bytes = Encoding.UTF8.GetBytes("GET|https://api.example.local/item/1002");

        var key1 = new DedupKey(
            tenant,
            scope: "run-1",
            sourceId: "catalog",
            authorizationScope: "auth-a",
            taskKind: TaskKind.HandlerRequest,
            normalizerVersion: 1,
            canonicalKey: key1Bytes,
            fingerprint128: forcedCollisionFingerprint);

        var key2 = new DedupKey(
            tenant,
            scope: "run-1",
            sourceId: "catalog",
            authorizationScope: "auth-a",
            taskKind: TaskKind.HandlerRequest,
            normalizerVersion: 1,
            canonicalKey: key2Bytes,
            fingerprint128: forcedCollisionFingerprint);

        Assert.Equal(key1.Fingerprint128, key2.Fingerprint128);
        Assert.False(key1.Equals(key2));
        Assert.True(key1 != key2);

        // Defensive copy check: mutating original array must not affect DedupKey equality.
        key1Bytes[0] = (byte)'X';
        var key1Clone = new DedupKey(
            tenant,
            scope: "run-1",
            sourceId: "catalog",
            authorizationScope: "auth-a",
            taskKind: TaskKind.HandlerRequest,
            normalizerVersion: 1,
            canonicalKey: Encoding.UTF8.GetBytes("GET|https://api.example.local/item/1001"),
            fingerprint128: forcedCollisionFingerprint);

        Assert.Equal(key1Clone, key1);
        Assert.Equal(key1Clone.GetHashCode(), key1.GetHashCode());

        var set = new HashSet<DedupKey> { key1, key2, key1Clone };
        Assert.Equal(2, set.Count);

        // Changing authorization scope or normalizer version must produce a distinct key.
        var differentAuth = new DedupKey(
            tenant,
            scope: "run-1",
            sourceId: "catalog",
            authorizationScope: "auth-b",
            taskKind: TaskKind.HandlerRequest,
            normalizerVersion: 1,
            canonicalKey: Encoding.UTF8.GetBytes("GET|https://api.example.local/item/1001"));
        Assert.NotEqual(key1, differentAuth);

        // Input validation happens cleanly on default/invalid arguments before hashing.
        Assert.Throws<ArgumentException>(() => new DedupKey(default, "run-1", "src", "auth", TaskKind.Operation, 1, [1]));
        Assert.Throws<ArgumentException>(() => new DedupKey(tenant, " ", "src", "auth", TaskKind.Operation, 1, [1]));
        Assert.Throws<ArgumentException>(() => new DedupKey(tenant, "run-1", "src", "auth", TaskKind.Operation, 1, ReadOnlySpan<byte>.Empty));
    }

    [Fact]
    public void TaskDescriptor_CompactL1Size_IsAtMost48Bytes_ZeroReferences_AndPreservesFields()
    {
        var size = Unsafe.SizeOf<TaskDescriptor>();
        Assert.True(size <= 48, $"TaskDescriptor size {size} bytes exceeds the 48-byte P05 budget.");
        Assert.Equal(48, size);
        Assert.False(RuntimeHelpers.IsReferenceOrContainsReferences<TaskDescriptor>());

        var descriptor = new TaskDescriptor(
            taskId: new GlobalTaskId(9007199254740993L),
            leaseEpoch: new AttemptEpoch(7),
            bodyRefOrOrdinal: 123456789L,
            dueTicks: 639000000000000000L,
            routeKey: 42,
            flags: TaskDescriptorFlags.IsRetry | TaskDescriptorFlags.HasStoredBody,
            priorityClass: PriorityClass.High,
            partitionId: new PartitionId(255),
            reserved: 0);

        Assert.Equal(9007199254740993L, descriptor.GlobalTaskId.Value);
        Assert.Equal(7L, descriptor.AttemptEpoch.Value);
        Assert.Equal(123456789L, descriptor.BodyRefOrOrdinal);
        Assert.Equal(639000000000000000L, descriptor.DueTicks);
        Assert.Equal(42, descriptor.RouteKey);
        Assert.Equal(TaskDescriptorFlags.IsRetry | TaskDescriptorFlags.HasStoredBody, descriptor.DescriptorFlags);
        Assert.Equal(PriorityClass.High, descriptor.Priority);
        Assert.Equal(255, descriptor.Partition.Value);
    }

    [Fact]
    public void AttemptEpoch_PolicyRevision_LocalOrdinal_AreStrictlyMonotonic_AndRejectDefaultAdvance()
    {
        var epoch1 = AttemptEpoch.Initial;
        var epoch2 = epoch1.Next();
        var epoch3 = epoch2.Next();
        Assert.True(epoch1 < epoch2 && epoch2 < epoch3);
        Assert.Equal(1L, epoch1.Value);
        Assert.Equal(3L, epoch3.Value);
        Assert.Throws<ArgumentOutOfRangeException>(() => new AttemptEpoch(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new AttemptEpoch(-5));
        Assert.Throws<InvalidOperationException>(() => default(AttemptEpoch).Next());

        var rev0 = PolicyRevision.Zero;
        var rev1 = rev0.Next();
        Assert.True(rev0 < rev1);
        Assert.Throws<ArgumentOutOfRangeException>(() => new PolicyRevision(-1));

        var ord0 = LocalOrdinal.Zero;
        var ord1 = ord0.Next();
        Assert.True(ord0 < ord1);
        Assert.Throws<ArgumentOutOfRangeException>(() => new LocalOrdinal(-1));
    }

    [Fact]
    public void SlotHandle_DetectsGenerationMismatch_AndSkipsZeroOnWrapAround()
    {
        var slot = new SlotHandle(index: 12, generation: 1);
        Assert.True(slot.IsValid);
        Assert.True(slot.Matches(12, 1));
        Assert.False(slot.Matches(12, 2)); // ABA stale generation rejected
        Assert.False(slot.Matches(13, 1)); // Index mismatch rejected

        var next = slot.NextGeneration();
        Assert.Equal(12, next.Index);
        Assert.Equal(2u, next.Generation);
        Assert.NotEqual(slot, next);

        var maxGen = new SlotHandle(index: 5, generation: uint.MaxValue);
        var wrapped = maxGen.NextGeneration();
        Assert.Equal(1u, wrapped.Generation);
        Assert.True(wrapped.IsValid);

        Assert.Throws<ArgumentOutOfRangeException>(() => new SlotHandle(-1, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new SlotHandle(0, 0));
    }

    private static void AssertRoundTrip<T>(T value, string expectedJson)
    {
        var json = JsonSerializer.Serialize(value);
        Assert.Equal(expectedJson, json);
        var restored = JsonSerializer.Deserialize<T>(json);
        Assert.Equal(value, restored);
    }
}
