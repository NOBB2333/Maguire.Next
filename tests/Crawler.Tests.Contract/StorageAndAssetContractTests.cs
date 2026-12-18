using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Persistence.Sqlite;
using Crawler.Storage.Local;
using Crawler.Storage.S3;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class StorageAndAssetContractTests
{
    [Fact]
    public async Task LocalFileSystemObjectStore_PassesSharedObjectStoreContract()
    {
        var tempRoot = CreateTempDirectory("local-contract");
        try
        {
            var store = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-contract-pool",
                RootDirectory = tempRoot,
                MinFreeDiskBytes = 1024,
            });

            Assert.Equal(StorageDurabilityClass.LocalFsync, store.DurabilityClass);
            Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.ConditionalCreate));
            Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.Checksum));
            Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.RangeRead));
            Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.Multipart));
            Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.DurabilityClass));

            await RunSharedObjectStoreContractAsync(
                store,
                backdateStagingObjectAsync: key =>
                {
                    var diskPath = Path.Combine(tempRoot, key.FullObjectPath.Replace('/', Path.DirectorySeparatorChar));
                    File.SetLastWriteTimeUtc(diskPath, DateTime.UtcNow.AddHours(-2));
                    return Task.CompletedTask;
                });
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task S3ObjectStore_OverRealLoopbackHttpSigV4_PassesSharedObjectStoreContract_AndHandlesThrottling()
    {
        await using var s3Server = await LoopbackS3WireServer.StartAsync();

        const string secretKey = "super-secret-s3-credential-never-log";
        using var store = new S3ObjectStore(new S3ObjectStoreOptions
        {
            StoreId = "s3-means-pool-a",
            ServiceUrl = s3Server.BaseAddress.AbsoluteUri.TrimEnd('/'),
            BucketName = "crawler-v7-bucket",
            Region = "us-east-1",
            AccessKeyId = "AKIAV7TESTKEY",
            SecretAccessKey = secretKey,
            ForcePathStyle = true,
            Profile = S3ProviderProfile.Means,
            DurabilityClass = StorageDurabilityClass.ObjectStandard,
            EnableConditionalCreate = true,
            EnableVersioning = true,
            UseChunkedPayloadSigning = false,
            MaxRetries = 0,
        });

        Assert.Equal("s3-means-pool-a", store.StoreId);
        Assert.Equal(S3ProviderProfile.Means, store.Profile);
        Assert.Equal(StorageDurabilityClass.ObjectStandard, store.DurabilityClass);
        Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.ConditionalCreate));
        Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.Checksum));
        Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.Versioning));
        Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.RangeRead));
        Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.Multipart));
        Assert.True(store.Capabilities.HasFlag(ObjectStoreCapabilities.DurabilityClass));

        await RunSharedObjectStoreContractAsync(
            store,
            backdateStagingObjectAsync: key =>
            {
                s3Server.BackdateObject(key.FullObjectPath, DateTimeOffset.UtcNow.AddHours(-2));
                return Task.CompletedTask;
            });

        // Verify genuine AWS SigV4 Authorization headers arrived on every single wire request!
        Assert.True(s3Server.TotalRequests >= 20, $"Expected >=20 real HTTP S3 requests, saw {s3Server.TotalRequests}.");
        Assert.Equal(s3Server.TotalRequests, s3Server.SigV4AuthorizedRequests);

        // Verify ListStagingOrphansAsync discovers stale incomplete S3 multipart uploads!
        var orphanMpKey = new ObjectKey(new TenantId("tenant-s3-mp"), "staging", "stale-mp-orphan.bin");
        var orphanMpSession = await store.BeginMultipartAsync(orphanMpKey);
        s3Server.BackdateMultipart(orphanMpSession.UploadId, DateTimeOffset.UtcNow.AddHours(-2));
        var s3Orphans = await store.ListStagingOrphansAsync(DateTimeOffset.UtcNow.AddMinutes(-30), limit: 50);
        Assert.Contains(s3Orphans, o => o.UploadId == orphanMpSession.UploadId && o.Key == orphanMpKey);
        await store.AbortMultipartAsync(orphanMpSession);

        // Verify HTTP 503 SlowDown throttling maps to ObjectStoreErrorKind.Throttled and NEVER leaks SecretAccessKey!
        s3Server.ForceThrottle503 = true;
        var throttleKey = new ObjectKey(new TenantId("tenant-throttle"), "assets", "throttled.bin");
        using var ms = new MemoryStream(Encoding.UTF8.GetBytes("throttled-payload"));
        var throttleEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await store.PutAsync(throttleKey, ms));
        Assert.Equal(ObjectStoreErrorKind.Throttled, throttleEx.ErrorKind);
        Assert.Equal(ErrorCategory.RateLimited429, throttleEx.Category);
        Assert.DoesNotContain(secretKey, throttleEx.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task LocalFileSystemObjectStore_RejectsReparsePointJunction_AndEnforcesDiskFullBackpressure()
    {
        var tempRoot = CreateTempDirectory("local-security");
        var outsideDir = CreateTempDirectory("local-outside");
        try
        {
            var store = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-sec",
                RootDirectory = tempRoot,
                MinFreeDiskBytes = 1024,
            });

            // Create a reparse point (NTFS junction on Windows, symlink on Unix) inside tenants/tenant-evil/assets
            var evilTenantDir = Path.Combine(tempRoot, "tenants", "tenant-evil");
            Directory.CreateDirectory(evilTenantDir);
            var junctionPath = Path.Combine(evilTenantDir, "assets");
            CreateDirectoryReparsePoint(junctionPath, outsideDir);

            var evilKey = new ObjectKey(new TenantId("tenant-evil"), "assets", "escape.bin");
            using var payload = new MemoryStream(Encoding.UTF8.GetBytes("escape-attempt"));
            var violationEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await store.PutAsync(evilKey, payload));
            Assert.Equal(ObjectStoreErrorKind.PathViolation, violationEx.ErrorKind);
            Assert.False(File.Exists(Path.Combine(outsideDir, "escape.bin")));

            // Disk-full backpressure via deterministic FreeDiskSpaceProvider: existing committed object stays untouched!
            var committedKey = new ObjectKey(new TenantId("tenant-ok"), "assets", "safe.bin");
            var safeBytes = Encoding.UTF8.GetBytes("committed-safe-data");
            using (var safeStream = new MemoryStream(safeBytes))
            {
                await store.PutAsync(committedKey, safeStream);
            }

            var diskFullStore = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-diskfull",
                RootDirectory = tempRoot,
                MinFreeDiskBytes = 64L * 1024 * 1024,
                FreeDiskSpaceProvider = static () => 1024, // Simulate 1 KiB left!
            });

            var blockedKey = new ObjectKey(new TenantId("tenant-ok"), "assets", "blocked.bin");
            using var blockedStream = new MemoryStream(Encoding.UTF8.GetBytes("should-not-write"));
            var diskFullEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await diskFullStore.PutAsync(blockedKey, blockedStream));
            Assert.Equal(ObjectStoreErrorKind.DiskFull, diskFullEx.ErrorKind);
            Assert.Equal(ErrorCategory.ResourceExhausted, diskFullEx.Category);

            // Committed object remains readable & completely uncorrupted!
            await using var readBack = await store.GetRangeAsync(committedKey);
            var actualBytes = await ReadAllBytesAsync(readBack);
            Assert.Equal(safeBytes, actualBytes);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
            TryDeleteDirectory(outsideDir);
        }
    }

    [Fact]
    public async Task SqliteAssetCatalogStore_V004Contract_CheckpointsCasIsolationValidatorsAndRefcountGuardedGc()
    {
        var tempDir = CreateTempDirectory("sqlite-v004-contract");
        var dbPath = Path.Combine(tempDir, "assets-v004.db");
        var opts = SqlitePersistenceOptions.FromDatabasePath(dbPath);

        try
        {
            var tenantA = new TenantId("tenant-a");
            var tenantB = new TenantId("tenant-b");
            var run1 = new RunId("run-asset-1");
            var task1 = new GlobalTaskId(1001);
            var assetId = new AssetId("asset-cp-1");
            var now = DateTimeOffset.UtcNow;

            using (var store = new SqliteAssetCatalogStore(opts))
            {
                // 1. Idempotent V001–V004 migrations.
                var applied1 = await store.MigrateAsync();
                Assert.Contains(SqliteMigrationRunner.AssetCatalogSchemaVersion, applied1);
                var applied2 = await store.MigrateAsync();
                Assert.Empty(applied2);

                // 2. Checkpoint monotonic version CAS guard.
                var cp1 = new AssetCheckpointRecord(
                    assetId, tenantA, "src-1", "https://example.test/file.bin",
                    "\"etag-v1\"", now, 10000, 4096, null, "/tmp/a.part", null, "[]", "[]", Version: 1, now);
                Assert.True(await store.SaveCheckpointAsync(cp1));

                var cp2 = cp1 with { FlushedBytes = 8192, Version = 2, UpdatedAtUtc = now.AddSeconds(1) };
                Assert.True(await store.SaveCheckpointAsync(cp2));

                // Stale (v1) and duplicate (v2) writes MUST be rejected by monotonic CAS guard!
                Assert.False(await store.SaveCheckpointAsync(cp1));
                Assert.False(await store.SaveCheckpointAsync(cp2 with { FlushedBytes = 1024 }));
            }

            // Reopen SQLite WAL file to verify durability across restart!
            using (var reopened = new SqliteAssetCatalogStore(opts))
            {
                var loadedCp = await reopened.GetCheckpointAsync(tenantA, assetId);
                Assert.NotNull(loadedCp);
                Assert.Equal(2, loadedCp!.Version);
                Assert.Equal(8192, loadedCp.FlushedBytes);
                Assert.Equal("\"etag-v1\"", loadedCp.StrongETag);

                // WP05-02: Tenant B saving a checkpoint with the EXACT SAME AssetId is strictly isolated from Tenant A!
                var cpTenantB = new AssetCheckpointRecord(
                    assetId, tenantB, "src-b", "https://tenant-b.test/file.bin",
                    "\"etag-b\"", now, 20000, 1024, "tenants/tenant-b/staging/s1", "/tmp/b.part", "mp-active-b", "[]", "[]", Version: 1, now);
                Assert.True(await reopened.SaveCheckpointAsync(cpTenantB));
                var loadedA = await reopened.GetCheckpointAsync(tenantA, assetId);
                var loadedB = await reopened.GetCheckpointAsync(tenantB, assetId);
                Assert.Equal(8192, loadedA!.FlushedBytes);
                Assert.Equal(1024, loadedB!.FlushedBytes);
                Assert.True(await reopened.IsStagingKeyOrUploadActiveInCheckpointAsync("tenants/tenant-b/staging/s1", null));
                Assert.True(await reopened.IsStagingKeyOrUploadActiveInCheckpointAsync(null, "mp-active-b"));
                Assert.False(await reopened.IsStagingKeyOrUploadActiveInCheckpointAsync("tenants/tenant-b/staging/other", "mp-unknown"));

                // 3. Concurrent 16-way identical (TenantA, SHA-256) CAS publish -> 1 winner, 15 dedup hits, zero errors!
                var sharedSha = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes("identical-content")));
                var publishTasks = Enumerable.Range(0, 16)
                    .Select(i => Task.Run(async () =>
                    {
                        var candidate = new AssetObjectRecord(
                            ObjectId: $"obj-a-{i}",
                            TenantId: tenantA,
                            ContentSha256: sharedSha,
                            SizeBytes: 17,
                            MediaType: "application/octet-stream",
                            StoreId: "local-1",
                            ObjectKey: $"tenants/tenant-a/staging/obj-{i}",
                            DurabilityClass: StorageDurabilityClass.LocalFsync,
                            ETag: $"\"{sharedSha}\"",
                            CreatedAtUtc: now,
                            RetentionUntilUtc: now.AddMinutes(-5)); // Already expired retention for GC test below!
                        var reference = new AssetReferenceRecord(
                            ReferenceId: $"ref-a-{i}",
                            ObjectId: candidate.ObjectId,
                            TenantId: tenantA,
                            RunId: run1,
                            TaskId: task1,
                            SourceId: "src-1",
                            CanonicalUrl: $"https://example.test/item/{i}",
                            CreatedAtUtc: now);
                        return await reopened.PublishObjectAndReferenceAsync(candidate, reference);
                    }))
                    .ToArray();

                var results = await Task.WhenAll(publishTasks);
                Assert.Equal(1, results.Count(static r => r.CreatedNewObject));
                Assert.Equal(15, results.Count(static r => !r.CreatedNewObject));

                var winningObjId = results.Single(static r => r.CreatedNewObject).Object.ObjectId;
                Assert.All(results, r => Assert.Equal(winningObjId, r.Object.ObjectId));
                Assert.All(results, r => Assert.Equal(winningObjId, r.Reference.ObjectId));

                var refsForObj = await reopened.ListReferencesByObjectAsync(winningObjId);
                Assert.Equal(16, refsForObj.Count);

                // 4. Cross-tenant isolation: Tenant B publishing the EXACT SAME SHA-256 gets its OWN object!
                var tenantBCandidate = new AssetObjectRecord(
                    ObjectId: "obj-b-0",
                    TenantId: tenantB,
                    ContentSha256: sharedSha,
                    SizeBytes: 17,
                    MediaType: "application/octet-stream",
                    StoreId: "local-1",
                    ObjectKey: "tenants/tenant-b/staging/obj-b-0",
                    DurabilityClass: StorageDurabilityClass.LocalFsync,
                    ETag: $"\"{sharedSha}\"",
                    CreatedAtUtc: now,
                    RetentionUntilUtc: now.AddHours(1));
                var tenantBRef = new AssetReferenceRecord(
                    ReferenceId: "ref-b-0",
                    ObjectId: tenantBCandidate.ObjectId,
                    TenantId: tenantB,
                    RunId: run1,
                    TaskId: task1,
                    SourceId: "src-1",
                    CanonicalUrl: "https://example.test/item/0",
                    CreatedAtUtc: now);
                var pubB = await reopened.PublishObjectAndReferenceAsync(tenantBCandidate, tenantBRef);
                Assert.True(pubB.CreatedNewObject);
                Assert.NotEqual(winningObjId, pubB.Object.ObjectId);

                // 5. URL validator strict scoping by (TenantId, SourceId, AuthScope, CanonicalUrl).
                await reopened.UpsertUrlValidatorAsync(new AssetUrlValidatorRecord(
                    tenantA, "src-1", "auth-1", "https://example.test/doc", "\"e1\"", now, winningObjId, now));
                await reopened.UpsertUrlValidatorAsync(new AssetUrlValidatorRecord(
                    tenantA, "src-1", "auth-2", "https://example.test/doc", "\"e2\"", now, winningObjId, now));

                var v1 = await reopened.GetUrlValidatorAsync(tenantA, "src-1", "auth-1", "https://example.test/doc");
                var v2 = await reopened.GetUrlValidatorAsync(tenantA, "src-1", "auth-2", "https://example.test/doc");
                var vCrossTenant = await reopened.GetUrlValidatorAsync(tenantB, "src-1", "auth-1", "https://example.test/doc");
                Assert.Equal("\"e1\"", v1?.ETag);
                Assert.Equal("\"e2\"", v2?.ETag);
                Assert.Null(vCrossTenant);

                // 6. Refcount-guarded orphan GC: MUST refuse deletion while ANY reference remains!
                Assert.False(await reopened.TryDeleteUnreferencedObjectAsync(winningObjId));
                Assert.Empty(await reopened.ListExpiredUnreferencedObjectsAsync(now));

                // Delete all 16 references for Tenant A's object.
                foreach (var r in refsForObj)
                {
                    Assert.True(await reopened.DeleteReferenceAsync(r.ReferenceId));
                }

                var expired = await reopened.ListExpiredUnreferencedObjectsAsync(now);
                Assert.Contains(expired, o => o.ObjectId == winningObjId);
                Assert.DoesNotContain(expired, o => o.ObjectId == pubB.Object.ObjectId);

                Assert.True(await reopened.TryDeleteUnreferencedObjectAsync(winningObjId));
                Assert.Null(await reopened.GetObjectAsync(winningObjId));

                // WP05-01: TryAddReferenceToExistingObjectAsync MUST return null and NEVER resurrect deleted object!
                var ghostRef = new AssetReferenceRecord(
                    "ref-ghost", winningObjId, tenantA, run1, task1, "src-1", "https://example.test/ghost", now);
                Assert.Null(await reopened.TryAddReferenceToExistingObjectAsync(winningObjId, tenantA, ghostRef));
                Assert.Null(await reopened.GetObjectAsync(winningObjId));
                Assert.Empty(await reopened.ListReferencesByObjectAsync(winningObjId));

                // WP05-05: TryDeleteUnreferencedObjectAsync atomically enqueued durable assets_pending_delete tombstone!
                var pendingDeletes = await reopened.ListPendingDeletesAsync("local-1");
                Assert.Contains(pendingDeletes, p => p.ObjectKey == results.Single(static r => r.CreatedNewObject).Object.ObjectKey);
                await reopened.CompletePendingDeleteAsync("local-1", pendingDeletes[0].ObjectKey);
                Assert.Empty(await reopened.ListPendingDeletesAsync("local-1"));

                // URL validator ObjectId should be nulled by ON DELETE SET NULL!
                var v1AfterDelete = await reopened.GetUrlValidatorAsync(tenantA, "src-1", "auth-1", "https://example.test/doc");
                Assert.NotNull(v1AfterDelete);
                Assert.Null(v1AfterDelete!.ObjectId);
            }

            // WP05-14: SqliteFrontierStore.CreateAssetCatalogStore() shares single-writer WAL gate cleanly!
            using (var frontier = new SqliteFrontierStore(opts))
            using (var sharedCatalog = frontier.CreateAssetCatalogStore())
            {
                var cpViaFrontier = await sharedCatalog.GetCheckpointAsync(tenantB, assetId);
                Assert.NotNull(cpViaFrontier);
                Assert.Equal(1024, cpViaFrontier!.FlushedBytes);
            }
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    [Fact]
    public async Task WP05_08_14_LocalFileSystemObjectStore_HardensMultipartManifestUploadIdSymlinkWalkAndStaleSidecar()
    {
        var tempRoot = CreateTempDirectory("local-hardening");
        var outsideDir = CreateTempDirectory("local-outside-symlink");
        try
        {
            var store = new LocalFileSystemObjectStore(new LocalObjectStoreOptions
            {
                StoreId = "local-hardened",
                RootDirectory = tempRoot,
                MinFreeDiskBytes = 1024,
            });
            var tenant = new TenantId("tenant-h");
            var keyA = new ObjectKey(tenant, "assets", "a.bin");
            var keyB = new ObjectKey(tenant, "assets", "b.bin");

            // 1. WP05-08: Invalid uploadId patterns rejected with PathViolation!
            foreach (var badUploadId in new[] { "bad id!", "CON", "a/b", "..", new string('x', 129) })
            {
                var badSession = new MultipartUploadSession(store.StoreId, keyA, badUploadId, null, DateTimeOffset.UtcNow);
                var ex = await Assert.ThrowsAsync<ObjectStoreException>(
                    async () => await store.AbortMultipartAsync(badSession));
                Assert.Equal(ObjectStoreErrorKind.PathViolation, ex.ErrorKind);
            }

            // 2. WP05-08: Cross-key multipart manifest mismatch rejected on UploadPart, CompleteMultipart, AND AbortMultipart!
            var realSession = await store.BeginMultipartAsync(keyA);
            var forgedSession = realSession with { Key = keyB };

            using (var ms = new MemoryStream(Encoding.UTF8.GetBytes("part1")))
            {
                var upEx = await Assert.ThrowsAsync<ObjectStoreException>(
                    async () => await store.UploadPartAsync(forgedSession, 1, ms, 5));
                Assert.Equal(ObjectStoreErrorKind.PathViolation, upEx.ErrorKind);
            }

            using (var msGood = new MemoryStream(Encoding.UTF8.GetBytes("part1")))
            {
                var uploaded = await store.UploadPartAsync(realSession, 1, msGood, 5);
                var compEx = await Assert.ThrowsAsync<ObjectStoreException>(
                    async () => await store.CompleteMultipartAsync(forgedSession, [uploaded]));
                Assert.Equal(ObjectStoreErrorKind.PathViolation, compEx.ErrorKind);
            }

            var abortMismatchEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await store.AbortMultipartAsync(forgedSession));
            Assert.Equal(ObjectStoreErrorKind.PathViolation, abortMismatchEx.ErrorKind);

            // Wrong StoreId in AbortMultipartAsync MUST throw ArgumentException.
            await Assert.ThrowsAsync<ArgumentException>(
                async () => await store.AbortMultipartAsync(realSession with { StoreId = "other-store" }));

            // Legitimate abort succeeds.
            await store.AbortMultipartAsync(realSession);

            // 3. WP05-08: Symlink/junction inside tenants/<tenant>/staging/ skipped safely during ListStagingOrphansAsync!
            await File.WriteAllTextAsync(Path.Combine(outsideDir, "secret.bin"), "outside-secret");
            File.SetLastWriteTimeUtc(Path.Combine(outsideDir, "secret.bin"), DateTime.UtcNow.AddHours(-3));

            var stagingDir = Path.Combine(tempRoot, "tenants", ObjectKey.EscapeTenantSegment(tenant.Value), "staging");
            Directory.CreateDirectory(stagingDir);
            var junctionDir = Path.Combine(stagingDir, "escaped-link");
            CreateDirectoryReparsePoint(junctionDir, outsideDir);

            var orphans = await store.ListStagingOrphansAsync(DateTimeOffset.UtcNow.AddMinutes(-30), limit: 100);
            Assert.DoesNotContain(orphans, o => o.Key.FullObjectPath.Contains("escaped-link", StringComparison.Ordinal));
            Assert.DoesNotContain(orphans, o => o.Key.FullObjectPath.Contains("secret.bin", StringComparison.Ordinal));
            Directory.Delete(junctionDir);

            // 4. WP05-14: HeadAsync discards stale sidecar metadata if on-disk file length disagrees with sidecar.SizeBytes!
            using (var ms = new MemoryStream(Encoding.UTF8.GetBytes("original-10")))
            {
                await store.PutAsync(keyA, ms);
            }

            var physicalPath = Path.Combine(tempRoot, keyA.FullObjectPath.Replace('/', Path.DirectorySeparatorChar));
            await File.WriteAllBytesAsync(physicalPath, Encoding.UTF8.GetBytes("modified-longer-payload-bytes"));
            var headAfterTamper = await store.HeadAsync(keyA);
            Assert.NotNull(headAfterTamper);
            Assert.Equal(29, headAfterTamper!.SizeBytes);
            Assert.Null(headAfterTamper.Sha256Hex); // Stale sidecar discarded!
            Assert.Null(headAfterTamper.ETag);

            // 5. WP05-14: GetRangeAsync opens handle with FileShare.Read | FileShare.Delete so concurrent DeleteAsync succeeds!
            await using var openRange = await store.GetRangeAsync(keyA, offset: 0, length: 8);
            Assert.True(await store.DeleteAsync(keyA));
            var slice = await ReadAllBytesAsync(openRange);
            Assert.Equal(8, slice.Length);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
            TryDeleteDirectory(outsideDir);
        }
    }

    [Fact]
    public async Task WP05_05_10_S3ObjectStore_PaginatesMultiparts_ValidatesCompleteParts_AndMaps409And416()
    {
        await using var s3Server = await LoopbackS3WireServer.StartAsync();
        s3Server.MaxUploadsPageSize = 2; // Force multi-page ListMultipartUploads!

        using var store = new S3ObjectStore(new S3ObjectStoreOptions
        {
            StoreId = "s3-wp0510",
            ServiceUrl = s3Server.BaseAddress.AbsoluteUri,
            BucketName = "crawler-test-bucket",
            Region = "us-east-1",
            AccessKeyId = "test-access-key",
            SecretAccessKey = "test-secret-key",
            ForcePathStyle = true,
            Profile = S3ProviderProfile.SeaweedFS,
            EnableConditionalCreate = true,
            MaxObjectBytes = 64 * 1024,
            MaxRetries = 0,
        });

        var tenant = new TenantId("tenant-s3-10");

        // 1. WP05-05: 5 stale multipart uploads paginated across 3 pages (pageSize=2) + committed assets/ object NOT scanned!
        var committedAssetKey = new ObjectKey(tenant, "assets", "committed-old.bin");
        using (var ms = new MemoryStream(Encoding.UTF8.GetBytes("committed-bytes")))
        {
            await store.PutAsync(committedAssetKey, ms);
        }

        s3Server.BackdateObject(committedAssetKey.FullObjectPath, DateTimeOffset.UtcNow.AddHours(-5));

        var uploadIds = new List<string>();
        for (var i = 0; i < 5; i++)
        {
            var mpSession = await store.BeginMultipartAsync(new ObjectKey(tenant, "staging", $"mp-paged-{i:D2}.bin"));
            s3Server.BackdateMultipart(mpSession.UploadId, DateTimeOffset.UtcNow.AddHours(-3));
            uploadIds.Add(mpSession.UploadId);
        }

        var orphans = await store.ListStagingOrphansAsync(DateTimeOffset.UtcNow.AddMinutes(-30), limit: 20);
        Assert.DoesNotContain(orphans, o => o.Key == committedAssetKey);
        foreach (var uid in uploadIds)
        {
            Assert.Contains(orphans, o => o.UploadId == uid);
        }

        // 2. WP05-10: CompleteMultipartAsync validates part numbers, duplicates, empty ETags, and MaxObjectBytes!
        var mpKey = new ObjectKey(tenant, "assets", "mp-validate.bin");
        var mp = await store.BeginMultipartAsync(mpKey);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await store.CompleteMultipartAsync(mp, [new UploadedPartInfo(0, "\"e\"", 10)]));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await store.CompleteMultipartAsync(mp, [new UploadedPartInfo(10_001, "\"e\"", 10)]));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await store.CompleteMultipartAsync(mp, [new UploadedPartInfo(1, "\"e\"", 10), new UploadedPartInfo(1, "\"e\"", 10)]));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await store.CompleteMultipartAsync(mp, [new UploadedPartInfo(1, "  ", 10)]));
        var oversizeMpEx = await Assert.ThrowsAsync<ObjectStoreException>(async () =>
            await store.CompleteMultipartAsync(mp, [new UploadedPartInfo(1, "\"e\"", 40_000), new UploadedPartInfo(2, "\"e2\"", 40_000)]));
        Assert.Equal(ObjectStoreErrorKind.SizeLimitExceeded, oversizeMpEx.ErrorKind);
        await store.AbortMultipartAsync(mp);

        // 3. WP05-10: HTTP 409 ConditionalRequestConflict on ConditionalCreate maps to CreatedNew == false!
        s3Server.ForceConflict409 = true;
        using (var msConflict = new MemoryStream(Encoding.UTF8.GetBytes("duplicate-write")))
        {
            var receipt = await store.PutAsync(
                committedAssetKey,
                msConflict,
                new ObjectWriteOptions(conditionalCreate: true));
            Assert.False(receipt.CreatedNew);
        }

        s3Server.ForceConflict409 = false;

        // 4. WP05-10: HTTP 416 InvalidRange on GetRangeAsync throws ArgumentOutOfRangeException (matching Local store)!
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            async () => await store.GetRangeAsync(committedAssetKey, offset: 9999, length: 16));
    }

    private static async Task RunSharedObjectStoreContractAsync(
        IObjectStore store,
        Func<ObjectKey, Task> backdateStagingObjectAsync)
    {
        var tenant = new TenantId("tenant-contract");

        // 1. PutAsync + SHA-256 verification + HeadAsync + GetRangeAsync (full, slice, tail, zero-length).
        var payload = new byte[128 * 1024 + 37];
        new Random(42).NextBytes(payload);
        var sha = Convert.ToHexStringLower(SHA256.HashData(payload));
        var key = new ObjectKey(tenant, "assets", "dir/sample.bin");

        using (var putStream = new MemoryStream(payload, writable: false))
        {
            var receipt = await store.PutAsync(
                key,
                putStream,
                new ObjectWriteOptions(contentType: "application/octet-stream", expectedSha256: sha));
            Assert.True(receipt.CreatedNew);
            Assert.Equal(store.StoreId, receipt.StoreId);
            Assert.Equal(payload.Length, receipt.SizeBytes);
            Assert.Equal(sha, receipt.Sha256Hex);
        }

        // Checksum mismatch MUST be rejected.
        var badKey = new ObjectKey(tenant, "assets", "dir/bad-sha.bin");
        using (var badStream = new MemoryStream(payload, writable: false))
        {
            var shaEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await store.PutAsync(
                    badKey,
                    badStream,
                    new ObjectWriteOptions(expectedSha256: new string('0', 64))));
            Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, shaEx.ErrorKind);
        }

        Assert.Null(await store.HeadAsync(badKey));

        // MaxBytes cap MUST be rejected.
        var capKey = new ObjectKey(tenant, "assets", "dir/over-cap.bin");
        using (var capStream = new MemoryStream(payload, writable: false))
        {
            var capEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await store.PutAsync(capKey, capStream, new ObjectWriteOptions(maxBytes: 1024)));
            Assert.Equal(ObjectStoreErrorKind.SizeLimitExceeded, capEx.ErrorKind);
        }

        var head = await store.HeadAsync(key);
        Assert.NotNull(head);
        Assert.Equal(payload.Length, head!.SizeBytes);
        Assert.Equal(sha, head.Sha256Hex);

        // Full read.
        await using (var fullStream = await store.GetRangeAsync(key))
        {
            Assert.Equal(payload, await ReadAllBytesAsync(fullStream));
        }

        // Exact middle byte-range slice [10000, 10000 + 4096).
        await using (var sliceStream = await store.GetRangeAsync(key, offset: 10000, length: 4096))
        {
            var slice = await ReadAllBytesAsync(sliceStream);
            Assert.Equal(payload.AsSpan(10000, 4096).ToArray(), slice);
        }

        // Open-ended tail [payload.Length - 512, EOF).
        var tailStart = payload.Length - 512;
        await using (var tailStream = await store.GetRangeAsync(key, offset: tailStart, length: null))
        {
            var tail = await ReadAllBytesAsync(tailStream);
            Assert.Equal(payload.AsSpan(tailStart, 512).ToArray(), tail);
        }

        // 2. Concurrent 16-way ConditionalCreate race -> EXACTLY 1 CreatedNew=true, 15 CreatedNew=false, winner bytes intact!
        var raceKey = new ObjectKey(tenant, "assets", "cond/race.bin");
        var payloadsByIdx = Enumerable.Range(0, 16)
            .Select(i => Encoding.UTF8.GetBytes($"conditional-winner-{i:D2}-payload"))
            .ToArray();

        var raceTasks = Enumerable.Range(0, 16)
            .Select(i => Task.Run(async () =>
            {
                using var ms = new MemoryStream(payloadsByIdx[i], writable: false);
                var receipt = await store.PutAsync(
                    raceKey,
                    ms,
                    new ObjectWriteOptions(conditionalCreate: true, contentType: "text/plain"));
                return (Index: i, Receipt: receipt);
            }))
            .ToArray();

        var raceResults = await Task.WhenAll(raceTasks);
        Assert.Equal(1, raceResults.Count(static r => r.Receipt.CreatedNew));
        Assert.Equal(15, raceResults.Count(static r => !r.Receipt.CreatedNew));

        var winner = raceResults.Single(static r => r.Receipt.CreatedNew);
        await using (var winnerRead = await store.GetRangeAsync(raceKey))
        {
            Assert.Equal(payloadsByIdx[winner.Index], await ReadAllBytesAsync(winnerRead));
        }

        // 3. Full Multipart Upload (Begin -> UploadPart x3 -> Complete) + AbortMultipart!
        var mpKey = new ObjectKey(tenant, "assets", "mp/assembled.bin");
        var part1 = new byte[4096];
        var part2 = new byte[6144];
        var part3 = new byte[2049];
        new Random(99).NextBytes(part1);
        new Random(100).NextBytes(part2);
        new Random(101).NextBytes(part3);
        var expectedCombined = part1.Concat(part2).Concat(part3).ToArray();

        var mpSession = await store.BeginMultipartAsync(mpKey, "application/octet-stream");
        var parts = new List<UploadedPartInfo>();
        using (var s1 = new MemoryStream(part1))
        {
            parts.Add(await store.UploadPartAsync(mpSession, 1, s1, part1.Length));
        }

        using (var s2 = new MemoryStream(part2))
        {
            parts.Add(await store.UploadPartAsync(mpSession, 2, s2, part2.Length));
        }

        using (var s3 = new MemoryStream(part3))
        {
            parts.Add(await store.UploadPartAsync(mpSession, 3, s3, part3.Length));
        }

        var mpReceipt = await store.CompleteMultipartAsync(mpSession, parts);
        Assert.Equal(expectedCombined.Length, mpReceipt.SizeBytes);

        await using (var mpRead = await store.GetRangeAsync(mpKey))
        {
            Assert.Equal(expectedCombined, await ReadAllBytesAsync(mpRead));
        }

        // AbortMultipart cleans up and leaves object absent.
        var abortKey = new ObjectKey(tenant, "assets", "mp/aborted.bin");
        var abortSession = await store.BeginMultipartAsync(abortKey);
        using (var sAbort = new MemoryStream(part1))
        {
            _ = await store.UploadPartAsync(abortSession, 1, sAbort, part1.Length);
        }

        await store.AbortMultipartAsync(abortSession);
        Assert.Null(await store.HeadAsync(abortKey));

        // 4. ListStagingOrphansAsync returns aged staging objects and spares fresh ones.
        var oldStagingKey = new ObjectKey(tenant, "staging", $"old-{Guid.NewGuid():N}");
        var freshStagingKey = new ObjectKey(tenant, "staging", $"fresh-{Guid.NewGuid():N}");
        using (var msOld = new MemoryStream(Encoding.UTF8.GetBytes("old-staging-bytes")))
        {
            await store.PutAsync(oldStagingKey, msOld);
        }

        using (var msFresh = new MemoryStream(Encoding.UTF8.GetBytes("fresh-staging-bytes")))
        {
            await store.PutAsync(freshStagingKey, msFresh);
        }

        await backdateStagingObjectAsync(oldStagingKey);
        var orphans = await store.ListStagingOrphansAsync(DateTimeOffset.UtcNow.AddMinutes(-30), limit: 50);
        Assert.Contains(orphans, o => o.Key == oldStagingKey);
        Assert.DoesNotContain(orphans, o => o.Key == freshStagingKey);

        // 5. DeleteAsync is idempotent.
        Assert.True(await store.DeleteAsync(key));
        Assert.Null(await store.HeadAsync(key));
    }

    private static async Task<byte[]> ReadAllBytesAsync(Stream stream)
    {
        using var ms = new MemoryStream();
        await stream.CopyToAsync(ms);
        return ms.ToArray();
    }

    private static string CreateTempDirectory(string prefix)
    {
        var dir = Path.Combine(Path.GetTempPath(), $"crawler-v7-{prefix}-{Guid.NewGuid():N}");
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

    private static void CreateDirectoryReparsePoint(string linkPath, string targetDir)
    {
        if (OperatingSystem.IsWindows())
        {
            // NTFS junction does not require elevated SeCreateSymbolicLinkPrivilege on Windows!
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

    /// <summary>
    /// Real in-process Kestrel S3-compatible HTTP wire protocol test server validating AWS SigV4 Authorization headers
    /// and implementing PUT (+ If-None-Match: * -> 412), GET (+ Range -> 206), HEAD, DELETE,
    /// CreateMultipartUpload/UploadPart/CompleteMultipartUpload/AbortMultipartUpload, ListObjectsV2, and 503 throttling.
    /// </summary>
    internal sealed class LoopbackS3WireServer : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly ConcurrentDictionary<string, StoredS3Object> _objects = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, ActiveMultipart> _multiparts = new(StringComparer.Ordinal);
        private readonly Lock _conditionalLock = new();
        private long _totalRequests;
        private long _sigV4Requests;
        private long _versionSeq;

        private LoopbackS3WireServer(WebApplication app, Uri baseAddress)
        {
            _app = app;
            BaseAddress = baseAddress;
        }

        public Uri BaseAddress { get; }
        public long TotalRequests => Volatile.Read(ref _totalRequests);
        public long SigV4AuthorizedRequests => Volatile.Read(ref _sigV4Requests);
        public bool ForceThrottle503 { get; set; }
        public bool ForceConflict409 { get; set; }
        public int MaxUploadsPageSize { get; set; } = 1000;

        public void BackdateMultipart(string uploadId, DateTimeOffset initiatedUtc)
        {
            if (_multiparts.TryGetValue(uploadId, out var mp))
            {
                mp.InitiatedUtc = initiatedUtc.ToUniversalTime();
            }
        }

        public void BackdateObject(string key, DateTimeOffset lastModifiedUtc)
        {
            if (_objects.TryGetValue(key, out var existing))
            {
                _objects[key] = existing with { LastModifiedUtc = lastModifiedUtc.ToUniversalTime() };
            }
        }

        public static async Task<LoopbackS3WireServer> StartAsync()
        {
            var builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            var app = builder.Build();

            LoopbackS3WireServer? instance = null;
            app.Run(ctx => instance!.HandleRequestAsync(ctx));

            await app.StartAsync();
            var server = app.Services.GetRequiredService<IServer>();
            var address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            instance = new LoopbackS3WireServer(app, new Uri(address, UriKind.Absolute));
            return instance;
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync();
            await _app.DisposeAsync();
        }

        private async Task HandleRequestAsync(HttpContext ctx)
        {
            Interlocked.Increment(ref _totalRequests);
            var auth = ctx.Request.Headers.Authorization.FirstOrDefault() ?? string.Empty;
            if (auth.StartsWith("AWS4-HMAC-SHA256 ", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref _sigV4Requests);
            }

            if (ForceThrottle503)
            {
                await WriteS3ErrorAsync(ctx, StatusCodes.Status503ServiceUnavailable, "SlowDown", "Please reduce your request rate.");
                return;
            }

            var rawPath = ctx.Request.Path.Value ?? "/";
            var trimmed = rawPath.TrimStart('/');
            var slash = trimmed.IndexOf('/');
            var bucket = slash >= 0 ? trimmed[..slash] : trimmed;
            var key = slash >= 0 ? Uri.UnescapeDataString(trimmed[(slash + 1)..]) : string.Empty;

            var method = ctx.Request.Method;
            var query = ctx.Request.Query;

            // ListMultipartUploads: GET /{bucket}?uploads
            if (HttpMethods.IsGet(method) && string.IsNullOrEmpty(key) && query.ContainsKey("uploads"))
            {
                await HandleListMultipartUploadsAsync(ctx, bucket, query["prefix"].FirstOrDefault() ?? string.Empty);
                return;
            }

            // ListObjectsV2: GET /{bucket}?list-type=2
            if (HttpMethods.IsGet(method) && string.IsNullOrEmpty(key) && query.ContainsKey("list-type"))
            {
                await HandleListObjectsV2Async(ctx, bucket, query["prefix"].FirstOrDefault() ?? string.Empty);
                return;
            }

            // InitiateMultipartUpload: POST /{bucket}/{key}?uploads
            if (HttpMethods.IsPost(method) && query.ContainsKey("uploads"))
            {
                var uploadId = $"mp-{Guid.NewGuid():N}";
                var contentType = ctx.Request.ContentType ?? "application/octet-stream";
                _multiparts[uploadId] = new ActiveMultipart(uploadId, key, contentType);
                var xml = new XElement(
                    "InitiateMultipartUploadResult",
                    new XElement("Bucket", bucket),
                    new XElement("Key", key),
                    new XElement("UploadId", uploadId));
                ctx.Response.StatusCode = StatusCodes.Status200OK;
                ctx.Response.ContentType = "application/xml";
                await ctx.Response.WriteAsync(xml.ToString(SaveOptions.DisableFormatting));
                return;
            }

            // CompleteMultipartUpload: POST /{bucket}/{key}?uploadId=...
            if (HttpMethods.IsPost(method) && query.TryGetValue("uploadId", out var completeUploadIdVals))
            {
                var uploadId = completeUploadIdVals.FirstOrDefault() ?? string.Empty;
                if (!_multiparts.TryRemove(uploadId, out var active))
                {
                    await WriteS3ErrorAsync(ctx, StatusCodes.Status404NotFound, "NoSuchUpload", "Multipart upload not found.");
                    return;
                }

                using var reader = new StreamReader(ctx.Request.Body, Encoding.UTF8);
                var bodyXml = await reader.ReadToEndAsync();
                var doc = XDocument.Parse(bodyXml);
                var requestedParts = doc.Descendants()
                    .Where(static e => e.Name.LocalName == "Part")
                    .Select(static e => new
                    {
                        PartNumber = int.Parse(e.Elements().First(static x => x.Name.LocalName == "PartNumber").Value, CultureInfo.InvariantCulture),
                        ETag = e.Elements().First(static x => x.Name.LocalName == "ETag").Value.Trim(),
                    })
                    .OrderBy(static p => p.PartNumber)
                    .ToList();

                using var combined = new MemoryStream();
                foreach (var p in requestedParts)
                {
                    if (!active.Parts.TryGetValue(p.PartNumber, out var partData))
                    {
                        await WriteS3ErrorAsync(ctx, StatusCodes.Status400BadRequest, "InvalidPart", $"Missing part {p.PartNumber}.");
                        return;
                    }

                    combined.Write(partData.Bytes);
                }

                var finalBytes = combined.ToArray();
                var sha = Convert.ToHexStringLower(SHA256.HashData(finalBytes));
                var etag = $"\"{sha[..16]}-{requestedParts.Count}\"";
                var versionId = $"v{Interlocked.Increment(ref _versionSeq)}";
                var metadata = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    ["x-amz-meta-crawler-sha256"] = sha,
                };
                _objects[key] = new StoredS3Object(finalBytes, active.ContentType, etag, versionId, DateTimeOffset.UtcNow, metadata);

                var resultXml = new XElement(
                    "CompleteMultipartUploadResult",
                    new XElement("Location", $"{BaseAddress}{bucket}/{key}"),
                    new XElement("Bucket", bucket),
                    new XElement("Key", key),
                    new XElement("ETag", etag));
                ctx.Response.StatusCode = StatusCodes.Status200OK;
                ctx.Response.Headers["x-amz-version-id"] = versionId;
                ctx.Response.ContentType = "application/xml";
                await ctx.Response.WriteAsync(resultXml.ToString(SaveOptions.DisableFormatting));
                return;
            }

            // AbortMultipartUpload: DELETE /{bucket}/{key}?uploadId=...
            if (HttpMethods.IsDelete(method) && query.TryGetValue("uploadId", out var abortUploadIdVals))
            {
                var uploadId = abortUploadIdVals.FirstOrDefault() ?? string.Empty;
                _multiparts.TryRemove(uploadId, out _);
                ctx.Response.StatusCode = StatusCodes.Status204NoContent;
                return;
            }

            // UploadPart: PUT /{bucket}/{key}?partNumber=N&uploadId=U
            if (HttpMethods.IsPut(method) && query.ContainsKey("uploadId") && query.ContainsKey("partNumber"))
            {
                var uploadId = query["uploadId"].FirstOrDefault() ?? string.Empty;
                var partNum = int.Parse(query["partNumber"].FirstOrDefault() ?? "0", CultureInfo.InvariantCulture);
                if (!_multiparts.TryGetValue(uploadId, out var active))
                {
                    await WriteS3ErrorAsync(ctx, StatusCodes.Status404NotFound, "NoSuchUpload", "Multipart upload not found.");
                    return;
                }

                var partBytes = await ReadRequestBodyBytesAsync(ctx.Request);
                var etag = $"\"{Convert.ToHexStringLower(MD5.HashData(partBytes))}\"";
                active.Parts[partNum] = (partBytes, etag);
                ctx.Response.StatusCode = StatusCodes.Status200OK;
                ctx.Response.Headers.ETag = etag;
                return;
            }

            // PutObject: PUT /{bucket}/{key}
            if (HttpMethods.IsPut(method))
            {
                var bytes = await ReadRequestBodyBytesAsync(ctx.Request);
                var ifNoneMatch = ctx.Request.Headers.IfNoneMatch.FirstOrDefault();
                var contentType = ctx.Request.ContentType ?? "application/octet-stream";
                var meta = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                foreach (var hdr in ctx.Request.Headers)
                {
                    if (hdr.Key.StartsWith("x-amz-meta-", StringComparison.OrdinalIgnoreCase))
                    {
                        meta[hdr.Key] = hdr.Value.ToString();
                    }
                }

                var etag = $"\"{Convert.ToHexStringLower(MD5.HashData(bytes))}\"";
                var versionId = $"v{Interlocked.Increment(ref _versionSeq)}";

                var preconditionFailed = false;
                lock (_conditionalLock)
                {
                    if (string.Equals(ifNoneMatch?.Trim(), "*", StringComparison.Ordinal) &&
                        _objects.ContainsKey(key))
                    {
                        preconditionFailed = true;
                    }
                    else
                    {
                        _objects[key] = new StoredS3Object(bytes, contentType, etag, versionId, DateTimeOffset.UtcNow, meta);
                    }
                }

                if (preconditionFailed)
                {
                    if (ForceConflict409)
                    {
                        await WriteS3ErrorAsync(
                            ctx,
                            StatusCodes.Status409Conflict,
                            "ConditionalRequestConflict",
                            "A conflicting conditional operation is currently in progress against this resource.");
                    }
                    else
                    {
                        await WriteS3ErrorAsync(
                            ctx,
                            StatusCodes.Status412PreconditionFailed,
                            "PreconditionFailed",
                            "At least one of the pre-conditions you specified did not hold.");
                    }

                    return;
                }

                ctx.Response.StatusCode = StatusCodes.Status200OK;
                ctx.Response.Headers.ETag = etag;
                ctx.Response.Headers["x-amz-version-id"] = versionId;
                return;
            }

            // HeadObject: HEAD /{bucket}/{key}
            if (HttpMethods.IsHead(method))
            {
                if (!_objects.TryGetValue(key, out var obj))
                {
                    ctx.Response.StatusCode = StatusCodes.Status404NotFound;
                    return;
                }

                ctx.Response.StatusCode = StatusCodes.Status200OK;
                ctx.Response.ContentType = obj.ContentType;
                ctx.Response.ContentLength = obj.Bytes.Length;
                ctx.Response.Headers.ETag = obj.ETag;
                ctx.Response.Headers.LastModified = obj.LastModifiedUtc.ToString("R", CultureInfo.InvariantCulture);
                ctx.Response.Headers["x-amz-version-id"] = obj.VersionId;
                foreach (var kvp in obj.Metadata)
                {
                    ctx.Response.Headers[kvp.Key] = kvp.Value;
                }

                return;
            }

            // GetObject: GET /{bucket}/{key} (+ Range)
            if (HttpMethods.IsGet(method))
            {
                if (!_objects.TryGetValue(key, out var obj))
                {
                    await WriteS3ErrorAsync(ctx, StatusCodes.Status404NotFound, "NoSuchKey", "The specified key does not exist.");
                    return;
                }

                ctx.Response.ContentType = obj.ContentType;
                ctx.Response.Headers.ETag = obj.ETag;
                ctx.Response.Headers.LastModified = obj.LastModifiedUtc.ToString("R", CultureInfo.InvariantCulture);
                ctx.Response.Headers["x-amz-version-id"] = obj.VersionId;
                foreach (var kvp in obj.Metadata)
                {
                    ctx.Response.Headers[kvp.Key] = kvp.Value;
                }

                var rangeHdr = ctx.Request.Headers.Range.FirstOrDefault();
                if (!string.IsNullOrWhiteSpace(rangeHdr) && rangeHdr.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
                {
                    var spec = rangeHdr["bytes=".Length..].Trim();
                    var dash = spec.IndexOf('-');
                    var start = long.Parse(spec[..dash], CultureInfo.InvariantCulture);
                    if (start < 0 || start >= obj.Bytes.Length)
                    {
                        await WriteS3ErrorAsync(
                            ctx,
                            StatusCodes.Status416RangeNotSatisfiable,
                            "InvalidRange",
                            "The requested range is not satisfiable.");
                        return;
                    }

                    var end = dash == spec.Length - 1
                        ? obj.Bytes.Length - 1
                        : Math.Min(obj.Bytes.Length - 1, long.Parse(spec[(dash + 1)..], CultureInfo.InvariantCulture));
                    var sliceLen = (int)(end - start + 1);

                    ctx.Response.StatusCode = StatusCodes.Status206PartialContent;
                    ctx.Response.Headers["Content-Range"] = string.Create(
                        CultureInfo.InvariantCulture,
                        $"bytes {start}-{end}/{obj.Bytes.Length}");
                    ctx.Response.ContentLength = sliceLen;
                    await ctx.Response.Body.WriteAsync(obj.Bytes.AsMemory((int)start, sliceLen));
                    return;
                }

                ctx.Response.StatusCode = StatusCodes.Status200OK;
                ctx.Response.ContentLength = obj.Bytes.Length;
                await ctx.Response.Body.WriteAsync(obj.Bytes);
                return;
            }

            // DeleteObject: DELETE /{bucket}/{key}
            if (HttpMethods.IsDelete(method))
            {
                _objects.TryRemove(key, out _);
                ctx.Response.StatusCode = StatusCodes.Status204NoContent;
                return;
            }

            ctx.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
        }

        private async Task HandleListMultipartUploadsAsync(HttpContext ctx, string bucket, string prefix)
        {
            var keyMarker = ctx.Request.Query["key-marker"].FirstOrDefault() ?? string.Empty;
            var uploadIdMarker = ctx.Request.Query["upload-id-marker"].FirstOrDefault() ?? string.Empty;
            var requestedMax = int.TryParse(ctx.Request.Query["max-uploads"].FirstOrDefault(), NumberStyles.None, CultureInfo.InvariantCulture, out var m) && m > 0
                ? m
                : 1000;
            var pageLimit = Math.Min(requestedMax, MaxUploadsPageSize);

            var ordered = _multiparts.Values
                .Where(u => u.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(static u => u.Key, StringComparer.Ordinal)
                .ThenBy(static u => u.UploadId, StringComparer.Ordinal)
                .Where(u =>
                    string.IsNullOrEmpty(keyMarker) ||
                    string.CompareOrdinal(u.Key, keyMarker) > 0 ||
                    (string.Equals(u.Key, keyMarker, StringComparison.Ordinal) &&
                     string.CompareOrdinal(u.UploadId, uploadIdMarker) > 0))
                .ToList();

            var isTruncated = ordered.Count > pageLimit;
            var page = ordered.Take(pageLimit).ToList();

            var ns = XNamespace.Get("http://s3.amazonaws.com/doc/2006-03-01/");
            var root = new XElement(
                ns + "ListMultipartUploadsResult",
                new XElement(ns + "Bucket", bucket),
                new XElement(ns + "Prefix", prefix),
                new XElement(ns + "IsTruncated", isTruncated ? "true" : "false"));

            if (isTruncated && page.Count > 0)
            {
                root.Add(new XElement(ns + "NextKeyMarker", page[^1].Key));
                root.Add(new XElement(ns + "NextUploadIdMarker", page[^1].UploadId));
            }

            foreach (var u in page)
            {
                root.Add(new XElement(
                    ns + "Upload",
                    new XElement(ns + "Key", u.Key),
                    new XElement(ns + "UploadId", u.UploadId),
                    new XElement(ns + "Initiated", u.InitiatedUtc.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture))));
            }

            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/xml";
            await ctx.Response.WriteAsync(root.ToString(SaveOptions.DisableFormatting));
        }

        private async Task HandleListObjectsV2Async(HttpContext ctx, string bucket, string prefix)
        {
            var delimiter = ctx.Request.Query["delimiter"].FirstOrDefault();
            var matching = _objects
                .Where(kvp => kvp.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(static kvp => kvp.Key, StringComparer.Ordinal)
                .ToList();

            var ns = XNamespace.Get("http://s3.amazonaws.com/doc/2006-03-01/");
            var commonPrefixes = new SortedSet<string>(StringComparer.Ordinal);
            var directContents = new List<KeyValuePair<string, StoredS3Object>>();

            if (!string.IsNullOrEmpty(delimiter))
            {
                foreach (var kvp in matching)
                {
                    var rest = kvp.Key[prefix.Length..];
                    var idx = rest.IndexOf(delimiter, StringComparison.Ordinal);
                    if (idx >= 0)
                    {
                        commonPrefixes.Add(prefix + rest[..(idx + delimiter.Length)]);
                    }
                    else
                    {
                        directContents.Add(kvp);
                    }
                }
            }
            else
            {
                directContents.AddRange(matching);
            }

            var root = new XElement(
                ns + "ListBucketResult",
                new XElement(ns + "Name", bucket),
                new XElement(ns + "Prefix", prefix),
                new XElement(ns + "KeyCount", directContents.Count + commonPrefixes.Count),
                new XElement(ns + "MaxKeys", 1000),
                new XElement(ns + "IsTruncated", "false"));

            foreach (var kvp in directContents)
            {
                root.Add(new XElement(
                    ns + "Contents",
                    new XElement(ns + "Key", kvp.Key),
                    new XElement(ns + "LastModified", kvp.Value.LastModifiedUtc.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture)),
                    new XElement(ns + "ETag", kvp.Value.ETag),
                    new XElement(ns + "Size", kvp.Value.Bytes.Length)));
            }

            foreach (var cp in commonPrefixes)
            {
                root.Add(new XElement(ns + "CommonPrefixes", new XElement(ns + "Prefix", cp)));
            }

            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/xml";
            await ctx.Response.WriteAsync(root.ToString(SaveOptions.DisableFormatting));
        }

        private static async Task<byte[]> ReadRequestBodyBytesAsync(HttpRequest request)
        {
            using var ms = new MemoryStream();
            await request.Body.CopyToAsync(ms);
            return ms.ToArray();
        }

        private static async Task WriteS3ErrorAsync(HttpContext ctx, int statusCode, string code, string message)
        {
            var xml = new XElement("Error", new XElement("Code", code), new XElement("Message", message));
            ctx.Response.StatusCode = statusCode;
            ctx.Response.ContentType = "application/xml";
            await ctx.Response.WriteAsync(xml.ToString(SaveOptions.DisableFormatting));
        }

        private sealed record StoredS3Object(
            byte[] Bytes,
            string ContentType,
            string ETag,
            string VersionId,
            DateTimeOffset LastModifiedUtc,
            Dictionary<string, string> Metadata);

        private sealed class ActiveMultipart(string uploadId, string key, string contentType)
        {
            public string UploadId => uploadId;
            public string Key => key;
            public string ContentType => contentType;
            public DateTimeOffset InitiatedUtc { get; set; } = DateTimeOffset.UtcNow;
            public ConcurrentDictionary<int, (byte[] Bytes, string ETag)> Parts { get; } = new();
        }
    }
}
