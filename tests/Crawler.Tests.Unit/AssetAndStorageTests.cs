using System.Buffers.Binary;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Assets;
using Crawler.Assets.Catalog;
using Crawler.Assets.Packing;
using Crawler.Scheduling.Resources;
using Crawler.Transport.Downloader;
using Crawler.Transport.Playwright;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class AssetAndStorageTests
{
    [Theory]
    [InlineData("../secret.bin")]
    [InlineData("a/../b.bin")]
    [InlineData("..")]
    [InlineData(".")]
    [InlineData("/leading.bin")]
    [InlineData("trailing.bin/")]
    [InlineData("a//b.bin")]
    [InlineData(@"back\slash.bin")]
    [InlineData("null\0byte.bin")]
    [InlineData("ctrl\nline.bin")]
    [InlineData("ctrl\rline.bin")]
    [InlineData("ads:stream.bin")]
    [InlineData("CON")]
    [InlineData("con.txt")]
    [InlineData("CON .txt")]
    [InlineData("NUL .bin")]
    [InlineData("PRN")]
    [InlineData("AUX.bin")]
    [InlineData("NUL")]
    [InlineData("COM1")]
    [InlineData("com9.dat")]
    [InlineData("LPT1")]
    [InlineData("lpt9.jpg")]
    [InlineData("trailingdot.")]
    [InlineData("trailingspace ")]
    [InlineData(" leadingspace")]
    public void ObjectKey_RejectsTraversalNullBytesControlCharsAndWindowsReservedNames(string badKey)
    {
        var tenant = new TenantId("tenant-a");
        Assert.Throws<ArgumentException>(() => new ObjectKey(tenant, "assets", badKey));
    }

    [Fact]
    public void ObjectKey_RejectsOverlongKeyAndEnforcesBijectivePerTenantIsolation()
    {
        var tenantA = new TenantId("tenant-a");
        var tenantB = new TenantId("tenant-b");
        var overlong = new string('a', ObjectKey.MaxKeyLength + 1);
        Assert.Throws<ArgumentException>(() => new ObjectKey(tenantA, "assets", overlong));

        var maxAllowed = new string('a', ObjectKey.MaxKeyLength);
        var validMax = new ObjectKey(tenantA, "assets", maxAllowed);
        Assert.Equal($"tenants/tenant-a/assets/{maxAllowed}", validMax.FullObjectPath);

        // Same relative key across different tenants produces strictly isolated tenant prefixes.
        var keyA = new ObjectKey(tenantA, "assets", "2026/item.png");
        var keyB = new ObjectKey(tenantB, "assets", "2026/item.png");
        Assert.NotEqual(keyA.FullObjectPath, keyB.FullObjectPath);
        Assert.StartsWith("tenants/tenant-a/", keyA.FullObjectPath, StringComparison.Ordinal);
        Assert.StartsWith("tenants/tenant-b/", keyB.FullObjectPath, StringComparison.Ordinal);

        // Reserved device name as TenantId and delimiter-bearing TenantIds remain collision-free and round-trippable!
        var reservedTenant = new TenantId("CON");
        var slashTenant = new TenantId("org/sub");
        var tildeTenant = new TenantId("org~2Fsub");

        var kReserved = new ObjectKey(reservedTenant, "staging", "file1.bin");
        var kSlash = new ObjectKey(slashTenant, "staging", "file1.bin");
        var kTilde = new ObjectKey(tildeTenant, "staging", "file1.bin");

        Assert.False(ObjectKey.IsWindowsReservedSegment(kReserved.EscapedTenantId));
        Assert.NotEqual(kSlash.FullObjectPath, kTilde.FullObjectPath);
        Assert.True(ObjectKey.TryParseFullPath(kReserved.FullObjectPath, out var parsedReserved));
        Assert.Equal(kReserved, parsedReserved);
        Assert.True(ObjectKey.TryParseFullPath(kSlash.FullObjectPath, out var parsedSlash));
        Assert.Equal(kSlash, parsedSlash);
        Assert.True(ObjectKey.TryParseFullPath(kTilde.FullObjectPath, out var parsedTilde));
        Assert.Equal(kTilde, parsedTilde);

        // WP05-15: Invalid UTF-8 byte escape sequences in tenant segment MUST be rejected strictly (no U+FFFD replacement!).
        Assert.False(ObjectKey.TryUnescapeTenantSegment("bad~FF~FE", out _));
        Assert.False(ObjectKey.TryUnescapeTenantSegment("~C0~AF", out _));
        Assert.False(ObjectKey.TryParseFullPath("tenants/bad~FF~FE/assets/file.bin", out _));
    }

    [Fact]
    public void AssetDownloadEngine_Rfc9110StrongETagAndContentRangeValidation()
    {
        Assert.True(AssetDownloadEngine.IsStrongETag("\"abc123\""));
        Assert.False(AssetDownloadEngine.IsStrongETag("W/\"abc123\""));
        Assert.False(AssetDownloadEngine.IsStrongETag("w/\"abc123\""));
        Assert.False(AssetDownloadEngine.IsStrongETag("abc123"));
        Assert.False(AssetDownloadEngine.IsStrongETag(null));
        Assert.False(AssetDownloadEngine.IsStrongETag(" "));

        Assert.True(AssetDownloadEngine.TryParseContentRange("bytes 1024-2047/4096", out var s, out var e, out var t));
        Assert.Equal(1024, s);
        Assert.Equal(2047, e);
        Assert.Equal(4096, t);

        Assert.False(AssetDownloadEngine.TryParseContentRange("bytes 1024-2047/*", out _, out _, out _));
        Assert.False(AssetDownloadEngine.TryParseContentRange("bytes 2048-1024/4096", out _, out _, out _));
        Assert.False(AssetDownloadEngine.TryParseContentRange("bytes 0-4096/4096", out _, out _, out _));
        Assert.False(AssetDownloadEngine.TryParseContentRange("items 0-10/20", out _, out _, out _));
    }

    [Fact]
    public async Task AssetPack_ReadsOnlyExactEntryByteRange_VerifiesIndexAndDetectsSingleByteTampering()
    {
        var spyStore = new SpyInMemoryObjectStore("spy-pack-store");
        var tenant = new TenantId("tenant-pack");
        var packKey = new ObjectKey(tenant, "packs", "pack-001.cpack");

        var rng = new Random(20261218);
        var entries = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        var indexEntries = new List<PackIndexEntry>();

        using (var writer = new AssetPackWriter("pack-001", new AssetPackOptions { TargetPackBytes = 4 * 1024 * 1024 }))
        {
            for (var i = 0; i < 12; i++)
            {
                var payload = new byte[4096 + (i * 137)];
                rng.NextBytes(payload);
                var keyId = $"img-{i:D3}.bin";
                entries[keyId] = payload;
                indexEntries.Add(writer.AddEntry(keyId, payload));
            }

            var manifest = await writer.SealAndPublishAsync(spyStore, packKey);
            Assert.Equal(12, manifest.Entries.Count);
            Assert.True(manifest.TotalBytes > 50_000);
        }

        // 1. Read sparse index via range requests ONLY (footer 64B + index bytes << total pack bytes).
        spyStore.ResetCounters();
        var readIndex = await AssetPackReader.ReadIndexAsync(spyStore, packKey, "pack-001");
        Assert.Equal(12, readIndex.Count);
        Assert.Equal(2, spyStore.RangeReadCalls.Count);
        Assert.True(spyStore.TotalRangeBytesRead < 4096, $"Index lookup read too many bytes: {spyStore.TotalRangeBytesRead}");

        // 2. Random access read of a single entry in the middle reads ONLY [entry.Offset, entry.Offset + entry.Length)!
        var target = readIndex[7];
        spyStore.ResetCounters();
        var fetched = await AssetPackReader.ReadEntryAsync(spyStore, packKey, target);
        Assert.Equal(entries[target.KeyId], fetched);
        Assert.Single(spyStore.RangeReadCalls);
        Assert.Equal(target.Offset, spyStore.RangeReadCalls[0].Offset);
        Assert.Equal(target.Length, spyStore.RangeReadCalls[0].Length);
        Assert.Equal(target.Length, spyStore.TotalRangeBytesRead);

        // 3. Full pack integrity passes on untampered pack.
        await AssetPackReader.VerifyPackIntegrityAsync(spyStore, packKey);

        // 4. Flip a single byte inside entry #7 -> both ReadEntryAsync and VerifyPackIntegrityAsync MUST detect tampering!
        spyStore.FlipByte(packKey, target.Offset + 123);

        var entryTamperEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await AssetPackReader.ReadEntryAsync(spyStore, packKey, target));
        Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, entryTamperEx.ErrorKind);

        var packTamperEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await AssetPackReader.VerifyPackIntegrityAsync(spyStore, packKey));
        Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, packTamperEx.ErrorKind);
    }

    [Fact]
    public async Task PlaywrightBrowserTransport_RejectsSsrfBeforeLaunch_EnforcesBrowserSlotLimit_AndThrowsHonestBinaryUnavailable()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BrowserSlot, limit: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 512L * 1024 * 1024));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 100, burstCapacity: 100, windowSeconds: 1));

        using var governor = new ClusterResourceGovernor(authority);
        var missingPath = Path.Combine(Path.GetTempPath(), $"definitely-missing-chromium-{Guid.NewGuid():N}.exe");

        await using var browserTransport = new PlaywrightBrowserTransport(
            governor,
            StrictDefaultUriSafetyChecker.Instance,
            new PlaywrightBrowserOptions
            {
                MaxConcurrentContexts = 1,
                ExecutablePath = missingPath,
            });

        // 1. Explicit availability probe reports missing executable honestly.
        var probe = await browserTransport.ProbeBrowserAvailabilityAsync();
        Assert.False(probe.IsAvailable);
        Assert.Contains("playwright install", probe.Reason, StringComparison.OrdinalIgnoreCase);

        // 2. SSRF URL is rejected BEFORE acquiring BrowserSlot or launching browser!
        var tenant = new TenantId("tenant-pw");
        var ssrfReq = new BrowserFetchRequest(
            new Uri("http://169.254.169.254/latest/meta-data/"),
            tenant,
            "src-pw");
        var ssrfEx = await Assert.ThrowsAsync<UriSafetyException>(async () => await browserTransport.FetchAsync(ssrfReq));
        Assert.Equal(ErrorCategory.SsrfBlocked, ssrfEx.Category);
        Assert.Equal(0, governor.TotalConcurrencyPermitsGranted);

        // 3. With BrowserSlot held by another caller, FetchAsync is blocked by bounded BrowserSlot admission!
        var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-pw", domain: "example.com", taskClass: "browser");
        await using (var heldSlot = await governor.AcquireAsync(new ResourceReservationRequest(scope, ResourceKind.BrowserSlot, 1)))
        {
            var blockedReq = new BrowserFetchRequest(
                new Uri("https://example.com/"),
                tenant,
                "src-pw",
                resourceScope: scope,
                options: new BrowserFetchOptions(
                    navigationTimeout: TimeSpan.FromMilliseconds(150),
                    overallDeadline: TimeSpan.FromMilliseconds(150)));

            var admissionEx = await Assert.ThrowsAsync<ResourceAdmissionException>(
                async () => await browserTransport.FetchAsync(blockedReq));
            Assert.Equal(ErrorCategory.ResourceExhausted, admissionEx.Category);
        }

        // 4. Once BrowserSlot is free, FetchAsync acquires slot, checks binary availability, throws honest BrowserBinaryUnavailableException,
        //    AND releases BrowserSlot cleanly back to 0 in-flight!
        var missingBinReq = new BrowserFetchRequest(
            new Uri("https://example.com/"),
            tenant,
            "src-pw",
            resourceScope: scope);
        await Assert.ThrowsAsync<BrowserBinaryUnavailableException>(
            async () => await browserTransport.FetchAsync(missingBinReq));

        var snap = await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BrowserSlot);
        Assert.Equal(0, snap.InFlight);
        Assert.Equal(0, browserTransport.ActiveContexts);
    }

    [Fact]
    public async Task BezzadDownloaderTransportAdapter_ClampsChunks_RejectsSsrfBeforeAdmission_AndReleasesPermitsOnFailure()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 2));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 8));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 100, burstCapacity: 100, windowSeconds: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 32L * 1024 * 1024));

        using var governor = new ClusterResourceGovernor(authority);
        var adapter = new BezzadDownloaderTransportAdapter(
            governor,
            StrictDefaultUriSafetyChecker.Instance,
            new DownloaderAdapterOptions
            {
                DefaultChunks = 2,
                MaxChunks = 3,
                MaxRetries = 0,
            });

        // 1. Chunk cap clamping bounds hidden nested concurrency strictly to [1, MaxChunks].
        Assert.Equal(2, adapter.ClampChunkCount(null));
        Assert.Equal(1, adapter.ClampChunkCount(0));
        Assert.Equal(1, adapter.ClampChunkCount(-5));
        Assert.Equal(3, adapter.ClampChunkCount(64));

        // 2. SSRF target is rejected BEFORE touching IResourceGovernor!
        var tenant = new TenantId("tenant-dl");
        var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-dl", taskClass: "asset");
        var tmpFile = Path.Combine(Path.GetTempPath(), $"dl-unit-{Guid.NewGuid():N}.bin");

        var ssrfReq = new AssetDownloadTransportRequest(
            new Uri("http://169.254.169.254/latest/meta-data/"),
            tenant,
            "src-dl",
            scope,
            Headers: [],
            MaxBytes: 1024 * 1024,
            RequestedChunks: 16,
            Timeout: TimeSpan.FromSeconds(5));

        var ssrfEx = await Assert.ThrowsAsync<UriSafetyException>(
            async () => await adapter.DownloadToFileAsync(ssrfReq, tmpFile));
        Assert.Equal(ErrorCategory.SsrfBlocked, ssrfEx.Category);
        Assert.Equal(0, governor.TotalConcurrencyPermitsGranted);

        // 3. Against a deliberately closed local loopback port (allowed by test checker), download fails AND releases ALL permits back to 0!
        var allowLocalAdapter = new BezzadDownloaderTransportAdapter(
            governor,
            new DelegateUriSafetyChecker(static _ => { }),
            new DownloaderAdapterOptions
            {
                DefaultChunks = 2,
                MaxChunks = 3,
                MaxRetries = 0,
                BlockTimeout = TimeSpan.FromSeconds(2),
            });

        var unreachableReq = new AssetDownloadTransportRequest(
            new Uri("http://127.0.0.1:1/unreachable.bin"),
            tenant,
            "src-dl",
            scope,
            Headers: [],
            MaxBytes: 1024 * 1024,
            RequestedChunks: 10,
            Timeout: TimeSpan.FromSeconds(3));

        await Assert.ThrowsAnyAsync<Exception>(
            async () => await allowLocalAdapter.DownloadToFileAsync(unreachableReq, tmpFile));

        Assert.False(File.Exists(tmpFile));
        Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
        Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
        Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes)).InFlight);
    }

    [Fact]
    public async Task WP05_09_AssetPackReader_HandlesOneByteShortReads_RejectsOverflowHugeCountAndBounds_AndWriterEnforcesExactCap()
    {
        var spyStore = new SpyInMemoryObjectStore("spy-pack-wp0509");
        var tenant = new TenantId("tenant-pack-09");
        var packKey = new ObjectKey(tenant, "packs", "exact-cap.cpack");

        // 1. AssetPackWriter exact sparse-index sizing: entry that fits exact TargetPackBytes succeeds; +1 byte fails!
        // Header(16) + payload(100) + index(4 + 49 + 5 = 58) + footer(64) = 238 bytes!
        using (var exactWriter = new AssetPackWriter("exact-pack", new AssetPackOptions { TargetPackBytes = 238 }))
        {
            var payload = new byte[100];
            new Random(7).NextBytes(payload);
            exactWriter.AddEntry("key01", payload);
            Assert.Throws<InvalidOperationException>(() => exactWriter.AddEntry("k2", new byte[1]));
            var manifest = await exactWriter.SealAndPublishAsync(spyStore, packKey);
            Assert.Equal(238, manifest.TotalBytes);
        }

        // 2. VerifyPackIntegrityAsync MUST succeed even when GetRangeAsync returns 1 byte per ReadAsync call!
        spyStore.ForceOneByteReads = true;
        await AssetPackReader.VerifyPackIntegrityAsync(spyStore, packKey);
        spyStore.ForceOneByteReads = false;

        // 3. Crafted huge entry count (int.MaxValue) MUST fail cleanly without OOM!
        var hugeCountKey = new ObjectKey(tenant, "packs", "huge-count.cpack");
        var hugeIndex = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(hugeIndex, int.MaxValue);
        spyStore.SetRawBytes(hugeCountKey, BuildSyntheticPack(hugeIndex, expectedCountInFooter: int.MaxValue));
        var hugeEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await AssetPackReader.ReadIndexAsync(spyStore, hugeCountKey, "huge-count"));
        Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, hugeEx.ErrorKind);

        // 4. Crafted overflowing keyLen (int.MaxValue - 10) MUST be rejected via overflow-safe subtraction!
        var overflowKey = new ObjectKey(tenant, "packs", "overflow-keylen.cpack");
        var overflowIndex = new byte[64];
        BinaryPrimitives.WriteInt32LittleEndian(overflowIndex.AsSpan(0, 4), 1);
        BinaryPrimitives.WriteInt32LittleEndian(overflowIndex.AsSpan(4, 4), int.MaxValue - 10);
        spyStore.SetRawBytes(overflowKey, BuildSyntheticPack(overflowIndex, expectedCountInFooter: 1));
        var overflowEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await AssetPackReader.ReadIndexAsync(spyStore, overflowKey, "overflow"));
        Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, overflowEx.ErrorKind);

        // 5. Crafted out-of-bounds entry payload offset (> indexOffset - length) MUST be rejected!
        var oobKey = new ObjectKey(tenant, "packs", "oob-entry.cpack");
        var oobIndex = new byte[4 + 4 + 3 + 8 + 4 + 32 + 1];
        BinaryPrimitives.WriteInt32LittleEndian(oobIndex.AsSpan(0, 4), 1);
        BinaryPrimitives.WriteInt32LittleEndian(oobIndex.AsSpan(4, 4), 3);
        Encoding.UTF8.GetBytes("abc").CopyTo(oobIndex, 8);
        BinaryPrimitives.WriteInt64LittleEndian(oobIndex.AsSpan(11, 8), 16); // valid start
        BinaryPrimitives.WriteInt32LittleEndian(oobIndex.AsSpan(19, 4), 9999); // exceeds indexOffset (16)!
        oobIndex[^1] = (byte)AssetPackCodec.Raw;
        spyStore.SetRawBytes(oobKey, BuildSyntheticPack(oobIndex, expectedCountInFooter: 1));
        var oobEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await AssetPackReader.ReadIndexAsync(spyStore, oobKey, "oob"));
        Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, oobEx.ErrorKind);

        // 6. Crafted trailing garbage bytes in sparse index MUST be rejected!
        var trailingKey = new ObjectKey(tenant, "packs", "trailing-index.cpack");
        var trailingIndex = new byte[4 + 4 + 3 + 8 + 4 + 32 + 1 + 4];
        BinaryPrimitives.WriteInt32LittleEndian(trailingIndex.AsSpan(0, 4), 1);
        BinaryPrimitives.WriteInt32LittleEndian(trailingIndex.AsSpan(4, 4), 3);
        Encoding.UTF8.GetBytes("abc").CopyTo(trailingIndex, 8);
        BinaryPrimitives.WriteInt64LittleEndian(trailingIndex.AsSpan(11, 8), 16);
        BinaryPrimitives.WriteInt32LittleEndian(trailingIndex.AsSpan(19, 4), 0);
        trailingIndex[55] = (byte)AssetPackCodec.Raw;
        spyStore.SetRawBytes(trailingKey, BuildSyntheticPack(trailingIndex, expectedCountInFooter: 1));
        var trailingEx = await Assert.ThrowsAsync<ObjectStoreException>(
            async () => await AssetPackReader.ReadIndexAsync(spyStore, trailingKey, "trailing"));
        Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, trailingEx.ErrorKind);
    }

    [Fact]
    public async Task WP05_03_PlaywrightEgressProxy_BlocksRedirectSsrf_DnsRebinding_WebSocket_AndMetersEveryRequest()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 1000, burstCapacity: 1000, windowSeconds: 1));
        using var governor = new ClusterResourceGovernor(authority);

        // Lightweight local raw TCP/HTTP responder serving /ok, /sub.js, /redirect-ssrf, and /sub-redirect-ssrf.
        using var upstreamListener = new TcpListener(IPAddress.Loopback, 0);
        upstreamListener.Start();
        var upstreamPort = ((IPEndPoint)upstreamListener.LocalEndpoint).Port;
        using var upstreamCts = new CancellationTokenSource();
        long upstreamHits = 0;

        var upstreamTask = Task.Run(async () =>
        {
            while (!upstreamCts.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await upstreamListener.AcceptTcpClientAsync(upstreamCts.Token);
                }
                catch
                {
                    break;
                }

                _ = Task.Run(async () =>
                {
                    using (client)
                    using (var stream = client.GetStream())
                    {
                        var buf = new byte[4096];
                        var read = await stream.ReadAsync(buf);
                        if (read <= 0)
                        {
                            return;
                        }

                        Interlocked.Increment(ref upstreamHits);
                        var firstLine = Encoding.ASCII.GetString(buf, 0, read).Split("\r\n")[0];
                        var path = firstLine.Split(' ')[1];
                        string response = path switch
                        {
                            "/redirect-ssrf" => "HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/meta-data/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            "/sub-redirect-ssrf" => "HTTP/1.1 302 Found\r\nLocation: http://10.0.0.1/internal.js\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            _ => "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        };
                        var respBytes = Encoding.ASCII.GetBytes(response);
                        await stream.WriteAsync(respBytes);
                    }
                });
            }
        });

        // Allow loopback upstreamPort AND rebind.example.test URI, while blocking 169.254.169.254 & 10.0.0.1!
        var checker = new DelegateUriSafetyChecker(
            validate: uri =>
            {
                if (uri.IdnHost.Equals("169.254.169.254", StringComparison.OrdinalIgnoreCase) ||
                    uri.IdnHost.StartsWith("10.", StringComparison.OrdinalIgnoreCase))
                {
                    throw new UriSafetyException($"Blocked SSRF URI {uri}");
                }
            },
            validateHostName: (host, _) =>
            {
                if (host.Equals("169.254.169.254", StringComparison.OrdinalIgnoreCase))
                {
                    throw new UriSafetyException($"Blocked host {host}");
                }
            },
            validateAddress: (ip, _) =>
            {
                var bytes = ip.GetAddressBytes();
                if (bytes.Length == 4 && (bytes[0] == 10 || (bytes[0] == 169 && bytes[1] == 254)))
                {
                    throw new UriSafetyException($"Blocked resolved IP {ip}");
                }
            });

        await using var proxy = new PlaywrightEgressProxy(
            governor,
            dnsResolver: (host, _) =>
                host.Equals("rebind.example.test", StringComparison.OrdinalIgnoreCase)
                    ? ValueTask.FromResult<IPAddress[]>([IPAddress.Parse("10.0.0.1")])
                    : ValueTask.FromResult<IPAddress[]>([IPAddress.Loopback]));

        var tenant = new TenantId("tenant-proxy");
        var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-proxy", taskClass: "browser");
        using var lease = proxy.RegisterSession(checker, BrowserFetchOptions.Default, scope);

        // 1. Unauthenticated proxy call -> 407 Proxy Authentication Required!
        using (var unauthHandler = new SocketsHttpHandler { Proxy = new WebProxy(lease.ProxyUri), UseProxy = true, AllowAutoRedirect = false })
        using (var unauthClient = new HttpClient(unauthHandler))
        {
            using var resp407 = await unauthClient.GetAsync($"http://127.0.0.1:{upstreamPort}/ok");
            Assert.Equal(HttpStatusCode.ProxyAuthenticationRequired, resp407.StatusCode);
        }

        using var authedHandler = new SocketsHttpHandler
        {
            Proxy = new WebProxy(lease.ProxyUri)
            {
                Credentials = new NetworkCredential(lease.Username, lease.Password),
            },
            UseProxy = true,
            AllowAutoRedirect = false,
        };
        using var client = new HttpClient(authedHandler);

        // 2. Main-frame 302 -> 169.254.169.254 MUST be blocked by proxy with 403 + X-Crawler-Ssrf-Blocked: redirect!
        using (var redirResp = await client.GetAsync($"http://127.0.0.1:{upstreamPort}/redirect-ssrf"))
        {
            Assert.Equal(HttpStatusCode.Forbidden, redirResp.StatusCode);
            Assert.True(redirResp.Headers.TryGetValues("X-Crawler-Ssrf-Blocked", out var vals) && vals.Contains("redirect"));
        }

        // 3. Subresource 302 -> 10.0.0.1 MUST be blocked by proxy with 403!
        using (var subRedirResp = await client.GetAsync($"http://127.0.0.1:{upstreamPort}/sub-redirect-ssrf"))
        {
            Assert.Equal(HttpStatusCode.Forbidden, subRedirResp.StatusCode);
        }

        // 4. DNS-rebinding hostname resolving to 10.0.0.1 MUST be blocked in ConnectCallback BEFORE socket connect!
        using (var dnsResp = await client.GetAsync($"http://rebind.example.test:{upstreamPort}/secret"))
        {
            Assert.Equal(HttpStatusCode.Forbidden, dnsResp.StatusCode);
            Assert.True(dnsResp.Headers.TryGetValues("X-Crawler-Ssrf-Blocked", out var vals) && vals.Contains("dns"));
        }

        // 5. WebSocket upgrade request MUST be fail-closed blocked with 403 + X-Crawler-Ssrf-Blocked: websocket!
        using (var wsReq = new HttpRequestMessage(HttpMethod.Get, $"http://127.0.0.1:{upstreamPort}/ws"))
        {
            wsReq.Headers.TryAddWithoutValidation("Upgrade", "websocket");
            wsReq.Headers.TryAddWithoutValidation("Connection", "Upgrade");
            wsReq.Headers.TryAddWithoutValidation("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            using var wsResp = await client.SendAsync(wsReq);
            Assert.Equal(HttpStatusCode.Forbidden, wsResp.StatusCode);
            Assert.True(wsResp.Headers.TryGetValues("X-Crawler-Ssrf-Blocked", out var vals) && vals.Contains("websocket"));
        }

        // 6. Valid main + 2 subresource requests each consume exact RequestRate(1)!
        var rateBefore = governor.TotalRateTokensConsumed;
        using (var ok1 = await client.GetAsync($"http://127.0.0.1:{upstreamPort}/ok"))
        {
            Assert.Equal(HttpStatusCode.OK, ok1.StatusCode);
        }

        using (var ok2 = await client.GetAsync($"http://127.0.0.1:{upstreamPort}/sub.js"))
        {
            Assert.Equal(HttpStatusCode.OK, ok2.StatusCode);
        }

        using (var ok3 = await client.GetAsync($"http://127.0.0.1:{upstreamPort}/sub2.css"))
        {
            Assert.Equal(HttpStatusCode.OK, ok3.StatusCode);
        }

        Assert.Equal(3, governor.TotalRateTokensConsumed - rateBefore);
        Assert.True(proxy.BlockedRequestCount >= 4);

        await upstreamCts.CancelAsync();
        upstreamListener.Stop();
        try
        {
            await upstreamTask;
        }
        catch
        {
            // Listener stopped cleanly.
        }
    }

    [Fact]
    public async Task WP05_13_PlaywrightBrowserTransport_RejectsNonGetAndBodyBearingPreparedRequests()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        using var governor = new ClusterResourceGovernor(authority);
        await using var browser = new PlaywrightBrowserTransport(governor, StrictDefaultUriSafetyChecker.Instance);

        var ctx = new Crawler.Abstractions.Ports.TransportContext(
            new RunId("run-pw"),
            new GlobalTaskId(1),
            AttemptEpoch.Initial,
            new TenantId("tenant-pw"),
            "src-pw",
            SessionId: null,
            MaxBufferedBytes: 1024 * 1024);

        using var postReq = new PreparedRequest("POST", new Uri("https://example.com/submit"), "src-pw");
        var postEx = await Assert.ThrowsAsync<BrowserTransportException>(
            async () => await browser.SendAsync(postReq, ctx));
        Assert.Equal(ErrorCategory.PermanentClient4xx, postEx.Category);

        using var bodyReq = new PreparedRequest(
            "GET",
            new Uri("https://example.com/get-with-body"),
            "src-pw",
            bodyBytes: Encoding.UTF8.GetBytes("body"));
        var bodyEx = await Assert.ThrowsAsync<BrowserTransportException>(
            async () => await browser.SendAsync(bodyReq, ctx));
        Assert.Equal(ErrorCategory.PermanentClient4xx, bodyEx.Category);
    }

    [Fact]
    public async Task WP05_04_BezzadDownloaderTransportAdapter_BlocksDnsRebindingToPrivateIp()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 2));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 100, burstCapacity: 100, windowSeconds: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 16L * 1024 * 1024));
        using var governor = new ClusterResourceGovernor(authority);

        var adapter = new BezzadDownloaderTransportAdapter(
            governor,
            StrictDefaultUriSafetyChecker.Instance,
            new DownloaderAdapterOptions
            {
                DefaultChunks = 1,
                MaxChunks = 2,
                MaxRetries = 0,
                DnsResolver = static (_, _) => ValueTask.FromResult<IPAddress[]>([IPAddress.Parse("10.0.0.1")]),
            });

        var tenant = new TenantId("tenant-rebind");
        var tmpFile = Path.Combine(Path.GetTempPath(), $"rebind-{Guid.NewGuid():N}.bin");
        var req = new AssetDownloadTransportRequest(
            new Uri("http://rebind.example.com/file.bin"),
            tenant,
            "src-rebind",
            new ResourceScopeVector(tenantId: tenant, sourceId: "src-rebind", taskClass: "asset"),
            Headers: [],
            MaxBytes: 1024 * 1024,
            RequestedChunks: 1,
            Timeout: TimeSpan.FromSeconds(5));

        var ex = await Assert.ThrowsAnyAsync<Exception>(async () => await adapter.DownloadToFileAsync(req, tmpFile));
        Assert.True(
            ex is IClassifiedCrawlerException { Category: ErrorCategory.SsrfBlocked },
            $"Expected SsrfBlocked on DNS rebinding, got {ex.GetType().Name}: {ex.Message}");
        Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.FileSlot)).InFlight);
        Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight);
    }

    [Fact]
    public async Task WP05_06_07_11_12_15_AssetDownloadEngine_StagedRelease_MultipartAutoScale_206Guards_ErrorMapping_AndStaleCleanup()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 100, burstCapacity: 100, windowSeconds: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 32L * 1024 * 1024));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.DiskStagingBytes, limit: 32L * 1024 * 1024));
        using var governor = new ClusterResourceGovernor(authority);

        var tempStaging = Path.Combine(Path.GetTempPath(), $"crawler-v7-unit-eng-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempStaging);
        try
        {
            var spyStore = new SpyInMemoryObjectStore("spy-engine");
            var catalog = new InMemoryAssetCatalogStore();
            var tenant = new TenantId("tenant-eng");
            var allowAll = new DelegateUriSafetyChecker(static _ => { });

            // 1. WP05-07: RequestConcurrency MUST be released (InFlight == 0) BEFORE slow IObjectStore.PutAsync executes!
            var smallPayload = Encoding.UTF8.GetBytes("hello-staged-release-world");
            long observedReqConcurrencyDuringPut = -1;
            spyStore.OnPutObservedAsync = async () =>
            {
                var snap = await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency);
                observedReqConcurrencyDuringPut = snap.InFlight;
            };

            var stubTransport = new StubHttpTransport((_, _) =>
                new CrawlResponse(
                    new TransportMetadata(200, new Uri("http://example.test/small.bin"), contentLength: smallPayload.Length, eTag: "\"s1\""),
                    new StreamingResponseBody(new MemoryStream(smallPayload, writable: false))));

            var engine = new AssetDownloadEngine(
                stubTransport,
                spyStore,
                catalog,
                governor,
                allowAll,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    SmallFileThresholdBytes = 64 * 1024,
                    DefaultMaxAssetBytes = 50_000,
                    MultipartUploadThresholdBytes = 10_000,
                    MultipartPartSizeBytes = 1, // Deliberately tiny: 20,000-byte upload MUST auto-scale to <= 10,000 parts (WP05-11)!
                    MinFreeDiskBytes = 0,
                });

            // WP05-15: Seed a stale staging file & checkpoint and assert fallback to small-file fast path cleans it!
            var staleFile = Path.Combine(tempStaging, "stale-old.part");
            await File.WriteAllBytesAsync(staleFile, [1, 2, 3, 4]);
            var staleAssetId = new AssetId("asset-stale-small");
            await catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                staleAssetId, tenant, "src-1", "http://example.test/small.bin",
                StrongETag: null, null, 100, 4, null, staleFile, null, "[]", "[]", Version: 1, DateTimeOffset.UtcNow));

            var smallOutcome = await engine.DownloadAsync(new AssetDownloadRequest(
                staleAssetId, tenant, "src-1", new Uri("http://example.test/small.bin")));
            Assert.Equal(AssetDownloadStatus.Completed, smallOutcome.Status);
            Assert.Equal(0, observedReqConcurrencyDuringPut); // RequestConcurrency was ALREADY released before PutAsync!
            Assert.False(File.Exists(staleFile)); // WP05-15: stale staging file deleted!
            Assert.Contains("/assets/", smallOutcome.Object!.ObjectKey, StringComparison.Ordinal); // WP05-05: committed under "assets"!

            // 2. WP05-12: StoreContentAssetAsync rejects payloads > DefaultMaxAssetBytes BEFORE copying!
            var oversizeEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await engine.StoreContentAssetAsync(
                    tenant,
                    new AssetContent("huge.bin", "application/octet-stream", new byte[60_000])));
            Assert.Equal(ObjectStoreErrorKind.SizeLimitExceeded, oversizeEx.ErrorKind);

            // 3. WP05-12: AcquireRemoteAssetAsync preserves ChecksumMismatch & Throttled classifications!
            var badShaEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await engine.AcquireRemoteAssetAsync(
                    tenant,
                    new AssetRequest(
                        new RequestSpec("GET", new Uri("http://example.test/small.bin"), "src-1"),
                        expectedSha256: new string('f', 64))));
            Assert.Equal(ObjectStoreErrorKind.ChecksumMismatch, badShaEx.ErrorKind);

            var throttleTransport = new StubHttpTransport((_, _) =>
                new CrawlResponse(new TransportMetadata(429, new Uri("http://example.test/429")), new EmptyResponseBody()));
            var throttleEngine = new AssetDownloadEngine(
                throttleTransport, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions { StagingDirectory = tempStaging, MinFreeDiskBytes = 0 });
            var throttleEx = await Assert.ThrowsAsync<ObjectStoreException>(
                async () => await throttleEngine.AcquireRemoteAssetAsync(
                    tenant,
                    new AssetRequest(new RequestSpec("GET", new Uri("http://example.test/429"), "src-1"))));
            Assert.Equal(ObjectStoreErrorKind.Throttled, throttleEx.ErrorKind);

            // 4. WP05-11: Multipart upload auto-scales part size so partCount <= 10,000 AND persists MultipartUploadId in checkpoint!
            var mpPayload = new byte[20_000];
            new Random(55).NextBytes(mpPayload);
            var mpExpectedSha = Convert.ToHexStringLower(SHA256.HashData(mpPayload));
            string? checkpointUploadIdDuringMultipart = null;
            var mpAssetId = new AssetId("asset-mp-autoscale");
            spyStore.OnUploadPartObservedAsync = async () =>
            {
                var cp = await catalog.GetCheckpointAsync(tenant, mpAssetId);
                checkpointUploadIdDuringMultipart ??= cp?.MultipartUploadId;
            };
            var mpTransport = new StubHttpTransport((_, _) =>
                new CrawlResponse(
                    new TransportMetadata(200, new Uri("http://example.test/mp.bin"), contentLength: mpPayload.Length, eTag: "\"mp1\""),
                    new StreamingResponseBody(new MemoryStream(mpPayload, writable: false))));
            var mpEngine = new AssetDownloadEngine(
                mpTransport, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 4096,
                    CheckpointFlushIntervalBytes = 8192,
                    MultipartUploadThresholdBytes = 10_000,
                    MultipartPartSizeBytes = 1, // Would be 20,000 parts without auto-scaling -> auto-scales to >= 2 bytes/part (<= 10,000)!
                    MinFreeDiskBytes = 0,
                });

            var mpOutcome = await mpEngine.DownloadAsync(new AssetDownloadRequest(
                mpAssetId, tenant, "src-mp", new Uri("http://example.test/mp.bin"),
                expectedSha256: mpExpectedSha,
                preferredStrategy: AssetDownloadStrategy.ResumableRange));
            Assert.Equal(AssetDownloadStatus.Completed, mpOutcome.Status);
            Assert.True(spyStore.LastCompletedMultipartCount is >= 1 and <= 10_000);
            Assert.False(string.IsNullOrWhiteSpace(checkpointUploadIdDuringMultipart));

            // 5. WP05-06: Compressed 200 OK (Content-Encoding: gzip) MUST NOT save Range checkpoint with StrongETag,
            //    and missing ETag on 206 MUST force restart from scratch!
            var compressedBody = Encoding.UTF8.GetBytes("decompressed-content-from-transport");
            var compressedTransport = new StubHttpTransport((_, _) =>
                new CrawlResponse(
                    new TransportMetadata(
                        200,
                        new Uri("http://example.test/gzip.bin"),
                        contentLength: 10, // Compressed wire Content-Length != decompressed body length!
                        headers: [new KeyValuePair<string, string>("Content-Encoding", "gzip")],
                        eTag: "\"strong-gzip\""),
                    new StreamingResponseBody(new MemoryStream(compressedBody, writable: false))));
            var compressedEngine = new AssetDownloadEngine(
                compressedTransport, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    SmallFileThresholdBytes = 1024,
                    ChunkBufferBytes = 16,
                    CheckpointFlushIntervalBytes = 16,
                    MinFreeDiskBytes = 0,
                });
            var compOutcome = await compressedEngine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-gzip-ok"), tenant, "src-gz", new Uri("http://example.test/gzip.bin")));
            Assert.Equal(AssetDownloadStatus.Completed, compOutcome.Status);
            Assert.Equal(compressedBody.Length, compOutcome.Object!.SizeBytes);

            // 6. WP05-06: Corrupt chunk digests JSON OR unsafe StagingFilePath outside _stagingRoot MUST force fresh download (no Range resume)!
            var corruptFile = Path.Combine(tempStaging, "corrupt-digests.part");
            await File.WriteAllBytesAsync(corruptFile, new byte[64]);
            var corruptAssetId = new AssetId("asset-corrupt-cp");
            await catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                corruptAssetId, tenant, "src-cp", "http://example.test/small.bin",
                "\"s1\"", null, 200, 64, null, corruptFile, null, "[]", "{NOT_VALID_JSON", Version: 1, DateTimeOffset.UtcNow));

            var sentRangeHeader = false;
            var inspectTransport = new StubHttpTransport((req, _) =>
            {
                if (req.Headers.Any(static h => h.Key.Equals("Range", StringComparison.OrdinalIgnoreCase)))
                {
                    sentRangeHeader = true;
                }

                return new CrawlResponse(
                    new TransportMetadata(200, req.Uri, contentLength: smallPayload.Length, eTag: "\"s1\""),
                    new StreamingResponseBody(new MemoryStream(smallPayload, writable: false)));
            });
            var inspectEngine = new AssetDownloadEngine(
                inspectTransport, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions { StagingDirectory = tempStaging, SmallFileThresholdBytes = 1024, MinFreeDiskBytes = 0 });
            var corruptOutcome = await inspectEngine.DownloadAsync(new AssetDownloadRequest(
                corruptAssetId, tenant, "src-cp", new Uri("http://example.test/small.bin"), preferredStrategy: AssetDownloadStrategy.ResumableRange));
            Assert.True(corruptOutcome.Status is AssetDownloadStatus.Completed or AssetDownloadStatus.DeduplicatedCas);
            Assert.False(sentRangeHeader);
            Assert.False(corruptOutcome.UsedRangeResume);

            // 7. WP05-06: Unsafe StagingFilePath pointing outside _stagingRoot MUST NOT be opened or truncated!
            var outsideFile = Path.Combine(Path.GetTempPath(), $"outside-victim-{Guid.NewGuid():N}.txt");
            await File.WriteAllTextAsync(outsideFile, "DO-NOT-TOUCH");
            try
            {
                var escapeAssetId = new AssetId("asset-escape-cp");
                await catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                    escapeAssetId, tenant, "src-cp", "http://example.test/small.bin",
                    "\"s1\"", null, 200, 12, null, outsideFile, null, "[]", "[]", Version: 1, DateTimeOffset.UtcNow));
                var escapeOutcome = await inspectEngine.DownloadAsync(new AssetDownloadRequest(
                    escapeAssetId, tenant, "src-cp", new Uri("http://example.test/small.bin"), preferredStrategy: AssetDownloadStrategy.ResumableRange));
                Assert.True(escapeOutcome.Status is AssetDownloadStatus.Completed or AssetDownloadStatus.DeduplicatedCas);
                Assert.Equal("DO-NOT-TOUCH", await File.ReadAllTextAsync(outsideFile));
            }
            finally
            {
                if (File.Exists(outsideFile))
                {
                    File.Delete(outsideFile);
                }
            }

            // 7b. WP05-06: Stale checkpoint CAS conflict during flush MUST fail cleanly with ErrorCategory.LeaseLost!
            var conflictAssetId = new AssetId("asset-cp-conflict");
            var conflictPayload = new byte[128];
            new Random(999).NextBytes(conflictPayload);
            var conflictTransport = new StubHttpTransport((req, _) =>
            {
                // Advance checkpoint version to 99 while download is starting so SaveCheckpointAsync(version=1) returns false!
                catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                    conflictAssetId, tenant, "src-cp", req.Uri.AbsoluteUri,
                    "\"c1\"", null, conflictPayload.Length, 0, null, null, null, "[]", "[]", Version: 99, DateTimeOffset.UtcNow))
                    .AsTask().GetAwaiter().GetResult();
                return new CrawlResponse(
                    new TransportMetadata(200, req.Uri, contentLength: conflictPayload.Length, eTag: "\"c1\""),
                    new StreamingResponseBody(new MemoryStream(conflictPayload, writable: false)));
            });
            var conflictEngine = new AssetDownloadEngine(
                conflictTransport, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    SmallFileThresholdBytes = 16,
                    ChunkBufferBytes = 32,
                    CheckpointFlushIntervalBytes = 32,
                    MinFreeDiskBytes = 0,
                });
            var conflictOutcome = await conflictEngine.DownloadAsync(new AssetDownloadRequest(
                conflictAssetId, tenant, "src-cp", new Uri("http://example.test/conflict.bin"), preferredStrategy: AssetDownloadStrategy.ResumableRange));
            Assert.Equal(AssetDownloadStatus.Failed, conflictOutcome.Status);
            Assert.Equal(ErrorCategory.LeaseLost, conflictOutcome.ErrorCategory);

            // 8. WP05-06: 206 Partial Content missing ETag when checkpoint has StrongETag MUST reject & restart cleanly!
            var resumePartFile = Path.Combine(tempStaging, "resume-missing-etag.part");
            var firstHalf = new byte[32];
            var secondHalf = new byte[32];
            new Random(1234).NextBytes(firstHalf);
            new Random(5678).NextBytes(secondHalf);
            var fullBoth = firstHalf.Concat(secondHalf).ToArray();
            await File.WriteAllBytesAsync(resumePartFile, firstHalf);
            var firstHalfSha = Convert.ToHexStringLower(SHA256.HashData(firstHalf));
            var missingEtagAssetId = new AssetId("asset-206-no-etag");
            await catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                missingEtagAssetId, tenant, "src-206", "http://example.test/206.bin",
                "\"expected-strong\"", null, 64, 32, null, resumePartFile, null, "[]",
                $"[{{\"Offset\":0,\"Length\":32,\"Sha256Hex\":\"{firstHalfSha}\"}}]", Version: 1, DateTimeOffset.UtcNow));

            var callNum = 0;
            var missingEtagTransport = new StubHttpTransport((req, _) =>
            {
                callNum++;
                if (callNum == 1)
                {
                    // Return 206 WITHOUT ETag! Must be rejected and restarted cleanly!
                    return new CrawlResponse(
                        new TransportMetadata(
                            206,
                            req.Uri,
                            contentLength: 32,
                            headers: [new KeyValuePair<string, string>("Content-Range", "bytes 32-63/64")],
                            eTag: null),
                        new StreamingResponseBody(new MemoryStream(secondHalf, writable: false)));
                }

                return new CrawlResponse(
                    new TransportMetadata(200, req.Uri, contentLength: 64, eTag: "\"expected-strong\""),
                    new StreamingResponseBody(new MemoryStream(fullBoth, writable: false)));
            });
            var missingEtagEngine = new AssetDownloadEngine(
                missingEtagTransport, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions { StagingDirectory = tempStaging, SmallFileThresholdBytes = 1024, MinFreeDiskBytes = 0 });
            var restartOutcome = await missingEtagEngine.DownloadAsync(new AssetDownloadRequest(
                missingEtagAssetId, tenant, "src-206", new Uri("http://example.test/206.bin"), preferredStrategy: AssetDownloadStrategy.ResumableRange));
            Assert.Equal(AssetDownloadStatus.Completed, restartOutcome.Status);
            Assert.True(restartOutcome.RestartedFromScratch);
            Assert.Equal(2, callNum);
            Assert.Equal(Convert.ToHexStringLower(SHA256.HashData(fullBoth)), restartOutcome.ContentSha256);
        }
        finally
        {
            if (Directory.Exists(tempStaging))
            {
                Directory.Delete(tempStaging, recursive: true);
            }
        }
    }

    [Fact]
    public void WP05_16_PlaywrightBrowserTransport_BuildChromiumLaunchOptions_SetsPerContextProxySentinel()
    {
        var opts = new PlaywrightBrowserOptions
        {
            Headless = true,
            LaunchTimeout = TimeSpan.FromSeconds(12),
            ExecutablePath = Path.Combine(Path.GetTempPath(), "fake-chrome.exe"),
        };

        var launch = PlaywrightBrowserTransport.BuildChromiumLaunchOptions(opts);
        Assert.NotNull(launch.Proxy);
        Assert.Equal("per-context", launch.Proxy!.Server);
        Assert.True(launch.Headless);
        Assert.Equal(12_000f, launch.Timeout);
        Assert.Equal(Path.GetFullPath(opts.ExecutablePath!), launch.ExecutablePath);
    }

    [Fact]
    public async Task WP05_17_PlaywrightEgressProxy_Hardening_MultiLocation_Smuggling_ConnectCancelOnLeaseDispose_AndMaxResponseBytes()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 1000, burstCapacity: 1000, windowSeconds: 1));
        using var governor = new ClusterResourceGovernor(authority);

        // Lightweight upstream TCP responder serving multi-Location 302, oversized known-length, oversized unknown-length, and long-lived echo tunnel!
        using var upstreamListener = new TcpListener(IPAddress.Loopback, 0);
        upstreamListener.Start();
        var upstreamPort = ((IPEndPoint)upstreamListener.LocalEndpoint).Port;
        using var upstreamCts = new CancellationTokenSource();

        var upstreamTask = Task.Run(async () =>
        {
            while (!upstreamCts.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await upstreamListener.AcceptTcpClientAsync(upstreamCts.Token);
                }
                catch
                {
                    break;
                }

                _ = Task.Run(async () =>
                {
                    using (client)
                    using (var stream = client.GetStream())
                    {
                        var buf = new byte[4096];
                        int read;
                        try
                        {
                            read = await stream.ReadAsync(buf, upstreamCts.Token);
                        }
                        catch
                        {
                            return;
                        }

                        if (read <= 0)
                        {
                            return;
                        }

                        var text = Encoding.ASCII.GetString(buf, 0, read);
                        if (text.StartsWith("PING-TUNNEL", StringComparison.Ordinal))
                        {
                            // Keep CONNECT tunnel open after acknowledging until proxy cancels on lease dispose!
                            await stream.WriteAsync("PONG-TUNNEL"u8.ToArray(), upstreamCts.Token);
                            try
                            {
                                await Task.Delay(TimeSpan.FromSeconds(30), upstreamCts.Token);
                            }
                            catch
                            {
                                // Closed on cancellation.
                            }

                            return;
                        }

                        var path = text.Split("\r\n")[0].Split(' ')[1];
                        if (path == "/multi-loc")
                        {
                            var resp =
                                $"HTTP/1.1 302 Found\r\n" +
                                $"Location: http://127.0.0.1:{upstreamPort}/ok\r\n" +
                                $"Location: http://169.254.169.254/latest/meta-data/\r\n" +
                                "Content-Length: 0\r\nConnection: close\r\n\r\n";
                            await stream.WriteAsync(Encoding.ASCII.GetBytes(resp));
                        }
                        else if (path == "/too-big-known")
                        {
                            var body = new byte[4096];
                            var resp = Encoding.ASCII.GetBytes($"HTTP/1.1 200 OK\r\nContent-Length: {body.Length}\r\nConnection: close\r\n\r\n");
                            await stream.WriteAsync(resp);
                            await stream.WriteAsync(body);
                        }
                        else if (path == "/too-big-stream")
                        {
                            var hdr = "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"u8.ToArray();
                            await stream.WriteAsync(hdr);
                            var chunk = new byte[1024];
                            Array.Fill(chunk, (byte)'Z');
                            for (var i = 0; i < 8; i++)
                            {
                                try
                                {
                                    await stream.WriteAsync(chunk);
                                }
                                catch
                                {
                                    break;
                                }
                            }
                        }
                        else
                        {
                            await stream.WriteAsync("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"u8.ToArray());
                        }
                    }
                });
            }
        });

        var allowLoopbackOnly = new DelegateUriSafetyChecker(
            validate: uri =>
            {
                if (!uri.IdnHost.Equals("127.0.0.1", StringComparison.Ordinal))
                {
                    throw new UriSafetyException($"Blocked {uri}");
                }
            },
            validateHostName: (host, _) =>
            {
                if (!host.Equals("127.0.0.1", StringComparison.Ordinal))
                {
                    throw new UriSafetyException($"Blocked host {host}");
                }
            },
            validateAddress: (ip, _) =>
            {
                if (!IPAddress.IsLoopback(ip))
                {
                    throw new UriSafetyException($"Blocked IP {ip}");
                }
            });

        await using var proxy = new PlaywrightEgressProxy(governor);
        var tenant = new TenantId("tenant-wp0517");
        var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-17", taskClass: "browser");
        var tightOptions = new BrowserFetchOptions(
            navigationTimeout: TimeSpan.FromSeconds(5),
            overallDeadline: TimeSpan.FromSeconds(10),
            maxResponseBytes: 1024);

        using var lease = proxy.RegisterSession(allowLoopbackOnly, tightOptions, scope);
        var authBasic = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{lease.Username}:{lease.Password}"));

        // 1. Multi-Location 302 MUST be rejected with 403 Forbidden (X-Crawler-Ssrf-Blocked: redirect-multi)!
        using var authedHandler = new SocketsHttpHandler
        {
            Proxy = new WebProxy(lease.ProxyUri) { Credentials = new NetworkCredential(lease.Username, lease.Password) },
            UseProxy = true,
            AllowAutoRedirect = false,
        };
        using var httpClient = new HttpClient(authedHandler);

        using (var multiLocResp = await httpClient.GetAsync($"http://127.0.0.1:{upstreamPort}/multi-loc"))
        {
            Assert.Equal(HttpStatusCode.Forbidden, multiLocResp.StatusCode);
            Assert.True(multiLocResp.Headers.TryGetValues("X-Crawler-Ssrf-Blocked", out var v) && v.Contains("redirect-multi"));
        }

        // 2. Request carrying Transfer-Encoding MUST be rejected with 501 Not Implemented!
        var teStatusLine = await SendRawProxyRequestAsync(
            lease.ProxyUri,
            $"POST http://127.0.0.1:{upstreamPort}/ok HTTP/1.1\r\n" +
            $"Host: 127.0.0.1:{upstreamPort}\r\n" +
            $"Proxy-Authorization: Basic {authBasic}\r\n" +
            "Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n");
        Assert.Contains("501", teStatusLine, StringComparison.Ordinal);

        // 3. Request carrying conflicting Content-Length headers MUST be rejected with 400 Bad Request!
        var clStatusLine = await SendRawProxyRequestAsync(
            lease.ProxyUri,
            $"POST http://127.0.0.1:{upstreamPort}/ok HTTP/1.1\r\n" +
            $"Host: 127.0.0.1:{upstreamPort}\r\n" +
            $"Proxy-Authorization: Basic {authBasic}\r\n" +
            "Content-Length: 5\r\n" +
            "Content-Length: 10\r\n\r\nhello");
        Assert.Contains("400", clStatusLine, StringComparison.Ordinal);

        // 4. Oversized known-length response (> MaxResponseBytes=1024) MUST be rejected with 502 + X-Crawler-MaxBytes-Exceeded!
        using (var bigKnownResp = await httpClient.GetAsync($"http://127.0.0.1:{upstreamPort}/too-big-known"))
        {
            Assert.Equal(HttpStatusCode.BadGateway, bigKnownResp.StatusCode);
            Assert.True(bigKnownResp.Headers.TryGetValues("X-Crawler-MaxBytes-Exceeded", out _));
        }

        // 5. Oversized unknown-length streaming response MUST be aborted by proxy without forwarding full 8 KiB!
        using (var bigStreamResp = await httpClient.GetAsync($"http://127.0.0.1:{upstreamPort}/too-big-stream", HttpCompletionOption.ResponseHeadersRead))
        {
            var received = await bigStreamResp.Content.ReadAsByteArrayAsync();
            Assert.True(received.Length <= tightOptions.MaxResponseBytes, $"Expected <= 1024 forwarded bytes, received {received.Length}");
        }

        // 6. Active CONNECT tunnel MUST terminate immediately when PlaywrightProxySessionLease is disposed!
        using var tunnelLease = proxy.RegisterSession(allowLoopbackOnly, tightOptions, scope);
        var tunnelAuth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{tunnelLease.Username}:{tunnelLease.Password}"));
        using var tunnelClient = new TcpClient();
        await tunnelClient.ConnectAsync(IPAddress.Loopback, tunnelLease.ProxyUri.Port);
        using var tunnelStream = tunnelClient.GetStream();

        var connectReq = Encoding.ASCII.GetBytes(
            $"CONNECT 127.0.0.1:{upstreamPort} HTTP/1.1\r\n" +
            $"Host: 127.0.0.1:{upstreamPort}\r\n" +
            $"Proxy-Authorization: Basic {tunnelAuth}\r\n\r\n");
        await tunnelStream.WriteAsync(connectReq);

        var respBuf = new byte[512];
        var connectRead = await tunnelStream.ReadAsync(respBuf);
        Assert.Contains("200 Connection Established", Encoding.ASCII.GetString(respBuf, 0, connectRead), StringComparison.Ordinal);

        // Verify live bidirectional traffic over the tunnel first.
        await tunnelStream.WriteAsync("PING-TUNNEL"u8.ToArray());
        var pongRead = await tunnelStream.ReadAsync(respBuf);
        Assert.Equal("PONG-TUNNEL", Encoding.ASCII.GetString(respBuf, 0, pongRead));

        // Now dispose the session lease -> active CONNECT tunnel MUST close promptly (not wait 30s)!
        tunnelLease.Dispose();
        using var closeTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        var closedCleanly = false;
        try
        {
            var nextRead = await tunnelStream.ReadAsync(respBuf, closeTimeout.Token);
            closedCleanly = nextRead == 0;
        }
        catch (IOException)
        {
            closedCleanly = true;
        }

        Assert.True(closedCleanly, "Expected active CONNECT tunnel to terminate promptly upon session lease disposal.");

        await upstreamCts.CancelAsync();
        upstreamListener.Stop();
        try
        {
            await upstreamTask;
        }
        catch
        {
            // Listener stopped cleanly.
        }
    }

    [Fact]
    public async Task WP05_18_ExecuteSmallFileFastPath_PacksOneByteReadsIntoMinimalSegments_AndRetainsFullBufferedBytesThroughPut()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 100, burstCapacity: 100, windowSeconds: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 32L * 1024 * 1024));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.DiskStagingBytes, limit: 32L * 1024 * 1024));
        using var governor = new ClusterResourceGovernor(authority);

        var tempStaging = Path.Combine(Path.GetTempPath(), $"crawler-v7-wp0518-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempStaging);
        try
        {
            var spyStore = new SpyInMemoryObjectStore("spy-wp0518");
            var catalog = new InMemoryAssetCatalogStore();
            var tenant = new TenantId("tenant-wp0518");
            var allowAll = new DelegateUriSafetyChecker(static _ => { });

            // 1. 2 KiB file fed 1 byte at a time (ChunkBufferBytes = 64 KiB) -> MUST pack into EXACTLY 1 segment
            //    AND retain BufferedBytes.InFlight >= 2048 throughout PutAsync while RequestConcurrency.InFlight == 0!
            var payload2K = new byte[2048];
            new Random(1801).NextBytes(payload2K);
            var sha2K = Convert.ToHexStringLower(SHA256.HashData(payload2K));

            long observedBufferedDuringPut = -1;
            long observedReqConcDuringPut = -1;
            spyStore.OnPutObservedAsync = async () =>
            {
                observedBufferedDuringPut = (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes)).InFlight;
                observedReqConcDuringPut = (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency)).InFlight;
            };

            var transport2K = new StubHttpTransport((req, _) =>
                new CrawlResponse(
                    new TransportMetadata(200, req.Uri, contentLength: payload2K.Length, eTag: "\"e2k\""),
                    new StreamingResponseBody(new OneByteReadStream(payload2K))));

            var engine = new AssetDownloadEngine(
                transport2K, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    SmallFileThresholdBytes = 256 * 1024,
                    ChunkBufferBytes = 64 * 1024,
                    MinFreeDiskBytes = 0,
                });

            var outcome2K = await engine.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-2k-pack"), tenant, "src-18", new Uri("http://example.test/2k.bin"), expectedSha256: sha2K));
            Assert.Equal(AssetDownloadStatus.Completed, outcome2K.Status);
            Assert.Equal(1, engine.LastSmallFileSegmentCount);
            Assert.Equal(0, observedReqConcDuringPut);
            Assert.True(observedBufferedDuringPut >= payload2K.Length, $"Expected BufferedBytes >= {payload2K.Length} during PutAsync, saw {observedBufferedDuringPut}");
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes)).InFlight);

            // 2. 70 KiB file fed 1 byte at a time (ChunkBufferBytes = 64 KiB) -> MUST pack into EXACTLY 2 segments (65536 + 6144)!
            var payload70K = new byte[70 * 1024];
            new Random(1802).NextBytes(payload70K);
            var sha70K = Convert.ToHexStringLower(SHA256.HashData(payload70K));
            var transport70K = new StubHttpTransport((req, _) =>
                new CrawlResponse(
                    new TransportMetadata(200, req.Uri, contentLength: payload70K.Length, eTag: "\"e70k\""),
                    new StreamingResponseBody(new OneByteReadStream(payload70K))));
            var engine70K = new AssetDownloadEngine(
                transport70K, spyStore, catalog, governor, allowAll,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    SmallFileThresholdBytes = 256 * 1024,
                    ChunkBufferBytes = 64 * 1024,
                    MinFreeDiskBytes = 0,
                });

            var outcome70K = await engine70K.DownloadAsync(new AssetDownloadRequest(
                new AssetId("asset-70k-pack"), tenant, "src-18", new Uri("http://example.test/70k.bin"), expectedSha256: sha70K));
            Assert.Equal(AssetDownloadStatus.Completed, outcome70K.Status);
            Assert.Equal(2, engine70K.LastSmallFileSegmentCount);
            Assert.True(observedBufferedDuringPut >= payload70K.Length);
            Assert.Equal(0, (await governor.GetSnapshotAsync(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes)).InFlight);
        }
        finally
        {
            if (Directory.Exists(tempStaging))
            {
                Directory.Delete(tempStaging, recursive: true);
            }
        }
    }

    [Fact]
    public async Task WP05_19_DownloaderAdapterPath_CleansUpMultipartCheckpoint_AndHonorsCasVersionConflict()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.DiskStagingBytes, limit: 32L * 1024 * 1024));
        using var governor = new ClusterResourceGovernor(authority);

        var tempStaging = Path.Combine(Path.GetTempPath(), $"crawler-v7-wp0519-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempStaging);
        try
        {
            var spyStore = new SpyInMemoryObjectStore("spy-wp0519");
            var catalog = new InMemoryAssetCatalogStore();
            var tenant = new TenantId("tenant-wp0519");
            var allowAll = new DelegateUriSafetyChecker(static _ => { });
            var dummyHttp = new StubHttpTransport((_, _) => throw new InvalidOperationException("HTTP transport should not be called."));

            var payload = new byte[24 * 1024];
            new Random(1901).NextBytes(payload);
            var sha = Convert.ToHexStringLower(SHA256.HashData(payload));

            var stubDownloader = new StubAssetDownloadTransport(async (_, destPath, ct) =>
            {
                await File.WriteAllBytesAsync(destPath, payload, ct);
                return new AssetDownloadTransportResult(destPath, payload.Length, sha, "\"dl-e1\"", null, "application/octet-stream", true, 2);
            });

            var engine = new AssetDownloadEngine(
                dummyHttp,
                spyStore,
                catalog,
                governor,
                allowAll,
                downloaderAdapter: stubDownloader,
                options: new AssetDownloadEngineOptions
                {
                    StagingDirectory = tempStaging,
                    MultipartUploadThresholdBytes = 8 * 1024, // Trigger UploadFileMultipartAsync!
                    MultipartPartSizeBytes = 8 * 1024,
                    MinFreeDiskBytes = 0,
                });

            // 1. Multipart checkpoint written during Downloader-adapter upload MUST be cleaned up after commit!
            var assetOk = new AssetId("asset-dl-mp-clean");
            var sawMultipartCheckpoint = false;
            spyStore.OnUploadPartObservedAsync = async () =>
            {
                var cp = await catalog.GetCheckpointAsync(tenant, assetOk);
                if (cp?.MultipartUploadId is not null)
                {
                    sawMultipartCheckpoint = true;
                }
            };

            var okOutcome = await engine.DownloadAsync(new AssetDownloadRequest(
                assetOk, tenant, "src-19", new Uri("http://example.test/dl-mp.bin"),
                preferredStrategy: AssetDownloadStrategy.DownloaderAdapter));
            Assert.Equal(AssetDownloadStatus.Completed, okOutcome.Status);
            Assert.True(sawMultipartCheckpoint);
            Assert.Null(await catalog.GetCheckpointAsync(tenant, assetOk));

            // 2. Stale checkpoint CAS conflict during UploadFileMultipartAsync MUST fail cleanly with LeaseLost!
            var assetConflict = new AssetId("asset-dl-mp-conflict");
            await catalog.SaveCheckpointAsync(new AssetCheckpointRecord(
                assetConflict, tenant, "src-19", "http://example.test/dl-mp.bin",
                "\"e\"", null, payload.Length, 0, null, null, null, "[]", "[]", Version: 50, DateTimeOffset.UtcNow));

            spyStore.OnUploadPartObservedAsync = null;
            var conflictOutcome = await engine.DownloadAsync(new AssetDownloadRequest(
                assetConflict, tenant, "src-19", new Uri("http://example.test/dl-mp.bin"),
                preferredStrategy: AssetDownloadStrategy.DownloaderAdapter));
            Assert.Equal(AssetDownloadStatus.Failed, conflictOutcome.Status);
            Assert.Equal(ErrorCategory.LeaseLost, conflictOutcome.ErrorCategory);
        }
        finally
        {
            if (Directory.Exists(tempStaging))
            {
                Directory.Delete(tempStaging, recursive: true);
            }
        }
    }

    [Fact]
    public async Task WP05_20_BezzadDownloaderTransportAdapter_DeduplicatesRetried206RangeSlicesAgainstMaxBytes()
    {
        var authority = new InMemoryQuotaGrantAuthority();
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.FileSlot, limit: 4));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestConcurrency, limit: 8));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.RequestRate, limit: 1000, burstCapacity: 1000, windowSeconds: 1));
        await authority.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Global, "global", ResourceKind.BufferedBytes, limit: 32L * 1024 * 1024));
        using var governor = new ClusterResourceGovernor(authority);

        var fileBytes = new byte[64 * 1024];
        new Random(2020).NextBytes(fileBytes);
        var expectedSha = Convert.ToHexStringLower(SHA256.HashData(fileBytes));
        var strongEtag = $"\"{expectedSha[..16]}\"";

        // Raw loopback TCP server that intentionally drops TCP mid-chunk ONCE on the first non-probe 206 Range request!
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using var serverCts = new CancellationTokenSource();
        var droppedFirstChunk = 0;

        var serverTask = Task.Run(async () =>
        {
            while (!serverCts.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await listener.AcceptTcpClientAsync(serverCts.Token);
                }
                catch
                {
                    break;
                }

                _ = Task.Run(async () =>
                {
                    using (client)
                    using (var stream = client.GetStream())
                    {
                        var buf = new byte[4096];
                        int read;
                        try
                        {
                            read = await stream.ReadAsync(buf, serverCts.Token);
                        }
                        catch
                        {
                            return;
                        }

                        if (read <= 0)
                        {
                            return;
                        }

                        var reqText = Encoding.ASCII.GetString(buf, 0, read);
                        var lines = reqText.Split("\r\n");
                        var method = lines[0].Split(' ')[0];
                        string? rangeHeader = null;
                        for (var i = 1; i < lines.Length; i++)
                        {
                            if (lines[i].StartsWith("Range:", StringComparison.OrdinalIgnoreCase))
                            {
                                rangeHeader = lines[i]["Range:".Length..].Trim();
                            }
                        }

                        if (method == "HEAD")
                        {
                            var headResp =
                                $"HTTP/1.1 200 OK\r\nContent-Length: {fileBytes.Length}\r\nAccept-Ranges: bytes\r\nETag: {strongEtag}\r\nConnection: close\r\n\r\n";
                            await stream.WriteAsync(Encoding.ASCII.GetBytes(headResp));
                            return;
                        }

                        if (!string.IsNullOrEmpty(rangeHeader) && rangeHeader.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
                        {
                            var parts = rangeHeader["bytes=".Length..].Split('-');
                            var start = int.Parse(parts[0], CultureInfo.InvariantCulture);
                            var end = parts.Length > 1 && !string.IsNullOrEmpty(parts[1])
                                ? Math.Min(fileBytes.Length - 1, int.Parse(parts[1], CultureInfo.InvariantCulture))
                                : fileBytes.Length - 1;
                            var len = end - start + 1;

                            var hdr =
                                $"HTTP/1.1 206 Partial Content\r\n" +
                                $"Content-Range: bytes {start}-{end}/{fileBytes.Length}\r\n" +
                                $"Content-Length: {len}\r\n" +
                                $"Accept-Ranges: bytes\r\n" +
                                $"ETag: {strongEtag}\r\nConnection: close\r\n\r\n";
                            await stream.WriteAsync(Encoding.ASCII.GetBytes(hdr));

                            // Drop mid-stream ONCE on the first multi-byte 206 chunk so Downloader MUST retry the exact same Range slice!
                            if (len > 1 && Interlocked.Exchange(ref droppedFirstChunk, 1) == 0)
                            {
                                await stream.WriteAsync(fileBytes.AsMemory(start, len / 2));
                                await stream.FlushAsync();
                                client.Client.LingerState = new LingerOption(true, 0); // Force RST so client retries cleanly!
                                return;
                            }

                            await stream.WriteAsync(fileBytes.AsMemory(start, len));
                            await stream.FlushAsync();
                            return;
                        }

                        var fullHdr = $"HTTP/1.1 200 OK\r\nContent-Length: {fileBytes.Length}\r\nAccept-Ranges: bytes\r\nETag: {strongEtag}\r\nConnection: close\r\n\r\n";
                        await stream.WriteAsync(Encoding.ASCII.GetBytes(fullHdr));
                        await stream.WriteAsync(fileBytes);
                    }
                });
            }
        });

        var tmpFile = Path.Combine(Path.GetTempPath(), $"wp0520-retry-{Guid.NewGuid():N}.bin");
        try
        {
            var adapter = new BezzadDownloaderTransportAdapter(
                governor,
                new DelegateUriSafetyChecker(static _ => { }),
                new DownloaderAdapterOptions
                {
                    DefaultChunks = 2,
                    MaxChunks = 2,
                    MinimumSizeOfChunking = 16 * 1024,
                    MaxRetries = 3,
                    BlockTimeout = TimeSpan.FromSeconds(5),
                });

            var tenant = new TenantId("tenant-wp0520");
            var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-20", taskClass: "asset");

            // Exact MaxBytes == fileBytes.Length (65536)! Without WP05-20 slice deduplication, retrying the dropped 206 chunk
            // would double-count 16 KiB and falsely fail with ResourceExhausted!
            var result = await adapter.DownloadToFileAsync(
                new AssetDownloadTransportRequest(
                    new Uri($"http://127.0.0.1:{port}/retry-slice.bin"),
                    tenant,
                    "src-20",
                    scope,
                    Headers: [],
                    MaxBytes: fileBytes.Length,
                    RequestedChunks: 2,
                    Timeout: TimeSpan.FromSeconds(15)),
                tmpFile);

            Assert.Equal(1, Volatile.Read(ref droppedFirstChunk));
            Assert.Equal(fileBytes.Length, result.SizeBytes);
            Assert.Equal(expectedSha, result.Sha256Hex);
        }
        finally
        {
            await serverCts.CancelAsync();
            listener.Stop();
            try
            {
                await serverTask;
            }
            catch
            {
                // Listener stopped cleanly.
            }

            if (File.Exists(tmpFile))
            {
                File.Delete(tmpFile);
            }
        }
    }

    private static async Task<string> SendRawProxyRequestAsync(Uri proxyUri, string rawRequest)
    {
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, proxyUri.Port);
        using var stream = tcp.GetStream();
        await stream.WriteAsync(Encoding.ASCII.GetBytes(rawRequest));
        var buf = new byte[1024];
        var read = await stream.ReadAsync(buf);
        return Encoding.ASCII.GetString(buf, 0, read).Split("\r\n")[0];
    }

    private sealed class StubAssetDownloadTransport(
        Func<AssetDownloadTransportRequest, string, CancellationToken, ValueTask<AssetDownloadTransportResult>> handler) : IAssetDownloadTransport
    {
        public string AdapterId => "stub-downloader";
        public ValueTask<AssetDownloadTransportResult> DownloadToFileAsync(
            AssetDownloadTransportRequest request,
            string destinationFilePath,
            CancellationToken ct = default) =>
            handler(request, destinationFilePath, ct);
    }

    private static byte[] BuildSyntheticPack(byte[] indexBytes, int expectedCountInFooter)
    {
        var header = new byte[16];
        "CRWLPAK1"u8.CopyTo(header.AsSpan(0, 8));
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(8, 4), 1u);

        var body = new byte[header.Length + indexBytes.Length];
        header.CopyTo(body, 0);
        indexBytes.CopyTo(body, header.Length);
        var digest = SHA256.HashData(body);

        var footer = new byte[64];
        BinaryPrimitives.WriteInt64LittleEndian(footer.AsSpan(0, 8), header.Length);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(8, 4), indexBytes.Length);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(12, 4), expectedCountInFooter);
        digest.CopyTo(footer.AsSpan(16, 32));
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(48, 4), 1u);
        "1KAPWLRC"u8.CopyTo(footer.AsSpan(56, 8));

        var pack = new byte[body.Length + footer.Length];
        body.CopyTo(pack, 0);
        footer.CopyTo(pack, body.Length);
        return pack;
    }

    private sealed class StubHttpTransport(Func<PreparedRequest, Crawler.Abstractions.Ports.TransportContext, CrawlResponse> handler) : ITransport
    {
        public string TransportId => "stub-http";
        public TransportCapabilities Capabilities => TransportCapabilities.Http11 | TransportCapabilities.Streaming | TransportCapabilities.RangeRequests;
        public ValueTask<CrawlResponse> SendAsync(PreparedRequest request, Crawler.Abstractions.Ports.TransportContext context, CancellationToken ct = default) =>
            ValueTask.FromResult(handler(request, context));
    }

    private sealed class OneByteReadStream(byte[] data) : Stream
    {
        private int _pos;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => data.Length;
        public override long Position { get => _pos; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count)
        {
            if (_pos >= data.Length || count <= 0)
            {
                return 0;
            }

            buffer[offset] = data[_pos++];
            return 1;
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_pos >= data.Length || buffer.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }

            buffer.Span[0] = data[_pos++];
            return ValueTask.FromResult(1);
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class SpyInMemoryObjectStore(string storeId) : IObjectStore
    {
        private readonly Dictionary<string, byte[]> _objects = new(StringComparer.Ordinal);
        private readonly Dictionary<string, Dictionary<int, byte[]>> _multiparts = new(StringComparer.Ordinal);

        public List<(long Offset, long? Length)> RangeReadCalls { get; } = [];
        public long TotalRangeBytesRead { get; private set; }
        public bool ForceOneByteReads { get; set; }
        public Func<Task>? OnPutObservedAsync { get; set; }
        public Func<Task>? OnUploadPartObservedAsync { get; set; }
        public int LastCompletedMultipartCount { get; private set; }

        public string StoreId => storeId;
        public ObjectStoreCapabilities Capabilities =>
            ObjectStoreCapabilities.ConditionalCreate |
            ObjectStoreCapabilities.Checksum |
            ObjectStoreCapabilities.RangeRead |
            ObjectStoreCapabilities.Multipart |
            ObjectStoreCapabilities.DurabilityClass;
        public StorageDurabilityClass DurabilityClass => StorageDurabilityClass.LocalVolatile;

        public void ResetCounters()
        {
            RangeReadCalls.Clear();
            TotalRangeBytesRead = 0;
        }

        public void SetRawBytes(ObjectKey key, byte[] bytes) => _objects[key.FullObjectPath] = bytes;

        public void FlipByte(ObjectKey key, long byteOffset)
        {
            var data = _objects[key.FullObjectPath];
            data[byteOffset] ^= 0xFF;
        }

        public async ValueTask<ObjectWriteReceipt> PutAsync(
            ObjectKey key,
            Stream content,
            ObjectWriteOptions? options = null,
            CancellationToken ct = default)
        {
            if (OnPutObservedAsync is not null)
            {
                await OnPutObservedAsync();
            }

            using var ms = new MemoryStream();
            await content.CopyToAsync(ms, ct);
            var bytes = ms.ToArray();
            var sha = Convert.ToHexStringLower(SHA256.HashData(bytes));
            _objects[key.FullObjectPath] = bytes;
            return new ObjectWriteReceipt(StoreId, key, bytes.Length, sha, $"\"{sha}\"", null, DurabilityClass, true);
        }

        public ValueTask<Stream> GetRangeAsync(ObjectKey key, long offset = 0, long? length = null, CancellationToken ct = default)
        {
            RangeReadCalls.Add((offset, length));
            var data = _objects[key.FullObjectPath];
            var avail = data.Length - offset;
            var len = length.HasValue ? (int)Math.Min(length.Value, avail) : (int)avail;
            TotalRangeBytesRead += len;
            var slice = new byte[len];
            Buffer.BlockCopy(data, (int)offset, slice, 0, len);
            Stream stream = ForceOneByteReads ? new OneByteReadStream(slice) : new MemoryStream(slice, writable: false);
            return ValueTask.FromResult(stream);
        }

        public ValueTask<ObjectMetadata?> HeadAsync(ObjectKey key, CancellationToken ct = default)
        {
            if (!_objects.TryGetValue(key.FullObjectPath, out var data))
            {
                return ValueTask.FromResult<ObjectMetadata?>(null);
            }

            var sha = Convert.ToHexStringLower(SHA256.HashData(data));
            return ValueTask.FromResult<ObjectMetadata?>(new ObjectMetadata(
                StoreId, key, data.Length, sha, $"\"{sha}\"", null, "application/octet-stream", DurabilityClass, DateTimeOffset.UtcNow));
        }

        public ValueTask<bool> DeleteAsync(ObjectKey key, CancellationToken ct = default) =>
            ValueTask.FromResult(_objects.Remove(key.FullObjectPath));

        public ValueTask<MultipartUploadSession> BeginMultipartAsync(ObjectKey key, string? contentType = null, CancellationToken ct = default)
        {
            var uploadId = $"spy-mp-{Guid.NewGuid():N}";
            _multiparts[uploadId] = new Dictionary<int, byte[]>();
            return ValueTask.FromResult(new MultipartUploadSession(StoreId, key, uploadId, contentType, DateTimeOffset.UtcNow));
        }

        public async ValueTask<UploadedPartInfo> UploadPartAsync(MultipartUploadSession session, int partNumber, Stream content, long? expectedLength = null, CancellationToken ct = default)
        {
            if (OnUploadPartObservedAsync is not null)
            {
                await OnUploadPartObservedAsync();
            }

            using var ms = new MemoryStream();
            await content.CopyToAsync(ms, ct);
            var bytes = ms.ToArray();
            _multiparts[session.UploadId][partNumber] = bytes;
            var sha = Convert.ToHexStringLower(SHA256.HashData(bytes));
            return new UploadedPartInfo(partNumber, $"\"{sha}\"", bytes.Length, sha);
        }

        public ValueTask<ObjectWriteReceipt> CompleteMultipartAsync(MultipartUploadSession session, IReadOnlyList<UploadedPartInfo> parts, CancellationToken ct = default)
        {
            LastCompletedMultipartCount = parts.Count;
            var map = _multiparts[session.UploadId];
            using var ms = new MemoryStream();
            foreach (var p in parts.OrderBy(static x => x.PartNumber))
            {
                ms.Write(map[p.PartNumber]);
            }

            var all = ms.ToArray();
            var sha = Convert.ToHexStringLower(SHA256.HashData(all));
            _objects[session.Key.FullObjectPath] = all;
            _multiparts.Remove(session.UploadId);
            return ValueTask.FromResult(new ObjectWriteReceipt(StoreId, session.Key, all.Length, sha, $"\"{sha}-{parts.Count}\"", null, DurabilityClass, true));
        }

        public ValueTask AbortMultipartAsync(MultipartUploadSession session, CancellationToken ct = default)
        {
            _multiparts.Remove(session.UploadId);
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<StagedObjectInfo>> ListStagingOrphansAsync(DateTimeOffset olderThanUtc, int limit = 100, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<StagedObjectInfo>>([]);
    }
}
