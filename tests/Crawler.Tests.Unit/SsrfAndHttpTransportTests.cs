using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Transport.Http;
using Xunit;
using TransportContext = Crawler.Abstractions.Ports.TransportContext;

namespace Crawler.Tests.Unit;

public sealed class SsrfAndHttpTransportTests
{
    [Theory]
    [InlineData("http://127.0.0.1/")]
    [InlineData("http://127.255.255.254/")]
    [InlineData("http://[::1]/")]
    [InlineData("http://localhost/")]
    [InlineData("http://api.localhost/")]
    [InlineData("http://10.0.0.1/")]
    [InlineData("http://172.16.0.1/")]
    [InlineData("http://172.31.255.254/")]
    [InlineData("http://192.168.1.10/")]
    [InlineData("http://100.64.0.1/")]
    [InlineData("http://169.254.169.254/latest/meta-data/")]
    [InlineData("http://192.0.0.1/")]
    [InlineData("http://192.0.2.1/")]
    [InlineData("http://192.88.99.1/")]
    [InlineData("http://198.18.0.1/")]
    [InlineData("http://198.19.255.254/")]
    [InlineData("http://198.51.100.1/")]
    [InlineData("http://203.0.113.1/")]
    [InlineData("http://[fe80::1]/")]
    [InlineData("http://[fc00::1]/")]
    [InlineData("http://[fd12:3456::1]/")]
    [InlineData("http://0.0.0.0/")]
    [InlineData("http://[::]/")]
    [InlineData("http://224.0.0.1/")]
    [InlineData("http://255.255.255.255/")]
    [InlineData("http://[ff02::1]/")]
    [InlineData("http://[::ffff:127.0.0.1]/")]
    [InlineData("http://[::ffff:169.254.169.254]/latest/meta-data/")]
    [InlineData("http://[::ffff:10.0.0.1]/")]
    [InlineData("http://[::ffff:0:127.0.0.1]/")]
    [InlineData("http://[::ffff:0:169.254.169.254]/")]
    [InlineData("http://[64:ff9b::169.254.169.254]/")]
    [InlineData("http://[64:ff9b:1::1]/")]
    [InlineData("http://[100::1]/")]
    [InlineData("http://[2001::1]/")]
    [InlineData("http://[2001:db8::1]/")]
    [InlineData("http://[2002:7f00:0001::1]/")]
    [InlineData("http://[2002:a9fe:a9fe::1]/")]
    [InlineData("http://[2002:5db8:d822::1]/")]
    [InlineData("http://metadata.google.internal/computeMetadata/v1/")]
    [InlineData("http://metadata.google.internal./computeMetadata/v1/")]
    [InlineData("file:///etc/passwd")]
    [InlineData("ftp://example.com/file.txt")]
    [InlineData("gopher://example.com/1")]
    [InlineData("data:text/plain;base64,SGVsbG8=")]
    [InlineData("http://user:pass@example.com/secret")]
    [InlineData("https://example.com:8443/unlisted-port")]
    public void SsrfValidator_DefaultPolicy_BlocksUnsafeSchemesIpsSpecialRangesMetadataAndUserInfo(string blockedUrl)
    {
        var validator = new SsrfValidator(SsrfPolicy.Default);
        var uri = new Uri(blockedUrl, UriKind.RelativeOrAbsolute);

        var ex = Assert.Throws<HttpTransportException>(() => validator.ValidateUri(uri));
        Assert.Equal(ErrorCategory.SsrfBlocked, ex.Category);
    }

    [Fact]
    public void SsrfValidator_BlocksProtocolRelativeUri_6to4PrivateEmbeddedIp_AndEnforcesAllowDenyAndLoopbackPorts()
    {
        var defaultValidator = new SsrfValidator(SsrfPolicy.Default);
        var protoRel = new Uri("//evil.com/path", UriKind.RelativeOrAbsolute);
        Assert.Equal(ErrorCategory.SsrfBlocked, Assert.Throws<HttpTransportException>(() => defaultValidator.ValidateUri(protoRel)).Category);

        // Even with AllowPrivateNetworks=true, 6to4 embedding 127.0.0.1 or 169.254.169.254 MUST still be blocked (WP04A-06).
        var privateValidator = new SsrfValidator(new SsrfPolicy { AllowPrivateNetworks = true });
        Assert.Equal(
            ErrorCategory.SsrfBlocked,
            Assert.Throws<HttpTransportException>(() => privateValidator.ValidateAddress(IPAddress.Parse("2002:7f00:0001::1"), 80)).Category);
        Assert.Equal(
            ErrorCategory.SsrfBlocked,
            Assert.Throws<HttpTransportException>(() => privateValidator.ValidateAddress(IPAddress.Parse("2002:a9fe:a9fe::1"), 80)).Category);

        // Allowlist + denylist precedence
        var scopedValidator = new SsrfValidator(new SsrfPolicy
        {
            AllowedHosts = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { ".example.com" },
            DeniedHosts = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "internal.example.com" },
        });
        scopedValidator.ValidateUri(new Uri("https://api.example.com/v1"));
        Assert.Equal(
            ErrorCategory.SsrfBlocked,
            Assert.Throws<HttpTransportException>(() => scopedValidator.ValidateUri(new Uri("https://internal.example.com/v1"))).Category);
        Assert.Equal(
            ErrorCategory.SsrfBlocked,
            Assert.Throws<HttpTransportException>(() => scopedValidator.ValidateUri(new Uri("https://other.org/v1"))).Category);

        // Explicit loopback test server policy allows ONLY the authorized port.
        var localValidator = new SsrfValidator(SsrfPolicy.ForLocalTestServer(54321));
        localValidator.ValidateUri(new Uri("http://127.0.0.1:54321/api/catalog"));
        localValidator.ValidateUri(new Uri("http://[::1]:54321/api/catalog"));
        Assert.Equal(
            ErrorCategory.SsrfBlocked,
            Assert.Throws<HttpTransportException>(() => localValidator.ValidateUri(new Uri("http://127.0.0.1:54322/api/catalog"))).Category);
        Assert.Equal(
            ErrorCategory.SsrfBlocked,
            Assert.Throws<HttpTransportException>(() => localValidator.ValidateUri(new Uri("http://169.254.169.254:54321/"))).Category);
    }

    [Fact]
    public void HttpTransportException_ClampsHugeRetryAfter_AndSanitizesOpaqueAndSecretUris()
    {
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);

        // WP04A-08: Huge Retry-After integers must clamp safely without OverflowException.
        Assert.Equal(
            TimeSpan.FromSeconds(HttpTransportException.MaxRetryAfterSeconds),
            HttpTransportException.ParseRetryAfterHeader(long.MaxValue.ToString(CultureInfo.InvariantCulture), now));
        Assert.Equal(
            TimeSpan.FromSeconds(HttpTransportException.MaxRetryAfterSeconds),
            HttpTransportException.ParseRetryAfterHeader("9999999999999999999999999999", now));
        Assert.Equal(TimeSpan.Zero, HttpTransportException.ParseRetryAfterHeader("-5", now));

        // WP04A-08: Opaque non-HTTP(S) URIs never throw UriFormatException and never leak payload secrets.
        var opaque = new Uri("data:text/plain;base64,TOPSECRETTOKEN123", UriKind.Absolute);
        var sanitizedOpaque = HttpTransportException.SanitizeUri(opaque);
        Assert.Equal("data:redacted", sanitizedOpaque.AbsoluteUri);
        Assert.DoesNotContain("TOPSECRETTOKEN123", sanitizedOpaque.OriginalString, StringComparison.Ordinal);

        // HTTP URIs strip userinfo, query tokens, and fragments.
        var secretHttp = new Uri("https://alice:superpass@api.example.com/v1/item?api_key=leakme#frag");
        var sanitizedHttp = HttpTransportException.SanitizeUri(secretHttp);
        Assert.DoesNotContain("superpass", sanitizedHttp.AbsoluteUri, StringComparison.Ordinal);
        Assert.DoesNotContain("leakme", sanitizedHttp.AbsoluteUri, StringComparison.Ordinal);
        Assert.DoesNotContain("frag", sanitizedHttp.AbsoluteUri, StringComparison.Ordinal);

        var ex = HttpTransportException.FromMetadata(new TransportMetadata(429, secretHttp));
        Assert.DoesNotContain("superpass", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("leakme", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StandardHttpTransport_ConnectCallback_BlocksDnsRebindingBeforeOpeningAnySocket()
    {
        var fakeDns = new StubDnsResolver(new Dictionary<string, IPAddress[]>(StringComparer.OrdinalIgnoreCase)
        {
            ["rebind.example.com"] = [IPAddress.Parse("93.184.216.34"), IPAddress.Parse("169.254.169.254")],
            ["loopback-rebind.example.com"] = [IPAddress.Parse("::ffff:127.0.0.1")],
        });

        using var transport = new StandardHttpTransport(
            new HttpTransportOptions { SsrfPolicy = SsrfPolicy.Default },
            dnsResolver: fakeDns);

        using var req1 = new PreparedRequest("GET", new Uri("http://rebind.example.com/data"), "src-rebind");
        var ex1 = await Assert.ThrowsAsync<HttpTransportException>(
            async () => await transport.SendAsync(req1, CreateContext("src-rebind")));
        Assert.Equal(ErrorCategory.SsrfBlocked, ex1.Category);

        using var req2 = new PreparedRequest("GET", new Uri("http://loopback-rebind.example.com/data"), "src-rebind");
        var ex2 = await Assert.ThrowsAsync<HttpTransportException>(
            async () => await transport.SendAsync(req2, CreateContext("src-rebind")));
        Assert.Equal(ErrorCategory.SsrfBlocked, ex2.Category);
    }

    [Fact]
    public async Task HttpConnectionGroupManager_EnforcesBoundedLru_AndMonotonicIdleEvictionAfterLongLeaseRelease()
    {
        var options = new HttpTransportOptions
        {
            MaxConnectionGroups = 2,
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(5000),
        };

        using var manager = new HttpConnectionGroupManager(options);
        var key1 = new HttpConnectionGroupKey("http://127.0.0.1:5000", "t1", "direct", "s1");
        var key2 = new HttpConnectionGroupKey("http://127.0.0.1:5000", "t2", "direct", "s1");
        var key3 = new HttpConnectionGroupKey("http://127.0.0.1:5000", "t3", "direct", "s1");

        // Hold lease1 active while evicting key1 via LRU overflow.
        var lease1 = manager.Acquire(key1);
        using (var lease2 = manager.Acquire(key2))
        {
            Assert.Equal(2, manager.ActiveGroupCount);
        }

        using (var lease3 = manager.Acquire(key3))
        {
            Assert.Equal(2, manager.ActiveGroupCount);
            Assert.Equal(1L, manager.TotalEvictedGroups);
            Assert.NotNull(lease1.Invoker);
        }

        lease1.Dispose();
        Assert.Equal(3L, manager.TotalCreatedGroups);

        // WP04A-05: Monotonic idle eviction when an older long-running lease releases AFTER a newer group became idle.
        using var idleManager = new HttpConnectionGroupManager(new HttpTransportOptions
        {
            MaxConnectionGroups = 4,
            PooledConnectionIdleTimeout = TimeSpan.FromMinutes(5),
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(5000),
        });

        var longLease = idleManager.Acquire(key1); // Acquired first (older).
        using (idleManager.Acquire(key2))
        {
            // key2 acquired second and released immediately -> becomes idle first!
        }

        await Task.Delay(80);
        // Releasing longLease updates its timestamp AND moves key1 to LRU head, placing idle key2 at tail!
        longLease.Dispose();

        var evictedCount = idleManager.EvictIdleGroups(TimeSpan.FromMilliseconds(40));
        Assert.Equal(1, evictedCount);
        Assert.Equal(1, idleManager.ActiveGroupCount);
    }

    [Fact]
    public async Task StandardHttpTransport_LiveWorkloadServer_ExecutesMultiStepSignedFlow_RangeAndNoRangeFallback()
    {
        var clock = new AdjustableTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        await using var server = await WorkloadServerApp.StartAsync(new WorkloadServerOptions
        {
            TimeProvider = clock,
            SignatureFreshnessWindowSeconds = 5,
        });

        using var transport = CreateLocalTransport(server.Port);
        var ctx = CreateContext("workload-signed");

        // Step 0: Acquire session & signing secret via POST /api/auth/session
        string sessionId;
        string signingSecret;
        using (var authReq = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/auth/session?tenant=t1"),
            "workload-signed",
            contentType: "application/json",
            bodyBytes: Encoding.UTF8.GetBytes("{\"tenant\":\"t1\"}")))
        await using (var authResp = await transport.SendAsync(authReq, ctx))
        {
            Assert.Equal(200, authResp.StatusCode);
            var setCookie = authResp.Metadata.TryGetHeader("Set-Cookie");
            Assert.NotNull(setCookie);
            Assert.Contains("sid=t1-1", setCookie!, StringComparison.Ordinal);

            var buffered = Assert.IsType<BufferedResponseBody>(authResp.Body);
            Assert.True(buffered.RentedCapacityBytes >= buffered.Length);
            Assert.Equal(buffered.RentedCapacityBytes, buffered.AccountedBytes);

            using var doc = JsonDocument.Parse(buffered.Payload);
            sessionId = doc.RootElement.GetProperty("sessionId").GetString()!;
            signingSecret = doc.RootElement.GetProperty("signingSecret").GetString()!;
        }

        // Step 1a: Expired Signature A returns 401
        var expiredTs = (clock.GetUtcNow().ToUnixTimeSeconds() - 30).ToString(CultureInfo.InvariantCulture);
        var expiredSig = WorkloadGoldenData.ComputeSignatureA(signingSecret, expiredTs, "nonce-old");
        using (var staleReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/signed-a"),
            "workload-signed",
            headers:
            [
                new("Cookie", $"sid={sessionId}"),
                new("X-Ts-A", expiredTs),
                new("X-Nonce-A", "nonce-old"),
                new("X-Sig-A", expiredSig),
            ],
            isSigned: true,
            signedHeaderNames: ["X-Ts-A", "X-Nonce-A", "X-Sig-A"]))
        await using (var staleResp = await transport.SendAsync(staleReq, ctx))
        {
            Assert.Equal(401, staleResp.StatusCode);
            var classified = HttpTransportException.FromMetadata(staleResp.Metadata, clock.GetUtcNow());
            Assert.Equal(ErrorCategory.Unauthorized, classified.Category);
        }

        // Step 1b: Re-signed fresh Signature A succeeds 200
        var freshTs = clock.GetUtcNow().ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var freshSig = WorkloadGoldenData.ComputeSignatureA(signingSecret, freshTs, "nonce-fresh");
        using (var freshReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/signed-a"),
            "workload-signed",
            headers:
            [
                new("Cookie", $"sid={sessionId}"),
                new("X-Ts-A", freshTs),
                new("X-Nonce-A", "nonce-fresh"),
                new("X-Sig-A", freshSig),
            ],
            isSigned: true,
            signedHeaderNames: ["X-Ts-A", "X-Nonce-A", "X-Sig-A"]))
        await using (var freshResp = await transport.SendAsync(freshReq, ctx))
        {
            Assert.Equal(200, freshResp.StatusCode);
        }

        // Step 2: POST /api/signed-b with independent headers (NO X-Sig-A leakage)
        var bodyB = Encoding.UTF8.GetBytes("{\"sku\":\"SKU-900\"}");
        var sigB = WorkloadGoldenData.ComputeSignatureB("scope-prod", bodyB);
        string fileToken;
        using (var reqB = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/signed-b"),
            "workload-signed",
            headers:
            [
                new("Cookie", $"sid={sessionId}"),
                new("X-Custom-B", "custom-header-value"),
                new("X-Scope-B", "scope-prod"),
                new("X-Sig-B", sigB),
            ],
            bodyBytes: bodyB,
            contentType: "application/json",
            isSigned: true,
            signedHeaderNames: ["X-Scope-B", "X-Sig-B"]))
        await using (var respB = await transport.SendAsync(reqB, ctx))
        {
            Assert.Equal(200, respB.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(respB.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            fileToken = doc.RootElement.GetProperty("fileToken").GetString()!;
            Assert.Equal("/api/signed-c/download", doc.RootElement.GetProperty("downloadPath").GetString());
        }

        // Step 3a: POST /api/signed-c/download full streaming binary with SHA-256 verification
        var bodyC = Encoding.UTF8.GetBytes($"{{\"fileToken\":\"{fileToken}\"}}");
        var sigC = WorkloadGoldenData.ComputeSignatureC(signingSecret, fileToken, bodyC);
        string strongEtag;
        string expectedSha;
        byte[] fullPayload;
        using (var reqC = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/signed-c/download?size=131072&seed=42"),
            "workload-signed",
            headers:
            [
                new("Cookie", $"sid={sessionId}"),
                new("X-File-Token", fileToken),
                new("X-Sig-C", sigC),
            ],
            bodyBytes: bodyC,
            contentType: "application/json",
            isSigned: true,
            signedHeaderNames: ["X-File-Token", "X-Sig-C"],
            responseMode: ResponseMode.Stream))
        await using (var respC = await transport.SendAsync(reqC, ctx))
        {
            Assert.Equal(200, respC.StatusCode);
            Assert.True(respC.Metadata.SupportsRange);
            strongEtag = respC.Metadata.ETag!;
            expectedSha = respC.Metadata.TryGetHeader("X-Content-Sha256")!;
            Assert.False(string.IsNullOrWhiteSpace(strongEtag));

            var streaming = Assert.IsType<StreamingResponseBody>(respC.Body);
            using var ms = new MemoryStream();
            await streaming.Stream.CopyToAsync(ms);
            fullPayload = ms.ToArray();

            Assert.Equal(131072, fullPayload.Length);
            Assert.Equal(expectedSha, Convert.ToHexStringLower(SHA256.HashData(fullPayload)));
        }

        // Step 3b: Partial Range request with matching If-Range returns 206 + exact slice
        using (var rangeReq = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/signed-c/download?size=131072&seed=42"),
            "workload-signed",
            headers:
            [
                new("Cookie", $"sid={sessionId}"),
                new("X-File-Token", fileToken),
                new("X-Sig-C", sigC),
                new("Range", "bytes=1024-2047"),
                new("If-Range", strongEtag),
            ],
            bodyBytes: bodyC,
            contentType: "application/json",
            responseMode: ResponseMode.Buffer))
        await using (var rangeResp = await transport.SendAsync(rangeReq, ctx))
        {
            Assert.Equal(206, rangeResp.StatusCode);
            Assert.Equal("bytes 1024-2047/131072", rangeResp.Metadata.TryGetHeader("Content-Range"));
            var buffered = Assert.IsType<BufferedResponseBody>(rangeResp.Body);
            Assert.Equal(1024, buffered.Length);
            Assert.True(buffered.Payload.Span.SequenceEqual(fullPayload.AsSpan(1024, 1024)));
        }

        // Step 3c: noRange=true returns full 200 even when Range header is sent!
        using (var noRangeReq = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/signed-c/download?size=131072&seed=42&noRange=true"),
            "workload-signed",
            headers:
            [
                new("Cookie", $"sid={sessionId}"),
                new("X-File-Token", fileToken),
                new("X-Sig-C", sigC),
                new("Range", "bytes=0-1023"),
            ],
            bodyBytes: bodyC,
            contentType: "application/json",
            responseMode: ResponseMode.Stream))
        await using (var noRangeResp = await transport.SendAsync(noRangeReq, ctx))
        {
            Assert.Equal(200, noRangeResp.StatusCode);
            Assert.False(noRangeResp.Metadata.SupportsRange);
            var streaming = Assert.IsType<StreamingResponseBody>(noRangeResp.Body);
            using var ms = new MemoryStream();
            await streaming.Stream.CopyToAsync(ms);
            Assert.Equal(131072, ms.Length);
        }

        Assert.Equal(7L, server.Telemetry.TotalPhysicalRequests);
        Assert.Equal(0L, server.Telemetry.ActiveInFlightRequests);
    }

    [Fact]
    public async Task StandardHttpTransport_BodyStreamOwnership_And307_308RedirectSeekAndNonSeekableBehavior()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var transport = CreateLocalTransport(server.Port);
        var ctx = CreateContext("bodystream-test");

        // 1. WP04A-01: leaveStreamOpen=true keeps caller's BodyStream open and readable after SendAsync + PreparedRequest.Dispose!
        var payload = Encoding.UTF8.GetBytes("PREFIX-actual-body-payload-0123456789");
        var expectedBodySlice = payload.AsSpan(7).ToArray();
        var expectedSha = Convert.ToHexStringLower(SHA256.HashData(expectedBodySlice));

        using var callerStream = new MemoryStream(payload);
        callerStream.Position = 7; // Non-zero initial offset!

        using (var req307 = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/redirect/preserve?status=307"),
            "bodystream-test",
            bodyStream: callerStream,
            contentType: "application/octet-stream",
            leaveStreamOpen: true))
        await using (var resp307 = await transport.SendAsync(req307, ctx))
        {
            Assert.Equal(200, resp307.StatusCode);
            Assert.EndsWith("/api/echo-body", resp307.FinalUri.AbsolutePath, StringComparison.Ordinal);
            var buffered = Assert.IsType<BufferedResponseBody>(resp307.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Equal("POST", doc.RootElement.GetProperty("method").GetString());
            Assert.Equal(expectedBodySlice.Length, doc.RootElement.GetProperty("length").GetInt32());
            Assert.Equal(expectedSha, doc.RootElement.GetProperty("sha256").GetString());
        }

        // Caller stream MUST still be open and readable (not disposed by StreamContent/HttpRequestMessage)!
        Assert.True(callerStream.CanRead);
        callerStream.Position = 7;
        var verifyRead = new byte[expectedBodySlice.Length];
        Assert.Equal(expectedBodySlice.Length, callerStream.Read(verifyRead, 0, verifyRead.Length));
        Assert.Equal(expectedBodySlice, verifyRead);

        // 2. WP04A-01: 308 redirect also preserves seekable BodyStream across hop.
        callerStream.Position = 7;
        using (var req308 = new PreparedRequest(
            "PUT",
            new Uri(server.BaseAddress, "/api/redirect/preserve?status=308"),
            "bodystream-test",
            bodyStream: callerStream,
            contentType: "application/octet-stream",
            leaveStreamOpen: true))
        await using (var resp308 = await transport.SendAsync(req308, ctx))
        {
            Assert.Equal(200, resp308.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(resp308.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Equal("PUT", doc.RootElement.GetProperty("method").GetString());
            Assert.Equal(expectedSha, doc.RootElement.GetProperty("sha256").GetString());
        }

        // 3. WP04A-01: Non-seekable BodyStream on 307 returns the 307 response cleanly instead of throwing.
        using var nonSeekable = new NonSeekableMemoryStream(expectedBodySlice);
        using (var reqNonSeek = new PreparedRequest(
            "POST",
            new Uri(server.BaseAddress, "/api/redirect/preserve?status=307"),
            "bodystream-test",
            bodyStream: nonSeekable,
            contentType: "application/octet-stream",
            leaveStreamOpen: true))
        await using (var respNonSeek = await transport.SendAsync(reqNonSeek, ctx))
        {
            Assert.Equal(307, respNonSeek.StatusCode);
            Assert.Equal("/api/echo-body", respNonSeek.Metadata.TryGetHeader("Location"));
        }

        Assert.False(nonSeekable.WasDisposed);
    }

    [Fact]
    public async Task StandardHttpTransport_Redirects_StripSensitiveHostAndSignedHeaders_SupportMaxRedirectsZero_BlockSsrf_AndCapLoops()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var transport = CreateLocalTransport(server.Port, maxRedirects: 3);
        var ctx = CreateContext("redirect-test");

        // 1. WP04A-11 & WP04A-13: Safe redirect actually sends & strips Authorization, Cookie, Proxy-Authorization, X-Custom-Signed, and Host override!
        using (var safeReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/redirect/safe"),
            "redirect-test",
            headers:
            [
                new("Authorization", "Bearer top-secret"),
                new("Cookie", "sid=tenant-secret"),
                new("Proxy-Authorization", "Basic c2VjcmV0"),
                new("X-Custom-Signed", "sig-must-be-stripped"),
                new("X-Safe-Keep", "still-present"),
            ],
            isSigned: false,
            signedHeaderNames: ["X-Custom-Signed"]))
        await using (var resp = await transport.SendAsync(safeReq, ctx))
        {
            Assert.Equal(200, resp.StatusCode);
            Assert.EndsWith("/api/echo-headers", resp.FinalUri.AbsolutePath, StringComparison.Ordinal);

            var buffered = Assert.IsType<BufferedResponseBody>(resp.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            var echoedHeaders = doc.RootElement.GetProperty("headers");
            Assert.False(echoedHeaders.TryGetProperty("Authorization", out _));
            Assert.False(echoedHeaders.TryGetProperty("Cookie", out _));
            Assert.False(echoedHeaders.TryGetProperty("Proxy-Authorization", out _));
            Assert.False(echoedHeaders.TryGetProperty("X-Custom-Signed", out _));
            Assert.Equal("still-present", echoedHeaders.GetProperty("X-Safe-Keep").GetString());
        }

        // 2. Signed request hitting 302 is NOT silently auto-redirected by default (Design 02 §3)
        using (var signedReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/redirect/safe"),
            "redirect-test",
            headers: [new("X-Sig-A", "abc"), new("X-Keep", "yes")],
            isSigned: true,
            signedHeaderNames: ["X-Sig-A"]))
        await using (var signedResp = await transport.SendAsync(signedReq, ctx))
        {
            Assert.Equal(302, signedResp.StatusCode);
            Assert.Equal("/api/echo-headers", signedResp.Metadata.TryGetHeader("Location"));
        }

        // 3. WP04A-11: AllowSignedRequestRedirects=true follows redirect while stripping signed headers!
        using (var allowSignedTransport = new StandardHttpTransport(new HttpTransportOptions
        {
            AllowSignedRequestRedirects = true,
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(server.Port),
        }))
        using (var signedReq2 = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/redirect/safe"),
            "redirect-test",
            headers: [new("X-Sig-A", "secret-sig"), new("X-Keep", "yes")],
            isSigned: true,
            signedHeaderNames: ["X-Sig-A"]))
        await using (var signedResp2 = await allowSignedTransport.SendAsync(signedReq2, ctx))
        {
            Assert.Equal(200, signedResp2.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(signedResp2.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            var echoedHeaders = doc.RootElement.GetProperty("headers");
            Assert.False(echoedHeaders.TryGetProperty("X-Sig-A", out _));
            Assert.Equal("yes", echoedHeaders.GetProperty("X-Keep").GetString());
        }

        // 4. WP04A-18: MaxRedirects == 0 disables auto-redirect and returns 302 cleanly without throwing!
        using (var noRedirectTransport = CreateLocalTransport(server.Port, maxRedirects: 0))
        using (var reqZero = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/redirect/safe"), "redirect-test"))
        await using (var respZero = await noRedirectTransport.SendAsync(reqZero, ctx))
        {
            Assert.Equal(302, respZero.StatusCode);
            Assert.Equal("/api/echo-headers", respZero.Metadata.TryGetHeader("Location"));
        }

        // 5. SSRF redirect to 169.254.169.254 is blocked with ErrorCategory.SsrfBlocked
        using (var ssrfReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/redirect/ssrf"),
            "redirect-test"))
        {
            var ex = await Assert.ThrowsAsync<HttpTransportException>(
                async () => await transport.SendAsync(ssrfReq, ctx));
            Assert.Equal(ErrorCategory.SsrfBlocked, ex.Category);
        }

        // 6. Infinite redirect loop rejected cleanly after MaxRedirects=3
        using (var loopReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/redirect/loop?hop=0"),
            "redirect-test"))
        {
            var ex = await Assert.ThrowsAsync<HttpTransportException>(
                async () => await transport.SendAsync(loopReq, ctx));
            Assert.Equal(ErrorCategory.PermanentClient4xx, ex.Category);
            Assert.Equal(302, ex.StatusCode);
        }
    }

    [Fact]
    public async Task StandardHttpTransport_Decompression_SupportsGzipDeflateZlibRawAndBrotli_ClassifiesCorrupt_AndRejectsBomb()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var transport = CreateLocalTransport(server.Port, maxDecompressionRatio: 20.0);
        var ctx = CreateContext("gzip-test");

        // 1. Valid gzip
        using (var validReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/gzip-valid"), "gzip-test"))
        await using (var validResp = await transport.SendAsync(validReq, ctx))
        {
            Assert.Equal(200, validResp.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(validResp.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Equal("compressed-ok", doc.RootElement.GetProperty("status").GetString());
        }

        // 2. WP04A-03: RFC 1950 zlib-wrapped deflate
        using (var deflateReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/deflate-valid"), "gzip-test"))
        await using (var deflateResp = await transport.SendAsync(deflateReq, ctx))
        {
            Assert.Equal(200, deflateResp.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(deflateResp.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Equal("deflate-zlib-ok", doc.RootElement.GetProperty("status").GetString());
        }

        // 3. WP04A-03: Legacy raw RFC 1951 deflate fallback
        using (var rawDeflateReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/deflate-raw"), "gzip-test"))
        await using (var rawDeflateResp = await transport.SendAsync(rawDeflateReq, ctx))
        {
            Assert.Equal(200, rawDeflateResp.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(rawDeflateResp.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Equal("deflate-raw-ok", doc.RootElement.GetProperty("status").GetString());
        }

        // 4. WP04A-03: Brotli (br)
        using (var brReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/brotli-valid"), "gzip-test"))
        await using (var brResp = await transport.SendAsync(brReq, ctx))
        {
            Assert.Equal(200, brResp.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(brResp.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Equal("brotli-ok", doc.RootElement.GetProperty("status").GetString());
        }

        // 5. WP04A-08: Corrupt gzip stream is classified as HttpTransportException(TransientNetwork), not raw InvalidDataException
        using (var corruptReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/gzip-corrupt"), "gzip-test"))
        {
            var corruptEx = await Assert.ThrowsAsync<HttpTransportException>(
                async () => await transport.SendAsync(corruptReq, ctx));
            Assert.Equal(ErrorCategory.TransientNetwork, corruptEx.Category);
            Assert.IsType<InvalidDataException>(corruptEx.InnerException);
        }

        // 6. Gzip bomb (~1000x ratio) rejected with ErrorCategory.ResourceExhausted in both Buffer and Stream modes
        using (var bombReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/gzip-bomb?uncompressedBytes=2097152"),
            "gzip-test",
            responseMode: ResponseMode.Buffer))
        {
            var ex = await Assert.ThrowsAsync<HttpTransportException>(
                async () => await transport.SendAsync(bombReq, ctx));
            Assert.Equal(ErrorCategory.ResourceExhausted, ex.Category);
        }

        using (var streamBombReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/gzip-bomb?uncompressedBytes=2097152"),
            "gzip-test",
            responseMode: ResponseMode.Stream))
        await using (var streamBombResp = await transport.SendAsync(streamBombReq, ctx))
        {
            var streaming = Assert.IsType<StreamingResponseBody>(streamBombResp.Body);
            var buf = new byte[8192];
            var ex = await Assert.ThrowsAsync<HttpTransportException>(async () =>
            {
                while (await streaming.Stream.ReadAsync(buf) > 0)
                {
                }
            });
            Assert.Equal(ErrorCategory.ResourceExhausted, ex.Category);
        }
    }

    [Fact]
    public async Task StandardHttpTransport_EnforcesCookieIsolation_ContextSessionPartitioning_RangeAcceptEncoding_AndSensitiveClear()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var transport = new StandardHttpTransport(new HttpTransportOptions
        {
            ClearSensitiveBuffersOnDispose = true,
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(server.Port),
        });

        var sharedCtx = CreateContext("cookie-iso");

        // 1. Cookie isolation on same connection group
        using (var setCookieReq = new PreparedRequest("POST", new Uri(server.BaseAddress, "/api/auth/session?tenant=iso"), "cookie-iso"))
        await using (var resp1 = await transport.SendAsync(setCookieReq, sharedCtx))
        {
            Assert.Equal(200, resp1.StatusCode);
            Assert.NotNull(resp1.Metadata.TryGetHeader("Set-Cookie"));
        }

        using (var echoReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/echo-headers"), "cookie-iso"))
        await using (var resp2 = await transport.SendAsync(echoReq, sharedCtx))
        {
            Assert.Equal(200, resp2.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(resp2.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.Empty(doc.RootElement.GetProperty("cookies").EnumerateObject());
            Assert.Equal("gzip, deflate, br", doc.RootElement.GetProperty("headers").GetProperty("Accept-Encoding").GetString());
            Assert.Equal(1L, transport.ConnectionGroupManager.TotalCreatedGroups);
        }

        // 2. WP04A-11: Range request MUST omit automatic Accept-Encoding!
        using (var rangeEchoReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/echo-headers"),
            "cookie-iso",
            headers: [new("Range", "bytes=0-100")]))
        await using (var rangeEchoResp = await transport.SendAsync(rangeEchoReq, sharedCtx))
        {
            Assert.Equal(200, rangeEchoResp.StatusCode);
            var buffered = Assert.IsType<BufferedResponseBody>(rangeEchoResp.Body);
            using var doc = JsonDocument.Parse(buffered.Payload);
            Assert.False(doc.RootElement.GetProperty("headers").TryGetProperty("Accept-Encoding", out _));
        }

        // 3. WP04A-13: context.SessionId partitions connection groups when request.SessionId is null.
        var sessionCtx = new TransportContext(
            new RunId("run-sess"),
            new GlobalTaskId(2002),
            AttemptEpoch.Initial,
            new TenantId("tenant-test"),
            "cookie-iso",
            SessionId: new SessionId("sess-from-context"),
            MaxBufferedBytes: 1 * 1024 * 1024);

        using (var sessReq = new PreparedRequest("GET", new Uri(server.BaseAddress, "/api/echo-headers"), "cookie-iso"))
        await using (var sessResp = await transport.SendAsync(sessReq, sessionCtx))
        {
            Assert.Equal(200, sessResp.StatusCode);
            Assert.Equal(2L, transport.ConnectionGroupManager.TotalCreatedGroups);
        }
    }

    [Fact]
    public async Task StandardHttpTransport_AutoSpillZero2xCopy_HeadersTimeout_ReadIdleTimeout_OverallDeadline_AndSendCtCancellation()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var transport = CreateLocalTransport(server.Port, maxBufferedBytes: 8192);
        var ctx = CreateContext("stream-test", maxBufferedBytes: 8192);

        // 1. WP04A-07: Auto mode spills seamlessly with single OverflowByte (AccountedBytes == 8192, NO 2x re-rent!).
        using (var spillReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/slow-stream?chunks=6&chunkBytes=4096&delayMs=5"),
            "stream-test",
            responseMode: ResponseMode.Auto))
        await using (var spillResp = await transport.SendAsync(spillReq, ctx))
        {
            Assert.Equal(200, spillResp.StatusCode);
            var streaming = Assert.IsType<StreamingResponseBody>(spillResp.Body);
            Assert.Equal(8192L, streaming.AccountedBytes);

            using var ms = new MemoryStream();
            await streaming.Stream.CopyToAsync(ms);
            Assert.Equal(24576, ms.Length);
            var bytes = ms.GetBuffer();
            Assert.Equal((byte)'a', bytes[0]);
            Assert.Equal((byte)'b', bytes[8191]); // Last byte of prefix buffer
            Assert.Equal((byte)'c', bytes[8192]); // Single OverflowByte!
            Assert.Equal((byte)'c', bytes[8193]); // First byte from live inner stream
            Assert.Equal((byte)'f', bytes[24575]);
        }

        // 2. Buffer mode rejects payload exceeding MaxBufferedResponseBytes
        using (var overflowReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/slow-stream?chunks=4&chunkBytes=4096&delayMs=1"),
            "stream-test",
            responseMode: ResponseMode.Buffer))
        {
            var ex = await Assert.ThrowsAsync<HttpTransportException>(
                async () => await transport.SendAsync(overflowReq, ctx));
            Assert.Equal(ErrorCategory.ResourceExhausted, ex.Category);
        }

        // 3. WP04A-04 / WP04A-11: HeadersTimeout triggers HttpTransportException(Timeout)
        using (var slowHdrReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/slow-headers?delayMs=400"),
            "stream-test",
            headersTimeout: TimeSpan.FromMilliseconds(100),
            readIdleTimeout: TimeSpan.FromSeconds(5),
            overallDeadline: TimeSpan.FromSeconds(10)))
        {
            var hdrEx = await Assert.ThrowsAsync<HttpTransportException>(
                async () => await transport.SendAsync(slowHdrReq, ctx));
            Assert.Equal(ErrorCategory.Timeout, hdrEx.Category);
        }

        // 4. ReadIdleTimeout triggers HttpTransportException(Timeout) mid-stream
        using (var idleReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/slow-stream?chunks=5&chunkBytes=1024&delayMs=350"),
            "stream-test",
            headersTimeout: TimeSpan.FromSeconds(5),
            readIdleTimeout: TimeSpan.FromMilliseconds(100),
            overallDeadline: TimeSpan.FromSeconds(10),
            responseMode: ResponseMode.Stream))
        await using (var idleResp = await transport.SendAsync(idleReq, ctx))
        {
            Assert.Equal(200, idleResp.StatusCode);
            var streaming = Assert.IsType<StreamingResponseBody>(idleResp.Body);
            var buf = new byte[1024];
            var timeoutEx = await Assert.ThrowsAsync<HttpTransportException>(async () =>
            {
                while (await streaming.Stream.ReadAsync(buf) > 0)
                {
                }
            });
            Assert.Equal(ErrorCategory.Timeout, timeoutEx.Category);
        }

        // 5. WP04A-04 / WP04A-11: OverallDeadline triggers HttpTransportException(Timeout) even when each chunk is faster than ReadIdleTimeout!
        using (var overallReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/slow-stream?chunks=30&chunkBytes=1024&delayMs=40"),
            "stream-test",
            headersTimeout: TimeSpan.FromSeconds(5),
            readIdleTimeout: TimeSpan.FromSeconds(5),
            overallDeadline: TimeSpan.FromMilliseconds(220),
            responseMode: ResponseMode.Stream))
        await using (var overallResp = await transport.SendAsync(overallReq, ctx))
        {
            var streaming = Assert.IsType<StreamingResponseBody>(overallResp.Body);
            var buf = new byte[1024];
            var overallEx = await Assert.ThrowsAsync<HttpTransportException>(async () =>
            {
                while (await streaming.Stream.ReadAsync(buf) > 0)
                {
                }
            });
            Assert.Equal(ErrorCategory.Timeout, overallEx.Category);
        }

        // 6. WP04A-04: Canceling original sendCt during CopyToAsync(ms) (no token on CopyToAsync) MUST throw OperationCanceledException, NOT Timeout!
        using var sendCts = new CancellationTokenSource();
        using (var cancelReq = new PreparedRequest(
            "GET",
            new Uri(server.BaseAddress, "/api/slow-stream?chunks=40&chunkBytes=1024&delayMs=80"),
            "stream-test",
            headersTimeout: TimeSpan.FromSeconds(5),
            readIdleTimeout: TimeSpan.FromSeconds(5),
            overallDeadline: TimeSpan.FromSeconds(10),
            responseMode: ResponseMode.Stream))
        await using (var cancelResp = await transport.SendAsync(cancelReq, ctx, sendCts.Token))
        {
            var streaming = Assert.IsType<StreamingResponseBody>(cancelResp.Body);
            sendCts.CancelAfter(120);
            using var sink = new MemoryStream();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await streaming.Stream.CopyToAsync(sink, CancellationToken.None));
        }

        var deadline = DateTime.UtcNow.AddSeconds(3);
        while (server.Telemetry.ActiveInFlightRequests > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }

        Assert.Equal(0L, server.Telemetry.ActiveInFlightRequests);
    }

    [Fact]
    public async Task StandardHttpTransport_FlakyEndpoint_Classifies429RetryAfterAndRecovers()
    {
        await using var server = await WorkloadServerApp.StartAsync();
        using var transport = CreateLocalTransport(server.Port);
        var ctx = CreateContext("flaky-test");
        var uri = new Uri(server.BaseAddress, "/api/flaky?key=k1&failCount=2&status=429&retryAfter=2");

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            using var req = new PreparedRequest("GET", uri, "flaky-test");
            await using var resp = await transport.SendAsync(req, ctx);
            Assert.Equal(429, resp.StatusCode);

            var classified = HttpTransportException.FromMetadata(resp.Metadata);
            Assert.Equal(ErrorCategory.RateLimited429, classified.Category);
            Assert.True(classified.IsRetryable);
            Assert.Equal(TimeSpan.FromSeconds(2), classified.RetryAfter);
        }

        using (var okReq = new PreparedRequest("GET", uri, "flaky-test"))
        await using (var okResp = await transport.SendAsync(okReq, ctx))
        {
            Assert.Equal(200, okResp.StatusCode);
        }

        Assert.Equal(3L, server.Telemetry.GetEndpointCount("/api/flaky"));
    }

    private static StandardHttpTransport CreateLocalTransport(
        int port,
        int maxRedirects = 5,
        long maxBufferedBytes = 1 * 1024 * 1024,
        double maxDecompressionRatio = 20.0) =>
        new(new HttpTransportOptions
        {
            MaxRedirects = maxRedirects,
            MaxBufferedResponseBytes = maxBufferedBytes,
            MaxDecompressionRatio = maxDecompressionRatio,
            SsrfPolicy = SsrfPolicy.ForLocalTestServer(port),
        });

    private static TransportContext CreateContext(string sourceId, long maxBufferedBytes = 1 * 1024 * 1024) =>
        new(
            new RunId("run-http-test"),
            new GlobalTaskId(1001),
            AttemptEpoch.Initial,
            new TenantId("tenant-test"),
            sourceId,
            SessionId: null,
            MaxBufferedBytes: maxBufferedBytes);

    private sealed class StubDnsResolver(IReadOnlyDictionary<string, IPAddress[]> map) : IDnsResolver
    {
        public ValueTask<IPAddress[]> ResolveAsync(string host, CancellationToken ct = default) =>
            ValueTask.FromResult(map.TryGetValue(host, out var addrs) ? addrs : []);
    }

    private sealed class AdjustableTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private DateTimeOffset _now = initialUtc;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class NonSeekableMemoryStream(byte[] data) : Stream
    {
        private int _pos;

        public bool WasDisposed { get; private set; }

        public override bool CanRead => !WasDisposed;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var rem = data.Length - _pos;
            if (rem <= 0)
            {
                return 0;
            }

            var copy = Math.Min(rem, count);
            Array.Copy(data, _pos, buffer, offset, copy);
            _pos += copy;
            return copy;
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            WasDisposed = true;
            base.Dispose(disposing);
        }
    }
}
