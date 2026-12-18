using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Crawler.Benchmarks.WorkloadServer;

/// <summary>
/// Configuration options for <see cref="WorkloadServerApp"/>.
/// </summary>
public sealed class WorkloadServerOptions
{
    /// <summary>Gets the listening URLs (defaults to ephemeral loopback <c>http://127.0.0.1:0</c>).</summary>
    public string[] Urls { get; init; } = ["http://127.0.0.1:0"];

    /// <summary>Gets the clock provider used to validate signature freshness windows (injectable for deterministic tests).</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Gets the default signing secret used when no <c>sid</c> session cookie is presented.</summary>
    public string DefaultSigningSecret { get; init; } = "workload-default-signing-secret-v7";

    /// <summary>Gets the allowed clock skew / freshness window for <c>GET /api/signed-a</c> timestamps in seconds (default 5).</summary>
    public long SignatureFreshnessWindowSeconds { get; init; } = 5;

    /// <summary>Gets a value indicating whether ASP.NET Core request logging should be suppressed (default true for test/benchmark runs).</summary>
    public bool SuppressConsoleLogging { get; init; } = true;
}

/// <summary>
/// Deterministic catalog item returned by <c>GET /api/catalog</c>.
/// </summary>
public sealed record WorkloadCatalogItem(int Id, string Sku, string Title, decimal Price, string DetailPath);

/// <summary>
/// Deterministic catalog page response returned by <c>GET /api/catalog</c>.
/// </summary>
public sealed record WorkloadCatalogPage(
    IReadOnlyList<WorkloadCatalogItem> Items,
    string? Cursor,
    string? NextCursor,
    int TotalItems);

/// <summary>
/// Golden expected HTML product fields for <c>GET /api/html/product/{id}</c>.
/// </summary>
public sealed record WorkloadHtmlProductGolden(
    int Id,
    string Sku,
    string Title,
    string PriceText,
    string Currency,
    IReadOnlyList<string> Specs,
    IReadOnlyList<string> RelativeLinks);

/// <summary>
/// Deterministic golden data &amp; payload generators shared between <see cref="WorkloadServerApp"/> and verification tests.
/// </summary>
public static class WorkloadGoldenData
{
    /// <summary>Generates the deterministic catalog item for 1-based <paramref name="id"/>.</summary>
    public static WorkloadCatalogItem GetCatalogItem(int id) => new(
        Id: id,
        Sku: string.Create(CultureInfo.InvariantCulture, $"SKU-{id:D5}"),
        Title: string.Create(CultureInfo.InvariantCulture, $"Synthetic Product #{id}"),
        Price: Math.Round(10.00m + (id * 1.25m), 2),
        DetailPath: string.Create(CultureInfo.InvariantCulture, $"/api/html/product/{id}"));

    /// <summary>Generates the full expected catalog list for <paramref name="totalItems"/> items.</summary>
    public static IReadOnlyList<WorkloadCatalogItem> GetExpectedCatalog(int totalItems = 25)
    {
        var items = new WorkloadCatalogItem[totalItems];
        for (var i = 0; i < totalItems; i++)
        {
            items[i] = GetCatalogItem(i + 1);
        }

        return items;
    }

    /// <summary>Returns the golden expected extracted fields for <c>GET /api/html/product/{id}</c>.</summary>
    public static WorkloadHtmlProductGolden GetExpectedProductHtml(int id)
    {
        var item = GetCatalogItem(id);
        return new WorkloadHtmlProductGolden(
            Id: id,
            Sku: item.Sku,
            Title: item.Title,
            PriceText: item.Price.ToString("F2", CultureInfo.InvariantCulture),
            Currency: "USD",
            Specs:
            [
                string.Create(CultureInfo.InvariantCulture, $"Weight: {100 + id}g"),
                string.Create(CultureInfo.InvariantCulture, $"Batch: B-{id:D3}"),
                "Origin: Synthetic & Verified",
            ],
            RelativeLinks:
            [
                "../catalog?cursor=0",
                string.Create(CultureInfo.InvariantCulture, $"/api/html/product/{id + 1}"),
                string.Create(CultureInfo.InvariantCulture, $"images/{id}.png"),
            ]);
    }

    /// <summary>
    /// Fills <paramref name="destination"/> with deterministic pseudo-random bytes at exact byte <paramref name="offset"/>
    /// using a counter-based SplitMix64 generator (O(1) seek for Range requests, zero large allocations).
    /// </summary>
    public static void FillDeterministicSlice(int seed, string token, long offset, Span<byte> destination)
    {
        var baseSeed = ComputeBaseSeed(seed, token);
        var pos = 0;
        var currentOffset = offset;
        Span<byte> block = stackalloc byte[8];

        while (pos < destination.Length)
        {
            var blockIndex = (ulong)(currentOffset >> 3);
            var inBlockOffset = (int)(currentOffset & 7);
            var value = SplitMix64(baseSeed + blockIndex);
            BinaryPrimitives.WriteUInt64LittleEndian(block, value);

            var copyLen = Math.Min(8 - inBlockOffset, destination.Length - pos);
            block.Slice(inBlockOffset, copyLen).CopyTo(destination.Slice(pos, copyLen));

            pos += copyLen;
            currentOffset += copyLen;
        }
    }

    /// <summary>Computes the exact lowercase hex SHA-256 hash for a deterministic payload of <paramref name="totalSize"/> bytes.</summary>
    public static string ComputeDeterministicSha256Hex(int seed, string token, long totalSize)
    {
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(16384);
        try
        {
            var offset = 0L;
            while (offset < totalSize)
            {
                var chunkLen = (int)Math.Min(buffer.Length, totalSize - offset);
                FillDeterministicSlice(seed, token, offset, buffer.AsSpan(0, chunkLen));
                hasher.AppendData(buffer, 0, chunkLen);
                offset += chunkLen;
            }

            return Convert.ToHexStringLower(hasher.GetHashAndReset());
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>Computes Signature A (<c>X-Sig-A</c>): lowercase hex HMAC-SHA256 of <c>GET|/api/signed-a|{ts}|{nonce}</c>.</summary>
    public static string ComputeSignatureA(string secret, string timestampSeconds, string nonce)
    {
        var payload = Encoding.UTF8.GetBytes($"GET|/api/signed-a|{timestampSeconds}|{nonce}");
        var key = Encoding.UTF8.GetBytes(secret);
        return Convert.ToHexStringLower(HMACSHA256.HashData(key, payload));
    }

    /// <summary>Computes Signature B (<c>X-Sig-B</c>): lowercase hex SHA-256 of <c>{scope}|{rawBody}</c>.</summary>
    public static string ComputeSignatureB(string scope, ReadOnlySpan<byte> rawBody)
    {
        var prefix = Encoding.UTF8.GetBytes($"{scope}|");
        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        hasher.AppendData(prefix);
        hasher.AppendData(rawBody);
        return Convert.ToHexStringLower(hasher.GetHashAndReset());
    }

    /// <summary>Computes Signature C (<c>X-Sig-C</c>): lowercase hex HMAC-SHA256 of <c>POST|/api/signed-c/download|{fileToken}|{rawBody}</c>.</summary>
    public static string ComputeSignatureC(string secret, string fileToken, ReadOnlySpan<byte> rawBody)
    {
        var prefix = Encoding.UTF8.GetBytes($"POST|/api/signed-c/download|{fileToken}|");
        var key = Encoding.UTF8.GetBytes(secret);
        using var hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, key);
        hmac.AppendData(prefix);
        hmac.AppendData(rawBody);
        return Convert.ToHexStringLower(hmac.GetHashAndReset());
    }

    private static ulong ComputeBaseSeed(int seed, string token)
    {
        var input = Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{seed}:{token}"));
        var hash = SHA256.HashData(input);
        return BinaryPrimitives.ReadUInt64LittleEndian(hash);
    }

    private static ulong SplitMix64(ulong x)
    {
        x += 0x9E3779B97F4A7C15UL;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
        return x ^ (x >> 31);
    }
}

/// <summary>
/// Authorized local synthetic ASP.NET Core Kestrel workload server reusable across standalone benchmarks
/// and in-process unit/contract/integration tests (TECHNICAL-SPEC.md §15.4, D02/D03/D04/D08).
/// </summary>
public sealed class WorkloadServerApp : IAsyncDisposable
{
    private readonly WebApplication _app;
    private int _disposed;

    private WorkloadServerApp(WebApplication app, Uri baseAddress, WorkloadServerTelemetry telemetry, WorkloadServerOptions options)
    {
        _app = app;
        BaseAddress = baseAddress;
        Telemetry = telemetry;
        Options = options;
    }

    /// <summary>Gets the bound Kestrel base address (e.g., <c>http://127.0.0.1:54321</c>).</summary>
    public Uri BaseAddress { get; }

    /// <summary>Gets the bound TCP port.</summary>
    public int Port => BaseAddress.Port;

    /// <summary>Gets the thread-safe physical request telemetry tracker.</summary>
    public WorkloadServerTelemetry Telemetry { get; }

    /// <summary>Gets the active server options.</summary>
    public WorkloadServerOptions Options { get; }

    /// <summary>Starts a live in-process Kestrel <see cref="WorkloadServerApp"/> instance.</summary>
    public static async Task<WorkloadServerApp> StartAsync(
        WorkloadServerOptions? options = null,
        CancellationToken ct = default)
    {
        var effective = options ?? new WorkloadServerOptions();
        var telemetry = new WorkloadServerTelemetry();
        var builder = WebApplication.CreateBuilder();

        if (effective.SuppressConsoleLogging)
        {
            builder.Logging.ClearProviders();
        }

        builder.WebHost.UseUrls(effective.Urls);

        var app = builder.Build();
        ConfigureEndpoints(app, telemetry, effective);

        await app.StartAsync(ct).ConfigureAwait(false);

        var server = app.Services.GetRequiredService<IServer>();
        var addresses = server.Features.Get<IServerAddressesFeature>()?.Addresses;
        var boundAddress = addresses?.FirstOrDefault()
            ?? throw new InvalidOperationException("WorkloadServer Kestrel bound address could not be determined.");

        return new WorkloadServerApp(app, new Uri(boundAddress, UriKind.Absolute), telemetry, effective);
    }

    /// <summary>Builds a configured <see cref="WebApplication"/> ready for standalone execution in <c>Program.cs</c>.</summary>
    public static WebApplication CreateStandalone(string[] args, WorkloadServerOptions? options = null)
    {
        var effective = options ?? new WorkloadServerOptions { SuppressConsoleLogging = false };
        var telemetry = new WorkloadServerTelemetry();
        var builder = WebApplication.CreateBuilder(args);
        var app = builder.Build();
        ConfigureEndpoints(app, telemetry, effective);
        return app;
    }

    /// <summary>Stops the Kestrel server cleanly.</summary>
    public async Task StopAsync(CancellationToken ct = default)
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await _app.StopAsync(ct).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);

    /// <summary>Maps all deterministic workload endpoints and telemetry tracking onto <paramref name="app"/>.</summary>
    public static void ConfigureEndpoints(
        WebApplication app,
        WorkloadServerTelemetry telemetry,
        WorkloadServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentNullException.ThrowIfNull(telemetry);
        ArgumentNullException.ThrowIfNull(options);

        var state = new WorkloadRuntimeState(options);

        // ASP.NET Core web middleware for exact physical request & concurrency telemetry.
        app.Use(async (context, next) =>
        {
            var path = context.Request.Path.Value ?? "/";
            var isControlEndpoint =
                string.Equals(path, "/health", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(path, "/api/metrics/counts", StringComparison.OrdinalIgnoreCase);

            if (isControlEndpoint)
            {
                await next(context).ConfigureAwait(false);
                return;
            }

            var headers = new Dictionary<string, string[]>(StringComparer.OrdinalIgnoreCase);
            foreach (var kvp in context.Request.Headers)
            {
                headers[kvp.Key] = kvp.Value.ToArray()!;
            }

            var cookies = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var kvp in context.Request.Cookies)
            {
                cookies[kvp.Key] = kvp.Value;
            }

            var trackedDims = telemetry.BeginTrackedRequest(
                context.Request.Method,
                path,
                options.TimeProvider.GetUtcNow(),
                headers,
                cookies);
            try
            {
                await next(context).ConfigureAwait(false);
            }
            finally
            {
                telemetry.EndTrackedRequest(trackedDims);
            }
        });

        app.MapGet("/health", static () => Results.Ok("ok"));

        app.MapGet("/api/metrics/counts", () => Results.Json(telemetry.GetSnapshot()));

        // POST /api/auth/session
        app.MapPost("/api/auth/session", async (HttpContext ctx) =>
        {
            var tenant = ctx.Request.Query["tenant"].FirstOrDefault();
            if (string.IsNullOrWhiteSpace(tenant) && ctx.Request.ContentLength is > 0 and <= 4096)
            {
                try
                {
                    using var doc = await JsonDocument.ParseAsync(ctx.Request.Body, cancellationToken: ctx.RequestAborted).ConfigureAwait(false);
                    if (doc.RootElement.TryGetProperty("tenant", out var tenantEl) && tenantEl.ValueKind == JsonValueKind.String)
                    {
                        tenant = tenantEl.GetString();
                    }
                }
                catch (JsonException)
                {
                    // Fall back to default tenant on non-JSON empty bodies.
                }
            }

            tenant = string.IsNullOrWhiteSpace(tenant) ? "default" : tenant.Trim();
            var session = state.CreateSession(tenant);

            ctx.Response.Headers.Append("Set-Cookie", $"sid={session.SessionId}; Path=/; HttpOnly");
            return Results.Json(new
            {
                sessionId = session.SessionId,
                signingSecret = session.SigningSecret,
                expiresAtUtc = session.ExpiresAtUtc,
            });
        });

        // GET /api/signed-a
        app.MapGet("/api/signed-a", (HttpContext ctx) =>
        {
            if (ctx.Request.Headers.ContainsKey("X-Sig-B") || ctx.Request.Headers.ContainsKey("X-Sig-C"))
            {
                return Results.Json(new { error = "header_leakage_detected" }, statusCode: StatusCodes.Status400BadRequest);
            }

            var tsRaw = ctx.Request.Headers["X-Ts-A"].FirstOrDefault();
            var nonce = ctx.Request.Headers["X-Nonce-A"].FirstOrDefault();
            var sig = ctx.Request.Headers["X-Sig-A"].FirstOrDefault();

            if (string.IsNullOrWhiteSpace(tsRaw) ||
                string.IsNullOrWhiteSpace(nonce) ||
                string.IsNullOrWhiteSpace(sig) ||
                !long.TryParse(tsRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var tsSeconds))
            {
                return Results.Json(new { error = "missing_signature_a_headers" }, statusCode: StatusCodes.Status401Unauthorized);
            }

            var nowUtc = options.TimeProvider.GetUtcNow();
            var skew = Math.Abs(nowUtc.ToUnixTimeSeconds() - tsSeconds);
            if (skew > options.SignatureFreshnessWindowSeconds)
            {
                return Results.Json(
                    new
                    {
                        error = "signature_expired",
                        serverTimeUtc = nowUtc,
                        skewSeconds = skew,
                    },
                    statusCode: StatusCodes.Status401Unauthorized);
            }

            var secret = state.ResolveSecret(ctx.Request);
            var expectedSig = WorkloadGoldenData.ComputeSignatureA(secret, tsRaw, nonce);
            if (!FixedTimeEqualsHex(expectedSig, sig))
            {
                return Results.Json(new { error = "invalid_signature_a" }, statusCode: StatusCodes.Status401Unauthorized);
            }

            return Results.Json(new
            {
                ok = true,
                endpoint = "signed-a",
                nonce,
                verifiedAtUtc = nowUtc,
                nextPath = "/api/signed-b",
            });
        });

        // POST /api/signed-b
        app.MapPost("/api/signed-b", async (HttpContext ctx) =>
        {
            if (ctx.Request.Headers.ContainsKey("X-Sig-A"))
            {
                return Results.Json(new { error = "header_leakage_x_sig_a" }, statusCode: StatusCodes.Status400BadRequest);
            }

            var customB = ctx.Request.Headers["X-Custom-B"].FirstOrDefault();
            var scopeB = ctx.Request.Headers["X-Scope-B"].FirstOrDefault();
            var sigB = ctx.Request.Headers["X-Sig-B"].FirstOrDefault();

            if (string.IsNullOrWhiteSpace(customB) ||
                string.IsNullOrWhiteSpace(scopeB) ||
                string.IsNullOrWhiteSpace(sigB))
            {
                return Results.Json(new { error = "missing_signature_b_headers" }, statusCode: StatusCodes.Status401Unauthorized);
            }

            var rawBody = await ReadBodyBytesAsync(ctx.Request.Body, 1 * 1024 * 1024, ctx.RequestAborted).ConfigureAwait(false);
            var expectedSig = WorkloadGoldenData.ComputeSignatureB(scopeB, rawBody);
            if (!FixedTimeEqualsHex(expectedSig, sigB))
            {
                return Results.Json(new { error = "invalid_signature_b" }, statusCode: StatusCodes.Status401Unauthorized);
            }

            var sku = "SKU-DEFAULT";
            if (rawBody.Length > 0)
            {
                try
                {
                    using var doc = JsonDocument.Parse(rawBody);
                    if (doc.RootElement.TryGetProperty("sku", out var skuEl) && skuEl.ValueKind == JsonValueKind.String)
                    {
                        sku = skuEl.GetString() ?? sku;
                    }
                }
                catch (JsonException)
                {
                    // Allow non-JSON body payloads while still verifying exact wire bytes signature.
                }
            }

            var fileToken = $"ft-{sku}-{scopeB}";
            return Results.Json(new
            {
                sku,
                price = 42.50m,
                fileToken,
                downloadPath = "/api/signed-c/download",
            });
        });

        // POST /api/signed-c/download
        app.MapPost("/api/signed-c/download", async (HttpContext ctx) =>
        {
            if (ctx.Request.Headers.ContainsKey("X-Sig-A") || ctx.Request.Headers.ContainsKey("X-Sig-B"))
            {
                ctx.Response.StatusCode = StatusCodes.Status400BadRequest;
                await ctx.Response.WriteAsJsonAsync(new { error = "header_leakage_detected" }, ctx.RequestAborted).ConfigureAwait(false);
                return;
            }

            var rawBody = await ReadBodyBytesAsync(ctx.Request.Body, 1 * 1024 * 1024, ctx.RequestAborted).ConfigureAwait(false);
            var fileToken = ctx.Request.Headers["X-File-Token"].FirstOrDefault()
                            ?? ctx.Request.Query["fileToken"].FirstOrDefault();

            if (string.IsNullOrWhiteSpace(fileToken) && rawBody.Length > 0)
            {
                try
                {
                    using var doc = JsonDocument.Parse(rawBody);
                    if (doc.RootElement.TryGetProperty("fileToken", out var tokEl) && tokEl.ValueKind == JsonValueKind.String)
                    {
                        fileToken = tokEl.GetString();
                    }
                }
                catch (JsonException)
                {
                    // Ignore parse errors for non-JSON bodies.
                }
            }

            var sigC = ctx.Request.Headers["X-Sig-C"].FirstOrDefault();
            if (string.IsNullOrWhiteSpace(fileToken) || string.IsNullOrWhiteSpace(sigC))
            {
                ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
                await ctx.Response.WriteAsJsonAsync(new { error = "missing_signature_c_headers" }, ctx.RequestAborted).ConfigureAwait(false);
                return;
            }

            var secret = state.ResolveSecret(ctx.Request);
            var expectedSig = WorkloadGoldenData.ComputeSignatureC(secret, fileToken, rawBody);
            if (!FixedTimeEqualsHex(expectedSig, sigC))
            {
                ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
                await ctx.Response.WriteAsJsonAsync(new { error = "invalid_signature_c" }, ctx.RequestAborted).ConfigureAwait(false);
                return;
            }

            var size = ParseClampedLong(ctx.Request.Query["size"].FirstOrDefault(), defaultValue: 65536, min: 1, max: 64L * 1024 * 1024);
            var seed = (int)ParseClampedLong(ctx.Request.Query["seed"].FirstOrDefault(), defaultValue: 7, min: int.MinValue, max: int.MaxValue);
            var noRange = string.Equals(ctx.Request.Query["noRange"].FirstOrDefault(), "true", StringComparison.OrdinalIgnoreCase);

            var fullSha256 = state.GetOrComputeSha256(seed, fileToken, size);
            var etag = $"\"{fullSha256[..16]}\"";

            ctx.Response.ContentType = "application/octet-stream";
            ctx.Response.Headers["X-Content-Sha256"] = fullSha256;
            ctx.Response.Headers.ETag = etag;
            ctx.Response.Headers["Accept-Ranges"] = noRange ? "none" : "bytes";

            var rangeStart = 0L;
            var rangeEnd = size - 1;
            var isPartial = false;

            if (!noRange && ctx.Request.Headers.TryGetValue("Range", out var rangeValues))
            {
                var ifRange = ctx.Request.Headers["If-Range"].FirstOrDefault();
                var ifRangeSatisfied = string.IsNullOrWhiteSpace(ifRange) ||
                                       string.Equals(ifRange.Trim(), etag, StringComparison.Ordinal);

                if (ifRangeSatisfied)
                {
                    var rangeHeader = rangeValues.FirstOrDefault() ?? string.Empty;
                    if (!TryParseSingleByteRange(rangeHeader, size, out rangeStart, out rangeEnd))
                    {
                        ctx.Response.StatusCode = StatusCodes.Status416RangeNotSatisfiable;
                        ctx.Response.Headers["Content-Range"] = string.Create(CultureInfo.InvariantCulture, $"bytes */{size}");
                        return;
                    }

                    isPartial = true;
                }
            }

            var length = rangeEnd - rangeStart + 1;
            if (isPartial)
            {
                ctx.Response.StatusCode = StatusCodes.Status206PartialContent;
                ctx.Response.Headers["Content-Range"] = string.Create(
                    CultureInfo.InvariantCulture,
                    $"bytes {rangeStart}-{rangeEnd}/{size}");
            }
            else
            {
                ctx.Response.StatusCode = StatusCodes.Status200OK;
            }

            ctx.Response.ContentLength = length;

            var chunk = ArrayPool<byte>.Shared.Rent(16384);
            try
            {
                var current = rangeStart;
                var remaining = length;
                while (remaining > 0)
                {
                    var toWrite = (int)Math.Min(chunk.Length, remaining);
                    WorkloadGoldenData.FillDeterministicSlice(seed, fileToken, current, chunk.AsSpan(0, toWrite));
                    await ctx.Response.Body.WriteAsync(chunk.AsMemory(0, toWrite), ctx.RequestAborted).ConfigureAwait(false);
                    current += toWrite;
                    remaining -= toWrite;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(chunk);
            }
        });

        // GET /api/catalog?cursor=...&pageSize=...&totalItems=...
        app.MapGet("/api/catalog", (HttpContext ctx) =>
        {
            var totalItems = (int)ParseClampedLong(ctx.Request.Query["totalItems"].FirstOrDefault(), defaultValue: 25, min: 1, max: 10000);
            var pageSize = (int)ParseClampedLong(ctx.Request.Query["pageSize"].FirstOrDefault(), defaultValue: 10, min: 1, max: 500);
            var cursorRaw = ctx.Request.Query["cursor"].FirstOrDefault();
            var offset = (int)ParseClampedLong(cursorRaw, defaultValue: 0, min: 0, max: totalItems);

            var count = Math.Max(0, Math.Min(pageSize, totalItems - offset));
            var items = new WorkloadCatalogItem[count];
            for (var i = 0; i < count; i++)
            {
                items[i] = WorkloadGoldenData.GetCatalogItem(offset + i + 1);
            }

            var nextOffset = offset + count;
            var nextCursor = nextOffset < totalItems ? nextOffset.ToString(CultureInfo.InvariantCulture) : null;
            return Results.Json(new WorkloadCatalogPage(items, cursorRaw, nextCursor, totalItems));
        });

        // GET /api/html/product/{id}?malformed=true
        app.MapGet("/api/html/product/{id:int}", (int id, HttpContext ctx) =>
        {
            var malformed = string.Equals(ctx.Request.Query["malformed"].FirstOrDefault(), "true", StringComparison.OrdinalIgnoreCase);
            var golden = WorkloadGoldenData.GetExpectedProductHtml(id);
            var html = BuildProductHtml(golden, malformed);
            return Results.Content(html, "text/html; charset=utf-8");
        });

        // GET /api/csv/items?rows=10
        app.MapGet("/api/csv/items", (HttpContext ctx) =>
        {
            var rows = (int)ParseClampedLong(ctx.Request.Query["rows"].FirstOrDefault(), defaultValue: 10, min: 1, max: 10000);
            var sb = new StringBuilder(rows * 96);
            sb.Append("id,sku,description,price\n");
            for (var i = 1; i <= rows; i++)
            {
                var item = WorkloadGoldenData.GetCatalogItem(i);
                sb.Append(CultureInfo.InvariantCulture, $"{item.Id},{item.Sku},\"Line 1 for {item.Sku}\nLine 2, \"\"quoted\"\"\",{item.Price:F2}\n");
            }

            return Results.Content(sb.ToString(), "text/csv; charset=utf-8");
        });

        // GET /api/xml/feed?items=5
        app.MapGet("/api/xml/feed", (HttpContext ctx) =>
        {
            var count = (int)ParseClampedLong(ctx.Request.Query["items"].FirstOrDefault(), defaultValue: 5, min: 1, max: 5000);
            var sb = new StringBuilder(count * 128);
            sb.Append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<feed version=\"1\">\n");
            for (var i = 1; i <= count; i++)
            {
                var item = WorkloadGoldenData.GetCatalogItem(i);
                sb.Append(CultureInfo.InvariantCulture, $"  <item id=\"{item.Id}\"><sku>{item.Sku}</sku><title>{WebUtility.HtmlEncode(item.Title)}</title><price>{item.Price:F2}</price></item>\n");
            }

            sb.Append("</feed>");
            return Results.Content(sb.ToString(), "application/xml; charset=utf-8");
        });

        // Redirect endpoints
        app.MapGet("/api/redirect/safe", (HttpContext ctx) =>
        {
            ctx.Response.StatusCode = StatusCodes.Status302Found;
            ctx.Response.Headers.Location = "/api/echo-headers";
            return Task.CompletedTask;
        });

        app.MapGet("/api/redirect/ssrf", (HttpContext ctx) =>
        {
            ctx.Response.StatusCode = StatusCodes.Status302Found;
            ctx.Response.Headers.Location = "http://169.254.169.254/latest/meta-data/";
            return Task.CompletedTask;
        });

        app.MapGet("/api/redirect/loop", (HttpContext ctx) =>
        {
            var hop = (int)ParseClampedLong(ctx.Request.Query["hop"].FirstOrDefault(), defaultValue: 0, min: 0, max: 1000);
            ctx.Response.StatusCode = StatusCodes.Status302Found;
            ctx.Response.Headers.Location = string.Create(CultureInfo.InvariantCulture, $"/api/redirect/loop?hop={hop + 1}");
            return Task.CompletedTask;
        });

        // GET /api/slow-stream?chunks=20&chunkBytes=4096&delayMs=25
        app.MapGet("/api/slow-stream", async (HttpContext ctx) =>
        {
            var chunks = (int)ParseClampedLong(ctx.Request.Query["chunks"].FirstOrDefault(), defaultValue: 20, min: 1, max: 10000);
            var chunkBytes = (int)ParseClampedLong(ctx.Request.Query["chunkBytes"].FirstOrDefault(), defaultValue: 4096, min: 1, max: 1024 * 1024);
            var delayMs = (int)ParseClampedLong(ctx.Request.Query["delayMs"].FirstOrDefault(), defaultValue: 25, min: 0, max: 60000);

            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/octet-stream";
            await ctx.Response.StartAsync(ctx.RequestAborted).ConfigureAwait(false);

            var buffer = ArrayPool<byte>.Shared.Rent(chunkBytes);
            try
            {
                for (var i = 0; i < chunks; i++)
                {
                    if (delayMs > 0)
                    {
                        await Task.Delay(delayMs, ctx.RequestAborted).ConfigureAwait(false);
                    }

                    Array.Fill(buffer, (byte)((i % 26) + 'a'), 0, chunkBytes);
                    await ctx.Response.Body.WriteAsync(buffer.AsMemory(0, chunkBytes), ctx.RequestAborted).ConfigureAwait(false);
                    await ctx.Response.Body.FlushAsync(ctx.RequestAborted).ConfigureAwait(false);
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        });

        // GET /api/flaky?key=...&failCount=2&status=429&retryAfter=1
        app.MapGet("/api/flaky", (HttpContext ctx) =>
        {
            var key = ctx.Request.Query["key"].FirstOrDefault() ?? "default";
            var failCount = (int)ParseClampedLong(ctx.Request.Query["failCount"].FirstOrDefault(), defaultValue: 2, min: 0, max: 100);
            var status = (int)ParseClampedLong(ctx.Request.Query["status"].FirstOrDefault(), defaultValue: 429, min: 400, max: 599);
            var retryAfter = (int)ParseClampedLong(ctx.Request.Query["retryAfter"].FirstOrDefault(), defaultValue: 1, min: 0, max: 3600);

            var attempt = state.IncrementFlaky(key);
            if (attempt <= failCount)
            {
                ctx.Response.Headers["Retry-After"] = retryAfter.ToString(CultureInfo.InvariantCulture);
                return Results.Json(new { key, attempt, ok = false }, statusCode: status);
            }

            return Results.Json(new { key, attempt, ok = true });
        });

        // GET /api/gzip-bomb?uncompressedBytes=2097152
        app.MapGet("/api/gzip-bomb", async (HttpContext ctx) =>
        {
            var uncompressedBytes = (int)ParseClampedLong(
                ctx.Request.Query["uncompressedBytes"].FirstOrDefault(),
                defaultValue: 2 * 1024 * 1024,
                min: 32 * 1024,
                max: 32 * 1024 * 1024);

            var compressed = state.GetOrBuildGzipBomb(uncompressedBytes);
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "text/plain; charset=utf-8";
            ctx.Response.Headers.ContentEncoding = "gzip";
            ctx.Response.ContentLength = compressed.Length;
            await ctx.Response.Body.WriteAsync(compressed, ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/gzip-valid (legitimate small gzipped JSON)
        app.MapGet("/api/gzip-valid", async (HttpContext ctx) =>
        {
            var jsonBytes = Encoding.UTF8.GetBytes("{\"status\":\"compressed-ok\",\"items\":[1,2,3,4,5]}");
            using var ms = new MemoryStream();
            using (var gzip = new GZipStream(ms, CompressionLevel.Fastest, leaveOpen: true))
            {
                gzip.Write(jsonBytes);
            }

            var compressed = ms.ToArray();
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/json; charset=utf-8";
            ctx.Response.Headers.ContentEncoding = "gzip";
            ctx.Response.ContentLength = compressed.Length;
            await ctx.Response.Body.WriteAsync(compressed, ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/deflate-valid (RFC 1950 zlib-wrapped deflate per RFC 9110 §8.4)
        app.MapGet("/api/deflate-valid", async (HttpContext ctx) =>
        {
            var jsonBytes = Encoding.UTF8.GetBytes("{\"status\":\"deflate-zlib-ok\",\"codec\":\"rfc1950\"}");
            using var ms = new MemoryStream();
            using (var zlib = new ZLibStream(ms, CompressionLevel.Fastest, leaveOpen: true))
            {
                zlib.Write(jsonBytes);
            }

            var compressed = ms.ToArray();
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/json; charset=utf-8";
            ctx.Response.Headers.ContentEncoding = "deflate";
            ctx.Response.ContentLength = compressed.Length;
            await ctx.Response.Body.WriteAsync(compressed, ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/deflate-raw (legacy raw RFC 1951 deflate fallback test)
        app.MapGet("/api/deflate-raw", async (HttpContext ctx) =>
        {
            var jsonBytes = Encoding.UTF8.GetBytes("{\"status\":\"deflate-raw-ok\",\"codec\":\"rfc1951\"}");
            using var ms = new MemoryStream();
            using (var deflate = new DeflateStream(ms, CompressionLevel.Fastest, leaveOpen: true))
            {
                deflate.Write(jsonBytes);
            }

            var compressed = ms.ToArray();
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/json; charset=utf-8";
            ctx.Response.Headers.ContentEncoding = "deflate";
            ctx.Response.ContentLength = compressed.Length;
            await ctx.Response.Body.WriteAsync(compressed, ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/brotli-valid (Brotli Content-Encoding: br)
        app.MapGet("/api/brotli-valid", async (HttpContext ctx) =>
        {
            var jsonBytes = Encoding.UTF8.GetBytes("{\"status\":\"brotli-ok\",\"codec\":\"br\"}");
            using var ms = new MemoryStream();
            using (var br = new BrotliStream(ms, CompressionLevel.Fastest, leaveOpen: true))
            {
                br.Write(jsonBytes);
            }

            var compressed = ms.ToArray();
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/json; charset=utf-8";
            ctx.Response.Headers.ContentEncoding = "br";
            ctx.Response.ContentLength = compressed.Length;
            await ctx.Response.Body.WriteAsync(compressed, ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/gzip-corrupt (10-byte gzip header followed by invalid deflate/CRC bytes for InvalidDataException classification test)
        app.MapGet("/api/gzip-corrupt", async (HttpContext ctx) =>
        {
            byte[] corrupt =
            [
                0x1F, 0x8B, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0xFF, 0xFF, 0xFF, 0xFF, 0xDE, 0xAD, 0xBE, 0xEF,
            ];
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/json; charset=utf-8";
            ctx.Response.Headers.ContentEncoding = "gzip";
            ctx.Response.ContentLength = corrupt.Length;
            await ctx.Response.Body.WriteAsync(corrupt, ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/slow-headers?delayMs=350 (delays before headers are flushed for HeadersTimeout testing)
        app.MapGet("/api/slow-headers", async (HttpContext ctx) =>
        {
            var delayMs = (int)ParseClampedLong(ctx.Request.Query["delayMs"].FirstOrDefault(), defaultValue: 350, min: 0, max: 60000);
            if (delayMs > 0)
            {
                await Task.Delay(delayMs, ctx.RequestAborted).ConfigureAwait(false);
            }

            ctx.Response.StatusCode = StatusCodes.Status200OK;
            await ctx.Response.WriteAsJsonAsync(new { ok = true, delayMs }, ctx.RequestAborted).ConfigureAwait(false);
        });

        // POST / PUT / PATCH /api/redirect/preserve?status=307 (307/308 redirect preserving method & body)
        app.MapMethods("/api/redirect/preserve", ["POST", "PUT", "PATCH"], async (HttpContext ctx) =>
        {
            var status = (int)ParseClampedLong(ctx.Request.Query["status"].FirstOrDefault(), defaultValue: 307, min: 301, max: 308);
            // Drain incoming request body cleanly so HTTP/1.1 keep-alive connection stays clean.
            _ = await ReadBodyBytesAsync(ctx.Request.Body, 1 * 1024 * 1024, ctx.RequestAborted).ConfigureAwait(false);
            ctx.Response.StatusCode = status;
            ctx.Response.Headers.Location = "/api/echo-body";
        });

        // POST / PUT / PATCH /api/echo-body
        app.MapMethods("/api/echo-body", ["POST", "PUT", "PATCH"], async (HttpContext ctx) =>
        {
            var body = await ReadBodyBytesAsync(ctx.Request.Body, 1 * 1024 * 1024, ctx.RequestAborted).ConfigureAwait(false);
            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var kvp in ctx.Request.Headers)
            {
                headers[kvp.Key] = string.Join(", ", kvp.Value.ToArray());
            }

            return Results.Json(new
            {
                method = ctx.Request.Method,
                length = body.Length,
                sha256 = Convert.ToHexStringLower(SHA256.HashData(body)),
                headers,
            });
        });

        // GET/POST /api/echo-headers
        app.MapMethods("/api/echo-headers", ["GET", "POST"], (HttpContext ctx) =>
        {
            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var kvp in ctx.Request.Headers)
            {
                headers[kvp.Key] = string.Join(", ", kvp.Value.ToArray());
            }

            var cookies = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var kvp in ctx.Request.Cookies)
            {
                cookies[kvp.Key] = kvp.Value;
            }

            return Results.Json(new
            {
                method = ctx.Request.Method,
                path = ctx.Request.Path.Value,
                query = ctx.Request.QueryString.Value ?? string.Empty,
                headers,
                cookies,
            });
        });

        // GET/HEAD /api/assets/file?id=...&size=...&seed=...&noRange=false&weakEtag=false&delayPerChunkMs=0&chunkBytes=16384
        app.MapMethods("/api/assets/file", ["GET", "HEAD"], async (HttpContext ctx) =>
        {
            var id = ctx.Request.Query["id"].FirstOrDefault() ?? "asset-1";
            var size = ParseClampedLong(ctx.Request.Query["size"].FirstOrDefault(), defaultValue: 262144, min: 1, max: 64L * 1024 * 1024);
            var seed = (int)ParseClampedLong(ctx.Request.Query["seed"].FirstOrDefault(), defaultValue: 11, min: int.MinValue, max: int.MaxValue);
            var noRange = string.Equals(ctx.Request.Query["noRange"].FirstOrDefault(), "true", StringComparison.OrdinalIgnoreCase);
            var weakEtag = string.Equals(ctx.Request.Query["weakEtag"].FirstOrDefault(), "true", StringComparison.OrdinalIgnoreCase);
            var delayPerChunkMs = (int)ParseClampedLong(ctx.Request.Query["delayPerChunkMs"].FirstOrDefault(), defaultValue: 0, min: 0, max: 5000);
            var chunkBytes = (int)ParseClampedLong(ctx.Request.Query["chunkBytes"].FirstOrDefault(), defaultValue: 16384, min: 512, max: 256 * 1024);

            var fullSha256 = state.GetOrComputeSha256(seed, id, size);
            var etag = weakEtag ? $"W/\"{fullSha256[..16]}\"" : $"\"{fullSha256[..16]}\"";

            ctx.Response.ContentType = "application/octet-stream";
            ctx.Response.Headers["X-Content-Sha256"] = fullSha256;
            ctx.Response.Headers.ETag = etag;
            ctx.Response.Headers.LastModified = "Wed, 18 Dec 2026 00:00:00 GMT";
            ctx.Response.Headers["Accept-Ranges"] = noRange ? "none" : "bytes";

            var ifNoneMatch = ctx.Request.Headers.IfNoneMatch.FirstOrDefault();
            if (!string.IsNullOrWhiteSpace(ifNoneMatch) &&
                string.Equals(ifNoneMatch.Trim(), etag, StringComparison.Ordinal))
            {
                ctx.Response.StatusCode = StatusCodes.Status304NotModified;
                return;
            }

            var rangeStart = 0L;
            var rangeEnd = size - 1;
            var isPartial = false;

            if (!noRange && ctx.Request.Headers.TryGetValue("Range", out var rangeValues))
            {
                var ifRange = ctx.Request.Headers["If-Range"].FirstOrDefault();
                var ifRangeSatisfied = string.IsNullOrWhiteSpace(ifRange) ||
                                       (!weakEtag && string.Equals(ifRange.Trim(), etag, StringComparison.Ordinal));

                if (ifRangeSatisfied)
                {
                    var rangeHeader = rangeValues.FirstOrDefault() ?? string.Empty;
                    if (!TryParseSingleByteRange(rangeHeader, size, out rangeStart, out rangeEnd))
                    {
                        ctx.Response.StatusCode = StatusCodes.Status416RangeNotSatisfiable;
                        ctx.Response.Headers["Content-Range"] = string.Create(CultureInfo.InvariantCulture, $"bytes */{size}");
                        return;
                    }

                    isPartial = true;
                }
            }

            var length = rangeEnd - rangeStart + 1;
            if (isPartial)
            {
                ctx.Response.StatusCode = StatusCodes.Status206PartialContent;
                ctx.Response.Headers["Content-Range"] = string.Create(
                    CultureInfo.InvariantCulture,
                    $"bytes {rangeStart}-{rangeEnd}/{size}");
            }
            else
            {
                ctx.Response.StatusCode = StatusCodes.Status200OK;
            }

            ctx.Response.ContentLength = length;
            if (HttpMethods.IsHead(ctx.Request.Method))
            {
                return;
            }

            await WriteDeterministicStreamAsync(
                ctx.Response.Body,
                seed,
                id,
                rangeStart,
                length,
                chunkBytes,
                delayPerChunkMs,
                ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET/HEAD /api/assets/rotating?key=...&size=...&seed1=101&seed2=202&rotateAfter=1&ignoreIfRange=false
        app.MapMethods("/api/assets/rotating", ["GET", "HEAD"], async (HttpContext ctx) =>
        {
            var key = ctx.Request.Query["key"].FirstOrDefault() ?? "rot-1";
            var size = ParseClampedLong(ctx.Request.Query["size"].FirstOrDefault(), defaultValue: 262144, min: 1, max: 64L * 1024 * 1024);
            var seed1 = (int)ParseClampedLong(ctx.Request.Query["seed1"].FirstOrDefault(), defaultValue: 101, min: int.MinValue, max: int.MaxValue);
            var seed2 = (int)ParseClampedLong(ctx.Request.Query["seed2"].FirstOrDefault(), defaultValue: 202, min: int.MinValue, max: int.MaxValue);
            var rotateAfter = (int)ParseClampedLong(ctx.Request.Query["rotateAfter"].FirstOrDefault(), defaultValue: 1, min: 1, max: 100);
            var ignoreIfRange = string.Equals(ctx.Request.Query["ignoreIfRange"].FirstOrDefault(), "true", StringComparison.OrdinalIgnoreCase);

            var hitCount = state.IncrementRotating(key);
            var activeSeed = hitCount <= rotateAfter ? seed1 : seed2;
            var activeToken = hitCount <= rotateAfter ? $"{key}-v1" : $"{key}-v2";

            var fullSha256 = state.GetOrComputeSha256(activeSeed, activeToken, size);
            var etag = $"\"{fullSha256[..16]}\"";

            ctx.Response.ContentType = "application/octet-stream";
            ctx.Response.Headers["X-Content-Sha256"] = fullSha256;
            ctx.Response.Headers["X-Asset-Version"] = hitCount <= rotateAfter ? "1" : "2";
            ctx.Response.Headers.ETag = etag;
            ctx.Response.Headers["Accept-Ranges"] = "bytes";

            var rangeStart = 0L;
            var rangeEnd = size - 1;
            var isPartial = false;

            if (ctx.Request.Headers.TryGetValue("Range", out var rangeValues))
            {
                var ifRange = ctx.Request.Headers["If-Range"].FirstOrDefault();
                var ifRangeSatisfied = ignoreIfRange ||
                                       string.IsNullOrWhiteSpace(ifRange) ||
                                       string.Equals(ifRange.Trim(), etag, StringComparison.Ordinal);

                if (ifRangeSatisfied)
                {
                    var rangeHeader = rangeValues.FirstOrDefault() ?? string.Empty;
                    if (!TryParseSingleByteRange(rangeHeader, size, out rangeStart, out rangeEnd))
                    {
                        ctx.Response.StatusCode = StatusCodes.Status416RangeNotSatisfiable;
                        ctx.Response.Headers["Content-Range"] = string.Create(CultureInfo.InvariantCulture, $"bytes */{size}");
                        return;
                    }

                    isPartial = true;
                }
            }

            var length = rangeEnd - rangeStart + 1;
            if (isPartial)
            {
                ctx.Response.StatusCode = StatusCodes.Status206PartialContent;
                ctx.Response.Headers["Content-Range"] = string.Create(
                    CultureInfo.InvariantCulture,
                    $"bytes {rangeStart}-{rangeEnd}/{size}");
            }
            else
            {
                ctx.Response.StatusCode = StatusCodes.Status200OK;
            }

            ctx.Response.ContentLength = length;
            if (HttpMethods.IsHead(ctx.Request.Method))
            {
                return;
            }

            await WriteDeterministicStreamAsync(
                ctx.Response.Body,
                activeSeed,
                activeToken,
                rangeStart,
                length,
                chunkBytes: 16384,
                delayPerChunkMs: 0,
                ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET/HEAD /api/assets/unknown-length?id=...&size=...&seed=...&delayPerChunkMs=0&chunkBytes=16384
        app.MapMethods("/api/assets/unknown-length", ["GET", "HEAD"], async (HttpContext ctx) =>
        {
            var id = ctx.Request.Query["id"].FirstOrDefault() ?? "stream-1";
            var size = ParseClampedLong(ctx.Request.Query["size"].FirstOrDefault(), defaultValue: 131072, min: 1, max: 64L * 1024 * 1024);
            var seed = (int)ParseClampedLong(ctx.Request.Query["seed"].FirstOrDefault(), defaultValue: 33, min: int.MinValue, max: int.MaxValue);
            var delayPerChunkMs = (int)ParseClampedLong(ctx.Request.Query["delayPerChunkMs"].FirstOrDefault(), defaultValue: 0, min: 0, max: 5000);
            var chunkBytes = (int)ParseClampedLong(ctx.Request.Query["chunkBytes"].FirstOrDefault(), defaultValue: 16384, min: 512, max: 256 * 1024);

            var fullSha256 = state.GetOrComputeSha256(seed, id, size);
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/octet-stream";
            ctx.Response.Headers["X-Content-Sha256"] = fullSha256;
            if (HttpMethods.IsHead(ctx.Request.Method))
            {
                return;
            }

            // Intentionally omit Content-Length so Kestrel emits chunked transfer encoding!
            await ctx.Response.StartAsync(ctx.RequestAborted).ConfigureAwait(false);

            await WriteDeterministicStreamAsync(
                ctx.Response.Body,
                seed,
                id,
                startOffset: 0,
                length: size,
                chunkBytes,
                delayPerChunkMs,
                ctx.RequestAborted).ConfigureAwait(false);
        });

        // GET /api/assets/page-with-ssrf-subresource (for Playwright RouteAsync SSRF subresource interception tests)
        app.MapGet("/api/assets/page-with-ssrf-subresource", () =>
        {
            const string html = """
                <!DOCTYPE html>
                <html lang="en">
                <head><meta charset="utf-8" /><title>Browser SSRF Isolation Check</title></head>
                <body>
                  <h1 id="headline">Crawler V7 Browser Sandbox</h1>
                  <img id="blocked-meta" src="http://169.254.169.254/latest/meta-data/" alt="blocked" />
                  <p id="status">rendered-ok</p>
                </body>
                </html>
                """;
            return Results.Content(html, "text/html; charset=utf-8");
        });

        // GET /api/incremental/product/{sku} (live ETag/Last-Modified/304 endpoint for P16/W08 incremental verification)
        app.MapGet("/api/incremental/product/{sku}", (string sku, HttpContext ctx) =>
        {
            var entry = state.GetOrCreateIncrementalProduct(sku);
            var payload = JsonSerializer.SerializeToUtf8Bytes(new
            {
                sku = entry.Sku,
                price = entry.Price,
                currency = "USD",
                revision = entry.Revision,
            });
            var sha = Convert.ToHexStringLower(SHA256.HashData(payload));
            var etag = $"\"{sha[..16]}\"";

            ctx.Response.Headers.ETag = etag;
            ctx.Response.Headers.LastModified = entry.LastModifiedUtc.ToString("R", CultureInfo.InvariantCulture);
            ctx.Response.Headers.Vary = "Accept-Encoding";
            ctx.Response.Headers["X-Product-Revision"] = entry.Revision.ToString(CultureInfo.InvariantCulture);

            var ifNoneMatch = ctx.Request.Headers.IfNoneMatch.FirstOrDefault();
            if (!string.IsNullOrWhiteSpace(ifNoneMatch) &&
                string.Equals(ifNoneMatch.Trim(), etag, StringComparison.Ordinal))
            {
                ctx.Response.StatusCode = StatusCodes.Status304NotModified;
                return Task.CompletedTask;
            }

            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/json; charset=utf-8";
            ctx.Response.ContentLength = payload.Length;
            return ctx.Response.Body.WriteAsync(payload, ctx.RequestAborted).AsTask();
        });

        // POST /api/incremental/product/{sku}/price?price=49.95 (mutates synthetic price to trigger real change detection)
        app.MapPost("/api/incremental/product/{sku}/price", (string sku, HttpContext ctx) =>
        {
            var rawPrice = ctx.Request.Query["price"].FirstOrDefault();
            if (string.IsNullOrWhiteSpace(rawPrice) ||
                !decimal.TryParse(rawPrice, NumberStyles.Number, CultureInfo.InvariantCulture, out var newPrice) ||
                newPrice < 0m)
            {
                return Results.BadRequest(new { error = "invalid_price" });
            }

            var updated = state.UpdateIncrementalProductPrice(sku, Math.Round(newPrice, 2));
            return Results.Json(new
            {
                sku = updated.Sku,
                price = updated.Price,
                revision = updated.Revision,
                lastModifiedUtc = updated.LastModifiedUtc,
            });
        });
    }

    private static async Task WriteDeterministicStreamAsync(
        Stream body,
        int seed,
        string token,
        long startOffset,
        long length,
        int chunkBytes,
        int delayPerChunkMs,
        CancellationToken ct)
    {
        var chunk = ArrayPool<byte>.Shared.Rent(chunkBytes);
        try
        {
            var current = startOffset;
            var remaining = length;
            while (remaining > 0)
            {
                if (delayPerChunkMs > 0)
                {
                    await Task.Delay(delayPerChunkMs, ct).ConfigureAwait(false);
                }

                var toWrite = (int)Math.Min(chunkBytes, remaining);
                WorkloadGoldenData.FillDeterministicSlice(seed, token, current, chunk.AsSpan(0, toWrite));
                await body.WriteAsync(chunk.AsMemory(0, toWrite), ct).ConfigureAwait(false);
                if (delayPerChunkMs > 0)
                {
                    await body.FlushAsync(ct).ConfigureAwait(false);
                }

                current += toWrite;
                remaining -= toWrite;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(chunk);
        }
    }

    private static string BuildProductHtml(WorkloadHtmlProductGolden golden, bool malformed)
    {
        if (!malformed)
        {
            return $"""
                <!DOCTYPE html>
                <html lang="en">
                <head>
                  <meta charset="utf-8" />
                  <title>{WebUtility.HtmlEncode(golden.Title)}</title>
                </head>
                <body>
                  <article class="product" data-sku="{golden.Sku}">
                    <h1 class="title">{WebUtility.HtmlEncode(golden.Title)}</h1>
                    <span class="price" data-currency="{golden.Currency}">{golden.PriceText}</span>
                    <ul class="specs">
                      <li>{WebUtility.HtmlEncode(golden.Specs[0])}</li>
                      <li>{WebUtility.HtmlEncode(golden.Specs[1])}</li>
                      <li>{WebUtility.HtmlEncode(golden.Specs[2])}</li>
                    </ul>
                    <nav class="links">
                      <a class="related" href="{golden.RelativeLinks[0]}">Back to Catalog</a>
                      <a class="related" href="{golden.RelativeLinks[1]}">Next Product</a>
                      <a class="related" href="{golden.RelativeLinks[2]}">Product Image</a>
                    </nav>
                  </article>
                </body>
                </html>
                """;
        }

        // Intentionally malformed HTML5 (missing doctype, unclosed <head>/<p>/<li>/<a>/<article>/<body>/<html>,
        // unquoted attributes) that WHATWG HTML5 recovery must parse to identical golden fields.
        return $"""
            <html><head><title>{WebUtility.HtmlEncode(golden.Title)}</title>
            <body>
              <article class=product data-sku={golden.Sku}>
                <h1 class="title">{WebUtility.HtmlEncode(golden.Title)}</h1>
                <p><span class="price" data-currency={golden.Currency}>{golden.PriceText}</span>
                <ul class="specs">
                  <li>{WebUtility.HtmlEncode(golden.Specs[0])}
                  <li>{WebUtility.HtmlEncode(golden.Specs[1])}
                  <li>Origin: Synthetic &amp; Verified
                </ul>
                <nav class="links">
                  <a class="related" href="{golden.RelativeLinks[0]}">Back to Catalog</a>
                  <a class="related" href="{golden.RelativeLinks[1]}">Next Product
                  <a class="related" href="{golden.RelativeLinks[2]}">Product Image</a>
                </nav>
            """;
    }

    private static async Task<byte[]> ReadBodyBytesAsync(Stream body, int maxBytes, CancellationToken ct)
    {
        using var ms = new MemoryStream();
        var buffer = ArrayPool<byte>.Shared.Rent(8192);
        try
        {
            while (true)
            {
                var read = await body.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                if (ms.Length + read > maxBytes)
                {
                    throw new InvalidOperationException("Request body exceeded workload server cap.");
                }

                ms.Write(buffer, 0, read);
            }

            return ms.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static bool TryParseSingleByteRange(string header, long totalSize, out long start, out long end)
    {
        start = 0;
        end = totalSize - 1;

        var trimmed = header.Trim();
        if (!trimmed.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var spec = trimmed["bytes=".Length..].Trim();
        if (spec.Contains(',', StringComparison.Ordinal))
        {
            return false;
        }

        var dash = spec.IndexOf('-');
        if (dash < 0)
        {
            return false;
        }

        var startPart = spec[..dash].Trim();
        var endPart = spec[(dash + 1)..].Trim();

        if (startPart.Length == 0)
        {
            if (!long.TryParse(endPart, NumberStyles.Integer, CultureInfo.InvariantCulture, out var suffixLength) ||
                suffixLength <= 0)
            {
                return false;
            }

            start = Math.Max(0, totalSize - suffixLength);
            end = totalSize - 1;
            return start <= end;
        }

        if (!long.TryParse(startPart, NumberStyles.Integer, CultureInfo.InvariantCulture, out start) ||
            start < 0 ||
            start >= totalSize)
        {
            return false;
        }

        if (endPart.Length == 0)
        {
            end = totalSize - 1;
            return true;
        }

        if (!long.TryParse(endPart, NumberStyles.Integer, CultureInfo.InvariantCulture, out end) || end < start)
        {
            return false;
        }

        if (end >= totalSize)
        {
            end = totalSize - 1;
        }

        return true;
    }

    private static bool FixedTimeEqualsHex(string expectedHex, string providedHex)
    {
        var expectedBytes = Encoding.ASCII.GetBytes(expectedHex);
        var providedBytes = Encoding.ASCII.GetBytes(providedHex.Trim());
        return expectedBytes.Length == providedBytes.Length &&
               CryptographicOperations.FixedTimeEquals(expectedBytes, providedBytes);
    }

    private static long ParseClampedLong(string? raw, long defaultValue, long min, long max)
    {
        if (string.IsNullOrWhiteSpace(raw) ||
            !long.TryParse(raw.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            return defaultValue;
        }

        return Math.Clamp(parsed, min, max);
    }

    private sealed class WorkloadRuntimeState(WorkloadServerOptions options)
    {
        private readonly ConcurrentDictionary<string, IssuedSession> _sessions = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, int> _flakyCounters = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, int> _rotatingCounters = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, IncrementalProductState> _incrementalProducts = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<(int Seed, string Token, long Size), string> _shaCache = new();
        private readonly ConcurrentDictionary<int, byte[]> _gzipBombCache = new();
        private long _sessionSeq;

        public IssuedSession CreateSession(string tenant)
        {
            var seq = Interlocked.Increment(ref _sessionSeq);
            var sessionId = string.Create(CultureInfo.InvariantCulture, $"{tenant}-{seq}");
            var secret = string.Create(CultureInfo.InvariantCulture, $"sec-{tenant}-{seq}-v7");
            var expires = options.TimeProvider.GetUtcNow().AddMinutes(10);
            var session = new IssuedSession(sessionId, secret, expires);
            _sessions[sessionId] = session;
            return session;
        }

        public string ResolveSecret(HttpRequest request)
        {
            if (request.Cookies.TryGetValue("sid", out var sid) &&
                !string.IsNullOrWhiteSpace(sid) &&
                _sessions.TryGetValue(sid, out var session))
            {
                return session.SigningSecret;
            }

            return options.DefaultSigningSecret;
        }

        public int IncrementFlaky(string key) =>
            _flakyCounters.AddOrUpdate(key, 1, static (_, current) => current + 1);

        public int IncrementRotating(string key) =>
            _rotatingCounters.AddOrUpdate(key, 1, static (_, current) => current + 1);

        public IncrementalProductState GetOrCreateIncrementalProduct(string sku)
        {
            var normalized = sku.Trim();
            return _incrementalProducts.GetOrAdd(
                normalized,
                k => new IncrementalProductState(k, 19.99m, 1, options.TimeProvider.GetUtcNow()));
        }

        public IncrementalProductState UpdateIncrementalProductPrice(string sku, decimal newPrice)
        {
            var normalized = sku.Trim();
            var now = options.TimeProvider.GetUtcNow();
            return _incrementalProducts.AddOrUpdate(
                normalized,
                k => new IncrementalProductState(k, newPrice, 1, now),
                (_, current) => new IncrementalProductState(current.Sku, newPrice, current.Revision + 1, now));
        }

        public string GetOrComputeSha256(int seed, string token, long size) =>
            _shaCache.GetOrAdd((seed, token, size), static k => WorkloadGoldenData.ComputeDeterministicSha256Hex(k.Seed, k.Token, k.Size));

        public byte[] GetOrBuildGzipBomb(int uncompressedBytes) =>
            _gzipBombCache.GetOrAdd(uncompressedBytes, static size =>
            {
                using var ms = new MemoryStream();
                using (var gzip = new GZipStream(ms, CompressionLevel.SmallestSize, leaveOpen: true))
                {
                    var block = new byte[16384];
                    Array.Fill(block, (byte)'A');
                    var remaining = size;
                    while (remaining > 0)
                    {
                        var write = Math.Min(block.Length, remaining);
                        gzip.Write(block, 0, write);
                        remaining -= write;
                    }
                }

                return ms.ToArray();
            });
    }

    private sealed record IssuedSession(string SessionId, string SigningSecret, DateTimeOffset ExpiresAtUtc);

    private sealed record IncrementalProductState(string Sku, decimal Price, int Revision, DateTimeOffset LastModifiedUtc);
}
