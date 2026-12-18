using System.Buffers;
using System.Globalization;
using System.Security.Cryptography;
using Crawler.Abstractions.Execution;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Spiders;

namespace Crawler.Samples;

public sealed record SampleFlowInput(string Sku, string Scope, long DownloadSizeBytes = 65536);

public sealed record SampleDownloadInput(string Sku, string FileToken, long SizeBytes);

public sealed record SampleOfflineInput(string Sku, decimal RawPrice, string Currency);

public sealed record SampleSessionDto(string SessionId, string SigningSecret, DateTimeOffset ExpiresAtUtc);

public sealed record SampleSignedADto(bool Ok, string Endpoint, string Nonce, string NextPath);

public sealed record SampleSignedBDto(string Sku, decimal Price, string FileToken, string DownloadPath);

public sealed record SampleQuoteResult(string Sku, decimal Price, string FileToken);

public sealed record SampleDownloadResult(string Sku, string FileToken, long ByteLength, string ActualSha256, string ExpectedSha256, bool ChecksumMatched);

public sealed record SampleOfflineSummary(string NormalizedSku, decimal PriceUsd, string Source);

/// <summary>
/// Compile-time generated sample Spider demonstrating Crawler V7's ordinary-C# multi-signature workflow
/// (SignA GET -&gt; SignB POST JSON emitting Result + ChildTask C -&gt; SignC POST streaming binary download verified by SHA-256)
/// plus a zero-network OfflineCompute task — with zero business Middleware chains.
/// </summary>
[Spider("sample.ecommerce", Version = "1.0.0", Description = "WP04 vertical slice ecommerce sample spider", Capabilities = ["http", "assets"])]
public sealed class SampleEcommerceSpider : Spider
{
    public const string SourceId = "workload-sample";

    [SpiderOperation("ecommerce.flow", SchemaVersion = 1, IsPublic = true, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask RunSignedFlowAsync(SampleFlowInput input, CrawlContext ctx, CancellationToken ct)
    {
        // Step 0: Acquire authorization session (Set-Cookie 'sid' is isolated per Tenant/Source/Session automatically).
        var sessionDto = await ctx.Http.SendJsonAsync<SampleSessionDto>(
            Request.PostJson(
                SourceId,
                $"/api/auth/session?tenant={Uri.EscapeDataString(ctx.TenantId.Value)}",
                new { tenant = ctx.TenantId.Value },
                sessionId: ctx.Session.Id,
                idempotency: IdempotencyClass.SafeIdempotent),
            ct: ct);

        ctx.Session.SetToken("signingSecret", sessionDto.SigningSecret);

        // Step A: GET /api/signed-a with ordinary-C# post-admission Signature A (HMAC-SHA256 + fresh timestamp/nonce).
        var targetA = RequestTarget.ForSource(SourceId, "/api/signed-a", ctx.Session.Id, method: "GET");
        var respA = await ctx.Http.SendJsonAsync<SampleSignedADto>(
            targetA,
            req => SignRequestA(req, sessionDto.SigningSecret),
            ct: ct);

        if (!respA.Ok)
        {
            throw new InvalidOperationException("Signed-A endpoint rejected request.");
        }

        // Step B: POST /api/signed-b with independent ordinary-C# Signature B (SHA-256 of scope|rawBody + X-Custom-B, zero X-Sig-A).
        var targetB = RequestTarget.ForSource(SourceId, respA.NextPath, ctx.Session.Id, method: "POST");
        var respB = await ctx.Http.SendJsonAsync<SampleSignedBDto>(
            targetB,
            req =>
            {
                req.WithJsonBody(new { sku = input.Sku });
                SignRequestB(req, input.Scope);
            },
            ct: ct);

        // Simultaneously emit a typed business Result AND spawn ChildTask C (SignC streaming binary download).
        await ctx.EmitResultAsync(
            new SampleQuoteResult(respB.Sku, respB.Price, respB.FileToken),
            resultKey: $"quote:{respB.Sku}",
            businessKey: respB.Sku,
            ct: ct);

        await ctx.EmitTaskAsync(
            TaskSpecs.Operation(
                "ecommerce.download",
                new SampleDownloadInput(respB.Sku, respB.FileToken, input.DownloadSizeBytes),
                businessKey: respB.Sku,
                sourceId: SourceId,
                sessionId: ctx.Session.Id),
            ct: ct);
    }

    [SpiderOperation("ecommerce.download", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public async ValueTask<SampleDownloadResult> DownloadSignedBinaryAsync(
        SampleDownloadInput input,
        CrawlContext ctx,
        CancellationToken ct)
    {
        // WP04B-15: Read signing secret strictly from isolated SessionContext (never persisted in durable TaskSpec input!).
        var signingSecret = ctx.Session.GetToken("signingSecret")
            ?? throw new InvalidOperationException("Missing signingSecret in isolated session context.");

        // Step C: POST /api/signed-c/download with ordinary-C# Signature C and forward-only ResponseMode.Stream.
        var targetC = RequestTarget.ForSource(
            SourceId,
            $"/api/signed-c/download?size={input.SizeBytes}&seed=7&noRange=true",
            ctx.Session.Id,
            method: "POST",
            expectedResponseMode: ResponseMode.Stream);

        await using var response = await ctx.Http.SendAsync(
            targetC,
            req =>
            {
                req.WithJsonBody(new { fileToken = input.FileToken, sku = input.Sku });
                req.WithIdempotency(IdempotencyClass.SafeIdempotent);
                SignRequestC(req, signingSecret, input.FileToken);
            },
            ct: ct);

        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Signed-C download failed with HTTP {response.StatusCode}.");
        }

        var expectedSha = response.Metadata.TryGetHeader("X-Content-Sha256")
            ?? throw new InvalidOperationException("Missing X-Content-Sha256 header on download response.");

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        long totalBytes = 0;

        switch (response.Body)
        {
            case StreamingResponseBody streaming:
                var buffer = ArrayPool<byte>.Shared.Rent(16384);
                try
                {
                    while (true)
                    {
                        var read = await streaming.Stream.ReadAsync(buffer.AsMemory(0, buffer.Length), ct);
                        if (read == 0)
                        {
                            break;
                        }

                        hasher.AppendData(buffer, 0, read);
                        totalBytes += read;
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                }

                break;

            case BufferedResponseBody buffered:
                hasher.AppendData(buffered.Payload.Span);
                totalBytes = buffered.Length;
                break;

            default:
                throw new InvalidOperationException($"Unexpected response body kind '{response.Body.Kind}'.");
        }

        var actualSha = Convert.ToHexStringLower(hasher.GetHashAndReset());
        var matched = string.Equals(actualSha, expectedSha, StringComparison.OrdinalIgnoreCase);
        if (!matched)
        {
            throw new InvalidOperationException($"SHA-256 mismatch: expected '{expectedSha}', got '{actualSha}'.");
        }

        return new SampleDownloadResult(input.Sku, input.FileToken, totalBytes, actualSha, expectedSha, matched);
    }

    [SpiderOperation("ecommerce.offline", SchemaVersion = 1, IsPublic = false, Idempotency = IdempotencyClass.SafeIdempotent)]
    public ValueTask<SampleOfflineSummary> NormalizeOfflineAsync(
        SampleOfflineInput input,
        CrawlContext ctx,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var summary = new SampleOfflineSummary(
            input.Sku.Trim().ToUpperInvariant(),
            Math.Round(input.RawPrice, 2),
            $"offline:{input.Currency.ToUpperInvariant()}");
        return ValueTask.FromResult(summary);
    }

    private static void SignRequestA(RequestBuilder req, string secret)
    {
        var ts = DateTimeOffset.UtcNow.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var nonce = Guid.NewGuid().ToString("N");
        var sigA = WorkloadGoldenData.ComputeSignatureA(secret, ts, nonce);

        req.SetHeader("X-Ts-A", ts);
        req.SetHeader("X-Nonce-A", nonce);
        req.SetHeader("X-Sig-A", sigA);
        req.MarkSignedHeaders("X-Ts-A", "X-Nonce-A", "X-Sig-A");
    }

    private static void SignRequestB(RequestBuilder req, string scope)
    {
        var rawBody = req.GetCanonicalBodyBytes();
        var sigB = WorkloadGoldenData.ComputeSignatureB(scope, rawBody.Span);

        req.SetHeader("X-Custom-B", "crawler-v7-sample");
        req.SetHeader("X-Scope-B", scope);
        req.SetHeader("X-Sig-B", sigB);
        req.MarkSignedHeaders("X-Custom-B", "X-Scope-B", "X-Sig-B");
    }

    private static void SignRequestC(RequestBuilder req, string secret, string fileToken)
    {
        var rawBody = req.GetCanonicalBodyBytes();
        var sigC = WorkloadGoldenData.ComputeSignatureC(secret, fileToken, rawBody.Span);

        req.SetHeader("X-File-Token", fileToken);
        req.SetHeader("X-Sig-C", sigC);
        req.MarkSignedHeaders("X-File-Token", "X-Sig-C");
    }
}
