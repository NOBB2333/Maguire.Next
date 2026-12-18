using System.Buffers;
using System.Text;
using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Sdk.Serialization;

namespace Crawler.Sdk.Http;

/// <summary>
/// Safe, bounded payload reading extensions for <see cref="CrawlResponse"/> preserving single-ownership semantics
/// and strict byte size caps (TECHNICAL-SPEC.md §10.1, Design 01 §2).
/// </summary>
public static class CrawlResponseExtensions
{
    /// <summary>Default maximum bytes allowed for in-memory deserialization helpers (16 MiB).</summary>
    public const long DefaultMaxReadBytes = 16L * 1024 * 1024;

    /// <summary>
    /// Reads and deserializes a UTF-8 JSON response body into <typeparamref name="T"/> subject to <paramref name="maxBytes"/>.
    /// Does not dispose <paramref name="response"/>; caller retains response ownership.
    /// </summary>
    public static async ValueTask<T> ReadJsonAsync<T>(
        this CrawlResponse response,
        JsonTypeInfo<T>? typeInfo = null,
        long maxBytes = DefaultMaxReadBytes,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(response);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ct.ThrowIfCancellationRequested();
        ThrowIfDisposed(response);

        switch (response.Body)
        {
            case BufferedResponseBody buffered:
                EnsureWithinCap(buffered.Length, maxBytes);
                return SpiderJsonSerializer.Deserialize(buffered.Payload, typeInfo);

            case StreamingResponseBody streaming:
                using (var ms = await ReadStreamToMemoryStreamBoundedAsync(streaming.Stream, maxBytes, ct).ConfigureAwait(false))
                {
                    var span = GetReadableSpan(ms);
                    return SpiderJsonSerializer.Deserialize(span, typeInfo);
                }

            case EmptyResponseBody:
                throw new InvalidOperationException("Cannot deserialize JSON from an empty response body.");

            case StoredResponseBody:
                throw new InvalidOperationException(
                    "Response body is stored as an AssetReference; read from IObjectStore rather than buffering into memory.");

            default:
                throw new InvalidOperationException($"Unsupported response body type '{response.Body.GetType().Name}'.");
        }
    }

    /// <summary>
    /// Reads the response body as a UTF-8 string subject to <paramref name="maxBytes"/>.
    /// Does not dispose <paramref name="response"/>; caller retains response ownership.
    /// </summary>
    public static async ValueTask<string> ReadUtf8StringAsync(
        this CrawlResponse response,
        long maxBytes = DefaultMaxReadBytes,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(response);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ct.ThrowIfCancellationRequested();
        ThrowIfDisposed(response);

        switch (response.Body)
        {
            case EmptyResponseBody:
                return string.Empty;

            case BufferedResponseBody buffered:
                EnsureWithinCap(buffered.Length, maxBytes);
                return Encoding.UTF8.GetString(buffered.Payload.Span);

            case StreamingResponseBody streaming:
                using (var ms = await ReadStreamToMemoryStreamBoundedAsync(streaming.Stream, maxBytes, ct).ConfigureAwait(false))
                {
                    return Encoding.UTF8.GetString(GetReadableSpan(ms));
                }

            case StoredResponseBody:
                throw new InvalidOperationException(
                    "Response body is stored as an AssetReference; read from IObjectStore rather than buffering into memory.");

            default:
                throw new InvalidOperationException($"Unsupported response body type '{response.Body.GetType().Name}'.");
        }
    }

    /// <summary>
    /// Reads the response body into a byte array subject to <paramref name="maxBytes"/>.
    /// Does not dispose <paramref name="response"/>; caller retains response ownership.
    /// </summary>
    public static async ValueTask<byte[]> ReadBytesAsync(
        this CrawlResponse response,
        long maxBytes = DefaultMaxReadBytes,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(response);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ct.ThrowIfCancellationRequested();
        ThrowIfDisposed(response);

        switch (response.Body)
        {
            case EmptyResponseBody:
                return [];

            case BufferedResponseBody buffered:
                EnsureWithinCap(buffered.Length, maxBytes);
                return buffered.Payload.ToArray();

            case StreamingResponseBody streaming:
                using (var ms = await ReadStreamToMemoryStreamBoundedAsync(streaming.Stream, maxBytes, ct).ConfigureAwait(false))
                {
                    return ms.ToArray();
                }

            case StoredResponseBody:
                throw new InvalidOperationException(
                    "Response body is stored as an AssetReference; read from IObjectStore rather than buffering into memory.");

            default:
                throw new InvalidOperationException($"Unsupported response body type '{response.Body.GetType().Name}'.");
        }
    }

    private static ReadOnlySpan<byte> GetReadableSpan(MemoryStream ms) =>
        ms.TryGetBuffer(out var segment)
            ? segment.AsSpan()
            : ms.ToArray();

    private static void ThrowIfDisposed(CrawlResponse response)
    {
        if (response.IsDisposed || response.Body.IsDisposed)
        {
            throw new ObjectDisposedException(nameof(CrawlResponse));
        }
    }

    private static void EnsureWithinCap(long length, long maxBytes)
    {
        if (length > maxBytes)
        {
            throw new InvalidOperationException(
                $"Response payload length ({length} bytes) exceeds maximum allowed read limit ({maxBytes} bytes).");
        }
    }

    private static async ValueTask<MemoryStream> ReadStreamToMemoryStreamBoundedAsync(
        Stream stream,
        long maxBytes,
        CancellationToken ct)
    {
        int initialCapacity = 0;
        if (stream.CanSeek)
        {
            var remaining = stream.Length - stream.Position;
            EnsureWithinCap(remaining, maxBytes);
            initialCapacity = (int)Math.Min(remaining, 1024 * 1024);
        }

        const int chunkSize = 16 * 1024;
        var rented = ArrayPool<byte>.Shared.Rent(chunkSize);
        var ms = initialCapacity > 0 ? new MemoryStream(initialCapacity) : new MemoryStream();
        try
        {
            long total = 0;
            while (true)
            {
                var read = await stream.ReadAsync(rented.AsMemory(0, chunkSize), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
                EnsureWithinCap(total, maxBytes);
                ms.Write(rented, 0, read);
            }

            return ms;
        }
        catch
        {
            ms.Dispose();
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented, clearArray: false);
        }
    }
}
