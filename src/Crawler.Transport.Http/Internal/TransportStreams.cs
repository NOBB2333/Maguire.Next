using System.Buffers;
using System.Globalization;
using System.IO.Compression;
using Crawler.Abstractions.Execution;

namespace Crawler.Transport.Http.Internal;

/// <summary>
/// Non-disposing wrapper over a caller-supplied request body <see cref="Stream"/> so <see cref="StreamContent"/>
/// / <see cref="HttpRequestMessage.Dispose()"/> never closes or disposes a stream owned by <see cref="PreparedRequest"/>
/// or the caller (WP04A-01).
/// </summary>
internal sealed class NonDisposingReadStream(Stream inner) : Stream
{
    public override bool CanRead => inner.CanRead;

    public override bool CanSeek => inner.CanSeek;

    public override bool CanWrite => false;

    public override long Length => inner.Length;

    public override long Position
    {
        get => inner.Position;
        set => inner.Position = value;
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);

    public override int Read(Span<byte> buffer) => inner.Read(buffer);

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
        inner.ReadAsync(buffer, cancellationToken);

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        inner.ReadAsync(buffer, offset, count, cancellationToken);

    public override long Seek(long offset, SeekOrigin origin) => inner.Seek(offset, origin);

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        // Intentionally leave inner stream open; ownership remains with PreparedRequest / caller.
        base.Dispose(disposing);
    }

    public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

/// <summary>
/// Forward-only wrapper stream enforcing per-read idle timeout and overall request deadline while
/// reusing a single <see cref="CancellationTokenSource"/> across reads (WP04A-12) and preserving
/// caller <see cref="OperationCanceledException"/> semantics (WP04A-04).
/// </summary>
internal sealed class IdleTimeoutStream : Stream
{
    private static readonly Action<object?> CancelCtsSafely = static state =>
    {
        try
        {
            ((CancellationTokenSource)state!).Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    };

    private readonly Stream _inner;
    private readonly TimeSpan _readIdleTimeout;
    private readonly TimeSpan _overallDeadline;
    private readonly CancellationToken _requestToken;
    private readonly CancellationToken _overallToken;
    private readonly Uri _sanitizedUri;
    private readonly bool _clearBuffersOnReturn;
    private CancellationTokenSource _idleCts = new();
    private int _disposed;

    public IdleTimeoutStream(
        Stream inner,
        TimeSpan readIdleTimeout,
        TimeSpan overallDeadline,
        CancellationToken requestToken,
        CancellationToken overallToken,
        Uri sanitizedUri,
        bool clearBuffersOnReturn = false)
    {
        _inner = inner;
        _readIdleTimeout = readIdleTimeout;
        _overallDeadline = overallDeadline;
        _requestToken = requestToken;
        _overallToken = overallToken;
        _sanitizedUri = sanitizedUri;
        _clearBuffersOnReturn = clearBuffersOnReturn;
    }

    public override bool CanRead => Volatile.Read(ref _disposed) == 0 && _inner.CanRead;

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

    public override int Read(byte[] buffer, int offset, int count) =>
        ReadAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();

    public override int Read(Span<byte> buffer)
    {
        var rented = ArrayPool<byte>.Shared.Rent(Math.Max(1, buffer.Length));
        try
        {
            var read = ReadAsync(rented.AsMemory(0, buffer.Length), CancellationToken.None).AsTask().GetAwaiter().GetResult();
            rented.AsSpan(0, read).CopyTo(buffer);
            return read;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented, clearArray: _clearBuffersOnReturn);
        }
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();
        _requestToken.ThrowIfCancellationRequested();

        if (_overallToken.IsCancellationRequested)
        {
            throw CreateOverallDeadlineException(inner: null);
        }

        var cts = _idleCts;
        if (!cts.TryReset())
        {
            cts.Dispose();
            cts = new CancellationTokenSource();
            _idleCts = cts;
        }

        using var regOverall = _overallToken.CanBeCanceled
            ? _overallToken.UnsafeRegister(CancelCtsSafely, cts)
            : default;
        using var regCaller = cancellationToken.CanBeCanceled
            ? cancellationToken.UnsafeRegister(CancelCtsSafely, cts)
            : default;

        cts.CancelAfter(_readIdleTimeout);

        try
        {
            return await _inner.ReadAsync(buffer, cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                throw;
            }

            if (_requestToken.IsCancellationRequested)
            {
                throw new OperationCanceledException("The HTTP request was canceled by the caller.", ex, _requestToken);
            }

            if (_overallToken.IsCancellationRequested)
            {
                throw CreateOverallDeadlineException(ex);
            }

            throw new HttpTransportException(
                ErrorCategory.Timeout,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Response body read idle timeout ({_readIdleTimeout.TotalMilliseconds:F0} ms) exceeded for '{_sanitizedUri}'."),
                requestUri: _sanitizedUri,
                innerException: ex);
        }
        catch (IOException ex)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException("The response body read was canceled.", ex, cancellationToken);
            }

            if (_requestToken.IsCancellationRequested)
            {
                throw new OperationCanceledException("The HTTP request was canceled by the caller.", ex, _requestToken);
            }

            if (_overallToken.IsCancellationRequested)
            {
                throw CreateOverallDeadlineException(ex);
            }

            throw new HttpTransportException(
                ErrorCategory.TransientNetwork,
                $"Network read error while consuming response body from '{_sanitizedUri}'.",
                requestUri: _sanitizedUri,
                innerException: ex);
        }
        finally
        {
            try
            {
                if (!cts.IsCancellationRequested)
                {
                    cts.CancelAfter(Timeout.InfiniteTimeSpan);
                }
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            try
            {
                _inner.Dispose();
            }
            finally
            {
                _idleCts.Dispose();
            }
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            try
            {
                await _inner.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                _idleCts.Dispose();
            }
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private HttpTransportException CreateOverallDeadlineException(Exception? inner) =>
        new(
            ErrorCategory.Timeout,
            string.Create(
                CultureInfo.InvariantCulture,
                $"Overall request deadline ({_overallDeadline.TotalMilliseconds:F0} ms) exceeded while reading '{_sanitizedUri}'."),
            requestUri: _sanitizedUri,
            innerException: inner);
}

/// <summary>
/// Transparently counts raw compressed wire bytes read from the transport stream before decompression.
/// </summary>
internal sealed class CountingReadStream : Stream
{
    private readonly Stream _inner;
    private long _bytesRead;
    private int _disposed;

    public CountingReadStream(Stream inner)
    {
        _inner = inner;
    }

    public long BytesRead => Volatile.Read(ref _bytesRead);

    public override bool CanRead => Volatile.Read(ref _disposed) == 0 && _inner.CanRead;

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
        var read = _inner.Read(buffer, offset, count);
        if (read > 0)
        {
            Interlocked.Add(ref _bytesRead, read);
        }

        return read;
    }

    public override int Read(Span<byte> buffer)
    {
        var read = _inner.Read(buffer);
        if (read > 0)
        {
            Interlocked.Add(ref _bytesRead, read);
        }

        return read;
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var read = await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        if (read > 0)
        {
            Interlocked.Add(ref _bytesRead, read);
        }

        return read;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _inner.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await _inner.DisposeAsync().ConfigureAwait(false);
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }
}

/// <summary>
/// RFC 9110 §8.4 compliant HTTP <c>deflate</c> decoder that detects RFC 1950 zlib headers and uses
/// <see cref="ZLibStream"/>, falling back cleanly to raw RFC 1951 <see cref="DeflateStream"/> for legacy servers (WP04A-03).
/// </summary>
internal sealed class AutoDeflateStream(Stream underlying) : Stream
{
    private Stream? _decoder;
    private bool _eofBeforeInit;
    private int _disposed;

    public override bool CanRead => Volatile.Read(ref _disposed) == 0;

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

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (_eofBeforeInit)
        {
            return 0;
        }

        _decoder ??= InitializeDecoderSync();
        return _decoder is null ? 0 : _decoder.Read(buffer);
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (_eofBeforeInit)
        {
            return 0;
        }

        _decoder ??= await InitializeDecoderAsync(cancellationToken).ConfigureAwait(false);
        return _decoder is null ? 0 : await _decoder.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            if (_decoder is not null)
            {
                _decoder.Dispose();
            }
            else
            {
                underlying.Dispose();
            }
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            if (_decoder is not null)
            {
                await _decoder.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                await underlying.DisposeAsync().ConfigureAwait(false);
            }
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private Stream? InitializeDecoderSync()
    {
        var header = new byte[2];
        var total = 0;
        while (total < 2)
        {
            var read = underlying.Read(header, total, 2 - total);
            if (read == 0)
            {
                break;
            }

            total += read;
        }

        if (total == 0)
        {
            _eofBeforeInit = true;
            return null;
        }

        return CreateDecoder(header, total);
    }

    private async ValueTask<Stream?> InitializeDecoderAsync(CancellationToken ct)
    {
        var header = new byte[2];
        var total = 0;
        while (total < 2)
        {
            var read = await underlying.ReadAsync(header.AsMemory(total, 2 - total), ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
        }

        if (total == 0)
        {
            _eofBeforeInit = true;
            return null;
        }

        return CreateDecoder(header, total);
    }

    private Stream CreateDecoder(byte[] header, int headerLen)
    {
        var prepended = new PrependedSmallBufferStream(header, headerLen, underlying);
        var isZlib = headerLen == 2 &&
                     (header[0] & 0x0F) == 8 &&
                     (header[0] >> 4) <= 7 &&
                     (((header[0] << 8) | header[1]) % 31) == 0;

        return isZlib
            ? new ZLibStream(prepended, CompressionMode.Decompress, leaveOpen: false)
            : new DeflateStream(prepended, CompressionMode.Decompress, leaveOpen: false);
    }

    private sealed class PrependedSmallBufferStream(byte[] prefix, int prefixLength, Stream tail) : Stream
    {
        private int _offset;
        private int _disposed;

        public override bool CanRead => Volatile.Read(ref _disposed) == 0;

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

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            var rem = prefixLength - _offset;
            if (rem > 0)
            {
                var copy = Math.Min(rem, buffer.Length);
                prefix.AsSpan(_offset, copy).CopyTo(buffer);
                _offset += copy;
                return copy;
            }

            return tail.Read(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var rem = prefixLength - _offset;
            if (rem > 0)
            {
                var copy = Math.Min(rem, buffer.Length);
                prefix.AsSpan(_offset, copy).CopyTo(buffer.Span);
                _offset += copy;
                return ValueTask.FromResult(copy);
            }

            return tail.ReadAsync(buffer, cancellationToken);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                tail.Dispose();
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                await tail.DisposeAsync().ConfigureAwait(false);
            }

            await base.DisposeAsync().ConfigureAwait(false);
        }
    }
}

/// <summary>
/// Bounded decompression wrapper enforcing both <see cref="HttpTransportOptions.MaxDecompressedBytes"/> and
/// <see cref="HttpTransportOptions.MaxDecompressionRatio"/> against zip/gzip/deflate/brotli bombs (§9.1, §13.3)
/// and classifying corrupt compressed streams as <see cref="HttpTransportException"/> (WP04A-08).
/// </summary>
internal sealed class BoundedDecompressionStream : Stream
{
    private readonly Stream _decompressor;
    private readonly CountingReadStream _wireCounter;
    private readonly long _maxDecompressedBytes;
    private readonly double _maxDecompressionRatio;
    private readonly long _minRatioCheckBytes;
    private readonly Uri _sanitizedUri;
    private long _decompressedBytes;
    private int _disposed;

    private BoundedDecompressionStream(
        Stream decompressor,
        CountingReadStream wireCounter,
        long maxDecompressedBytes,
        double maxDecompressionRatio,
        long minRatioCheckBytes,
        Uri sanitizedUri)
    {
        _decompressor = decompressor;
        _wireCounter = wireCounter;
        _maxDecompressedBytes = maxDecompressedBytes;
        _maxDecompressionRatio = maxDecompressionRatio;
        _minRatioCheckBytes = minRatioCheckBytes;
        _sanitizedUri = sanitizedUri;
    }

    public long RawCompressedBytesRead => _wireCounter.BytesRead;

    public long DecompressedBytesRead => Volatile.Read(ref _decompressedBytes);

    public static Stream WrapIfCompressed(
        Stream rawWireStream,
        IReadOnlyList<string> contentEncodings,
        HttpTransportOptions options,
        Uri sanitizedUri)
    {
        if (contentEncodings.Count == 0)
        {
            return rawWireStream;
        }

        List<string>? activeEncodings = null;
        for (var i = 0; i < contentEncodings.Count; i++)
        {
            var encoding = contentEncodings[i].Trim();
            if (encoding.Length == 0 || string.Equals(encoding, "identity", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            activeEncodings ??= [];
            activeEncodings.Add(encoding);
        }

        if (activeEncodings is null || activeEncodings.Count == 0)
        {
            return rawWireStream;
        }

        if (activeEncodings.Count > 2)
        {
            // Dispose owned rawWireStream on early rejection (WP04A-13).
            rawWireStream.Dispose();
            throw new HttpTransportException(
                ErrorCategory.ResourceExhausted,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Excessive Content-Encoding chain depth ({activeEncodings.Count}) rejected for '{sanitizedUri}'."),
                requestUri: sanitizedUri);
        }

        var wireCounter = new CountingReadStream(rawWireStream);
        Stream current = wireCounter;

        try
        {
            // RFC 9110 §8.4: decode in reverse order of application.
            for (var i = activeEncodings.Count - 1; i >= 0; i--)
            {
                var enc = activeEncodings[i];
                if (string.Equals(enc, "gzip", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(enc, "x-gzip", StringComparison.OrdinalIgnoreCase))
                {
                    current = new GZipStream(current, CompressionMode.Decompress, leaveOpen: false);
                }
                else if (string.Equals(enc, "deflate", StringComparison.OrdinalIgnoreCase))
                {
                    current = new AutoDeflateStream(current);
                }
                else if (string.Equals(enc, "br", StringComparison.OrdinalIgnoreCase))
                {
                    current = new BrotliStream(current, CompressionMode.Decompress, leaveOpen: false);
                }
                else
                {
                    throw new HttpTransportException(
                        ErrorCategory.PermanentClient4xx,
                        $"Unsupported Content-Encoding '{enc}' returned by '{sanitizedUri}'.",
                        requestUri: sanitizedUri);
                }
            }

            return new BoundedDecompressionStream(
                current,
                wireCounter,
                options.MaxDecompressedBytes,
                options.MaxDecompressionRatio,
                options.MinDecompressionRatioCheckBytes,
                sanitizedUri);
        }
        catch
        {
            current.Dispose();
            throw;
        }
    }

    public override bool CanRead => Volatile.Read(ref _disposed) == 0 && _decompressor.CanRead;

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
        try
        {
            var read = _decompressor.Read(buffer, offset, count);
            ValidateExpansion(read);
            return read;
        }
        catch (InvalidDataException ex)
        {
            throw CreateCorruptStreamException(ex);
        }
    }

    public override int Read(Span<byte> buffer)
    {
        try
        {
            var read = _decompressor.Read(buffer);
            ValidateExpansion(read);
            return read;
        }
        catch (InvalidDataException ex)
        {
            throw CreateCorruptStreamException(ex);
        }
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        try
        {
            var read = await _decompressor.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            ValidateExpansion(read);
            return read;
        }
        catch (InvalidDataException ex)
        {
            throw CreateCorruptStreamException(ex);
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _decompressor.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await _decompressor.DisposeAsync().ConfigureAwait(false);
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private HttpTransportException CreateCorruptStreamException(InvalidDataException ex) =>
        new(
            ErrorCategory.TransientNetwork,
            $"Corrupt or malformed compressed response stream from '{_sanitizedUri}': {ex.Message}",
            requestUri: _sanitizedUri,
            innerException: ex);

    private void ValidateExpansion(int newlyRead)
    {
        if (newlyRead <= 0)
        {
            return;
        }

        var totalDecompressed = Interlocked.Add(ref _decompressedBytes, newlyRead);
        if (totalDecompressed > _maxDecompressedBytes)
        {
            throw new HttpTransportException(
                ErrorCategory.ResourceExhausted,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Decompressed response size ({totalDecompressed} bytes) exceeded limit ({_maxDecompressedBytes} bytes) for '{_sanitizedUri}'."),
                requestUri: _sanitizedUri);
        }

        if (totalDecompressed >= _minRatioCheckBytes)
        {
            var rawCompressed = Math.Max(1L, _wireCounter.BytesRead);
            var ratio = (double)totalDecompressed / rawCompressed;
            if (ratio > _maxDecompressionRatio)
            {
                throw new HttpTransportException(
                    ErrorCategory.ResourceExhausted,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Decompression ratio ({ratio:F1}x; {totalDecompressed}B / {rawCompressed}B) exceeded safety limit ({_maxDecompressionRatio:F1}x) for '{_sanitizedUri}'."),
                    requestUri: _sanitizedUri);
            }
        }
    }
}

/// <summary>
/// Single-owner response stream tying the lifetime of the inner payload stream, optional pooled prefix buffer
/// (plus single overflow byte without 2x copy blowup per WP04A-07), <see cref="HttpResponseMessage"/>,
/// <see cref="HttpConnectionGroupLease"/>, and overall deadline <see cref="CancellationTokenSource"/>
/// to <see cref="StreamingResponseBody"/> disposal (Design 02 §3, §5).
/// </summary>
internal sealed class OwningResponseStream : Stream
{
    private readonly Stream _inner;
    private readonly HttpResponseMessage _httpResponse;
    private readonly HttpConnectionGroupLease _groupLease;
    private readonly CancellationTokenSource _overallCts;
    private readonly bool _clearPrefixOnReturn;

    private byte[]? _prefixBuffer;
    private int _prefixOffset;
    private readonly int _prefixLength;
    private byte _overflowByte;
    private bool _hasOverflowByte;
    private int _disposed;

    public OwningResponseStream(
        Stream inner,
        HttpResponseMessage httpResponse,
        HttpConnectionGroupLease groupLease,
        CancellationTokenSource overallCts,
        byte[]? prefixBuffer = null,
        int prefixLength = 0,
        byte? overflowByte = null,
        bool clearPrefixOnReturn = false)
    {
        _inner = inner;
        _httpResponse = httpResponse;
        _groupLease = groupLease;
        _overallCts = overallCts;
        _prefixBuffer = prefixBuffer;
        _prefixLength = prefixLength;
        if (overflowByte.HasValue)
        {
            _overflowByte = overflowByte.Value;
            _hasOverflowByte = true;
        }

        _clearPrefixOnReturn = clearPrefixOnReturn;
    }

    public override bool CanRead =>
        Volatile.Read(ref _disposed) == 0 && (_prefixBuffer is not null || _hasOverflowByte || _inner.CanRead);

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

    public override int Read(byte[] buffer, int offset, int count) =>
        Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (TryReadBufferedPrefix(buffer, out var fromPrefix))
        {
            return fromPrefix;
        }

        return _inner.Read(buffer);
    }

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (TryReadBufferedPrefix(buffer.Span, out var fromPrefix))
        {
            return ValueTask.FromResult(fromPrefix);
        }

        return _inner.ReadAsync(buffer, cancellationToken);
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _hasOverflowByte = false;
            ReturnPrefixBuffer();
            try
            {
                _inner.Dispose();
            }
            finally
            {
                try
                {
                    _httpResponse.Dispose();
                }
                finally
                {
                    try
                    {
                        _groupLease.Dispose();
                    }
                    finally
                    {
                        _overallCts.Dispose();
                    }
                }
            }
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _hasOverflowByte = false;
            ReturnPrefixBuffer();
            try
            {
                await _inner.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                try
                {
                    _httpResponse.Dispose();
                }
                finally
                {
                    try
                    {
                        _groupLease.Dispose();
                    }
                    finally
                    {
                        _overallCts.Dispose();
                    }
                }
            }
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private bool TryReadBufferedPrefix(Span<byte> destination, out int bytesCopied)
    {
        bytesCopied = 0;
        if (destination.IsEmpty)
        {
            return false;
        }

        var prefix = _prefixBuffer;
        if (prefix is not null)
        {
            var remaining = _prefixLength - _prefixOffset;
            if (remaining > 0)
            {
                var toCopy = Math.Min(remaining, destination.Length);
                prefix.AsSpan(_prefixOffset, toCopy).CopyTo(destination);
                _prefixOffset += toCopy;
                bytesCopied = toCopy;

                if (_prefixOffset >= _prefixLength)
                {
                    ReturnPrefixBuffer();
                    if (_hasOverflowByte && bytesCopied < destination.Length)
                    {
                        destination[bytesCopied++] = _overflowByte;
                        _hasOverflowByte = false;
                    }
                }

                return true;
            }

            ReturnPrefixBuffer();
        }

        if (_hasOverflowByte)
        {
            destination[0] = _overflowByte;
            _hasOverflowByte = false;
            bytesCopied = 1;
            return true;
        }

        return false;
    }

    private void ReturnPrefixBuffer()
    {
        var prefix = Interlocked.Exchange(ref _prefixBuffer, null);
        if (prefix is not null)
        {
            ArrayPool<byte>.Shared.Return(prefix, clearArray: _clearPrefixOnReturn);
        }
    }
}
