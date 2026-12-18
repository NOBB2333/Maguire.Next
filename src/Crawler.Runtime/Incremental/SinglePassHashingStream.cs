using System.Buffers;
using System.Security.Cryptography;

namespace Crawler.Runtime.Incremental;

/// <summary>
/// Forward-only readable stream wrapper that feeds every read span directly into an incremental SHA-256 hasher
/// on the fly during single-pass parsing with zero extra buffer copies or double reads (TECHNICAL-SPEC.md §11.1, P16).
/// </summary>
public sealed class SinglePassHashingStream : Stream
{
    private readonly Stream _inner;
    private readonly bool _leaveOpen;
    private readonly IncrementalHash _hasher;
    private long _bytesRead;
    private string? _finalHashHex;
    private bool _disposed;

    /// <summary>Initializes a <see cref="SinglePassHashingStream"/> wrapping <paramref name="inner"/>.</summary>
    public SinglePassHashingStream(Stream inner, bool leaveOpen = true)
    {
        ArgumentNullException.ThrowIfNull(inner);
        if (!inner.CanRead)
        {
            throw new ArgumentException("Inner stream must be readable.", nameof(inner));
        }

        _inner = inner;
        _leaveOpen = leaveOpen;
        _hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
    }

    /// <summary>Gets the exact total number of raw payload bytes read through this stream.</summary>
    public long BytesRead => _bytesRead;

    /// <summary>Gets a value indicating whether the SHA-256 digest has already been finalized.</summary>
    public bool IsHashCompleted => _finalHashHex is not null;

    /// <inheritdoc />
    public override bool CanRead => !_disposed && _inner.CanRead;

    /// <inheritdoc />
    public override bool CanSeek => false;

    /// <inheritdoc />
    public override bool CanWrite => false;

    /// <inheritdoc />
    public override long Length => throw new NotSupportedException("SinglePassHashingStream is strictly forward-only.");

    /// <inheritdoc />
    public override long Position
    {
        get => _bytesRead;
        set => throw new NotSupportedException("SinglePassHashingStream is strictly forward-only.");
    }

    /// <inheritdoc />
    public override int Read(byte[] buffer, int offset, int count)
    {
        EnsureReadableForHash();
        var read = _inner.Read(buffer, offset, count);
        if (read > 0)
        {
            _hasher.AppendData(buffer, offset, read);
            _bytesRead += read;
        }

        return read;
    }

    /// <inheritdoc />
    public override int Read(Span<byte> buffer)
    {
        EnsureReadableForHash();
        var read = _inner.Read(buffer);
        if (read > 0)
        {
            _hasher.AppendData(buffer[..read]);
            _bytesRead += read;
        }

        return read;
    }

    /// <inheritdoc />
    public override int ReadByte()
    {
        EnsureReadableForHash();
        var b = _inner.ReadByte();
        if (b >= 0)
        {
            Span<byte> single = [(byte)b];
            _hasher.AppendData(single);
            _bytesRead++;
        }

        return b;
    }

    /// <inheritdoc />
    public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        EnsureReadableForHash();
        var read = await _inner.ReadAsync(buffer.AsMemory(offset, count), cancellationToken).ConfigureAwait(false);
        if (read > 0)
        {
            _hasher.AppendData(buffer, offset, read);
            _bytesRead += read;
        }

        return read;
    }

    /// <inheritdoc />
    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        EnsureReadableForHash();
        var read = await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        if (read > 0)
        {
            _hasher.AppendData(buffer.Span[..read]);
            _bytesRead += read;
        }

        return read;
    }

    /// <summary>
    /// Drains any unread trailing bytes remaining in the inner stream (for example trailing whitespace left by a streaming JSON parser)
    /// so the SHA-256 digest covers 100% of the physical response bytes without rewinding.
    /// </summary>
    public async ValueTask DrainRemainingAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_finalHashHex is not null)
        {
            return;
        }

        var buffer = ArrayPool<byte>.Shared.Rent(8192);
        try
        {
            while (true)
            {
                var read = await ReadAsync(buffer.AsMemory(), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Idempotently finalizes the incremental SHA-256 hash and returns the lowercase 64-character hex digest.
    /// </summary>
    public string CompleteAndGetHashHex()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_finalHashHex is not null)
        {
            return _finalHashHex;
        }

        Span<byte> digest = stackalloc byte[32];
        _ = _hasher.GetHashAndReset(digest);
        _finalHashHex = Convert.ToHexStringLower(digest);
        return _finalHashHex;
    }

    /// <inheritdoc />
    public override void Flush() => throw new NotSupportedException("SinglePassHashingStream is read-only.");

    /// <inheritdoc />
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException("SinglePassHashingStream is strictly forward-only.");

    /// <inheritdoc />
    public override void SetLength(long value) => throw new NotSupportedException("SinglePassHashingStream is read-only.");

    /// <inheritdoc />
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException("SinglePassHashingStream is read-only.");

    /// <inheritdoc />
    protected override void Dispose(bool disposing)
    {
        if (!_disposed)
        {
            _disposed = true;
            if (disposing)
            {
                _hasher.Dispose();
                if (!_leaveOpen)
                {
                    _inner.Dispose();
                }
            }
        }

        base.Dispose(disposing);
    }

    /// <inheritdoc />
    public override async ValueTask DisposeAsync()
    {
        if (!_disposed)
        {
            _disposed = true;
            _hasher.Dispose();
            if (!_leaveOpen)
            {
                await _inner.DisposeAsync().ConfigureAwait(false);
            }
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    private void EnsureReadableForHash()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_finalHashHex is not null)
        {
            throw new InvalidOperationException("Cannot read from SinglePassHashingStream after CompleteAndGetHashHex() has been called.");
        }
    }
}
