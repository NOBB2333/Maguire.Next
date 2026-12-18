using System.Buffers;

namespace Crawler.Abstractions.Execution;

/// <summary>
/// Single-ownership response body representation enforcing exact rented capacity accounting and idempotent disposal
/// (TECHNICAL-SPEC.md §10.1, P15).
/// </summary>
public abstract class ResponseBody : IDisposable, IAsyncDisposable
{
    private int _disposed;

    private protected ResponseBody()
    {
    }

    /// <summary>Gets the body representation discriminator.</summary>
    public abstract ResponseBodyKind Kind { get; }

    /// <summary>
    /// Gets the exact byte capacity accounted against worker memory budgets (actual rented capacity for buffered bodies,
    /// never underestimated as payload length).
    /// </summary>
    public abstract long AccountedBytes { get; }

    /// <summary>Gets a value indicating whether this body has been disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    /// <summary>Throws <see cref="ObjectDisposedException"/> if this body has already been disposed.</summary>
    protected void ThrowIfDisposed()
    {
        if (IsDisposed)
        {
            throw new ObjectDisposedException(GetType().Name);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            DisposeCore();
            GC.SuppressFinalize(this);
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await DisposeCoreAsync().ConfigureAwait(false);
            GC.SuppressFinalize(this);
        }
    }

    /// <summary>Synchronous disposal hook executed at most once.</summary>
    protected virtual void DisposeCore()
    {
    }

    /// <summary>Asynchronous disposal hook executed at most once.</summary>
    protected virtual ValueTask DisposeCoreAsync()
    {
        DisposeCore();
        return ValueTask.CompletedTask;
    }
}

/// <summary>Represents an empty HTTP response body with zero payload bytes.</summary>
public sealed class EmptyResponseBody : ResponseBody
{
    /// <inheritdoc />
    public override ResponseBodyKind Kind => ResponseBodyKind.Empty;

    /// <inheritdoc />
    public override long AccountedBytes => 0;
}

/// <summary>
/// Single-owner pooled memory response body tracking exact rented capacity and supporting optional sensitive buffer clearing on return.
/// </summary>
public sealed class BufferedResponseBody : ResponseBody
{
    private IMemoryOwner<byte>? _owner;
    private readonly int _length;
    private readonly bool _clearOnDispose;

    /// <summary>
    /// Initializes a <see cref="BufferedResponseBody"/> taking exclusive ownership of <paramref name="owner"/>.
    /// </summary>
    /// <param name="owner">Single-owner pooled memory backing buffer.</param>
    /// <param name="length">Valid payload byte count within <paramref name="owner"/>.</param>
    /// <param name="rentedCapacityBytes">Actual rented capacity in bytes (&gt;= <c>owner.Memory.Length</c>) for byte-credit accounting.</param>
    /// <param name="clearOnDispose">When <see langword="true"/>, zeros the rented buffer prior to returning it to the pool.</param>
    public BufferedResponseBody(
        IMemoryOwner<byte> owner,
        int length,
        int rentedCapacityBytes,
        bool clearOnDispose = false)
    {
        ArgumentNullException.ThrowIfNull(owner);
        var bufferLen = owner.Memory.Length;
        if (length < 0 || length > bufferLen)
        {
            throw new ArgumentOutOfRangeException(
                nameof(length),
                length,
                $"Payload length must be between 0 and buffer length ({bufferLen}).");
        }

        if (rentedCapacityBytes < bufferLen)
        {
            throw new ArgumentOutOfRangeException(
                nameof(rentedCapacityBytes),
                rentedCapacityBytes,
                $"RentedCapacityBytes ({rentedCapacityBytes}) must be at least owner buffer length ({bufferLen}).");
        }

        _owner = owner;
        _length = length;
        RentedCapacityBytes = rentedCapacityBytes;
        _clearOnDispose = clearOnDispose;
    }

    /// <inheritdoc />
    public override ResponseBodyKind Kind => ResponseBodyKind.Buffered;

    /// <summary>Gets the valid payload byte count.</summary>
    public int Length => _length;

    /// <summary>Gets the exact rented backing capacity accounted against byte credits.</summary>
    public int RentedCapacityBytes { get; }

    /// <inheritdoc />
    public override long AccountedBytes => RentedCapacityBytes;

    /// <summary>Gets a read-only view of the valid payload slice.</summary>
    public ReadOnlyMemory<byte> Payload
    {
        get
        {
            ThrowIfDisposed();
            var owner = _owner ?? throw new ObjectDisposedException(nameof(BufferedResponseBody));
            return owner.Memory[.._length];
        }
    }

    /// <inheritdoc />
    protected override void DisposeCore()
    {
        var owner = Interlocked.Exchange(ref _owner, null);
        if (owner is null)
        {
            return;
        }

        try
        {
            if (_clearOnDispose)
            {
                owner.Memory.Span.Clear();
            }
        }
        finally
        {
            owner.Dispose();
        }
    }
}

/// <summary>
/// Single-owner forward-only streaming response body for large or unknown-length payloads.
/// </summary>
public sealed class StreamingResponseBody : ResponseBody
{
    private Stream? _stream;
    private readonly bool _leaveOpen;

    /// <summary>
    /// Initializes a <see cref="StreamingResponseBody"/> taking ownership of <paramref name="stream"/>.
    /// </summary>
    public StreamingResponseBody(Stream stream, long accountedBytes = 0, bool leaveOpen = false)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentOutOfRangeException.ThrowIfNegative(accountedBytes);
        _stream = stream;
        AccountedBytes = accountedBytes;
        _leaveOpen = leaveOpen;
    }

    /// <inheritdoc />
    public override ResponseBodyKind Kind => ResponseBodyKind.Streaming;

    /// <inheritdoc />
    public override long AccountedBytes { get; }

    /// <summary>Gets the owned response payload stream.</summary>
    public Stream Stream
    {
        get
        {
            ThrowIfDisposed();
            return _stream ?? throw new ObjectDisposedException(nameof(StreamingResponseBody));
        }
    }

    /// <inheritdoc />
    protected override void DisposeCore()
    {
        var stream = Interlocked.Exchange(ref _stream, null);
        if (stream is not null && !_leaveOpen)
        {
            stream.Dispose();
        }
    }

    /// <inheritdoc />
    protected override async ValueTask DisposeCoreAsync()
    {
        var stream = Interlocked.Exchange(ref _stream, null);
        if (stream is not null && !_leaveOpen)
        {
            await stream.DisposeAsync().ConfigureAwait(false);
        }
    }
}

/// <summary>
/// Response body representing payload already persisted into immutable asset/object storage.
/// </summary>
public sealed class StoredResponseBody : ResponseBody
{
    /// <summary>
    /// Initializes a <see cref="StoredResponseBody"/> referencing a committed <see cref="AssetReference"/>.
    /// </summary>
    public StoredResponseBody(AssetReference assetReference)
    {
        ArgumentNullException.ThrowIfNull(assetReference);
        AssetReference = assetReference;
    }

    /// <inheritdoc />
    public override ResponseBodyKind Kind => ResponseBodyKind.Stored;

    /// <summary>Gets the committed asset reference.</summary>
    public AssetReference AssetReference { get; }

    /// <inheritdoc />
    public override long AccountedBytes => 0;
}
