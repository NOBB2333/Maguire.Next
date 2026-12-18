using System.Buffers;

namespace Crawler.Transport.Http.Internal;

/// <summary>
/// Single-owner <see cref="IMemoryOwner{T}"/> backed by <see cref="ArrayPool{T}"/> that exposes the exact rented
/// backing capacity (<see cref="RentedCapacityBytes"/>) for accurate memory-budget accounting (TECHNICAL-SPEC.md §10.1, P15).
/// </summary>
internal sealed class ArrayPoolMemoryOwner : IMemoryOwner<byte>
{
    private readonly ArrayPool<byte> _pool;
    private byte[]? _buffer;

    public ArrayPoolMemoryOwner(byte[] rentedBuffer, ArrayPool<byte>? pool = null)
    {
        ArgumentNullException.ThrowIfNull(rentedBuffer);
        _pool = pool ?? ArrayPool<byte>.Shared;
        _buffer = rentedBuffer;
        RentedCapacityBytes = rentedBuffer.Length;
    }

    public int RentedCapacityBytes { get; }

    public Memory<byte> Memory
    {
        get
        {
            var buffer = _buffer ?? throw new ObjectDisposedException(nameof(ArrayPoolMemoryOwner));
            return buffer.AsMemory();
        }
    }

    public void Dispose()
    {
        var buffer = Interlocked.Exchange(ref _buffer, null);
        if (buffer is not null)
        {
            _pool.Return(buffer, clearArray: false);
        }
    }
}
