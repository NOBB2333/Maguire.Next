using System.Diagnostics.CodeAnalysis;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Frontier.Queues;

/// <summary>
/// Bounded reusable slot table keyed by generational <see cref="SlotHandle"/> values.
/// Strictly defends against ABA reads, writes, and double-releases after slot recycling (TECHNICAL-SPEC.md §7.1, §7.5, R17).
/// </summary>
/// <typeparam name="T">The item type stored in each active slot.</typeparam>
public sealed class SlotHandleTable<T>
{
    private readonly Lock _sync = new();
    private readonly SlotEntry[] _slots;
    private readonly int[] _freeStack;
    private int _freeTop;
    private int _count;

    /// <summary>
    /// Initializes a new <see cref="SlotHandleTable{T}"/> with a fixed hard capacity.
    /// </summary>
    /// <param name="capacity">Maximum concurrent occupied slots (&gt; 0).</param>
    public SlotHandleTable(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);

        Capacity = capacity;
        _slots = new SlotEntry[capacity];
        _freeStack = new int[capacity];

        for (var i = 0; i < capacity; i++)
        {
            _slots[i] = new SlotEntry { Generation = 1, Occupied = false };
            _freeStack[i] = capacity - 1 - i;
        }

        _freeTop = capacity;
    }

    /// <summary>Gets the hard maximum number of slots.</summary>
    public int Capacity { get; }

    /// <summary>Gets the current number of occupied slots.</summary>
    public int Count
    {
        get
        {
            using (_sync.EnterScope())
            {
                return _count;
            }
        }
    }

    /// <summary>Gets the number of free slots available for allocation.</summary>
    public int Available
    {
        get
        {
            using (_sync.EnterScope())
            {
                return _freeTop;
            }
        }
    }

    /// <summary>
    /// Attempts to allocate a free slot for <paramref name="value"/> and returns its generational <see cref="SlotHandle"/>.
    /// </summary>
    public bool TryAllocate(T value, out SlotHandle handle)
    {
        using (_sync.EnterScope())
        {
            if (_freeTop == 0)
            {
                handle = default;
                return false;
            }

            var index = _freeStack[--_freeTop];
            ref var slot = ref _slots[index];
            slot.Value = value;
            slot.Occupied = true;
            _count++;

            handle = new SlotHandle(index, slot.Generation);
            return true;
        }
    }

    /// <summary>
    /// Attempts to read the value stored at <paramref name="handle"/>.
    /// Returns <see langword="false"/> if the handle is invalid, empty, or stale (wrong generation).
    /// </summary>
    public bool TryGet(SlotHandle handle, [MaybeNullWhen(false)] out T value)
    {
        using (_sync.EnterScope())
        {
            if (!IsMatchingSlot(handle))
            {
                value = default;
                return false;
            }

            value = _slots[handle.Index].Value!;
            return true;
        }
    }

    /// <summary>
    /// Attempts to update the value stored at <paramref name="handle"/>.
    /// Strictly returns <see langword="false"/> without mutating the current occupant when <paramref name="handle"/> is stale (R17).
    /// </summary>
    public bool TryUpdate(SlotHandle handle, T newValue)
    {
        using (_sync.EnterScope())
        {
            if (!IsMatchingSlot(handle))
            {
                return false;
            }

            _slots[handle.Index].Value = newValue;
            return true;
        }
    }

    /// <summary>
    /// Atomically releases the slot identified by <paramref name="handle"/>, advances its generation (skipping zero),
    /// clears its value reference for GC safety, and returns the removed value.
    /// Stale or duplicate release calls return <see langword="false"/> without disturbing any new occupant (R17).
    /// </summary>
    public bool TryRelease(SlotHandle handle, [MaybeNullWhen(false)] out T removedValue)
    {
        using (_sync.EnterScope())
        {
            if (!IsMatchingSlot(handle))
            {
                removedValue = default;
                return false;
            }

            ref var slot = ref _slots[handle.Index];
            removedValue = slot.Value!;
            slot.Value = default;
            slot.Occupied = false;
            slot.Generation = AdvanceGeneration(slot.Generation);
            _freeStack[_freeTop++] = handle.Index;
            _count--;
            return true;
        }
    }

    /// <summary>
    /// Releases all currently occupied slots, advancing every occupied slot's generation so all outstanding handles become stale.
    /// </summary>
    public void Clear()
    {
        using (_sync.EnterScope())
        {
            for (var i = 0; i < _slots.Length; i++)
            {
                ref var slot = ref _slots[i];
                if (slot.Occupied)
                {
                    slot.Value = default;
                    slot.Occupied = false;
                    slot.Generation = AdvanceGeneration(slot.Generation);
                }

                _freeStack[i] = _slots.Length - 1 - i;
            }

            _freeTop = _slots.Length;
            _count = 0;
        }
    }

    /// <summary>
    /// Packs a valid <see cref="SlotHandle"/> into a 64-bit integer suitable for <see cref="TaskDescriptor.BodyRefOrOrdinal"/>.
    /// </summary>
    public static long PackHandle(SlotHandle handle)
    {
        if (!handle.IsValid)
        {
            throw new ArgumentException("SlotHandle must be valid before packing.", nameof(handle));
        }

        return ((long)handle.Generation << 32) | (uint)handle.Index;
    }

    /// <summary>
    /// Unpacks a 64-bit value produced by <see cref="PackHandle"/> back into a <see cref="SlotHandle"/>.
    /// </summary>
    public static bool TryUnpackHandle(long packed, out SlotHandle handle)
    {
        var generation = (uint)((ulong)packed >> 32);
        var index = (int)(packed & 0xFFFF_FFFFL);
        if (generation == 0 || index < 0)
        {
            handle = default;
            return false;
        }

        handle = new SlotHandle(index, generation);
        return true;
    }

    private bool IsMatchingSlot(SlotHandle handle)
    {
        if (!handle.IsValid || (uint)handle.Index >= (uint)_slots.Length)
        {
            return false;
        }

        ref readonly var slot = ref _slots[handle.Index];
        return slot.Occupied && slot.Generation == handle.Generation;
    }

    private static uint AdvanceGeneration(uint current)
    {
        var next = unchecked(current + 1);
        return next == 0 ? 1u : next;
    }

    private struct SlotEntry
    {
        public T? Value;
        public uint Generation;
        public bool Occupied;
    }
}
