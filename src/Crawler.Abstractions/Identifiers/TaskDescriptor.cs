using System.Runtime.InteropServices;
using Crawler.Abstractions.Execution;

namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Compact bit flags carried on an L1 <see cref="TaskDescriptor"/>.
/// </summary>
[Flags]
public enum TaskDescriptorFlags : ushort
{
    /// <summary>No special flags set.</summary>
    None = 0,

    /// <summary>Task is a retry attempt.</summary>
    IsRetry = 1 << 0,

    /// <summary>Task payload or request body is stored in L3/asset storage.</summary>
    HasStoredBody = 1 << 1,

    /// <summary>Task requires session/worker affinity routing.</summary>
    RequiresSessionAffinity = 1 << 2,

    /// <summary>Task is an asset download routed to the asset pool.</summary>
    IsAssetDownload = 1 << 3,

    /// <summary>Task is offline compute requiring no network transport.</summary>
    IsOfflineCompute = 1 << 4,

    /// <summary>Task belongs to a draining plugin version.</summary>
    IsDrainingVersion = 1 << 5,
}

/// <summary>
/// Compact L1 ready-queue task descriptor (exactly 48 bytes, verified by <c>Unsafe.SizeOf&lt;TaskDescriptor&gt;() &lt;= 48</c>).
/// Holds zero heap object references, URLs, HTTP messages, or DTOs per TECHNICAL-SPEC.md §7.1 and P05.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
public readonly struct TaskDescriptor : IEquatable<TaskDescriptor>
{
    /// <summary>
    /// Initializes a new <see cref="TaskDescriptor"/>.
    /// </summary>
    public TaskDescriptor(
        GlobalTaskId taskId,
        AttemptEpoch leaseEpoch,
        long bodyRefOrOrdinal,
        long dueTicks,
        int routeKey,
        TaskDescriptorFlags flags,
        PriorityClass priorityClass,
        PartitionId partitionId,
        int reserved = 0)
    {
        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be valid (> 0).", nameof(taskId));
        }

        if (!leaseEpoch.IsValid)
        {
            throw new ArgumentException("LeaseEpoch must be valid (> 0).", nameof(leaseEpoch));
        }

        TaskId = taskId.Value;
        LeaseEpoch = leaseEpoch.Value;
        BodyRefOrOrdinal = bodyRefOrOrdinal;
        DueTicks = dueTicks;
        RouteKey = routeKey;
        Flags = (ushort)flags;
        PriorityClass = (ushort)priorityClass;
        PartitionId = partitionId.Value;
        Reserved = reserved;
    }

    /// <summary>Gets the 64-bit global task ID.</summary>
    public long TaskId { get; }

    /// <summary>Gets the 64-bit monotonic lease epoch.</summary>
    public long LeaseEpoch { get; }

    /// <summary>Gets the L3 body reference handle or dense segment ordinal.</summary>
    public long BodyRefOrOrdinal { get; }

    /// <summary>Gets the UTC ticks or monotonic due ticks.</summary>
    public long DueTicks { get; }

    /// <summary>Gets the 32-bit route/fair-queue key.</summary>
    public int RouteKey { get; }

    /// <summary>Gets the 16-bit raw descriptor flags.</summary>
    public ushort Flags { get; }

    /// <summary>Gets the 16-bit raw priority class.</summary>
    public ushort PriorityClass { get; }

    /// <summary>Gets the 32-bit virtual partition ID.</summary>
    public int PartitionId { get; }

    /// <summary>Gets the 32-bit reserved alignment/extension field.</summary>
    public int Reserved { get; }

    /// <summary>Gets the strongly-typed <see cref="GlobalTaskId"/>.</summary>
    public GlobalTaskId GlobalTaskId => new(TaskId);

    /// <summary>Gets the strongly-typed <see cref="AttemptEpoch"/>.</summary>
    public AttemptEpoch AttemptEpoch => new(LeaseEpoch);

    /// <summary>Gets the strongly-typed <see cref="Identifiers.PartitionId"/>.</summary>
    public PartitionId Partition => new(PartitionId);

    /// <summary>Gets the strongly-typed <see cref="TaskDescriptorFlags"/>.</summary>
    public TaskDescriptorFlags DescriptorFlags => (TaskDescriptorFlags)Flags;

    /// <summary>Gets the strongly-typed <see cref="Execution.PriorityClass"/>.</summary>
    public PriorityClass Priority => (PriorityClass)PriorityClass;

    /// <inheritdoc />
    public bool Equals(TaskDescriptor other) =>
        TaskId == other.TaskId &&
        LeaseEpoch == other.LeaseEpoch &&
        BodyRefOrOrdinal == other.BodyRefOrOrdinal &&
        DueTicks == other.DueTicks &&
        RouteKey == other.RouteKey &&
        Flags == other.Flags &&
        PriorityClass == other.PriorityClass &&
        PartitionId == other.PartitionId &&
        Reserved == other.Reserved;

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is TaskDescriptor other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(TaskId);
        hash.Add(LeaseEpoch);
        hash.Add(BodyRefOrOrdinal);
        hash.Add(DueTicks);
        hash.Add(RouteKey);
        hash.Add(Flags);
        hash.Add(PriorityClass);
        hash.Add(PartitionId);
        hash.Add(Reserved);
        return hash.ToHashCode();
    }

    /// <summary>Equality operator.</summary>
    public static bool operator ==(TaskDescriptor left, TaskDescriptor right) => left.Equals(right);

    /// <summary>Inequality operator.</summary>
    public static bool operator !=(TaskDescriptor left, TaskDescriptor right) => !left.Equals(right);
}
