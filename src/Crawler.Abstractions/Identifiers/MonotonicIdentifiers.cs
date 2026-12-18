using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Strictly positive monotonic lease attempt generation used for fencing stale workers.
/// Never derived from wall-clock timestamps per TECHNICAL-SPEC.md §6.1.1.
/// </summary>
[JsonConverter(typeof(AttemptEpochJsonConverter))]
public readonly record struct AttemptEpoch : IComparable<AttemptEpoch>
{
    /// <summary>
    /// Initializes a new <see cref="AttemptEpoch"/> with a strictly positive monotonic generation.
    /// </summary>
    /// <param name="value">Positive attempt epoch (&gt; 0).</param>
    public AttemptEpoch(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
        Value = value;
    }

    /// <summary>Gets the initial attempt epoch (1).</summary>
    public static AttemptEpoch Initial => new(1);

    /// <summary>Gets the underlying monotonic positive generation.</summary>
    public long Value { get; }

    /// <summary>Gets a value indicating whether the epoch is valid (&gt; 0).</summary>
    public bool IsValid => Value > 0;

    /// <summary>Returns the next strictly greater attempt epoch.</summary>
    /// <exception cref="InvalidOperationException">Thrown when called on an uninitialized <c>default(AttemptEpoch)</c>.</exception>
    public AttemptEpoch Next() =>
        IsValid
            ? new AttemptEpoch(checked(Value + 1))
            : throw new InvalidOperationException("Cannot advance an uninitialized default AttemptEpoch.");

    /// <inheritdoc />
    public int CompareTo(AttemptEpoch other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <summary>Compares whether <paramref name="left"/> is less than <paramref name="right"/>.</summary>
    public static bool operator <(AttemptEpoch left, AttemptEpoch right) => left.Value < right.Value;

    /// <summary>Compares whether <paramref name="left"/> is less than or equal to <paramref name="right"/>.</summary>
    public static bool operator <=(AttemptEpoch left, AttemptEpoch right) => left.Value <= right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than <paramref name="right"/>.</summary>
    public static bool operator >(AttemptEpoch left, AttemptEpoch right) => left.Value > right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than or equal to <paramref name="right"/>.</summary>
    public static bool operator >=(AttemptEpoch left, AttemptEpoch right) => left.Value >= right.Value;
}

internal sealed class AttemptEpochJsonConverter : JsonConverter<AttemptEpoch>
{
    public override AttemptEpoch Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String &&
            long.TryParse(reader.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) &&
            parsed > 0)
        {
            return new AttemptEpoch(parsed);
        }

        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out var num) && num > 0)
        {
            return new AttemptEpoch(num);
        }

        throw new JsonException($"Expected positive integer or decimal string for AttemptEpoch, got {reader.TokenType}.");
    }

    public override void Write(Utf8JsonWriter writer, AttemptEpoch value, JsonSerializerOptions options)
    {
        if (!value.IsValid)
        {
            throw new JsonException("Cannot serialize uninitialized default AttemptEpoch.");
        }

        writer.WriteStringValue(value.Value.ToString(CultureInfo.InvariantCulture));
    }

    public override AttemptEpoch ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.GetString();
        if (long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) && parsed > 0)
        {
            return new AttemptEpoch(parsed);
        }

        throw new JsonException($"Invalid AttemptEpoch property name '{text}'.");
    }

    public override void WriteAsPropertyName(Utf8JsonWriter writer, AttemptEpoch value, JsonSerializerOptions options)
    {
        if (!value.IsValid)
        {
            throw new JsonException("Cannot serialize uninitialized default AttemptEpoch as property name.");
        }

        writer.WritePropertyName(value.Value.ToString(CultureInfo.InvariantCulture));
    }
}

/// <summary>
/// Non-negative monotonic policy/configuration revision number.
/// </summary>
[JsonConverter(typeof(PolicyRevisionJsonConverter))]
public readonly record struct PolicyRevision : IComparable<PolicyRevision>
{
    /// <summary>Initializes a new <see cref="PolicyRevision"/>.</summary>
    /// <param name="value">Non-negative revision (&gt;= 0).</param>
    public PolicyRevision(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <summary>Gets the initial revision (0).</summary>
    public static PolicyRevision Zero => new(0);

    /// <summary>Gets the underlying monotonic revision number.</summary>
    public long Value { get; }

    /// <summary>Returns the next strictly greater revision.</summary>
    public PolicyRevision Next() => new(checked(Value + 1));

    /// <inheritdoc />
    public int CompareTo(PolicyRevision other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <summary>Compares whether <paramref name="left"/> is less than <paramref name="right"/>.</summary>
    public static bool operator <(PolicyRevision left, PolicyRevision right) => left.Value < right.Value;

    /// <summary>Compares whether <paramref name="left"/> is less than or equal to <paramref name="right"/>.</summary>
    public static bool operator <=(PolicyRevision left, PolicyRevision right) => left.Value <= right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than <paramref name="right"/>.</summary>
    public static bool operator >(PolicyRevision left, PolicyRevision right) => left.Value > right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than or equal to <paramref name="right"/>.</summary>
    public static bool operator >=(PolicyRevision left, PolicyRevision right) => left.Value >= right.Value;
}

internal sealed class PolicyRevisionJsonConverter : JsonConverter<PolicyRevision>
{
    public override PolicyRevision Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String &&
            long.TryParse(reader.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) &&
            parsed >= 0)
        {
            return new PolicyRevision(parsed);
        }

        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out var num) && num >= 0)
        {
            return new PolicyRevision(num);
        }

        throw new JsonException($"Expected non-negative integer or decimal string for PolicyRevision, got {reader.TokenType}.");
    }

    public override void Write(Utf8JsonWriter writer, PolicyRevision value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.Value.ToString(CultureInfo.InvariantCulture));

    public override PolicyRevision ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.GetString();
        if (long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) && parsed >= 0)
        {
            return new PolicyRevision(parsed);
        }

        throw new JsonException($"Invalid PolicyRevision property name '{text}'.");
    }

    public override void WriteAsPropertyName(Utf8JsonWriter writer, PolicyRevision value, JsonSerializerOptions options) =>
        writer.WritePropertyName(value.Value.ToString(CultureInfo.InvariantCulture));
}

/// <summary>
/// Dense non-negative position inside an immutable L3 segment or task block.
/// </summary>
[JsonConverter(typeof(LocalOrdinalJsonConverter))]
public readonly record struct LocalOrdinal : IComparable<LocalOrdinal>
{
    /// <summary>Initializes a new <see cref="LocalOrdinal"/>.</summary>
    /// <param name="value">Non-negative ordinal (&gt;= 0).</param>
    public LocalOrdinal(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <summary>Gets ordinal zero.</summary>
    public static LocalOrdinal Zero => new(0);

    /// <summary>Gets the underlying dense ordinal value.</summary>
    public long Value { get; }

    /// <summary>Returns the next dense ordinal.</summary>
    public LocalOrdinal Next() => new(checked(Value + 1));

    /// <inheritdoc />
    public int CompareTo(LocalOrdinal other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <summary>Compares whether <paramref name="left"/> is less than <paramref name="right"/>.</summary>
    public static bool operator <(LocalOrdinal left, LocalOrdinal right) => left.Value < right.Value;

    /// <summary>Compares whether <paramref name="left"/> is less than or equal to <paramref name="right"/>.</summary>
    public static bool operator <=(LocalOrdinal left, LocalOrdinal right) => left.Value <= right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than <paramref name="right"/>.</summary>
    public static bool operator >(LocalOrdinal left, LocalOrdinal right) => left.Value > right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than or equal to <paramref name="right"/>.</summary>
    public static bool operator >=(LocalOrdinal left, LocalOrdinal right) => left.Value >= right.Value;
}

internal sealed class LocalOrdinalJsonConverter : JsonConverter<LocalOrdinal>
{
    public override LocalOrdinal Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String &&
            long.TryParse(reader.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) &&
            parsed >= 0)
        {
            return new LocalOrdinal(parsed);
        }

        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out var num) && num >= 0)
        {
            return new LocalOrdinal(num);
        }

        throw new JsonException($"Expected non-negative integer or decimal string for LocalOrdinal, got {reader.TokenType}.");
    }

    public override void Write(Utf8JsonWriter writer, LocalOrdinal value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.Value.ToString(CultureInfo.InvariantCulture));

    public override LocalOrdinal ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.GetString();
        if (long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) && parsed >= 0)
        {
            return new LocalOrdinal(parsed);
        }

        throw new JsonException($"Invalid LocalOrdinal property name '{text}'.");
    }

    public override void WriteAsPropertyName(Utf8JsonWriter writer, LocalOrdinal value, JsonSerializerOptions options) =>
        writer.WritePropertyName(value.Value.ToString(CultureInfo.InvariantCulture));
}

/// <summary>
/// Generational slot handle for optional reusable L1 cache slots, preventing ABA writes after slot recycling (R17).
/// </summary>
public readonly record struct SlotHandle
{
    /// <summary>
    /// Initializes a validated <see cref="SlotHandle"/>.
    /// </summary>
    /// <param name="index">Non-negative slot index.</param>
    /// <param name="generation">Non-zero slot generation counter.</param>
    public SlotHandle(int index, uint generation)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(index);
        if (generation == 0)
        {
            throw new ArgumentOutOfRangeException(nameof(generation), "SlotHandle generation must be non-zero.");
        }

        Index = index;
        Generation = generation;
    }

    /// <summary>Gets the slot index.</summary>
    public int Index { get; }

    /// <summary>Gets the generation counter used to fence stale handles.</summary>
    public uint Generation { get; }

    /// <summary>Gets a value indicating whether this handle is valid (non-zero generation).</summary>
    public bool IsValid => Generation != 0;

    /// <summary>
    /// Advances the generation counter for the same slot index, skipping zero on 32-bit wrap-around.
    /// </summary>
    public SlotHandle NextGeneration()
    {
        var next = unchecked(Generation + 1);
        if (next == 0)
        {
            next = 1;
        }

        return new SlotHandle(Index, next);
    }

    /// <summary>
    /// Verifies that both slot index and generation match the current slot occupancy.
    /// </summary>
    public bool Matches(int index, uint generation) => IsValid && Index == index && Generation == generation;

    /// <inheritdoc />
    public override string ToString() => $"{Index}@{Generation}";
}
