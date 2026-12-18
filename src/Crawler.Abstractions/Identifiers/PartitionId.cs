using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Stable non-negative virtual partition identifier (4-byte integer suitable for compact L1 descriptors).
/// Serialized as a decimal JSON string for protocol uniformity.
/// </summary>
[JsonConverter(typeof(PartitionIdJsonConverter))]
public readonly record struct PartitionId : IComparable<PartitionId>, ISpanFormattable
{
    /// <summary>
    /// Initializes a new <see cref="PartitionId"/> from a non-negative 32-bit integer.
    /// </summary>
    /// <param name="value">Non-negative virtual partition bucket index (&gt;= 0).</param>
    public PartitionId(int value)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        Value = value;
    }

    /// <summary>
    /// Gets the non-negative virtual partition index.
    /// </summary>
    public int Value { get; }

    /// <summary>
    /// Parses a decimal string into a <see cref="PartitionId"/>.
    /// </summary>
    public static PartitionId Parse(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);
        if (!TryParse(value, out var result))
        {
            throw new FormatException($"'{value}' is not a valid non-negative PartitionId.");
        }

        return result;
    }

    /// <summary>
    /// Attempts to parse a decimal string into a <see cref="PartitionId"/>.
    /// </summary>
    public static bool TryParse(string? value, out PartitionId result)
    {
        if (!string.IsNullOrWhiteSpace(value) &&
            int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) &&
            parsed >= 0)
        {
            result = new PartitionId(parsed);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(PartitionId other) => Value.CompareTo(other.Value);

    /// <inheritdoc />
    public override string ToString() => Value.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public string ToString(string? format, IFormatProvider? formatProvider) =>
        Value.ToString(format, formatProvider ?? CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public bool TryFormat(
        Span<char> destination,
        out int charsWritten,
        ReadOnlySpan<char> format,
        IFormatProvider? provider) =>
        Value.TryFormat(destination, out charsWritten, format, provider ?? CultureInfo.InvariantCulture);

    /// <summary>Compares whether <paramref name="left"/> is less than <paramref name="right"/>.</summary>
    public static bool operator <(PartitionId left, PartitionId right) => left.Value < right.Value;

    /// <summary>Compares whether <paramref name="left"/> is less than or equal to <paramref name="right"/>.</summary>
    public static bool operator <=(PartitionId left, PartitionId right) => left.Value <= right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than <paramref name="right"/>.</summary>
    public static bool operator >(PartitionId left, PartitionId right) => left.Value > right.Value;

    /// <summary>Compares whether <paramref name="left"/> is greater than or equal to <paramref name="right"/>.</summary>
    public static bool operator >=(PartitionId left, PartitionId right) => left.Value >= right.Value;
}

/// <summary>
/// JSON converter serializing <see cref="PartitionId"/> as an invariant decimal string.
/// </summary>
public sealed class PartitionIdJsonConverter : JsonConverter<PartitionId>
{
    /// <inheritdoc />
    public override PartitionId Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String && PartitionId.TryParse(reader.GetString(), out var parsed))
        {
            return parsed;
        }

        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt32(out var num) && num >= 0)
        {
            return new PartitionId(num);
        }

        throw new JsonException($"Expected non-negative decimal string or integer for PartitionId, got {reader.TokenType}.");
    }

    /// <inheritdoc />
    public override void Write(Utf8JsonWriter writer, PartitionId value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.Value.ToString(CultureInfo.InvariantCulture));

    /// <inheritdoc />
    public override PartitionId ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.GetString();
        if (PartitionId.TryParse(text, out var parsed))
        {
            return parsed;
        }

        throw new JsonException($"Invalid PartitionId property name '{text}'.");
    }

    /// <inheritdoc />
    public override void WriteAsPropertyName(Utf8JsonWriter writer, PartitionId value, JsonSerializerOptions options) =>
        writer.WritePropertyName(value.Value.ToString(CultureInfo.InvariantCulture));
}
