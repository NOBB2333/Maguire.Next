using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Crawler.Abstractions.Identifiers;

/// <summary>
/// Cross-process stable, strictly positive 64-bit task identifier.
/// Always serialized as a JSON decimal string per TECHNICAL-SPEC.md §6.1.1 so JavaScript clients never lose precision above 2^53.
/// </summary>
[JsonConverter(typeof(GlobalTaskIdJsonConverter))]
public readonly record struct GlobalTaskId : IComparable<GlobalTaskId>, ISpanFormattable
{
    /// <summary>
    /// Initializes a new <see cref="GlobalTaskId"/> from a strictly positive 64-bit integer.
    /// </summary>
    /// <param name="value">Positive 64-bit task identifier (&gt; 0).</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="value"/> is less than or equal to zero.</exception>
    public GlobalTaskId(long value)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
        Value = value;
    }

    /// <summary>
    /// Gets the underlying positive 64-bit integer value.
    /// </summary>
    public long Value { get; }

    /// <summary>
    /// Gets a value indicating whether this identifier is initialized with a positive value.
    /// </summary>
    public bool IsValid => Value > 0;

    /// <summary>
    /// Parses a decimal string representation into a <see cref="GlobalTaskId"/>.
    /// </summary>
    /// <param name="value">Decimal string representing a positive 64-bit integer.</param>
    /// <returns>The parsed <see cref="GlobalTaskId"/>.</returns>
    public static GlobalTaskId Parse(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);
        if (!TryParse(value, out var result))
        {
            throw new FormatException($"'{value}' is not a valid positive 64-bit GlobalTaskId.");
        }

        return result;
    }

    /// <summary>
    /// Attempts to parse a decimal string into a <see cref="GlobalTaskId"/>.
    /// </summary>
    /// <param name="value">The candidate string.</param>
    /// <param name="result">The parsed identifier if successful.</param>
    /// <returns><see langword="true"/> when parsing succeeds; otherwise <see langword="false"/>.</returns>
    public static bool TryParse(string? value, out GlobalTaskId result)
    {
        if (!string.IsNullOrWhiteSpace(value) &&
            long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) &&
            parsed > 0)
        {
            result = new GlobalTaskId(parsed);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(GlobalTaskId other) => Value.CompareTo(other.Value);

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

    /// <summary>
    /// Compares whether <paramref name="left"/> is less than <paramref name="right"/>.
    /// </summary>
    public static bool operator <(GlobalTaskId left, GlobalTaskId right) => left.Value < right.Value;

    /// <summary>
    /// Compares whether <paramref name="left"/> is less than or equal to <paramref name="right"/>.
    /// </summary>
    public static bool operator <=(GlobalTaskId left, GlobalTaskId right) => left.Value <= right.Value;

    /// <summary>
    /// Compares whether <paramref name="left"/> is greater than <paramref name="right"/>.
    /// </summary>
    public static bool operator >(GlobalTaskId left, GlobalTaskId right) => left.Value > right.Value;

    /// <summary>
    /// Compares whether <paramref name="left"/> is greater than or equal to <paramref name="right"/>.
    /// </summary>
    public static bool operator >=(GlobalTaskId left, GlobalTaskId right) => left.Value >= right.Value;
}

/// <summary>
/// Serializes <see cref="GlobalTaskId"/> as an invariant decimal JSON string and accepts decimal strings or positive JSON integers on read.
/// </summary>
public sealed class GlobalTaskIdJsonConverter : JsonConverter<GlobalTaskId>
{
    /// <inheritdoc />
    public override GlobalTaskId Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.String)
        {
            var text = reader.GetString();
            if (GlobalTaskId.TryParse(text, out var parsed))
            {
                return parsed;
            }

            throw new JsonException($"Invalid GlobalTaskId string '{text}'.");
        }

        if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out var num) && num > 0)
        {
            return new GlobalTaskId(num);
        }

        throw new JsonException($"Expected positive decimal string or integer for GlobalTaskId, got {reader.TokenType}.");
    }

    /// <inheritdoc />
    public override void Write(Utf8JsonWriter writer, GlobalTaskId value, JsonSerializerOptions options)
    {
        if (!value.IsValid)
        {
            throw new JsonException("Cannot serialize uninitialized default GlobalTaskId.");
        }

        writer.WriteStringValue(value.Value.ToString(CultureInfo.InvariantCulture));
    }

    /// <inheritdoc />
    public override GlobalTaskId ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var text = reader.GetString();
        if (GlobalTaskId.TryParse(text, out var parsed))
        {
            return parsed;
        }

        throw new JsonException($"Invalid GlobalTaskId property name '{text}'.");
    }

    /// <inheritdoc />
    public override void WriteAsPropertyName(Utf8JsonWriter writer, GlobalTaskId value, JsonSerializerOptions options)
    {
        if (!value.IsValid)
        {
            throw new JsonException("Cannot serialize uninitialized default GlobalTaskId as property name.");
        }

        writer.WritePropertyName(value.Value.ToString(CultureInfo.InvariantCulture));
    }
}
