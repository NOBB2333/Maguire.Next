using System.Text.Json;
using System.Text.Json.Serialization;

namespace Crawler.Abstractions.Identifiers;

internal static class IdentifierValidation
{
    internal const int MaxIdentifierLength = 256;

    internal static string ValidateStringId(string value, string paramName, int maxLength = MaxIdentifierLength)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);

        if (value.Length > maxLength)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                value.Length,
                $"Identifier '{paramName}' length must not exceed {maxLength} characters.");
        }

        if (char.IsWhiteSpace(value[0]) || char.IsWhiteSpace(value[^1]))
        {
            throw new ArgumentException(
                $"Identifier '{paramName}' must not have leading or trailing whitespace.",
                paramName);
        }

        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsControl(value[i]))
            {
                throw new ArgumentException(
                    $"Identifier '{paramName}' must not contain control characters.",
                    paramName);
            }
        }

        return value;
    }

    internal static bool TryValidateStringId(string? value, int maxLength = MaxIdentifierLength)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > maxLength)
        {
            return false;
        }

        if (char.IsWhiteSpace(value[0]) || char.IsWhiteSpace(value[^1]))
        {
            return false;
        }

        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsControl(value[i]))
            {
                return false;
            }
        }

        return true;
    }
}

internal abstract class StringIdJsonConverter<TId>(Func<string, TId> factory, Func<TId, string> extractor)
    : JsonConverter<TId>
    where TId : struct
{
    public override TId Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException($"Expected a JSON string for {typeof(TId).Name}, but got {reader.TokenType}.");
        }

        var raw = reader.GetString();
        if (raw is null)
        {
            throw new JsonException($"Unexpected null value for {typeof(TId).Name}.");
        }

        try
        {
            return factory(raw);
        }
        catch (ArgumentException ex)
        {
            throw new JsonException($"Invalid {typeof(TId).Name} value: {ex.Message}", ex);
        }
    }

    public override void Write(Utf8JsonWriter writer, TId value, JsonSerializerOptions options)
    {
        var raw = extractor(value);
        if (string.IsNullOrEmpty(raw))
        {
            throw new JsonException($"Cannot serialize uninitialized default {typeof(TId).Name}.");
        }

        writer.WriteStringValue(raw);
    }

    public override TId ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var raw = reader.GetString() ?? throw new JsonException($"Unexpected null property name for {typeof(TId).Name}.");
        try
        {
            return factory(raw);
        }
        catch (ArgumentException ex)
        {
            throw new JsonException($"Invalid {typeof(TId).Name} property name: {ex.Message}", ex);
        }
    }

    public override void WriteAsPropertyName(Utf8JsonWriter writer, TId value, JsonSerializerOptions options)
    {
        var raw = extractor(value);
        if (string.IsNullOrEmpty(raw))
        {
            throw new JsonException($"Cannot serialize uninitialized default {typeof(TId).Name} as property name.");
        }

        writer.WritePropertyName(raw);
    }
}
