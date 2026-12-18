using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Crawler.Sdk.Serialization;

/// <summary>
/// Centralized System.Text.Json serialization helpers used by SDK factories and generated zero-reflection dispatchers.
/// Supports source-generated <see cref="JsonTypeInfo{T}"/> fast paths with standard web-default JSON options fallback.
/// </summary>
public static class SpiderJsonSerializer
{
    /// <summary>
    /// Gets the canonical web-default JSON serializer options used across SDK contracts.
    /// </summary>
    public static JsonSerializerOptions DefaultOptions { get; } = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    /// <summary>
    /// Serializes <paramref name="value"/> to UTF-8 JSON bytes.
    /// </summary>
    public static byte[] SerializeToUtf8Bytes<T>(T value, JsonTypeInfo<T>? typeInfo = null) =>
        typeInfo is not null
            ? JsonSerializer.SerializeToUtf8Bytes(value, typeInfo)
            : JsonSerializer.SerializeToUtf8Bytes(value, DefaultOptions);

    /// <summary>
    /// Deserializes a UTF-8 JSON payload span into <typeparamref name="T"/>.
    /// </summary>
    public static T Deserialize<T>(ReadOnlySpan<byte> utf8Json, JsonTypeInfo<T>? typeInfo = null)
    {
        var result = typeInfo is not null
            ? JsonSerializer.Deserialize(utf8Json, typeInfo)
            : JsonSerializer.Deserialize<T>(utf8Json, DefaultOptions);

        return result is not null
            ? result
            : throw new JsonException($"Deserializing '{typeof(T).Name}' produced null.");
    }

    /// <summary>
    /// Deserializes a UTF-8 JSON payload memory into <typeparamref name="T"/>.
    /// </summary>
    public static T Deserialize<T>(ReadOnlyMemory<byte> utf8Json, JsonTypeInfo<T>? typeInfo = null) =>
        Deserialize(utf8Json.Span, typeInfo);

    /// <summary>
    /// Asynchronously deserializes a UTF-8 JSON stream into <typeparamref name="T"/>.
    /// </summary>
    public static async ValueTask<T> DeserializeAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);

        var result = typeInfo is not null
            ? await JsonSerializer.DeserializeAsync(utf8Stream, typeInfo, ct).ConfigureAwait(false)
            : await JsonSerializer.DeserializeAsync<T>(utf8Stream, DefaultOptions, ct).ConfigureAwait(false);

        return result is not null
            ? result
            : throw new JsonException($"Deserializing '{typeof(T).Name}' from stream produced null.");
    }
}
