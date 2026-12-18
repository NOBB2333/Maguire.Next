using System.Text.Json;
using System.Text.Json.Serialization;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Abstractions.Execution;

internal sealed class Base64ReadOnlyMemoryJsonConverter : JsonConverter<ReadOnlyMemory<byte>>
{
    public override ReadOnlyMemory<byte> Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException($"Expected base64 string for byte payload, got {reader.TokenType}.");
        }

        return reader.GetBytesFromBase64();
    }

    public override void Write(Utf8JsonWriter writer, ReadOnlyMemory<byte> value, JsonSerializerOptions options) =>
        writer.WriteBase64StringValue(value.Span);
}

/// <summary>
/// Immutable, serializable discriminated hierarchy representing a durable HTTP request body.
/// Never holds live <see cref="Stream"/> or HTTP client content objects (Design 01 §2, Design 02 §2).
/// </summary>
[JsonPolymorphic(TypeDiscriminatorPropertyName = "$type")]
[JsonDerivedType(typeof(EmptyBodySpec), "empty")]
[JsonDerivedType(typeof(BytesBodySpec), "bytes")]
[JsonDerivedType(typeof(JsonUtf8BodySpec), "json")]
[JsonDerivedType(typeof(FormBodySpec), "form")]
[JsonDerivedType(typeof(StoredAssetBodySpec), "storedAsset")]
public abstract class BodySpec
{
    private protected BodySpec()
    {
    }

    /// <summary>Gets the logical media type of the body, or <see langword="null"/> when empty.</summary>
    public abstract string? ContentType { get; }

    /// <summary>Gets the known payload length in bytes, or <see langword="null"/> when encoded on transmit (e.g., form encoding).</summary>
    public abstract long? KnownLength { get; }
}

/// <summary>Represents an absent HTTP request body.</summary>
public sealed class EmptyBodySpec : BodySpec
{
    /// <summary>Gets the singleton empty body instance.</summary>
    public static EmptyBodySpec Instance { get; } = new();

    /// <summary>Initializes an empty body specification.</summary>
    public EmptyBodySpec()
    {
    }

    /// <inheritdoc />
    [JsonIgnore]
    public override string? ContentType => null;

    /// <inheritdoc />
    [JsonIgnore]
    public override long? KnownLength => 0;
}

/// <summary>Represents an immutable raw binary request body.</summary>
public sealed class BytesBodySpec : BodySpec
{
    private readonly byte[] _content;

    /// <summary>
    /// Initializes a <see cref="BytesBodySpec"/> by defensively copying <paramref name="content"/>.
    /// </summary>
    [JsonConstructor]
    public BytesBodySpec(ReadOnlyMemory<byte> content, string contentType = "application/octet-stream")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        _content = content.ToArray();
        ContentType = contentType;
    }

    /// <summary>Gets the immutable raw body bytes.</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> Content => _content;

    /// <inheritdoc />
    public override string ContentType { get; }

    /// <inheritdoc />
    [JsonIgnore]
    public override long? KnownLength => _content.Length;
}

/// <summary>Represents an immutable UTF-8 encoded JSON request body.</summary>
public sealed class JsonUtf8BodySpec : BodySpec
{
    private readonly byte[] _utf8Json;

    /// <summary>
    /// Initializes a <see cref="JsonUtf8BodySpec"/> by defensively copying <paramref name="utf8Json"/>.
    /// </summary>
    [JsonConstructor]
    public JsonUtf8BodySpec(ReadOnlyMemory<byte> utf8Json, string contentType = "application/json; charset=utf-8")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        _utf8Json = utf8Json.ToArray();
        ContentType = contentType;
    }

    /// <summary>Gets the immutable UTF-8 JSON bytes.</summary>
    [JsonConverter(typeof(Base64ReadOnlyMemoryJsonConverter))]
    public ReadOnlyMemory<byte> Utf8Json => _utf8Json;

    /// <inheritdoc />
    public override string ContentType { get; }

    /// <inheritdoc />
    [JsonIgnore]
    public override long? KnownLength => _utf8Json.Length;
}

/// <summary>Represents an immutable URL-encoded HTML form body preserving field order and duplicate keys.</summary>
public sealed class FormBodySpec : BodySpec
{
    /// <summary>
    /// Initializes a <see cref="FormBodySpec"/> with an immutable copy of <paramref name="fields"/>.
    /// </summary>
    [JsonConstructor]
    public FormBodySpec(IReadOnlyList<KeyValuePair<string, string>> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var copy = new KeyValuePair<string, string>[fields.Count];
        for (var i = 0; i < fields.Count; i++)
        {
            var kvp = fields[i];
            ArgumentNullException.ThrowIfNull(kvp.Key, nameof(fields));
            copy[i] = new KeyValuePair<string, string>(kvp.Key, kvp.Value ?? string.Empty);
        }

        Fields = Array.AsReadOnly(copy);
    }

    /// <summary>Gets the ordered form field pairs.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Fields { get; }

    /// <inheritdoc />
    [JsonIgnore]
    public override string ContentType => "application/x-www-form-urlencoded";

    /// <inheritdoc />
    [JsonIgnore]
    public override long? KnownLength => null;
}

/// <summary>Represents a durable request body stored in L3/object asset storage so large bodies stay off hot queues.</summary>
public sealed class StoredAssetBodySpec : BodySpec
{
    /// <summary>
    /// Initializes a <see cref="StoredAssetBodySpec"/>.
    /// </summary>
    [JsonConstructor]
    public StoredAssetBodySpec(AssetId assetId, string contentType, long contentLength)
    {
        if (!assetId.IsValid)
        {
            throw new ArgumentException("AssetId must be initialized.", nameof(assetId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        ArgumentOutOfRangeException.ThrowIfNegative(contentLength);

        AssetId = assetId;
        ContentType = contentType;
        ContentLength = contentLength;
    }

    /// <summary>Gets the stored asset identifier.</summary>
    public AssetId AssetId { get; }

    /// <inheritdoc />
    public override string ContentType { get; }

    /// <summary>Gets the exact byte length of the stored payload.</summary>
    public long ContentLength { get; }

    /// <inheritdoc />
    [JsonIgnore]
    public override long? KnownLength => ContentLength;
}
