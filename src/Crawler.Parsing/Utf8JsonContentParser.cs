using System.Buffers;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Ports;

namespace Crawler.Parsing;

/// <summary>
/// Configuration bounds for <see cref="Utf8JsonContentParser"/> enforcing safe maximum nesting depth and payload byte limits.
/// </summary>
public sealed class JsonParserOptions
{
    /// <summary>Gets the maximum permitted JSON nesting depth (default 64).</summary>
    public int MaxDepth { get; init; } = 64;

    /// <summary>Gets the maximum permitted byte size for a single JSON document, array element, or NDJSON line (default 16 MiB).</summary>
    public long MaxPayloadBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>Gets an optional total stream byte ceiling across an entire JSON array or NDJSON stream (default null = unbounded stream, bounded per record).</summary>
    public long? MaxStreamBytes { get; init; }

    /// <summary>Gets a value indicating whether trailing commas are permitted (default false).</summary>
    public bool AllowTrailingCommas { get; init; }

    /// <summary>Gets how JSON comments are handled (default Disallow).</summary>
    public JsonCommentHandling CommentHandling { get; init; } = JsonCommentHandling.Disallow;

    /// <summary>Gets a value indicating whether property name matching is case-insensitive (default true).</summary>
    public bool PropertyNameCaseInsensitive { get; init; } = true;

    /// <summary>Validates all configured bounds.</summary>
    public void Validate()
    {
        if (MaxDepth is < 1 or > 256)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxDepth), MaxDepth, "MaxDepth must be between 1 and 256.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxPayloadBytes);
        if (MaxStreamBytes.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxStreamBytes.Value);
        }
    }
}

/// <summary>
/// Streaming UTF-8 JSON and NDJSON parser backed by <see cref="System.Text.Json"/> and <see cref="Utf8JsonReader"/>
/// (TECHNICAL-SPEC.md §10.2). Enforces strict <see cref="JsonParserOptions.MaxDepth"/> and per-element/per-record
/// <see cref="JsonParserOptions.MaxPayloadBytes"/> caps, streams arrays and NDJSON without whole-file buffering,
/// avoids redundant double-parsing (WP04A-14), and never swallows malformed JSON.
/// </summary>
public sealed class Utf8JsonContentParser : IJsonStreamParser
{
    private static readonly IReadOnlyList<string> MediaTypes = Array.AsReadOnly(
    [
        "application/json",
        "text/json",
        "application/problem+json",
        "application/x-ndjson",
        "application/ndjson",
        "application/jsonl",
    ]);

    private readonly JsonParserOptions _options;
    private readonly JsonReaderOptions _readerOptions;
    private readonly JsonSerializerOptions _serializerOptions;

    /// <summary>Initializes a <see cref="Utf8JsonContentParser"/> with validated options.</summary>
    public Utf8JsonContentParser(JsonParserOptions? options = null)
    {
        _options = options ?? new JsonParserOptions();
        _options.Validate();

        _readerOptions = new JsonReaderOptions
        {
            MaxDepth = _options.MaxDepth,
            AllowTrailingCommas = _options.AllowTrailingCommas,
            CommentHandling = _options.CommentHandling,
        };

        _serializerOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            MaxDepth = _options.MaxDepth,
            AllowTrailingCommas = _options.AllowTrailingCommas,
            // JsonSerializerOptions.ReadCommentHandling only accepts Disallow or Skip; map Allow -> Skip while Utf8JsonReader uses Allow (WP04A-14).
            ReadCommentHandling = _options.CommentHandling == JsonCommentHandling.Allow
                ? JsonCommentHandling.Skip
                : _options.CommentHandling,
            PropertyNameCaseInsensitive = _options.PropertyNameCaseInsensitive,
        };
    }

    /// <inheritdoc />
    public string ParserId => "json.utf8";

    /// <inheritdoc />
    public IReadOnlyList<string> SupportedMediaTypes => MediaTypes;

    /// <inheritdoc />
    public bool CanParse(string? mediaType)
    {
        var normalized = MediaTypeHelper.Normalize(mediaType);
        if (normalized is null)
        {
            return false;
        }

        for (var i = 0; i < MediaTypes.Count; i++)
        {
            if (string.Equals(normalized, MediaTypes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return normalized.EndsWith("+json", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Synchronously validates and deserializes a single JSON value directly from UTF-8 bytes without string conversion
    /// or redundant double-parsing when serializer options already satisfy configured bounds (WP04A-14).
    /// </summary>
    public T? Read<T>(ReadOnlyMemory<byte> utf8Json, JsonTypeInfo<T>? typeInfo = null)
    {
        if (utf8Json.Length > _options.MaxPayloadBytes)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"JSON payload length ({utf8Json.Length} bytes) exceeds MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                "application/json");
        }

        var trimmed = StripUtf8Bom(utf8Json.Span);
        if (IsAllWhitespace(trimmed))
        {
            throw new ContentParseException(ParserId, "JSON payload is empty or whitespace.", "application/json");
        }

        // Single-pass path when STJ's options already enforce equal or stricter depth/comment/comma rules (WP04A-14).
        if (typeInfo is not null && !TypeInfoEnforcesAtLeastParserBounds(typeInfo.Options))
        {
            ValidateStrictSingleJsonDocument(trimmed, "application/json");
        }

        try
        {
            return typeInfo is not null
                ? JsonSerializer.Deserialize(trimmed, typeInfo)
                : JsonSerializer.Deserialize<T>(trimmed, _serializerOptions);
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(ParserId, $"Failed to deserialize UTF-8 JSON payload: {ex.Message}", "application/json", ex);
        }
    }

    /// <inheritdoc />
    public async ValueTask<T?> ReadAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        var maxBytes = (int)Math.Min(_options.MaxPayloadBytes, int.MaxValue);
        var initialCap = utf8Stream.CanSeek && utf8Stream.Length > 0
            ? (int)Math.Min(utf8Stream.Length, maxBytes)
            : Math.Min(16 * 1024, maxBytes);
        initialCap = Math.Max(initialCap, 1);

        var buffer = ArrayPool<byte>.Shared.Rent(initialCap);
        var total = 0;

        try
        {
            while (true)
            {
                if (total == maxBytes)
                {
                    var probe = new byte[1];
                    var extra = await utf8Stream.ReadAsync(probe.AsMemory(0, 1), ct).ConfigureAwait(false);
                    if (extra > 0)
                    {
                        throw new ContentParseException(
                            ParserId,
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"JSON stream exceeded MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                            "application/json");
                    }

                    break;
                }

                if (total == buffer.Length)
                {
                    var nextCap = (int)Math.Min((long)buffer.Length * 2, maxBytes);
                    var grown = ArrayPool<byte>.Shared.Rent(nextCap);
                    buffer.AsSpan(0, total).CopyTo(grown);
                    ArrayPool<byte>.Shared.Return(buffer);
                    buffer = grown;
                }

                var toRead = Math.Min(buffer.Length - total, maxBytes - total);
                var read = await utf8Stream.ReadAsync(buffer.AsMemory(total, toRead), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
            }

            return Read(buffer.AsMemory(0, total), typeInfo);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<T> ReadSequenceAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        // Peek past optional UTF-8 BOM and ASCII whitespace without buffering the entire stream.
        var prefix = new List<byte>(16);
        var single = new byte[1];
        byte firstSignificant = 0;

        while (true)
        {
            var read = await utf8Stream.ReadAsync(single.AsMemory(0, 1), ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            var b = single[0];
            prefix.Add(b);

            if (prefix.Count <= 3 &&
                ((prefix.Count == 1 && b == 0xEF) ||
                 (prefix.Count == 2 && prefix[0] == 0xEF && b == 0xBB) ||
                 (prefix.Count == 3 && prefix[0] == 0xEF && prefix[1] == 0xBB && b == 0xBF)))
            {
                continue;
            }

            if (IsJsonWhitespace(b))
            {
                if (prefix.Count > 4096)
                {
                    throw new ContentParseException(ParserId, "Excessive leading whitespace in JSON sequence stream.", "application/json");
                }

                continue;
            }

            // Skip leading JSON comments when comments are allowed so `/* comment */ [...]` routes to array streaming.
            if (b == (byte)'/' && _options.CommentHandling != JsonCommentHandling.Disallow)
            {
                var nextRead = await utf8Stream.ReadAsync(single.AsMemory(0, 1), ct).ConfigureAwait(false);
                if (nextRead == 0)
                {
                    firstSignificant = b;
                    break;
                }

                var nextByte = single[0];
                prefix.Add(nextByte);
                if (nextByte == (byte)'/')
                {
                    while (prefix.Count <= 4096 && await utf8Stream.ReadAsync(single.AsMemory(0, 1), ct).ConfigureAwait(false) > 0)
                    {
                        prefix.Add(single[0]);
                        if (single[0] == (byte)'\n')
                        {
                            break;
                        }
                    }

                    continue;
                }

                if (nextByte == (byte)'*')
                {
                    byte prev = 0;
                    while (prefix.Count <= 4096 && await utf8Stream.ReadAsync(single.AsMemory(0, 1), ct).ConfigureAwait(false) > 0)
                    {
                        var cur = single[0];
                        prefix.Add(cur);
                        if (prev == (byte)'*' && cur == (byte)'/')
                        {
                            break;
                        }

                        prev = cur;
                    }

                    continue;
                }
            }

            firstSignificant = b;
            break;
        }

        if (firstSignificant == 0)
        {
            throw new ContentParseException(ParserId, "JSON sequence stream is empty.", "application/json");
        }

        using var combined = new PrependedReadStream(prefix.ToArray(), utf8Stream);

        if (firstSignificant == (byte)'[')
        {
            await foreach (var item in ParseJsonArrayAsync(combined, typeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }
        }
        else
        {
            await foreach (var item in ParseNdjsonAsync(combined, typeInfo, ct).ConfigureAwait(false))
            {
                yield return item;
            }
        }
    }

    /// <summary>
    /// Streams newline-delimited JSON (NDJSON / JSONL) objects line-by-line directly from a UTF-8 stream
    /// without buffering the entire stream in memory.
    /// </summary>
    public async IAsyncEnumerable<T> ParseNdjsonAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        var maxLineBytes = (int)Math.Min(_options.MaxPayloadBytes, int.MaxValue);
        var readChunk = ArrayPool<byte>.Shared.Rent(8192);
        var lineBuffer = ArrayPool<byte>.Shared.Rent(Math.Min(4096, maxLineBytes));
        var lineLength = 0;
        var lineNumber = 0L;
        var totalStreamBytes = 0L;
        var isFirstLine = true;

        try
        {
            while (true)
            {
                var read = await utf8Stream.ReadAsync(readChunk.AsMemory(0, readChunk.Length), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                totalStreamBytes += read;
                if (_options.MaxStreamBytes.HasValue && totalStreamBytes > _options.MaxStreamBytes.Value)
                {
                    throw new ContentParseException(
                        ParserId,
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"NDJSON stream exceeded MaxStreamBytes ({_options.MaxStreamBytes.Value})."),
                        "application/x-ndjson");
                }

                var offset = 0;
                while (offset < read)
                {
                    var nlIndex = Array.IndexOf(readChunk, (byte)'\n', offset, read - offset);
                    var segmentLength = nlIndex >= 0 ? nlIndex - offset : read - offset;

                    if (segmentLength > 0)
                    {
                        if (lineLength + segmentLength > maxLineBytes)
                        {
                            throw new ContentParseException(
                                ParserId,
                                string.Create(
                                    CultureInfo.InvariantCulture,
                                    $"NDJSON line {lineNumber + 1} exceeded MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                                "application/x-ndjson");
                        }

                        if (lineLength + segmentLength > lineBuffer.Length)
                        {
                            var nextSize = (int)Math.Min(
                                Math.Max((long)lineBuffer.Length * 2, lineLength + segmentLength),
                                maxLineBytes);
                            var grown = ArrayPool<byte>.Shared.Rent(nextSize);
                            lineBuffer.AsSpan(0, lineLength).CopyTo(grown);
                            ArrayPool<byte>.Shared.Return(lineBuffer);
                            lineBuffer = grown;
                        }

                        readChunk.AsSpan(offset, segmentLength).CopyTo(lineBuffer.AsSpan(lineLength));
                        lineLength += segmentLength;
                    }

                    if (nlIndex >= 0)
                    {
                        lineNumber++;
                        ReadOnlySpan<byte> slice = lineBuffer.AsSpan(0, lineLength);
                        if (isFirstLine)
                        {
                            slice = StripUtf8Bom(slice);
                            isFirstLine = false;
                        }

                        if (!IsAllWhitespace(slice))
                        {
                            yield return DeserializeNdjsonLine(slice, lineNumber, typeInfo);
                        }

                        lineLength = 0;
                        offset = nlIndex + 1;
                    }
                    else
                    {
                        offset = read;
                    }
                }
            }

            if (lineLength > 0)
            {
                lineNumber++;
                ReadOnlySpan<byte> slice = lineBuffer.AsSpan(0, lineLength);
                if (isFirstLine)
                {
                    slice = StripUtf8Bom(slice);
                }

                if (!IsAllWhitespace(slice))
                {
                    yield return DeserializeNdjsonLine(slice, lineNumber, typeInfo);
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(readChunk);
            ArrayPool<byte>.Shared.Return(lineBuffer);
        }
    }

    /// <summary>
    /// Incrementally streams JSON array elements using <see cref="Utf8JsonReader"/> with <see cref="JsonReaderState"/>,
    /// enforcing exact per-element <see cref="JsonParserOptions.MaxPayloadBytes"/> and <see cref="JsonParserOptions.MaxDepth"/>
    /// even when a caller supplies a custom <see cref="JsonTypeInfo{T}"/> (WP04A-09).
    /// </summary>
    private async IAsyncEnumerable<T> ParseJsonArrayAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var maxElementBytes = (int)Math.Min(_options.MaxPayloadBytes, int.MaxValue - 4096);
        var maxWorkingBufferBytes = maxElementBytes + 4096;
        using var bufferHolder = new PooledBufferHolder(Math.Min(16 * 1024, maxWorkingBufferBytes));
        var buffered = 0;
        var isFinalBlock = false;
        var totalStreamBytes = 0L;
        var strippedBom = false;

        // Fill initial chunk & open root StartArray.
        var state = new JsonReaderState(_readerOptions);
        var opened = false;

        while (!opened)
        {
            if (buffered == 0 && !isFinalBlock)
            {
                (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                    utf8Stream,
                    bufferHolder,
                    buffered,
                    maxWorkingBufferBytes,
                    totalStreamBytes,
                    ct).ConfigureAwait(false);

                var buf = bufferHolder.Buffer;
                if (!strippedBom && buffered >= 3 && buf[0] == 0xEF && buf[1] == 0xBB && buf[2] == 0xBF)
                {
                    buf.AsSpan(3, buffered - 3).CopyTo(buf);
                    buffered -= 3;
                }

                strippedBom = true;
            }

            var openResult = TryConsumeStartArray(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock, state);
            if (openResult.Kind == ScanKind.NeedMoreBytes)
            {
                if (isFinalBlock)
                {
                    throw new ContentParseException(ParserId, "Unexpected end of JSON array stream.", "application/json");
                }

                (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                    utf8Stream,
                    bufferHolder,
                    buffered,
                    maxWorkingBufferBytes,
                    totalStreamBytes,
                    ct).ConfigureAwait(false);
                continue;
            }

            state = openResult.NextState;
            ConsumePrefix(bufferHolder.Buffer, ref buffered, openResult.Consumed);
            opened = true;
        }

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            var scan = TryScanNextArrayElement(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock, state, maxElementBytes);
            if (scan.Kind == ScanKind.NeedMoreBytes)
            {
                if (isFinalBlock)
                {
                    throw new ContentParseException(ParserId, "Truncated JSON array stream.", "application/json");
                }

                // Discard leading ASCII whitespace before checking buffer growth so tiny elements never trip cap.
                var leadTrim = CountLeadingSeparators(bufferHolder.Buffer.AsSpan(0, buffered));
                if (leadTrim > 0 && scan.ElementStart == 0)
                {
                    var wsOnly = CountLeadingWhitespace(bufferHolder.Buffer.AsSpan(0, buffered));
                    if (wsOnly > 0)
                    {
                        ConsumePrefix(bufferHolder.Buffer, ref buffered, wsOnly);
                    }
                }

                if (buffered > maxElementBytes)
                {
                    throw new ContentParseException(
                        ParserId,
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"JSON array element exceeded MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                        "application/json");
                }

                (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                    utf8Stream,
                    bufferHolder,
                    buffered,
                    maxWorkingBufferBytes,
                    totalStreamBytes,
                    ct).ConfigureAwait(false);
                continue;
            }

            if (scan.Kind == ScanKind.EndOfArray)
            {
                state = scan.NextState;
                ConsumePrefix(bufferHolder.Buffer, ref buffered, scan.Consumed);

                // Verify no trailing non-comment garbage remains in the stream.
                while (!isFinalBlock)
                {
                    (buffered, isFinalBlock, totalStreamBytes) = await ReadMoreAsync(
                        utf8Stream,
                        bufferHolder,
                        buffered,
                        maxWorkingBufferBytes,
                        totalStreamBytes,
                        ct).ConfigureAwait(false);

                    if (buffered > 0)
                    {
                        ValidateTrailingAfterArrayEnd(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock, ref state, out var trailingConsumed);
                        ConsumePrefix(bufferHolder.Buffer, ref buffered, trailingConsumed);
                    }
                }

                if (buffered > 0)
                {
                    ValidateTrailingAfterArrayEnd(bufferHolder.Buffer.AsSpan(0, buffered), isFinalBlock: true, ref state, out _);
                }

                yield break;
            }

            // ElementFound: enforce exact per-element byte limit and deserialize single element.
            if (scan.ElementLength > maxElementBytes)
            {
                throw new ContentParseException(
                    ParserId,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"JSON array element size ({scan.ElementLength} bytes) exceeded MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                    "application/json");
            }

            var item = DeserializeArrayElement(bufferHolder.Buffer.AsSpan(scan.ElementStart, scan.ElementLength), typeInfo);
            state = scan.NextState;
            ConsumePrefix(bufferHolder.Buffer, ref buffered, scan.Consumed);
            yield return item;
        }
    }

    private async ValueTask<(int Buffered, bool IsFinal, long TotalRead)> ReadMoreAsync(
        Stream stream,
        PooledBufferHolder bufferHolder,
        int buffered,
        int maxBufferBytes,
        long totalStreamBytes,
        CancellationToken ct)
    {
        if (buffered == bufferHolder.Buffer.Length)
        {
            if (bufferHolder.Buffer.Length >= maxBufferBytes)
            {
                throw new ContentParseException(
                    ParserId,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"JSON array element exceeded MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                    "application/json");
            }

            var nextSize = (int)Math.Min((long)bufferHolder.Buffer.Length * 2, maxBufferBytes);
            bufferHolder.Grow(nextSize, buffered);
        }

        var activeBuffer = bufferHolder.Buffer;
        var read = await stream.ReadAsync(activeBuffer.AsMemory(buffered, activeBuffer.Length - buffered), ct).ConfigureAwait(false);
        if (read == 0)
        {
            return (buffered, IsFinal: true, totalStreamBytes);
        }

        totalStreamBytes += read;
        if (_options.MaxStreamBytes.HasValue && totalStreamBytes > _options.MaxStreamBytes.Value)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"JSON array stream exceeded MaxStreamBytes ({_options.MaxStreamBytes.Value})."),
                "application/json");
        }

        return (buffered + read, IsFinal: false, totalStreamBytes);
    }

    private ArrayScanOutcome TryConsumeStartArray(ReadOnlySpan<byte> span, bool isFinalBlock, JsonReaderState state)
    {
        try
        {
            var reader = new Utf8JsonReader(span, isFinalBlock, state);
            while (true)
            {
                if (!reader.Read())
                {
                    return new ArrayScanOutcome(ScanKind.NeedMoreBytes, 0, 0, 0, state);
                }

                if (reader.TokenType == JsonTokenType.Comment)
                {
                    continue;
                }

                if (reader.TokenType != JsonTokenType.StartArray)
                {
                    throw new ContentParseException(
                        ParserId,
                        $"Expected JSON array start token '[' but found '{reader.TokenType}'.",
                        "application/json");
                }

                return new ArrayScanOutcome(ScanKind.ElementFound, 0, 0, (int)reader.BytesConsumed, reader.CurrentState);
            }
        }
        catch (ContentParseException)
        {
            throw;
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(ParserId, $"Malformed JSON array stream: {ex.Message}", "application/json", ex);
        }
    }

    private ArrayScanOutcome TryScanNextArrayElement(
        ReadOnlySpan<byte> span,
        bool isFinalBlock,
        JsonReaderState state,
        int maxElementBytes)
    {
        try
        {
            var reader = new Utf8JsonReader(span, isFinalBlock, state);
            while (true)
            {
                if (!reader.Read())
                {
                    return new ArrayScanOutcome(ScanKind.NeedMoreBytes, 0, 0, 0, state);
                }

                if (reader.TokenType != JsonTokenType.Comment)
                {
                    break;
                }
            }

            if (reader.TokenType == JsonTokenType.EndArray)
            {
                return new ArrayScanOutcome(ScanKind.EndOfArray, 0, 0, (int)reader.BytesConsumed, reader.CurrentState);
            }

            var elemStart = (int)reader.TokenStartIndex;

            if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
            {
                // Traverse tokens explicitly with _readerOptions so MaxDepth is strictly enforced on EVERY nested level.
                var elementDepth = reader.CurrentDepth;
                while (true)
                {
                    if (!reader.Read())
                    {
                        if (span.Length - elemStart > maxElementBytes)
                        {
                            throw new ContentParseException(
                                ParserId,
                                string.Create(
                                    CultureInfo.InvariantCulture,
                                    $"JSON array element exceeded MaxPayloadBytes ({_options.MaxPayloadBytes})."),
                                "application/json");
                        }

                        return new ArrayScanOutcome(ScanKind.NeedMoreBytes, elemStart, 0, 0, state);
                    }

                    if (reader.CurrentDepth == elementDepth &&
                        reader.TokenType is JsonTokenType.EndObject or JsonTokenType.EndArray)
                    {
                        break;
                    }
                }
            }

            var consumed = (int)reader.BytesConsumed;
            var elemLength = consumed - elemStart;
            return new ArrayScanOutcome(ScanKind.ElementFound, elemStart, elemLength, consumed, reader.CurrentState);
        }
        catch (ContentParseException)
        {
            throw;
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(ParserId, $"Malformed JSON array stream or depth exceeded: {ex.Message}", "application/json", ex);
        }
    }

    private void ValidateTrailingAfterArrayEnd(
        ReadOnlySpan<byte> span,
        bool isFinalBlock,
        ref JsonReaderState state,
        out int consumed)
    {
        try
        {
            var reader = new Utf8JsonReader(span, isFinalBlock, state);
            while (reader.Read())
            {
                if (reader.TokenType != JsonTokenType.Comment)
                {
                    throw new ContentParseException(
                        ParserId,
                        $"Unexpected trailing JSON token '{reader.TokenType}' after array end.",
                        "application/json");
                }
            }

            state = reader.CurrentState;
            consumed = (int)reader.BytesConsumed;
        }
        catch (ContentParseException)
        {
            throw;
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(ParserId, $"Invalid trailing content after JSON array: {ex.Message}", "application/json", ex);
        }
    }

    private T DeserializeArrayElement<T>(ReadOnlySpan<byte> elementSpan, JsonTypeInfo<T>? typeInfo)
    {
        try
        {
            var item = typeInfo is not null
                ? JsonSerializer.Deserialize(elementSpan, typeInfo)
                : JsonSerializer.Deserialize<T>(elementSpan, _serializerOptions);

            if (item is null)
            {
                throw new ContentParseException(
                    ParserId,
                    "Encountered null element inside typed JSON array stream.",
                    "application/json");
            }

            return item;
        }
        catch (ContentParseException)
        {
            throw;
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(ParserId, $"Failed to deserialize JSON array element: {ex.Message}", "application/json", ex);
        }
    }

    private T DeserializeNdjsonLine<T>(ReadOnlySpan<byte> utf8Line, long lineNumber, JsonTypeInfo<T>? typeInfo)
    {
        try
        {
            if (typeInfo is not null && !TypeInfoEnforcesAtLeastParserBounds(typeInfo.Options))
            {
                ValidateStrictSingleJsonDocument(utf8Line, "application/x-ndjson");
            }

            var item = typeInfo is not null
                ? JsonSerializer.Deserialize(utf8Line, typeInfo)
                : JsonSerializer.Deserialize<T>(utf8Line, _serializerOptions);

            if (item is null)
            {
                throw new ContentParseException(
                    ParserId,
                    string.Create(CultureInfo.InvariantCulture, $"NDJSON line {lineNumber} deserialized to null."),
                    "application/x-ndjson");
            }

            return item;
        }
        catch (ContentParseException)
        {
            throw;
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(
                ParserId,
                string.Create(CultureInfo.InvariantCulture, $"Malformed NDJSON at line {lineNumber}: {ex.Message}"),
                "application/x-ndjson",
                ex);
        }
    }

    private bool TypeInfoEnforcesAtLeastParserBounds(JsonSerializerOptions typeInfoOptions)
    {
        // In System.Text.Json, MaxDepth == 0 means default depth 64.
        var effectiveDepth = typeInfoOptions.MaxDepth == 0 ? 64 : typeInfoOptions.MaxDepth;
        if (effectiveDepth > _options.MaxDepth)
        {
            return false;
        }

        if (typeInfoOptions.AllowTrailingCommas && !_options.AllowTrailingCommas)
        {
            return false;
        }

        if (typeInfoOptions.ReadCommentHandling != _options.CommentHandling &&
            _options.CommentHandling == JsonCommentHandling.Disallow)
        {
            return false;
        }

        return true;
    }

    private void ValidateStrictSingleJsonDocument(ReadOnlySpan<byte> utf8, string mediaType)
    {
        if (IsAllWhitespace(utf8))
        {
            throw new ContentParseException(ParserId, "JSON payload is empty or whitespace.", mediaType);
        }

        try
        {
            var reader = new Utf8JsonReader(utf8, _readerOptions);

            // Skip any leading comments when JsonCommentHandling.Allow is enabled (WP04A-14).
            var hasRoot = false;
            while (reader.Read())
            {
                if (reader.TokenType != JsonTokenType.Comment)
                {
                    hasRoot = true;
                    break;
                }
            }

            if (!hasRoot)
            {
                throw new ContentParseException(ParserId, "JSON payload contains no value tokens.", mediaType);
            }

            if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
            {
                var startDepth = reader.CurrentDepth;
                while (reader.Read())
                {
                    if (reader.CurrentDepth == startDepth &&
                        reader.TokenType is JsonTokenType.EndObject or JsonTokenType.EndArray)
                    {
                        break;
                    }
                }
            }

            // Skip any trailing comments when JsonCommentHandling.Allow is enabled; reject any real trailing tokens.
            while (reader.Read())
            {
                if (reader.TokenType != JsonTokenType.Comment)
                {
                    throw new ContentParseException(
                        ParserId,
                        $"Unexpected trailing JSON token '{reader.TokenType}' after root value.",
                        mediaType);
                }
            }
        }
        catch (ContentParseException)
        {
            throw;
        }
        catch (JsonException ex)
        {
            throw new ContentParseException(ParserId, $"Invalid UTF-8 JSON syntax or nesting depth: {ex.Message}", mediaType, ex);
        }
    }

    private static void ConsumePrefix(byte[] buffer, ref int buffered, int consumed)
    {
        if (consumed <= 0)
        {
            return;
        }

        var remaining = buffered - consumed;
        if (remaining > 0)
        {
            buffer.AsSpan(consumed, remaining).CopyTo(buffer);
        }

        buffered = remaining;
    }

    private static int CountLeadingWhitespace(ReadOnlySpan<byte> span)
    {
        var i = 0;
        while (i < span.Length && IsJsonWhitespace(span[i]))
        {
            i++;
        }

        return i;
    }

    private static int CountLeadingSeparators(ReadOnlySpan<byte> span)
    {
        var i = 0;
        while (i < span.Length && (IsJsonWhitespace(span[i]) || span[i] == (byte)','))
        {
            i++;
        }

        return i;
    }

    private static ReadOnlySpan<byte> StripUtf8Bom(ReadOnlySpan<byte> span) =>
        span.Length >= 3 && span[0] == 0xEF && span[1] == 0xBB && span[2] == 0xBF
            ? span[3..]
            : span;

    private static bool IsJsonWhitespace(byte b) =>
        b is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n';

    private static bool IsAllWhitespace(ReadOnlySpan<byte> span)
    {
        for (var i = 0; i < span.Length; i++)
        {
            if (!IsJsonWhitespace(span[i]))
            {
                return false;
            }
        }

        return true;
    }

    private enum ScanKind
    {
        NeedMoreBytes = 0,
        ElementFound = 1,
        EndOfArray = 2,
    }

    private readonly record struct ArrayScanOutcome(
        ScanKind Kind,
        int ElementStart,
        int ElementLength,
        int Consumed,
        JsonReaderState NextState);

    /// <summary>
    /// Single-owner holder for a pooled sliding buffer so asynchronous buffer growth atomically swaps
    /// ownership prior to returning the old array, guaranteeing zero double-returns on exceptions (WP04A-19).
    /// </summary>
    private sealed class PooledBufferHolder : IDisposable
    {
        private byte[]? _buffer;

        public PooledBufferHolder(int initialMinimumLength)
        {
            _buffer = ArrayPool<byte>.Shared.Rent(initialMinimumLength);
        }

        public byte[] Buffer => _buffer ?? throw new ObjectDisposedException(nameof(PooledBufferHolder));

        public void Grow(int nextMinimumLength, int validBytesToPreserve)
        {
            var current = Buffer;
            var grown = ArrayPool<byte>.Shared.Rent(nextMinimumLength);
            if (validBytesToPreserve > 0)
            {
                current.AsSpan(0, validBytesToPreserve).CopyTo(grown);
            }

            _buffer = grown;
            ArrayPool<byte>.Shared.Return(current);
        }

        public void Dispose()
        {
            var current = Interlocked.Exchange(ref _buffer, null);
            if (current is not null)
            {
                ArrayPool<byte>.Shared.Return(current);
            }
        }
    }

    private sealed class PrependedReadStream(byte[] prefix, Stream tail) : Stream
    {
        private int _prefixOffset;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) =>
            Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            var remaining = prefix.Length - _prefixOffset;
            if (remaining > 0)
            {
                var toCopy = Math.Min(remaining, buffer.Length);
                prefix.AsSpan(_prefixOffset, toCopy).CopyTo(buffer);
                _prefixOffset += toCopy;
                return toCopy;
            }

            return tail.Read(buffer);
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var remaining = prefix.Length - _prefixOffset;
            if (remaining > 0)
            {
                var toCopy = Math.Min(remaining, buffer.Length);
                prefix.AsSpan(_prefixOffset, toCopy).CopyTo(buffer.Span);
                _prefixOffset += toCopy;
                return ValueTask.FromResult(toCopy);
            }

            return tail.ReadAsync(buffer, cancellationToken);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}

internal sealed class BoundedParserReadStream(Stream inner, long maxBytes, string parserId, string mediaType) : Stream
{
    private long _totalRead;

    public override bool CanRead => inner.CanRead;

    public override bool CanSeek => false;

    public override bool CanWrite => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        var read = inner.Read(buffer, offset, count);
        Account(read);
        return read;
    }

    public override int Read(Span<byte> buffer)
    {
        var read = inner.Read(buffer);
        Account(read);
        return read;
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var read = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        Account(read);
        return read;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    private void Account(int newlyRead)
    {
        if (newlyRead <= 0)
        {
            return;
        }

        _totalRead += newlyRead;
        if (_totalRead > maxBytes)
        {
            throw new ContentParseException(
                parserId,
                string.Create(CultureInfo.InvariantCulture, $"Input stream exceeded maximum size limit ({maxBytes} bytes)."),
                mediaType);
        }
    }
}

internal static class MediaTypeHelper
{
    public static string? Normalize(string? mediaType)
    {
        if (string.IsNullOrWhiteSpace(mediaType))
        {
            return null;
        }

        var span = mediaType.AsSpan().Trim();
        var semicolon = span.IndexOf(';');
        if (semicolon >= 0)
        {
            span = span[..semicolon].Trim();
        }

        return span.IsEmpty ? null : span.ToString();
    }
}
