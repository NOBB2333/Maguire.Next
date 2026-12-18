using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using Crawler.Abstractions.Ports;
using CsvHelper;

namespace Crawler.Parsing;

/// <summary>
/// Configuration for <see cref="CsvStreamContentParser"/>.
/// </summary>
public sealed class CsvParserOptions
{
    /// <summary>Gets the ASCII field delimiter character (default <c>','</c>).</summary>
    public char Delimiter { get; init; } = ',';

    /// <summary>Gets a value indicating whether the CSV stream starts with a header record (default true).</summary>
    public bool HasHeaderRecord { get; init; } = true;

    /// <summary>Gets the culture used for typed CSV field conversion (default <see cref="CultureInfo.InvariantCulture"/>).</summary>
    public CultureInfo Culture { get; init; } = CultureInfo.InvariantCulture;

    /// <summary>Gets the maximum permitted stream size in bytes (default 64 MiB).</summary>
    public long MaxStreamBytes { get; init; } = 64 * 1024 * 1024;

    /// <summary>Gets the maximum permitted byte size for a single CSV record (default 4 MiB; guards against unclosed quotes).</summary>
    public int MaxRecordBytes { get; init; } = 4 * 1024 * 1024;

    /// <summary>Gets the maximum permitted columns per row (default 1024).</summary>
    public int MaxFieldCount { get; init; } = 1024;

    /// <summary>Gets a value indicating whether whitespace around unquoted fields should be trimmed (default false).</summary>
    public bool TrimFields { get; init; }

    /// <summary>Validates all configured options.</summary>
    public void Validate()
    {
        if (Delimiter > 0x7F || Delimiter is '\r' or '\n' or '\0')
        {
            throw new ArgumentOutOfRangeException(nameof(Delimiter), Delimiter, "Delimiter must be a valid non-newline ASCII character.");
        }

        ArgumentNullException.ThrowIfNull(Culture);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxStreamBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxRecordBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxFieldCount);
    }
}

/// <summary>
/// Streaming UTF-8 CSV parser backed by <see cref="CsvHelper"/> v34 (TECHNICAL-SPEC.md §10.2).
/// Streams rows, header-keyed dictionaries, and strongly typed records directly from UTF-8 bytes
/// across quoted fields, escaped quotes, and embedded newlines without buffering entire files.
/// </summary>
public sealed class CsvStreamContentParser : ICsvStreamParser
{
    private static readonly IReadOnlyList<string> MediaTypes = Array.AsReadOnly(
    [
        "text/csv",
        "application/csv",
        "text/tab-separated-values",
    ]);

    private static readonly ConcurrentDictionary<Type, CachedTypeBinder> TypeBinders = new();

    private readonly CsvParserOptions _defaultOptions;

    /// <summary>Initializes a <see cref="CsvStreamContentParser"/>.</summary>
    public CsvStreamContentParser(CsvParserOptions? defaultOptions = null)
    {
        _defaultOptions = defaultOptions ?? new CsvParserOptions();
        _defaultOptions.Validate();
    }

    /// <inheritdoc />
    public string ParserId => "csv.stream";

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

        return false;
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<IReadOnlyList<string>> ReadRowsAsync(
        Stream utf8Stream,
        bool hasHeader = true,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        var effectiveOptions = new CsvParserOptions
        {
            Delimiter = _defaultOptions.Delimiter,
            HasHeaderRecord = hasHeader,
            Culture = _defaultOptions.Culture,
            MaxStreamBytes = _defaultOptions.MaxStreamBytes,
            MaxRecordBytes = _defaultOptions.MaxRecordBytes,
            MaxFieldCount = _defaultOptions.MaxFieldCount,
            TrimFields = _defaultOptions.TrimFields,
        };

        using var bounded = new BoundedParserReadStream(utf8Stream, effectiveOptions.MaxStreamBytes, ParserId, "text/csv");
        await using var csv = CsvReader.Create(bounded, CreateReaderOptions(effectiveOptions), leaveOpen: true);

        if (hasHeader)
        {
            try
            {
                await csv.ReadHeaderAsync(ct).ConfigureAwait(false);
            }
            catch (CsvFormatException ex)
            {
                throw new ContentParseException(ParserId, $"Failed to read CSV header: {ex.Message}", "text/csv", ex);
            }

            EnforceFieldCount(csv.Headers.Count, effectiveOptions.MaxFieldCount, isHeader: true);
        }

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            bool moved;
            try
            {
                moved = await csv.ReadAsync(ct).ConfigureAwait(false);
            }
            catch (CsvFormatException ex)
            {
                throw new ContentParseException(ParserId, $"Malformed CSV row at record {ex.RecordNumber}: {ex.Message}", "text/csv", ex);
            }

            if (!moved)
            {
                break;
            }

            var fieldCount = csv.FieldCount;
            EnforceFieldCount(fieldCount, effectiveOptions.MaxFieldCount, isHeader: false);

            var row = new string[fieldCount];
            for (var i = 0; i < fieldCount; i++)
            {
                row[i] = csv.GetString(i);
            }

            yield return Array.AsReadOnly(row);
        }
    }

    /// <summary>
    /// Streams CSV records mapped by header column names as immutable <see cref="IReadOnlyDictionary{TKey, TValue}"/> instances.
    /// </summary>
    public async IAsyncEnumerable<IReadOnlyDictionary<string, string>> ReadRecordsAsDictionariesAsync(
        Stream utf8Stream,
        CsvParserOptions? options = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        var effectiveOptions = options ?? _defaultOptions;
        effectiveOptions.Validate();

        using var bounded = new BoundedParserReadStream(utf8Stream, effectiveOptions.MaxStreamBytes, ParserId, "text/csv");
        await using var csv = CsvReader.Create(bounded, CreateReaderOptions(effectiveOptions), leaveOpen: true);

        IReadOnlyList<string>? headers = null;
        if (effectiveOptions.HasHeaderRecord)
        {
            try
            {
                await csv.ReadHeaderAsync(ct).ConfigureAwait(false);
                headers = csv.Headers;
            }
            catch (CsvFormatException ex)
            {
                throw new ContentParseException(ParserId, $"Failed to read CSV header: {ex.Message}", "text/csv", ex);
            }

            if (headers.Count == 0)
            {
                yield break;
            }

            EnforceFieldCount(headers.Count, effectiveOptions.MaxFieldCount, isHeader: true);
        }

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            bool moved;
            try
            {
                moved = await csv.ReadAsync(ct).ConfigureAwait(false);
            }
            catch (CsvFormatException ex)
            {
                throw new ContentParseException(ParserId, $"Malformed CSV record {ex.RecordNumber}: {ex.Message}", "text/csv", ex);
            }

            if (!moved)
            {
                break;
            }

            var fieldCount = csv.FieldCount;
            EnforceFieldCount(fieldCount, effectiveOptions.MaxFieldCount, isHeader: false);

            var map = new Dictionary<string, string>(fieldCount, StringComparer.OrdinalIgnoreCase);
            for (var i = 0; i < fieldCount; i++)
            {
                var key = headers is not null && i < headers.Count && !string.IsNullOrWhiteSpace(headers[i])
                    ? headers[i].Trim()
                    : string.Create(CultureInfo.InvariantCulture, $"Column{i}");
                map[key] = csv.GetString(i);
            }

            yield return new ReadOnlyDictionary<string, string>(map);
        }
    }

    /// <summary>
    /// Streams strongly typed CSV records using an explicit caller-supplied projection delegate (zero reflection).
    /// </summary>
    public async IAsyncEnumerable<T> ReadRecordsAsync<T>(
        Stream utf8Stream,
        Func<IReadOnlyDictionary<string, string>, T> projector,
        CsvParserOptions? options = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(projector);

        await foreach (var record in ReadRecordsAsDictionariesAsync(utf8Stream, options, ct).ConfigureAwait(false))
        {
            yield return projector(record);
        }
    }

    /// <summary>
    /// Streams strongly typed CSV records via <see cref="CsvHelper"/> source-generated mappers when available,
    /// or cached header-to-property/record binding for plain DTO types that do not reference <c>CsvHelper</c> attributes.
    /// </summary>
    public async IAsyncEnumerable<T> ReadRecordsAsync<T>(
        Stream utf8Stream,
        CsvParserOptions? options = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);
        ct.ThrowIfCancellationRequested();

        var effectiveOptions = options ?? _defaultOptions;
        effectiveOptions.Validate();

        if (CsvRecordMapper.TryGetMembers<T>(out _))
        {
            using var bounded = new BoundedParserReadStream(utf8Stream, effectiveOptions.MaxStreamBytes, ParserId, "text/csv");
            await using var csv = CsvReader.Create(bounded, CreateReaderOptions(effectiveOptions), leaveOpen: true);

            if (effectiveOptions.HasHeaderRecord)
            {
                try
                {
                    await csv.ReadHeaderAsync(ct).ConfigureAwait(false);
                }
                catch (CsvFormatException ex)
                {
                    throw new ContentParseException(ParserId, $"Failed to read CSV header: {ex.Message}", "text/csv", ex);
                }

                EnforceFieldCount(csv.Headers.Count, effectiveOptions.MaxFieldCount, isHeader: true);
            }

            await using var enumerator = csv.GetRecordsAsync<T>(ct).GetAsyncEnumerator(ct);
            while (true)
            {
                bool moved;
                try
                {
                    moved = await enumerator.MoveNextAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is CsvFormatException or FormatException or OverflowException or InvalidOperationException)
                {
                    throw new ContentParseException(ParserId, $"Malformed typed CSV record: {ex.Message}", "text/csv", ex);
                }

                if (!moved)
                {
                    break;
                }

                EnforceFieldCount(csv.FieldCount, effectiveOptions.MaxFieldCount, isHeader: false);
                yield return enumerator.Current;
            }

            yield break;
        }

        var binder = TypeBinders.GetOrAdd(typeof(T), static type => CachedTypeBinder.Create(type));
        await foreach (var dict in ReadRecordsAsDictionariesAsync(utf8Stream, effectiveOptions, ct).ConfigureAwait(false))
        {
            yield return (T)binder.Bind(dict, effectiveOptions.Culture, ParserId);
        }
    }

    private void EnforceFieldCount(int count, int maxFieldCount, bool isHeader)
    {
        if (count > maxFieldCount)
        {
            var kind = isHeader ? "CSV header column count" : "CSV column count";
            throw new ContentParseException(
                ParserId,
                string.Create(CultureInfo.InvariantCulture, $"{kind} ({count}) exceeded MaxFieldCount ({maxFieldCount})."),
                "text/csv");
        }
    }

    private static CsvReaderOptions CreateReaderOptions(CsvParserOptions options) => new()
    {
        Separator = options.Delimiter,
        HasHeader = options.HasHeaderRecord,
        AllowLineBreaksInQuotes = true,
        TrimWhitespace = options.TrimFields,
        MaxRecordSize = options.MaxRecordBytes,
        MalformedData = CsvMalformedDataHandling.Throw,
        IncludeValuesInExceptions = false,
        FormatProvider = options.Culture,
        Encoding = Encoding.UTF8,
        NormalizeHeaderName = static h => h.Trim(),
    };

    private sealed class CachedTypeBinder
    {
        private readonly ConstructorInfo? _parameterlessCtor;
        private readonly PropertyInfo[] _writableProperties;
        private readonly ConstructorInfo? _primaryCtor;
        private readonly ParameterInfo[] _primaryParams;

        private CachedTypeBinder(
            ConstructorInfo? parameterlessCtor,
            PropertyInfo[] writableProperties,
            ConstructorInfo? primaryCtor,
            ParameterInfo[] primaryParams)
        {
            _parameterlessCtor = parameterlessCtor;
            _writableProperties = writableProperties;
            _primaryCtor = primaryCtor;
            _primaryParams = primaryParams;
        }

        public static CachedTypeBinder Create(Type type)
        {
            var parameterless = type.GetConstructor(Type.EmptyTypes);
            var props = type
                .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(static p => p.CanWrite && p.GetIndexParameters().Length == 0)
                .ToArray();

            ConstructorInfo? primaryCtor = null;
            ParameterInfo[] primaryParams = [];

            if (parameterless is null)
            {
                var ctors = type.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
                if (ctors.Length > 0)
                {
                    primaryCtor = ctors.OrderByDescending(static c => c.GetParameters().Length).First();
                    primaryParams = primaryCtor.GetParameters();
                }
            }

            return new CachedTypeBinder(parameterless, props, primaryCtor, primaryParams);
        }

        public object Bind(IReadOnlyDictionary<string, string> record, CultureInfo culture, string parserId)
        {
            try
            {
                if (_parameterlessCtor is not null)
                {
                    var instance = _parameterlessCtor.Invoke(null);
                    for (var i = 0; i < _writableProperties.Length; i++)
                    {
                        var prop = _writableProperties[i];
                        if (record.TryGetValue(prop.Name, out var raw))
                        {
                            var converted = ConvertField(raw, prop.PropertyType, prop.Name, culture, parserId);
                            prop.SetValue(instance, converted);
                        }
                    }

                    return instance;
                }

                if (_primaryCtor is not null)
                {
                    var args = new object?[_primaryParams.Length];
                    for (var i = 0; i < _primaryParams.Length; i++)
                    {
                        var param = _primaryParams[i];
                        var name = param.Name ?? string.Create(CultureInfo.InvariantCulture, $"Column{i}");
                        if (record.TryGetValue(name, out var raw))
                        {
                            args[i] = ConvertField(raw, param.ParameterType, name, culture, parserId);
                        }
                        else if (param.HasDefaultValue)
                        {
                            args[i] = param.DefaultValue;
                        }
                        else
                        {
                            throw new ContentParseException(
                                parserId,
                                $"Required CSV column '{name}' was missing when constructing '{_primaryCtor.DeclaringType?.Name}'.",
                                "text/csv");
                        }
                    }

                    return _primaryCtor.Invoke(args);
                }

                throw new ContentParseException(
                    parserId,
                    "Type has no public constructor usable for CSV binding.",
                    "text/csv");
            }
            catch (ContentParseException)
            {
                throw;
            }
            catch (TargetInvocationException ex)
            {
                throw new ContentParseException(
                    parserId,
                    $"CSV record construction failed: {ex.InnerException?.Message ?? ex.Message}",
                    "text/csv",
                    ex.InnerException ?? ex);
            }
        }

        private static object? ConvertField(
            string raw,
            Type targetType,
            string fieldName,
            CultureInfo culture,
            string parserId)
        {
            if (targetType == typeof(string))
            {
                return raw;
            }

            var underlying = Nullable.GetUnderlyingType(targetType);
            if (underlying is not null && string.IsNullOrWhiteSpace(raw))
            {
                return null;
            }

            var effectiveType = underlying ?? targetType;

            try
            {
                if (effectiveType.IsEnum)
                {
                    return Enum.Parse(effectiveType, raw, ignoreCase: true);
                }

                if (effectiveType == typeof(Guid))
                {
                    return Guid.Parse(raw, culture);
                }

                if (effectiveType == typeof(DateTimeOffset))
                {
                    return DateTimeOffset.Parse(raw, culture, DateTimeStyles.RoundtripKind);
                }

                if (effectiveType == typeof(DateTime))
                {
                    return DateTime.Parse(raw, culture, DateTimeStyles.RoundtripKind);
                }

                if (effectiveType == typeof(TimeSpan))
                {
                    return TimeSpan.Parse(raw, culture);
                }

                if (effectiveType == typeof(Uri))
                {
                    return new Uri(raw, UriKind.RelativeOrAbsolute);
                }

                return Convert.ChangeType(raw, effectiveType, culture);
            }
            catch (Exception ex) when (ex is FormatException or InvalidCastException or OverflowException or ArgumentException or UriFormatException)
            {
                // Intentionally omit raw field value from exception text to avoid leaking sensitive payloads (WP04A-15).
                throw new ContentParseException(
                    parserId,
                    $"Failed to convert CSV column '{fieldName}' to '{effectiveType.Name}'.",
                    "text/csv",
                    ex);
            }
        }
    }
}
