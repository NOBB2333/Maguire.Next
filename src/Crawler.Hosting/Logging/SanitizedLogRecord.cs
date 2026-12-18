using System.Globalization;
using System.Text;
using Crawler.Runtime.Observability;
using Serilog.Events;
using Serilog.Parsing;

namespace Crawler.Hosting.Logging;

/// <summary>
/// Immutable pure-BCL sanitized log record queued across the async logging boundary (Design 11 §3–§4).
/// Contains ONLY primitive strings and value types — NEVER retains plugin types, DTOs, responses, or raw <see cref="Exception"/> objects,
/// guaranteeing unload safety for dynamic plugin <c>AssemblyLoadContext</c>s.
/// </summary>
public readonly record struct SanitizedLogRecord(
    DateTimeOffset TimestampUtc,
    LogEventLevel Level,
    string RenderedMessage,
    string? SanitizedExceptionSummary,
    IReadOnlyList<KeyValuePair<string, string>> Properties,
    int AccountedUtf8Bytes,
    bool WasTruncated)
{
    private const string TruncationMarker = "...[TRUNCATED]";
    private const int MaxPropertyCount = 32;
    private const int MaxStructureDepth = 4;
    private const int MaxCollectionElements = 32;
    private const int MaxFlattenedValueChars = 1024;

    private static readonly MessageTemplate RenderedMessageTemplate =
        new MessageTemplateParser().Parse("{Message}");

    /// <summary>
    /// Synchronously flattens, redacts, and byte-caps a <see cref="LogEvent"/> on the caller thread
    /// so no plugin references or unredacted secrets ever enter the async log queue.
    /// </summary>
    public static SanitizedLogRecord FromLogEvent(LogEvent logEvent, int maxEventBytes)
    {
        ArgumentNullException.ThrowIfNull(logEvent);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxEventBytes);

        var remainingBudget = maxEventBytes;
        var wasTruncated = false;

        // 1. Render template while redacting sensitive property placeholders and nested structured objects BEFORE substitution (WP04B-03).
        var rawMessage = RenderMessageWithRedactedProperties(logEvent);
        var sanitizedMessage = SensitiveDataRedactor.SanitizeInlineText(rawMessage, maxLength: Math.Max(64, maxEventBytes));

        var messageBudget = logEvent.Exception is not null || logEvent.Properties.Count > 0
            ? Math.Max(Math.Min(remainingBudget, Math.Max(32, maxEventBytes / 2)), Math.Min(remainingBudget, 128))
            : remainingBudget;
        if (Encoding.UTF8.GetByteCount(sanitizedMessage) > messageBudget)
        {
            sanitizedMessage = TruncateToUtf8Bytes(sanitizedMessage, messageBudget, out var msgTruncated);
            wasTruncated |= msgTruncated;
        }

        var messageBytes = Encoding.UTF8.GetByteCount(sanitizedMessage);
        remainingBudget = Math.Max(0, remainingBudget - messageBytes);

        // 2. Flatten any Exception immediately into a sanitized pure-BCL string (ZERO Exception object retention!).
        string? sanitizedException = null;
        var exceptionBytes = 0;
        if (logEvent.Exception is not null && remainingBudget > 0)
        {
            var excBudget = Math.Min(remainingBudget, Math.Max(64, maxEventBytes / 3));
            var rawExcSummary = SensitiveDataRedactor.SanitizeExceptionSummary(logEvent.Exception, maxLength: Math.Max(64, excBudget));
            if (Encoding.UTF8.GetByteCount(rawExcSummary) > excBudget)
            {
                rawExcSummary = TruncateToUtf8Bytes(rawExcSummary, excBudget, out var excTruncated);
                wasTruncated |= excTruncated;
            }

            sanitizedException = rawExcSummary;
            exceptionBytes = Encoding.UTF8.GetByteCount(sanitizedException);
            remainingBudget = Math.Max(0, remainingBudget - exceptionBytes);
        }
        else if (logEvent.Exception is not null)
        {
            wasTruncated = true;
        }

        // 3. Flatten and redact structured properties into primitive string pairs within remaining byte budget.
        List<KeyValuePair<string, string>>? properties = null;
        var propertiesBytes = 0;
        if (logEvent.Properties.Count > 0 && remainingBudget > 0)
        {
            var cap = Math.Min(logEvent.Properties.Count, MaxPropertyCount);
            properties = new List<KeyValuePair<string, string>>(cap);

            foreach (var kvp in logEvent.Properties)
            {
                if (properties.Count >= MaxPropertyCount)
                {
                    wasTruncated = true;
                    break;
                }

                var key = kvp.Key;
                var keyBytes = Encoding.UTF8.GetByteCount(key);
                if (keyBytes >= remainingBudget)
                {
                    wasTruncated = true;
                    break;
                }

                string sanitizedVal;
                if (SensitiveDataRedactor.IsSensitivePropertyName(key))
                {
                    sanitizedVal = SensitiveDataRedactor.RedactedValue;
                }
                else
                {
                    var rawVal = FlattenAndRedactPropertyValue(kvp.Value);
                    sanitizedVal = SensitiveDataRedactor.SanitizeInlineText(rawVal, maxLength: Math.Max(64, remainingBudget));
                }

                var valBudget = remainingBudget - keyBytes;
                if (Encoding.UTF8.GetByteCount(sanitizedVal) > valBudget)
                {
                    sanitizedVal = TruncateToUtf8Bytes(sanitizedVal, valBudget, out var valTruncated);
                    wasTruncated |= valTruncated;
                }

                var entryBytes = keyBytes + Encoding.UTF8.GetByteCount(sanitizedVal);
                if (entryBytes > remainingBudget)
                {
                    wasTruncated = true;
                    break;
                }

                properties.Add(new KeyValuePair<string, string>(key, sanitizedVal));
                propertiesBytes += entryBytes;
                remainingBudget -= entryBytes;
            }
        }
        else if (logEvent.Properties.Count > 0)
        {
            wasTruncated = true;
        }

        var accountedBytes = Math.Clamp(messageBytes + exceptionBytes + propertiesBytes, 1, maxEventBytes);

        return new SanitizedLogRecord(
            TimestampUtc: logEvent.Timestamp.ToUniversalTime(),
            Level: logEvent.Level,
            RenderedMessage: sanitizedMessage,
            SanitizedExceptionSummary: sanitizedException,
            Properties: properties is null || properties.Count == 0
                ? Array.AsReadOnly(Array.Empty<KeyValuePair<string, string>>())
                : properties.AsReadOnly(),
            AccountedUtf8Bytes: accountedBytes,
            WasTruncated: wasTruncated);
    }

    /// <summary>
    /// Reconstructs a pure-BCL Serilog <see cref="LogEvent"/> for downstream Serilog sinks
    /// containing strictly sanitized strings and zero plugin object references.
    /// </summary>
    public LogEvent ToSerilogLogEvent()
    {
        var propCount = Properties.Count + 1 + (string.IsNullOrEmpty(SanitizedExceptionSummary) ? 0 : 1) + (WasTruncated ? 1 : 0);
        var props = new List<LogEventProperty>(propCount)
        {
            new("Message", new ScalarValue(RenderedMessage)),
        };

        for (var i = 0; i < Properties.Count; i++)
        {
            var kvp = Properties[i];
            if (!string.Equals(kvp.Key, "Message", StringComparison.Ordinal))
            {
                props.Add(new LogEventProperty(kvp.Key, new ScalarValue(kvp.Value)));
            }
        }

        if (!string.IsNullOrEmpty(SanitizedExceptionSummary))
        {
            props.Add(new LogEventProperty("exception_summary", new ScalarValue(SanitizedExceptionSummary)));
        }

        if (WasTruncated)
        {
            props.Add(new LogEventProperty("log_truncated", new ScalarValue(true)));
        }

        return new LogEvent(
            TimestampUtc,
            Level,
            exception: null,
            RenderedMessageTemplate,
            props);
    }

    private static string RenderMessageWithRedactedProperties(LogEvent logEvent)
    {
        var sb = new StringBuilder(128);
        foreach (var token in logEvent.MessageTemplate.Tokens)
        {
            switch (token)
            {
                case TextToken textToken:
                    sb.Append(textToken.Text);
                    break;

                case PropertyToken propToken:
                    if (SensitiveDataRedactor.IsSensitivePropertyName(propToken.PropertyName))
                    {
                        sb.Append(SensitiveDataRedactor.RedactedValue);
                    }
                    else if (logEvent.Properties.TryGetValue(propToken.PropertyName, out var propValue))
                    {
                        sb.Append(FlattenAndRedactPropertyValue(propValue));
                    }
                    else
                    {
                        sb.Append(propToken.ToString());
                    }

                    break;

                default:
                    sb.Append(token.ToString());
                    break;
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// Recursively flattens any Serilog <see cref="LogEventPropertyValue"/> (<see cref="ScalarValue"/>,
    /// <see cref="StructureValue"/>, <see cref="DictionaryValue"/>, <see cref="SequenceValue"/>) with strict
    /// depth and element caps, redacting all sensitive member/entry keys (WP04B-03).
    /// </summary>
    private static string FlattenAndRedactPropertyValue(LogEventPropertyValue value)
    {
        if (value is ScalarValue scalar)
        {
            return FormatScalar(scalar);
        }

        var sb = new StringBuilder(128);
        AppendRedactedPropertyValue(value, depth: 0, sb);
        return sb.ToString();
    }

    private static void AppendRedactedPropertyValue(LogEventPropertyValue value, int depth, StringBuilder sb)
    {
        if (sb.Length >= MaxFlattenedValueChars)
        {
            return;
        }

        if (depth >= MaxStructureDepth)
        {
            sb.Append("[...]");
            return;
        }

        switch (value)
        {
            case ScalarValue scalar:
                var formatted = FormatScalar(scalar);
                sb.Append(SensitiveDataRedactor.SanitizeInlineText(formatted, maxLength: 256));
                break;

            case StructureValue structure:
                sb.Append('{');
                var structLimit = Math.Min(structure.Properties.Count, MaxCollectionElements);
                for (var i = 0; i < structLimit; i++)
                {
                    if (sb.Length >= MaxFlattenedValueChars)
                    {
                        break;
                    }

                    if (i > 0)
                    {
                        sb.Append(", ");
                    }

                    var prop = structure.Properties[i];
                    sb.Append(prop.Name);
                    sb.Append('=');
                    if (SensitiveDataRedactor.IsSensitivePropertyName(prop.Name))
                    {
                        sb.Append(SensitiveDataRedactor.RedactedValue);
                    }
                    else
                    {
                        AppendRedactedPropertyValue(prop.Value, depth + 1, sb);
                    }
                }

                if (structure.Properties.Count > structLimit)
                {
                    sb.Append(", ...");
                }

                sb.Append('}');
                break;

            case DictionaryValue dictionary:
                sb.Append('{');
                var dictCount = 0;
                foreach (var kvp in dictionary.Elements)
                {
                    if (dictCount >= MaxCollectionElements || sb.Length >= MaxFlattenedValueChars)
                    {
                        sb.Append(", ...");
                        break;
                    }

                    if (dictCount > 0)
                    {
                        sb.Append(", ");
                    }

                    var keyText = FormatScalar(kvp.Key);
                    sb.Append(SensitiveDataRedactor.SanitizeInlineText(keyText, maxLength: 64));
                    sb.Append('=');
                    if (SensitiveDataRedactor.IsSensitivePropertyName(keyText))
                    {
                        sb.Append(SensitiveDataRedactor.RedactedValue);
                    }
                    else
                    {
                        AppendRedactedPropertyValue(kvp.Value, depth + 1, sb);
                    }

                    dictCount++;
                }

                sb.Append('}');
                break;

            case SequenceValue sequence:
                sb.Append('[');
                var seqLimit = Math.Min(sequence.Elements.Count, MaxCollectionElements);
                for (var i = 0; i < seqLimit; i++)
                {
                    if (sb.Length >= MaxFlattenedValueChars)
                    {
                        break;
                    }

                    if (i > 0)
                    {
                        sb.Append(", ");
                    }

                    AppendRedactedPropertyValue(sequence.Elements[i], depth + 1, sb);
                }

                if (sequence.Elements.Count > seqLimit)
                {
                    sb.Append(", ...");
                }

                sb.Append(']');
                break;

            default:
                sb.Append(SensitiveDataRedactor.SanitizeInlineText(value.ToString(), maxLength: 256));
                break;
        }
    }

    private static string FormatScalar(ScalarValue scalar) => scalar.Value switch
    {
        null => string.Empty,
        string s => s,
        _ => Convert.ToString(scalar.Value, CultureInfo.InvariantCulture) ?? string.Empty,
    };

    private static string TruncateToUtf8Bytes(string text, int maxBytes, out bool truncated)
    {
        if (maxBytes <= 0)
        {
            truncated = text.Length > 0;
            return string.Empty;
        }

        if (Encoding.UTF8.GetByteCount(text) <= maxBytes)
        {
            truncated = false;
            return text;
        }

        truncated = true;
        var markerBytes = Encoding.UTF8.GetByteCount(TruncationMarker);
        if (maxBytes <= markerBytes)
        {
            return TruncatePrefixByUtf8Bytes(text, maxBytes);
        }

        var prefix = TruncatePrefixByUtf8Bytes(text, maxBytes - markerBytes);
        return string.Concat(prefix, TruncationMarker);
    }

    private static string TruncatePrefixByUtf8Bytes(string text, int maxBytes)
    {
        var sb = new StringBuilder(Math.Min(text.Length, maxBytes));
        var usedBytes = 0;
        var i = 0;

        while (i < text.Length)
        {
            var step = char.IsHighSurrogate(text[i]) && (i + 1) < text.Length && char.IsLowSurrogate(text[i + 1]) ? 2 : 1;
            var charBytes = Encoding.UTF8.GetByteCount(text.AsSpan(i, step));
            if (usedBytes + charBytes > maxBytes)
            {
                break;
            }

            sb.Append(text, i, step);
            usedBytes += charBytes;
            i += step;
        }

        return sb.ToString();
    }
}
