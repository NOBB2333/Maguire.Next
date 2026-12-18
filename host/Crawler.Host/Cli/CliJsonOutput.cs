using System.Text.Json;
using System.Text.Json.Serialization;
using Crawler.Runtime.Observability;

namespace Crawler.Host.Cli;

/// <summary>
/// Standardized machine-readable JSON output and exit codes for <c>Crawler.Host</c> CLI commands (TECHNICAL-SPEC.md §13.1, Design 05 §3).
/// Automatically sanitizes all error messages and diagnostic details against credential/token leakage (OC-09).
/// </summary>
public static class CliJsonOutput
{
    /// <summary>Command completed successfully.</summary>
    public const int ExitSuccess = 0;

    /// <summary>Command failed due to validation, runtime, I/O, or remote error.</summary>
    public const int ExitRuntimeError = 1;

    /// <summary>Command failed due to invalid CLI arguments or usage.</summary>
    public const int ExitInvalidArguments = 2;

    private const int MaxErrorMessageLength = 4096;

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter() },
    };

    /// <summary>
    /// Writes a machine-readable JSON payload to <paramref name="output"/> and returns <paramref name="exitCode"/>.
    /// </summary>
    public static int WriteResult<T>(TextWriter output, T payload, int exitCode)
    {
        ArgumentNullException.ThrowIfNull(output);
        output.WriteLine(JsonSerializer.Serialize(payload, JsonOptions));
        output.Flush();
        return exitCode;
    }

    /// <summary>
    /// Writes a machine-readable JSON payload to <paramref name="output"/> and returns <see cref="ExitSuccess"/>.
    /// </summary>
    public static int WriteSuccess<T>(TextWriter output, T payload) =>
        WriteResult(output, payload, ExitSuccess);

    /// <summary>
    /// Writes a sanitized structured machine-readable JSON error envelope to <paramref name="output"/> and returns <paramref name="exitCode"/>.
    /// </summary>
    public static int WriteError(
        TextWriter output,
        string command,
        string code,
        string message,
        int exitCode = ExitRuntimeError,
        IReadOnlyList<string>? details = null)
    {
        ArgumentNullException.ThrowIfNull(output);

        var safeMessage = SensitiveDataRedactor.SanitizeInlineText(message, MaxErrorMessageLength);
        var safeDetails = details is null
            ? null
            : details.Select(static d => SensitiveDataRedactor.SanitizeInlineText(d, MaxErrorMessageLength)).ToArray();

        var envelope = new CliErrorEnvelope(
            Ok: false,
            Command: command,
            Code: code,
            Message: safeMessage,
            Details: safeDetails);
        output.WriteLine(JsonSerializer.Serialize(envelope, JsonOptions));
        output.Flush();
        return exitCode;
    }

    private sealed record CliErrorEnvelope(
        bool Ok,
        string Command,
        string Code,
        string Message,
        IReadOnlyList<string>? Details);
}
