using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Hosting.Plugins.Packaging;

/// <summary>
/// Outcome of parsing and validating a <c>spider.json</c> package manifest (Design 05 §2).
/// </summary>
public sealed record SpiderManifestValidationResult(
    bool IsValid,
    SpiderPackageManifest? Manifest,
    IReadOnlyList<string> Errors);

/// <summary>
/// Strict parser and validator for Spider Package <c>spider.json</c> manifests and relative paths (Design 05 §1–§2).
/// Rejects path traversal, rooted paths, backslash escapes, drive prefixes, NUL bytes, Windows reserved device names,
/// trailing dots/spaces, oversized metadata files, duplicate IDs, and incompatible SDK versions.
/// </summary>
public static partial class SpiderManifestValidator
{
    /// <summary>Canonical manifest file name located at package root.</summary>
    public const string ManifestFileName = "spider.json";

    /// <summary>Supported manifest schema version.</summary>
    public const int SupportedManifestVersion = 1;

    /// <summary>Supported managed plugin runtime identifier.</summary>
    public const string SupportedRuntime = "managed";

    /// <summary>Maximum permitted byte size for <c>spider.json</c> or declared <c>configurationSchema</c> files (1 MiB).</summary>
    public const long MaxMetadataFileBytes = 1024L * 1024;

    private static readonly string[] TemporaryFileSuffixes = [".tmp", ".part", ".partial", ".crdownload"];

    private static readonly JsonSerializerOptions ManifestJsonOptions = new(JsonSerializerDefaults.Web)
    {
        AllowTrailingCommas = false,
        ReadCommentHandling = JsonCommentHandling.Disallow,
        PropertyNameCaseInsensitive = true,
    };

    private static readonly HashSet<string> ForbiddenRuntimeDumpFiles = new(StringComparer.OrdinalIgnoreCase)
    {
        "System.Private.CoreLib.dll",
        "coreclr.dll",
        "libcoreclr.so",
        "libcoreclr.dylib",
        "hostfxr.dll",
        "libhostfxr.so",
        "libhostfxr.dylib",
        "hostpolicy.dll",
        "libhostpolicy.so",
        "libhostpolicy.dylib",
    };

    private static readonly HashSet<string> WindowsReservedDeviceNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "CON", "PRN", "AUX", "NUL",
        "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    };

    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex CanonicalIdentifierPattern();

    [GeneratedRegex(
        @"^(?<major>0|[1-9]\d*)\.(?<minor>0|[1-9]\d*)\.(?<patch>0|[1-9]\d*)(?:-(?<pre>[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?(?:\+(?<build>[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$",
        RegexOptions.CultureInvariant)]
    private static partial Regex SemVerPattern();

    [GeneratedRegex(@"^dev\.(?<session>[A-Za-z0-9_-]{1,64})\.(?<seq>[1-9]\d*)$", RegexOptions.CultureInvariant)]
    private static partial Regex DevVersionPattern();

    [GeneratedRegex(@"^[A-Za-z_][A-Za-z0-9_+`.\-]*$", RegexOptions.CultureInvariant)]
    private static partial Regex EntryTypePattern();

    /// <summary>
    /// Determines whether <paramref name="version"/> uses the isolated development version naming scheme (<c>dev.&lt;session&gt;.&lt;seq&gt;</c>).
    /// </summary>
    public static bool IsDevelopmentVersion(string? version) =>
        !string.IsNullOrEmpty(version) && version.StartsWith("dev.", StringComparison.Ordinal);

    /// <summary>
    /// Determines whether <paramref name="fileName"/> represents a hidden or half-written temporary file
    /// (<c>.tmp</c>, <c>.part</c>, <c>.partial</c>, <c>.crdownload</c>, or dot-prefixed).
    /// </summary>
    public static bool IsTemporaryFileName(string? fileName)
    {
        if (string.IsNullOrEmpty(fileName) || fileName[0] == '.')
        {
            return true;
        }

        for (var i = 0; i < TemporaryFileSuffixes.Length; i++)
        {
            if (fileName.EndsWith(TemporaryFileSuffixes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Checks whether a single file or directory segment is a Windows reserved device name (stem before first <c>.</c>).
    /// </summary>
    public static bool IsWindowsReservedDeviceName(string? segment)
    {
        if (string.IsNullOrWhiteSpace(segment))
        {
            return false;
        }

        var trimmed = segment.TrimEnd(' ', '.');
        var dotIdx = trimmed.IndexOf('.');
        var stem = dotIdx >= 0 ? trimmed[..dotIdx] : trimmed;
        return WindowsReservedDeviceNames.Contains(stem);
    }

    /// <summary>
    /// Checks whether a file name indicates a full .NET runtime dump that must not be bundled inside a Spider Package (Design 05 §2).
    /// </summary>
    public static bool IsForbiddenRuntimeDumpFile(string relativeOrFileName)
    {
        if (string.IsNullOrWhiteSpace(relativeOrFileName))
        {
            return false;
        }

        var fileName = Path.GetFileName(relativeOrFileName.Replace('\\', '/'));
        return ForbiddenRuntimeDumpFiles.Contains(fileName);
    }

    /// <summary>
    /// Parses a semantic version string (<c>major.minor.patch</c> with optional pre-release/build metadata).
    /// </summary>
    public static bool TryParseSemVer(string? value, out int major, out int minor, out int patch)
    {
        major = 0;
        minor = 0;
        patch = 0;

        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        var match = SemVerPattern().Match(value);
        if (!match.Success)
        {
            return false;
        }

        return int.TryParse(match.Groups["major"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out major) &&
               int.TryParse(match.Groups["minor"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out minor) &&
               int.TryParse(match.Groups["patch"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out patch);
    }

    /// <summary>
    /// Validates whether a package <paramref name="packageSdkVersion"/> is compatible with <paramref name="hostSdkVersion"/>.
    /// </summary>
    public static bool IsSdkVersionCompatible(string packageSdkVersion, string hostSdkVersion)
    {
        if (!TryParseSemVer(packageSdkVersion, out var pkgMaj, out var pkgMin, out var pkgPatch) ||
            !TryParseSemVer(hostSdkVersion, out var hostMaj, out var hostMin, out var hostPatch))
        {
            return false;
        }

        if (hostMaj == 0)
        {
            return pkgMaj == 0 && pkgMin == hostMin && pkgPatch <= hostPatch;
        }

        if (pkgMaj != hostMaj)
        {
            return false;
        }

        return pkgMin < hostMin || (pkgMin == hostMin && pkgPatch <= hostPatch);
    }

    /// <summary>
    /// Validates that a manifest or archive relative path is strictly relative, free of traversal,
    /// backslashes, drive prefixes, roots, trailing dots/spaces, Windows reserved device names, and NUL/control characters.
    /// </summary>
    public static bool TryValidateSafeRelativePath(
        string? rawPath,
        string fieldName,
        out string normalizedPath,
        out string? error)
    {
        normalizedPath = string.Empty;
        error = null;

        if (string.IsNullOrWhiteSpace(rawPath))
        {
            error = $"Manifest path '{fieldName}' must not be null or whitespace.";
            return false;
        }

        if (rawPath.Length > 512)
        {
            error = $"Manifest path '{fieldName}' exceeds maximum permitted length (512).";
            return false;
        }

        for (var i = 0; i < rawPath.Length; i++)
        {
            var c = rawPath[i];
            if (c == '\0' || char.IsControl(c))
            {
                error = $"Manifest path '{fieldName}' contains NUL or control characters.";
                return false;
            }

            if (c == '\\')
            {
                error = $"Manifest path '{fieldName}' must use forward slashes ('/') and must not contain backslashes.";
                return false;
            }

            if (c == ':')
            {
                error = $"Manifest path '{fieldName}' must not contain drive prefixes or colons.";
                return false;
            }
        }

        if (rawPath[0] == '/' || rawPath[^1] == '/' || Path.IsPathRooted(rawPath))
        {
            error = $"Manifest path '{fieldName}' ('{rawPath}') must be a relative file path.";
            return false;
        }

        var segments = rawPath.Split('/');
        for (var i = 0; i < segments.Length; i++)
        {
            var seg = segments[i];
            if (seg.Length == 0 || seg == "." || seg == "..")
            {
                error = $"Manifest path '{fieldName}' ('{rawPath}') contains illegal path traversal or empty segment.";
                return false;
            }

            if (string.IsNullOrWhiteSpace(seg))
            {
                error = $"Manifest path '{fieldName}' ('{rawPath}') contains whitespace-only path segment.";
                return false;
            }

            if (seg[^1] is '.' or ' ')
            {
                error = $"Manifest path '{fieldName}' ('{rawPath}') contains segment '{seg}' ending in a dot or space.";
                return false;
            }

            if (IsWindowsReservedDeviceName(seg))
            {
                error = $"Manifest path '{fieldName}' ('{rawPath}') contains reserved device name segment '{seg}'.";
                return false;
            }
        }

        normalizedPath = rawPath;
        return true;
    }

    /// <summary>
    /// Verifies that <paramref name="candidatePath"/> resolves strictly inside <paramref name="rootDirectory"/>.
    /// </summary>
    public static bool IsPathStrictlyContainedIn(string rootDirectory, string candidatePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rootDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(candidatePath);

        var normalizedRoot = Path.GetFullPath(rootDirectory)
            .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
            + Path.DirectorySeparatorChar;
        var normalizedCandidate = Path.GetFullPath(candidatePath);

        var comparison = OperatingSystem.IsWindows()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;

        return normalizedCandidate.StartsWith(normalizedRoot, comparison);
    }

    /// <summary>
    /// Reads a bounded metadata file (at most <paramref name="maxBytes"/>) without loading oversized files into RAM.
    /// </summary>
    internal static byte[] ReadBoundedFileBytes(string filePath, long maxBytes, string logicalName)
    {
        using var fs = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read);
        if (fs.Length > maxBytes)
        {
            throw new InvalidDataException(
                $"File '{logicalName}' ({fs.Length} bytes) exceeds maximum permitted metadata size ({maxBytes} bytes).");
        }

        var length = (int)fs.Length;
        var buffer = new byte[length];
        var offset = 0;
        while (offset < length)
        {
            var read = fs.Read(buffer, offset, length - offset);
            if (read == 0)
            {
                break;
            }

            offset += read;
        }

        return offset == length ? buffer : buffer[..offset];
    }

    /// <summary>
    /// Reads, parses, and validates a <c>spider.json</c> manifest file from disk with a hard 1 MiB read cap.
    /// </summary>
    public static SpiderManifestValidationResult ParseAndValidateFile(
        string manifestFilePath,
        string currentHostSdkVersion = PluginPackagingOptions.DefaultSdkVersion)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(manifestFilePath);

        if (!File.Exists(manifestFilePath))
        {
            return new SpiderManifestValidationResult(
                false,
                null,
                [$"Manifest file '{ManifestFileName}' was not found at '{manifestFilePath}'."]);
        }

        byte[] bytes;
        try
        {
            bytes = ReadBoundedFileBytes(manifestFilePath, MaxMetadataFileBytes, ManifestFileName);
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException)
        {
            return new SpiderManifestValidationResult(false, null, [ex.Message]);
        }

        return ParseAndValidate(bytes, currentHostSdkVersion);
    }

    /// <summary>
    /// Parses and validates a UTF-8 encoded <c>spider.json</c> manifest payload.
    /// </summary>
    public static SpiderManifestValidationResult ParseAndValidate(
        ReadOnlySpan<byte> utf8Json,
        string currentHostSdkVersion = PluginPackagingOptions.DefaultSdkVersion)
    {
        if (utf8Json.IsEmpty)
        {
            return new SpiderManifestValidationResult(false, null, ["Manifest JSON payload is empty."]);
        }

        if (utf8Json.Length > MaxMetadataFileBytes)
        {
            return new SpiderManifestValidationResult(
                false,
                null,
                [$"Manifest JSON payload ({utf8Json.Length} bytes) exceeds maximum permitted size ({MaxMetadataFileBytes} bytes)."]);
        }

        RawManifestDto? dto;
        try
        {
            dto = JsonSerializer.Deserialize<RawManifestDto>(utf8Json, ManifestJsonOptions);
        }
        catch (JsonException ex)
        {
            return new SpiderManifestValidationResult(false, null, [$"Malformed spider.json: {ex.Message}"]);
        }

        if (dto is null)
        {
            return new SpiderManifestValidationResult(false, null, ["Manifest JSON deserialized to null."]);
        }

        var errors = new List<string>();

        if (dto.ManifestVersion != SupportedManifestVersion)
        {
            errors.Add($"Unsupported manifestVersion '{dto.ManifestVersion}'; expected {SupportedManifestVersion}.");
        }

        if (string.IsNullOrWhiteSpace(dto.PackageId) ||
            !CanonicalIdentifierPattern().IsMatch(dto.PackageId) ||
            dto.PackageId.Contains("..", StringComparison.Ordinal) ||
            dto.PackageId[^1] is '.' or ' ' ||
            IsWindowsReservedDeviceName(dto.PackageId))
        {
            errors.Add($"Invalid packageId '{dto.PackageId}'; must be a canonical non-empty identifier without '..', trailing dot/space, or reserved device names.");
        }

        if (string.IsNullOrWhiteSpace(dto.Version) ||
            dto.Version[^1] is '.' or ' ' ||
            IsWindowsReservedDeviceName(dto.Version) ||
            (!TryParseSemVer(dto.Version, out _, out _, out _) && !DevVersionPattern().IsMatch(dto.Version)))
        {
            errors.Add(
                $"Invalid package version '{dto.Version}'; expected SemVer (e.g. '1.2.3') or dev version ('dev.<session>.<seq>').");
        }

        if (string.IsNullOrWhiteSpace(dto.SdkVersion))
        {
            errors.Add("Missing required sdkVersion in spider.json.");
        }
        else if (!TryParseSemVer(dto.SdkVersion, out _, out _, out _))
        {
            errors.Add($"Invalid sdkVersion '{dto.SdkVersion}'; expected semantic version (major.minor.patch).");
        }
        else if (!IsSdkVersionCompatible(dto.SdkVersion, currentHostSdkVersion))
        {
            errors.Add(
                $"Incompatible sdkVersion '{dto.SdkVersion}' for host SDK '{currentHostSdkVersion}'.");
        }

        if (!string.Equals(dto.Runtime, SupportedRuntime, StringComparison.Ordinal))
        {
            errors.Add($"Unsupported runtime '{dto.Runtime}'; only '{SupportedRuntime}' is supported.");
        }

        var normalizedEntryAssembly = string.Empty;
        if (!TryValidateSafeRelativePath(dto.EntryAssembly, "entryAssembly", out normalizedEntryAssembly, out var entryError))
        {
            errors.Add(entryError!);
        }
        else if (!normalizedEntryAssembly.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
        {
            errors.Add($"entryAssembly '{normalizedEntryAssembly}' must end with '.dll'.");
        }

        if (string.IsNullOrWhiteSpace(dto.EntryType) || !EntryTypePattern().IsMatch(dto.EntryType))
        {
            errors.Add($"Invalid entryType '{dto.EntryType}'; must be a valid non-empty CLR type name.");
        }

        string? normalizedConfigSchema = null;
        if (dto.ConfigurationSchema is not null)
        {
            if (!TryValidateSafeRelativePath(dto.ConfigurationSchema, "configurationSchema", out var cfgPath, out var cfgErr))
            {
                errors.Add(cfgErr!);
            }
            else
            {
                normalizedConfigSchema = cfgPath;
            }
        }

        var spiders = new List<SpiderManifestEntry>();
        var seenSpiderIds = new HashSet<string>(StringComparer.Ordinal);
        if (dto.Spiders is null || dto.Spiders.Count == 0)
        {
            errors.Add("Manifest 'spiders' list must contain at least one Spider declaration.");
        }
        else
        {
            for (var i = 0; i < dto.Spiders.Count; i++)
            {
                var rawSpider = dto.Spiders[i];
                if (rawSpider is null ||
                    string.IsNullOrWhiteSpace(rawSpider.Id) ||
                    !CanonicalIdentifierPattern().IsMatch(rawSpider.Id))
                {
                    errors.Add($"Spider entry at index {i} has invalid or empty id '{rawSpider?.Id}'.");
                    continue;
                }

                if (!seenSpiderIds.Add(rawSpider.Id))
                {
                    errors.Add($"Duplicate spider id '{rawSpider.Id}' in spider.json.");
                    continue;
                }

                var ops = ValidateUniqueMemberIds(rawSpider.Operations, "operation", rawSpider.Id, errors);
                var handlers = ValidateUniqueMemberIds(rawSpider.Handlers, "handler", rawSpider.Id, errors);

                spiders.Add(new SpiderManifestEntry(new SpiderId(rawSpider.Id), ops, handlers));
            }
        }

        var capabilities = new List<string>();
        var seenCaps = new HashSet<string>(StringComparer.Ordinal);
        if (dto.Capabilities is not null)
        {
            foreach (var cap in dto.Capabilities)
            {
                if (string.IsNullOrWhiteSpace(cap) || !CanonicalIdentifierPattern().IsMatch(cap))
                {
                    errors.Add($"Invalid capability token '{cap}' in spider.json.");
                    continue;
                }

                if (seenCaps.Add(cap))
                {
                    capabilities.Add(cap);
                }
            }
        }

        if (errors.Count > 0)
        {
            return new SpiderManifestValidationResult(false, null, errors);
        }

        var manifest = new SpiderPackageManifest(
            ManifestVersion: dto.ManifestVersion,
            PackageId: dto.PackageId!,
            Version: dto.Version!,
            SdkVersion: dto.SdkVersion!,
            Runtime: dto.Runtime!,
            EntryAssembly: normalizedEntryAssembly,
            EntryType: dto.EntryType!,
            Spiders: spiders,
            Capabilities: capabilities,
            ConfigurationSchema: normalizedConfigSchema);

        return new SpiderManifestValidationResult(true, manifest, Array.Empty<string>());
    }

    /// <summary>
    /// Validates an already-constructed <see cref="SpiderPackageManifest"/> instance.
    /// </summary>
    public static SpiderManifestValidationResult ValidateManifest(
        SpiderPackageManifest manifest,
        string currentHostSdkVersion = PluginPackagingOptions.DefaultSdkVersion)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        var json = JsonSerializer.SerializeToUtf8Bytes(manifest, ManifestJsonOptions);
        return ParseAndValidate(json, currentHostSdkVersion);
    }

    /// <summary>
    /// Serializes a <see cref="SpiderPackageManifest"/> to canonical indented JSON.
    /// </summary>
    public static string SerializeCanonical(SpiderPackageManifest manifest)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            WriteIndented = true,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        };
        return JsonSerializer.Serialize(manifest, options);
    }

    private static List<string> ValidateUniqueMemberIds(
        List<string>? ids,
        string kind,
        string spiderId,
        List<string> errors)
    {
        var result = new List<string>();
        if (ids is null)
        {
            return result;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var id in ids)
        {
            if (string.IsNullOrWhiteSpace(id) || !CanonicalIdentifierPattern().IsMatch(id))
            {
                errors.Add($"Spider '{spiderId}' declares invalid {kind} id '{id}'.");
                continue;
            }

            if (!seen.Add(id))
            {
                errors.Add($"Spider '{spiderId}' declares duplicate {kind} id '{id}'.");
                continue;
            }

            result.Add(id);
        }

        return result;
    }

    private sealed class RawManifestDto
    {
        public int ManifestVersion { get; set; }
        public string? PackageId { get; set; }
        public string? Version { get; set; }
        public string? SdkVersion { get; set; }
        public string? Runtime { get; set; }
        public string? EntryAssembly { get; set; }
        public string? EntryType { get; set; }
        public List<RawSpiderEntryDto>? Spiders { get; set; }
        public List<string>? Capabilities { get; set; }
        public string? ConfigurationSchema { get; set; }
    }

    private sealed class RawSpiderEntryDto
    {
        public string? Id { get; set; }
        public List<string>? Operations { get; set; }
        public List<string>? Handlers { get; set; }
    }
}
