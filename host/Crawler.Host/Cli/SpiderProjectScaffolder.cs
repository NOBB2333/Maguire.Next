using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Hosting.Plugins.Packaging;

namespace Crawler.Host.Cli;

/// <summary>
/// Result of scaffolding a new standard .NET 11 C# Spider project via <c>crawler new spider</c> (Design 05 §1, §3).
/// </summary>
public sealed record ScaffoldedSpiderProject(
    string ProjectDirectory,
    string ProjectFilePath,
    string SpiderSourceFilePath,
    string ManifestFilePath,
    string ConfigSchemaFilePath,
    string SampleFixtureFilePath,
    string LaunchSettingsFilePath,
    string PackageId,
    string SpiderId,
    string AssemblyName);

/// <summary>
/// Generates a standard compilable .NET 11 C# Spider project following Design 05 §1 layout.
/// Uses structured <see cref="XDocument"/> serialization (preventing XML injection), validates framework repo paths,
/// and enforces strict canonical naming rules free of consecutive separators, trailing dots/underscores,
/// and Windows reserved device names (OC-03).
/// </summary>
public static partial class SpiderProjectScaffolder
{
    // Starts with letter, no consecutive separators, never ends in '.', '_', or '-'.
    [GeneratedRegex(@"^[A-Za-z](?:[A-Za-z0-9]|[._-](?=[A-Za-z0-9])){0,63}$", RegexOptions.CultureInvariant)]
    private static partial Regex ProjectNamePattern();

    /// <summary>
    /// Scaffolds a standard .NET 11 C# Spider project under <paramref name="outputRootDirectory"/>.
    /// </summary>
    public static ScaffoldedSpiderProject CreateSpiderProject(
        string name,
        string outputRootDirectory,
        string? localFrameworkRepoRoot = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(outputRootDirectory);

        var trimmedName = name.Trim();
        ValidateProjectName(trimmedName);

        var pascalName = ToPascalIdentifier(trimmedName);
        var assemblyName = $"{pascalName}.Spider";
        var normalizedIdBase = trimmedName.ToLowerInvariant().Replace('_', '.').Replace('-', '.');
        var packageId = $"{normalizedIdBase}.spider";
        var spiderId = normalizedIdBase;
        var sanitizedGenNamespace = SanitizeGeneratedNamespaceSegment(assemblyName);
        var entryType = $"Crawler.Generated.{sanitizedGenNamespace}.GeneratedSpiderRegistry";

        var manifest = new SpiderPackageManifest(
            ManifestVersion: SpiderManifestValidator.SupportedManifestVersion,
            PackageId: packageId,
            Version: "1.0.0",
            SdkVersion: PluginPackagingOptions.DefaultSdkVersion,
            Runtime: SpiderManifestValidator.SupportedRuntime,
            EntryAssembly: $"{assemblyName}.dll",
            EntryType: entryType,
            Spiders:
            [
                new SpiderManifestEntry(
                    new SpiderId(spiderId),
                    Operations: ["item.fetch"],
                    Handlers: ["item.parse"]),
            ],
            Capabilities: ["http"],
            ConfigurationSchema: "schemas/config.json");

        var manifestValidation = SpiderManifestValidator.ValidateManifest(manifest);
        if (!manifestValidation.IsValid)
        {
            throw new ArgumentException(
                $"Generated manifest for project '{trimmedName}' failed validation: {string.Join("; ", manifestValidation.Errors)}",
                nameof(name));
        }

        var csprojXml = BuildCsprojXml(assemblyName, localFrameworkRepoRoot);

        var projectDir = Path.Combine(Path.GetFullPath(outputRootDirectory), assemblyName);
        if (Directory.Exists(projectDir) && Directory.EnumerateFileSystemEntries(projectDir).Any())
        {
            throw new InvalidOperationException($"Target directory '{projectDir}' already exists and is not empty.");
        }

        Directory.CreateDirectory(projectDir);
        Directory.CreateDirectory(Path.Combine(projectDir, "schemas"));
        Directory.CreateDirectory(Path.Combine(projectDir, "Fixtures"));
        Directory.CreateDirectory(Path.Combine(projectDir, "Properties"));

        var csprojPath = Path.Combine(projectDir, $"{assemblyName}.csproj");
        var spiderCsPath = Path.Combine(projectDir, $"{pascalName}Spider.cs");
        var manifestPath = Path.Combine(projectDir, SpiderManifestValidator.ManifestFileName);
        var configSchemaPath = Path.Combine(projectDir, "schemas", "config.json");
        var fixturePath = Path.Combine(projectDir, "Fixtures", "sample-input.json");
        var launchSettingsPath = Path.Combine(projectDir, "Properties", "launchSettings.json");

        var utf8NoBom = new UTF8Encoding(false);
        File.WriteAllText(csprojPath, csprojXml, utf8NoBom);
        File.WriteAllText(spiderCsPath, BuildSpiderSourceContent(pascalName, spiderId), utf8NoBom);
        File.WriteAllText(manifestPath, SpiderManifestValidator.SerializeCanonical(manifest) + "\n", utf8NoBom);
        File.WriteAllText(configSchemaPath, BuildConfigSchemaJson(packageId), utf8NoBom);
        File.WriteAllText(fixturePath, BuildSampleFixtureJson(), utf8NoBom);
        File.WriteAllText(launchSettingsPath, BuildLaunchSettingsJson(spiderId), utf8NoBom);

        return new ScaffoldedSpiderProject(
            projectDir,
            csprojPath,
            spiderCsPath,
            manifestPath,
            configSchemaPath,
            fixturePath,
            launchSettingsPath,
            packageId,
            spiderId,
            assemblyName);
    }

    private static void ValidateProjectName(string trimmedName)
    {
        if (!ProjectNamePattern().IsMatch(trimmedName))
        {
            throw new ArgumentException(
                $"Invalid spider project name '{trimmedName}'. Must start with an ASCII letter, end with an alphanumeric character, and contain no consecutive separators.",
                nameof(trimmedName));
        }

        if (SpiderManifestValidator.IsWindowsReservedDeviceName(trimmedName))
        {
            throw new ArgumentException(
                $"Invalid spider project name '{trimmedName}': reserved OS device names are not permitted.",
                nameof(trimmedName));
        }

        foreach (var part in trimmedName.Split(['.', '-', '_'], StringSplitOptions.RemoveEmptyEntries))
        {
            if (SpiderManifestValidator.IsWindowsReservedDeviceName(part))
            {
                throw new ArgumentException(
                    $"Invalid spider project name '{trimmedName}': segment '{part}' is a reserved OS device name.",
                    nameof(trimmedName));
            }
        }
    }

    private static string BuildCsprojXml(string assemblyName, string? localFrameworkRepoRoot)
    {
        var projectElement = new XElement(
            "Project",
            new XAttribute("Sdk", "Microsoft.NET.Sdk"),
            new XElement(
                "PropertyGroup",
                new XElement("TargetFramework", "net11.0"),
                new XElement("LangVersion", "15.0"),
                new XElement("Nullable", "enable"),
                new XElement("ImplicitUsings", "enable"),
                new XElement("Deterministic", "true"),
                new XElement("EnableDynamicLoading", "true"),
                new XElement("AssemblyName", assemblyName)));

        if (!string.IsNullOrWhiteSpace(localFrameworkRepoRoot))
        {
            var root = Path.GetFullPath(localFrameworkRepoRoot);
            var abstractionsCsproj = Path.Combine(root, "src", "Crawler.Abstractions", "Crawler.Abstractions.csproj");
            var sdkCsproj = Path.Combine(root, "src", "Crawler.Sdk", "Crawler.Sdk.csproj");
            var generatorsCsproj = Path.Combine(root, "src", "Crawler.Generators", "Crawler.Generators.csproj");

            if (!File.Exists(abstractionsCsproj) || !File.Exists(sdkCsproj) || !File.Exists(generatorsCsproj))
            {
                throw new ArgumentException(
                    $"--sdk-root '{root}' does not contain the expected Crawler.Abstractions, Crawler.Sdk, and Crawler.Generators .csproj files.",
                    nameof(localFrameworkRepoRoot));
            }

            projectElement.Add(new XElement(
                "ItemGroup",
                new XElement(
                    "ProjectReference",
                    new XAttribute("Include", abstractionsCsproj),
                    new XAttribute("Private", "false"),
                    new XAttribute("ExcludeAssets", "runtime")),
                new XElement(
                    "ProjectReference",
                    new XAttribute("Include", sdkCsproj),
                    new XAttribute("Private", "false"),
                    new XAttribute("ExcludeAssets", "runtime")),
                new XElement(
                    "ProjectReference",
                    new XAttribute("Include", generatorsCsproj),
                    new XAttribute("OutputItemType", "Analyzer"),
                    new XAttribute("ReferenceOutputAssembly", "false"))));
        }
        else
        {
            projectElement.Add(new XElement(
                "ItemGroup",
                new XElement(
                    "PackageReference",
                    new XAttribute("Include", "Crawler.Sdk"),
                    new XAttribute("Version", PluginPackagingOptions.DefaultSdkVersion),
                    new XAttribute("ExcludeAssets", "runtime"))));
        }

        projectElement.Add(new XElement(
            "ItemGroup",
            new XElement(
                "None",
                new XAttribute("Include", "spider.json"),
                new XAttribute("CopyToOutputDirectory", "PreserveNewest")),
            new XElement(
                "None",
                new XAttribute("Include", "schemas/**"),
                new XAttribute("CopyToOutputDirectory", "PreserveNewest"))));

        var doc = new XDocument(projectElement);
        return doc.ToString(SaveOptions.None).Replace("\r\n", "\n", StringComparison.Ordinal) + "\n";
    }

    private static string BuildSpiderSourceContent(string pascalName, string spiderId) =>
        $$"""
        using Crawler.Abstractions.Execution;
        using Crawler.Sdk.Attributes;
        using Crawler.Sdk.Context;
        using Crawler.Sdk.Http;
        using Crawler.Sdk.Spiders;

        namespace {{pascalName}}Plugin;

        /// <summary>Input payload for the <c>item.fetch</c> operation.</summary>
        public sealed record FetchItemInput(string ItemId);

        /// <summary>Structured output emitted by <see cref="{{pascalName}}Spider"/>.</summary>
        public sealed record FetchItemResult(string ItemId, string Status);

        /// <summary>
        /// Standard .NET 11 C# Spider generated by <c>crawler new spider</c>.
        /// </summary>
        [Spider("{{spiderId}}", Version = "1.0.0", Capabilities = new[] { "http" })]
        public sealed class {{pascalName}}Spider : Spider
        {
            /// <summary>Executes the primary item fetch operation using ordinary C# code.</summary>
            [SpiderOperation("item.fetch", SchemaVersion = 1, Idempotency = IdempotencyClass.SafeIdempotent)]
            public ValueTask<FetchItemResult> FetchItemAsync(
                FetchItemInput input,
                CrawlContext context,
                CancellationToken ct)
            {
                ArgumentNullException.ThrowIfNull(input);
                ArgumentNullException.ThrowIfNull(context);
                ct.ThrowIfCancellationRequested();

                return ValueTask.FromResult(new FetchItemResult(input.ItemId, "ok"));
            }

            /// <summary>Parses a downloaded response and emits a structured result.</summary>
            [CrawlHandler("item.parse")]
            public async ValueTask ParseItemAsync(
                CrawlResponse response,
                CrawlContext context,
                CancellationToken ct)
            {
                ArgumentNullException.ThrowIfNull(response);
                ArgumentNullException.ThrowIfNull(context);

                var bodyText = await response.ReadUtf8StringAsync(ct: ct).ConfigureAwait(false);
                await context.EmitResultAsync(new FetchItemResult(bodyText, "parsed"), ct: ct).ConfigureAwait(false);
            }
        }
        """.Replace("\r\n", "\n", StringComparison.Ordinal) + "\n";

    private static string BuildConfigSchemaJson(string packageId) =>
        $$"""
        {
          "$schema": "https://json-schema.org/draft/2020-12/schema",
          "title": "{{packageId}} configuration",
          "type": "object",
          "properties": {
            "sourceBaseUrl": {
              "type": "string",
              "format": "uri"
            }
          },
          "additionalProperties": false
        }
        """.Replace("\r\n", "\n", StringComparison.Ordinal) + "\n";

    private static string BuildSampleFixtureJson() =>
        """
        {
          "itemId": "sample-001"
        }
        """.Replace("\r\n", "\n", StringComparison.Ordinal) + "\n";

    private static string BuildLaunchSettingsJson(string spiderId) =>
        $$"""
        {
          "profiles": {
            "CrawlerLocalTest": {
              "commandName": "Project",
              "environmentVariables": {
                "CRAWLER_DEV_SPIDER_ID": "{{spiderId}}"
              }
            }
          }
        }
        """.Replace("\r\n", "\n", StringComparison.Ordinal) + "\n";

    private static string ToPascalIdentifier(string raw)
    {
        var parts = raw.Split(['.', '-', '_'], StringSplitOptions.RemoveEmptyEntries);
        var sb = new StringBuilder(raw.Length);
        foreach (var part in parts)
        {
            if (part.Length == 0)
            {
                continue;
            }

            sb.Append(char.ToUpper(part[0], CultureInfo.InvariantCulture));
            if (part.Length > 1)
            {
                sb.Append(part[1..]);
            }
        }

        if (sb.Length == 0 || !char.IsLetter(sb[0]))
        {
            sb.Insert(0, "Custom");
        }

        return sb.ToString();
    }

    private static string SanitizeGeneratedNamespaceSegment(string assemblyName)
    {
        var sb = new StringBuilder(assemblyName.Length);
        for (var i = 0; i < assemblyName.Length; i++)
        {
            var c = assemblyName[i];
            sb.Append(char.IsLetterOrDigit(c) || c == '_' ? c : '_');
        }

        if (sb.Length == 0 || char.IsDigit(sb[0]))
        {
            sb.Insert(0, '_');
        }

        return sb.ToString();
    }
}
