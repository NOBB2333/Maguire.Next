using System.Buffers;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed partial class ArchitectureDependencyTests
{
    private static readonly string[] ExpectedProjects =
    [
        "src/Crawler.Abstractions/Crawler.Abstractions.csproj",
        "src/Crawler.Sdk/Crawler.Sdk.csproj",
        "src/Crawler.Runtime/Crawler.Runtime.csproj",
        "src/Crawler.Frontier/Crawler.Frontier.csproj",
        "src/Crawler.Scheduling/Crawler.Scheduling.csproj",
        "src/Crawler.Cluster/Crawler.Cluster.csproj",
        "src/Crawler.Transport.Http/Crawler.Transport.Http.csproj",
        "src/Crawler.Assets/Crawler.Assets.csproj",
        "src/Crawler.Parsing/Crawler.Parsing.csproj",
        "src/Crawler.Delivery/Crawler.Delivery.csproj",
        "src/Crawler.Hosting/Crawler.Hosting.csproj",
        "src/Crawler.Generators/Crawler.Generators.csproj",
        "adapters/Crawler.Persistence.PostgreSql/Crawler.Persistence.PostgreSql.csproj",
        "adapters/Crawler.Persistence.Sqlite/Crawler.Persistence.Sqlite.csproj",
        "adapters/Crawler.Storage.Local/Crawler.Storage.Local.csproj",
        "adapters/Crawler.Storage.S3/Crawler.Storage.S3.csproj",
        "adapters/Crawler.Coordination.Redis/Crawler.Coordination.Redis.csproj",
        "adapters/Crawler.Messaging.RabbitMq/Crawler.Messaging.RabbitMq.csproj",
        "adapters/Crawler.Messaging.Kafka/Crawler.Messaging.Kafka.csproj",
        "adapters/Crawler.Transport.Downloader/Crawler.Transport.Downloader.csproj",
        "adapters/Crawler.Transport.Playwright/Crawler.Transport.Playwright.csproj",
        "host/Crawler.Host/Crawler.Host.csproj",
        "tests/Crawler.Tests.Unit/Crawler.Tests.Unit.csproj",
        "tests/Crawler.Tests.Contract/Crawler.Tests.Contract.csproj",
        "tests/Crawler.Tests.Integration/Crawler.Tests.Integration.csproj",
        "tests/Crawler.Tests.Fault/Crawler.Tests.Fault.csproj",
        "benchmarks/Crawler.Benchmarks.Micro/Crawler.Benchmarks.Micro.csproj",
        "benchmarks/Crawler.Benchmarks.EndToEnd/Crawler.Benchmarks.EndToEnd.csproj",
        "benchmarks/Crawler.Benchmarks.WorkloadServer/Crawler.Benchmarks.WorkloadServer.csproj",
        "samples/Crawler.Samples/Crawler.Samples.csproj",
    ];

    private static readonly string[] AdapterProjects =
    [
        "Crawler.Persistence.PostgreSql",
        "Crawler.Persistence.Sqlite",
        "Crawler.Storage.Local",
        "Crawler.Storage.S3",
        "Crawler.Coordination.Redis",
        "Crawler.Messaging.RabbitMq",
        "Crawler.Messaging.Kafka",
        "Crawler.Transport.Downloader",
        "Crawler.Transport.Playwright",
    ];

    private static readonly string[] NonProductionPrefixes =
    [
        "tests/",
        "benchmarks/",
        "samples/",
    ];

    private static readonly string[] ForbiddenPackages =
    [
        "Quartz",
        "Hangfire",
        "Newtonsoft.Json",
        "HtmlAgilityPack",
        "RestSharp",
        "Furion",
        "Volo.Abp",
        "TickerQ",
        "HttpRemote",
    ];

    private static readonly SearchValues<char> FloatingVersionChars = SearchValues.Create("*[](),");

    [GeneratedRegex(
        @"\b(IRequestMiddleware|IDownloadMiddleware|IProcessorMiddleware|IPipelineMiddleware|IRequestPreparer|PrepareWith)\b",
        RegexOptions.CultureInvariant)]
    private static partial Regex ForbiddenMiddlewarePattern();

    [GeneratedRegex(@"^\d+\.\d+\.\d+(?:\.\d+)?$", RegexOptions.CultureInvariant)]
    private static partial Regex StableVersionPattern();

    [Fact]
    public void Solution_ContainsExactly30Projects_AndMatchesRepositoryCsprojFiles()
    {
        var repoRoot = FindRepositoryRoot();
        var slnxPath = Path.Combine(repoRoot, "Crawler.Framework.slnx");
        var slnxDoc = XDocument.Load(slnxPath);

        var slnxProjects = slnxDoc
            .Descendants()
            .Where(static e => e.Name.LocalName == "Project")
            .Select(static e => NormalizeRelativePath((string?)e.Attribute("Path") ?? string.Empty))
            .Where(static p => p.Length > 0)
            .ToList();

        var diskProjects = EnumerateRepositoryFiles(repoRoot, "*.csproj")
            .Select(file => NormalizeRelativePath(Path.GetRelativePath(repoRoot, file)))
            .ToList();

        var extraSolutions = EnumerateRepositoryFiles(repoRoot, "*.sln")
            .Concat(EnumerateRepositoryFiles(repoRoot, "*.slnx"))
            .Select(file => NormalizeRelativePath(Path.GetRelativePath(repoRoot, file)))
            .Where(static p => !string.Equals(p, "Crawler.Framework.slnx", StringComparison.OrdinalIgnoreCase))
            .ToList();

        var violations = new List<string>();

        if (extraSolutions.Count > 0)
        {
            violations.Add($"Unexpected extra solution files found: {string.Join(", ", extraSolutions)}");
        }

        if (slnxProjects.Count != 30)
        {
            violations.Add($"Crawler.Framework.slnx must register exactly 30 projects, found {slnxProjects.Count}.");
        }

        if (diskProjects.Count != 30)
        {
            violations.Add($"Repository must contain exactly 30 .csproj files, found {diskProjects.Count}.");
        }

        var expectedSet = new HashSet<string>(ExpectedProjects, StringComparer.OrdinalIgnoreCase);
        var slnxSet = new HashSet<string>(slnxProjects, StringComparer.OrdinalIgnoreCase);
        var diskSet = new HashSet<string>(diskProjects, StringComparer.OrdinalIgnoreCase);

        if (slnxSet.Count != slnxProjects.Count)
        {
            violations.Add("Crawler.Framework.slnx contains duplicate <Project> entries.");
        }

        foreach (var missingFromSlnx in expectedSet.Where(p => !slnxSet.Contains(p)))
        {
            violations.Add($"Missing from Crawler.Framework.slnx: {missingFromSlnx}");
        }

        foreach (var extraInSlnx in slnxSet.Where(p => !expectedSet.Contains(p)))
        {
            violations.Add($"Unexpected project in Crawler.Framework.slnx: {extraInSlnx}");
        }

        foreach (var missingOnDisk in expectedSet.Where(p => !diskSet.Contains(p)))
        {
            violations.Add($"Missing .csproj on disk: {missingOnDisk}");
        }

        foreach (var extraOnDisk in diskSet.Where(p => !expectedSet.Contains(p)))
        {
            violations.Add($"Unexpected hidden/extra .csproj on disk: {extraOnDisk}");
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void ProjectReferences_StrictlyComplyWithTechnicalSpecDependencyMatrix()
    {
        var repoRoot = FindRepositoryRoot();
        var allowedMatrix = BuildAllowedDependencyMatrix();
        var productionProjectNames = new HashSet<string>(allowedMatrix.Keys, StringComparer.OrdinalIgnoreCase);
        var graph = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        var violations = new List<string>();

        foreach (var relPath in ExpectedProjects)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            var projectName = Path.GetFileNameWithoutExtension(fullPath);
            var projectDir = Path.GetDirectoryName(fullPath)!;
            var doc = XDocument.Load(fullPath);

            var refs = new List<string>();
            graph[projectName] = refs;

            var isProduction = !IsNonProductionProject(relPath);

            foreach (var pr in doc.Descendants().Where(static e => e.Name.LocalName == "ProjectReference"))
            {
                var include = (string?)pr.Attribute("Include");
                if (string.IsNullOrWhiteSpace(include))
                {
                    violations.Add($"{projectName} has a <ProjectReference> with empty Include.");
                    continue;
                }

                var normalizedInclude = include
                    .Replace('\\', Path.DirectorySeparatorChar)
                    .Replace('/', Path.DirectorySeparatorChar);
                var targetFullPath = Path.GetFullPath(Path.Combine(projectDir, normalizedInclude));
                var targetRelPath = NormalizeRelativePath(Path.GetRelativePath(repoRoot, targetFullPath));
                var targetName = Path.GetFileNameWithoutExtension(targetFullPath);

                if (!File.Exists(targetFullPath))
                {
                    violations.Add($"{projectName} references missing project '{targetRelPath}'.");
                    continue;
                }

                if (string.Equals(projectName, targetName, StringComparison.OrdinalIgnoreCase))
                {
                    violations.Add($"{projectName} has a self-reference.");
                    continue;
                }

                refs.Add(targetName);

                if (isProduction)
                {
                    if (!productionProjectNames.Contains(targetName))
                    {
                        violations.Add(
                            $"Production project {projectName} must not reference non-production project {targetName} ({targetRelPath}).");
                        continue;
                    }

                    if (!allowedMatrix[projectName].Contains(targetName))
                    {
                        violations.Add(
                            $"Forbidden ProjectReference per TECHNICAL-SPEC.md §2.2: {projectName} -> {targetName}.");
                    }

                    if (string.Equals(projectName, "Crawler.Sdk", StringComparison.OrdinalIgnoreCase) &&
                        string.Equals(targetName, "Crawler.Generators", StringComparison.OrdinalIgnoreCase))
                    {
                        var outputItemType = GetMetadataValue(pr, "OutputItemType");
                        var refOutputAssembly = GetMetadataValue(pr, "ReferenceOutputAssembly");

                        if (!string.Equals(outputItemType, "Analyzer", StringComparison.OrdinalIgnoreCase))
                        {
                            violations.Add(
                                $"Crawler.Sdk -> Crawler.Generators must set OutputItemType=\"Analyzer\" (actual: '{outputItemType ?? "<missing>"}').");
                        }

                        if (!string.Equals(refOutputAssembly, "false", StringComparison.OrdinalIgnoreCase))
                        {
                            violations.Add(
                                $"Crawler.Sdk -> Crawler.Generators must set ReferenceOutputAssembly=\"false\" (actual: '{refOutputAssembly ?? "<missing>"}').");
                        }
                    }
                }
            }
        }

        // Verify required Hosting & Host & Sdk analyzer references exist so wiring cannot silently disappear.
        AssertHasReference(graph, "Crawler.Sdk", "Crawler.Abstractions", violations);
        AssertHasReference(graph, "Crawler.Sdk", "Crawler.Generators", violations);

        foreach (var expectedHostingRef in allowedMatrix["Crawler.Hosting"])
        {
            AssertHasReference(graph, "Crawler.Hosting", expectedHostingRef, violations);
        }

        foreach (var expectedHostRef in allowedMatrix["Crawler.Host"])
        {
            AssertHasReference(graph, "Crawler.Host", expectedHostRef, violations);
        }

        DetectCycles(graph, violations);

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void Packages_ContainNoForbiddenLibraries_AndUseCentralVersionManagement()
    {
        var repoRoot = FindRepositoryRoot();
        var propsPath = Path.Combine(repoRoot, "Directory.Packages.props");
        var propsDoc = XDocument.Load(propsPath);
        var violations = new List<string>();

        foreach (var pkg in propsDoc.Descendants().Where(static e => e.Name.LocalName == "PackageVersion"))
        {
            var id = (string?)pkg.Attribute("Include") ?? string.Empty;
            if (IsForbiddenPackage(id))
            {
                violations.Add($"Forbidden package '{id}' found in Directory.Packages.props.");
            }
        }

        foreach (var relPath in ExpectedProjects)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            var projectName = Path.GetFileNameWithoutExtension(fullPath);
            var isProduction = !IsNonProductionProject(relPath);
            var doc = XDocument.Load(fullPath);

            foreach (var pr in doc.Descendants().Where(static e => e.Name.LocalName == "PackageReference"))
            {
                var id = (string?)pr.Attribute("Include") ?? string.Empty;
                var explicitVersion = GetMetadataValue(pr, "Version");

                if (!string.IsNullOrEmpty(explicitVersion))
                {
                    violations.Add(
                        $"{projectName} must not specify inline Version='{explicitVersion}' on PackageReference '{id}' (use Directory.Packages.props).");
                }

                if (isProduction && IsForbiddenPackage(id))
                {
                    violations.Add($"Forbidden package '{id}' referenced by production project {projectName}.");
                }

                if ((string.Equals(projectName, "Crawler.Abstractions", StringComparison.OrdinalIgnoreCase) ||
                     string.Equals(projectName, "Crawler.Sdk", StringComparison.OrdinalIgnoreCase)) &&
                    id.StartsWith("Serilog", StringComparison.OrdinalIgnoreCase))
                {
                    violations.Add($"{projectName} must not directly reference Serilog package '{id}' (Design 11).");
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void DirectoryPackagesProps_ContainsNoPrereleaseOrFloatingVersions()
    {
        var repoRoot = FindRepositoryRoot();
        var propsPath = Path.Combine(repoRoot, "Directory.Packages.props");
        var propsDoc = XDocument.Load(propsPath);

        var packageVersions = propsDoc
            .Descendants()
            .Where(static e => e.Name.LocalName == "PackageVersion")
            .ToList();

        Assert.NotEmpty(packageVersions);

        var violations = new List<string>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var pkg in packageVersions)
        {
            var id = (string?)pkg.Attribute("Include") ?? string.Empty;
            var version = (string?)pkg.Attribute("Version") ?? string.Empty;

            if (string.IsNullOrWhiteSpace(id))
            {
                violations.Add("Encountered <PackageVersion> with missing Include attribute.");
                continue;
            }

            if (!seen.Add(id))
            {
                violations.Add($"Duplicate <PackageVersion> entry for '{id}'.");
            }

            if (string.IsNullOrWhiteSpace(version))
            {
                violations.Add($"Package '{id}' has an empty Version attribute.");
                continue;
            }

            if (version.Contains('-'))
            {
                violations.Add($"Prerelease package version forbidden per §2.5: '{id}' = '{version}'.");
            }

            if (version.AsSpan().ContainsAny(FloatingVersionChars))
            {
                violations.Add($"Floating or range package version forbidden per §2.5: '{id}' = '{version}'.");
            }

            if (!StableVersionPattern().IsMatch(version))
            {
                violations.Add($"Non-canonical stable version string for '{id}': '{version}'.");
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void ProductionSource_ContainsNoForbiddenMiddlewareOrPreparerTypes()
    {
        var repoRoot = FindRepositoryRoot();
        string[] rootsToScan = ["src", "adapters", "host"];
        var violations = new List<string>();

        foreach (var folder in rootsToScan)
        {
            var rootPath = Path.Combine(repoRoot, folder);
            if (!Directory.Exists(rootPath))
            {
                violations.Add($"Expected production root folder missing: {folder}");
                continue;
            }

            foreach (var csFile in EnumerateRepositoryFiles(rootPath, "*.cs"))
            {
                var content = File.ReadAllText(csFile);
                var matches = ForbiddenMiddlewarePattern().Matches(content);
                if (matches.Count > 0)
                {
                    var relPath = NormalizeRelativePath(Path.GetRelativePath(repoRoot, csFile));
                    var matchedTokens = matches
                        .Select(static m => m.Value)
                        .Distinct(StringComparer.Ordinal)
                        .OrderBy(static s => s, StringComparer.Ordinal);
                    violations.Add(
                        $"Forbidden Middleware/Preparer symbol(s) [{string.Join(", ", matchedTokens)}] found in {relPath}.");
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void AllProjects_TargetNet11Only_AndEnforceHardBuildConstraints()
    {
        var repoRoot = FindRepositoryRoot();
        var buildPropsPath = Path.Combine(repoRoot, "Directory.Build.props");
        var buildPropsDoc = XDocument.Load(buildPropsPath);
        var violations = new List<string>();

        VerifyRootProperty(buildPropsDoc, "TargetFramework", "net11.0", violations);
        VerifyRootProperty(buildPropsDoc, "LangVersion", "15.0", violations);
        VerifyRootProperty(buildPropsDoc, "Nullable", "enable", violations);
        VerifyRootProperty(buildPropsDoc, "TreatWarningsAsErrors", "true", violations);
        VerifyRootProperty(buildPropsDoc, "Deterministic", "true", violations);
        VerifyRootProperty(buildPropsDoc, "ManagePackageVersionsCentrally", "true", violations);
        VerifyRootProperty(buildPropsDoc, "RestorePackagesWithLockFile", "true", violations);

        foreach (var relPath in ExpectedProjects)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            var doc = XDocument.Load(fullPath);

            var multiTfms = doc.Descendants().Where(static e => e.Name.LocalName == "TargetFrameworks").ToList();
            if (multiTfms.Count > 0)
            {
                violations.Add($"{relPath} must not use <TargetFrameworks> multi-targeting (§2.5).");
            }

            var isGeneratorProject = string.Equals(
                relPath,
                "src/Crawler.Generators/Crawler.Generators.csproj",
                StringComparison.OrdinalIgnoreCase);

            foreach (var tfm in doc.Descendants().Where(static e => e.Name.LocalName == "TargetFramework"))
            {
                var value = tfm.Value.Trim();
                if (isGeneratorProject)
                {
                    // ADR-0001: Roslyn compiler host mandates netstandard2.0 (RS1041) solely for Crawler.Generators.
                    if (!string.Equals(value, "netstandard2.0", StringComparison.Ordinal))
                    {
                        violations.Add($"{relPath} must target netstandard2.0 per ADR-0001 (got '{value}').");
                    }

                    var allowOverride = doc.Descendants().FirstOrDefault(static e => e.Name.LocalName == "AllowGeneratorTfmOverride");
                    if (allowOverride is null || !string.Equals(allowOverride.Value.Trim(), "true", StringComparison.OrdinalIgnoreCase))
                    {
                        violations.Add($"{relPath} must set <AllowGeneratorTfmOverride>true</AllowGeneratorTfmOverride> per ADR-0001.");
                    }
                }
                else if (!string.Equals(value, "net11.0", StringComparison.Ordinal))
                {
                    violations.Add($"{relPath} overrides <TargetFramework> to '{value}' (only net11.0 is permitted).");
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    private static Dictionary<string, HashSet<string>> BuildAllowedDependencyMatrix()
    {
        var matrix = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase)
        {
            ["Crawler.Abstractions"] = new(StringComparer.OrdinalIgnoreCase),
            ["Crawler.Generators"] = new(StringComparer.OrdinalIgnoreCase),
            ["Crawler.Sdk"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions", "Crawler.Generators" },
            ["Crawler.Runtime"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Frontier"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Scheduling"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Cluster"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Transport.Http"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Assets"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Parsing"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Delivery"] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" },
            ["Crawler.Hosting"] = new(StringComparer.OrdinalIgnoreCase)
            {
                "Crawler.Abstractions",
                "Crawler.Sdk",
                "Crawler.Runtime",
                "Crawler.Frontier",
                "Crawler.Scheduling",
                "Crawler.Cluster",
                "Crawler.Transport.Http",
                "Crawler.Assets",
                "Crawler.Parsing",
                "Crawler.Delivery",
            },
            ["Crawler.Host"] = new(AdapterProjects, StringComparer.OrdinalIgnoreCase)
            {
                "Crawler.Hosting",
                "Crawler.Sdk",
                "Crawler.Abstractions",
            },
        };

        foreach (var adapter in AdapterProjects)
        {
            matrix[adapter] = new(StringComparer.OrdinalIgnoreCase) { "Crawler.Abstractions" };
        }

        return matrix;
    }

    private static void AssertHasReference(
        Dictionary<string, List<string>> graph,
        string sourceProject,
        string expectedTarget,
        List<string> violations)
    {
        if (!graph.TryGetValue(sourceProject, out var refs) ||
            !refs.Contains(expectedTarget, StringComparer.OrdinalIgnoreCase))
        {
            violations.Add($"Required ProjectReference missing: {sourceProject} -> {expectedTarget}.");
        }
    }

    private static void DetectCycles(Dictionary<string, List<string>> graph, List<string> violations)
    {
        var state = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        var path = new List<string>();

        foreach (var node in graph.Keys)
        {
            if (state.GetValueOrDefault(node) == 0)
            {
                Dfs(node, graph, state, path, violations);
            }
        }

        static void Dfs(
            string current,
            Dictionary<string, List<string>> adjacency,
            Dictionary<string, int> visitState,
            List<string> stack,
            List<string> foundViolations)
        {
            visitState[current] = 1;
            stack.Add(current);

            if (adjacency.TryGetValue(current, out var neighbors))
            {
                foreach (var next in neighbors)
                {
                    var nextState = visitState.GetValueOrDefault(next);
                    if (nextState == 1)
                    {
                        var cycleStart = stack.FindIndex(n => string.Equals(n, next, StringComparison.OrdinalIgnoreCase));
                        var cycle = stack.Skip(cycleStart).Append(next);
                        foundViolations.Add($"Circular ProjectReference detected: {string.Join(" -> ", cycle)}");
                    }
                    else if (nextState == 0)
                    {
                        Dfs(next, adjacency, visitState, stack, foundViolations);
                    }
                }
            }

            stack.RemoveAt(stack.Count - 1);
            visitState[current] = 2;
        }
    }

    private static bool IsForbiddenPackage(string packageId)
    {
        foreach (var forbidden in ForbiddenPackages)
        {
            if (string.Equals(packageId, forbidden, StringComparison.OrdinalIgnoreCase) ||
                packageId.StartsWith($"{forbidden}.", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsNonProductionProject(string normalizedRelativePath)
    {
        foreach (var prefix in NonProductionPrefixes)
        {
            if (normalizedRelativePath.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static string? GetMetadataValue(XElement element, string name)
    {
        var attr = element.Attributes().FirstOrDefault(
            a => string.Equals(a.Name.LocalName, name, StringComparison.OrdinalIgnoreCase));
        if (attr is not null)
        {
            return attr.Value.Trim();
        }

        var child = element.Elements().FirstOrDefault(
            e => string.Equals(e.Name.LocalName, name, StringComparison.OrdinalIgnoreCase));
        return child?.Value.Trim();
    }

    private static void VerifyRootProperty(XDocument doc, string propertyName, string expectedValue, List<string> violations)
    {
        var prop = doc.Descendants().FirstOrDefault(e => e.Name.LocalName == propertyName);
        if (prop is null || !string.Equals(prop.Value.Trim(), expectedValue, StringComparison.Ordinal))
        {
            violations.Add(
                $"Directory.Build.props must set <{propertyName}>{expectedValue}</{propertyName}> (actual: '{prop?.Value.Trim() ?? "<missing>"}').");
        }
    }

    private static IEnumerable<string> EnumerateRepositoryFiles(string rootDir, string searchPattern)
    {
        foreach (var file in Directory.EnumerateFiles(rootDir, searchPattern, SearchOption.AllDirectories))
        {
            var rel = NormalizeRelativePath(Path.GetRelativePath(rootDir, file));
            if (IsIgnoredBuildOrGitPath(rel))
            {
                continue;
            }

            yield return file;
        }
    }

    private static bool IsIgnoredBuildOrGitPath(string normalizedRelativePath)
    {
        foreach (var segment in normalizedRelativePath.Split('/'))
        {
            if (string.Equals(segment, ".git", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(segment, "bin", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(segment, "obj", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static string NormalizeRelativePath(string path) => path.Replace('\\', '/');

    private static string FindRepositoryRoot()
    {
        var current = new DirectoryInfo(AppContext.BaseDirectory);
        while (current is not null)
        {
            if (File.Exists(Path.Combine(current.FullName, "Crawler.Framework.slnx")))
            {
                return current.FullName;
            }

            current = current.Parent;
        }

        throw new InvalidOperationException(
            $"Could not locate repository root containing Crawler.Framework.slnx from '{AppContext.BaseDirectory}'.");
    }
}
