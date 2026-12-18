using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Identifiers;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed partial class DeploymentAndBenchmarkGovernanceTests
{
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly string[] RequiredComposeFiles =
    [
        "deploy/compose/Dockerfile",
        "deploy/compose/docker-compose.local.yml",
        "deploy/compose/docker-compose.central.yml",
        "deploy/compose/docker-compose.cluster.yml",
        "deploy/compose/docker-compose.observability.yml",
        "deploy/compose/otel-collector-config.yaml",
        "deploy/compose/prometheus.yml",
    ];

    private static readonly string[] RequiredKubernetesFiles =
    [
        "deploy/kubernetes/base/kustomization.yaml",
        "deploy/kubernetes/base/namespace.yaml",
        "deploy/kubernetes/base/configmap.yaml",
        "deploy/kubernetes/base/deployment-api.yaml",
        "deploy/kubernetes/base/deployment-coordinator.yaml",
        "deploy/kubernetes/base/deployment-worker-http.yaml",
        "deploy/kubernetes/base/deployment-worker-asset.yaml",
        "deploy/kubernetes/base/service-api.yaml",
        "deploy/kubernetes/base/service-grpc.yaml",
        "deploy/kubernetes/base/pdb.yaml",
        "deploy/kubernetes/base/hpa-worker.yaml",
    ];

    private static readonly string[] RequiredConfigFiles =
    [
        "deploy/config/appsettings.embedded.json",
        "deploy/config/appsettings.central.json",
        "deploy/config/appsettings.cluster.json",
        "deploy/config/crawler-config.schema.json",
    ];

    private static readonly string[] KubernetesDeployments =
    [
        "deploy/kubernetes/base/deployment-api.yaml",
        "deploy/kubernetes/base/deployment-coordinator.yaml",
        "deploy/kubernetes/base/deployment-worker-http.yaml",
        "deploy/kubernetes/base/deployment-worker-asset.yaml",
    ];

    private static readonly string[] KubernetesWorkerDeployments =
    [
        "deploy/kubernetes/base/deployment-worker-http.yaml",
        "deploy/kubernetes/base/deployment-worker-asset.yaml",
    ];

    [GeneratedRegex(@"(?:^|\s)(?:image:\s*|FROM\s+)(?<imgRef>[^\s#]+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ContainerImagePattern();

    [GeneratedRegex(@"^\s*newTag\s*:\s*[""']?(?<tag>[^""'#\s]+)[""']?", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex KustomizeNewTagPattern();

    [GeneratedRegex(@"Password=(?<val>[^;\s""']+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ConnectionStringPasswordPattern();

    [GeneratedRegex(@"amqp://[^:\s""']+:?(?<val>[^@\s""']+)@", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex AmqpCredentialPattern();

    [GeneratedRegex(@"^\s*[""']?(?<key>[A-Za-z0-9_.-]*(?:PASSWORD|DEFAULT_PASS|SECRET_?KEY|ACCESS_?KEY|ADMIN_?TOKEN|API_?TOKEN|BEARER_?TOKEN|SECRET)[A-Za-z0-9_.-]*)[""']?\s*:\s*[""']?(?<val>[^""'#\r\n]+?)[""']?\s*,?\s*$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex SensitiveKeyValuePattern();

    [Fact]
    public void RequiredDeploymentConfigsAndCiFiles_Exist_AreValidUtf8_AndValidJson()
    {
        var repoRoot = FindRepositoryRoot();
        var allRequired = RequiredComposeFiles
            .Concat(RequiredKubernetesFiles)
            .Concat(RequiredConfigFiles)
            .Concat([".github/workflows/ci.yml", "scripts/verify.ps1"])
            .ToArray();

        var violations = new List<string>();
        foreach (var relPath in allRequired)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            if (!File.Exists(fullPath))
            {
                violations.Add($"Missing required deployment/governance file: {relPath}");
                continue;
            }

            var bytes = File.ReadAllBytes(fullPath);
            if (bytes.Length == 0)
            {
                violations.Add($"Required file is empty: {relPath}");
                continue;
            }

            string text;
            try
            {
                text = StrictUtf8.GetString(bytes);
            }
            catch (DecoderFallbackException ex)
            {
                violations.Add($"Invalid UTF-8 encoding in {relPath}: {ex.Message}");
                continue;
            }

            if (relPath.EndsWith(".json", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    using var doc = JsonDocument.Parse(text);
                    if (doc.RootElement.ValueKind != JsonValueKind.Object)
                    {
                        violations.Add($"JSON file {relPath} must have a root JSON object.");
                        continue;
                    }

                    if (relPath.EndsWith("crawler-config.schema.json", StringComparison.OrdinalIgnoreCase))
                    {
                        if (!doc.RootElement.TryGetProperty("$schema", out _) ||
                            !doc.RootElement.TryGetProperty("properties", out _))
                        {
                            violations.Add($"{relPath} must declare '$schema' and 'properties'.");
                        }
                    }
                    else
                    {
                        if (!doc.RootElement.TryGetProperty("Logging", out var logging) ||
                            !logging.TryGetProperty("Provider", out var provider) ||
                            !string.Equals(provider.GetString(), "Serilog", StringComparison.Ordinal))
                        {
                            violations.Add($"{relPath} must configure Logging.Provider = \"Serilog\" (Design 11 §1).");
                        }
                    }
                }
                catch (JsonException ex)
                {
                    violations.Add($"Invalid JSON in {relPath}: {ex.Message}");
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void DeploymentManifests_UsePinnedContainerImageTags_AndZeroLatestTags()
    {
        var repoRoot = FindRepositoryRoot();
        var targets = RequiredComposeFiles
            .Where(static p => p.EndsWith("Dockerfile", StringComparison.Ordinal) || p.EndsWith(".yml", StringComparison.OrdinalIgnoreCase))
            .Concat(RequiredKubernetesFiles)
            .ToArray();

        var violations = new List<string>();
        var totalImagesChecked = 0;

        foreach (var relPath in targets)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            var lines = File.ReadAllLines(fullPath, StrictUtf8);

            for (var lineNum = 0; lineNum < lines.Length; lineNum++)
            {
                var line = lines[lineNum];
                var trimmed = line.TrimStart();
                if (trimmed.StartsWith('#'))
                {
                    continue;
                }

                var newTagMatch = KustomizeNewTagPattern().Match(line);
                if (newTagMatch.Success)
                {
                    var newTag = newTagMatch.Groups["tag"].Value;
                    if (string.Equals(newTag, "latest", StringComparison.OrdinalIgnoreCase))
                    {
                        violations.Add($"Forbidden Kustomize 'newTag: latest' at {relPath}:{lineNum + 1}.");
                    }
                }

                var match = ContainerImagePattern().Match(line);
                if (!match.Success)
                {
                    continue;
                }

                var imgRef = match.Groups["imgRef"].Value.Trim('"', '\'');
                if (string.Equals(imgRef, "build", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                totalImagesChecked++;
                if (imgRef.EndsWith(":latest", StringComparison.OrdinalIgnoreCase))
                {
                    violations.Add($"Forbidden ':latest' image tag '{imgRef}' at {relPath}:{lineNum + 1}.");
                }
                else if (!imgRef.Contains(':', StringComparison.Ordinal) && !imgRef.Contains("@sha256:", StringComparison.Ordinal))
                {
                    violations.Add($"Unpinned container image '{imgRef}' (missing explicit tag or digest) at {relPath}:{lineNum + 1}.");
                }
            }
        }

        Assert.True(totalImagesChecked >= 10, $"Expected to inspect at least 10 container image references, found {totalImagesChecked}.");
        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void DeploymentManifestsConfigsAndCi_ContainZeroHardcodedSecrets()
    {
        var repoRoot = FindRepositoryRoot();
        var filesToScan = RequiredComposeFiles
            .Concat(RequiredKubernetesFiles)
            .Concat(RequiredConfigFiles)
            .Concat([".github/workflows/ci.yml"])
            .ToArray();

        var violations = new List<string>();

        foreach (var relPath in filesToScan)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            var lines = File.ReadAllLines(fullPath, StrictUtf8);

            for (var lineNum = 0; lineNum < lines.Length; lineNum++)
            {
                var line = lines[lineNum];
                var trimmed = line.TrimStart();
                if (trimmed.StartsWith('#'))
                {
                    continue;
                }

                foreach (Match pwMatch in ConnectionStringPasswordPattern().Matches(line))
                {
                    var val = pwMatch.Groups["val"].Value;
                    if (!IsSafeSecretPlaceholder(val))
                    {
                        violations.Add($"Hardcoded DB password literal '{val}' at {relPath}:{lineNum + 1}.");
                    }
                }

                foreach (Match amqpMatch in AmqpCredentialPattern().Matches(line))
                {
                    var val = amqpMatch.Groups["val"].Value;
                    if (!IsSafeSecretPlaceholder(val))
                    {
                        violations.Add($"Hardcoded AMQP credential literal at {relPath}:{lineNum + 1}.");
                    }
                }

                var kvMatch = SensitiveKeyValuePattern().Match(line);
                if (kvMatch.Success)
                {
                    var key = kvMatch.Groups["key"].Value;
                    var val = kvMatch.Groups["val"].Value.Trim();

                    // Allow JSON schema property declarations (`"SecretKey": {` or `"type": "string"`).
                    if (val is "{" or "[" ||
                        relPath.EndsWith(".schema.json", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    // Allow Kubernetes secretKeyRef key names (`key: operator-api-token`) and volume mounts (`metrics_bearer_token`).
                    if (string.Equals(key, "key", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (!IsSafeSecretPlaceholder(val))
                    {
                        violations.Add($"Potential hardcoded secret for '{key}' at {relPath}:{lineNum + 1} (value='{val}').");
                    }
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void KubernetesDeployments_EnforceProbesResourcesSecurityContextAntiAffinityAndWorkerPreStop()
    {
        var repoRoot = FindRepositoryRoot();
        var violations = new List<string>();

        foreach (var relPath in KubernetesDeployments)
        {
            var fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            var content = File.ReadAllText(fullPath, StrictUtf8);

            AssertContainsToken(relPath, content, "livenessProbe:", violations);
            AssertContainsToken(relPath, content, "/health/live", violations);
            AssertContainsToken(relPath, content, "readinessProbe:", violations);
            AssertContainsToken(relPath, content, "/health/ready", violations);
            AssertContainsToken(relPath, content, "resources:", violations);
            AssertContainsToken(relPath, content, "requests:", violations);
            AssertContainsToken(relPath, content, "limits:", violations);
            AssertContainsToken(relPath, content, "runAsNonRoot: true", violations);
            AssertContainsToken(relPath, content, "readOnlyRootFilesystem: true", violations);
            AssertContainsToken(relPath, content, "allowPrivilegeEscalation: false", violations);
            AssertContainsToken(relPath, content, "podAntiAffinity:", violations);
            AssertContainsToken(relPath, content, "secretKeyRef:", violations);
        }

        foreach (var workerPath in KubernetesWorkerDeployments)
        {
            var fullPath = Path.Combine(repoRoot, workerPath.Replace('/', Path.DirectorySeparatorChar));
            var content = File.ReadAllText(fullPath, StrictUtf8);

            AssertContainsToken(workerPath, content, "preStop:", violations);
            AssertContainsToken(workerPath, content, "worker drain", violations);
            AssertContainsToken(workerPath, content, "sleep ", violations);
            if (content.Contains("|| true", StringComparison.Ordinal))
            {
                violations.Add($"{workerPath} must not silently swallow worker drain errors with '|| true'.");
            }
        }

        var serviceApiPath = Path.Combine(repoRoot, "deploy", "kubernetes", "base", "service-api.yaml");
        var serviceApi = File.ReadAllText(serviceApiPath, StrictUtf8);
        AssertContainsToken("deploy/kubernetes/base/service-api.yaml", serviceApi, "port: 5080", violations);
        AssertContainsToken("deploy/kubernetes/base/service-api.yaml", serviceApi, "port: 5081", violations);

        var kustomizationPath = Path.Combine(repoRoot, "deploy", "kubernetes", "base", "kustomization.yaml");
        var kustomization = File.ReadAllText(kustomizationPath, StrictUtf8);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "deployment-api.yaml", violations);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "deployment-coordinator.yaml", violations);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "deployment-worker-http.yaml", violations);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "deployment-worker-asset.yaml", violations);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "pdb.yaml", violations);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "hpa-worker.yaml", violations);
        AssertContainsToken("deploy/kubernetes/base/kustomization.yaml", kustomization, "HA", violations);
        if (kustomization.Contains("commonLabels:", StringComparison.Ordinal))
        {
            violations.Add("deploy/kubernetes/base/kustomization.yaml must use Kustomize v5+ 'labels:' instead of deprecated 'commonLabels:'.");
        }

        var dockerfilePath = Path.Combine(repoRoot, "deploy", "compose", "Dockerfile");
        var dockerfile = File.ReadAllText(dockerfilePath, StrictUtf8);
        AssertContainsToken("deploy/compose/Dockerfile", dockerfile, "HEALTHCHECK", violations);
        AssertContainsToken("deploy/compose/Dockerfile", dockerfile, "/health/live", violations);
        AssertContainsToken("deploy/compose/Dockerfile", dockerfile, "USER ", violations);
        AssertContainsToken("deploy/compose/Dockerfile", dockerfile, "Crawler.Host.dll", violations);

        var ciPath = Path.Combine(repoRoot, ".github", "workflows", "ci.yml");
        var ciContent = File.ReadAllText(ciPath, StrictUtf8);
        AssertContainsToken(".github/workflows/ci.yml", ciContent, "11.0.101", violations);
        AssertContainsToken(".github/workflows/ci.yml", ciContent, "--locked-mode", violations);
        AssertContainsToken(".github/workflows/ci.yml", ciContent, "Crawler.Samples", violations);

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void TaskDescriptor_SizeIsStrictlyAtMost48Bytes_P05()
    {
        var size = Unsafe.SizeOf<TaskDescriptor>();
        Assert.True(size <= 48, $"P05 violated: TaskDescriptor size is {size} bytes (> 48 bytes).");
        Assert.Equal(48, size);
    }

    private static bool IsSafeSecretPlaceholder(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return true;
        }

        if (value.Contains("${", StringComparison.Ordinal) ||
            value.Contains("CHANGE_ME_VIA_ENV", StringComparison.Ordinal) ||
            value.Contains("secretKeyRef", StringComparison.Ordinal) ||
            value.Contains("secrets.", StringComparison.Ordinal))
        {
            return true;
        }

        // Allow symbolic env var names (ALL_CAPS_WITH_UNDERSCORES) or file paths like `/etc/prometheus/secrets/...`.
        if (value.StartsWith('/') || value.StartsWith("CRAWLER_", StringComparison.Ordinal))
        {
            return true;
        }

        return false;
    }

    private static void AssertContainsToken(string relPath, string content, string requiredToken, List<string> violations)
    {
        if (!content.Contains(requiredToken, StringComparison.Ordinal))
        {
            violations.Add($"{relPath} is missing required governance token '{requiredToken}'.");
        }
    }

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

        throw new InvalidOperationException("Could not locate repository root containing Crawler.Framework.slnx.");
    }
}
