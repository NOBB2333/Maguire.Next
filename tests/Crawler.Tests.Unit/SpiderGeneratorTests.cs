using System.Collections.Immutable;
using System.Reflection;
using System.Runtime.Loader;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Generators;
using Crawler.Sdk.Attributes;
using Crawler.Sdk.Context;
using Crawler.Sdk.Http;
using Crawler.Sdk.Registration;
using Crawler.Sdk.Serialization;
using Crawler.Sdk.Spiders;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace Crawler.Tests.Unit;

public sealed class SpiderGeneratorTests
{
    [Fact]
    public async Task ValidSpider_GeneratesAssemblyScopedZeroReflectionRegistry_CompilesCleanly_AndExecutes()
    {
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Http;
            using Crawler.Sdk.Spiders;

            namespace SamplePkg;

            public sealed record PriceInput(string Sku);
            public sealed record PriceOutput(string Sku, decimal Amount);
            public sealed class RecursiveDto : IComparable<RecursiveDto>
            {
                public string Name { get; set; } = string.Empty;
                public int CompareTo(RecursiveDto? other) => string.CompareOrdinal(Name, other?.Name);
            }

            [Spider("sample.catalog", Version = "2.1.0", Capabilities = new[] { "http", "assets" })]
            public sealed class CatalogSpider : Spider
            {
                [SpiderOperation("price.query", SchemaVersion = 2, Idempotency = IdempotencyClass.SafeIdempotent)]
                public ValueTask<PriceOutput> QueryPriceAsync(PriceInput input, CrawlContext ctx, CancellationToken ct) =>
                    ValueTask.FromResult(new PriceOutput(input.Sku, 42.50m));

                [SpiderOperation("recursive.ok")]
                public ValueTask<RecursiveDto> EchoRecursiveAsync(RecursiveDto input, CrawlContext ctx) =>
                    ValueTask.FromResult(input);

                [SpiderOperation("ping", IsPublic = false)]
                public Task PingAsync(CrawlContext ctx) => Task.CompletedTask;

                [CrawlHandler("parse.page")]
                public async ValueTask ParsePageAsync(CrawlResponse response, CrawlContext ctx, CancellationToken ct)
                {
                    var text = await response.ReadUtf8StringAsync(ct: ct);
                    await ctx.EmitResultAsync(new PriceOutput(text, 1.00m), ct: ct);
                }

                [CrawlHandler("parse.legacy")]
                public Task ParseLegacyAsync(CrawlResponse response, CrawlContext ctx) => Task.CompletedTask;
            }
            """;

        var (compilation, diagnostics, generatedTrees) = RunGenerator(source, assemblyName: "Sample.Catalog.Pkg");

        Assert.Empty(diagnostics);
        var generatedTree = Assert.Single(generatedTrees);
        var generatedCode = generatedTree.GetText().ToString();
        Assert.Contains("namespace Crawler.Generated.Sample_Catalog_Pkg;", generatedCode, StringComparison.Ordinal);
        Assert.Contains("[assembly: global::Crawler.Sdk.Registration.SpiderRegistrationAttribute(typeof(global::Crawler.Generated.Sample_Catalog_Pkg.GeneratedSpiderRegistry))]", generatedCode, StringComparison.Ordinal);
        Assert.Contains("var typedSpider = (global::SamplePkg.CatalogSpider)spider;", generatedCode, StringComparison.Ordinal);
        Assert.Contains("await typedSpider.QueryPriceAsync(input, context, ct)", generatedCode, StringComparison.Ordinal);
        Assert.Contains("((global::SamplePkg.CatalogSpider)spider).ParsePageAsync(response, context, ct)", generatedCode, StringComparison.Ordinal);
        Assert.DoesNotContain("MethodInfo", generatedCode, StringComparison.Ordinal);
        Assert.DoesNotContain("Activator.CreateInstance", generatedCode, StringComparison.Ordinal);

        var peBytes = EmitPeBytes(compilation);
        var alc = new AssemblyLoadContext("GenTestAlc", isCollectible: true);
        try
        {
            using var peStream = new MemoryStream(peBytes);
            var assembly = alc.LoadFromStream(peStream);

            var registry = new SpiderRegistrationRegistry();
            Assert.True(registry.RegisterFromAssembly(assembly));

            var spiderId = new SpiderId("sample.catalog");
            Assert.True(registry.TryGetRegisteredSpider(spiderId, out var registeredSpider));
            Assert.NotNull(registeredSpider);
            Assert.Equal("2.1.0", registeredSpider!.Definition.PackageVersion.Version);
            Assert.Equal(3, registeredSpider.Operations.Count);
            Assert.Equal(2, registeredSpider.Handlers.Count);

            var spiderInstance = registeredSpider.Factory(null);
            var crawlCtx = CreateTestContext(spiderId, registeredSpider.Definition.PackageVersion.ContentHash);

            // Invoke typed operation with input + return value.
            var op = registeredSpider.Operations["price.query"];
            Assert.True(op.HasReturnValue);
            Assert.Equal(2, op.Descriptor.SchemaVersion);
            var inputBytes = Encoding.UTF8.GetBytes("{\"sku\":\"SKU-99\"}");
            var outputBytes = await op.Invoker(spiderInstance, inputBytes, crawlCtx, CancellationToken.None);
            var outputJson = Encoding.UTF8.GetString(outputBytes.Span);
            Assert.Contains("SKU-99", outputJson, StringComparison.Ordinal);
            Assert.Contains("42.5", outputJson, StringComparison.Ordinal);

            // Invoke void Task operation without input.
            var pingOp = registeredSpider.Operations["ping"];
            Assert.False(pingOp.HasReturnValue);
            var emptyOut = await pingOp.Invoker(spiderInstance, ReadOnlyMemory<byte>.Empty, crawlCtx, CancellationToken.None);
            Assert.True(emptyOut.IsEmpty);

            // Invoke handler with CrawlResponse.
            var handler = registeredSpider.Handlers["parse.page"];
            using var ms = new MemoryStream(Encoding.UTF8.GetBytes("SKU-FROM-PAGE"));
            await using var response = new CrawlResponse(
                new TransportMetadata(200, new Uri("https://source.local/p")),
                new StreamingResponseBody(ms));
            await handler.Invoker(spiderInstance, response, crawlCtx, CancellationToken.None);

            var effects = crawlCtx.CollectEffects();
            Assert.Single(effects.Results);
            Assert.Contains("SKU-FROM-PAGE", Encoding.UTF8.GetString(effects.Results[0].PayloadUtf8.Span), StringComparison.Ordinal);
        }
        finally
        {
            alc.Unload();
        }
    }

    [Fact]
    public void MultiAssemblyReferencing_CompilesWithoutGeneratedTypeCollision_AndRegistersBothViaAssemblyAttribute()
    {
        const string sourceA = """
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace PkgA;

            [Spider("alpha.spider", Version = "1.0.0")]
            public sealed class AlphaSpider : Spider
            {
                [SpiderOperation("alpha.op")]
                public ValueTask RunAsync(CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        const string sourceB = """
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace PkgB;

            [Spider("beta.spider", Version = "1.0.0")]
            public sealed class BetaSpider : Spider
            {
                [SpiderOperation("beta.op")]
                public ValueTask RunAsync(CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        var (compA, diagsA, _) = RunGenerator(sourceA, assemblyName: "123.Pkg.Alpha");
        Assert.Empty(diagsA);
        var bytesA = EmitPeBytes(compA);

        var (compB, diagsB, _) = RunGenerator(
            sourceB,
            assemblyName: "Pkg.Beta",
            extraReferences: [MetadataReference.CreateFromImage(bytesA)]);
        Assert.Empty(diagsB);
        var bytesB = EmitPeBytes(compB); // Zero CS0433/CS0436 collisions!

        var alc = new AssemblyLoadContext("MultiAsmAlc", isCollectible: true);
        try
        {
            var asmA = alc.LoadFromStream(new MemoryStream(bytesA));
            var asmB = alc.LoadFromStream(new MemoryStream(bytesB));

            var registry = new SpiderRegistrationRegistry();
            Assert.True(registry.RegisterFromAssembly(asmA));
            Assert.True(registry.RegisterFromAssembly(asmB));
            Assert.Equal(2, registry.GetSpiders().Count);
            Assert.True(registry.TryGetRegisteredOperation(new SpiderId("alpha.spider"), "alpha.op", out _));
            Assert.True(registry.TryGetRegisteredOperation(new SpiderId("beta.spider"), "beta.op", out _));
        }
        finally
        {
            alc.Unload();
        }
    }

    [Fact]
    public void MultiSpiderPackage_SharesSingleCompilationPackageVersionKey_SupportsOverride_AndReactsToSchemaChanges()
    {
        static string BuildSource(string extraCap, bool isPublic) => $$"""
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace NsOne
            {
                [Spider("pkg.one", Version = "1.5.0", Capabilities = new[] { "http"{{extraCap}} })]
                public sealed class OneSpider : Spider
                {
                    [SpiderOperation("one.op", IsPublic = {{(isPublic ? "true" : "false")}})]
                    public ValueTask RunAsync(CrawlContext ctx) => ValueTask.CompletedTask;
                }
            }

            namespace NsTwo
            {
                [Spider("pkg.two", Version = "1.5.0", Capabilities = new[] { "http" })]
                public sealed class TwoSpider : Spider
                {
                    [SpiderOperation("two.op")]
                    public ValueTask RunAsync(CrawlContext ctx) => ValueTask.CompletedTask;
                }
            }
            """;

        var (compBase, diagsBase, _) = RunGenerator(BuildSource(string.Empty, isPublic: true), assemblyName: "Multi.Pkg");
        Assert.Empty(diagsBase);
        var bytesBase = EmitPeBytes(compBase);

        var (compCapChanged, _, _) = RunGenerator(BuildSource(", \"assets\"", isPublic: true), assemblyName: "Multi.Pkg");
        var bytesCapChanged = EmitPeBytes(compCapChanged);

        var (compVisChanged, _, _) = RunGenerator(BuildSource(string.Empty, isPublic: false), assemblyName: "Multi.Pkg");
        var bytesVisChanged = EmitPeBytes(compVisChanged);

        var alcBase = new AssemblyLoadContext("SharedHashBase", isCollectible: true);
        var alcCap = new AssemblyLoadContext("SharedHashCap", isCollectible: true);
        var alcVis = new AssemblyLoadContext("SharedHashVis", isCollectible: true);
        try
        {
            var asmBase = alcBase.LoadFromStream(new MemoryStream(bytesBase));
            var regBase = new SpiderRegistrationRegistry();
            Assert.True(regBase.RegisterFromAssembly(asmBase));

            Assert.True(regBase.TryGetSpider(new SpiderId("pkg.one"), out var def1));
            Assert.True(regBase.TryGetSpider(new SpiderId("pkg.two"), out var def2));
            Assert.Equal(def1!.PackageVersion, def2!.PackageVersion);

            // PackageVersionOverride stamps real artifact SHA-256 on all Spiders in package.
            var artifactOverride = new PackageVersionKey("Multi.Pkg", "1.5.0", "real-artifact-sha256-digest");
            var regOverride = new SpiderRegistrationRegistry();
            Assert.True(regOverride.RegisterFromAssembly(asmBase, artifactOverride));
            Assert.True(regOverride.TryGetSpider(new SpiderId("pkg.one"), out var ov1));
            Assert.True(regOverride.TryGetSpider(new SpiderId("pkg.two"), out var ov2));
            Assert.Equal(artifactOverride, ov1!.PackageVersion);
            Assert.Equal(artifactOverride, ov2!.PackageVersion);

            // Capability and IsPublic changes must invalidate the compilation schema hash.
            var asmCap = alcCap.LoadFromStream(new MemoryStream(bytesCapChanged));
            var regCap = new SpiderRegistrationRegistry();
            regCap.RegisterFromAssembly(asmCap);
            regCap.TryGetSpider(new SpiderId("pkg.one"), out var defCap);
            Assert.NotEqual(def1.PackageVersion.ContentHash, defCap!.PackageVersion.ContentHash);

            var asmVis = alcVis.LoadFromStream(new MemoryStream(bytesVisChanged));
            var regVis = new SpiderRegistrationRegistry();
            regVis.RegisterFromAssembly(asmVis);
            regVis.TryGetSpider(new SpiderId("pkg.one"), out var defVis);
            Assert.NotEqual(def1.PackageVersion.ContentHash, defVis!.PackageVersion.ContentHash);
        }
        finally
        {
            alcBase.Unload();
            alcCap.Unload();
            alcVis.Unload();
        }
    }

    [Fact]
    public void IncrementalGenerator_HitsCodegenCache_WhenOnlyCommentsOrBlankLinesChange()
    {
        const string initialSource = """
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace CacheTest;

            [Spider("cache.spider", Version = "1.0.0")]
            public sealed class CacheSpider : Spider
            {
                [SpiderOperation("op.one")]
                public ValueTask RunAsync(CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        const string editedSource = "// Comment added above spider\n\n\n" + initialSource;

        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var tree1 = CSharpSyntaxTree.ParseText(initialSource, parseOptions, path: "CacheSpider.cs");
        var tree2 = CSharpSyntaxTree.ParseText(editedSource, parseOptions, path: "CacheSpider.cs");

        var references = CollectMetadataReferences();
        var comp1 = CSharpCompilation.Create(
            "CacheTestAssembly",
            [tree1],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        IIncrementalGenerator generator = new SpiderRegistrationGenerator();
        var driver = CSharpGeneratorDriver.Create(
            generators: [generator.AsSourceGenerator()],
            parseOptions: parseOptions,
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

        driver = (CSharpGeneratorDriver)driver.RunGenerators(comp1);
        var comp2 = comp1.ReplaceSyntaxTree(tree1, tree2);
        driver = (CSharpGeneratorDriver)driver.RunGenerators(comp2);

        var runResult = driver.GetRunResult().Results[0];
        var codegenSteps = runResult.TrackedSteps["SpiderCodegenModel"];
        Assert.NotEmpty(codegenSteps);
        Assert.All(
            codegenSteps.SelectMany(static s => s.Outputs),
            static o => Assert.True(
                o.Reason is IncrementalStepRunReason.Unchanged or IncrementalStepRunReason.Cached,
                $"Expected Unchanged or Cached for comment-only edit, got {o.Reason}."));

        var collectionSteps = runResult.TrackedSteps["SpiderCodegenCollection"];
        Assert.All(
            collectionSteps.SelectMany(static s => s.Outputs),
            static o => Assert.True(
                o.Reason is IncrementalStepRunReason.Unchanged or IncrementalStepRunReason.Cached,
                $"Expected Unchanged or Cached on collected codegen model, got {o.Reason}."));
    }

    [Fact]
    public void DuplicateSpiderId_ReportsCRAWL001()
    {
        const string source = """
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Spiders;

            namespace TestNs;

            [Spider("dup.spider")]
            public sealed class FirstSpider : Spider { }

            [Spider("dup.spider")]
            public sealed class SecondSpider : Spider { }
            """;

        var (_, diagnostics, _) = RunGenerator(source);
        var diag = Assert.Single(diagnostics, static d => d.Id == "CRAWL001");
        Assert.Equal(DiagnosticSeverity.Error, diag.Severity);
    }

    [Fact]
    public void DuplicateOperationId_ReportsCRAWL002()
    {
        const string source = """
            using System.Threading.Tasks;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace TestNs;

            [Spider("op.dup.spider")]
            public sealed class OpDupSpider : Spider
            {
                [SpiderOperation("same.op")]
                public ValueTask OneAsync(CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("same.op")]
                public ValueTask TwoAsync(CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        var (_, diagnostics, _) = RunGenerator(source);
        var diag = Assert.Single(diagnostics, static d => d.Id == "CRAWL002");
        Assert.Equal(DiagnosticSeverity.Error, diag.Severity);
    }

    [Fact]
    public void DuplicateHandlerId_ReportsCRAWL003()
    {
        const string source = """
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace TestNs;

            [Spider("handler.dup.spider")]
            public sealed class HandlerDupSpider : Spider
            {
                [CrawlHandler("same.handler")]
                public ValueTask OneAsync(CrawlResponse response, CrawlContext ctx) => ValueTask.CompletedTask;

                [CrawlHandler("same.handler")]
                public ValueTask TwoAsync(CrawlResponse response, CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        var (_, diagnostics, _) = RunGenerator(source);
        var diag = Assert.Single(diagnostics, static d => d.Id == "CRAWL003");
        Assert.Equal(DiagnosticSeverity.Error, diag.Severity);
    }

    [Fact]
    public void InvalidOperationAndHandlerSignatures_IncludingNestedForbiddenPayloads_ReportCRAWL004()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.IO;
            using System.Threading;
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Http;
            using Crawler.Sdk.Spiders;

            namespace TestNs;

            [Spider("bad.sig.spider")]
            public sealed class BadSigSpider : Spider
            {
                [SpiderOperation("op.void")]
                public void VoidOp(CrawlContext ctx) { }

                [SpiderOperation("op.static")]
                public static ValueTask StaticOp(CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.private")]
                private ValueTask PrivateOp(CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.stream")]
                public ValueTask StreamInputOp(Stream bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.delegate")]
                public ValueTask DelegateInputOp(Action bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.stream.array")]
                public ValueTask StreamArrayOp(Stream[] bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.list.action")]
                public ValueTask ListActionOp(List<Action> bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.nullable.ct")]
                public ValueTask NullableCtOp(CancellationToken? bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.crawl.client")]
                public ValueTask ClientInputOp(ICrawlClient bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.dynamic")]
                public ValueTask DynamicInputOp(dynamic bad, CrawlContext ctx) => ValueTask.CompletedTask;

                [SpiderOperation("op.async.enum.ret")]
                public ValueTask<IAsyncEnumerable<string>> BadReturnOp(CrawlContext ctx) => default;

                [CrawlHandler("handler.generic.ret")]
                public ValueTask<int> BadHandlerReturn(CrawlResponse r, CrawlContext ctx) => ValueTask.FromResult(1);

                [CrawlHandler("handler.wrong.params")]
                public ValueTask BadHandlerParams(CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        var (_, diagnostics, _) = RunGenerator(source);
        var crawl004 = diagnostics.Where(static d => d.Id == "CRAWL004").ToList();
        Assert.Equal(13, crawl004.Count);
        Assert.All(crawl004, static d => Assert.Equal(DiagnosticSeverity.Error, d.Severity));
    }

    [Fact]
    public void InvalidIdentifierAndVersionFormats_ReportCRAWL005()
    {
        const string source = """
            using System.Threading.Tasks;
            using Crawler.Abstractions.Execution;
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Context;
            using Crawler.Sdk.Spiders;

            namespace TestNs;

            [Spider("bad spider/id")]
            public sealed class BadIdSpider : Spider { }

            [Spider("bad.version.spider", Version = "  ")]
            public sealed class BadVersionSpider : Spider { }

            [Spider("bad.ctrl.version", Version = "1.0\n2")]
            public sealed class BadCtrlVersionSpider : Spider { }

            [Spider("valid.spider")]
            public sealed class ValidSpiderWithBadMembers : Spider
            {
                [SpiderOperation("")]
                public ValueTask EmptyOp(CrawlContext ctx) => ValueTask.CompletedTask;

                [CrawlHandler("-leading-dash")]
                public ValueTask BadHandler(CrawlResponse r, CrawlContext ctx) => ValueTask.CompletedTask;
            }
            """;

        var (_, diagnostics, _) = RunGenerator(source);
        var crawl005 = diagnostics.Where(static d => d.Id == "CRAWL005").ToList();
        Assert.Equal(5, crawl005.Count);
        Assert.All(crawl005, static d => Assert.Equal(DiagnosticSeverity.Error, d.Severity));
    }

    [Fact]
    public void AbstractOrNonPublicOrInvalidSpiderClasses_ReportCRAWL006()
    {
        const string source = """
            using Crawler.Sdk.Attributes;
            using Crawler.Sdk.Spiders;

            namespace TestNs;

            [Spider("abstract.spider")]
            public abstract class AbstractSpider : Spider { }

            [Spider("internal.spider")]
            internal sealed class InternalSpider : Spider { }

            [Spider("not.spider.base")]
            public sealed class NotASpider { }

            [Spider("no.default.ctor")]
            public sealed class NoDefaultCtorSpider : Spider
            {
                public NoDefaultCtorSpider(int required) { _ = required; }
            }
            """;

        var (_, diagnostics, _) = RunGenerator(source);
        var crawl006 = diagnostics.Where(static d => d.Id == "CRAWL006").ToList();
        Assert.True(crawl006.Count >= 4, $"Expected at least 4 CRAWL006 diagnostics, got {crawl006.Count}.");
        Assert.All(crawl006, static d => Assert.Equal(DiagnosticSeverity.Error, d.Severity));
    }

    private static (Compilation OutputCompilation, ImmutableArray<Diagnostic> Diagnostics, ImmutableArray<SyntaxTree> GeneratedTrees)
        RunGenerator(
            string sourceCode,
            string assemblyName = "GeneratorTestAssembly",
            IEnumerable<MetadataReference>? extraReferences = null)
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var syntaxTree = CSharpSyntaxTree.ParseText(sourceCode, parseOptions);

        var references = CollectMetadataReferences();
        if (extraReferences is not null)
        {
            references.AddRange(extraReferences);
        }

        var compilation = CSharpCompilation.Create(
            assemblyName: assemblyName,
            syntaxTrees: [syntaxTree],
            references: references,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        IIncrementalGenerator generator = new SpiderRegistrationGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [generator.AsSourceGenerator()],
            parseOptions: parseOptions);

        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var outputCompilation, out var diagnostics);
        var runResult = driver.GetRunResult();

        return (outputCompilation, diagnostics, runResult.GeneratedTrees);
    }

    private static byte[] EmitPeBytes(Compilation compilation)
    {
        using var peStream = new MemoryStream();
        var emitResult = compilation.Emit(peStream);
        Assert.True(
            emitResult.Success,
            string.Join(Environment.NewLine, emitResult.Diagnostics.Select(static d => d.ToString())));
        return peStream.ToArray();
    }

    private static List<MetadataReference> CollectMetadataReferences()
    {
        var refs = new List<MetadataReference>();
        var loadedPaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        void AddAssembly(Assembly asm)
        {
            if (!asm.IsDynamic && !string.IsNullOrEmpty(asm.Location) && loadedPaths.Add(asm.Location))
            {
                refs.Add(MetadataReference.CreateFromFile(asm.Location));
            }
        }

        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (var path in tpa.Split(Path.PathSeparator))
            {
                var fileName = Path.GetFileName(path);
                if (fileName.StartsWith("System.", StringComparison.OrdinalIgnoreCase) ||
                    fileName.Equals("netstandard.dll", StringComparison.OrdinalIgnoreCase) ||
                    fileName.Equals("mscorlib.dll", StringComparison.OrdinalIgnoreCase))
                {
                    if (loadedPaths.Add(path))
                    {
                        refs.Add(MetadataReference.CreateFromFile(path));
                    }
                }
            }
        }

        AddAssembly(typeof(GlobalTaskId).Assembly);
        AddAssembly(typeof(SpiderAttribute).Assembly);
        AddAssembly(typeof(SpiderJsonSerializer).Assembly);

        return refs;
    }

    private static CrawlContext CreateTestContext(SpiderId spiderId, string versionHash)
    {
        var tenant = new TenantId("tenant-gen");
        return new CrawlContext(
            new RunId("run-gen"),
            new GlobalTaskId(100),
            AttemptEpoch.Initial,
            tenant,
            new SolutionId("sol-gen"),
            spiderId,
            versionHash,
            new DummyCrawlClient(),
            new SessionContext(tenant, "sample"));
    }

    private sealed class DummyCrawlClient : ICrawlClient
    {
        public ValueTask<CrawlResponse> SendAsync(RequestSpec spec, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<CrawlResponse> SendAsync(RequestTarget target, Action<RequestBuilder> configureAndSign, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<TResponse> SendJsonAsync<TResponse>(RequestSpec spec, System.Text.Json.Serialization.Metadata.JsonTypeInfo<TResponse>? typeInfo = null, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<TResponse> SendJsonAsync<TResponse>(RequestTarget target, Action<RequestBuilder> configureAndSign, System.Text.Json.Serialization.Metadata.JsonTypeInfo<TResponse>? typeInfo = null, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }
}
