using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Crawler.Generators;

/// <summary>
/// Roslyn incremental source generator scanning <c>[Spider]</c>, <c>[SpiderOperation]</c>, and <c>[CrawlHandler]</c>
/// declarations to emit assembly-isolated zero-reflection registration code
/// (<c>Crawler.Generated.&lt;SanitizedAssemblyName&gt;.GeneratedSpiderRegistry</c>), assembly-level
/// <c>[SpiderRegistrationAttribute]</c>, and compile-time diagnostics <c>CRAWL001</c>–<c>CRAWL006</c>.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class SpiderRegistrationGenerator : IIncrementalGenerator
{
    private const string SpiderAttributeMetadataName = "Crawler.Sdk.Attributes.SpiderAttribute";
    private const string SpiderOperationAttributeMetadataName = "Crawler.Sdk.Attributes.SpiderOperationAttribute";
    private const string CrawlHandlerAttributeMetadataName = "Crawler.Sdk.Attributes.CrawlHandlerAttribute";
    private const string SpiderBaseMetadataName = "Crawler.Sdk.Spiders.Spider";
    private const string CrawlContextMetadataName = "Crawler.Sdk.Context.CrawlContext";
    private const string CrawlResponseMetadataName = "Crawler.Abstractions.Execution.CrawlResponse";
    private const string CancellationTokenMetadataName = "System.Threading.CancellationToken";
    private const string ValueTaskMetadataName = "System.Threading.Tasks.ValueTask";
    private const string ValueTaskOfTMetadataName = "System.Threading.Tasks.ValueTask`1";
    private const string TaskMetadataName = "System.Threading.Tasks.Task";
    private const string TaskOfTMetadataName = "System.Threading.Tasks.Task`1";

    private static readonly HashSet<string> ForbiddenPayloadTypeMetadataNames = new(StringComparer.Ordinal)
    {
        "System.IO.Stream",
        "System.Delegate",
        "System.MulticastDelegate",
        "System.Type",
        "System.Net.Http.HttpRequestMessage",
        "System.Net.Http.HttpResponseMessage",
        "System.Net.Http.HttpClient",
        "System.Net.Http.HttpContent",
        TaskMetadataName,
        TaskOfTMetadataName,
        ValueTaskMetadataName,
        ValueTaskOfTMetadataName,
        CancellationTokenMetadataName,
        "System.Threading.CancellationTokenSource",
        "System.Collections.Generic.IAsyncEnumerable`1",
        CrawlContextMetadataName,
        "Crawler.Sdk.Context.SessionContext",
        "Crawler.Sdk.Http.ICrawlClient",
        "Crawler.Sdk.Http.RequestBuilder",
        SpiderBaseMetadataName,
        "Crawler.Sdk.Spiders.SpiderContext",
        CrawlResponseMetadataName,
        "Crawler.Abstractions.Execution.ResponseBody",
        "Crawler.Abstractions.Execution.PreparedRequest",
    };

    /// <inheritdoc />
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var spiderCandidates = context.SyntaxProvider.ForAttributeWithMetadataName(
            fullyQualifiedMetadataName: SpiderAttributeMetadataName,
            predicate: static (node, _) => node is ClassDeclarationSyntax,
            transform: static (ctx, ct) => TransformSpider(ctx, ct));

        // Pipeline 1: Location-free codegen pipeline — immune to comment/whitespace line shifts!
        var codegenModels = spiderCandidates
            .Select(static (r, _) => r.Codegen)
            .WithTrackingName("SpiderCodegenModel")
            .Collect()
            .WithTrackingName("SpiderCodegenCollection");

        context.RegisterSourceOutput(codegenModels, static (spc, spiders) => EmitSource(spc, spiders));

        // Pipeline 2: Diagnostics pipeline — retains exact source spans for CRAWL001..CRAWL006.
        var diagnosticModels = spiderCandidates
            .Select(static (r, _) => r.DiagnosticInfo)
            .Collect();

        context.RegisterSourceOutput(diagnosticModels, static (spc, spiders) => EmitDiagnostics(spc, spiders));
    }

    private static SpiderAnalysisResult TransformSpider(GeneratorAttributeSyntaxContext context, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        var typeSymbol = (INamedTypeSymbol)context.TargetSymbol;
        var typeLocation = LocationInfo.FromLocation(typeSymbol.Locations.FirstOrDefault());
        var assemblyName = context.SemanticModel.Compilation.AssemblyName ?? "Crawler.Unknown";
        var diagnostics = ImmutableArray.CreateBuilder<DiagnosticReport>();

        var spiderAttr = context.Attributes[0];
        var spiderId = GetFirstConstructorStringArg(spiderAttr) ?? string.Empty;
        var rawVersion = GetNamedStringArg(spiderAttr, "Version", defaultValue: "1.0.0");
        var description = GetNamedStringArg(spiderAttr, "Description", defaultValue: null);
        var capabilities = GetNamedStringArrayArg(spiderAttr, "Capabilities");

        var isValidClass = true;

        if (!IsValidIdentifier(spiderId))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidIdentifierFormat,
                GetAttributeLocation(spiderAttr, typeLocation),
                "Spider",
                spiderId));
            isValidClass = false;
        }

        if (!IsValidVersionString(rawVersion))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidIdentifierFormat,
                GetAttributeLocation(spiderAttr, typeLocation),
                "SpiderVersion",
                rawVersion ?? string.Empty));
            isValidClass = false;
        }

        if (!ValidateSpiderClassDeclaration(typeSymbol, typeLocation, diagnostics))
        {
            isValidClass = false;
        }

        var operations = ImmutableArray.CreateBuilder<OperationModel>();
        var handlers = ImmutableArray.CreateBuilder<HandlerModel>();
        var seenOperationIds = new HashSet<string>(StringComparer.Ordinal);
        var seenHandlerIds = new HashSet<string>(StringComparer.Ordinal);

        foreach (var member in typeSymbol.GetMembers())
        {
            ct.ThrowIfCancellationRequested();
            if (member is not IMethodSymbol method || method.MethodKind != MethodKind.Ordinary)
            {
                continue;
            }

            var opAttr = FindAttribute(method, SpiderOperationAttributeMetadataName);
            var handlerAttr = FindAttribute(method, CrawlHandlerAttributeMetadataName);

            if (opAttr is not null && handlerAttr is not null)
            {
                diagnostics.Add(new DiagnosticReport(
                    SpiderGeneratorDiagnostics.InvalidMethodSignature,
                    LocationInfo.FromLocation(method.Locations.FirstOrDefault()),
                    method.Name,
                    "a method cannot be decorated with both [SpiderOperation] and [CrawlHandler]"));
                continue;
            }

            if (opAttr is not null)
            {
                ProcessOperationMethod(
                    spiderId,
                    method,
                    opAttr,
                    seenOperationIds,
                    operations,
                    diagnostics);
            }
            else if (handlerAttr is not null)
            {
                ProcessHandlerMethod(
                    spiderId,
                    method,
                    handlerAttr,
                    seenHandlerIds,
                    handlers,
                    diagnostics);
            }
        }

        var typeFullName = typeSymbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var codegen = new SpiderCodegenModel(
            spiderId: spiderId,
            version: rawVersion ?? "1.0.0",
            description: description,
            capabilities: capabilities,
            typeFullName: typeFullName,
            assemblyName: assemblyName,
            operations: operations.ToImmutable(),
            handlers: handlers.ToImmutable(),
            isValidClass: isValidClass);

        var diagInfo = new SpiderDiagnosticModel(
            spiderId: spiderId,
            typeFullName: typeFullName,
            typeLocation: typeLocation,
            diagnostics: diagnostics.ToImmutable(),
            isValidClass: isValidClass);

        return new SpiderAnalysisResult(codegen, diagInfo);
    }

    private static bool ValidateSpiderClassDeclaration(
        INamedTypeSymbol typeSymbol,
        LocationInfo location,
        ImmutableArray<DiagnosticReport>.Builder diagnostics)
    {
        var valid = true;

        if (typeSymbol.IsAbstract)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidSpiderClass,
                location,
                typeSymbol.Name,
                "must not be abstract or static"));
            valid = false;
        }

        if (!IsPubliclyAccessible(typeSymbol))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidSpiderClass,
                location,
                typeSymbol.Name,
                "must be publicly accessible (including all containing types)"));
            valid = false;
        }

        if (typeSymbol.IsGenericType)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidSpiderClass,
                location,
                typeSymbol.Name,
                "must not be a generic type"));
            valid = false;
        }

        if (!InheritsFrom(typeSymbol, SpiderBaseMetadataName))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidSpiderClass,
                location,
                typeSymbol.Name,
                $"must inherit from {SpiderBaseMetadataName}"));
            valid = false;
        }

        var hasPublicParameterlessCtor = typeSymbol.InstanceConstructors.Any(
            static c => c.DeclaredAccessibility == Accessibility.Public && c.Parameters.Length == 0);

        if (!hasPublicParameterlessCtor)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidSpiderClass,
                location,
                typeSymbol.Name,
                "must declare a public parameterless constructor"));
            valid = false;
        }

        return valid;
    }

    private static void ProcessOperationMethod(
        string spiderId,
        IMethodSymbol method,
        AttributeData attribute,
        HashSet<string> seenOperationIds,
        ImmutableArray<OperationModel>.Builder operations,
        ImmutableArray<DiagnosticReport>.Builder diagnostics)
    {
        var methodLocation = LocationInfo.FromLocation(method.Locations.FirstOrDefault());
        var opId = GetFirstConstructorStringArg(attribute) ?? string.Empty;

        if (!IsValidIdentifier(opId))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidIdentifierFormat,
                GetAttributeLocation(attribute, methodLocation),
                "SpiderOperation",
                opId));
            return;
        }

        if (!seenOperationIds.Add(opId))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.DuplicateOperationId,
                GetAttributeLocation(attribute, methodLocation),
                opId,
                spiderId));
            return;
        }

        if (method.DeclaredAccessibility != Accessibility.Public || method.IsStatic || method.IsAbstract || method.IsGenericMethod)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                "[SpiderOperation] methods must be public, non-static, non-abstract, non-generic instance methods"));
            return;
        }

        if (!TryClassifyAsyncReturnType(
                method.ReturnType,
                allowGenericResult: true,
                out var returnsTask,
                out var hasReturnValue,
                out var resultType))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                "[SpiderOperation] must return ValueTask, ValueTask<TResult>, Task, or Task<TResult>"));
            return;
        }

        if (hasReturnValue && resultType is not null && IsForbiddenPayloadType(resultType))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                $"[SpiderOperation] return type '{resultType.ToDisplayString()}' is not a serializable output payload"));
            return;
        }

        if (!TryParseOperationParameters(
                method.Parameters,
                out var inputType,
                out var hasCancellationToken,
                out var paramError))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                paramError));
            return;
        }

        var schemaVersion = GetNamedIntArg(attribute, "SchemaVersion", defaultValue: 1);
        if (schemaVersion <= 0)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                GetAttributeLocation(attribute, methodLocation),
                method.Name,
                "SchemaVersion must be >= 1"));
            return;
        }

        var isPublic = GetNamedBoolArg(attribute, "IsPublic", defaultValue: true);
        var idempotencyValue = GetNamedIntArg(attribute, "Idempotency", defaultValue: 0);
        var description = GetNamedStringArg(attribute, "Description", defaultValue: null);

        operations.Add(new OperationModel(
            operationId: opId,
            methodName: method.Name,
            inputTypeFullName: inputType?.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            inputTypeDisplayName: inputType?.ToDisplayString() ?? "void",
            outputTypeFullName: resultType?.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            outputTypeDisplayName: resultType?.ToDisplayString() ?? "void",
            returnsTask: returnsTask,
            hasReturnValue: hasReturnValue,
            hasCancellationToken: hasCancellationToken,
            schemaVersion: schemaVersion,
            isPublic: isPublic,
            idempotencyValue: idempotencyValue,
            description: description));
    }

    private static void ProcessHandlerMethod(
        string spiderId,
        IMethodSymbol method,
        AttributeData attribute,
        HashSet<string> seenHandlerIds,
        ImmutableArray<HandlerModel>.Builder handlers,
        ImmutableArray<DiagnosticReport>.Builder diagnostics)
    {
        var methodLocation = LocationInfo.FromLocation(method.Locations.FirstOrDefault());
        var handlerId = GetFirstConstructorStringArg(attribute) ?? string.Empty;

        if (!IsValidIdentifier(handlerId))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidIdentifierFormat,
                GetAttributeLocation(attribute, methodLocation),
                "CrawlHandler",
                handlerId));
            return;
        }

        if (!seenHandlerIds.Add(handlerId))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.DuplicateHandlerId,
                GetAttributeLocation(attribute, methodLocation),
                handlerId,
                spiderId));
            return;
        }

        if (method.DeclaredAccessibility != Accessibility.Public || method.IsStatic || method.IsAbstract || method.IsGenericMethod)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                "[CrawlHandler] methods must be public, non-static, non-abstract, non-generic instance methods"));
            return;
        }

        if (!TryClassifyAsyncReturnType(
                method.ReturnType,
                allowGenericResult: false,
                out var returnsTask,
                out _,
                out _))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                "[CrawlHandler] must return ValueTask or Task (non-generic)"));
            return;
        }

        var parameters = method.Parameters;
        if (parameters.Length is < 2 or > 3)
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                "[CrawlHandler] must accept (CrawlResponse, CrawlContext) or (CrawlResponse, CrawlContext, CancellationToken)"));
            return;
        }

        if (HasByRefParameter(parameters) ||
            !IsTypeMetadataName(parameters[0].Type, CrawlResponseMetadataName) ||
            !IsTypeMetadataName(parameters[1].Type, CrawlContextMetadataName) ||
            (parameters.Length == 3 && !IsTypeMetadataName(parameters[2].Type, CancellationTokenMetadataName)))
        {
            diagnostics.Add(new DiagnosticReport(
                SpiderGeneratorDiagnostics.InvalidMethodSignature,
                methodLocation,
                method.Name,
                "[CrawlHandler] must accept (CrawlResponse, CrawlContext) or (CrawlResponse, CrawlContext, CancellationToken)"));
            return;
        }

        var description = GetNamedStringArg(attribute, "Description", defaultValue: null);

        handlers.Add(new HandlerModel(
            handlerId: handlerId,
            methodName: method.Name,
            returnsTask: returnsTask,
            hasCancellationToken: parameters.Length == 3,
            description: description));
    }

    private static bool TryParseOperationParameters(
        ImmutableArray<IParameterSymbol> parameters,
        out ITypeSymbol? inputType,
        out bool hasCancellationToken,
        out string error)
    {
        inputType = null;
        hasCancellationToken = false;
        error = string.Empty;

        if (parameters.Length is < 1 or > 3 || HasByRefParameter(parameters))
        {
            error = "[SpiderOperation] must accept (CrawlContext[, CancellationToken]) or (TInput, CrawlContext[, CancellationToken]) without ref/out/in modifiers";
            return false;
        }

        if (parameters.Length == 1)
        {
            if (IsTypeMetadataName(parameters[0].Type, CrawlContextMetadataName))
            {
                return true;
            }

            error = "single-parameter [SpiderOperation] must take (CrawlContext)";
            return false;
        }

        if (parameters.Length == 2)
        {
            if (IsTypeMetadataName(parameters[0].Type, CrawlContextMetadataName) &&
                IsTypeMetadataName(parameters[1].Type, CancellationTokenMetadataName))
            {
                hasCancellationToken = true;
                return true;
            }

            if (IsTypeMetadataName(parameters[1].Type, CrawlContextMetadataName))
            {
                if (IsForbiddenPayloadType(parameters[0].Type))
                {
                    error = $"input parameter type '{parameters[0].Type.ToDisplayString()}' is not a serializable business input payload";
                    return false;
                }

                inputType = parameters[0].Type;
                return true;
            }

            error = "two-parameter [SpiderOperation] must take (CrawlContext, CancellationToken) or (TInput, CrawlContext)";
            return false;
        }

        // parameters.Length == 3
        if (!IsTypeMetadataName(parameters[1].Type, CrawlContextMetadataName) ||
            !IsTypeMetadataName(parameters[2].Type, CancellationTokenMetadataName))
        {
            error = "three-parameter [SpiderOperation] must take (TInput, CrawlContext, CancellationToken)";
            return false;
        }

        if (IsForbiddenPayloadType(parameters[0].Type))
        {
            error = $"input parameter type '{parameters[0].Type.ToDisplayString()}' is not a serializable business input payload";
            return false;
        }

        inputType = parameters[0].Type;
        hasCancellationToken = true;
        return true;
    }

    private static void EmitDiagnostics(SourceProductionContext spc, ImmutableArray<SpiderDiagnosticModel> spiders)
    {
        if (spiders.IsDefaultOrEmpty)
        {
            return;
        }

        var seenSpiderIds = new HashSet<string>(StringComparer.Ordinal);
        var ordered = spiders.OrderBy(static s => s.TypeFullName, StringComparer.Ordinal).ToList();

        foreach (var spider in ordered)
        {
            foreach (var diag in spider.Diagnostics)
            {
                spc.ReportDiagnostic(diag.ToDiagnostic());
            }

            if (!spider.IsValidClass)
            {
                continue;
            }

            if (!seenSpiderIds.Add(spider.SpiderId))
            {
                spc.ReportDiagnostic(Diagnostic.Create(
                    SpiderGeneratorDiagnostics.DuplicateSpiderId,
                    spider.TypeLocation.ToLocation(),
                    spider.SpiderId));
            }
        }
    }

    private static void EmitSource(SourceProductionContext spc, ImmutableArray<SpiderCodegenModel> spiders)
    {
        if (spiders.IsDefaultOrEmpty)
        {
            return;
        }

        var validSpiders = new List<SpiderCodegenModel>();
        var seenSpiderIds = new HashSet<string>(StringComparer.Ordinal);
        var ordered = spiders.OrderBy(static s => s.TypeFullName, StringComparer.Ordinal).ToList();

        foreach (var spider in ordered)
        {
            if (!spider.IsValidClass)
            {
                continue;
            }

            if (!seenSpiderIds.Add(spider.SpiderId))
            {
                continue;
            }

            validSpiders.Add(spider);
        }

        if (validSpiders.Count == 0)
        {
            return;
        }

        validSpiders.Sort(static (a, b) => string.CompareOrdinal(a.SpiderId, b.SpiderId));

        var source = GenerateRegistrySource(validSpiders);
        spc.AddSource("GeneratedSpiderRegistry.g.cs", source);
    }

    private static string GenerateRegistrySource(List<SpiderCodegenModel> spiders)
    {
        var assemblyName = spiders[0].AssemblyName;
        var sanitizedAssembly = SanitizeNamespaceSegment(assemblyName);
        var generatedNamespace = "Crawler.Generated." + sanitizedAssembly;
        var packageSchemaHash = ComputeCompilationPackageHash(assemblyName, spiders);

        var sb = new StringBuilder(4096);
        sb.AppendLine("// <auto-generated/>");
        sb.AppendLine("#nullable enable");
        sb.AppendLine("#pragma warning disable CS1591");
        sb.AppendLine();
        sb.Append("[assembly: global::Crawler.Sdk.Registration.SpiderRegistrationAttribute(typeof(global::");
        sb.Append(generatedNamespace);
        sb.AppendLine(".GeneratedSpiderRegistry))]");
        sb.AppendLine();
        sb.Append("namespace ");
        sb.Append(generatedNamespace);
        sb.AppendLine(";");
        sb.AppendLine();
        sb.AppendLine("/// <summary>");
        sb.AppendLine("/// Compile-time generated zero-reflection Spider registration entry point.");
        sb.AppendLine("/// </summary>");
        sb.AppendLine("public sealed class GeneratedSpiderRegistry : global::Crawler.Sdk.Registration.ISpiderRegistration");
        sb.AppendLine("{");
        sb.Append("    public const string PackageSchemaHash = ");
        sb.Append(FormatLiteral(packageSchemaHash));
        sb.AppendLine(";");
        sb.AppendLine();
        sb.AppendLine("    public static GeneratedSpiderRegistry Instance { get; } = new();");
        sb.AppendLine();
        sb.AppendLine("    public static global::Crawler.Sdk.Registration.SpiderRegistrationRegistry CreateRegistry(");
        sb.AppendLine("        global::Crawler.Abstractions.Identifiers.PackageVersionKey? packageVersionOverride = null)");
        sb.AppendLine("    {");
        sb.AppendLine("        var registry = new global::Crawler.Sdk.Registration.SpiderRegistrationRegistry();");
        sb.AppendLine("        Instance.Register(registry, packageVersionOverride);");
        sb.AppendLine("        return registry;");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    public void Register(");
        sb.AppendLine("        global::Crawler.Sdk.Registration.SpiderRegistrationRegistry registry,");
        sb.AppendLine("        global::Crawler.Abstractions.Identifiers.PackageVersionKey? packageVersionOverride = null)");
        sb.AppendLine("    {");
        sb.AppendLine("        global::System.ArgumentNullException.ThrowIfNull(registry);");
        for (var i = 0; i < spiders.Count; i++)
        {
            sb.Append("        registry.RegisterSpider(BuildSpider_");
            sb.Append(i.ToString(CultureInfo.InvariantCulture));
            sb.AppendLine("(packageVersionOverride));");
        }

        sb.AppendLine("    }");

        for (var i = 0; i < spiders.Count; i++)
        {
            sb.AppendLine();
            AppendSpiderBuilder(sb, spiders[i], i);
        }

        sb.AppendLine("}");
        return sb.ToString();
    }

    private static void AppendSpiderBuilder(StringBuilder sb, SpiderCodegenModel spider, int index)
    {
        var sortedOps = spider.Operations.OrderBy(static o => o.OperationId, StringComparer.Ordinal).ToList();
        var sortedHandlers = spider.Handlers.OrderBy(static h => h.HandlerId, StringComparer.Ordinal).ToList();

        sb.Append("    private static global::Crawler.Sdk.Registration.RegisteredSpider BuildSpider_");
        sb.Append(index.ToString(CultureInfo.InvariantCulture));
        sb.AppendLine("(global::Crawler.Abstractions.Identifiers.PackageVersionKey? packageVersionOverride)");
        sb.AppendLine("    {");
        sb.AppendLine("        var operationDescriptors = new global::Crawler.Abstractions.Ports.OperationDescriptor[]");
        sb.AppendLine("        {");
        foreach (var op in sortedOps)
        {
            sb.Append("            new global::Crawler.Abstractions.Ports.OperationDescriptor(");
            sb.Append(FormatLiteral(op.OperationId));
            sb.Append(", ");
            sb.Append(FormatLiteral(op.InputTypeDisplayName));
            sb.Append(", ");
            sb.Append(FormatLiteral(op.OutputTypeDisplayName));
            sb.Append(", ");
            sb.Append(op.SchemaVersion.ToString(CultureInfo.InvariantCulture));
            sb.Append(", ");
            sb.Append(op.IsPublic ? "true" : "false");
            sb.Append(", (global::Crawler.Abstractions.Execution.IdempotencyClass)");
            sb.Append(op.IdempotencyValue.ToString(CultureInfo.InvariantCulture));
            sb.Append(", ");
            sb.Append(FormatNullableLiteral(op.Description));
            sb.AppendLine("),");
        }

        sb.AppendLine("        };");
        sb.AppendLine();
        sb.AppendLine("        var handlerDescriptors = new global::Crawler.Abstractions.Ports.HandlerDescriptor[]");
        sb.AppendLine("        {");
        foreach (var handler in sortedHandlers)
        {
            sb.Append("            new global::Crawler.Abstractions.Ports.HandlerDescriptor(");
            sb.Append(FormatLiteral(handler.HandlerId));
            sb.Append(", ");
            sb.Append(FormatNullableLiteral(handler.Description));
            sb.AppendLine("),");
        }

        sb.AppendLine("        };");
        sb.AppendLine();
        sb.Append("        var capabilities = new string[] { ");
        for (var c = 0; c < spider.Capabilities.Length; c++)
        {
            if (c > 0)
            {
                sb.Append(", ");
            }

            sb.Append(FormatLiteral(spider.Capabilities[c]));
        }

        sb.AppendLine(" };");
        sb.AppendLine();
        sb.Append("        var packageVersion = packageVersionOverride ?? new global::Crawler.Abstractions.Identifiers.PackageVersionKey(");
        sb.Append(FormatLiteral(spider.AssemblyName));
        sb.Append(", ");
        sb.Append(FormatLiteral(spider.Version));
        sb.AppendLine(", PackageSchemaHash);");
        sb.AppendLine();
        sb.AppendLine("        var definition = new global::Crawler.Abstractions.Ports.SpiderDefinition(");
        sb.Append("            new global::Crawler.Abstractions.Identifiers.SpiderId(");
        sb.Append(FormatLiteral(spider.SpiderId));
        sb.AppendLine("),");
        sb.AppendLine("            packageVersion,");
        sb.AppendLine("            operationDescriptors,");
        sb.AppendLine("            handlerDescriptors,");
        sb.AppendLine("            capabilities,");
        sb.AppendLine("            ConfigurationSchemaPath: null,");
        sb.Append("            Description: ");
        sb.Append(FormatNullableLiteral(spider.Description));
        sb.AppendLine(");");
        sb.AppendLine();

        sb.AppendLine("        var operations = new global::Crawler.Sdk.Registration.RegisteredOperation[]");
        sb.AppendLine("        {");
        for (var opIdx = 0; opIdx < sortedOps.Count; opIdx++)
        {
            var op = sortedOps[opIdx];
            sb.Append("            new global::Crawler.Sdk.Registration.RegisteredOperation(operationDescriptors[");
            sb.Append(opIdx.ToString(CultureInfo.InvariantCulture));
            sb.AppendLine("],");
            sb.AppendLine("                static async (spider, inputUtf8, context, ct) =>");
            sb.AppendLine("                {");
            sb.Append("                    var typedSpider = (");
            sb.Append(spider.TypeFullName);
            sb.AppendLine(")spider;");

            if (op.InputTypeFullName is not null)
            {
                sb.Append("                    var input = global::Crawler.Sdk.Serialization.SpiderJsonSerializer.Deserialize<");
                sb.Append(op.InputTypeFullName);
                sb.AppendLine(">(inputUtf8);");
            }

            sb.Append("                    ");
            if (op.HasReturnValue)
            {
                sb.Append("var result = await typedSpider.");
            }
            else
            {
                sb.Append("await typedSpider.");
            }

            sb.Append(op.MethodName);
            sb.Append('(');
            if (op.InputTypeFullName is not null)
            {
                sb.Append("input, context");
            }
            else
            {
                sb.Append("context");
            }

            if (op.HasCancellationToken)
            {
                sb.Append(", ct");
            }

            sb.AppendLine(").ConfigureAwait(false);");

            if (op.HasReturnValue)
            {
                sb.AppendLine("                    return global::Crawler.Sdk.Serialization.SpiderJsonSerializer.SerializeToUtf8Bytes(result);");
            }
            else
            {
                sb.AppendLine("                    return global::System.ReadOnlyMemory<byte>.Empty;");
            }

            sb.Append("                }, hasReturnValue: ");
            sb.Append(op.HasReturnValue ? "true" : "false");
            sb.AppendLine("),");
        }

        sb.AppendLine("        };");
        sb.AppendLine();

        sb.AppendLine("        var handlers = new global::Crawler.Sdk.Registration.RegisteredHandler[]");
        sb.AppendLine("        {");
        for (var hIdx = 0; hIdx < sortedHandlers.Count; hIdx++)
        {
            var handler = sortedHandlers[hIdx];
            sb.Append("            new global::Crawler.Sdk.Registration.RegisteredHandler(handlerDescriptors[");
            sb.Append(hIdx.ToString(CultureInfo.InvariantCulture));
            sb.AppendLine("],");
            sb.Append("                static (spider, response, context, ct) => ");
            var call = new StringBuilder();
            call.Append("((");
            call.Append(spider.TypeFullName);
            call.Append(")spider).");
            call.Append(handler.MethodName);
            call.Append(handler.HasCancellationToken ? "(response, context, ct)" : "(response, context)");

            if (handler.ReturnsTask)
            {
                sb.Append("new global::System.Threading.Tasks.ValueTask(");
                sb.Append(call);
                sb.AppendLine(")),");
            }
            else
            {
                sb.Append(call);
                sb.AppendLine("),");
            }
        }

        sb.AppendLine("        };");
        sb.AppendLine();
        sb.AppendLine("        return new global::Crawler.Sdk.Registration.RegisteredSpider(");
        sb.AppendLine("            definition,");
        sb.Append("            static _ => new ");
        sb.Append(spider.TypeFullName);
        sb.AppendLine("(),");
        sb.AppendLine("            operations,");
        sb.AppendLine("            handlers);");
        sb.AppendLine("    }");
    }

    private static string ComputeCompilationPackageHash(string assemblyName, List<SpiderCodegenModel> spiders)
    {
        var canonical = new StringBuilder(512);
        canonical.Append("v1|pkg:").Append(assemblyName);

        foreach (var spider in spiders)
        {
            canonical.Append("|spider:")
                .Append(spider.SpiderId).Append('|')
                .Append(spider.Version).Append('|')
                .Append(spider.TypeFullName).Append('|')
                .Append(spider.Description ?? string.Empty);

            var sortedCaps = spider.Capabilities.OrderBy(static c => c, StringComparer.Ordinal);
            canonical.Append("|caps:");
            foreach (var cap in sortedCaps)
            {
                canonical.Append(cap).Append(',');
            }

            foreach (var op in spider.Operations.OrderBy(static o => o.OperationId, StringComparer.Ordinal))
            {
                canonical.Append("|op:")
                    .Append(op.OperationId).Append(':')
                    .Append(op.MethodName).Append(':')
                    .Append(op.SchemaVersion.ToString(CultureInfo.InvariantCulture)).Append(':')
                    .Append(op.IsPublic ? "pub" : "priv").Append(':')
                    .Append(op.IdempotencyValue.ToString(CultureInfo.InvariantCulture)).Append(':')
                    .Append(op.InputTypeFullName ?? "void").Append("->")
                    .Append(op.OutputTypeFullName ?? "void").Append(':')
                    .Append(op.Description ?? string.Empty);
            }

            foreach (var handler in spider.Handlers.OrderBy(static h => h.HandlerId, StringComparer.Ordinal))
            {
                canonical.Append("|h:")
                    .Append(handler.HandlerId).Append(':')
                    .Append(handler.MethodName).Append(':')
                    .Append(handler.Description ?? string.Empty);
            }
        }

        using var sha = SHA256.Create();
        var digest = sha.ComputeHash(Encoding.UTF8.GetBytes(canonical.ToString()));
        var hex = new StringBuilder(digest.Length * 2);
        for (var i = 0; i < digest.Length; i++)
        {
            hex.Append(digest[i].ToString("x2", CultureInfo.InvariantCulture));
        }

        return hex.ToString();
    }

    private static string SanitizeNamespaceSegment(string assemblyName)
    {
        if (string.IsNullOrEmpty(assemblyName))
        {
            return "Assembly";
        }

        var sb = new StringBuilder(assemblyName.Length + 1);
        var first = assemblyName[0];
        if (first >= '0' && first <= '9')
        {
            sb.Append('_');
        }

        for (var i = 0; i < assemblyName.Length; i++)
        {
            var ch = assemblyName[i];
            if (IsAsciiAlphaNum(ch) || ch == '_')
            {
                sb.Append(ch);
            }
            else
            {
                sb.Append('_');
            }
        }

        return sb.Length == 0 ? "Assembly" : sb.ToString();
    }

    private static bool TryClassifyAsyncReturnType(
        ITypeSymbol returnType,
        bool allowGenericResult,
        out bool returnsTask,
        out bool hasReturnValue,
        out ITypeSymbol? resultType)
    {
        returnsTask = false;
        hasReturnValue = false;
        resultType = null;

        if (returnType is not INamedTypeSymbol named)
        {
            return false;
        }

        var originalName = GetFullMetadataName(named.OriginalDefinition);
        if (string.Equals(originalName, ValueTaskMetadataName, StringComparison.Ordinal))
        {
            return true;
        }

        if (string.Equals(originalName, TaskMetadataName, StringComparison.Ordinal))
        {
            returnsTask = true;
            return true;
        }

        if (allowGenericResult && named.TypeArguments.Length == 1)
        {
            if (string.Equals(originalName, ValueTaskOfTMetadataName, StringComparison.Ordinal))
            {
                hasReturnValue = true;
                resultType = named.TypeArguments[0];
                return true;
            }

            if (string.Equals(originalName, TaskOfTMetadataName, StringComparison.Ordinal))
            {
                returnsTask = true;
                hasReturnValue = true;
                resultType = named.TypeArguments[0];
                return true;
            }
        }

        return false;
    }

    private static bool IsForbiddenPayloadType(ITypeSymbol type)
    {
        var visited = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
        return IsForbiddenPayloadTypeCore(type, visited);
    }

    private static bool IsForbiddenPayloadTypeCore(ITypeSymbol type, HashSet<ITypeSymbol> visited)
    {
        if (!visited.Add(type))
        {
            return false;
        }

        switch (type)
        {
            case IArrayTypeSymbol arrayType:
                return IsForbiddenPayloadTypeCore(arrayType.ElementType, visited);

            case IPointerTypeSymbol:
            case IFunctionPointerTypeSymbol:
            case IDynamicTypeSymbol:
                return true;

            case INamedTypeSymbol named:
                var current = named;
                while (current is not null)
                {
                    if (ForbiddenPayloadTypeMetadataNames.Contains(GetFullMetadataName(current.OriginalDefinition)))
                    {
                        return true;
                    }

                    current = current.BaseType;
                }

                foreach (var iface in named.AllInterfaces)
                {
                    if (ForbiddenPayloadTypeMetadataNames.Contains(GetFullMetadataName(iface.OriginalDefinition)))
                    {
                        return true;
                    }
                }

                foreach (var typeArg in named.TypeArguments)
                {
                    if (IsForbiddenPayloadTypeCore(typeArg, visited))
                    {
                        return true;
                    }
                }

                return false;

            default:
                return false;
        }
    }

    private static bool HasByRefParameter(ImmutableArray<IParameterSymbol> parameters)
    {
        for (var i = 0; i < parameters.Length; i++)
        {
            if (parameters[i].RefKind != RefKind.None)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsPubliclyAccessible(INamedTypeSymbol typeSymbol)
    {
        var current = typeSymbol;
        while (current is not null)
        {
            if (current.DeclaredAccessibility != Accessibility.Public)
            {
                return false;
            }

            current = current.ContainingType;
        }

        return true;
    }

    private static bool InheritsFrom(INamedTypeSymbol typeSymbol, string baseMetadataName)
    {
        var current = typeSymbol.BaseType;
        while (current is not null)
        {
            if (string.Equals(GetFullMetadataName(current), baseMetadataName, StringComparison.Ordinal))
            {
                return true;
            }

            current = current.BaseType;
        }

        return false;
    }

    private static bool IsTypeMetadataName(ITypeSymbol type, string metadataName) =>
        string.Equals(GetFullMetadataName(type.OriginalDefinition), metadataName, StringComparison.Ordinal);

    private static AttributeData? FindAttribute(ISymbol symbol, string metadataName)
    {
        foreach (var attr in symbol.GetAttributes())
        {
            if (attr.AttributeClass is not null &&
                string.Equals(GetFullMetadataName(attr.AttributeClass), metadataName, StringComparison.Ordinal))
            {
                return attr;
            }
        }

        return null;
    }

    private static string GetFullMetadataName(ITypeSymbol symbol)
    {
        var stack = new Stack<string>();
        var currentType = symbol;
        while (currentType is not null)
        {
            stack.Push(currentType.MetadataName);
            currentType = currentType.ContainingType;
        }

        var ns = symbol.ContainingNamespace;
        while (ns is not null && !ns.IsGlobalNamespace)
        {
            stack.Push(ns.Name);
            ns = ns.ContainingNamespace;
        }

        return string.Join(".", stack);
    }

    private static bool IsValidIdentifier(string? value)
    {
        if (string.IsNullOrEmpty(value) || value!.Length > 128)
        {
            return false;
        }

        var first = value[0];
        if (!IsAsciiAlphaNum(first))
        {
            return false;
        }

        for (var i = 1; i < value.Length; i++)
        {
            var ch = value[i];
            if (!IsAsciiAlphaNum(ch) && ch != '.' && ch != '_' && ch != '-')
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsValidVersionString(string? value)
    {
        if (string.IsNullOrWhiteSpace(value) || value!.Length > 128)
        {
            return false;
        }

        if (char.IsWhiteSpace(value[0]) || char.IsWhiteSpace(value[value.Length - 1]))
        {
            return false;
        }

        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsControl(value[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsAsciiAlphaNum(char ch) =>
        (ch >= 'a' && ch <= 'z') ||
        (ch >= 'A' && ch <= 'Z') ||
        (ch >= '0' && ch <= '9');

    private static string? GetFirstConstructorStringArg(AttributeData attr) =>
        attr.ConstructorArguments.Length > 0 ? attr.ConstructorArguments[0].Value as string : null;

    private static string? GetNamedStringArg(AttributeData attr, string name, string? defaultValue)
    {
        foreach (var kvp in attr.NamedArguments)
        {
            if (string.Equals(kvp.Key, name, StringComparison.Ordinal))
            {
                return kvp.Value.Value as string;
            }
        }

        return defaultValue;
    }

    private static int GetNamedIntArg(AttributeData attr, string name, int defaultValue)
    {
        foreach (var kvp in attr.NamedArguments)
        {
            if (string.Equals(kvp.Key, name, StringComparison.Ordinal) && kvp.Value.Value is int i)
            {
                return i;
            }
        }

        return defaultValue;
    }

    private static bool GetNamedBoolArg(AttributeData attr, string name, bool defaultValue)
    {
        foreach (var kvp in attr.NamedArguments)
        {
            if (string.Equals(kvp.Key, name, StringComparison.Ordinal) && kvp.Value.Value is bool b)
            {
                return b;
            }
        }

        return defaultValue;
    }

    private static ImmutableArray<string> GetNamedStringArrayArg(AttributeData attr, string name)
    {
        foreach (var kvp in attr.NamedArguments)
        {
            if (string.Equals(kvp.Key, name, StringComparison.Ordinal) && !kvp.Value.Values.IsDefaultOrEmpty)
            {
                var builder = ImmutableArray.CreateBuilder<string>(kvp.Value.Values.Length);
                foreach (var item in kvp.Value.Values)
                {
                    if (item.Value is string s && !string.IsNullOrWhiteSpace(s))
                    {
                        builder.Add(s);
                    }
                }

                return builder.ToImmutable();
            }
        }

        return ImmutableArray<string>.Empty;
    }

    private static LocationInfo GetAttributeLocation(AttributeData attr, LocationInfo fallback)
    {
        var syntaxLoc = attr.ApplicationSyntaxReference?.GetSyntax().GetLocation();
        return syntaxLoc is not null ? LocationInfo.FromLocation(syntaxLoc) : fallback;
    }

    private static string FormatLiteral(string value) =>
        SymbolDisplay.FormatLiteral(value, quote: true);

    private static string FormatNullableLiteral(string? value) =>
        value is null ? "null" : SymbolDisplay.FormatLiteral(value, quote: true);
}
