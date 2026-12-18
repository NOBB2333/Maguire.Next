using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Crawler.Generators;

internal readonly struct LocationInfo : IEquatable<LocationInfo>
{
    public LocationInfo(string filePath, TextSpan textSpan, LinePositionSpan lineSpan)
    {
        FilePath = filePath;
        TextSpan = textSpan;
        LineSpan = lineSpan;
    }

    public string FilePath { get; }
    public TextSpan TextSpan { get; }
    public LinePositionSpan LineSpan { get; }
    public bool HasLocation => FilePath is not null;

    public static LocationInfo FromLocation(Location? location)
    {
        if (location is null || !location.IsInSource)
        {
            return default;
        }

        var mapped = location.GetLineSpan();
        return new LocationInfo(mapped.Path, location.SourceSpan, mapped.Span);
    }

    public Location ToLocation() =>
        HasLocation ? Location.Create(FilePath, TextSpan, LineSpan) : Location.None;

    public bool Equals(LocationInfo other) =>
        string.Equals(FilePath, other.FilePath, StringComparison.Ordinal) &&
        TextSpan.Equals(other.TextSpan) &&
        LineSpan.Equals(other.LineSpan);

    public override bool Equals(object? obj) => obj is LocationInfo other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = FilePath is null ? 0 : StringComparer.Ordinal.GetHashCode(FilePath);
            hash = (hash * 397) ^ TextSpan.GetHashCode();
            hash = (hash * 397) ^ LineSpan.GetHashCode();
            return hash;
        }
    }
}

internal sealed class DiagnosticReport : IEquatable<DiagnosticReport>
{
    public DiagnosticReport(DiagnosticDescriptor descriptor, LocationInfo location, params string[] args)
    {
        Descriptor = descriptor;
        Location = location;
        Args = args;
    }

    public DiagnosticDescriptor Descriptor { get; }
    public LocationInfo Location { get; }
    public string[] Args { get; }

    public Diagnostic ToDiagnostic()
    {
        var boxed = new object[Args.Length];
        for (var i = 0; i < Args.Length; i++)
        {
            boxed[i] = Args[i] ?? string.Empty;
        }

        return Diagnostic.Create(Descriptor, Location.ToLocation(), boxed);
    }

    public bool Equals(DiagnosticReport? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null ||
            !string.Equals(Descriptor.Id, other.Descriptor.Id, StringComparison.Ordinal) ||
            !Location.Equals(other.Location) ||
            Args.Length != other.Args.Length)
        {
            return false;
        }

        for (var i = 0; i < Args.Length; i++)
        {
            if (!string.Equals(Args[i], other.Args[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    public override bool Equals(object? obj) => obj is DiagnosticReport other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(Descriptor.Id);
            hash = (hash * 397) ^ Location.GetHashCode();
            for (var i = 0; i < Args.Length; i++)
            {
                hash = (hash * 397) ^ (Args[i] is null ? 0 : StringComparer.Ordinal.GetHashCode(Args[i]));
            }

            return hash;
        }
    }
}

internal sealed class OperationModel : IEquatable<OperationModel>
{
    public OperationModel(
        string operationId,
        string methodName,
        string? inputTypeFullName,
        string inputTypeDisplayName,
        string? outputTypeFullName,
        string outputTypeDisplayName,
        bool returnsTask,
        bool hasReturnValue,
        bool hasCancellationToken,
        int schemaVersion,
        bool isPublic,
        int idempotencyValue,
        string? description)
    {
        OperationId = operationId;
        MethodName = methodName;
        InputTypeFullName = inputTypeFullName;
        InputTypeDisplayName = inputTypeDisplayName;
        OutputTypeFullName = outputTypeFullName;
        OutputTypeDisplayName = outputTypeDisplayName;
        ReturnsTask = returnsTask;
        HasReturnValue = hasReturnValue;
        HasCancellationToken = hasCancellationToken;
        SchemaVersion = schemaVersion;
        IsPublic = isPublic;
        IdempotencyValue = idempotencyValue;
        Description = description;
    }

    public string OperationId { get; }
    public string MethodName { get; }
    public string? InputTypeFullName { get; }
    public string InputTypeDisplayName { get; }
    public string? OutputTypeFullName { get; }
    public string OutputTypeDisplayName { get; }
    public bool ReturnsTask { get; }
    public bool HasReturnValue { get; }
    public bool HasCancellationToken { get; }
    public int SchemaVersion { get; }
    public bool IsPublic { get; }
    public int IdempotencyValue { get; }
    public string? Description { get; }

    public bool Equals(OperationModel? other) =>
        other is not null &&
        string.Equals(OperationId, other.OperationId, StringComparison.Ordinal) &&
        string.Equals(MethodName, other.MethodName, StringComparison.Ordinal) &&
        string.Equals(InputTypeFullName, other.InputTypeFullName, StringComparison.Ordinal) &&
        string.Equals(InputTypeDisplayName, other.InputTypeDisplayName, StringComparison.Ordinal) &&
        string.Equals(OutputTypeFullName, other.OutputTypeFullName, StringComparison.Ordinal) &&
        string.Equals(OutputTypeDisplayName, other.OutputTypeDisplayName, StringComparison.Ordinal) &&
        ReturnsTask == other.ReturnsTask &&
        HasReturnValue == other.HasReturnValue &&
        HasCancellationToken == other.HasCancellationToken &&
        SchemaVersion == other.SchemaVersion &&
        IsPublic == other.IsPublic &&
        IdempotencyValue == other.IdempotencyValue &&
        string.Equals(Description, other.Description, StringComparison.Ordinal);

    public override bool Equals(object? obj) => obj is OperationModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(OperationId);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(MethodName);
            hash = (hash * 397) ^ (InputTypeFullName is null ? 0 : StringComparer.Ordinal.GetHashCode(InputTypeFullName));
            hash = (hash * 397) ^ (OutputTypeFullName is null ? 0 : StringComparer.Ordinal.GetHashCode(OutputTypeFullName));
            hash = (hash * 397) ^ SchemaVersion;
            hash = (hash * 397) ^ (IsPublic ? 1 : 0);
            hash = (hash * 397) ^ IdempotencyValue;
            return hash;
        }
    }
}

internal sealed class HandlerModel : IEquatable<HandlerModel>
{
    public HandlerModel(
        string handlerId,
        string methodName,
        bool returnsTask,
        bool hasCancellationToken,
        string? description)
    {
        HandlerId = handlerId;
        MethodName = methodName;
        ReturnsTask = returnsTask;
        HasCancellationToken = hasCancellationToken;
        Description = description;
    }

    public string HandlerId { get; }
    public string MethodName { get; }
    public bool ReturnsTask { get; }
    public bool HasCancellationToken { get; }
    public string? Description { get; }

    public bool Equals(HandlerModel? other) =>
        other is not null &&
        string.Equals(HandlerId, other.HandlerId, StringComparison.Ordinal) &&
        string.Equals(MethodName, other.MethodName, StringComparison.Ordinal) &&
        ReturnsTask == other.ReturnsTask &&
        HasCancellationToken == other.HasCancellationToken &&
        string.Equals(Description, other.Description, StringComparison.Ordinal);

    public override bool Equals(object? obj) => obj is HandlerModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(HandlerId);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(MethodName);
            hash = (hash * 397) ^ (ReturnsTask ? 1 : 0);
            hash = (hash * 397) ^ (HasCancellationToken ? 2 : 0);
            return hash;
        }
    }
}

/// <summary>
/// Location-free semantic model driving Roslyn incremental source generation.
/// Editing comments or whitespace does not alter this model, ensuring incremental cache hits.
/// </summary>
internal sealed class SpiderCodegenModel : IEquatable<SpiderCodegenModel>
{
    public SpiderCodegenModel(
        string spiderId,
        string version,
        string? description,
        ImmutableArray<string> capabilities,
        string typeFullName,
        string assemblyName,
        ImmutableArray<OperationModel> operations,
        ImmutableArray<HandlerModel> handlers,
        bool isValidClass)
    {
        SpiderId = spiderId;
        Version = version;
        Description = description;
        Capabilities = capabilities;
        TypeFullName = typeFullName;
        AssemblyName = assemblyName;
        Operations = operations;
        Handlers = handlers;
        IsValidClass = isValidClass;
    }

    public string SpiderId { get; }
    public string Version { get; }
    public string? Description { get; }
    public ImmutableArray<string> Capabilities { get; }
    public string TypeFullName { get; }
    public string AssemblyName { get; }
    public ImmutableArray<OperationModel> Operations { get; }
    public ImmutableArray<HandlerModel> Handlers { get; }
    public bool IsValidClass { get; }

    public bool Equals(SpiderCodegenModel? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return other is not null &&
               string.Equals(SpiderId, other.SpiderId, StringComparison.Ordinal) &&
               string.Equals(Version, other.Version, StringComparison.Ordinal) &&
               string.Equals(Description, other.Description, StringComparison.Ordinal) &&
               string.Equals(TypeFullName, other.TypeFullName, StringComparison.Ordinal) &&
               string.Equals(AssemblyName, other.AssemblyName, StringComparison.Ordinal) &&
               IsValidClass == other.IsValidClass &&
               Capabilities.SequenceEqual(other.Capabilities, StringComparer.Ordinal) &&
               Operations.SequenceEqual(other.Operations) &&
               Handlers.SequenceEqual(other.Handlers);
    }

    public override bool Equals(object? obj) => obj is SpiderCodegenModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(SpiderId);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(Version);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(TypeFullName);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(AssemblyName);
            hash = (hash * 397) ^ Capabilities.Length;
            hash = (hash * 397) ^ Operations.Length;
            hash = (hash * 397) ^ Handlers.Length;
            hash = (hash * 397) ^ (IsValidClass ? 1 : 0);
            return hash;
        }
    }
}

/// <summary>
/// Separate diagnostic-only model retaining source span locations so codegen caching is never busted by line shifts.
/// </summary>
internal sealed class SpiderDiagnosticModel : IEquatable<SpiderDiagnosticModel>
{
    public SpiderDiagnosticModel(
        string spiderId,
        string typeFullName,
        LocationInfo typeLocation,
        ImmutableArray<DiagnosticReport> diagnostics,
        bool isValidClass)
    {
        SpiderId = spiderId;
        TypeFullName = typeFullName;
        TypeLocation = typeLocation;
        Diagnostics = diagnostics;
        IsValidClass = isValidClass;
    }

    public string SpiderId { get; }
    public string TypeFullName { get; }
    public LocationInfo TypeLocation { get; }
    public ImmutableArray<DiagnosticReport> Diagnostics { get; }
    public bool IsValidClass { get; }

    public bool Equals(SpiderDiagnosticModel? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return other is not null &&
               string.Equals(SpiderId, other.SpiderId, StringComparison.Ordinal) &&
               string.Equals(TypeFullName, other.TypeFullName, StringComparison.Ordinal) &&
               TypeLocation.Equals(other.TypeLocation) &&
               IsValidClass == other.IsValidClass &&
               Diagnostics.SequenceEqual(other.Diagnostics);
    }

    public override bool Equals(object? obj) => obj is SpiderDiagnosticModel other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            var hash = StringComparer.Ordinal.GetHashCode(SpiderId);
            hash = (hash * 397) ^ StringComparer.Ordinal.GetHashCode(TypeFullName);
            hash = (hash * 397) ^ TypeLocation.GetHashCode();
            hash = (hash * 397) ^ Diagnostics.Length;
            return hash;
        }
    }
}

internal sealed class SpiderAnalysisResult : IEquatable<SpiderAnalysisResult>
{
    public SpiderAnalysisResult(SpiderCodegenModel codegen, SpiderDiagnosticModel diagnosticInfo)
    {
        Codegen = codegen;
        DiagnosticInfo = diagnosticInfo;
    }

    public SpiderCodegenModel Codegen { get; }
    public SpiderDiagnosticModel DiagnosticInfo { get; }

    public bool Equals(SpiderAnalysisResult? other) =>
        other is not null &&
        Codegen.Equals(other.Codegen) &&
        DiagnosticInfo.Equals(other.DiagnosticInfo);

    public override bool Equals(object? obj) => obj is SpiderAnalysisResult other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            return (Codegen.GetHashCode() * 397) ^ DiagnosticInfo.GetHashCode();
        }
    }
}
