using System.Text.Json.Serialization;

namespace Crawler.Abstractions.Identifiers;

/// <summary>Strongly-typed Run identifier.</summary>
[JsonConverter(typeof(RunIdJsonConverter))]
public readonly record struct RunId : IComparable<RunId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="RunId"/>.</summary>
    public RunId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="RunId"/>.</summary>
    public static RunId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="RunId"/>.</summary>
    public static bool TryParse(string? value, out RunId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new RunId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(RunId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class RunIdJsonConverter() : StringIdJsonConverter<RunId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed Schedule Plan identifier.</summary>
[JsonConverter(typeof(PlanIdJsonConverter))]
public readonly record struct PlanId : IComparable<PlanId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="PlanId"/>.</summary>
    public PlanId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="PlanId"/>.</summary>
    public static PlanId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="PlanId"/>.</summary>
    public static bool TryParse(string? value, out PlanId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new PlanId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(PlanId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class PlanIdJsonConverter() : StringIdJsonConverter<PlanId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed Operation Invocation identifier.</summary>
[JsonConverter(typeof(InvocationIdJsonConverter))]
public readonly record struct InvocationId : IComparable<InvocationId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="InvocationId"/>.</summary>
    public InvocationId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="InvocationId"/>.</summary>
    public static InvocationId Parse(string value) => new(value);

    /// <summary>Attempts to parse an <see cref="InvocationId"/>.</summary>
    public static bool TryParse(string? value, out InvocationId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new InvocationId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(InvocationId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class InvocationIdJsonConverter() : StringIdJsonConverter<InvocationId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed Worker node identifier.</summary>
[JsonConverter(typeof(WorkerIdJsonConverter))]
public readonly record struct WorkerId : IComparable<WorkerId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="WorkerId"/>.</summary>
    public WorkerId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="WorkerId"/>.</summary>
    public static WorkerId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="WorkerId"/>.</summary>
    public static bool TryParse(string? value, out WorkerId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new WorkerId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(WorkerId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class WorkerIdJsonConverter() : StringIdJsonConverter<WorkerId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed content-addressed or scoped Asset identifier.</summary>
[JsonConverter(typeof(AssetIdJsonConverter))]
public readonly record struct AssetId : IComparable<AssetId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="AssetId"/>.</summary>
    public AssetId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="AssetId"/>.</summary>
    public static AssetId Parse(string value) => new(value);

    /// <summary>Attempts to parse an <see cref="AssetId"/>.</summary>
    public static bool TryParse(string? value, out AssetId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new AssetId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(AssetId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class AssetIdJsonConverter() : StringIdJsonConverter<AssetId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed idempotent Event identifier.</summary>
[JsonConverter(typeof(EventIdJsonConverter))]
public readonly record struct EventId : IComparable<EventId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="EventId"/>.</summary>
    public EventId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="EventId"/>.</summary>
    public static EventId Parse(string value) => new(value);

    /// <summary>Attempts to parse an <see cref="EventId"/>.</summary>
    public static bool TryParse(string? value, out EventId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new EventId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(EventId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class EventIdJsonConverter() : StringIdJsonConverter<EventId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed physical database Shard identifier.</summary>
[JsonConverter(typeof(ShardIdJsonConverter))]
public readonly record struct ShardId : IComparable<ShardId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="ShardId"/>.</summary>
    public ShardId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="ShardId"/>.</summary>
    public static ShardId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="ShardId"/>.</summary>
    public static bool TryParse(string? value, out ShardId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new ShardId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(ShardId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class ShardIdJsonConverter() : StringIdJsonConverter<ShardId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed Tenant isolation scope identifier.</summary>
[JsonConverter(typeof(TenantIdJsonConverter))]
public readonly record struct TenantId : IComparable<TenantId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="TenantId"/>.</summary>
    public TenantId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="TenantId"/>.</summary>
    public static TenantId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="TenantId"/>.</summary>
    public static bool TryParse(string? value, out TenantId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new TenantId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(TenantId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class TenantIdJsonConverter() : StringIdJsonConverter<TenantId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed business Solution identifier.</summary>
[JsonConverter(typeof(SolutionIdJsonConverter))]
public readonly record struct SolutionId : IComparable<SolutionId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="SolutionId"/>.</summary>
    public SolutionId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="SolutionId"/>.</summary>
    public static SolutionId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="SolutionId"/>.</summary>
    public static bool TryParse(string? value, out SolutionId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new SolutionId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(SolutionId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class SolutionIdJsonConverter() : StringIdJsonConverter<SolutionId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed stable Spider identifier.</summary>
[JsonConverter(typeof(SpiderIdJsonConverter))]
public readonly record struct SpiderId : IComparable<SpiderId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="SpiderId"/>.</summary>
    public SpiderId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="SpiderId"/>.</summary>
    public static SpiderId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="SpiderId"/>.</summary>
    public static bool TryParse(string? value, out SpiderId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new SpiderId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(SpiderId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class SpiderIdJsonConverter() : StringIdJsonConverter<SpiderId>(static s => new(s), static id => id.Value);

/// <summary>Strongly-typed authorization Session identifier.</summary>
[JsonConverter(typeof(SessionIdJsonConverter))]
public readonly record struct SessionId : IComparable<SessionId>
{
    private readonly string? _value;

    /// <summary>Initializes a validated <see cref="SessionId"/>.</summary>
    public SessionId(string value) => _value = IdentifierValidation.ValidateStringId(value, nameof(value));

    /// <summary>Gets the string representation of the identifier.</summary>
    public string Value => _value ?? string.Empty;

    /// <summary>Gets a value indicating whether the identifier is initialized.</summary>
    public bool IsValid => !string.IsNullOrEmpty(_value);

    /// <summary>Parses a validated <see cref="SessionId"/>.</summary>
    public static SessionId Parse(string value) => new(value);

    /// <summary>Attempts to parse a <see cref="SessionId"/>.</summary>
    public static bool TryParse(string? value, out SessionId result)
    {
        if (IdentifierValidation.TryValidateStringId(value))
        {
            result = new SessionId(value!);
            return true;
        }

        result = default;
        return false;
    }

    /// <inheritdoc />
    public int CompareTo(SessionId other) => string.CompareOrdinal(Value, other.Value);

    /// <inheritdoc />
    public override string ToString() => Value;
}

internal sealed class SessionIdJsonConverter() : StringIdJsonConverter<SessionId>(static s => new(s), static id => id.Value);
