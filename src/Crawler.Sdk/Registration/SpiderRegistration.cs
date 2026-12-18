using System.Reflection;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Sdk.Context;
using Crawler.Sdk.Spiders;

namespace Crawler.Sdk.Registration;

/// <summary>
/// Assembly-level discovery marker emitted by <c>Crawler.Generators</c> pointing to the compiled
/// <see cref="ISpiderRegistration"/> entry point for this assembly (zero hot-path reflection).
/// </summary>
[AttributeUsage(AttributeTargets.Assembly, AllowMultiple = false)]
public sealed class SpiderRegistrationAttribute : Attribute
{
    /// <summary>
    /// Initializes a <see cref="SpiderRegistrationAttribute"/> referencing a concrete <see cref="ISpiderRegistration"/> type.
    /// </summary>
    public SpiderRegistrationAttribute(Type registrationType)
    {
        ArgumentNullException.ThrowIfNull(registrationType);
        if (!typeof(ISpiderRegistration).IsAssignableFrom(registrationType))
        {
            throw new ArgumentException(
                $"Type '{registrationType.FullName}' must implement {nameof(ISpiderRegistration)}.",
                nameof(registrationType));
        }

        RegistrationType = registrationType;
    }

    /// <summary>Gets the compiled <see cref="ISpiderRegistration"/> implementation type.</summary>
    public Type RegistrationType { get; }
}

/// <summary>
/// Compiled zero-reflection factory delegate instantiating a <see cref="Spider"/>.
/// </summary>
public delegate Spider SpiderFactory(IServiceProvider? services);

/// <summary>
/// Compiled zero-reflection invoker delegate executing a registered <c>[SpiderOperation]</c> method.
/// Returns serialized UTF-8 JSON return payload bytes, or <see cref="ReadOnlyMemory{T}.Empty"/> when the operation has no return value.
/// </summary>
public delegate ValueTask<ReadOnlyMemory<byte>> OperationInvoker(
    Spider spider,
    ReadOnlyMemory<byte> inputUtf8,
    CrawlContext context,
    CancellationToken ct);

/// <summary>
/// Compiled zero-reflection invoker delegate executing a registered <c>[CrawlHandler]</c> method.
/// </summary>
public delegate ValueTask HandlerInvoker(
    Spider spider,
    CrawlResponse response,
    CrawlContext context,
    CancellationToken ct);

/// <summary>
/// Immutable binding between a registered <see cref="OperationDescriptor"/> and its compiled <see cref="OperationInvoker"/>.
/// </summary>
public sealed class RegisteredOperation
{
    /// <summary>Initializes a <see cref="RegisteredOperation"/>.</summary>
    public RegisteredOperation(
        OperationDescriptor descriptor,
        OperationInvoker invoker,
        bool hasReturnValue)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ArgumentNullException.ThrowIfNull(invoker);

        Descriptor = descriptor;
        Invoker = invoker;
        HasReturnValue = hasReturnValue;
    }

    /// <summary>Gets the immutable operation metadata descriptor.</summary>
    public OperationDescriptor Descriptor { get; }

    /// <summary>Gets the zero-reflection compiled invoker delegate.</summary>
    public OperationInvoker Invoker { get; }

    /// <summary>Gets a value indicating whether the operation returns a typed output value routed to the result branch.</summary>
    public bool HasReturnValue { get; }
}

/// <summary>
/// Immutable binding between a registered <see cref="HandlerDescriptor"/> and its compiled <see cref="HandlerInvoker"/>.
/// </summary>
public sealed class RegisteredHandler
{
    /// <summary>Initializes a <see cref="RegisteredHandler"/>.</summary>
    public RegisteredHandler(HandlerDescriptor descriptor, HandlerInvoker invoker)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ArgumentNullException.ThrowIfNull(invoker);

        Descriptor = descriptor;
        Invoker = invoker;
    }

    /// <summary>Gets the immutable handler metadata descriptor.</summary>
    public HandlerDescriptor Descriptor { get; }

    /// <summary>Gets the zero-reflection compiled invoker delegate.</summary>
    public HandlerInvoker Invoker { get; }
}

/// <summary>
/// Immutable compiled registration entry for a single Spider, its factory, operations, and handlers.
/// </summary>
public sealed class RegisteredSpider
{
    /// <summary>Initializes a validated <see cref="RegisteredSpider"/>.</summary>
    public RegisteredSpider(
        SpiderDefinition definition,
        SpiderFactory factory,
        IReadOnlyList<RegisteredOperation> operations,
        IReadOnlyList<RegisteredHandler> handlers)
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(operations);
        ArgumentNullException.ThrowIfNull(handlers);

        Definition = definition;
        Factory = factory;

        var opMap = new Dictionary<string, RegisteredOperation>(operations.Count, StringComparer.Ordinal);
        foreach (var op in operations)
        {
            if (!opMap.TryAdd(op.Descriptor.OperationId, op))
            {
                throw new InvalidOperationException(
                    $"Duplicate OperationId '{op.Descriptor.OperationId}' registered on Spider '{definition.SpiderId}'.");
            }
        }

        var handlerMap = new Dictionary<string, RegisteredHandler>(handlers.Count, StringComparer.Ordinal);
        foreach (var handler in handlers)
        {
            if (!handlerMap.TryAdd(handler.Descriptor.HandlerId, handler))
            {
                throw new InvalidOperationException(
                    $"Duplicate HandlerId '{handler.Descriptor.HandlerId}' registered on Spider '{definition.SpiderId}'.");
            }
        }

        Operations = opMap.AsReadOnly();
        Handlers = handlerMap.AsReadOnly();
    }

    /// <summary>Gets the immutable public Spider definition.</summary>
    public SpiderDefinition Definition { get; }

    /// <summary>Gets the zero-reflection factory delegate creating Spider instances.</summary>
    public SpiderFactory Factory { get; }

    /// <summary>Gets registered operations keyed by stable OperationId.</summary>
    public IReadOnlyDictionary<string, RegisteredOperation> Operations { get; }

    /// <summary>Gets registered handlers keyed by stable HandlerId.</summary>
    public IReadOnlyDictionary<string, RegisteredHandler> Handlers { get; }
}

/// <summary>
/// Contract implemented by compile-time generated or explicit Spider package registration entry points (Design 01 §2, Design 05 §2).
/// </summary>
public interface ISpiderRegistration
{
    /// <summary>
    /// Registers all Spider definitions and compiled invokers into <paramref name="registry"/>.
    /// When <paramref name="packageVersionOverride"/> is supplied (e.g., by <c>IPluginLoader</c> with the sealed
    /// artifact SHA-256), every registered Spider in the package receives that authoritative version key.
    /// </summary>
    void Register(SpiderRegistrationRegistry registry, PackageVersionKey? packageVersionOverride = null);
}

/// <summary>
/// In-memory zero-reflection Spider registration catalog implementing <see cref="ISpiderCatalog"/>.
/// Built once on package load and queried without hot-path reflection (Design 01 §4).
/// </summary>
public sealed class SpiderRegistrationRegistry : ISpiderCatalog
{
    private readonly Dictionary<SpiderId, RegisteredSpider> _spiders = [];

    /// <summary>
    /// Discovers the compile-time <see cref="SpiderRegistrationAttribute"/> on <paramref name="assembly"/> once at load time
    /// and invokes its compiled <see cref="ISpiderRegistration"/> entry point.
    /// </summary>
    /// <param name="assembly">Loaded plugin or application assembly.</param>
    /// <param name="packageVersionOverride">Optional authoritative package version key (e.g., artifact SHA-256).</param>
    /// <returns><see langword="true"/> when a registration attribute was found and applied; otherwise <see langword="false"/>.</returns>
    public bool RegisterFromAssembly(Assembly assembly, PackageVersionKey? packageVersionOverride = null)
    {
        ArgumentNullException.ThrowIfNull(assembly);

        var attribute = assembly.GetCustomAttribute<SpiderRegistrationAttribute>();
        if (attribute is null)
        {
            return false;
        }

        if (Activator.CreateInstance(attribute.RegistrationType) is not ISpiderRegistration registration)
        {
            throw new InvalidOperationException(
                $"Failed to instantiate ISpiderRegistration '{attribute.RegistrationType.FullName}' from assembly '{assembly.GetName().Name}'.");
        }

        registration.Register(this, packageVersionOverride);
        return true;
    }

    /// <summary>
    /// Registers a compiled <see cref="RegisteredSpider"/>, rejecting duplicate Spider IDs.
    /// </summary>
    public void RegisterSpider(RegisteredSpider spider)
    {
        ArgumentNullException.ThrowIfNull(spider);
        if (!_spiders.TryAdd(spider.Definition.SpiderId, spider))
        {
            throw new InvalidOperationException(
                $"Duplicate SpiderId '{spider.Definition.SpiderId}' cannot be registered twice in the same registry.");
        }
    }

    /// <summary>Attempts to retrieve the compiled <see cref="RegisteredSpider"/> by <see cref="SpiderId"/>.</summary>
    public bool TryGetRegisteredSpider(SpiderId spiderId, out RegisteredSpider? spider) =>
        _spiders.TryGetValue(spiderId, out spider);

    /// <summary>Attempts to retrieve a compiled <see cref="RegisteredOperation"/>.</summary>
    public bool TryGetRegisteredOperation(SpiderId spiderId, string operationId, out RegisteredOperation? operation)
    {
        if (_spiders.TryGetValue(spiderId, out var spider) &&
            spider.Operations.TryGetValue(operationId, out operation))
        {
            return true;
        }

        operation = null;
        return false;
    }

    /// <summary>Attempts to retrieve a compiled <see cref="RegisteredHandler"/>.</summary>
    public bool TryGetRegisteredHandler(SpiderId spiderId, string handlerId, out RegisteredHandler? handler)
    {
        if (_spiders.TryGetValue(spiderId, out var spider) &&
            spider.Handlers.TryGetValue(handlerId, out handler))
        {
            return true;
        }

        handler = null;
        return false;
    }

    /// <inheritdoc />
    public IReadOnlyList<SpiderDefinition> GetSpiders() =>
        _spiders.Values.Select(static s => s.Definition).ToArray();

    /// <inheritdoc />
    public bool TryGetSpider(SpiderId spiderId, out SpiderDefinition? definition)
    {
        if (_spiders.TryGetValue(spiderId, out var spider))
        {
            definition = spider.Definition;
            return true;
        }

        definition = null;
        return false;
    }

    /// <inheritdoc />
    public bool TryGetOperation(SpiderId spiderId, string operationId, out OperationDescriptor? descriptor)
    {
        if (TryGetRegisteredOperation(spiderId, operationId, out var op) && op is not null)
        {
            descriptor = op.Descriptor;
            return true;
        }

        descriptor = null;
        return false;
    }

    /// <inheritdoc />
    public bool TryGetHandler(SpiderId spiderId, string handlerId, out HandlerDescriptor? descriptor)
    {
        if (TryGetRegisteredHandler(spiderId, handlerId, out var handler) && handler is not null)
        {
            descriptor = handler.Descriptor;
            return true;
        }

        descriptor = null;
        return false;
    }
}
