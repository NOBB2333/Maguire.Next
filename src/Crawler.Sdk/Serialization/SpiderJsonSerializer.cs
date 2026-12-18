using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Crawler.Sdk.Serialization;

/// <summary>
/// Centralized System.Text.Json serialization helpers used by SDK factories and generated zero-reflection dispatchers.
/// Supports source-generated <see cref="JsonTypeInfo{T}"/> fast paths with standard web-default JSON options fallback.
/// Automatically isolates <see cref="JsonSerializerOptions"/> metadata caches per collectible
/// <see cref="AssemblyLoadContext"/> and detaches them automatically on <see cref="AssemblyLoadContext.Unloading"/>
/// (for both static generic and polymorphic runtime types) so plugin DTOs never pin collectible plugin assemblies
/// in <see cref="AssemblyLoadContext.Default"/> (Design 06 §1–§2, OC-01).
/// </summary>
public static class SpiderJsonSerializer
{
    private static readonly ConditionalWeakTable<AssemblyLoadContext, JsonSerializerOptions> CollectibleContextOptions = new();

    /// <summary>
    /// Gets the canonical web-default JSON serializer options used for host and non-collectible SDK contracts.
    /// </summary>
    public static JsonSerializerOptions DefaultOptions { get; } = CreateWebOptions();

    /// <summary>
    /// Resolves the appropriate <see cref="JsonSerializerOptions"/> for <typeparamref name="T"/>,
    /// isolating collectible plugin types in a per-<see cref="AssemblyLoadContext"/> cache so unloading is never blocked.
    /// </summary>
    public static JsonSerializerOptions GetOptionsFor<T>() => TypeOptionsCache<T>.Options;

    /// <summary>
    /// Explicitly removes any cached <see cref="JsonSerializerOptions"/> associated with <paramref name="context"/>.
    /// Also invoked automatically when <see cref="AssemblyLoadContext.Unloading"/> fires.
    /// </summary>
    public static void ReleaseCollectibleContext(AssemblyLoadContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        CollectibleContextOptions.Remove(context);
    }

    /// <summary>
    /// Serializes <paramref name="value"/> to UTF-8 JSON bytes.
    /// Handles both statically typed collectible DTOs and polymorphic runtime collectible implementations
    /// behind host interfaces or base classes without retaining plugin references in <see cref="DefaultOptions"/>.
    /// </summary>
    public static byte[] SerializeToUtf8Bytes<T>(T value, JsonTypeInfo<T>? typeInfo = null)
    {
        if (typeInfo is not null)
        {
            return JsonSerializer.SerializeToUtf8Bytes(value, typeInfo);
        }

        if (value is not null && !typeof(T).IsSealed)
        {
            var runtimeType = value.GetType();
            if (runtimeType != typeof(T) && runtimeType.IsCollectible)
            {
                var runtimeOptions = ResolveOptionsForType(runtimeType);
                return typeof(T) == typeof(object)
                    ? JsonSerializer.SerializeToUtf8Bytes(value, runtimeType, runtimeOptions)
                    : JsonSerializer.SerializeToUtf8Bytes(value, runtimeOptions);
            }
        }

        return JsonSerializer.SerializeToUtf8Bytes(value, TypeOptionsCache<T>.Options);
    }

    /// <summary>
    /// Deserializes a UTF-8 JSON payload span into <typeparamref name="T"/>.
    /// </summary>
    public static T Deserialize<T>(ReadOnlySpan<byte> utf8Json, JsonTypeInfo<T>? typeInfo = null)
    {
        var result = typeInfo is not null
            ? JsonSerializer.Deserialize(utf8Json, typeInfo)
            : JsonSerializer.Deserialize<T>(utf8Json, TypeOptionsCache<T>.Options);

        return result is not null
            ? result
            : throw new JsonException($"Deserializing '{typeof(T).Name}' produced null.");
    }

    /// <summary>
    /// Deserializes a UTF-8 JSON payload memory into <typeparamref name="T"/>.
    /// </summary>
    public static T Deserialize<T>(ReadOnlyMemory<byte> utf8Json, JsonTypeInfo<T>? typeInfo = null) =>
        Deserialize(utf8Json.Span, typeInfo);

    /// <summary>
    /// Asynchronously deserializes a UTF-8 JSON stream into <typeparamref name="T"/>.
    /// </summary>
    public static async ValueTask<T> DeserializeAsync<T>(
        Stream utf8Stream,
        JsonTypeInfo<T>? typeInfo = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(utf8Stream);

        var result = typeInfo is not null
            ? await JsonSerializer.DeserializeAsync(utf8Stream, typeInfo, ct).ConfigureAwait(false)
            : await JsonSerializer.DeserializeAsync<T>(utf8Stream, TypeOptionsCache<T>.Options, ct).ConfigureAwait(false);

        return result is not null
            ? result
            : throw new JsonException($"Deserializing '{typeof(T).Name}' from stream produced null.");
    }

    private static JsonSerializerOptions CreateWebOptions() => new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    private static JsonSerializerOptions GetOrCreateCollectibleOptions(AssemblyLoadContext alc) =>
        CollectibleContextOptions.GetValue(alc, static ctx =>
        {
            // Automatically drop the CWT entry on Unloading so finalizable AssemblyLoadContext keys
            // never form an uncollectible Ephemeron cycle with JsonSerializerOptions (OC-01).
            ctx.Unloading += static unloadingCtx => CollectibleContextOptions.Remove(unloadingCtx);
            return CreateWebOptions();
        });

    private static JsonSerializerOptions ResolveOptionsForType(Type type)
    {
        if (!type.IsCollectible)
        {
            return DefaultOptions;
        }

        // Zero-allocation O(1) fast path for non-generic, non-element collectible plugin types.
        if (!type.IsGenericType && !type.HasElementType)
        {
            var directAlc = AssemblyLoadContext.GetLoadContext(type.Assembly);
            return directAlc is { IsCollectible: true }
                ? GetOrCreateCollectibleOptions(directAlc)
                : CreateWebOptions();
        }

        // Generic or element closure: walk once without HashSet allocations.
        AssemblyLoadContext? singleAlc = null;
        var multipleAlcs = false;
        FindCollectibleContexts(type, ref singleAlc, ref multipleAlcs);

        if (!multipleAlcs && singleAlc is not null)
        {
            return GetOrCreateCollectibleOptions(singleAlc);
        }

        // Cross-ALC generic closure (spans >1 collectible ALCs): avoid cross-pinning by using isolated options.
        return CreateWebOptions();
    }

    private static void FindCollectibleContexts(
        Type type,
        ref AssemblyLoadContext? singleAlc,
        ref bool multipleAlcs)
    {
        if (multipleAlcs)
        {
            return;
        }

        var alc = AssemblyLoadContext.GetLoadContext(type.Assembly);
        if (alc is { IsCollectible: true })
        {
            if (singleAlc is null)
            {
                singleAlc = alc;
            }
            else if (!ReferenceEquals(singleAlc, alc))
            {
                multipleAlcs = true;
                return;
            }
        }

        if (type.HasElementType && type.GetElementType() is { } elementType)
        {
            FindCollectibleContexts(elementType, ref singleAlc, ref multipleAlcs);
            if (multipleAlcs)
            {
                return;
            }
        }

        if (type.IsGenericType)
        {
            var args = type.GetGenericArguments();
            for (var i = 0; i < args.Length; i++)
            {
                FindCollectibleContexts(args[i], ref singleAlc, ref multipleAlcs);
                if (multipleAlcs)
                {
                    return;
                }
            }
        }
    }

    private static class TypeOptionsCache<T>
    {
        public static readonly JsonSerializerOptions Options = ResolveOptionsForType(typeof(T));
    }
}
