using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.Loader;
using System.Text.Json;

namespace Crawler.Hosting.Plugins.Loading;

/// <summary>
/// Performs surgical, lock-free eviction of ONLY a specific unloading collectible <see cref="AssemblyLoadContext"/>'s
/// entries from <c>System.Text.Json</c>'s internal <c>ReflectionEmitCachingMemberAccessor</c> <see cref="ConcurrentDictionary{TKey, TValue}"/>.
/// Never invokes global <c>JsonSerializerOptionsUpdateHandler.ClearCache(null)</c>, preserving all host and
/// active sibling plugin <see cref="JsonSerializerOptions"/> caches untouched under multi-threaded load (OC-01).
/// </summary>
internal static class StjCollectibleCacheEvictor
{
    private static readonly Lock InitGate = new();
    private static Action<AssemblyLoadContext>? _targetedEvictor;
    private static Action? _fallbackMemberAccessorClear;
    private static bool _initialized;

    public static void EvictUnloadedContextEntries(AssemblyLoadContext unloadedContext)
    {
        ArgumentNullException.ThrowIfNull(unloadedContext);

        EnsureInitialized();

        if (_targetedEvictor is { } evict)
        {
            evict(unloadedContext);
            return;
        }

        // Safe fallback only if a future .NET runtime alters private ReflectionEmitCachingMemberAccessor field layout.
        _fallbackMemberAccessorClear?.Invoke();
    }

    private static void EnsureInitialized()
    {
        if (Volatile.Read(ref _initialized))
        {
            return;
        }

        lock (InitGate)
        {
            if (_initialized)
            {
                return;
            }

            var stjAsm = typeof(JsonSerializerOptions).Assembly;
            var memberAccessorType = stjAsm.GetType("System.Text.Json.Serialization.Metadata.MemberAccessor", throwOnError: false);
            var instanceField = memberAccessorType?.GetField("s_instance", BindingFlags.Static | BindingFlags.NonPublic);
            var memberAccessorInstance = instanceField?.GetValue(null);

            // MemberAccessor.s_instance is lazily initialized on the first reflection serialization call.
            // If STJ reflection has never run yet, nothing is cached yet—defer initialization until an instance exists.
            if (memberAccessorInstance is null)
            {
                return;
            }

            var clearMethod = memberAccessorInstance.GetType().GetMethod(
                "Clear",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                binder: null,
                types: Type.EmptyTypes,
                modifiers: null);
            if (clearMethod is not null)
            {
                _fallbackMemberAccessorClear = clearMethod.CreateDelegate<Action>(memberAccessorInstance);
            }

            _targetedEvictor = TryBuildTargetedConcurrentDictionaryEvictor(memberAccessorInstance);
            Volatile.Write(ref _initialized, true);
        }
    }

    private static Action<AssemblyLoadContext>? TryBuildTargetedConcurrentDictionaryEvictor(object memberAccessorInstance)
    {
        var accessorType = memberAccessorInstance.GetType();
        var outerCacheField = accessorType.GetField("_cache", BindingFlags.Instance | BindingFlags.NonPublic);
        var outerCache = outerCacheField?.GetValue(memberAccessorInstance);
        if (outerCache is null)
        {
            return null;
        }

        var innerDictField = outerCache.GetType().GetField("_cache", BindingFlags.Instance | BindingFlags.NonPublic);
        var innerDict = innerDictField?.GetValue(outerCache);
        if (innerDict is null)
        {
            return null;
        }

        var dictType = innerDict.GetType();
        if (!dictType.IsGenericType ||
            dictType.GetGenericTypeDefinition() != typeof(ConcurrentDictionary<,>))
        {
            return null;
        }

        var genericArgs = dictType.GetGenericArguments();
        if (genericArgs.Length != 2 || genericArgs[0] != typeof((string, Type, MemberInfo)))
        {
            return null;
        }

        var builderMethod = typeof(StjCollectibleCacheEvictor).GetMethod(
            nameof(CreateTypedEvictor),
            BindingFlags.Static | BindingFlags.NonPublic);
        if (builderMethod is null)
        {
            return null;
        }

        var typedBuilder = builderMethod.MakeGenericMethod(genericArgs[1]);
        return typedBuilder.Invoke(null, [innerDict]) as Action<AssemblyLoadContext>;
    }

    private static Action<AssemblyLoadContext> CreateTypedEvictor<TValue>(
        ConcurrentDictionary<(string, Type, MemberInfo), TValue> cache) =>
        unloadedContext =>
        {
            foreach (var pair in cache)
            {
                var key = pair.Key;
                if (ReferencesLoadContext(key.Item2, unloadedContext) ||
                    ReferencesLoadContext(key.Item3?.DeclaringType, unloadedContext) ||
                    ReferencesLoadContext(key.Item3?.ReflectedType, unloadedContext))
                {
                    cache.TryRemove(key, out _);
                }
            }
        };

    private static bool ReferencesLoadContext(Type? type, AssemblyLoadContext targetContext)
    {
        if (type is null || !type.IsCollectible)
        {
            return false;
        }

        if (ReferenceEquals(AssemblyLoadContext.GetLoadContext(type.Assembly), targetContext))
        {
            return true;
        }

        if (type.HasElementType && ReferencesLoadContext(type.GetElementType(), targetContext))
        {
            return true;
        }

        if (type.IsGenericType)
        {
            var args = type.GetGenericArguments();
            for (var i = 0; i < args.Length; i++)
            {
                if (ReferencesLoadContext(args[i], targetContext))
                {
                    return true;
                }
            }
        }

        return false;
    }
}
