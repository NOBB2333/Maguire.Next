using System.Reflection;
using System.Runtime.Loader;
using Crawler.Hosting.Plugins.Packaging;

namespace Crawler.Hosting.Plugins.Loading;

/// <summary>
/// Collectible <see cref="AssemblyLoadContext"/> isolating a single Spider Package version's private managed
/// and unmanaged dependencies while sharing explicit host contract assemblies and platform runtime assemblies
/// from <see cref="AssemblyLoadContext.Default"/> (Design 06 §1).
/// Allows plugin-private dependencies (even those starting with <c>System.*</c> or <c>Microsoft.Extensions.*</c>
/// when not part of the host's trusted platform set) to resolve privately inside the plugin context.
/// </summary>
public sealed class PluginLoadContext : AssemblyLoadContext
{
    private static readonly HashSet<string> SharedHostAssemblyNames = BuildSharedHostAssemblySet();

    private readonly AssemblyDependencyResolver _resolver;
    private readonly string _packageDirectoryFullPath;

    /// <summary>
    /// Initializes a collectible <see cref="PluginLoadContext"/> anchored at <paramref name="entryAssemblyPath"/>
    /// within immutable package directory <paramref name="packageDirectory"/>.
    /// </summary>
    public PluginLoadContext(string name, string entryAssemblyPath, string packageDirectory)
        : base(name, isCollectible: true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(entryAssemblyPath);
        ArgumentException.ThrowIfNullOrWhiteSpace(packageDirectory);

        _packageDirectoryFullPath = Path.GetFullPath(packageDirectory);
        var fullEntryPath = Path.GetFullPath(entryAssemblyPath);

        if (!SpiderManifestValidator.IsPathStrictlyContainedIn(_packageDirectoryFullPath, fullEntryPath))
        {
            throw new InvalidDataException(
                $"Entry assembly '{entryAssemblyPath}' resolves outside package directory '{_packageDirectoryFullPath}'.");
        }

        _resolver = new AssemblyDependencyResolver(fullEntryPath);
    }

    /// <summary>
    /// Determines whether <paramref name="assemblyName"/> belongs to the explicit shared host contract surface
    /// or the host's trusted .NET platform assemblies and must therefore resolve from <see cref="AssemblyLoadContext.Default"/>.
    /// </summary>
    public static bool IsSharedHostAssembly(AssemblyName assemblyName)
    {
        ArgumentNullException.ThrowIfNull(assemblyName);

        var simpleName = assemblyName.Name;
        if (string.IsNullOrWhiteSpace(simpleName))
        {
            return true;
        }

        return SharedHostAssemblyNames.Contains(simpleName);
    }

    /// <summary>
    /// Loads the package entry assembly (and its sibling <c>.pdb</c> symbols when present) without holding OS file locks.
    /// </summary>
    public Assembly LoadEntryAssembly(string entryAssemblyPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entryAssemblyPath);

        var fullPath = Path.GetFullPath(entryAssemblyPath);
        if (!SpiderManifestValidator.IsPathStrictlyContainedIn(_packageDirectoryFullPath, fullPath))
        {
            throw new InvalidDataException(
                $"Entry assembly '{entryAssemblyPath}' resolves outside package directory '{_packageDirectoryFullPath}'.");
        }

        return LoadManagedAssemblyWithoutFileLock(fullPath);
    }

    /// <inheritdoc />
    protected override Assembly? Load(AssemblyName assemblyName)
    {
        if (string.IsNullOrWhiteSpace(assemblyName.Name) || IsSharedHostAssembly(assemblyName))
        {
            return null;
        }

        var resolvedPath = _resolver.ResolveAssemblyToPath(assemblyName);
        if (resolvedPath is null)
        {
            var directCandidate = Path.Combine(_packageDirectoryFullPath, assemblyName.Name + ".dll");
            if (SpiderManifestValidator.IsPathStrictlyContainedIn(_packageDirectoryFullPath, directCandidate) &&
                File.Exists(directCandidate))
            {
                resolvedPath = directCandidate;
            }
        }

        if (resolvedPath is null)
        {
            return null;
        }

        var fullPath = Path.GetFullPath(resolvedPath);
        if (!SpiderManifestValidator.IsPathStrictlyContainedIn(_packageDirectoryFullPath, fullPath))
        {
            throw new InvalidDataException(
                $"Plugin dependency '{assemblyName.Name}' resolved to '{fullPath}' outside immutable package root '{_packageDirectoryFullPath}'.");
        }

        return LoadManagedAssemblyWithoutFileLock(fullPath);
    }

    /// <inheritdoc />
    protected override IntPtr LoadUnmanagedDll(string unmanagedDllName)
    {
        if (string.IsNullOrWhiteSpace(unmanagedDllName))
        {
            return IntPtr.Zero;
        }

        var libraryPath = _resolver.ResolveUnmanagedDllToPath(unmanagedDllName);
        if (libraryPath is null)
        {
            return IntPtr.Zero;
        }

        var fullPath = Path.GetFullPath(libraryPath);
        if (!SpiderManifestValidator.IsPathStrictlyContainedIn(_packageDirectoryFullPath, fullPath))
        {
            throw new InvalidDataException(
                $"Plugin native library '{unmanagedDllName}' resolved outside immutable package root '{_packageDirectoryFullPath}'.");
        }

        return LoadUnmanagedDllFromPath(fullPath);
    }

    private Assembly LoadManagedAssemblyWithoutFileLock(string assemblyFullPath)
    {
        var peBytes = File.ReadAllBytes(assemblyFullPath);
        using var peStream = new MemoryStream(peBytes, writable: false);

        var pdbPath = Path.ChangeExtension(assemblyFullPath, ".pdb");
        if (SpiderManifestValidator.IsPathStrictlyContainedIn(_packageDirectoryFullPath, pdbPath) &&
            File.Exists(pdbPath))
        {
            var pdbBytes = File.ReadAllBytes(pdbPath);
            using var pdbStream = new MemoryStream(pdbBytes, writable: false);
            return LoadFromStream(peStream, pdbStream);
        }

        return LoadFromStream(peStream);
    }

    private static HashSet<string> BuildSharedHostAssemblySet()
    {
        // Explicit host-boundary contract assemblies that MUST preserve type identity with AssemblyLoadContext.Default.
        var shared = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "Crawler.Abstractions",
            "Crawler.Sdk",
            "netstandard",
            "mscorlib",
            "System",
            "System.Private.CoreLib",
            "System.Runtime",
            "Microsoft.Extensions.Configuration.Abstractions",
            "Microsoft.Extensions.DependencyInjection.Abstractions",
            "Microsoft.Extensions.Hosting.Abstractions",
            "Microsoft.Extensions.Logging.Abstractions",
            "Microsoft.Extensions.Options",
            "Microsoft.Extensions.Primitives",
        };

        // Add ONLY actual host-platform assemblies present in TRUSTED_PLATFORM_ASSEMBLIES (never blanket-blocking private plugin System.* / Microsoft.Extensions.* NuGet deps!).
        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (var entry in tpa.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
            {
                var name = Path.GetFileNameWithoutExtension(entry);
                if (string.IsNullOrWhiteSpace(name))
                {
                    continue;
                }

                if (name.StartsWith("System.", StringComparison.OrdinalIgnoreCase) ||
                    name.StartsWith("Microsoft.AspNetCore.", StringComparison.OrdinalIgnoreCase) ||
                    name.StartsWith("Microsoft.Win32.", StringComparison.OrdinalIgnoreCase) ||
                    name.StartsWith("Microsoft.CSharp", StringComparison.OrdinalIgnoreCase))
                {
                    shared.Add(name);
                }
            }
        }

        return shared;
    }
}
