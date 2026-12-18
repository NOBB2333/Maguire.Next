using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace Crawler.Hosting.Plugins.Packaging;

/// <summary>
/// Deterministic canonical SHA-256 content hasher for Spider Packages (Design 05 §1).
/// Computes identical digests over sorted normalized relative paths and byte contents regardless of
/// whether the package was delivered as a directory or a <c>.spider</c> ZIP archive.
/// </summary>
public static class SpiderPackageHasher
{
    internal static readonly byte[] FormatHeaderUtf8 = "crawler.spider.package.sha256.v1\n"u8.ToArray();
    private const int StreamBufferSize = 64 * 1024;

    /// <summary>
    /// Computes the canonical lowercase hexadecimal SHA-256 content digest of all files within <paramref name="packageDirectory"/>.
    /// </summary>
    public static async ValueTask<string> ComputeDirectoryHashAsync(
        string packageDirectory,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageDirectory);

        var rootFullPath = Path.GetFullPath(packageDirectory);
        if (!Directory.Exists(rootFullPath))
        {
            throw new DirectoryNotFoundException($"Package directory '{rootFullPath}' does not exist.");
        }

        var entries = CollectCanonicalFiles(rootFullPath);
        if (entries.Count == 0)
        {
            throw new InvalidDataException($"Package directory '{rootFullPath}' contains no files.");
        }

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        hasher.AppendData(FormatHeaderUtf8);

        var lengthPrefix4 = new byte[4];
        var lengthPrefix8 = new byte[8];
        var buffer = ArrayPool<byte>.Shared.Rent(StreamBufferSize);
        try
        {
            foreach (var (relativePath, fullPath) in entries)
            {
                ct.ThrowIfCancellationRequested();

                var pathBytes = Encoding.UTF8.GetBytes(relativePath);
                BinaryPrimitives.WriteInt32LittleEndian(lengthPrefix4, pathBytes.Length);
                hasher.AppendData(lengthPrefix4);
                hasher.AppendData(pathBytes);

                await using var stream = new FileStream(
                    fullPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read,
                    StreamBufferSize,
                    useAsync: true);

                var expectedLength = stream.Length;
                BinaryPrimitives.WriteInt64LittleEndian(lengthPrefix8, expectedLength);
                hasher.AppendData(lengthPrefix8);

                long bytesReadTotal = 0;
                int read;
                while ((read = await stream.ReadAsync(buffer.AsMemory(0, StreamBufferSize), ct).ConfigureAwait(false)) > 0)
                {
                    hasher.AppendData(buffer, 0, read);
                    bytesReadTotal += read;
                }

                if (bytesReadTotal != expectedLength)
                {
                    throw new IOException(
                        $"Package file '{relativePath}' changed length during hashing (expected {expectedLength} bytes, read {bytesReadTotal}).");
                }
            }

            var hashBytes = hasher.GetHashAndReset();
            return Convert.ToHexStringLower(hashBytes);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Collects and validates all files in <paramref name="rootFullPath"/> sorted canonically by normalized forward-slash relative path,
    /// manually traversing subdirectories and rejecting any symbolic link or junction (including on the root directory itself)
    /// before entering it.
    /// </summary>
    internal static List<(string RelativePath, string FullPath)> CollectCanonicalFiles(string rootFullPath)
    {
        var rootAttrs = File.GetAttributes(rootFullPath);
        if ((rootAttrs & FileAttributes.ReparsePoint) != 0)
        {
            throw new InvalidDataException($"Package root directory '{rootFullPath}' is a symbolic link or junction, which is not permitted.");
        }

        var entries = new List<(string RelativePath, string FullPath)>();
        var caseInsensitiveCheck = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var pendingDirectories = new Stack<string>();
        pendingDirectories.Push(rootFullPath);

        while (pendingDirectories.Count > 0)
        {
            var currentDir = pendingDirectories.Pop();

            foreach (var subDir in Directory.EnumerateDirectories(currentDir))
            {
                var subAttrs = File.GetAttributes(subDir);
                if ((subAttrs & FileAttributes.ReparsePoint) != 0)
                {
                    throw new InvalidDataException($"Package directory '{subDir}' is a symbolic link or junction, which is not permitted.");
                }

                if (!SpiderManifestValidator.IsPathStrictlyContainedIn(rootFullPath, subDir))
                {
                    throw new InvalidDataException($"Package directory '{subDir}' escapes package root '{rootFullPath}'.");
                }

                pendingDirectories.Push(subDir);
            }

            foreach (var filePath in Directory.EnumerateFiles(currentDir))
            {
                var attrs = File.GetAttributes(filePath);
                if ((attrs & FileAttributes.ReparsePoint) != 0)
                {
                    throw new InvalidDataException($"Package file '{filePath}' is a symbolic link or reparse point, which is not permitted.");
                }

                if (!SpiderManifestValidator.IsPathStrictlyContainedIn(rootFullPath, filePath))
                {
                    throw new InvalidDataException($"Package file '{filePath}' escapes package root '{rootFullPath}'.");
                }

                var relative = Path.GetRelativePath(rootFullPath, filePath).Replace('\\', '/');
                if (!SpiderManifestValidator.TryValidateSafeRelativePath(relative, "packageEntry", out var normalized, out var error))
                {
                    throw new InvalidDataException(error);
                }

                if (!caseInsensitiveCheck.Add(normalized))
                {
                    throw new InvalidDataException($"Package contains case-conflicting entry path '{normalized}'.");
                }

                entries.Add((normalized, filePath));
            }
        }

        entries.Sort(static (a, b) => string.CompareOrdinal(a.RelativePath, b.RelativePath));
        return entries;
    }
}
