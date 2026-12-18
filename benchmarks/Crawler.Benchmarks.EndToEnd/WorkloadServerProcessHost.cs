using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace Crawler.Benchmarks.EndToEnd;

/// <summary>
/// Manages a real separate OS child process hosting <c>Crawler.Benchmarks.WorkloadServer.dll</c>
/// on an ephemeral loopback TCP port (<c>127.0.0.1:&lt;freePort&gt;</c>) per TECHNICAL-SPEC.md §15.2,
/// waiting for HTTP <c>/health</c> readiness and guaranteeing full process-tree teardown in <c>DisposeAsync</c>.
/// </summary>
internal sealed class WorkloadServerProcessHost : IAsyncDisposable, IDisposable
{
    private readonly Process _process;
    private readonly StringBuilder _stderrBuffer = new();
    private readonly Lock _stderrLock = new();
    private int _disposed;

    private WorkloadServerProcessHost(Process process, Uri baseAddress, string serverDllPath)
    {
        _process = process;
        BaseAddress = baseAddress;
        ServerDllPath = serverDllPath;
    }

    public Uri BaseAddress { get; }

    public int Port => BaseAddress.Port;

    public int ProcessId => _process.Id;

    public string ServerDllPath { get; }

    public static async Task<WorkloadServerProcessHost> StartAsync(CancellationToken ct = default)
    {
        var dllPath = ResolveWorkloadServerDllPath();
        var dotnetExe = ResolveDotNetExecutable();
        var port = FindFreeLoopbackPort();
        var baseAddress = new Uri(string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{port}"), UriKind.Absolute);

        var psi = new ProcessStartInfo
        {
            FileName = dotnetExe,
            Arguments = $"\"{dllPath}\" --urls \"{baseAddress.AbsoluteUri.TrimEnd('/')}\" --Logging:LogLevel:Default=Warning --Logging:LogLevel:Microsoft.AspNetCore=Warning",
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
            WorkingDirectory = Path.GetDirectoryName(dllPath)!,
        };

        var process = new Process { StartInfo = psi };
        var host = new WorkloadServerProcessHost(process, baseAddress, dllPath);

        process.OutputDataReceived += static (_, _) => { /* drain stdout asynchronously to avoid pipe stall */ };
        process.ErrorDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (host._stderrLock)
                {
                    if (host._stderrBuffer.Length < 16_384)
                    {
                        host._stderrBuffer.AppendLine(e.Data);
                    }
                }
            }
        };

        try
        {
            if (!process.Start())
            {
                throw new InvalidOperationException($"Failed to start WorkloadServer process: {dotnetExe} {psi.Arguments}");
            }

            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            await host.WaitForHealthReadyAsync(TimeSpan.FromSeconds(20), ct).ConfigureAwait(false);
            return host;
        }
        catch
        {
            await host.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public (double TotalCpuMs, double WorkingSetMiB) SampleServerProcessMetrics()
    {
        try
        {
            _process.Refresh();
            if (_process.HasExited)
            {
                return (0.0, 0.0);
            }

            return (
                Math.Round(_process.TotalProcessorTime.TotalMilliseconds, 3),
                Math.Round(_process.WorkingSet64 / (1024.0 * 1024.0), 2));
        }
        catch
        {
            return (0.0, 0.0);
        }
    }

    private async Task WaitForHealthReadyAsync(TimeSpan timeout, CancellationToken ct)
    {
        using var http = new HttpClient { BaseAddress = BaseAddress, Timeout = TimeSpan.FromSeconds(2) };
        var deadline = Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);

        while (Stopwatch.GetTimestamp() < deadline)
        {
            ct.ThrowIfCancellationRequested();

            if (_process.HasExited)
            {
                throw new InvalidOperationException(
                    $"WorkloadServer process (PID {_process.Id}) exited prematurely with code {_process.ExitCode}. Stderr: {GetCapturedStderr()}");
            }

            try
            {
                using var resp = await http.GetAsync("/health", ct).ConfigureAwait(false);
                if (resp.IsSuccessStatusCode)
                {
                    return;
                }
            }
            catch (HttpRequestException)
            {
                // Still starting Kestrel socket.
            }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested)
            {
                // Health probe timed out; retry until overall deadline.
            }

            await Task.Delay(50, ct).ConfigureAwait(false);
        }

        throw new TimeoutException(
            $"WorkloadServer did not become healthy at '{BaseAddress}/health' within {timeout.TotalSeconds:F1}s. Stderr: {GetCapturedStderr()}");
    }

    private string GetCapturedStderr()
    {
        lock (_stderrLock)
        {
            return _stderrBuffer.ToString().Trim();
        }
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                _process.WaitForExit(5000);
            }
        }
        catch
        {
            // Best-effort process cleanup on teardown.
        }
        finally
        {
            _process.Dispose();
        }
    }

    private static int FindFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static string ResolveWorkloadServerDllPath()
    {
        var repoRoot = FindRepositoryRoot();
        string[] candidates =
        [
            Path.Combine(repoRoot, "benchmarks", "Crawler.Benchmarks.WorkloadServer", "bin", "Release", "net11.0", "Crawler.Benchmarks.WorkloadServer.dll"),
            Path.Combine(repoRoot, "benchmarks", "Crawler.Benchmarks.WorkloadServer", "bin", "Debug", "net11.0", "Crawler.Benchmarks.WorkloadServer.dll"),
        ];

        foreach (var path in candidates)
        {
            if (File.Exists(path))
            {
                return path;
            }
        }

        throw new FileNotFoundException(
            $"Could not locate compiled Crawler.Benchmarks.WorkloadServer.dll under '{repoRoot}'. Build Crawler.Framework.slnx in Release configuration first.",
            candidates[0]);
    }

    private static string ResolveDotNetExecutable()
    {
        var dotnetRoot = Environment.GetEnvironmentVariable("DOTNET_ROOT");
        if (!string.IsNullOrWhiteSpace(dotnetRoot))
        {
            var candidate = Path.Combine(dotnetRoot, OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet");
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }

        if (OperatingSystem.IsWindows())
        {
            var localAppData = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
            if (!string.IsNullOrWhiteSpace(localAppData))
            {
                var localCandidate = Path.Combine(localAppData, "Microsoft", "dotnet", "dotnet.exe");
                if (File.Exists(localCandidate))
                {
                    return localCandidate;
                }
            }
        }

        var procPath = Environment.ProcessPath;
        if (!string.IsNullOrWhiteSpace(procPath) &&
            Path.GetFileNameWithoutExtension(procPath).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
        {
            return procPath;
        }

        return OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet";
    }

    internal static string FindRepositoryRoot()
    {
        foreach (var seed in new[] { AppContext.BaseDirectory, Environment.CurrentDirectory })
        {
            var dir = new DirectoryInfo(seed);
            while (dir is not null)
            {
                if (File.Exists(Path.Combine(dir.FullName, "Crawler.Framework.slnx")))
                {
                    return dir.FullName;
                }

                dir = dir.Parent;
            }
        }

        throw new InvalidOperationException("Could not locate repository root containing Crawler.Framework.slnx.");
    }
}
