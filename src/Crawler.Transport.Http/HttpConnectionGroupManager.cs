using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Crawler.Abstractions.Execution;

namespace Crawler.Transport.Http;

/// <summary>
/// DNS resolution seam enabling deterministic SSRF and DNS-rebinding testing alongside production <see cref="Dns"/> resolution.
/// </summary>
public interface IDnsResolver
{
    /// <summary>Resolves all IP addresses for <paramref name="host"/>.</summary>
    ValueTask<IPAddress[]> ResolveAsync(string host, CancellationToken ct = default);
}

/// <summary>
/// Default production <see cref="IDnsResolver"/> backed by <see cref="Dns.GetHostAddressesAsync(string, CancellationToken)"/>.
/// </summary>
public sealed class SystemDnsResolver : IDnsResolver
{
    /// <summary>Gets the singleton default resolver instance.</summary>
    public static SystemDnsResolver Instance { get; } = new();

    /// <inheritdoc />
    public async ValueTask<IPAddress[]> ResolveAsync(string host, CancellationToken ct = default) =>
        await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
}

/// <summary>
/// Partition key governing <see cref="SocketsHttpHandler"/> / <see cref="HttpMessageInvoker"/> connection pooling isolation
/// (Design 02 §4, TECHNICAL-SPEC.md §9.1).
/// </summary>
public readonly record struct HttpConnectionGroupKey
{
    /// <summary>Initializes a validated <see cref="HttpConnectionGroupKey"/>.</summary>
    public HttpConnectionGroupKey(string origin, string authScope, string proxyIdentity, string isolationScope)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(origin);
        ArgumentException.ThrowIfNullOrWhiteSpace(authScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(proxyIdentity);
        ArgumentException.ThrowIfNullOrWhiteSpace(isolationScope);

        Origin = origin;
        AuthScope = authScope;
        ProxyIdentity = proxyIdentity;
        IsolationScope = isolationScope;
    }

    /// <summary>Gets the canonical origin (<c>scheme://host:port</c>).</summary>
    public string Origin { get; }

    /// <summary>Gets the tenant/session authorization isolation scope.</summary>
    public string AuthScope { get; }

    /// <summary>Gets the non-secret proxy/egress pool identity.</summary>
    public string ProxyIdentity { get; }

    /// <summary>Gets the logical source/isolation boundary.</summary>
    public string IsolationScope { get; }

    /// <summary>Builds a canonical origin string (<c>scheme://host:port</c>) from an absolute <see cref="Uri"/>.</summary>
    public static string BuildOrigin(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        if (!uri.IsAbsoluteUri)
        {
            throw new ArgumentException("Origin requires an absolute URI.", nameof(uri));
        }

        // Uri.Scheme and Uri.IdnHost are normalized by System.Uri without needing ToLowerInvariant.
        var host = uri.HostNameType == UriHostNameType.IPv6 ? $"[{uri.IdnHost}]" : uri.IdnHost;
        return string.Create(CultureInfo.InvariantCulture, $"{uri.Scheme}://{host}:{uri.Port}");
    }
}

/// <summary>
/// Reference-counted lease on a pooled <see cref="HttpMessageInvoker"/> ensuring LRU or idle eviction never disposes
/// an active connection group while requests or streaming bodies are still in flight.
/// </summary>
public sealed class HttpConnectionGroupLease : IDisposable
{
    private readonly Action _onRelease;
    private int _disposed;

    internal HttpConnectionGroupLease(HttpConnectionGroupKey key, HttpMessageInvoker invoker, Action onRelease)
    {
        Key = key;
        Invoker = invoker;
        _onRelease = onRelease;
    }

    /// <summary>Gets the connection group key associated with this lease.</summary>
    public HttpConnectionGroupKey Key { get; }

    /// <summary>Gets the leased <see cref="HttpMessageInvoker"/>.</summary>
    public HttpMessageInvoker Invoker { get; }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _onRelease();
        }
    }
}

/// <summary>
/// Bounded LRU manager for pooled <see cref="HttpMessageInvoker"/> / <see cref="SocketsHttpHandler"/> instances.
/// Enforces <c>UseCookies = false</c>, <c>AllowAutoRedirect = false</c>, <c>AutomaticDecompression = None</c>,
/// and DNS-rebinding-safe <see cref="SocketsHttpHandler.ConnectCallback"/> validation (Design 02 §4, §9.1).
/// </summary>
public sealed class HttpConnectionGroupManager : IDisposable
{
    private readonly HttpTransportOptions _options;
    private readonly SsrfValidator _ssrfValidator;
    private readonly IDnsResolver _dnsResolver;
    private readonly Lock _gate = new();
    private readonly Dictionary<HttpConnectionGroupKey, LinkedListNode<GroupEntry>> _entries = new();
    private readonly LinkedList<GroupEntry> _lru = new();

    private long _totalCreatedGroups;
    private long _totalEvictedGroups;
    private bool _disposed;

    /// <summary>Initializes a bounded <see cref="HttpConnectionGroupManager"/>.</summary>
    public HttpConnectionGroupManager(
        HttpTransportOptions? options = null,
        SsrfValidator? ssrfValidator = null,
        IDnsResolver? dnsResolver = null)
    {
        _options = options ?? new HttpTransportOptions();
        _options.Validate();
        _ssrfValidator = ssrfValidator ?? new SsrfValidator(_options.SsrfPolicy);
        _dnsResolver = dnsResolver ?? SystemDnsResolver.Instance;
    }

    /// <summary>Gets the current number of cached connection groups.</summary>
    public int ActiveGroupCount
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>Gets the cumulative count of created connection groups.</summary>
    public long TotalCreatedGroups => Volatile.Read(ref _totalCreatedGroups);

    /// <summary>Gets the cumulative count of evicted connection groups.</summary>
    public long TotalEvictedGroups => Volatile.Read(ref _totalEvictedGroups);

    /// <summary>
    /// Acquires a reference-counted lease for <paramref name="key"/>, evicting idle or least-recently-used groups
    /// without disrupting in-flight requests.
    /// </summary>
    public HttpConnectionGroupLease Acquire(HttpConnectionGroupKey key)
    {
        List<GroupEntry>? toDispose = null;
        GroupEntry entry;

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            var nowTs = Stopwatch.GetTimestamp();
            EvictIdleTailLocked(nowTs, _options.PooledConnectionIdleTimeout, ref toDispose);

            if (_entries.TryGetValue(key, out var existingNode))
            {
                entry = existingNode.Value;
                entry.LastUsedTimestamp = nowTs;
                entry.ActiveUsers++;
                _lru.Remove(existingNode);
                _lru.AddFirst(existingNode);
            }
            else
            {
                var invoker = CreateInvoker();
                entry = new GroupEntry(key, invoker, nowTs)
                {
                    ActiveUsers = 1,
                };
                var node = new LinkedListNode<GroupEntry>(entry);
                entry.Node = node;
                _lru.AddFirst(node);
                _entries.Add(key, node);
                Interlocked.Increment(ref _totalCreatedGroups);

                while (_entries.Count > _options.MaxConnectionGroups && _lru.Last is not null)
                {
                    var tailNode = _lru.Last;
                    var tailEntry = tailNode.Value;
                    if (ReferenceEquals(tailEntry, entry))
                    {
                        break;
                    }

                    _lru.RemoveLast();
                    tailEntry.Node = null;
                    _entries.Remove(tailEntry.Key);
                    tailEntry.Evicted = true;
                    Interlocked.Increment(ref _totalEvictedGroups);

                    if (tailEntry.ActiveUsers == 0)
                    {
                        toDispose ??= [];
                        toDispose.Add(tailEntry);
                    }
                }
            }
        }

        DisposeEntries(toDispose);
        return new HttpConnectionGroupLease(key, entry.Invoker, () => Release(entry));
    }

    /// <summary>Evicts cached groups that have been idle longer than <paramref name="idleTimeout"/> and have zero active leases.</summary>
    public int EvictIdleGroups(TimeSpan? idleTimeout = null)
    {
        var threshold = idleTimeout ?? _options.PooledConnectionIdleTimeout;
        if (threshold < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(idleTimeout), "Idle timeout cannot be negative.");
        }

        List<GroupEntry>? toDispose = null;
        var evicted = 0;

        lock (_gate)
        {
            if (_disposed)
            {
                return 0;
            }

            evicted = EvictIdleTailLocked(Stopwatch.GetTimestamp(), threshold, ref toDispose);
        }

        DisposeEntries(toDispose);
        return evicted;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        List<GroupEntry>? toDispose = null;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            for (var node = _lru.First; node is not null; node = node.Next)
            {
                var entry = node.Value;
                entry.Evicted = true;
                entry.Node = null;
                if (entry.ActiveUsers == 0)
                {
                    toDispose ??= [];
                    toDispose.Add(entry);
                }
            }

            _entries.Clear();
            _lru.Clear();
        }

        DisposeEntries(toDispose);
    }

    private void Release(GroupEntry entry)
    {
        var shouldDispose = false;
        lock (_gate)
        {
            entry.ActiveUsers--;
            entry.LastUsedTimestamp = Stopwatch.GetTimestamp();
            if (entry.ActiveUsers == 0 && entry.Evicted)
            {
                shouldDispose = true;
            }
            else if (!entry.Evicted && entry.Node is not null)
            {
                // Maintain strict monotonic LastUsedTimestamp order from head (newest) to tail (oldest)
                // so idle tail eviction never gets blocked behind a recently-released long-running entry (WP04A-05).
                _lru.Remove(entry.Node);
                _lru.AddFirst(entry.Node);
            }
        }

        if (shouldDispose)
        {
            entry.Invoker.Dispose();
        }
    }

    private int EvictIdleTailLocked(long nowTs, TimeSpan idleTimeout, ref List<GroupEntry>? toDispose)
    {
        var evicted = 0;
        var node = _lru.Last;

        while (node is not null)
        {
            var prev = node.Previous;
            var candidate = node.Value;
            var elapsed = Stopwatch.GetElapsedTime(candidate.LastUsedTimestamp, nowTs);
            if (elapsed < idleTimeout)
            {
                // LRU is monotonically ordered newest-at-head to oldest-at-tail.
                break;
            }

            if (candidate.ActiveUsers == 0)
            {
                _lru.Remove(node);
                candidate.Node = null;
                _entries.Remove(candidate.Key);
                candidate.Evicted = true;
                Interlocked.Increment(ref _totalEvictedGroups);
                toDispose ??= [];
                toDispose.Add(candidate);
                evicted++;
            }

            node = prev;
        }

        return evicted;
    }

    private HttpMessageInvoker CreateInvoker()
    {
        var handler = new SocketsHttpHandler
        {
            // NEVER share CookieContainer state across requests or tenants (Design 02 §4).
            UseCookies = false,
            // NEVER follow redirects blindly; StandardHttpTransport validates every hop against SSRF & signing rules.
            AllowAutoRedirect = false,
            // NEVER allow unbounded automatic decompression; StandardHttpTransport enforces ratio & byte caps.
            AutomaticDecompression = DecompressionMethods.None,
            PooledConnectionLifetime = _options.PooledConnectionLifetime,
            PooledConnectionIdleTimeout = _options.PooledConnectionIdleTimeout,
            MaxConnectionsPerServer = _options.MaxConnectionsPerServer,
            ConnectTimeout = _options.ConnectTimeout,
            UseProxy = _options.Proxy is not null,
            Proxy = _options.Proxy,
        };

        if (_options.Proxy is null)
        {
            // Real DNS-rebinding defense: resolve DNS, validate EVERY resolved IP against SsrfValidator,
            // and connect directly to the validated IPAddress (SocketsHttpHandler retains original Host for TLS SNI).
            handler.ConnectCallback = ConnectValidatedAsync;
        }

        return new HttpMessageInvoker(handler, disposeHandler: true);
    }

    private async ValueTask<Stream> ConnectValidatedAsync(SocketsHttpConnectionContext context, CancellationToken ct)
    {
        var host = context.DnsEndPoint.Host;
        var port = context.DnsEndPoint.Port;

        IPAddress[] addresses;
        if (IPAddress.TryParse(host, out var literalAddress))
        {
            addresses = [literalAddress];
        }
        else
        {
            _ssrfValidator.ValidateHostName(host, port);
            try
            {
                addresses = await _dnsResolver.ResolveAsync(host, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                throw new HttpTransportException(
                    ErrorCategory.TransientNetwork,
                    $"DNS resolution failed for host '{host}'.",
                    innerException: ex);
            }

            if (addresses is null || addresses.Length == 0)
            {
                throw new HttpTransportException(
                    ErrorCategory.TransientNetwork,
                    $"DNS resolution returned no IP addresses for host '{host}'.");
            }
        }

        // Validate EVERY resolved IP before opening ANY socket (eliminates mixed-record DNS rebinding).
        for (var i = 0; i < addresses.Length; i++)
        {
            _ssrfValidator.ValidateAddress(addresses[i], port);
        }

        Exception? lastFailure = null;
        for (var i = 0; i < addresses.Length; i++)
        {
            var address = addresses[i];
            var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
            };

            try
            {
                await socket.ConnectAsync(new IPEndPoint(address, port), ct).ConfigureAwait(false);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch (OperationCanceledException)
            {
                socket.Dispose();
                throw;
            }
            catch (Exception ex)
            {
                socket.Dispose();
                lastFailure = ex;
            }
        }

        throw new HttpTransportException(
            ErrorCategory.TransientNetwork,
            string.Create(CultureInfo.InvariantCulture, $"Failed to connect to '{host}:{port}'."),
            innerException: lastFailure);
    }

    private static void DisposeEntries(List<GroupEntry>? entries)
    {
        if (entries is null)
        {
            return;
        }

        for (var i = 0; i < entries.Count; i++)
        {
            entries[i].Invoker.Dispose();
        }
    }

    private sealed class GroupEntry(HttpConnectionGroupKey key, HttpMessageInvoker invoker, long lastUsedTimestamp)
    {
        public HttpConnectionGroupKey Key { get; } = key;

        public HttpMessageInvoker Invoker { get; } = invoker;

        public LinkedListNode<GroupEntry>? Node { get; set; }

        public long LastUsedTimestamp { get; set; } = lastUsedTimestamp;

        public int ActiveUsers { get; set; }

        public bool Evicted { get; set; }
    }
}
