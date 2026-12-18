namespace Crawler.Abstractions.Execution;

/// <summary>
/// Single-owner crawl response aggregating immutable <see cref="TransportMetadata"/>, exclusive <see cref="ResponseBody"/>,
/// and an optional permit/lease release handle invoked idempotently exactly once on disposal (Design 01 §2, Design 02 §3, §5).
/// </summary>
public sealed class CrawlResponse : IDisposable, IAsyncDisposable
{
    private IAsyncDisposable? _releaseHandle;
    private int _disposed;

    /// <summary>
    /// Initializes a single-owner <see cref="CrawlResponse"/>.
    /// </summary>
    /// <param name="metadata">Immutable transport metadata.</param>
    /// <param name="body">Single-owner response body.</param>
    /// <param name="releaseHandle">Optional permit/lease release handle disposed idempotently once when this response is disposed.</param>
    public CrawlResponse(
        TransportMetadata metadata,
        ResponseBody body,
        IAsyncDisposable? releaseHandle = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(body);

        Metadata = metadata;
        Body = body;
        _releaseHandle = releaseHandle;
    }

    /// <summary>
    /// Initializes a single-owner <see cref="CrawlResponse"/> with an async release callback.
    /// </summary>
    public CrawlResponse(
        TransportMetadata metadata,
        ResponseBody body,
        Func<ValueTask> onDisposeAsync)
        : this(metadata, body, new CallbackReleaseHandle(onDisposeAsync))
    {
    }

    /// <summary>Gets the immutable transport metadata.</summary>
    public TransportMetadata Metadata { get; }

    /// <summary>Gets the exclusive response body.</summary>
    public ResponseBody Body { get; }

    /// <summary>Gets the HTTP status code.</summary>
    public int StatusCode => Metadata.StatusCode;

    /// <summary>Gets the final URI after validated redirects.</summary>
    public Uri FinalUri => Metadata.FinalUri;

    /// <summary>Gets the ordered immutable response headers.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Headers => Metadata.Headers;

    /// <summary>Gets a value indicating whether the status code is in the 2xx range.</summary>
    public bool IsSuccessStatusCode => Metadata.IsSuccessStatusCode;

    /// <summary>Gets a value indicating whether this response has been disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        var release = Interlocked.Exchange(ref _releaseHandle, null);
        try
        {
            Body.Dispose();
        }
        finally
        {
            if (release is IDisposable syncDisposable)
            {
                syncDisposable.Dispose();
            }
            else if (release is not null)
            {
                var vt = release.DisposeAsync();
                if (vt.IsCompleted)
                {
                    vt.GetAwaiter().GetResult();
                }
                else
                {
                    vt.AsTask().GetAwaiter().GetResult();
                }
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        var release = Interlocked.Exchange(ref _releaseHandle, null);
        try
        {
            await Body.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            if (release is not null)
            {
                await release.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private sealed class CallbackReleaseHandle : IAsyncDisposable, IDisposable
    {
        private Func<ValueTask>? _callback;

        public CallbackReleaseHandle(Func<ValueTask> callback)
        {
            ArgumentNullException.ThrowIfNull(callback);
            _callback = callback;
        }

        public ValueTask DisposeAsync()
        {
            var cb = Interlocked.Exchange(ref _callback, null);
            return cb is not null ? cb() : ValueTask.CompletedTask;
        }

        public void Dispose()
        {
            var vt = DisposeAsync();
            if (vt.IsCompleted)
            {
                vt.GetAwaiter().GetResult();
            }
            else
            {
                vt.AsTask().GetAwaiter().GetResult();
            }
        }
    }
}
