using System.Threading.Channels;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Ports;
using StackExchange.Redis;

namespace Crawler.Coordination.Redis;

/// <summary>
/// Rebuildable Redis/Garnet cache and fire-and-forget Pub/Sub wakeup adapter implementing
/// <see cref="ICacheCoordinator"/> and <see cref="IWakeupBus"/> via <c>StackExchange.Redis</c>.
/// Strictly enforces <c>crawler:{tenant}:{key}</c> prefixing and bounded TTLs; NEVER acts as authoritative task truth
/// (TECHNICAL-SPEC.md §11.3).
/// </summary>
public sealed class RedisCacheCoordinator : ICacheCoordinator, IWakeupBus, IAsyncDisposable, IDisposable
{
    private readonly RedisCoordinationOptions _options;
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly bool _ownsMultiplexer;
    private long _transientCacheErrors;
    private int _disposed;

    /// <summary>Initializes a standalone <see cref="RedisCacheCoordinator"/> owning its <see cref="ConnectionMultiplexer"/>.</summary>
    public RedisCacheCoordinator(RedisCoordinationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(requireConfiguration: true);
        _options = options;
        _multiplexer = ConnectionMultiplexer.Connect(options.Configuration);
        _ownsMultiplexer = true;
    }

    /// <summary>Initializes a <see cref="RedisCacheCoordinator"/> sharing an existing <see cref="IConnectionMultiplexer"/>.</summary>
    public RedisCacheCoordinator(RedisCoordinationOptions options, IConnectionMultiplexer sharedMultiplexer)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedMultiplexer);
        options.Validate(requireConfiguration: false);
        _options = options;
        _multiplexer = sharedMultiplexer;
        _ownsMultiplexer = false;
    }

    /// <summary>Gets the count of transient Redis cache errors absorbed safely in fail-open mode.</summary>
    public long TransientCacheErrorCount => Volatile.Read(ref _transientCacheErrors);

    /// <summary>Formats a strict tenant-isolated Redis key (<c>{KeyPrefix}:{TenantId}:{key}</c>).</summary>
    public string FormatKey(string key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        var trimmed = key.Trim();
        for (var i = 0; i < trimmed.Length; i++)
        {
            if (char.IsControl(trimmed[i]))
            {
                throw new ArgumentException("Cache key must not contain control characters.", nameof(key));
            }
        }

        return $"{_options.KeyPrefix.Trim()}:{_options.TenantId.Trim()}:{trimmed}";
    }

    /// <inheritdoc />
    public async ValueTask<ReadOnlyMemory<byte>?> GetAsync(string key, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var redisKey = FormatKey(key);
        try
        {
            var db = _multiplexer.GetDatabase(_options.Database);
            var value = await db.StringGetAsync(redisKey).ConfigureAwait(false);
            if (value.IsNull)
            {
                return null;
            }

            return (byte[]?)value;
        }
        catch (RedisException) when (_options.FailOpenOnCacheError)
        {
            Interlocked.Increment(ref _transientCacheErrors);
            return null;
        }
    }

    /// <inheritdoc />
    public async ValueTask SetAsync(string key, ReadOnlyMemory<byte> value, TimeSpan ttl, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        if (ttl <= TimeSpan.Zero || ttl > _options.MaxAllowedTtl)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ttl),
                $"Cache TTL must be strictly positive and <= MaxAllowedTtl ({_options.MaxAllowedTtl}).");
        }

        var redisKey = FormatKey(key);
        try
        {
            var db = _multiplexer.GetDatabase(_options.Database);
            _ = await db.StringSetAsync(redisKey, value, expiry: ttl).ConfigureAwait(false);
        }
        catch (RedisException) when (_options.FailOpenOnCacheError)
        {
            Interlocked.Increment(ref _transientCacheErrors);
        }
    }

    /// <inheritdoc />
    public async ValueTask RemoveAsync(string key, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        var redisKey = FormatKey(key);
        try
        {
            var db = _multiplexer.GetDatabase(_options.Database);
            _ = await db.KeyDeleteAsync(redisKey).ConfigureAwait(false);
        }
        catch (RedisException) when (_options.FailOpenOnCacheError)
        {
            Interlocked.Increment(ref _transientCacheErrors);
        }
    }

    /// <inheritdoc />
    public async ValueTask PublishWakeupAsync(string channel, string payload, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(payload);

        var redisChannel = FormatWakeupChannel(channel);
        try
        {
            var subscriber = _multiplexer.GetSubscriber();
            _ = await subscriber.PublishAsync(redisChannel, payload).ConfigureAwait(false);
        }
        catch (RedisException) when (_options.FailOpenOnCacheError)
        {
            Interlocked.Increment(ref _transientCacheErrors);
        }
    }

    /// <inheritdoc />
    public async ValueTask<IAsyncDisposable> SubscribeWakeupAsync(
        string channel,
        Func<string, ValueTask> handler,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(handler);

        var redisChannel = FormatWakeupChannel(channel);
        var subscriber = _multiplexer.GetSubscriber();
        var queue = await subscriber.SubscribeAsync(redisChannel).ConfigureAwait(false);

        return new WakeupSubscriptionHandle(queue, handler);
    }

    private RedisChannel FormatWakeupChannel(string channel) =>
        RedisChannel.Literal($"{_options.KeyPrefix.Trim()}:{_options.TenantId.Trim()}:wakeup:{channel.Trim()}");

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsMultiplexer)
        {
            _multiplexer.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsMultiplexer)
        {
            await _multiplexer.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class WakeupSubscriptionHandle : IAsyncDisposable
    {
        private readonly ChannelMessageQueue _queue;
        private readonly Channel<string> _boundedBridge;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _pumpTask;
        private int _disposed;

        public WakeupSubscriptionHandle(ChannelMessageQueue queue, Func<string, ValueTask> handler)
        {
            _queue = queue;
            _boundedBridge = Channel.CreateBounded<string>(new BoundedChannelOptions(256)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.DropOldest,
            });

            _queue.OnMessage(msg =>
            {
                var payload = msg.Message.IsNull ? string.Empty : (string)msg.Message!;
                _boundedBridge.Writer.TryWrite(payload);
            });

            _pumpTask = PumpAsync(handler);
        }

        private async Task PumpAsync(Func<string, ValueTask> handler)
        {
            try
            {
                await foreach (var payload in _boundedBridge.Reader.ReadAllAsync(_cts.Token).ConfigureAwait(false))
                {
                    try
                    {
                        await handler(payload).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Wakeup signals are fire-and-forget hints; handler errors must not kill the subscriber loop.
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Clean unsubscribe.
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            try
            {
                await _queue.UnsubscribeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort unsubscribe on shutdown.
            }

            _boundedBridge.Writer.TryComplete();
            await _cts.CancelAsync().ConfigureAwait(false);
            try
            {
                await _pumpTask.ConfigureAwait(false);
            }
            catch
            {
                // Ignore cancellation/shutdown errors.
            }

            _cts.Dispose();
        }
    }
}
