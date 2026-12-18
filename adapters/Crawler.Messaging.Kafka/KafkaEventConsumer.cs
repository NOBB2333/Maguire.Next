using System.Diagnostics;
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Messaging.Kafka;

/// <summary>
/// Manual-commit Kafka <see cref="IEventConsumer"/> configuring <c>EnableAutoCommit = false</c>,
/// <c>AutoOffsetReset = Earliest</c>, explicit post-inbox offset commits, transient non-fatal
/// <see cref="ConsumeException"/> retry resilience, and deterministic pre-rebalance offset-seek replay
/// (TECHNICAL-SPEC.md §11.3, R08, WP07-09, WP07-10).
/// </summary>
public sealed class KafkaEventConsumer : IEventConsumer, IDisposable
{
    private readonly KafkaOptions _options;
    private readonly IConsumer<string, byte[]> _consumer;
    private readonly SemaphoreSlim _consumerGate = new(1, 1);
    private readonly Queue<(TopicPartition Partition, ConsumedEventEnvelope Envelope)> _prefetched = new();
    private bool _subscribed;
    private int _disposed;

    /// <summary>Initializes a new <see cref="KafkaEventConsumer"/>.</summary>
    public KafkaEventConsumer(KafkaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;

        var config = new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers.Trim(),
            GroupId = options.GroupId.Trim(),
            ClientId = options.ClientId.Trim(),
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            SessionTimeoutMs = options.SessionTimeoutMs,
            SocketTimeoutMs = options.SocketTimeoutMs,
            AllowAutoCreateTopics = true,
        };

        _consumer = new ConsumerBuilder<string, byte[]>(config).Build();
    }

    /// <summary>Parses a Kafka <see cref="ConsumedEventEnvelope.DeliveryTagOrOffset"/> token (<c>"{topic}|{partition}|{offset}"</c>).</summary>
    public static (string Topic, int Partition, long Offset) ParseOffsetToken(string token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(token);
        var parts = token.Split('|');
        if (parts.Length != 3 ||
            !int.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out var partition) ||
            !long.TryParse(parts[2], NumberStyles.Integer, CultureInfo.InvariantCulture, out var offset))
        {
            throw new ArgumentException($"Invalid Kafka offset token '{token}'.", nameof(token));
        }

        return (parts[0], partition, offset);
    }

    /// <inheritdoc />
    public async ValueTask<ConsumedEventEnvelope?> ReceiveOneAsync(TimeSpan timeout, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (timeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout cannot be negative.");
        }

        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            EnsureSubscribedLocked();

            if (_prefetched.Count > 0)
            {
                return _prefetched.Dequeue().Envelope;
            }

            var sw = Stopwatch.StartNew();
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                var remaining = timeout - sw.Elapsed;
                if (remaining <= TimeSpan.Zero && sw.Elapsed > TimeSpan.Zero)
                {
                    return null;
                }

                var slice = remaining <= TimeSpan.Zero
                    ? TimeSpan.FromMilliseconds(1)
                    : (remaining < TimeSpan.FromMilliseconds(100) ? remaining : TimeSpan.FromMilliseconds(100));

                ConsumeResult<string, byte[]>? result;
                try
                {
                    result = _consumer.Consume(slice);
                }
                catch (ConsumeException ex) when (IsTransientConsumeException(ex))
                {
                    // Retry transient non-fatal metadata/leader/coordinator errors within caller timeout (WP07-10).
                    if (timeout == TimeSpan.Zero || sw.Elapsed >= timeout)
                    {
                        return null;
                    }

                    await Task.Delay(50, ct).ConfigureAwait(false);
                    continue;
                }

                if (result is not null && !result.IsPartitionEOF && result.Message is not null)
                {
                    return MapToEnvelope(result);
                }

                if (timeout == TimeSpan.Zero || sw.Elapsed >= timeout)
                {
                    return null;
                }

                await Task.Yield();
            }
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask AcknowledgeAsync(ConsumedEventEnvelope envelope, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(envelope);

        var (topic, partition, offset) = ParseOffsetToken(envelope.DeliveryTagOrOffset);
        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _consumer.Commit([new TopicPartitionOffset(topic, new Partition(partition), new Offset(offset + 1))]);
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask RejectAsync(ConsumedEventEnvelope envelope, bool requeue, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(envelope);

        var (topic, partition, offset) = ParseOffsetToken(envelope.DeliveryTagOrOffset);
        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (requeue)
            {
                var tp = new TopicPartition(topic, new Partition(partition));
                PurgePrefetchedForPartitionLocked(tp);
                _consumer.Seek(new TopicPartitionOffset(tp, new Offset(offset)));
            }
            else
            {
                _consumer.Commit([new TopicPartitionOffset(topic, new Partition(partition), new Offset(offset + 1))]);
            }
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask SeekToBeginningAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            EnsureSubscribedLocked();
            var assignment = await EnsurePartitionsAssignedLockedAsync(ct).ConfigureAwait(false);

            _prefetched.Clear();
            for (var i = 0; i < assignment.Count; i++)
            {
                _consumer.Seek(new TopicPartitionOffset(assignment[i], Offset.Beginning));
            }
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <summary>Alias for <see cref="SeekToBeginningAsync"/> rewinding all assigned partitions to offset 0 for replay.</summary>
    public ValueTask ResetToBeginningAsync(CancellationToken ct = default) => SeekToBeginningAsync(ct);

    /// <summary>
    /// Ensures partition assignment completes (even before any <see cref="ReceiveOneAsync"/> call) and seeks
    /// <c>(topic, partition)</c> to <paramref name="offset"/> cleanly without dropping prefetched messages on unrelated
    /// partitions (WP07-10).
    /// </summary>
    public async ValueTask SeekToOffsetAsync(string topic, int partition, long offset, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentOutOfRangeException.ThrowIfNegative(partition);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);

        var trimmedTopic = topic.Trim();
        var targetTp = new TopicPartition(trimmedTopic, new Partition(partition));

        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            EnsureSubscribedLocked();
            var assignment = await EnsurePartitionsAssignedLockedAsync(ct).ConfigureAwait(false);

            var assigned = false;
            for (var i = 0; i < assignment.Count; i++)
            {
                if (assignment[i].Equals(targetTp))
                {
                    assigned = true;
                    break;
                }
            }

            if (!assigned)
            {
                throw new InvalidOperationException(
                    $"Kafka partition '{trimmedTopic}[{partition}]' is not assigned to consumer group '{_options.GroupId}'.");
            }

            PurgePrefetchedForPartitionLocked(targetTp);
            _consumer.Seek(new TopicPartitionOffset(targetTp, new Offset(offset)));
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    private async ValueTask<List<TopicPartition>> EnsurePartitionsAssignedLockedAsync(CancellationToken ct)
    {
        var assignment = _consumer.Assignment;
        var deadline = Stopwatch.StartNew();
        while (assignment.Count == 0 && deadline.Elapsed < TimeSpan.FromSeconds(15))
        {
            ct.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            try
            {
                var polled = _consumer.Consume(TimeSpan.FromMilliseconds(100));
                if (polled is not null && !polled.IsPartitionEOF && polled.Message is not null)
                {
                    // Preserve any message delivered during assignment polling so unrelated partitions never lose records.
                    _prefetched.Enqueue((polled.TopicPartition, MapToEnvelope(polled)));
                }
            }
            catch (ConsumeException ex) when (IsTransientConsumeException(ex))
            {
                await Task.Delay(50, ct).ConfigureAwait(false);
            }

            assignment = _consumer.Assignment;
            await Task.Yield();
        }

        if (assignment.Count == 0)
        {
            throw new InvalidOperationException("Kafka consumer has no assigned partitions to seek.");
        }

        return assignment;
    }

    private void PurgePrefetchedForPartitionLocked(TopicPartition targetPartition)
    {
        if (_prefetched.Count == 0)
        {
            return;
        }

        var remaining = _prefetched.Count;
        for (var i = 0; i < remaining; i++)
        {
            var entry = _prefetched.Dequeue();
            if (!entry.Partition.Equals(targetPartition))
            {
                _prefetched.Enqueue(entry);
            }
        }
    }

    private void EnsureSubscribedLocked()
    {
        if (_subscribed)
        {
            return;
        }

        var topics = _options.SubscribeTopics.Count > 0
            ? _options.SubscribeTopics.Select(static t => t.Trim()).ToArray()
            : [_options.DefaultTopic.Trim()];
        _consumer.Subscribe(topics);
        _subscribed = true;
    }

    private static bool IsTransientConsumeException(ConsumeException ex)
    {
        if (ex.Error is null || ex.Error.IsFatal)
        {
            return false;
        }

        return ex.Error.Code is
            ErrorCode.UnknownTopicOrPart or
            ErrorCode.NotLeaderForPartition or
            ErrorCode.LeaderNotAvailable or
            ErrorCode.GroupCoordinatorNotAvailable or
            ErrorCode.BrokerNotAvailable or
            ErrorCode.Local_Transport;
    }

    private static ConsumedEventEnvelope MapToEnvelope(ConsumeResult<string, byte[]> result)
    {
        var headers = result.Message.Headers;
        var eventIdRaw = ReadHeaderUtf8(headers, KafkaEventPublisher.EventIdHeader)
                         ?? $"kafka-{result.Topic}-{result.Partition.Value}-{result.Offset.Value}";
        var eventType = ReadHeaderUtf8(headers, KafkaEventPublisher.EventTypeHeader)
                        ?? result.Topic;
        var topic = ReadHeaderUtf8(headers, KafkaEventPublisher.TopicHeader)
                    ?? result.Topic;
        var offsetToken = string.Create(
            CultureInfo.InvariantCulture,
            $"{result.Topic}|{result.Partition.Value}|{result.Offset.Value}");

        return new ConsumedEventEnvelope(
            EventId: new EventId(eventIdRaw),
            Topic: topic,
            EventType: eventType,
            PartitionKey: result.Message.Key,
            PayloadUtf8: result.Message.Value ?? [],
            DeliveryTagOrOffset: offsetToken,
            Redelivered: false,
            ReceivedAtUtc: DateTimeOffset.UtcNow);
    }

    private static string? ReadHeaderUtf8(Headers? headers, string key)
    {
        if (headers is null || !headers.TryGetLastBytes(key, out var bytes) || bytes is null || bytes.Length == 0)
        {
            return null;
        }

        return Encoding.UTF8.GetString(bytes);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _consumerGate.Wait();
            try
            {
                _prefetched.Clear();
                try
                {
                    _consumer.Close();
                }
                catch
                {
                    // Best-effort close.
                }

                _consumer.Dispose();
            }
            finally
            {
                // Intentionally do NOT call _consumerGate.Dispose() so concurrent callers unwinding finally never hit ObjectDisposedException (WP07-09).
                _consumerGate.Release();
            }
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
