using System.Text.RegularExpressions;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Ports;

namespace Crawler.Delivery;

/// <summary>
/// Configuration options governing <see cref="OutboxDispatcher"/> lease claiming, retry backoff, payload limits,
/// and dead-letter exhaustion (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class OutboxDispatcherOptions
{
    /// <summary>Gets or sets the maximum number of outbox rows claimed per dispatch batch (default 64).</summary>
    public int BatchSize { get; init; } = 64;

    /// <summary>Gets or sets the atomic claim lease duration hiding claimed rows from concurrent dispatchers (default 30s).</summary>
    public TimeSpan ClaimLease { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the maximum delivery attempts before transitioning to <see cref="OutboxStatus.DeadLettered"/> (default 5).</summary>
    public int MaxDeliveryAttempts { get; init; } = 5;

    /// <summary>Gets or sets the initial exponential retry backoff delay (default 200ms).</summary>
    public TimeSpan BaseRetryDelay { get; init; } = TimeSpan.FromMilliseconds(200);

    /// <summary>Gets or sets the maximum capped exponential retry backoff delay (default 30s).</summary>
    public TimeSpan MaxRetryDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the defense-in-depth maximum event payload size in bytes (default 256 KiB).</summary>
    public int MaxPayloadBytes { get; init; } = EventRouterOptions.DefaultMaxPayloadBytes;

    /// <summary>Gets or sets the clock provider (injectable for deterministic testing).</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Validates dispatcher options.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(BatchSize);
        if (ClaimLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ClaimLease), "ClaimLease must be strictly positive.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxDeliveryAttempts);
        if (BaseRetryDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(BaseRetryDelay), "BaseRetryDelay cannot be negative.");
        }

        if (MaxRetryDelay < BaseRetryDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRetryDelay), "MaxRetryDelay must be >= BaseRetryDelay.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxPayloadBytes);
        ArgumentNullException.ThrowIfNull(TimeProvider);
    }
}

/// <summary>
/// Authoritative transactional Outbox dispatcher claiming pending batches atomically with monotonic <c>claim_epoch</c>
/// fencing, publishing via <see cref="IEventPublisher"/> / <see cref="EventRouter"/>, confirming delivery ONLY AFTER
/// broker confirmation succeeds, applying bounded exponential backoff on failures, and dead-lettering exhausted or
/// oversized events (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed partial class OutboxDispatcher
{
    private const int MaxRawErrorScanChars = 4096;

    private readonly IOutboxClaimStore _outboxStore;
    private readonly IEventPublisher _publisher;
    private readonly OutboxDispatcherOptions _options;

    /// <summary>Initializes a new <see cref="OutboxDispatcher"/>.</summary>
    public OutboxDispatcher(
        IOutboxClaimStore outboxStore,
        IEventPublisher publisher,
        OutboxDispatcherOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(outboxStore);
        ArgumentNullException.ThrowIfNull(publisher);

        _outboxStore = outboxStore;
        _publisher = publisher;
        _options = options ?? new OutboxDispatcherOptions();
        _options.Validate();
    }

    /// <summary>
    /// Claims up to <see cref="OutboxDispatcherOptions.BatchSize"/> pending events atomically with fencing epochs and
    /// dispatches each one, marking delivered ONLY AFTER publisher confirmation completes and fencing failure/DLQ
    /// transitions by <see cref="ClaimedOutboxMessage.ClaimEpoch"/>.
    /// </summary>
    public async ValueTask<OutboxDispatchSummary> DispatchOnceAsync(CancellationToken ct = default)
    {
        var claimed = await _outboxStore
            .ClaimPendingBatchFencedAsync(_options.ClaimLease, _options.BatchSize, ct)
            .ConfigureAwait(false);

        if (claimed.Count == 0)
        {
            return new OutboxDispatchSummary(0, 0, 0, 0, []);
        }

        var deliveredCount = 0;
        var failedRetriedCount = 0;
        var deadLetteredCount = 0;
        var latencies = new List<TimeSpan>(claimed.Count);

        for (var i = 0; i < claimed.Count; i++)
        {
            var entry = claimed[i];
            var message = entry.Message;
            var claimEpoch = entry.ClaimEpoch;

            if (message.PayloadUtf8.Length > _options.MaxPayloadBytes)
            {
                var oversizedReason = $"PayloadTooLarge: {message.PayloadUtf8.Length} bytes exceeds {_options.MaxPayloadBytes} byte cap.";
                if (await _outboxStore.TryMarkDeadLetterAsync(message.EventId, claimEpoch, oversizedReason, ct).ConfigureAwait(false))
                {
                    deadLetteredCount++;
                }

                continue;
            }

            try
            {
                await _publisher.PublishAsync(message, ct).ConfigureAwait(false);

                // Strictly AFTER broker publisher confirmation completes:
                await _outboxStore.MarkDeliveredAsync(message.EventId, ct).ConfigureAwait(false);
                deliveredCount++;

                var deliveredAt = _options.TimeProvider.GetUtcNow();
                var latency = deliveredAt - message.CreatedAtUtc;
                latencies.Add(latency < TimeSpan.Zero ? TimeSpan.Zero : latency);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (PayloadTooLargeException pex)
            {
                if (await _outboxStore
                        .TryMarkDeadLetterAsync(message.EventId, claimEpoch, SanitizeError(pex), ct)
                        .ConfigureAwait(false))
                {
                    deadLetteredCount++;
                }
            }
            catch (Exception ex)
            {
                var sanitized = SanitizeError(ex);
                var attemptNumber = message.DeliveryAttempts + 1;
                if (attemptNumber >= _options.MaxDeliveryAttempts)
                {
                    if (await _outboxStore
                            .TryMarkDeadLetterAsync(message.EventId, claimEpoch, sanitized, ct)
                            .ConfigureAwait(false))
                    {
                        deadLetteredCount++;
                    }
                }
                else
                {
                    var backoff = ComputeBackoff(attemptNumber);
                    var nextAttemptAt = _options.TimeProvider.GetUtcNow() + backoff;
                    if (await _outboxStore
                            .TryMarkFailedAsync(message.EventId, claimEpoch, sanitized, nextAttemptAt, ct)
                            .ConfigureAwait(false))
                    {
                        failedRetriedCount++;
                    }
                }
            }
        }

        return new OutboxDispatchSummary(
            ClaimedCount: claimed.Count,
            DeliveredCount: deliveredCount,
            FailedRetriedCount: failedRetriedCount,
            DeadLetteredCount: deadLetteredCount,
            DeliveryLatencies: latencies);
    }

    /// <summary>
    /// Continuously dispatches pending outbox batches until <paramref name="ct"/> is cancelled, waking immediately
    /// on optional <see cref="IWakeupBus"/> signals or periodic fallback ticks.
    /// </summary>
    public async Task RunLoopAsync(
        TimeSpan pollInterval,
        IWakeupBus? wakeupBus = null,
        string wakeupChannel = "outbox",
        CancellationToken ct = default)
    {
        if (pollInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(pollInterval), "PollInterval must be strictly positive.");
        }

        var wakeSignal = new SemaphoreSlim(0, 1);
        var stopped = 0;
        IAsyncDisposable? subscription = null;

        try
        {
            if (wakeupBus is not null)
            {
                subscription = await wakeupBus
                    .SubscribeWakeupAsync(
                        wakeupChannel,
                        _ =>
                        {
                            if (Volatile.Read(ref stopped) != 0)
                            {
                                return ValueTask.CompletedTask;
                            }

                            if (wakeSignal.CurrentCount == 0)
                            {
                                try
                                {
                                    wakeSignal.Release();
                                }
                                catch (SemaphoreFullException)
                                {
                                    // Already signaled.
                                }
                                catch (ObjectDisposedException)
                                {
                                    // Shutting down concurrently.
                                }
                            }

                            return ValueTask.CompletedTask;
                        },
                        ct)
                    .ConfigureAwait(false);
            }

            while (!ct.IsCancellationRequested)
            {
                var summary = await DispatchOnceAsync(ct).ConfigureAwait(false);
                if (summary.ClaimedCount == _options.BatchSize)
                {
                    continue;
                }

                await wakeSignal.WaitAsync(pollInterval, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Clean shutdown.
        }
        finally
        {
            Interlocked.Exchange(ref stopped, 1);
            if (subscription is not null)
            {
                await subscription.DisposeAsync().ConfigureAwait(false);
            }

            wakeSignal.Dispose();
        }
    }

    /// <summary>
    /// Sanitizes an exception message for durable outbox error persistence by bounding scan length,
    /// stripping URI credentials, redacting Bearer/Basic tokens, API keys, cookies, passwords, and signatures,
    /// and truncating to 512 characters (TECHNICAL-SPEC.md §13.3, WP07-12).
    /// </summary>
    public static string SanitizeError(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        var raw = $"{ex.GetType().Name}: {ex.Message}";
        if (raw.Length > MaxRawErrorScanChars)
        {
            raw = raw[..MaxRawErrorScanChars];
        }

        try
        {
            var redacted = UriCredentialsPattern().Replace(raw, "$1://[REDACTED]@");
            redacted = BearerTokenPattern().Replace(redacted, "$1 [REDACTED]");
            redacted = SensitiveTokenPattern().Replace(redacted, "$1=[REDACTED]");
            return redacted.Length <= 512 ? redacted : redacted[..512];
        }
        catch (RegexMatchTimeoutException)
        {
            return $"{ex.GetType().Name}: [Error message redacted due to sanitization timeout]";
        }
    }

    private TimeSpan ComputeBackoff(int attemptNumber)
    {
        if (_options.BaseRetryDelay == TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        var shift = Math.Clamp(attemptNumber - 1, 0, 20);
        var multiplier = 1L << shift;
        var scaledTicks = _options.BaseRetryDelay.Ticks * (double)multiplier;
        var cappedTicks = Math.Min(scaledTicks, _options.MaxRetryDelay.Ticks);
        return TimeSpan.FromTicks((long)Math.Round(cappedTicks));
    }

    [GeneratedRegex(@"(?i)\b(https?|amqps?|rediss?|postgres(?:ql)?)://[^/\s:@]*:[^/\s@]+@", RegexOptions.CultureInvariant, matchTimeoutMilliseconds: 250)]
    private static partial Regex UriCredentialsPattern();

    [GeneratedRegex(@"(?i)\b(Bearer|Basic)\s+[^\s,;]+", RegexOptions.CultureInvariant, matchTimeoutMilliseconds: 250)]
    private static partial Regex BearerTokenPattern();

    [GeneratedRegex(@"(?i)\b(password|secret|token|x-api-key|api[-_]?key|authorization|set-cookie|cookie|signature|sig)\s*[:=]\s*[^\s,;]+", RegexOptions.CultureInvariant, matchTimeoutMilliseconds: 250)]
    private static partial Regex SensitiveTokenPattern();
}
