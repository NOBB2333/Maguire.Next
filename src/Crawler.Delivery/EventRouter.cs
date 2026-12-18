using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Ports;

namespace Crawler.Delivery;

/// <summary>
/// Configuration options for <see cref="EventRouter"/> enforcing compact event payload limits (TECHNICAL-SPEC.md §11.3).
/// </summary>
public sealed class EventRouterOptions
{
    /// <summary>Default hard ceiling on event payload bytes (256 KiB) blocking accidental full HTTP response forwarding.</summary>
    public const int DefaultMaxPayloadBytes = 256 * 1024;

    /// <summary>Gets or sets the strict maximum allowed UTF-8 event payload size in bytes (default 256 KiB).</summary>
    public int MaxPayloadBytes { get; init; } = DefaultMaxPayloadBytes;

    /// <summary>Gets or sets the optional fallback publisher name when no explicit prefix rule matches.</summary>
    public string? DefaultPublisherName { get; init; }

    /// <summary>Validates router configuration.</summary>
    public void Validate()
    {
        if (MaxPayloadBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxPayloadBytes), "MaxPayloadBytes must be strictly positive.");
        }
    }
}

/// <summary>
/// Routes <see cref="OutboxMessage"/> instances to named <see cref="IEventPublisher"/> destinations by longest matching
/// <see cref="EventRouteRule.EventTypePrefix"/> while enforcing a strict <c>MaxPayloadBytes</c> guard
/// (TECHNICAL-SPEC.md §11.3, R08).
/// </summary>
public sealed class EventRouter : IEventPublisher
{
    private readonly EventRouterOptions _options;
    private readonly EventRouteRule[] _orderedRules;
    private readonly Dictionary<string, IEventPublisher> _publishers;

    /// <summary>Initializes a new <see cref="EventRouter"/>.</summary>
    public EventRouter(
        IReadOnlyDictionary<string, IEventPublisher> publishers,
        IReadOnlyList<EventRouteRule> rules,
        EventRouterOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(publishers);
        ArgumentNullException.ThrowIfNull(rules);

        _options = options ?? new EventRouterOptions();
        _options.Validate();

        _publishers = new Dictionary<string, IEventPublisher>(StringComparer.OrdinalIgnoreCase);
        foreach (var kvp in publishers)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(kvp.Key);
            ArgumentNullException.ThrowIfNull(kvp.Value);
            _publishers[kvp.Key.Trim()] = kvp.Value;
        }

        // Order longest event-type prefix first for deterministic specificity.
        _orderedRules = rules
            .Select(static r =>
            {
                ArgumentNullException.ThrowIfNull(r);
                return r;
            })
            .OrderByDescending(static r => r.EventTypePrefix.Length)
            .ThenBy(static r => r.EventTypePrefix, StringComparer.Ordinal)
            .ToArray();
    }

    /// <summary>Gets the strict maximum allowed payload size in bytes.</summary>
    public int MaxPayloadBytes => _options.MaxPayloadBytes;

    /// <summary>Resolves the destination publisher and normalized routed message for <paramref name="message"/>.</summary>
    public (string PublisherName, IEventPublisher Publisher, OutboxMessage RoutedMessage) ResolveRoute(OutboxMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        EnforcePayloadGuard(message);

        for (var i = 0; i < _orderedRules.Length; i++)
        {
            var rule = _orderedRules[i];
            if (rule.EventTypePrefix.Length == 0 ||
                message.EventType.StartsWith(rule.EventTypePrefix, StringComparison.OrdinalIgnoreCase) ||
                message.Topic.StartsWith(rule.EventTypePrefix, StringComparison.OrdinalIgnoreCase))
            {
                if (!_publishers.TryGetValue(rule.TargetPublisherName, out var target))
                {
                    throw new UnroutableMessageException(
                        message.EventId,
                        rule.Topic,
                        $"Target publisher '{rule.TargetPublisherName}' is not registered in EventRouter.");
                }

                var routed = string.Equals(message.Topic, rule.Topic, StringComparison.Ordinal)
                    ? message
                    : message with { Topic = rule.Topic };
                return (rule.TargetPublisherName, target, routed);
            }
        }

        if (!string.IsNullOrWhiteSpace(_options.DefaultPublisherName) &&
            _publishers.TryGetValue(_options.DefaultPublisherName.Trim(), out var defaultPublisher))
        {
            return (_options.DefaultPublisherName.Trim(), defaultPublisher, message);
        }

        throw new UnroutableMessageException(
            message.EventId,
            message.Topic,
            $"No EventRouteRule matched eventType='{message.EventType}' / topic='{message.Topic}'.");
    }

    /// <inheritdoc />
    public async ValueTask PublishAsync(OutboxMessage message, CancellationToken ct = default)
    {
        var (_, publisher, routed) = ResolveRoute(message);
        await publisher.PublishAsync(routed, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask PublishBatchAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        var grouped = new Dictionary<string, (IEventPublisher Publisher, List<OutboxMessage> Batch)>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < messages.Count; i++)
        {
            var (pubName, publisher, routed) = ResolveRoute(messages[i]);
            if (!grouped.TryGetValue(pubName, out var entry))
            {
                entry = (publisher, new List<OutboxMessage>());
                grouped[pubName] = entry;
            }

            entry.Batch.Add(routed);
        }

        foreach (var entry in grouped.Values)
        {
            await entry.Publisher.PublishBatchAsync(entry.Batch, ct).ConfigureAwait(false);
        }
    }

    private void EnforcePayloadGuard(OutboxMessage message)
    {
        if (message.PayloadUtf8.Length > _options.MaxPayloadBytes)
        {
            throw new PayloadTooLargeException(message.PayloadUtf8.Length, _options.MaxPayloadBytes);
        }
    }
}
