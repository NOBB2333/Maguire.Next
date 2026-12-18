using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Cluster.Routing;

/// <summary>
/// Summary of a single cross-shard outbox-to-inbox relay cycle (TECHNICAL-SPEC.md §12.6).
/// </summary>
public sealed record CrossShardRelaySummary(
    int DispatchedCount,
    int DuplicateSkippedCount,
    int FailedCount);

/// <summary>
/// Durable cross-shard task transfer coordinator routing child tasks whose target shard differs from the current shard
/// strictly via source-shard <see cref="IOutboxStore"/> -&gt; target-shard <see cref="IInboxStore"/> +
/// <see cref="IFrontierStore.SubmitAsync"/> with zero fake distributed two-phase commit (TECHNICAL-SPEC.md §5.2, §12.6).
/// </summary>
public sealed partial class CrossShardTransferCoordinator
{
    /// <summary>Dedicated outbox topic for cross-shard task transfers.</summary>
    public const string TransferTopic = "cluster.cross_shard_transfer";

    /// <summary>Dedicated outbox event type for cross-shard task transfers (aligned with <see cref="TransferTopic"/> for atomic commit outbox emission).</summary>
    public const string TransferEventType = TransferTopic;

    private const int MaxSanitizedErrorLength = 256;

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    private readonly IShardRouter _shardRouter;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a <see cref="CrossShardTransferCoordinator"/>.</summary>
    public CrossShardTransferCoordinator(IShardRouter shardRouter, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(shardRouter);
        _shardRouter = shardRouter;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Builds a durable cross-shard transfer envelope paired with a standard <see cref="EventEmission"/>
    /// (<see cref="EventEmission.EventType"/> == <see cref="TransferTopic"/>) suitable for atomic emission INSIDE the
    /// parent task's <see cref="IFrontierStore.CommitBatchAsync"/> transaction so parent state, parent results, and
    /// cross-shard child outbox dispatch commit atomically in ONE ACID transaction (TECHNICAL-SPEC.md §5.2, WP08-05).
    /// Returns <see langword="null"/> when the child task belongs to <paramref name="sourceShardId"/> (local fan-out).
    /// </summary>
    public (CrossShardTransferEnvelope Envelope, EventEmission Event)? BuildTransferEventEmission(
        ShardId sourceShardId,
        RunId runId,
        TenantId tenantId,
        TaskSpec childSpec,
        DedupKey? explicitDedupKey = null)
    {
        var built = TryBuildEnvelopeAndPayload(sourceShardId, runId, tenantId, childSpec, explicitDedupKey);
        if (built is null)
        {
            return null;
        }

        var (envelope, payloadBytes) = built.Value;
        var emission = new EventEmission(
            eventId: envelope.OutboxEventId,
            eventType: TransferTopic,
            schemaVersion: 1,
            payloadUtf8: payloadBytes,
            occurredAtUtc: envelope.CreatedAtUtc,
            partitionKey: envelope.TargetShardId.Value);

        return (envelope, emission);
    }

    /// <summary>
    /// Computes deterministic destination partition and shard for <paramref name="childSpec"/>, and if the target shard
    /// differs from <paramref name="sourceShardId"/>, enqueues a durable transfer envelope into
    /// <paramref name="sourceOutbox"/>; otherwise returns <see langword="null"/> indicating local same-shard submission.
    /// For parent-task child fan-out, prefer <see cref="BuildTransferEventEmission"/> inside <c>CommitBatchAsync</c> (§5.2).
    /// </summary>
    public async ValueTask<CrossShardTransferEnvelope?> EnqueueIfCrossShardAsync(
        ShardId sourceShardId,
        RunId runId,
        TenantId tenantId,
        TaskSpec childSpec,
        IOutboxStore sourceOutbox,
        DedupKey? explicitDedupKey = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sourceOutbox);

        var built = TryBuildEnvelopeAndPayload(sourceShardId, runId, tenantId, childSpec, explicitDedupKey);
        if (built is null)
        {
            return null;
        }

        var (envelope, payloadBytes) = built.Value;
        var outboxMsg = new OutboxMessage(
            EventId: envelope.OutboxEventId,
            Topic: TransferTopic,
            EventType: TransferEventType,
            PayloadUtf8: payloadBytes,
            PartitionKey: envelope.TargetShardId.Value,
            CreatedAtUtc: envelope.CreatedAtUtc,
            DeliveryAttempts: 0);

        await sourceOutbox.EnqueueAsync([outboxMsg], ct).ConfigureAwait(false);
        return envelope;
    }

    /// <summary>
    /// Relays pending cross-shard transfer envelopes strictly from <see cref="TransferTopic"/> in
    /// <paramref name="sourceOutbox"/> (never claiming or starving unrelated business outbox topics) using fenced
    /// claim epochs (<see cref="IOutboxClaimStore.ClaimPendingBatchFencedAsync(string, TimeSpan, int, CancellationToken)"/>)
    /// to each target shard's <see cref="IInboxStore"/> and <see cref="IFrontierStore"/>, preserving exact
    /// <see cref="CrossShardTransferEnvelope.CanonicalKeyHex"/> dedup keys and sanitizing persisted failure reasons (WP08-05).
    /// </summary>
    public async ValueTask<CrossShardRelaySummary> RelayPendingTransfersAsync(
        IOutboxStore sourceOutbox,
        Func<ShardId, (IInboxStore Inbox, IFrontierStore Frontier)?> targetShardResolver,
        int maxBatch = 64,
        TimeSpan? claimLease = null,
        TimeSpan? retryBackoff = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sourceOutbox);
        ArgumentNullException.ThrowIfNull(targetShardResolver);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatch);

        var lease = claimLease ?? TimeSpan.FromSeconds(30);
        var backoff = retryBackoff ?? TimeSpan.FromSeconds(2);

        IReadOnlyList<ClaimedOutboxMessage> pending;
        var claimStore = sourceOutbox as IOutboxClaimStore;
        if (claimStore is not null)
        {
            // Topic-filtered fenced claim: never locks or starves unrelated business outbox topics (WP08-05).
            pending = await claimStore.ClaimPendingBatchFencedAsync(TransferTopic, lease, maxBatch, ct)
                .ConfigureAwait(false);
        }
        else
        {
            var raw = await sourceOutbox.FetchPendingAsync(maxBatch, ct).ConfigureAwait(false);
            var filtered = new List<ClaimedOutboxMessage>(raw.Count);
            foreach (var m in raw)
            {
                if (string.Equals(m.Topic, TransferTopic, StringComparison.Ordinal) ||
                    string.Equals(m.EventType, TransferEventType, StringComparison.Ordinal))
                {
                    filtered.Add(new ClaimedOutboxMessage(m, ClaimEpoch: 0));
                }
            }

            pending = filtered;
        }

        var dispatched = 0;
        var duplicateSkipped = 0;
        var failed = 0;

        foreach (var claimed in pending)
        {
            var msg = claimed.Message;
            var claimEpoch = claimed.ClaimEpoch;

            CrossShardTransferEnvelope? envelope;
            try
            {
                envelope = JsonSerializer.Deserialize<CrossShardTransferEnvelope>(msg.PayloadUtf8.Span, JsonOptions);
                if (envelope is null ||
                    !envelope.TargetShardId.IsValid ||
                    envelope.RunId is not { IsValid: true } ||
                    !envelope.TenantId.IsValid ||
                    string.IsNullOrWhiteSpace(envelope.CanonicalKeyHex))
                {
                    throw new JsonException("Invalid CrossShardTransferEnvelope payload.");
                }
            }
            catch (Exception ex)
            {
                await RecordFailureFencedAsync(
                    sourceOutbox,
                    claimStore,
                    msg.EventId,
                    claimEpoch,
                    $"Malformed cross-shard transfer envelope: {ex.GetType().Name}",
                    _timeProvider.GetUtcNow() + backoff,
                    ct).ConfigureAwait(false);
                failed++;
                continue;
            }

            var target = targetShardResolver(envelope.TargetShardId);
            if (target is null)
            {
                await RecordFailureFencedAsync(
                    sourceOutbox,
                    claimStore,
                    msg.EventId,
                    claimEpoch,
                    $"Target shard '{envelope.TargetShardId}' is unavailable.",
                    _timeProvider.GetUtcNow() + backoff,
                    ct).ConfigureAwait(false);
                failed++;
                continue;
            }

            var (targetInbox, targetFrontier) = target.Value;
            var consumerId = $"cross-shard-inbox:{envelope.TargetShardId.Value}";

            try
            {
                var spec = JsonSerializer.Deserialize<TaskSpec>(envelope.TaskSpecJson, JsonOptions)
                    ?? throw new JsonException("Deserialized cross-shard TaskSpec was null.");

                // Faithfully reconstruct exact DedupKey from persisted CanonicalKeyHex instead of discarding it (WP08-05).
                byte[] canonicalKeyBytes;
                try
                {
                    canonicalKeyBytes = Convert.FromHexString(envelope.CanonicalKeyHex);
                }
                catch (FormatException ex)
                {
                    throw new InvalidOperationException("Invalid CanonicalKeyHex encoding in transfer envelope.", ex);
                }

                if (canonicalKeyBytes.Length == 0 || canonicalKeyBytes.Length > CanonicalTaskKeyBuilder.DefaultMaxCanonicalKeyBytes)
                {
                    throw new InvalidOperationException(
                        $"Transfer envelope CanonicalKeyHex decoded to invalid length {canonicalKeyBytes.Length}.");
                }

                var resolvedScope = !string.IsNullOrWhiteSpace(envelope.DedupScope)
                    ? envelope.DedupScope
                    : envelope.RunId.Value.Value;
                var resolvedSource = !string.IsNullOrWhiteSpace(envelope.SourceId)
                    ? envelope.SourceId
                    : (string.IsNullOrWhiteSpace(spec.SourceId) ? "default" : spec.SourceId);
                var resolvedAuth = !string.IsNullOrWhiteSpace(envelope.AuthorizationScope)
                    ? envelope.AuthorizationScope
                    : (spec.SessionId is { IsValid: true } sid ? sid.Value : "default");
                var resolvedNormVersion = envelope.NormalizerVersion > 0
                    ? envelope.NormalizerVersion
                    : CanonicalTaskKeyBuilder.CurrentVersion;

                var dedupKey = new DedupKey(
                    envelope.TenantId,
                    resolvedScope,
                    resolvedSource,
                    resolvedAuth,
                    spec.TaskKind,
                    resolvedNormVersion,
                    canonicalKeyBytes);

                if (targetInbox is ITwoPhaseInboxStore twoPhase)
                {
                    var claim = await twoPhase.TryBeginProcessingAsync(envelope.OutboxEventId, consumerId, lease, ct)
                        .ConfigureAwait(false);
                    if (claim.Outcome == InboxClaimOutcome.AlreadyCompleted)
                    {
                        await sourceOutbox.MarkDeliveredAsync(msg.EventId, ct).ConfigureAwait(false);
                        duplicateSkipped++;
                        continue;
                    }

                    if (claim.Outcome == InboxClaimOutcome.CurrentlyInProgress)
                    {
                        await RecordFailureFencedAsync(
                            sourceOutbox,
                            claimStore,
                            msg.EventId,
                            claimEpoch,
                            "Transfer already in progress on target shard.",
                            _timeProvider.GetUtcNow() + backoff,
                            ct).ConfigureAwait(false);
                        failed++;
                        continue;
                    }

                    try
                    {
                        var submitResults = await targetFrontier.SubmitAsync(
                            envelope.RunId.Value,
                            envelope.PartitionId,
                            [new TaskSubmissionItem(spec, dedupKey)],
                            ct).ConfigureAwait(false);

                        if (submitResults.Count == 0 || (!submitResults[0].Accepted && !submitResults[0].IsDuplicate))
                        {
                            throw new InvalidOperationException(
                                $"Target shard '{envelope.TargetShardId}' rejected transferred task: {submitResults.FirstOrDefault()?.RejectionReason ?? "unknown"}.");
                        }

                        await twoPhase.CompleteProcessingAsync(envelope.OutboxEventId, consumerId, ct).ConfigureAwait(false);
                    }
                    catch
                    {
                        await twoPhase.TryAbortProcessingAsync(envelope.OutboxEventId, consumerId, claim.ProcessingEpoch, CancellationToken.None)
                            .ConfigureAwait(false);
                        throw;
                    }
                }
                else
                {
                    var firstSeen = await targetInbox.TryRecordAsync(envelope.OutboxEventId, consumerId, ct).ConfigureAwait(false);
                    if (!firstSeen)
                    {
                        await sourceOutbox.MarkDeliveredAsync(msg.EventId, ct).ConfigureAwait(false);
                        duplicateSkipped++;
                        continue;
                    }

                    var submitResults = await targetFrontier.SubmitAsync(
                        envelope.RunId.Value,
                        envelope.PartitionId,
                        [new TaskSubmissionItem(spec, dedupKey)],
                        ct).ConfigureAwait(false);

                    if (submitResults.Count == 0 || (!submitResults[0].Accepted && !submitResults[0].IsDuplicate))
                    {
                        if (targetInbox is IInboxRollbackStore rollback)
                        {
                            await rollback.RemoveAsync(envelope.OutboxEventId, consumerId, CancellationToken.None).ConfigureAwait(false);
                        }

                        throw new InvalidOperationException(
                            $"Target shard '{envelope.TargetShardId}' rejected transferred task: {submitResults.FirstOrDefault()?.RejectionReason ?? "unknown"}.");
                    }
                }

                await sourceOutbox.MarkDeliveredAsync(msg.EventId, ct).ConfigureAwait(false);
                dispatched++;
            }
            catch (Exception ex)
            {
                await RecordFailureFencedAsync(
                    sourceOutbox,
                    claimStore,
                    msg.EventId,
                    claimEpoch,
                    SanitizeError($"Cross-shard relay failed ({ex.GetType().Name}): {ex.Message}"),
                    _timeProvider.GetUtcNow() + backoff,
                    ct).ConfigureAwait(false);
                failed++;
            }
        }

        return new CrossShardRelaySummary(dispatched, duplicateSkipped, failed);
    }

    private (CrossShardTransferEnvelope Envelope, byte[] PayloadUtf8)? TryBuildEnvelopeAndPayload(
        ShardId sourceShardId,
        RunId runId,
        TenantId tenantId,
        TaskSpec childSpec,
        DedupKey? explicitDedupKey)
    {
        if (!sourceShardId.IsValid)
        {
            throw new ArgumentException("SourceShardId must be initialized.", nameof(sourceShardId));
        }

        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentNullException.ThrowIfNull(childSpec);

        var dedupKey = explicitDedupKey ?? CanonicalTaskKeyBuilder.Default.BuildKey(tenantId, runId.Value, childSpec);
        var sourceId = !string.IsNullOrWhiteSpace(dedupKey.SourceId)
            ? dedupKey.SourceId
            : (string.IsNullOrWhiteSpace(childSpec.SourceId) ? "default" : childSpec.SourceId);
        var targetPartition = _shardRouter.ResolvePartition(tenantId, sourceId, dedupKey.CanonicalKey.Span);
        var targetShard = _shardRouter.ResolveShard(targetPartition);

        if (targetShard == sourceShardId)
        {
            return null;
        }

        var now = _timeProvider.GetUtcNow();
        var canonicalHex = Convert.ToHexStringLower(dedupKey.CanonicalKey.Span);
        var deterministicIdBytes = SHA256.HashData(
            Encoding.UTF8.GetBytes(
                $"{sourceShardId.Value}|{targetShard.Value}|{runId.Value}|{targetPartition.Value}|{dedupKey.Scope}|{dedupKey.AuthorizationScope}|{dedupKey.NormalizerVersion}|{canonicalHex}"));
        var transferHash = Convert.ToHexStringLower(deterministicIdBytes.AsSpan(0, 16));
        var transferId = $"xfer-{transferHash}";
        var eventId = new EventId($"evt-xfer-{transferHash}");
        var taskSpecJson = JsonSerializer.Serialize(childSpec, JsonOptions);

        var envelope = new CrossShardTransferEnvelope(
            TransferId: transferId,
            SourceShardId: sourceShardId,
            TargetShardId: targetShard,
            PartitionId: targetPartition,
            RouteVersion: _shardRouter.RouteVersion,
            TenantId: tenantId,
            SourceId: sourceId,
            CanonicalKeyHex: canonicalHex,
            TaskSpecJson: taskSpecJson,
            OutboxEventId: eventId,
            CreatedAtUtc: now,
            RunId: runId,
            DedupScope: dedupKey.Scope,
            AuthorizationScope: dedupKey.AuthorizationScope,
            NormalizerVersion: dedupKey.NormalizerVersion);

        var payloadBytes = JsonSerializer.SerializeToUtf8Bytes(envelope, JsonOptions);
        return (envelope, payloadBytes);
    }

    private static async ValueTask RecordFailureFencedAsync(
        IOutboxStore sourceOutbox,
        IOutboxClaimStore? claimStore,
        EventId eventId,
        long claimEpoch,
        string reason,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken ct)
    {
        var sanitized = SanitizeError(reason);
        if (claimStore is not null && claimEpoch > 0)
        {
            _ = await claimStore.TryMarkFailedAsync(eventId, claimEpoch, sanitized, nextAttemptAtUtc, ct)
                .ConfigureAwait(false);
        }
        else
        {
            await sourceOutbox.MarkFailedAsync(eventId, sanitized, nextAttemptAtUtc, ct).ConfigureAwait(false);
        }
    }

    /// <summary>Sanitizes persisted relay diagnostics stripping credentials, tokens, URI userinfo, and control characters (WP08-05).</summary>
    public static string SanitizeError(string raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return "Cross-shard relay failed.";
        }

        var cleaned = AuthHeaderSecretRegex().Replace(raw, "$1 [REDACTED]");
        cleaned = KeyValueSecretRegex().Replace(cleaned, "$1=[REDACTED]");
        cleaned = UriUserInfoRegex().Replace(cleaned, "://[REDACTED]@");
        cleaned = cleaned.Replace('\r', ' ').Replace('\n', ' ').Trim();

        return cleaned.Length <= MaxSanitizedErrorLength
            ? cleaned
            : string.Concat(cleaned.AsSpan(0, MaxSanitizedErrorLength - 3), "...");
    }

    [GeneratedRegex(@"(?i)\b(Bearer|Basic|Token)\s+[^\s;,""'<>]+")]
    private static partial Regex AuthHeaderSecretRegex();

    [GeneratedRegex(@"(?i)\b(password|passwd|pwd|secret|token|access_token|refresh_token|api_key|apikey|x-api-key|authorization|cookie|sig|signature)\s*[:=]\s*[^\s;,&""'<>]+")]
    private static partial Regex KeyValueSecretRegex();

    [GeneratedRegex(@"://[^/\s@]+@")]
    private static partial Regex UriUserInfoRegex();
}
