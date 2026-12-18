using System.Runtime.CompilerServices;
using System.Text.Json;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Grpc.V1;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;

namespace Crawler.Cluster.Grpc;

/// <summary>
/// Typed gRPC client wrapping <see cref="ClusterNodeService.ClusterNodeServiceClient"/> over <see cref="GrpcChannel"/>
/// for all 8 TECHNICAL-SPEC.md §12.4 Cluster Node Control Protocol RPCs.
/// </summary>
public sealed class ClusterNodeGrpcClient : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    private readonly GrpcChannel _channel;
    private readonly bool _ownsChannel;
    private readonly ClusterNodeService.ClusterNodeServiceClient _client;
    private readonly Metadata? _authHeaders;

    /// <summary>Initializes a <see cref="ClusterNodeGrpcClient"/> connected to <paramref name="endpointAddress"/>.</summary>
    public ClusterNodeGrpcClient(
        string endpointAddress,
        GrpcChannelOptions? channelOptions = null,
        string? apiKeyOrBearerToken = null)
        : this(
            GrpcChannel.ForAddress(endpointAddress, channelOptions ?? new GrpcChannelOptions()),
            ownsChannel: true,
            apiKeyOrBearerToken: apiKeyOrBearerToken)
    {
    }

    /// <summary>Initializes a <see cref="ClusterNodeGrpcClient"/> over an existing <see cref="GrpcChannel"/>.</summary>
    public ClusterNodeGrpcClient(
        GrpcChannel channel,
        bool ownsChannel = false,
        string? apiKeyOrBearerToken = null)
    {
        ArgumentNullException.ThrowIfNull(channel);
        _channel = channel;
        _ownsChannel = ownsChannel;
        _client = new ClusterNodeService.ClusterNodeServiceClient(channel);
        _authHeaders = BuildAuthMetadata(apiKeyOrBearerToken);
    }

    /// <summary>Registers a worker incarnation with the cluster coordinator.</summary>
    public async ValueTask<RegisterWorkerResponse> RegisterWorkerAsync(
        WorkerNodeDescriptor descriptor,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        var reg = descriptor.Registration;

        var req = new RegisterWorkerRequest
        {
            WorkerId = reg.WorkerId.Value,
            Incarnation = reg.Incarnation,
            Zone = reg.Zone,
            PoolId = descriptor.PoolId,
            Capacity = ToProto(descriptor.Capacity),
            InitialState = (int)reg.State,
            TelemetrySequence = reg.TelemetrySequence,
        };
        req.Capabilities.AddRange(reg.Capabilities);
        req.ProtocolVersions.AddRange(descriptor.ProtocolVersions);
        foreach (var p in reg.PluginVersions)
        {
            req.PluginVersions.Add(new PluginVersionProto
            {
                PackageId = p.PackageId,
                Version = p.Version,
                ContentHash = p.ContentHash,
            });
        }

        foreach (var (k, v) in descriptor.Labels)
        {
            req.Labels[k] = v;
        }

        return await _client.RegisterWorkerAsync(req, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
    }

    /// <summary>Sends a monotonic worker heartbeat with capacity telemetry.</summary>
    public async ValueTask<HeartbeatResponse> HeartbeatAsync(
        WorkerId workerId,
        long incarnation,
        long telemetrySequence,
        WorkerState state,
        WorkerCapacitySnapshot capacity,
        long progressCompleted = 0,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(capacity);

        var req = new HeartbeatRequest
        {
            WorkerId = workerId.Value,
            Incarnation = incarnation,
            TelemetrySequence = telemetrySequence,
            State = (int)state,
            Capacity = ToProto(capacity),
            ActiveLeases = capacity.ActiveLeases,
            ProgressCompleted = progressCompleted,
        };

        return await _client.HeartbeatAsync(req, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
    }

    /// <summary>Pulls a batch of leased tasks for a partition verifying worker incarnation and optional partition owner epoch.</summary>
    public async ValueTask<(IReadOnlyList<ClaimedTask> Tasks, string? RejectedReason)> PullTasksAsync(
        RunId runId,
        PartitionId partitionId,
        WorkerId workerId,
        long workerIncarnation,
        int? credits,
        int maxBatch,
        TimeSpan leaseDuration,
        long? ownerEpoch = null,
        IReadOnlyList<TaskKind>? supportedTaskTypes = null,
        CancellationToken ct = default)
    {
        var req = new PullTasksRequest
        {
            RunId = runId.Value,
            PartitionId = partitionId.Value,
            HasOwnerEpoch = ownerEpoch.HasValue,
            OwnerEpoch = ownerEpoch ?? 0,
            WorkerId = workerId.Value,
            WorkerIncarnation = workerIncarnation,
            MaxBatch = maxBatch,
            LeaseDurationMs = Math.Max(1, (long)leaseDuration.TotalMilliseconds),
        };
        if (credits.HasValue)
        {
            req.Credits = credits.Value;
        }

        if (supportedTaskTypes is not null)
        {
            foreach (var kind in supportedTaskTypes)
            {
                req.SupportedTaskTypes.Add((int)kind);
            }
        }

        var resp = await _client.PullTasksAsync(req, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
        var tasks = new List<ClaimedTask>(resp.Tasks.Count);
        foreach (var t in resp.Tasks)
        {
            var spec = JsonSerializer.Deserialize<TaskSpec>(t.SpecJson.Span, JsonOptions)
                ?? throw new JsonException("Deserialized ClaimedTask.Spec was null.");
            tasks.Add(new ClaimedTask(
                new GlobalTaskId(t.TaskId),
                new RunId(t.RunId),
                new PartitionId(t.PartitionId),
                new AttemptEpoch(t.LeaseEpoch),
                new DateTimeOffset(t.LeaseUntilUtcTicks, TimeSpan.Zero),
                spec,
                t.AttemptCount,
                new PolicyRevision(t.RunRevision)));
        }

        return (tasks, string.IsNullOrEmpty(resp.RejectedReason) ? null : resp.RejectedReason);
    }

    /// <summary>Renews a batch of active task leases with per-item responses.</summary>
    public async ValueTask<IReadOnlyList<LeaseRenewalResult>> RenewLeasesAsync(
        WorkerId workerId,
        long workerIncarnation,
        IReadOnlyList<LeaseRenewalItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        var req = new RenewLeasesRequest
        {
            WorkerId = workerId.Value,
            WorkerIncarnation = workerIncarnation,
            LeaseExtensionMs = Math.Max(1, (long)leaseExtension.TotalMilliseconds),
        };
        foreach (var item in items)
        {
            req.Items.Add(new LeaseRenewalItemProto
            {
                TaskId = item.TaskId.Value,
                LeaseEpoch = item.LeaseEpoch.Value,
            });
        }

        var resp = await _client.RenewLeasesAsync(req, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
        var results = new LeaseRenewalResult[resp.Results.Count];
        for (var i = 0; i < resp.Results.Count; i++)
        {
            var r = resp.Results[i];
            results[i] = new LeaseRenewalResult(
                new GlobalTaskId(r.TaskId),
                r.Renewed,
                r.NewLeaseUntilUtcTicks > 0 ? new DateTimeOffset(r.NewLeaseUntilUtcTicks, TimeSpan.Zero) : null,
                string.IsNullOrEmpty(r.RejectionReason) ? null : r.RejectionReason);
        }

        return results;
    }

    /// <summary>Commits a batch of executed task outcomes with full lease/Run/partition fencing.</summary>
    public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(
        CommitBatchRequest request,
        WorkerId workerId,
        long workerIncarnation,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var grpcReq = new CommitBatchGrpcRequest
        {
            RunId = request.RunId.Value,
            PartitionId = request.PartitionId.Value,
            ExpectedRunRevision = request.ExpectedRunRevision.Value,
            HasPartitionOwnerEpoch = request.PartitionOwnerEpoch.HasValue,
            PartitionOwnerEpoch = request.PartitionOwnerEpoch ?? 0,
            WorkerId = workerId.Value,
            WorkerIncarnation = workerIncarnation,
        };

        foreach (var item in request.Items)
        {
            var protoItem = new CommitBatchItemProto
            {
                TaskId = item.TaskId.Value,
                LeaseEpoch = item.LeaseEpoch.Value,
                WorkerId = item.WorkerId.Value,
                IdempotencyKey = item.IdempotencyKey,
                OutcomeKind = (int)item.Outcome.OutcomeKind,
                ErrorCategory = (int)item.Outcome.ErrorCategory,
                ErrorMessage = item.Outcome.ErrorMessage ?? string.Empty,
                RetryAfterMs = item.Outcome.RetryAfter.HasValue ? (long)item.Outcome.RetryAfter.Value.TotalMilliseconds : 0,
            };

            foreach (var res in item.Outcome.Effects.Results)
            {
                protoItem.Results.Add(new ResultEmissionProto
                {
                    ResultKey = res.ResultKey,
                    SchemaName = res.SchemaName,
                    SchemaVersion = res.SchemaVersion,
                    PayloadUtf8 = ByteString.CopyFrom(res.PayloadUtf8.Span),
                    BusinessKey = res.BusinessKey ?? string.Empty,
                    ContentHash = res.ContentHash ?? string.Empty,
                });
            }

            foreach (var child in item.Outcome.Effects.ChildTasks)
            {
                protoItem.ChildTaskSpecsJson.Add(
                    ByteString.CopyFrom(JsonSerializer.SerializeToUtf8Bytes(child, JsonOptions)));
            }

            grpcReq.Items.Add(protoItem);
        }

        var resp = await _client.CommitBatchAsync(grpcReq, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
        var results = new CommitItemResult[resp.Results.Count];
        for (var i = 0; i < resp.Results.Count; i++)
        {
            var r = resp.Results[i];
            results[i] = new CommitItemResult(
                new GlobalTaskId(r.TaskId),
                r.Accepted,
                (TaskState)r.ResultingState,
                r.AcceptedChildTasks,
                r.DuplicateChildTasks,
                string.IsNullOrEmpty(r.RejectionReason) ? null : r.RejectionReason,
                (CommitItemStatus)r.Status);
        }

        return results;
    }

    /// <summary>Initiates drain and/or releases held task leases back to Ready.</summary>
    public async ValueTask<ReleaseOrDrainResponse> ReleaseOrDrainAsync(
        WorkerId workerId,
        long workerIncarnation,
        bool initiateDrain,
        IReadOnlyList<LeaseRenewalItem> items,
        string? checkpointJson = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        var req = new ReleaseOrDrainRequest
        {
            WorkerId = workerId.Value,
            WorkerIncarnation = workerIncarnation,
            InitiateDrain = initiateDrain,
            CheckpointJson = checkpointJson ?? string.Empty,
        };
        foreach (var item in items)
        {
            req.Items.Add(new LeaseRenewalItemProto
            {
                TaskId = item.TaskId.Value,
                LeaseEpoch = item.LeaseEpoch.Value,
            });
        }

        return await _client.ReleaseOrDrainAsync(req, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
    }

    /// <summary>Opens a server-streaming <c>WatchRun</c> subscription receiving snapshot and delta progress events.</summary>
    public async IAsyncEnumerable<WatchRunEvent> WatchRunAsync(
        RunId runId,
        long cursor = 0,
        bool stopWhenTerminal = true,
        int maxUpdates = 0,
        int pollIntervalMs = 50,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        var req = new WatchRunRequest
        {
            RunId = runId.Value,
            Cursor = cursor,
            StopWhenTerminal = stopWhenTerminal,
            MaxUpdates = maxUpdates,
            PollIntervalMs = pollIntervalMs,
        };

        using var call = _client.WatchRun(req, headers: _authHeaders, cancellationToken: ct);
        await foreach (var evt in call.ResponseStream.ReadAllAsync(ct).ConfigureAwait(false))
        {
            yield return evt;
        }
    }

    /// <summary>Checks plugin version compatibility and verification status against the cluster.</summary>
    public async ValueTask<CheckPluginResponse> CheckPluginAsync(
        PackageVersionKey pluginVersion,
        IReadOnlyList<string>? requiredCapabilities = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(pluginVersion);
        var req = new CheckPluginRequest
        {
            PackageId = pluginVersion.PackageId,
            Version = pluginVersion.Version,
            ContentHash = pluginVersion.ContentHash,
        };
        if (requiredCapabilities is not null)
        {
            req.RequiredCapabilities.AddRange(requiredCapabilities);
        }

        return await _client.CheckPluginAsync(req, headers: _authHeaders, cancellationToken: ct).ResponseAsync.ConfigureAwait(false);
    }

    private static Metadata? BuildAuthMetadata(string? apiKeyOrBearerToken)
    {
        if (string.IsNullOrWhiteSpace(apiKeyOrBearerToken))
        {
            return null;
        }

        var trimmed = apiKeyOrBearerToken.Trim();
        var headers = new Metadata();
        if (trimmed.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
        {
            headers.Add("authorization", trimmed);
        }
        else
        {
            headers.Add("x-api-key", trimmed);
        }

        return headers;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsChannel)
        {
            _channel.Dispose();
        }
    }

    private static WorkerCapacityProto ToProto(WorkerCapacitySnapshot c) => new()
    {
        CpuSlotsAvailable = c.CpuSlotsAvailable,
        HttpSlotsAvailable = c.HttpSlotsAvailable,
        AssetSlotsAvailable = c.AssetSlotsAvailable,
        BrowserSlotsAvailable = c.BrowserSlotsAvailable,
        MemoryAvailableBytes = c.MemoryAvailableBytes,
        DiskAvailableBytes = c.DiskAvailableBytes,
        BandwidthAvailableBytesPerSec = c.BandwidthAvailableBytesPerSec,
        ActiveLeases = c.ActiveLeases,
        FailureRate = c.FailureRate,
        TelemetryObservedUtcTicks = c.TelemetryObservedAtUtc.UtcTicks,
    };
}
