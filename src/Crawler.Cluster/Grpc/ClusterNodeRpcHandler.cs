using System.Text.Json;
using Crawler.Abstractions.Cluster;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Cluster.Grpc.V1;
using Google.Protobuf;
using Grpc.Core;

namespace Crawler.Cluster.Grpc;

/// <summary>
/// Authoritative transport-agnostic handler backing all 8 TECHNICAL-SPEC.md §12.4 Cluster Node Control Protocol RPCs.
/// Strictly enforces persisted incarnation, worker state, task lease epoch, and partition owner epoch fences;
/// NEVER treats gRPC connection or stream presence as a distributed lock.
/// </summary>
public sealed class ClusterNodeRpcHandler
{
    private const int MaxCheckpointJsonLength = 64 * 1024;

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    private readonly IClusterStateStore _clusterStateStore;
    private readonly IFrontierStore _frontierStore;
    private readonly IShardRouter? _shardRouter;
    private readonly IControlPlaneStore? _controlPlaneStore;
    private readonly Func<CheckPluginRequest, CancellationToken, ValueTask<CheckPluginResponse>>? _pluginChecker;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a <see cref="ClusterNodeRpcHandler"/>.</summary>
    public ClusterNodeRpcHandler(
        IClusterStateStore clusterStateStore,
        IFrontierStore frontierStore,
        IShardRouter? shardRouter = null,
        Func<CheckPluginRequest, CancellationToken, ValueTask<CheckPluginResponse>>? pluginChecker = null,
        TimeProvider? timeProvider = null,
        IControlPlaneStore? controlPlaneStore = null)
    {
        ArgumentNullException.ThrowIfNull(clusterStateStore);
        ArgumentNullException.ThrowIfNull(frontierStore);
        _clusterStateStore = clusterStateStore;
        _frontierStore = frontierStore;
        _shardRouter = shardRouter;
        _pluginChecker = pluginChecker;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _controlPlaneStore = controlPlaneStore;
    }

    /// <summary>Handles <c>RegisterWorker</c> RPC enforcing monotonic incarnation numbers.</summary>
    public async ValueTask<RegisterWorkerResponse> RegisterWorkerAsync(
        RegisterWorkerRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!WorkerId.TryParse(request.WorkerId, out var workerId) || request.Incarnation <= 0)
        {
            return new RegisterWorkerResponse
            {
                Accepted = false,
                RejectionReason = "Invalid worker_id or non-positive incarnation.",
            };
        }

        var initialState = Enum.IsDefined((WorkerState)request.InitialState)
            ? (WorkerState)request.InitialState
            : WorkerState.Joining;

        var plugins = new List<PackageVersionKey>(request.PluginVersions.Count);
        foreach (var p in request.PluginVersions)
        {
            plugins.Add(new PackageVersionKey(p.PackageId, p.Version, p.ContentHash));
        }

        var capacity = FromProto(request.Capacity, _timeProvider.GetUtcNow());
        var labels = new Dictionary<string, string>(request.Labels, StringComparer.Ordinal);
        var protocols = request.ProtocolVersions.Count > 0
            ? request.ProtocolVersions.ToArray()
            : ["v1"];

        var registration = new WorkerRegistration(
            workerId,
            request.Incarnation,
            initialState,
            string.IsNullOrWhiteSpace(request.Zone) ? "default" : request.Zone,
            request.Capabilities.ToArray(),
            plugins,
            _timeProvider.GetUtcNow(),
            request.TelemetrySequence);

        var descriptor = new WorkerNodeDescriptor(
            registration,
            string.IsNullOrWhiteSpace(request.PoolId) ? "default" : request.PoolId,
            capacity,
            labels,
            protocols);

        try
        {
            var saved = await _clusterStateStore.RegisterWorkerNodeAsync(descriptor, ct).ConfigureAwait(false);
            var latestManifest = await _clusterStateStore.GetLatestRoutingManifestAsync(ct).ConfigureAwait(false);
            var routeVersion = latestManifest?.RouteVersion ?? _shardRouter?.RouteVersion ?? 1L;

            return new RegisterWorkerResponse
            {
                Accepted = true,
                ConfigRevision = 1,
                RouteVersion = routeVersion,
                RegisteredState = (int)saved.Registration.State,
            };
        }
        catch (Exception ex) when (ex is StaleIncarnationException or InvalidStateTransitionException or ArgumentException)
        {
            return new RegisterWorkerResponse
            {
                Accepted = false,
                RejectionReason = ex.Message,
            };
        }
    }

    /// <summary>Handles <c>Heartbeat</c> RPC rejecting stale incarnations/sequences and surfacing drain signals.</summary>
    public async ValueTask<HeartbeatResponse> HeartbeatAsync(
        HeartbeatRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!WorkerId.TryParse(request.WorkerId, out var workerId) || request.Incarnation <= 0)
        {
            return new HeartbeatResponse
            {
                Accepted = false,
                RejectionReason = "Invalid worker_id or incarnation.",
            };
        }

        if (!Enum.IsDefined((WorkerState)request.State))
        {
            return new HeartbeatResponse
            {
                Accepted = false,
                RejectionReason = $"Undefined worker state value '{request.State}'.",
            };
        }

        var requestedState = (WorkerState)request.State;
        var cap = FromProto(request.Capacity, _timeProvider.GetUtcNow());
        if (request.ActiveLeases >= 0 && request.Capacity is null)
        {
            cap = cap with { ActiveLeases = request.ActiveLeases };
        }

        // Single atomic transaction preserves Draining against concurrent Active heartbeats with zero TOCTOU (WP08-03).
        var hbResult = await _clusterStateStore.HeartbeatNodeWithStateAsync(
            workerId,
            request.Incarnation,
            request.TelemetrySequence,
            requestedState,
            cap,
            ct).ConfigureAwait(false);

        var latestManifest = await _clusterStateStore.GetLatestRoutingManifestAsync(ct).ConfigureAwait(false);
        var routeVersion = latestManifest?.RouteVersion ?? _shardRouter?.RouteVersion ?? 1L;

        return new HeartbeatResponse
        {
            Accepted = hbResult.Accepted,
            DrainRequested = hbResult.AuthoritativeState == WorkerState.Draining,
            RouteVersion = routeVersion,
            RejectionReason = hbResult.Accepted ? string.Empty : "Stale incarnation, non-monotonic telemetry sequence, or invalid state transition.",
        };
    }

    /// <summary>Handles <c>PullTasks</c> RPC enforcing authoritative worker state, incarnation, and partition owner epoch.</summary>
    public async ValueTask<PullTasksResponse> PullTasksAsync(
        PullTasksRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!RunId.TryParse(request.RunId, out var runId) ||
            !WorkerId.TryParse(request.WorkerId, out var workerId) ||
            request.PartitionId < 0 ||
            request.MaxBatch <= 0)
        {
            return new PullTasksResponse { RejectedReason = "Invalid PullTasks arguments." };
        }

        var worker = await _clusterStateStore.GetWorkerNodeAsync(workerId, ct).ConfigureAwait(false);
        if (worker is null)
        {
            return new PullTasksResponse { RejectedReason = $"Worker '{workerId}' is not registered." };
        }

        if (worker.Registration.Incarnation != request.WorkerIncarnation)
        {
            return new PullTasksResponse
            {
                RejectedReason = $"Stale worker incarnation {request.WorkerIncarnation}; current is {worker.Registration.Incarnation}.",
            };
        }

        if (worker.Registration.State != WorkerState.Active)
        {
            return new PullTasksResponse
            {
                RejectedReason = $"Worker '{workerId}' is in state '{worker.Registration.State}' and cannot claim new tasks.",
            };
        }

        if (request.HasCredits && request.Credits < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "PullTasks credits must be non-negative."));
        }

        // Explicit credits == 0 honors zero-credit backpressure without claiming tasks (WP08-13).
        if (request.HasCredits && request.Credits == 0)
        {
            return new PullTasksResponse();
        }

        var effectiveBatch = request.HasCredits ? Math.Min(request.MaxBatch, request.Credits) : request.MaxBatch;
        var leaseDuration = request.LeaseDurationMs > 0
            ? TimeSpan.FromMilliseconds(request.LeaseDurationMs)
            : TimeSpan.FromSeconds(60);
        long? expectedEpoch = request.HasOwnerEpoch ? request.OwnerEpoch : null;

        var claimed = await _frontierStore.ClaimBatchAsync(
            runId,
            new PartitionId(request.PartitionId),
            workerId,
            effectiveBatch,
            leaseDuration,
            expectedEpoch,
            ct).ConfigureAwait(false);

        HashSet<int>? allowedTaskTypes = request.SupportedTaskTypes.Count > 0
            ? new HashSet<int>(request.SupportedTaskTypes)
            : null;

        var response = new PullTasksResponse();
        List<LeaseRenewalItem>? unsupportedToRelease = null;

        foreach (var task in claimed)
        {
            if (allowedTaskTypes is not null && !allowedTaskTypes.Contains((int)task.Spec.TaskKind))
            {
                unsupportedToRelease ??= [];
                unsupportedToRelease.Add(new LeaseRenewalItem(task.TaskId, task.LeaseEpoch));
                continue;
            }

            var specBytes = JsonSerializer.SerializeToUtf8Bytes(task.Spec, JsonOptions);
            response.Tasks.Add(new ClaimedTaskProto
            {
                TaskId = task.TaskId.Value,
                RunId = task.RunId.Value,
                PartitionId = task.PartitionId.Value,
                LeaseEpoch = task.LeaseEpoch.Value,
                LeaseUntilUtcTicks = task.LeaseUntilUtc.UtcTicks,
                AttemptCount = task.AttemptCount,
                RunRevision = task.RunRevision.Value,
                SpecJson = ByteString.CopyFrom(specBytes),
            });
        }

        if (unsupportedToRelease is { Count: > 0 })
        {
            await _frontierStore.ReleaseAsync(workerId, unsupportedToRelease, ct).ConfigureAwait(false);
        }

        return response;
    }

    /// <summary>Handles <c>RenewLeases</c> RPC returning per-item renewal acknowledgments.</summary>
    public async ValueTask<RenewLeasesResponse> RenewLeasesAsync(
        RenewLeasesRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var resp = new RenewLeasesResponse();
        if (!WorkerId.TryParse(request.WorkerId, out var workerId) || request.Items.Count == 0)
        {
            return resp;
        }

        var worker = await _clusterStateStore.GetWorkerNodeAsync(workerId, ct).ConfigureAwait(false);
        if (worker is null ||
            worker.Registration.Incarnation != request.WorkerIncarnation ||
            WorkerStateMachine.IsTerminal(worker.Registration.State))
        {
            foreach (var item in request.Items)
            {
                resp.Results.Add(new LeaseRenewalResultProto
                {
                    TaskId = item.TaskId,
                    Renewed = false,
                    RejectionReason = "Worker incarnation is stale or terminal.",
                });
            }

            return resp;
        }

        var leaseExt = request.LeaseExtensionMs > 0
            ? TimeSpan.FromMilliseconds(request.LeaseExtensionMs)
            : TimeSpan.FromSeconds(60);

        var items = new LeaseRenewalItem[request.Items.Count];
        for (var i = 0; i < request.Items.Count; i++)
        {
            items[i] = new LeaseRenewalItem(
                new GlobalTaskId(request.Items[i].TaskId),
                new AttemptEpoch(request.Items[i].LeaseEpoch));
        }

        var results = await _frontierStore.RenewLeasesAsync(workerId, items, leaseExt, ct).ConfigureAwait(false);
        foreach (var r in results)
        {
            resp.Results.Add(new LeaseRenewalResultProto
            {
                TaskId = r.TaskId.Value,
                Renewed = r.Renewed,
                NewLeaseUntilUtcTicks = r.NewLeaseUntilUtc?.UtcTicks ?? 0,
                RejectionReason = r.RejectionReason ?? string.Empty,
            });
        }

        return resp;
    }

    /// <summary>Handles <c>CommitBatch</c> RPC enforcing incarnation, worker identity, task lease epoch, Run revision, and partition owner epoch fences.</summary>
    public async ValueTask<CommitBatchGrpcResponse> CommitBatchAsync(
        CommitBatchGrpcRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!RunId.TryParse(request.RunId, out var runId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid run_id."));
        }

        if (request.PartitionId < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "partition_id must be non-negative."));
        }

        if (request.ExpectedRunRevision < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "expected_run_revision must be non-negative."));
        }

        // Strict worker identity & incarnation validation — never skip on empty/zero worker fields (WP08-07).
        if (!WorkerId.TryParse(request.WorkerId, out var callerWorkerId) || request.WorkerIncarnation <= 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Valid worker_id and positive worker_incarnation are required."));
        }

        var resp = new CommitBatchGrpcResponse();
        if (request.Items.Count == 0)
        {
            return resp;
        }

        var worker = await _clusterStateStore.GetWorkerNodeAsync(callerWorkerId, ct).ConfigureAwait(false);
        if (worker is null ||
            worker.Registration.Incarnation != request.WorkerIncarnation ||
            WorkerStateMachine.IsTerminal(worker.Registration.State))
        {
            var reason = worker is null
                ? $"Worker '{callerWorkerId}' is not registered."
                : worker.Registration.Incarnation != request.WorkerIncarnation
                    ? $"Stale worker incarnation {request.WorkerIncarnation}; authoritative incarnation is {worker.Registration.Incarnation}."
                    : $"Worker '{callerWorkerId}' incarnation {request.WorkerIncarnation} is in terminal state '{worker.Registration.State}'.";

            foreach (var item in request.Items)
            {
                resp.Results.Add(new CommitItemResultProto
                {
                    TaskId = item.TaskId,
                    Accepted = false,
                    Status = (int)CommitItemStatus.FencedRejected,
                    ResultingState = (int)TaskState.Leased,
                    RejectionReason = reason,
                });
            }

            return resp;
        }

        var batchItems = new CommitBatchItem[request.Items.Count];
        for (var i = 0; i < request.Items.Count; i++)
        {
            var protoItem = request.Items[i];
            if (protoItem.TaskId <= 0)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, $"CommitBatch item[{i}].task_id must be positive."));
            }

            if (protoItem.LeaseEpoch <= 0)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, $"CommitBatch item[{i}].lease_epoch must be positive."));
            }

            if (string.IsNullOrWhiteSpace(protoItem.IdempotencyKey))
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, $"CommitBatch item[{i}].idempotency_key is required."));
            }

            // Block worker impersonation: item worker_id must be empty (defaults to caller) or strictly equal callerWorkerId (WP08-07).
            if (!string.IsNullOrWhiteSpace(protoItem.WorkerId) &&
                !string.Equals(protoItem.WorkerId, callerWorkerId.Value, StringComparison.Ordinal))
            {
                throw new RpcException(new Status(
                    StatusCode.PermissionDenied,
                    $"CommitBatch item[{i}] worker_id '{protoItem.WorkerId}' does not match caller worker '{callerWorkerId}'."));
            }

            if (!Enum.IsDefined((TaskOutcomeKind)protoItem.OutcomeKind))
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, $"CommitBatch item[{i}] has undefined outcome_kind '{protoItem.OutcomeKind}'."));
            }

            if (!Enum.IsDefined((ErrorCategory)protoItem.ErrorCategory))
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, $"CommitBatch item[{i}] has undefined error_category '{protoItem.ErrorCategory}'."));
            }

            if (protoItem.RetryAfterMs < 0)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, $"CommitBatch item[{i}].retry_after_ms must be non-negative."));
            }

            var results = new List<ResultEmission>(protoItem.Results.Count);
            for (var rIdx = 0; rIdx < protoItem.Results.Count; rIdx++)
            {
                var r = protoItem.Results[rIdx];
                if (string.IsNullOrWhiteSpace(r.ResultKey) || string.IsNullOrWhiteSpace(r.SchemaName) || r.SchemaVersion < 1)
                {
                    throw new RpcException(new Status(
                        StatusCode.InvalidArgument,
                        $"CommitBatch item[{i}].results[{rIdx}] requires non-empty result_key, schema_name, and schema_version >= 1."));
                }

                try
                {
                    results.Add(new ResultEmission(
                        r.ResultKey,
                        r.SchemaName,
                        r.SchemaVersion,
                        r.PayloadUtf8.ToByteArray(),
                        string.IsNullOrEmpty(r.BusinessKey) ? null : r.BusinessKey,
                        string.IsNullOrEmpty(r.ContentHash) ? null : r.ContentHash));
                }
                catch (ArgumentException ex)
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
                }
            }

            var children = new List<TaskSpec>(protoItem.ChildTaskSpecsJson.Count);
            for (var cIdx = 0; cIdx < protoItem.ChildTaskSpecsJson.Count; cIdx++)
            {
                var c = protoItem.ChildTaskSpecsJson[cIdx];
                try
                {
                    var childSpec = JsonSerializer.Deserialize<TaskSpec>(c.Span, JsonOptions)
                        ?? throw new JsonException("Deserialized child TaskSpec was null.");
                    children.Add(childSpec);
                }
                catch (Exception ex) when (ex is JsonException or ArgumentException)
                {
                    throw new RpcException(new Status(
                        StatusCode.InvalidArgument,
                        $"CommitBatch item[{i}].child_task_specs_json[{cIdx}] is invalid."));
                }
            }

            var effects = new CrawlEffects(results: results, childTasks: children);
            var outcomeKind = (TaskOutcomeKind)protoItem.OutcomeKind;
            var errCat = (ErrorCategory)protoItem.ErrorCategory;
            TimeSpan? retryAfter = protoItem.RetryAfterMs > 0 ? TimeSpan.FromMilliseconds(protoItem.RetryAfterMs) : null;

            TaskExecutionOutcome outcome;
            try
            {
                outcome = outcomeKind switch
                {
                    TaskOutcomeKind.Succeeded => TaskExecutionOutcome.Succeeded(effects),
                    TaskOutcomeKind.RetryableFailure => TaskExecutionOutcome.RetryableFailure(errCat, protoItem.ErrorMessage, retryAfter),
                    TaskOutcomeKind.PermanentFailure => TaskExecutionOutcome.PermanentFailure(errCat, protoItem.ErrorMessage),
                    TaskOutcomeKind.Cancelled => new TaskExecutionOutcome(
                        TaskOutcomeKind.Cancelled,
                        CrawlEffects.Empty,
                        errCat == ErrorCategory.None ? ErrorCategory.Cancelled : errCat,
                        string.IsNullOrEmpty(protoItem.ErrorMessage) ? null : protoItem.ErrorMessage),
                    TaskOutcomeKind.Deferred => new TaskExecutionOutcome(
                        TaskOutcomeKind.Deferred,
                        CrawlEffects.Empty,
                        errCat,
                        string.IsNullOrEmpty(protoItem.ErrorMessage) ? null : protoItem.ErrorMessage,
                        retryAfter ?? TimeSpan.Zero),
                    TaskOutcomeKind.LeaseLost => new TaskExecutionOutcome(
                        TaskOutcomeKind.LeaseLost,
                        CrawlEffects.Empty,
                        errCat == ErrorCategory.None ? ErrorCategory.LeaseLost : errCat,
                        string.IsNullOrEmpty(protoItem.ErrorMessage) ? null : protoItem.ErrorMessage),
                    _ => throw new RpcException(new Status(StatusCode.InvalidArgument, $"Unsupported outcome_kind '{protoItem.OutcomeKind}'.")),
                };
            }
            catch (ArgumentException ex)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
            }

            batchItems[i] = new CommitBatchItem(
                new GlobalTaskId(protoItem.TaskId),
                new AttemptEpoch(protoItem.LeaseEpoch),
                callerWorkerId,
                outcome,
                protoItem.IdempotencyKey);
        }

        var commitRequest = new CommitBatchRequest(
            runId,
            new PartitionId(request.PartitionId),
            new PolicyRevision(request.ExpectedRunRevision),
            batchItems,
            PartitionOwnerEpoch: request.HasPartitionOwnerEpoch ? request.PartitionOwnerEpoch : null);

        var acks = await _frontierStore.CommitBatchAsync(commitRequest, ct).ConfigureAwait(false);
        foreach (var ack in acks)
        {
            resp.Results.Add(new CommitItemResultProto
            {
                TaskId = ack.TaskId.Value,
                Accepted = ack.Accepted,
                Status = (int)ack.Status,
                ResultingState = (int)ack.ResultingState,
                AcceptedChildTasks = ack.AcceptedChildTasks,
                DuplicateChildTasks = ack.DuplicateChildTasks,
                RejectionReason = ack.RejectionReason ?? string.Empty,
            });
        }

        return resp;
    }

    /// <summary>Handles <c>ReleaseOrDrain</c> RPC transitioning worker state (<c>Joining</c>/<c>Active</c> -&gt; <c>Draining</c>), persisting validated checkpoints, and releasing leases.</summary>
    public async ValueTask<ReleaseOrDrainResponse> ReleaseOrDrainAsync(
        ReleaseOrDrainRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!WorkerId.TryParse(request.WorkerId, out var workerId) || request.WorkerIncarnation <= 0)
        {
            return new ReleaseOrDrainResponse
            {
                Accepted = false,
                RejectionReason = "Invalid worker_id or incarnation.",
            };
        }

        string persistedCheckpoint = string.Empty;
        if (!string.IsNullOrWhiteSpace(request.CheckpointJson))
        {
            if (request.CheckpointJson.Length > MaxCheckpointJsonLength)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "checkpoint_json exceeds maximum allowed length."));
            }

            try
            {
                using var _ = JsonDocument.Parse(request.CheckpointJson);
            }
            catch (JsonException)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "checkpoint_json must be valid JSON."));
            }
        }

        var worker = await _clusterStateStore.GetWorkerNodeAsync(workerId, ct).ConfigureAwait(false);
        if (worker is null || worker.Registration.Incarnation != request.WorkerIncarnation)
        {
            return new ReleaseOrDrainResponse
            {
                Accepted = false,
                RejectionReason = "Worker not found or stale incarnation.",
            };
        }

        var currentState = worker.Registration.State;
        // Allow both Active -> Draining and Joining -> Draining cleanly (WP08-13).
        if (request.InitiateDrain && currentState is WorkerState.Active or WorkerState.Joining)
        {
            var transitioned = await _clusterStateStore.TransitionWorkerStateAsync(
                workerId,
                request.WorkerIncarnation,
                WorkerState.Draining,
                ct).ConfigureAwait(false);
            if (transitioned is not null)
            {
                currentState = transitioned.Registration.State;
            }
        }

        // Durably persist checkpoint on worker labels AND any active Draining rebalance owned by this worker (WP08-13).
        if (!string.IsNullOrWhiteSpace(request.CheckpointJson))
        {
            var recorded = await _clusterStateStore.RecordWorkerCheckpointAsync(
                workerId,
                request.WorkerIncarnation,
                request.CheckpointJson,
                ct).ConfigureAwait(false);
            if (recorded)
            {
                persistedCheckpoint = request.CheckpointJson;
            }

            var rebalances = await _clusterStateStore.ListRebalanceOperationsAsync(partitionId: null, limit: 64, ct)
                .ConfigureAwait(false);
            foreach (var op in rebalances)
            {
                if (!op.CompletedAtUtc.HasValue &&
                    op.Phase == RebalancePhase.Draining &&
                    op.OldOwnerId == workerId)
                {
                    try
                    {
                        await _clusterStateStore.CheckpointRebalanceAsync(
                            op.OperationId,
                            op.PartitionId,
                            op.OldEpoch,
                            request.CheckpointJson,
                            ct).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is InvalidOperationException or InvalidStateTransitionException or KeyNotFoundException)
                    {
                        // Worker checkpoint is already durably stored on worker labels; a concurrently expired or
                        // advanced rebalance must never abort task lease release (WP08-R2-02).
                    }
                }
            }
        }

        var released = 0;
        if (request.Items.Count > 0)
        {
            var items = new LeaseRenewalItem[request.Items.Count];
            for (var i = 0; i < request.Items.Count; i++)
            {
                if (request.Items[i].TaskId <= 0 || request.Items[i].LeaseEpoch <= 0)
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, $"ReleaseOrDrain item[{i}] requires positive task_id and lease_epoch."));
                }

                items[i] = new LeaseRenewalItem(
                    new GlobalTaskId(request.Items[i].TaskId),
                    new AttemptEpoch(request.Items[i].LeaseEpoch));
            }

            released = await _frontierStore.ReleaseAsync(workerId, items, ct).ConfigureAwait(false);
        }

        return new ReleaseOrDrainResponse
        {
            Accepted = true,
            ReleasedCount = released,
            WorkerState = (int)currentState,
            CheckpointJson = persistedCheckpoint,
        };
    }

    /// <summary>
    /// Handles server-streaming <c>WatchRun</c> RPC emitting an initial authoritative snapshot followed by delta updates
    /// whenever Run state, policy revision, durable event sequence, or progress counts change (anchoring cursor &amp;
    /// <c>resync_required</c> on durable <see cref="IControlPlaneStore.QueryRunEventsAsync"/> when configured; WP08-13).
    /// </summary>
    public async ValueTask WatchRunAsync(
        WatchRunRequest request,
        Func<WatchRunEvent, CancellationToken, ValueTask> writeAsync,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(writeAsync);

        if (!RunId.TryParse(request.RunId, out var runId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid run_id."));
        }

        if (request.Cursor < 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "WatchRun cursor must be non-negative."));
        }

        var pollInterval = TimeSpan.FromMilliseconds(Math.Clamp(request.PollIntervalMs > 0 ? request.PollIntervalMs : 50, 10, 5000));
        var maxUpdates = request.MaxUpdates;
        var emitted = 0;

        var run = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false)
            ?? throw new KeyNotFoundException($"Run '{runId}' was not found.");
        var progress = await _frontierStore.GetProgressAsync(runId, ct).ConfigureAwait(false);

        long lastDurableEventSeq = 0;
        long cursor;
        bool resyncRequired;

        if (_controlPlaneStore is not null)
        {
            var eventPage = await _controlPlaneStore.QueryRunEventsAsync(
                runId,
                afterEventSeq: request.Cursor,
                limit: 256,
                ct).ConfigureAwait(false);
            lastDurableEventSeq = eventPage.LatestSeq;
            cursor = Math.Max(lastDurableEventSeq, run.Revision.Value);
            resyncRequired = eventPage.ResyncRequired ||
                             (request.Cursor > 0 && request.Cursor > lastDurableEventSeq && lastDurableEventSeq > 0);
        }
        else
        {
            cursor = ComputeSyntheticCursor(run, progress);
            resyncRequired = request.Cursor > 0 && request.Cursor > cursor;
        }

        var lastSignature = BuildSignature(run, progress, lastDurableEventSeq);
        var snapshot = BuildWatchEvent(cursor, run, progress, isSnapshot: true, resyncRequired, _timeProvider.GetUtcNow());
        await writeAsync(snapshot, ct).ConfigureAwait(false);
        emitted++;

        if ((request.StopWhenTerminal && RunStateMachine.IsTerminal(run.State)) ||
            (maxUpdates > 0 && emitted >= maxUpdates))
        {
            return;
        }

        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(pollInterval, _timeProvider, ct).ConfigureAwait(false);

            run = await _frontierStore.GetRunAsync(runId, ct).ConfigureAwait(false);
            if (run is null)
            {
                break;
            }

            progress = await _frontierStore.GetProgressAsync(runId, ct).ConfigureAwait(false);
            if (_controlPlaneStore is not null)
            {
                var nextPage = await _controlPlaneStore.QueryRunEventsAsync(
                    runId,
                    afterEventSeq: lastDurableEventSeq,
                    limit: 256,
                    ct).ConfigureAwait(false);
                if (nextPage.LatestSeq > lastDurableEventSeq)
                {
                    lastDurableEventSeq = nextPage.LatestSeq;
                }
            }

            var sig = BuildSignature(run, progress, lastDurableEventSeq);
            if (sig != lastSignature)
            {
                lastSignature = sig;
                cursor = _controlPlaneStore is not null
                    ? Math.Max(cursor + 1, lastDurableEventSeq)
                    : Math.Max(cursor + 1, ComputeSyntheticCursor(run, progress));
                var delta = BuildWatchEvent(cursor, run, progress, isSnapshot: false, resyncRequired: false, _timeProvider.GetUtcNow());
                await writeAsync(delta, ct).ConfigureAwait(false);
                emitted++;

                if (maxUpdates > 0 && emitted >= maxUpdates)
                {
                    break;
                }
            }

            if (request.StopWhenTerminal && RunStateMachine.IsTerminal(run.State))
            {
                break;
            }
        }
    }

    /// <summary>Handles <c>CheckPlugin</c> RPC validating pinned package version, content hash, and capabilities.</summary>
    public async ValueTask<CheckPluginResponse> CheckPluginAsync(
        CheckPluginRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (_pluginChecker is not null)
        {
            return await _pluginChecker(request, ct).ConfigureAwait(false);
        }

        if (string.IsNullOrWhiteSpace(request.PackageId) ||
            string.IsNullOrWhiteSpace(request.Version) ||
            string.IsNullOrWhiteSpace(request.ContentHash))
        {
            return new CheckPluginResponse
            {
                Compatible = false,
                Verified = false,
                Reason = "package_id, version, and content_hash are required.",
            };
        }

        var targetKey = new PackageVersionKey(request.PackageId, request.Version, request.ContentHash);
        var workers = await _clusterStateStore.ListWorkerNodesAsync(ct).ConfigureAwait(false);
        foreach (var w in workers)
        {
            if (w.Registration.State != WorkerState.Active)
            {
                continue;
            }

            var hasPlugin = w.Registration.PluginVersions.Contains(targetKey);
            if (!hasPlugin)
            {
                continue;
            }

            var hasAllCaps = true;
            foreach (var cap in request.RequiredCapabilities)
            {
                if (!w.Registration.Capabilities.Contains(cap, StringComparer.OrdinalIgnoreCase))
                {
                    hasAllCaps = false;
                    break;
                }
            }

            if (hasAllCaps)
            {
                return new CheckPluginResponse
                {
                    Compatible = true,
                    Verified = true,
                    ActiveVersion = targetKey.Version,
                    ActiveContentHash = targetKey.ContentHash,
                    Reason = "verified_on_active_worker_pool",
                };
            }
        }

        return new CheckPluginResponse
        {
            Compatible = false,
            Verified = false,
            Reason = $"No active worker has verified plugin '{targetKey.PackageId}@{targetKey.Version}' ({targetKey.ContentHash}) with required capabilities.",
        };
    }

    private static WorkerCapacitySnapshot FromProto(WorkerCapacityProto? proto, DateTimeOffset fallbackNow)
    {
        if (proto is null)
        {
            return WorkerCapacitySnapshot.Empty with { TelemetryObservedAtUtc = fallbackNow };
        }

        var observedAt = proto.TelemetryObservedUtcTicks > 0
            ? new DateTimeOffset(proto.TelemetryObservedUtcTicks, TimeSpan.Zero)
            : fallbackNow;

        return new WorkerCapacitySnapshot(
            Math.Max(0, proto.CpuSlotsAvailable),
            Math.Max(0, proto.HttpSlotsAvailable),
            Math.Max(0, proto.AssetSlotsAvailable),
            Math.Max(0, proto.BrowserSlotsAvailable),
            Math.Max(0, proto.MemoryAvailableBytes),
            Math.Max(0, proto.DiskAvailableBytes),
            Math.Max(0, proto.BandwidthAvailableBytesPerSec),
            Math.Max(0, proto.ActiveLeases),
            Math.Clamp(proto.FailureRate, 0.0, 1.0),
            observedAt);
    }

    private static long ComputeSyntheticCursor(RunRecord run, FrontierProgressSnapshot p) =>
        Math.Max(1L, run.Revision.Value + p.Admitted + p.Succeeded + p.Dead + p.Cancelled);

    private static (RunState, long, long, long, long, long, long, long, long, long, bool, long) BuildSignature(
        RunRecord run,
        FrontierProgressSnapshot p,
        long durableEventSeq) => (
        run.State,
        run.Revision.Value,
        p.Discovered,
        p.Admitted,
        p.Ready,
        p.Leased,
        p.Active,
        p.Succeeded,
        p.Dead,
        p.Cancelled,
        p.AllProducersSealed,
        durableEventSeq);

    private static WatchRunEvent BuildWatchEvent(
        long cursor,
        RunRecord run,
        FrontierProgressSnapshot p,
        bool isSnapshot,
        bool resyncRequired,
        DateTimeOffset observedAt) => new()
    {
        Cursor = cursor,
        RunId = run.RunId.Value,
        RunState = (int)run.State,
        Revision = run.Revision.Value,
        IsSnapshot = isSnapshot,
        ResyncRequired = resyncRequired,
        Discovered = p.Discovered,
        Admitted = p.Admitted,
        Ready = p.Ready,
        Leased = p.Leased,
        Active = p.Active,
        Succeeded = p.Succeeded,
        Dead = p.Dead,
        Cancelled = p.Cancelled,
        AllProducersSealed = p.AllProducersSealed,
        ObservedAtUtcTicks = observedAt.UtcTicks,
    };
}
