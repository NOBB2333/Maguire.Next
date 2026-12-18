using System.Globalization;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.StateMachines;
using Crawler.Hosting.ControlPlane;
using Crawler.Hosting.Grpc.V1;
using Crawler.Hosting.Plugins.Packaging;
using Crawler.Runtime.Observability;
using Grpc.Core;

namespace Crawler.Hosting.Api;

/// <summary>
/// ASP.NET Core gRPC implementation of <c>crawler.v1.CrawlerControlService</c> delegating strictly to the same
/// <see cref="ControlPlaneCoordinator"/> and <see cref="ITenantAuthenticator"/> as REST/SSE (§13.1).
/// </summary>
public sealed class GrpcControlService : CrawlerControlService.CrawlerControlServiceBase
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    private static readonly TenantPrincipal LocalUnauthenticatedPrincipal = new(
        "default",
        "local-unauthenticated",
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "*" },
        IsOperator: true);

    private readonly ControlPlaneCoordinator _coordinator;
    private readonly ITenantAuthenticator _authenticator;
    private readonly ControlPlaneOptions _options;

    /// <summary>Initializes a <see cref="GrpcControlService"/>.</summary>
    public GrpcControlService(
        ControlPlaneCoordinator coordinator,
        ITenantAuthenticator authenticator,
        ControlPlaneOptions options)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(options);

        _coordinator = coordinator;
        _authenticator = authenticator;
        _options = options;
    }

    /// <inheritdoc />
    public override Task<GetCapabilitiesResponse> GetCapabilities(
        GetCapabilitiesRequest request,
        ServerCallContext context)
    {
        var resp = new GetCapabilitiesResponse
        {
            ApiVersion = "v1",
            Role = _options.Role.ToString().ToLowerInvariant(),
            WorkerId = _options.WorkerId,
            StorageProvider = _options.StorageProviderName,
            SdkVersion = PluginPackagingOptions.DefaultSdkVersion,
            MaxSyncWaitTimeoutMs = (int)_options.MaxSyncWaitTimeout.TotalMilliseconds,
            InlineResultMaxBytes = _options.InlineResultMaxBytes,
        };
        resp.Features.AddRange([
            "unified-runtime",
            "idempotency-key",
            "keyset-pagination",
            "sse-last-event-id",
            "grpc-control-v1",
            "prometheus-native-metrics",
            "resource-policies",
            "cronos-plans",
            "subscriptions-ssrf-guarded",
            "dev-sessions",
        ]);
        return Task.FromResult(resp);
    }

    /// <inheritdoc />
    public override async Task<ListSpidersResponse> ListSpiders(
        ListSpidersRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var spiders = await _coordinator.ListSpidersAsync(principal, context.CancellationToken).ConfigureAwait(false);
            var resp = new ListSpidersResponse();
            foreach (var s in spiders)
            {
                var summary = new SpiderGrpcSummary
                {
                    SpiderId = s.SpiderId,
                    PackageId = s.PackageId,
                    ActiveVersion = s.ActiveVersion ?? string.Empty,
                    ActiveContentHash = s.ActiveContentHash ?? string.Empty,
                    State = s.State,
                };
                foreach (var op in s.Operations)
                {
                    summary.Operations.Add(new OperationGrpcInfo
                    {
                        OperationId = op.OperationId,
                        InputType = op.InputType,
                        OutputType = op.OutputType,
                        SchemaVersion = op.SchemaVersion,
                        IsPublic = op.IsPublic,
                        Idempotency = op.Idempotency,
                    });
                }

                resp.Items.Add(summary);
            }

            return resp;
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<InvokeOperationGrpcResponse> InvokeOperation(
        InvokeOperationGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var inputElem = ParseOptionalJsonElement(request.InputJson);
            var dto = new InvokeOperationRequestDto(
                Input: inputElem,
                BusinessKey: EmptyToNull(request.BusinessKey),
                SourceId: EmptyToNull(request.SourceId),
                WaitTimeoutMs: request.HasWaitTimeoutMs ? request.WaitTimeoutMs : null,
                MaxAttempts: request.MaxAttempts > 0 ? request.MaxAttempts : null,
                Version: EmptyToNull(request.Version));

            var idemKey = EmptyToNull(request.IdempotencyKey) ?? GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));

            var (statusCode, invDto, _) = await _coordinator.InvokeOperationIdempotentAsync(
                principal,
                $"GRPC:/v1/spiders/{request.SpiderId}/operations/{request.OperationName}/invoke",
                idemKey,
                canonicalBytes,
                request.SpiderId,
                request.OperationName,
                dto,
                context.CancellationToken).ConfigureAwait(false);

            return ToGrpcInvocation(invDto, statusCode);
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<InvokeOperationGrpcResponse> GetInvocation(
        GetInvocationGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var inv = await _coordinator.GetInvocationAsync(principal, request.InvocationId, context.CancellationToken)
                .ConfigureAwait(false);
            return ToGrpcInvocation(inv, inv.Completed ? 200 : 202);
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<RunGrpcView> CreateRun(
        CreateRunGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var dto = new CreateRunRequestDto(
                SpiderId: request.SpiderId,
                Version: EmptyToNull(request.Version),
                SolutionId: EmptyToNull(request.SolutionId),
                IsContinuous: request.IsContinuous,
                Seal: request.Seal,
                ProducerId: EmptyToNull(request.ProducerId),
                InitialTasks: request.InitialTasks.Count > 0
                    ? request.InitialTasks.Select(ToSubmitTaskDto).ToArray()
                    : null);

            var idemKey = EmptyToNull(request.IdempotencyKey) ?? GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));
            var (_, json, _) = await _coordinator.ExecuteIdempotentAsync(
                principal,
                "GRPC:/v1/runs",
                idemKey,
                canonicalBytes,
                async ct => (201, (object)await _coordinator.CreateRunAsync(principal, dto, idemKey, ct).ConfigureAwait(false)),
                context.CancellationToken).ConfigureAwait(false);

            var run = JsonSerializer.Deserialize<RunResponseDto>(json, WebJson)!;
            return new RunGrpcView
            {
                RunId = run.RunId,
                TenantId = run.TenantId,
                SolutionId = run.SolutionId,
                SpiderId = run.SpiderId,
                SpiderVersion = run.SpiderVersion,
                PackageContentHash = run.PackageContentHash,
                State = run.State,
                Revision = run.Revision,
                IsContinuous = run.IsContinuous,
                CreatedAtUtc = run.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
            };
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<SubmitTasksGrpcResponse> SubmitTasks(
        SubmitTasksGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var dto = new SubmitRunTasksRequestDto(
                Tasks: request.Tasks.Select(ToSubmitTaskDto).ToArray(),
                Seal: request.Seal,
                ProducerId: EmptyToNull(request.ProducerId));

            var idemKey = EmptyToNull(request.IdempotencyKey) ?? GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));
            var (_, json, _) = await _coordinator.ExecuteIdempotentAsync(
                principal,
                $"GRPC:/v1/runs/{request.RunId}/tasks",
                idemKey,
                canonicalBytes,
                async ct => (200, (object)await _coordinator.SubmitRunTasksAsync(principal, request.RunId, dto, ct).ConfigureAwait(false)),
                context.CancellationToken).ConfigureAwait(false);

            var respDto = JsonSerializer.Deserialize<SubmitRunTasksResponseDto>(json, WebJson)!;
            var grpc = new SubmitTasksGrpcResponse
            {
                RunId = respDto.RunId,
                AcceptedCount = respDto.AcceptedCount,
                DuplicateCount = respDto.DuplicateCount,
                RejectedCount = respDto.RejectedCount,
                ProducerSealed = respDto.ProducerSealed,
            };
            foreach (var ack in respDto.Items)
            {
                grpc.Items.Add(new TaskSubmissionAckGrpc
                {
                    TaskId = ack.TaskId ?? string.Empty,
                    Status = ack.Status,
                    Accepted = ack.Accepted,
                    IsDuplicate = ack.IsDuplicate,
                    RejectionReason = ack.RejectionReason ?? string.Empty,
                });
            }

            return grpc;
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<RunProgressGrpcResponse> GetRunProgress(
        RunIdGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var p = await _coordinator.GetRunProgressAsync(principal, request.RunId, context.CancellationToken)
                .ConfigureAwait(false);
            return new RunProgressGrpcResponse
            {
                RunId = p.RunId,
                State = p.State,
                Revision = p.Revision,
                Discovered = p.Discovered,
                Admitted = p.Admitted,
                Duplicate = p.Duplicate,
                Ready = p.Ready,
                Leased = p.Leased,
                Active = p.Active,
                RetryWait = p.RetryWait,
                Succeeded = p.Succeeded,
                Dead = p.Dead,
                Cancelled = p.Cancelled,
                AllProducersSealed = p.AllProducersSealed,
            };
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<ControlOperationGrpcResponse> PauseRun(
        PauseRunGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var dto = new PauseRunRequestDto(
                string.IsNullOrWhiteSpace(request.Mode) ? "GracefulDrain" : request.Mode,
                request.HasExpectedRevision ? request.ExpectedRevision : null);
            var idemKey = GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));

            var (_, json, _) = await _coordinator.ExecuteIdempotentAsync(
                principal,
                $"GRPC:/v1/runs/{request.RunId}/pause",
                idemKey,
                canonicalBytes,
                async ct => (202, (object)await _coordinator.PauseRunAsync(principal, request.RunId, dto, ct).ConfigureAwait(false)),
                context.CancellationToken).ConfigureAwait(false);

            var op = JsonSerializer.Deserialize<ControlOperationResponseDto>(json, WebJson)!;
            return ToGrpcOperation(op);
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<ControlOperationGrpcResponse> ResumeRun(
        RevisionRunGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var dto = new RevisionControlRequestDto(request.HasExpectedRevision ? request.ExpectedRevision : null);
            var idemKey = GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));

            var (_, json, _) = await _coordinator.ExecuteIdempotentAsync(
                principal,
                $"GRPC:/v1/runs/{request.RunId}/resume",
                idemKey,
                canonicalBytes,
                async ct => (200, (object)await _coordinator.ResumeRunAsync(principal, request.RunId, dto, ct).ConfigureAwait(false)),
                context.CancellationToken).ConfigureAwait(false);

            var op = JsonSerializer.Deserialize<ControlOperationResponseDto>(json, WebJson)!;
            return ToGrpcOperation(op);
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<ControlOperationGrpcResponse> CancelRun(
        RevisionRunGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var dto = new RevisionControlRequestDto(request.HasExpectedRevision ? request.ExpectedRevision : null);
            var idemKey = GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));

            var (_, json, _) = await _coordinator.ExecuteIdempotentAsync(
                principal,
                $"GRPC:/v1/runs/{request.RunId}/cancel",
                idemKey,
                canonicalBytes,
                async ct => (202, (object)await _coordinator.CancelRunAsync(principal, request.RunId, dto, ct).ConfigureAwait(false)),
                context.CancellationToken).ConfigureAwait(false);

            var op = JsonSerializer.Deserialize<ControlOperationResponseDto>(json, WebJson)!;
            return ToGrpcOperation(op);
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<TaskAttemptsGrpcResponse> GetTaskAttempts(
        TaskIdGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var attempts = await _coordinator.GetTaskAttemptsAsync(principal, request.TaskId, context.CancellationToken)
                .ConfigureAwait(false);
            var resp = new TaskAttemptsGrpcResponse { TaskId = request.TaskId };
            foreach (var a in attempts)
            {
                resp.Items.Add(new TaskAttemptGrpcView
                {
                    TaskId = a.TaskId,
                    LeaseEpoch = a.LeaseEpoch,
                    RunId = a.RunId,
                    WorkerId = a.WorkerId,
                    ResultingState = a.ResultingState,
                    ErrorCategory = a.ErrorCategory,
                    ErrorSummary = a.ErrorSummary ?? string.Empty,
                    StartedAtUtc = a.StartedAtUtc.ToString("O", CultureInfo.InvariantCulture),
                    CompletedAtUtc = a.CompletedAtUtc?.ToString("O", CultureInfo.InvariantCulture) ?? string.Empty,
                });
            }

            return resp;
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<ReplayTaskGrpcResponse> ReplayTask(
        ReplayTaskGrpcRequest request,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        return await ExecuteMappedAsync(async () =>
        {
            var dto = new ReplayTaskRequestDto(
                request.AdditionalAttempts > 0 ? request.AdditionalAttempts : 1,
                EmptyToNull(request.AuditReason));
            var idemKey = GetMetadataValue(context, "idempotency-key");
            var canonicalBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(dto, WebJson));

            var (_, json, _) = await _coordinator.ExecuteIdempotentAsync(
                principal,
                $"GRPC:/v1/tasks/{request.TaskId}/replay",
                idemKey,
                canonicalBytes,
                async ct => (200, (object)await _coordinator.ReplayTaskAsync(principal, request.TaskId, dto, ct).ConfigureAwait(false)),
                context.CancellationToken).ConfigureAwait(false);

            var res = JsonSerializer.Deserialize<ReplayTaskResponseDto>(json, WebJson)!;
            return new ReplayTaskGrpcResponse
            {
                TaskId = res.TaskId,
                Replayed = res.Replayed,
                ResultingState = res.ResultingState,
                NewMaxAttempts = res.NewMaxAttempts,
                RejectionReason = res.RejectionReason ?? string.Empty,
            };
        }).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task WatchRunEvents(
        WatchRunEventsGrpcRequest request,
        IServerStreamWriter<RunEventGrpcMessage> responseStream,
        ServerCallContext context)
    {
        var principal = await AuthenticateAsync(context).ConfigureAwait(false);
        var ct = context.CancellationToken;
        var cursorSeq = Math.Max(0, request.AfterEventSeq);
        const int pageLimit = 200;

        // Subscribe to ref-counted Run signal BEFORE initial read and ALWAYS dispose on exit (WP09-08).
        using var subscription = Crawler.Abstractions.Identifiers.RunId.TryParse(request.RunId, out var watchRunId)
            ? _coordinator.EventHub.SubscribeRunEvents(watchRunId)
            : null;

        await ExecuteMappedAsync<bool>(async () =>
        {
            var (run, progress, initialPage) = await _coordinator
                .ReadRunEventsAuthorizedAsync(principal, request.RunId, cursorSeq, pageLimit, ct)
                .ConfigureAwait(false);

            if (initialPage.ResyncRequired)
            {
                await responseStream.WriteAsync(new RunEventGrpcMessage
                {
                    EventSeq = initialPage.LatestSeq,
                    RunId = run.RunId.Value,
                    EventType = "resync_required",
                    PayloadJson = JsonSerializer.Serialize(new
                    {
                        requestedCursor = cursorSeq,
                        earliestAvailableSeq = initialPage.EarliestAvailableSeq,
                        latestSeq = initialPage.LatestSeq,
                    }, WebJson),
                    OccurredAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    IsSnapshot = false,
                    ResyncRequired = true,
                }, ct).ConfigureAwait(false);
                cursorSeq = initialPage.LatestSeq;
            }

            // Send initial authoritative snapshot.
            await responseStream.WriteAsync(new RunEventGrpcMessage
            {
                EventSeq = initialPage.LatestSeq,
                RunId = run.RunId.Value,
                EventType = "snapshot",
                PayloadJson = JsonSerializer.Serialize(new
                {
                    runId = run.RunId.Value,
                    state = run.State.ToString(),
                    revision = run.Revision.Value,
                    succeeded = progress.Succeeded,
                    dead = progress.Dead,
                    ready = progress.Ready,
                }, WebJson),
                OccurredAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                IsSnapshot = true,
                ResyncRequired = false,
            }, ct).ConfigureAwait(false);

            var lastSeq = cursorSeq;
            var catchUp = initialPage;
            while (!ct.IsCancellationRequested && catchUp.Events.Count > 0)
            {
                foreach (var evt in catchUp.Events)
                {
                    await WriteGrpcEventAsync(responseStream, evt, ct).ConfigureAwait(false);
                    lastSeq = evt.EventSeq;
                }

                if (catchUp.Events.Count < pageLimit)
                {
                    break;
                }

                var (_, _, morePage) = await _coordinator
                    .ReadRunEventsAuthorizedAsync(principal, request.RunId, lastSeq, pageLimit, ct)
                    .ConfigureAwait(false);
                if (morePage.ResyncRequired)
                {
                    await responseStream.WriteAsync(new RunEventGrpcMessage
                    {
                        EventSeq = morePage.LatestSeq,
                        RunId = run.RunId.Value,
                        EventType = "resync_required",
                        PayloadJson = JsonSerializer.Serialize(new
                        {
                            requestedCursor = lastSeq,
                            earliestAvailableSeq = morePage.EarliestAvailableSeq,
                            latestSeq = morePage.LatestSeq,
                        }, WebJson),
                        OccurredAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                        IsSnapshot = false,
                        ResyncRequired = true,
                    }, ct).ConfigureAwait(false);
                    lastSeq = morePage.LatestSeq;
                    break;
                }

                catchUp = morePage;
            }

            if (request.StopWhenTerminal && RunStateMachine.IsTerminal(run.State))
            {
                return true;
            }

            while (!ct.IsCancellationRequested)
            {
                try
                {
                    if (subscription is not null)
                    {
                        _ = await ControlPlaneEventHub
                            .WaitForRunEventAsync(subscription, lastSeq, TimeSpan.FromMilliseconds(200), ct)
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(200), ct).ConfigureAwait(false);
                    }

                    RunView liveRun = run;
                    while (!ct.IsCancellationRequested)
                    {
                        var (fetchedRun, _, page) = await _coordinator
                            .ReadRunEventsAuthorizedAsync(principal, request.RunId, lastSeq, pageLimit, ct)
                            .ConfigureAwait(false);
                        liveRun = fetchedRun;

                        if (page.ResyncRequired)
                        {
                            await responseStream.WriteAsync(new RunEventGrpcMessage
                            {
                                EventSeq = page.LatestSeq,
                                RunId = liveRun.RunId.Value,
                                EventType = "resync_required",
                                PayloadJson = JsonSerializer.Serialize(new
                                {
                                    requestedCursor = lastSeq,
                                    earliestAvailableSeq = page.EarliestAvailableSeq,
                                    latestSeq = page.LatestSeq,
                                }, WebJson),
                                OccurredAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                                IsSnapshot = false,
                                ResyncRequired = true,
                            }, ct).ConfigureAwait(false);
                            lastSeq = page.LatestSeq;
                            break;
                        }

                        if (page.Events.Count == 0)
                        {
                            break;
                        }

                        foreach (var evt in page.Events)
                        {
                            await WriteGrpcEventAsync(responseStream, evt, ct).ConfigureAwait(false);
                            lastSeq = evt.EventSeq;
                        }

                        if (page.Events.Count < pageLimit)
                        {
                            break;
                        }
                    }

                    if (request.StopWhenTerminal && RunStateMachine.IsTerminal(liveRun.State))
                    {
                        break;
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
            }

            return true;
        }).ConfigureAwait(false);
    }

    private async ValueTask<TenantPrincipal> AuthenticateAsync(ServerCallContext context)
    {
        if (!_options.EnableAuthentication)
        {
            return LocalUnauthenticatedPrincipal;
        }

        var authHeader = GetMetadataValue(context, "authorization");
        var apiKey = GetMetadataValue(context, "x-api-key");
        var principal = await _authenticator
            .AuthenticateAsync(authHeader, apiKey, context.CancellationToken)
            .ConfigureAwait(false);

        return principal ?? throw new RpcException(new Status(StatusCode.Unauthenticated, "Missing or invalid authentication token."));
    }

    private static string? GetMetadataValue(ServerCallContext context, string key)
    {
        foreach (var entry in context.RequestHeaders)
        {
            if (string.Equals(entry.Key, key, StringComparison.OrdinalIgnoreCase) && !entry.IsBinary)
            {
                return entry.Value;
            }
        }

        return null;
    }

    private static async Task<T> ExecuteMappedAsync<T>(Func<ValueTask<T>> action)
    {
        try
        {
            return await action().ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (ControlPlaneException ex)
        {
            var code = ex.StatusCode switch
            {
                400 => StatusCode.InvalidArgument,
                401 => StatusCode.Unauthenticated,
                403 => StatusCode.PermissionDenied,
                404 => StatusCode.NotFound,
                409 => StatusCode.AlreadyExists,
                503 => StatusCode.Unavailable,
                _ => StatusCode.Internal,
            };
            throw new RpcException(new Status(code, SensitiveDataRedactor.SanitizeErrorSummary(ex.Message, 512)));
        }
        catch (JsonException jsonEx)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                SensitiveDataRedactor.SanitizeErrorSummary(jsonEx.Message, 512)));
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "Operation was cancelled."));
        }
#pragma warning disable CA1031
        catch (Exception ex)
        {
            throw new RpcException(new Status(StatusCode.Internal, SensitiveDataRedactor.SanitizeExceptionSummary(ex, 256)));
        }
#pragma warning restore CA1031
    }

    private static Task WriteGrpcEventAsync(
        IServerStreamWriter<RunEventGrpcMessage> stream,
        RunEventRecord evt,
        CancellationToken ct) =>
        stream.WriteAsync(new RunEventGrpcMessage
        {
            EventSeq = evt.EventSeq,
            RunId = evt.RunId.Value,
            EventType = evt.EventType,
            PayloadJson = evt.PayloadJson,
            OccurredAtUtc = evt.OccurredAtUtc.ToString("O", CultureInfo.InvariantCulture),
            IsSnapshot = false,
            ResyncRequired = false,
        }, ct);

    private static InvokeOperationGrpcResponse ToGrpcInvocation(InvocationResponseDto dto, int httpStatus) => new()
    {
        InvocationId = dto.InvocationId,
        RunId = dto.RunId,
        TaskId = dto.TaskId,
        TenantId = dto.TenantId,
        SpiderId = dto.SpiderId,
        SpiderVersion = dto.SpiderVersion,
        OperationName = dto.OperationName,
        BusinessKey = dto.BusinessKey ?? string.Empty,
        RunState = dto.RunState,
        TaskState = dto.TaskState,
        Completed = dto.Completed,
        HttpStatusCode = httpStatus,
        ResultJson = dto.Result.HasValue ? dto.Result.Value.GetRawText() : string.Empty,
        ResultRefUrl = dto.ResultRef?.Url ?? string.Empty,
        InlineTruncated = dto.InlineTruncated,
        ErrorCategory = dto.ErrorCategory ?? string.Empty,
        ErrorSummary = dto.ErrorSummary ?? string.Empty,
        AttemptCount = dto.AttemptCount,
        CreatedAtUtc = dto.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
        CompletedAtUtc = dto.CompletedAtUtc?.ToString("O", CultureInfo.InvariantCulture) ?? string.Empty,
        ResultRefId = dto.ResultRef?.ResultId ?? string.Empty,
        ResultRefSchema = dto.ResultRef?.SchemaRef ?? string.Empty,
        ResultRefBytes = dto.ResultRef?.PayloadBytes ?? 0,
        ResultRefSha256 = dto.ResultRef?.ContentSha256 ?? string.Empty,
    };

    private static ControlOperationGrpcResponse ToGrpcOperation(ControlOperationResponseDto op) => new()
    {
        OperationId = op.OperationId,
        TenantId = op.TenantId,
        Kind = op.Kind,
        TargetId = op.TargetId,
        State = op.State,
        AppliedRevision = op.AppliedRevision ?? 0,
        Summary = op.Summary ?? string.Empty,
    };

    private static SubmitTaskItemDto ToSubmitTaskDto(TaskItemGrpcInput t) => new(
        TaskKind: EmptyToNull(t.TaskKind),
        OperationName: EmptyToNull(t.OperationName),
        HandlerName: EmptyToNull(t.HandlerName),
        Input: ParseOptionalJsonElement(t.InputJson),
        Url: EmptyToNull(t.Url),
        Method: EmptyToNull(t.Method),
        BusinessKey: EmptyToNull(t.BusinessKey),
        SourceId: EmptyToNull(t.SourceId),
        Priority: EmptyToNull(t.Priority),
        DedupPolicy: EmptyToNull(t.DedupPolicy),
        MaxAttempts: t.MaxAttempts > 0 ? t.MaxAttempts : null);

    private static JsonElement? ParseOptionalJsonElement(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        using var doc = JsonDocument.Parse(raw);
        return doc.RootElement.Clone();
    }

    private static string? EmptyToNull(string? s) => string.IsNullOrWhiteSpace(s) ? null : s.Trim();
}
