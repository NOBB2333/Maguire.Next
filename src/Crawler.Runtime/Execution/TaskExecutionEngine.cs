using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading.Channels;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Abstractions.StateMachines;
using Crawler.Runtime.Observability;

namespace Crawler.Runtime.Execution;

/// <summary>
/// Parameters describing an executable vertical-slice Run on <see cref="TaskExecutionEngine"/>.
/// </summary>
public sealed record RunExecutionRequest(
    RunId RunId,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string SpiderVersionHash,
    PolicyRevision PolicyRevision = default,
    long MaxBufferedBytes = 1024 * 1024,
    int MaxTaskConcurrency = 4,
    int MaxQueuedTasks = 4096,
    string? TaskClass = null,
    int MaxStagedFrontierTasks = 65536);

/// <summary>
/// Per-task execution record returned as part of <see cref="RunExecutionSummary"/>.
/// </summary>
public sealed record ExecutedTaskRecord(
    GlobalTaskId TaskId,
    AttemptEpoch Attempt,
    TaskSpec Spec,
    TaskExecutionOutcome Outcome);

/// <summary>
/// Authoritative summary produced when a vertical-slice Run reaches terminal state.
/// </summary>
public sealed record RunExecutionSummary(
    RunId RunId,
    RunState FinalState,
    int TotalTasksExecuted,
    int SucceededTasks,
    int FailedTasks,
    int CancelledTasks,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    TimeSpan WallDuration,
    IReadOnlyList<ExecutedTaskRecord> Tasks);

/// <summary>
/// Unified Crawler V7 task execution engine executing imperative <see cref="TaskKind.Operation"/>,
/// declarative <see cref="TaskKind.HandlerRequest"/>, <see cref="TaskKind.OfflineCompute"/>,
/// and <see cref="TaskKind.AssetDownload"/> tasks on one engine (Design 01 §3, Design 03 §1, Design 04 §2).
/// Emits passive <c>Run</c> and <c>TaskAttempt</c> observation boundaries and routes all effects through <see cref="PipelineProcessor"/>.
/// </summary>
public sealed class TaskExecutionEngine
{
    private readonly ISpiderTaskDispatcher _dispatcher;
    private readonly IRequestExecutor _requestExecutor;
    private readonly PipelineProcessor _pipelineProcessor;
    private readonly ExecutionObserverDispatcher _observer;
    private readonly TimeProvider _timeProvider;
    private long _nextLocalTaskId;

    /// <summary>
    /// Initializes a <see cref="TaskExecutionEngine"/>.
    /// </summary>
    public TaskExecutionEngine(
        ISpiderTaskDispatcher dispatcher,
        IRequestExecutor requestExecutor,
        PipelineProcessor pipelineProcessor,
        ExecutionObserverDispatcher observer,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(requestExecutor);
        ArgumentNullException.ThrowIfNull(pipelineProcessor);
        ArgumentNullException.ThrowIfNull(observer);

        _dispatcher = dispatcher;
        _requestExecutor = requestExecutor;
        _pipelineProcessor = pipelineProcessor;
        _observer = observer;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Executes a single leased Task Attempt, emitting fixed <c>TaskAttempt</c> observation boundaries
    /// and routing resulting effects (including empty effects) through <see cref="PipelineProcessor"/>.
    /// </summary>
    public ValueTask<TaskExecutionOutcome> ExecuteTaskAttemptAsync(
        TaskDispatchContext context,
        bool waitForPipelineDelivery = true,
        IChildTaskSink? runScopedChildSink = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        using var permitScope = HttpPermitGuard.PushAttemptScope();
        return ExecuteTaskAttemptCoreAsync(context, waitForPipelineDelivery, runScopedChildSink, ct);
    }

    /// <summary>
    /// Executes a complete bounded vertical-slice Run covering initial seed tasks AND dynamically spawned child tasks
    /// until all discovered tasks reach terminal outcomes, emitting fixed <c>Run</c> and <c>TaskAttempt</c> boundaries.
    /// Decouples L1 worker queue (<c>MaxQueuedTasks</c>) from bounded run frontier staging (<c>MaxStagedFrontierTasks</c>)
    /// via a dedicated feeder loop so neither large initial seeds nor multi-worker fan-out can self-deadlock (WP04B-02).
    /// </summary>
    public async ValueTask<RunExecutionSummary> ExecuteRunAsync(
        RunExecutionRequest request,
        IReadOnlyList<TaskSpec> initialTasks,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(initialTasks);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.MaxTaskConcurrency);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.MaxQueuedTasks);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.MaxStagedFrontierTasks);

        var runScope = _observer.StartRun(
            request.RunId,
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersionHash,
            request.PolicyRevision,
            stage: "run");

        var startedAtUtc = runScope.StartedAtUtc;
        var executedRecords = new ConcurrentBag<ExecutedTaskRecord>();

        var readyChannel = Channel.CreateBounded<PendingRunTask>(new BoundedChannelOptions(request.MaxQueuedTasks)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = true,
        });

        var maxFrontier = Math.Max(request.MaxStagedFrontierTasks, Math.Max(request.MaxQueuedTasks, initialTasks.Count + 1));
        var frontier = new BoundedRunFrontier(maxFrontier);

        // Hold a +1 producer sentinel until initial seeding finishes so the Run cannot terminate prematurely while seeding!
        var inFlightOrPending = 1;
        using var runCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var runToken = runCts.Token;

        void DecrementRemaining()
        {
            if (Interlocked.Decrement(ref inFlightOrPending) == 0)
            {
                frontier.Complete();
            }
        }

        var childSink = new StagedFrontierChildTaskSink(
            frontier,
            () => new GlobalTaskId(Interlocked.Increment(ref _nextLocalTaskId)),
            () => Interlocked.Increment(ref inFlightOrPending),
            DecrementRemaining,
            request.SpiderId,
            request.SpiderVersionHash);

        // Dedicated feeder moves staged tasks from the run frontier into the bounded L1 readyChannel.
        // Because PipelineProcessor enqueues into frontier (non-blocking) and ONLY feeder writes to readyChannel,
        // the 2-hop Worker -> Pipeline -> readyChannel -> Worker cycle is eliminated (WP04B-02)!
        var feederTask = Task.Run(async () =>
        {
            try
            {
                await foreach (var staged in frontier.ReadAllAsync(runToken).ConfigureAwait(false))
                {
                    await readyChannel.Writer.WriteAsync(staged, runToken).ConfigureAwait(false);
                }

                readyChannel.Writer.TryComplete();
            }
            catch (Exception ex)
            {
                readyChannel.Writer.TryComplete(ex);
                throw;
            }
        }, CancellationToken.None);

        // Start workers BEFORE seeding initialTasks so initialTasks.Count > MaxQueuedTasks drains immediately without deadlocking!
        var workerTasks = new Task[request.MaxTaskConcurrency];
        for (var w = 0; w < workerTasks.Length; w++)
        {
            workerTasks[w] = Task.Run(async () =>
            {
                await foreach (var pending in readyChannel.Reader.ReadAllAsync(runToken).ConfigureAwait(false))
                {
                    try
                    {
                        var dispatchCtx = new TaskDispatchContext(
                            RunId: request.RunId,
                            TaskId: pending.TaskId,
                            Attempt: AttemptEpoch.Initial,
                            TenantId: request.TenantId,
                            SolutionId: request.SolutionId,
                            SpiderId: pending.Spec.SpiderId ?? request.SpiderId,
                            SpiderVersionHash: string.IsNullOrWhiteSpace(pending.Spec.SpiderVersionHash)
                                ? request.SpiderVersionHash
                                : pending.Spec.SpiderVersionHash,
                            TaskSpec: pending.Spec,
                            PolicyRevision: request.PolicyRevision,
                            MaxBufferedBytes: request.MaxBufferedBytes,
                            TraceId: runScope.TraceId,
                            TaskClass: request.TaskClass);

                        var outcome = await ExecuteTaskAttemptAsync(
                            dispatchCtx,
                            waitForPipelineDelivery: true,
                            runScopedChildSink: childSink,
                            ct: runToken).ConfigureAwait(false);

                        executedRecords.Add(new ExecutedTaskRecord(pending.TaskId, AttemptEpoch.Initial, pending.Spec, outcome));
                    }
                    finally
                    {
                        DecrementRemaining();
                    }
                }
            }, CancellationToken.None);
        }

        try
        {
            // Seed initialTasks while feeder and workers are already active!
            try
            {
                for (var i = 0; i < initialTasks.Count; i++)
                {
                    runToken.ThrowIfCancellationRequested();
                    var bound = EnsureBound(initialTasks[i], request.SpiderId, request.SpiderVersionHash);
                    var taskId = new GlobalTaskId(Interlocked.Increment(ref _nextLocalTaskId));
                    Interlocked.Increment(ref inFlightOrPending);
                    var staged = false;
                    try
                    {
                        await frontier.EnqueueAsync(new PendingRunTask(taskId, bound), runToken).ConfigureAwait(false);
                        staged = true;
                    }
                    finally
                    {
                        if (!staged)
                        {
                            DecrementRemaining();
                        }
                    }
                }
            }
            finally
            {
                // Release the +1 initial-seeding producer sentinel.
                DecrementRemaining();
            }

            var allTasks = new Task[workerTasks.Length + 1];
            Array.Copy(workerTasks, allTasks, workerTasks.Length);
            allTasks[^1] = feederTask;

            await Task.WhenAll(allTasks).ConfigureAwait(false);

            var snapshotList = executedRecords.ToArray();
            var succeeded = 0;
            var failed = 0;
            var cancelled = 0;
            for (var i = 0; i < snapshotList.Length; i++)
            {
                switch (snapshotList[i].Outcome.OutcomeKind)
                {
                    case TaskOutcomeKind.Succeeded:
                        succeeded++;
                        break;
                    case TaskOutcomeKind.Cancelled:
                        cancelled++;
                        break;
                    default:
                        failed++;
                        break;
                }
            }

            RunState finalState;
            var runErrorCategory = ErrorCategory.None;
            string? runErrorSummary = null;

            if (cancelled > 0 && succeeded == 0 && failed == 0)
            {
                finalState = RunState.Cancelled;
                runErrorCategory = ErrorCategory.Cancelled;
            }
            else if (failed > 0 && succeeded == 0)
            {
                finalState = RunState.Failed;
                runErrorCategory = snapshotList.FirstOrDefault(static t => t.Outcome.ErrorCategory != ErrorCategory.None)?.Outcome.ErrorCategory
                    ?? ErrorCategory.PluginFault;
                runErrorSummary = snapshotList.FirstOrDefault(static t => !string.IsNullOrWhiteSpace(t.Outcome.ErrorMessage))?.Outcome.ErrorMessage;
            }
            else if (failed > 0 || cancelled > 0)
            {
                finalState = RunState.CompletedWithErrors;
            }
            else
            {
                finalState = RunState.Succeeded;
            }

            var completedAtUtc = _timeProvider.GetUtcNow();
            var wallDuration = completedAtUtc - startedAtUtc;
            if (wallDuration < TimeSpan.Zero)
            {
                wallDuration = TimeSpan.Zero;
            }

            _observer.Complete(
                in runScope,
                outcome: finalState.ToString().ToLowerInvariant(),
                waitReason: WaitReason.None,
                errorCategory: runErrorCategory,
                sanitizedErrorSummary: runErrorSummary,
                effectivePolicyRevision: request.PolicyRevision);

            return new RunExecutionSummary(
                request.RunId,
                finalState,
                snapshotList.Length,
                succeeded,
                failed,
                cancelled,
                startedAtUtc,
                completedAtUtc,
                wallDuration,
                snapshotList);
        }
        catch (OperationCanceledException ex)
        {
            await runCts.CancelAsync().ConfigureAwait(false);
            frontier.Complete();
            readyChannel.Writer.TryComplete();
            await ObserveBackgroundTasksQuietlyAsync(workerTasks, feederTask).ConfigureAwait(false);

            _observer.Complete(
                in runScope,
                outcome: "cancelled",
                waitReason: WaitReason.None,
                errorCategory: ErrorCategory.Cancelled,
                sanitizedErrorSummary: SensitiveDataRedactor.SanitizeExceptionSummary(ex),
                effectivePolicyRevision: request.PolicyRevision);
            throw;
        }
        catch (Exception ex)
        {
            await runCts.CancelAsync().ConfigureAwait(false);
            frontier.Complete();
            readyChannel.Writer.TryComplete();
            await ObserveBackgroundTasksQuietlyAsync(workerTasks, feederTask).ConfigureAwait(false);

            _observer.Complete(
                in runScope,
                outcome: "failed",
                waitReason: WaitReason.None,
                errorCategory: ClassifyTaskException(ex, ct).Category,
                sanitizedErrorSummary: SensitiveDataRedactor.SanitizeExceptionSummary(ex),
                effectivePolicyRevision: request.PolicyRevision);
            throw;
        }
    }

    private static async Task ObserveBackgroundTasksQuietlyAsync(Task[] workerTasks, Task feederTask)
    {
        var all = new Task[workerTasks.Length + 1];
        Array.Copy(workerTasks, all, workerTasks.Length);
        all[^1] = feederTask;

        try
        {
            await Task.WhenAll(all).ConfigureAwait(false);
        }
        catch
        {
            // Fault/cancellation already propagated by the primary catch block.
        }
    }

    private async ValueTask<TaskExecutionOutcome> ExecuteTaskAttemptCoreAsync(
        TaskDispatchContext context,
        bool waitForPipelineDelivery,
        IChildTaskSink? runScopedChildSink,
        CancellationToken ct)
    {
        var taskKind = context.TaskSpec.TaskKind;
        var stage = taskKind switch
        {
            TaskKind.Operation => "operation",
            TaskKind.HandlerRequest => "handler",
            TaskKind.OfflineCompute => "offline_compute",
            TaskKind.AssetDownload => "asset_download",
            _ => "task_attempt",
        };
        var sourceClass = taskKind switch
        {
            TaskKind.OfflineCompute => "offline",
            TaskKind.AssetDownload => "asset",
            _ => "http",
        };

        var attemptScope = _observer.StartTaskAttempt(context, stage: stage, sourceClass: sourceClass);

        try
        {
            ct.ThrowIfCancellationRequested();

            TaskExecutionOutcome outcome;
            switch (taskKind)
            {
                case TaskKind.Operation:
                    outcome = await _dispatcher.DispatchOperationAsync(context, _requestExecutor, ct).ConfigureAwait(false);
                    break;

                case TaskKind.HandlerRequest:
                    outcome = await ExecuteHandlerRequestTaskAsync(context, attemptScope.TraceId, ct).ConfigureAwait(false);
                    break;

                case TaskKind.OfflineCompute:
                    outcome = await _dispatcher.DispatchOperationAsync(
                        context,
                        RejectingNetworkRequestExecutor.Instance,
                        ct).ConfigureAwait(false);
                    break;

                case TaskKind.AssetDownload:
                    outcome = await ExecuteAssetDownloadTaskAsync(context, attemptScope.TraceId, ct).ConfigureAwait(false);
                    break;

                default:
                    throw new ArgumentOutOfRangeException(nameof(context), taskKind, "Unsupported TaskKind.");
            }

            if (outcome.OutcomeKind == TaskOutcomeKind.Succeeded)
            {
                await _pipelineProcessor.EnqueueAsync(
                    context.RunId,
                    context.TaskId,
                    context.Attempt,
                    outcome.Effects,
                    waitForDelivery: waitForPipelineDelivery,
                    runScopedChildSink: runScopedChildSink,
                    ct: ct).ConfigureAwait(false);
            }

            var obsOutcome = outcome.OutcomeKind switch
            {
                TaskOutcomeKind.Succeeded => "succeeded",
                TaskOutcomeKind.Cancelled => "cancelled",
                TaskOutcomeKind.RetryableFailure => "retryable_failure",
                TaskOutcomeKind.Deferred => "deferred",
                TaskOutcomeKind.LeaseLost => "lease_lost",
                _ => "failed",
            };

            _observer.Complete(
                in attemptScope,
                outcome: obsOutcome,
                waitReason: WaitReason.None,
                errorCategory: outcome.ErrorCategory,
                sanitizedErrorSummary: outcome.ErrorMessage,
                effectivePolicyRevision: context.PolicyRevision);

            return outcome;
        }
        catch (Exception ex)
        {
            var (category, waitReason, retryAfter) = ClassifyTaskException(ex, ct);
            var sanitized = SensitiveDataRedactor.SanitizeExceptionSummary(ex);

            var outcome = category switch
            {
                ErrorCategory.Cancelled => new TaskExecutionOutcome(
                    TaskOutcomeKind.Cancelled,
                    CrawlEffects.Empty,
                    ErrorCategory.Cancelled,
                    sanitized),
                ErrorCategory.TransientNetwork or ErrorCategory.RateLimited429 or ErrorCategory.ServerError5xx or ErrorCategory.Timeout or ErrorCategory.ResourceExhausted =>
                    TaskExecutionOutcome.RetryableFailure(category, sanitized, retryAfter),
                _ => TaskExecutionOutcome.PermanentFailure(category, sanitized),
            };

            _observer.Complete(
                in attemptScope,
                outcome: category == ErrorCategory.Cancelled ? "cancelled" : "failed",
                waitReason: waitReason,
                errorCategory: category,
                sanitizedErrorSummary: sanitized,
                effectivePolicyRevision: context.PolicyRevision);

            return outcome;
        }
    }

    private async ValueTask<TaskExecutionOutcome> ExecuteHandlerRequestTaskAsync(
        TaskDispatchContext context,
        string? traceId,
        CancellationToken ct)
    {
        var requestSpec = context.TaskSpec.Request
            ?? throw new InvalidOperationException("HandlerRequest task requires a non-null RequestSpec.");

        var reqContext = new RequestExecutionContext(
            RunId: context.RunId,
            TaskId: context.TaskId,
            Attempt: context.Attempt,
            TenantId: context.TenantId,
            SolutionId: context.SolutionId,
            SpiderId: context.SpiderId,
            SpiderVersion: context.SpiderVersionHash,
            PolicyRevision: context.PolicyRevision,
            SessionId: context.TaskSpec.SessionId ?? requestSpec.SessionId,
            MaxBufferedBytes: context.MaxBufferedBytes,
            TraceId: traceId ?? context.TraceId,
            TaskClass: context.TaskClass);

        await using var response = await _requestExecutor.ExecuteAsync(requestSpec, reqContext, ct).ConfigureAwait(false);
        return await _dispatcher.DispatchHandlerAsync(context, response, _requestExecutor, ct).ConfigureAwait(false);
    }

    private async ValueTask<TaskExecutionOutcome> ExecuteAssetDownloadTaskAsync(
        TaskDispatchContext context,
        string? traceId,
        CancellationToken ct)
    {
        var requestSpec = context.TaskSpec.Request
            ?? throw new InvalidOperationException("AssetDownload task requires a non-null RequestSpec.");

        var reqContext = new RequestExecutionContext(
            RunId: context.RunId,
            TaskId: context.TaskId,
            Attempt: context.Attempt,
            TenantId: context.TenantId,
            SolutionId: context.SolutionId,
            SpiderId: context.SpiderId,
            SpiderVersion: context.SpiderVersionHash,
            PolicyRevision: context.PolicyRevision,
            SessionId: context.TaskSpec.SessionId ?? requestSpec.SessionId,
            MaxBufferedBytes: context.MaxBufferedBytes,
            TraceId: traceId ?? context.TraceId,
            TaskClass: context.TaskClass);

        await using var response = await _requestExecutor.ExecuteAsync(requestSpec, reqContext, ct).ConfigureAwait(false);

        // WP04B-11: Never classify HTTP 4xx/5xx asset downloads as Succeeded!
        if (!response.IsSuccessStatusCode)
        {
            var statusCode = response.StatusCode;
            var category = ClassifyHttpStatusCode(statusCode);
            var sanitizedUri = SensitiveDataRedactor.RedactUri(response.FinalUri);
            var summary = string.Create(
                CultureInfo.InvariantCulture,
                $"Asset download failed with HTTP {statusCode} ({category}) for '{sanitizedUri}'.");

            if (category is ErrorCategory.RateLimited429 or ErrorCategory.ServerError5xx or ErrorCategory.Timeout)
            {
                var retryAfter = FixedRequestExecutor.TryParseRetryAfterHeader(
                    response.Metadata.TryGetHeader("Retry-After"),
                    _timeProvider.GetUtcNow());
                return TaskExecutionOutcome.RetryableFailure(category, summary, retryAfter);
            }

            return TaskExecutionOutcome.PermanentFailure(category, summary);
        }

        long totalBytes;
        string shaHex;

        switch (response.Body)
        {
            case StoredResponseBody stored:
                // WP04B-11: Use authoritative committed AssetReference digest directly instead of hashing empty bytes.
                totalBytes = stored.AssetReference.ByteLength;
                shaHex = stored.AssetReference.Sha256Hex;
                break;

            case BufferedResponseBody buffered:
                totalBytes = buffered.Length;
                shaHex = Convert.ToHexStringLower(SHA256.HashData(buffered.Payload.Span));
                break;

            case StreamingResponseBody streaming:
                using (var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
                {
                    var buffer = ArrayPool<byte>.Shared.Rent(16384);
                    totalBytes = 0;
                    try
                    {
                        while (true)
                        {
                            var read = await streaming.Stream.ReadAsync(buffer.AsMemory(0, buffer.Length), ct).ConfigureAwait(false);
                            if (read == 0)
                            {
                                break;
                            }

                            hasher.AppendData(buffer, 0, read);
                            totalBytes += read;
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(buffer);
                    }

                    shaHex = Convert.ToHexStringLower(hasher.GetHashAndReset());
                }

                break;

            default:
                totalBytes = 0;
                shaHex = Convert.ToHexStringLower(SHA256.HashData(ReadOnlySpan<byte>.Empty));
                break;
        }

        var payload = JsonSerializer.SerializeToUtf8Bytes(new
        {
            uri = SensitiveDataRedactor.RedactUri(response.FinalUri),
            statusCode = response.StatusCode,
            byteLength = totalBytes,
            sha256 = shaHex,
        });

        var result = new ResultEmission(
            resultKey: $"{context.TaskId}:asset",
            schemaName: "crawler.asset.download",
            schemaVersion: 1,
            payloadUtf8: payload,
            businessKey: context.TaskSpec.BusinessKey,
            contentHash: shaHex);

        return TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [result]));
    }

    private static ErrorCategory ClassifyHttpStatusCode(int statusCode) => statusCode switch
    {
        >= 200 and <= 399 => ErrorCategory.None,
        401 or 403 => ErrorCategory.Unauthorized,
        408 => ErrorCategory.Timeout,
        429 => ErrorCategory.RateLimited429,
        >= 400 and <= 499 => ErrorCategory.PermanentClient4xx,
        >= 500 and <= 599 => ErrorCategory.ServerError5xx,
        _ => ErrorCategory.TransientNetwork,
    };

    private static TaskSpec EnsureBound(TaskSpec spec, SpiderId fallbackSpider, string fallbackVersion)
    {
        if (spec.SpiderId is { IsValid: true } && !string.IsNullOrWhiteSpace(spec.SpiderVersionHash))
        {
            return spec;
        }

        return spec.WithBinding(
            spec.SpiderId is { IsValid: true } s ? s : fallbackSpider,
            string.IsNullOrWhiteSpace(spec.SpiderVersionHash) ? fallbackVersion : spec.SpiderVersionHash);
    }

    private static (ErrorCategory Category, WaitReason WaitReason, TimeSpan? RetryAfter) ClassifyTaskException(
        Exception ex,
        CancellationToken ct)
    {
        if (ex is OperationCanceledException && ct.IsCancellationRequested)
        {
            return (ErrorCategory.Cancelled, WaitReason.None, null);
        }

        if (ex is ResourceAdmissionException admissionEx)
        {
            return (admissionEx.Category, admissionEx.PrimaryWaitReason, null);
        }

        if (ex is IClassifiedCrawlerException classified)
        {
            return (classified.Category, WaitReason.None, classified.RetryAfter);
        }

        if (ex is JsonException)
        {
            return (ErrorCategory.ParseSchemaError, WaitReason.None, null);
        }

        if (ex is TimeoutException)
        {
            return (ErrorCategory.Timeout, WaitReason.None, null);
        }

        if (ex is UnauthorizedAccessException)
        {
            return (ErrorCategory.Unauthorized, WaitReason.None, null);
        }

        return (ErrorCategory.PluginFault, WaitReason.None, null);
    }

    private readonly record struct PendingRunTask(GlobalTaskId TaskId, TaskSpec Spec);

    /// <summary>
    /// Bounded in-memory run staging frontier decoupling Pipeline child-task commits from the bounded L1 worker queue.
    /// </summary>
    private sealed class BoundedRunFrontier
    {
        private readonly Channel<PendingRunTask> _channel;
        private readonly int _capacity;

        public BoundedRunFrontier(int capacity)
        {
            _capacity = capacity;
            _channel = Channel.CreateBounded<PendingRunTask>(new BoundedChannelOptions(capacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = false,
            });
        }

        public ValueTask EnqueueAsync(PendingRunTask task, CancellationToken ct) =>
            _channel.Writer.WriteAsync(task, ct);

        public bool TryStageNonBlocking(PendingRunTask task) =>
            _channel.Writer.TryWrite(task);

        public int Capacity => _capacity;

        public IAsyncEnumerable<PendingRunTask> ReadAllAsync(CancellationToken ct) =>
            _channel.Reader.ReadAllAsync(ct);

        public void Complete() => _channel.Writer.TryComplete();
    }

    private sealed class StagedFrontierChildTaskSink(
        BoundedRunFrontier frontier,
        Func<GlobalTaskId> allocateId,
        Action incrementPending,
        Action decrementPending,
        SpiderId defaultSpiderId,
        string defaultVersionHash) : IChildTaskSink
    {
        public ValueTask EnqueueChildTasksAsync(
            RunId runId,
            GlobalTaskId parentTaskId,
            IReadOnlyList<TaskSpec> childTasks,
            CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();

            for (var i = 0; i < childTasks.Count; i++)
            {
                var child = childTasks[i];
                var bound = EnsureBound(child, defaultSpiderId, defaultVersionHash);
                var childId = allocateId();
                var item = new PendingRunTask(childId, bound);

                incrementPending();
                if (!frontier.TryStageNonBlocking(item))
                {
                    decrementPending();
                    throw new InvalidOperationException(
                        $"In-memory run frontier staging capacity ({frontier.Capacity}) exceeded; configure a larger MaxStagedFrontierTasks or use durable L2 Frontier.");
                }
            }

            return ValueTask.CompletedTask;
        }
    }
}
