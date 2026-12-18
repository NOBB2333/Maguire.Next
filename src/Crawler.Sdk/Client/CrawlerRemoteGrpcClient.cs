using System.Runtime.CompilerServices;
using Grpc.Core;
using Grpc.Net.Client;

namespace Crawler.Sdk.Client;

/// <summary>
/// Typed HTTP/2 gRPC remote client for <c>crawler.v1.CrawlerControlService</c> using <see cref="GrpcChannel"/>
/// and exact proto3 binary encoding (<see cref="CrawlerGrpcWireCodec"/>) (TECHNICAL-SPEC.md §13.1, Design 09).
/// </summary>
public sealed class CrawlerRemoteGrpcClient : IDisposable
{
    private const string ServiceName = "crawler.v1.CrawlerControlService";

    private static readonly Marshaller<byte[]> RawBytesMarshaller = Marshallers.Create(
        static bytes => bytes,
        static bytes => bytes);

    private static readonly Method<byte[], byte[]> GetCapabilitiesMethod = CreateUnary("GetCapabilities");
    private static readonly Method<byte[], byte[]> ListSpidersMethod = CreateUnary("ListSpiders");
    private static readonly Method<byte[], byte[]> InvokeOperationMethod = CreateUnary("InvokeOperation");
    private static readonly Method<byte[], byte[]> GetInvocationMethod = CreateUnary("GetInvocation");
    private static readonly Method<byte[], byte[]> CreateRunMethod = CreateUnary("CreateRun");
    private static readonly Method<byte[], byte[]> SubmitTasksMethod = CreateUnary("SubmitTasks");
    private static readonly Method<byte[], byte[]> GetRunProgressMethod = CreateUnary("GetRunProgress");
    private static readonly Method<byte[], byte[]> PauseRunMethod = CreateUnary("PauseRun");
    private static readonly Method<byte[], byte[]> ResumeRunMethod = CreateUnary("ResumeRun");
    private static readonly Method<byte[], byte[]> CancelRunMethod = CreateUnary("CancelRun");
    private static readonly Method<byte[], byte[]> GetTaskAttemptsMethod = CreateUnary("GetTaskAttempts");
    private static readonly Method<byte[], byte[]> ReplayTaskMethod = CreateUnary("ReplayTask");
    private static readonly Method<byte[], byte[]> WatchRunEventsMethod = new(
        MethodType.ServerStreaming,
        ServiceName,
        "WatchRunEvents",
        RawBytesMarshaller,
        RawBytesMarshaller);

    private readonly GrpcChannel _channel;
    private readonly CallInvoker _invoker;
    private readonly bool _ownsChannel;
    private readonly string? _bearerToken;

    /// <summary>Initializes a <see cref="CrawlerRemoteGrpcClient"/> owning a new <see cref="GrpcChannel"/>.</summary>
    public CrawlerRemoteGrpcClient(Uri grpcAddress, string? bearerToken = null, GrpcChannelOptions? channelOptions = null)
    {
        ArgumentNullException.ThrowIfNull(grpcAddress);
        var opts = channelOptions ?? new GrpcChannelOptions();
        _channel = GrpcChannel.ForAddress(grpcAddress, opts);
        _invoker = _channel.CreateCallInvoker();
        _ownsChannel = true;
        _bearerToken = bearerToken;
    }

    /// <summary>Initializes a <see cref="CrawlerRemoteGrpcClient"/> over an existing <see cref="GrpcChannel"/>.</summary>
    public CrawlerRemoteGrpcClient(GrpcChannel channel, string? bearerToken = null)
    {
        ArgumentNullException.ThrowIfNull(channel);
        _channel = channel;
        _invoker = channel.CreateCallInvoker();
        _ownsChannel = false;
        _bearerToken = bearerToken;
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/GetCapabilities</c>.</summary>
    public async ValueTask<RemoteCapabilities> GetCapabilitiesAsync(CancellationToken ct = default)
    {
        var respBytes = await UnaryAsync(GetCapabilitiesMethod, CrawlerGrpcWireCodec.EncodeEmpty(), null, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeCapabilities(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/ListSpiders</c>.</summary>
    public async ValueTask<IReadOnlyList<RemoteSpiderSummary>> ListSpidersAsync(CancellationToken ct = default)
    {
        var respBytes = await UnaryAsync(ListSpidersMethod, CrawlerGrpcWireCodec.EncodeEmpty(), null, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeListSpiders(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/InvokeOperation</c>.</summary>
    public async ValueTask<RemoteInvocationResponse> InvokeOperationAsync(
        string spiderId,
        string operationName,
        RemoteInvokeRequest? request = null,
        CancellationToken ct = default)
    {
        var req = request ?? new RemoteInvokeRequest();
        var payload = CrawlerGrpcWireCodec.EncodeInvokeRequest(spiderId, operationName, req);
        var respBytes = await UnaryAsync(InvokeOperationMethod, payload, req.IdempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeInvokeResponse(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/GetInvocation</c>.</summary>
    public async ValueTask<RemoteInvocationResponse> GetInvocationAsync(string invocationId, CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeGetInvocationRequest(invocationId);
        var respBytes = await UnaryAsync(GetInvocationMethod, payload, null, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeInvokeResponse(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/CreateRun</c>.</summary>
    public async ValueTask<RemoteRunView> CreateRunAsync(RemoteCreateRunRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var payload = CrawlerGrpcWireCodec.EncodeCreateRunRequest(request);
        var respBytes = await UnaryAsync(CreateRunMethod, payload, request.IdempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeRunView(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/SubmitTasks</c>.</summary>
    public async ValueTask<RemoteSubmitTasksResponse> SubmitTasksAsync(
        string runId,
        IReadOnlyList<RemoteTaskInput>? tasks,
        bool seal = false,
        string? producerId = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeSubmitTasksRequest(runId, tasks, seal, producerId, idempotencyKey);
        var respBytes = await UnaryAsync(SubmitTasksMethod, payload, idempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeSubmitTasksResponse(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/GetRunProgress</c>.</summary>
    public async ValueTask<RemoteRunProgress> GetRunProgressAsync(string runId, CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeRunIdRequest(runId);
        var respBytes = await UnaryAsync(GetRunProgressMethod, payload, null, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeRunProgress(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/PauseRun</c>.</summary>
    public async ValueTask<RemoteControlOperation> PauseRunAsync(
        string runId,
        string mode = "GracefulDrain",
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodePauseRunRequest(runId, mode, expectedRevision);
        var respBytes = await UnaryAsync(PauseRunMethod, payload, idempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeControlOperation(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/ResumeRun</c>.</summary>
    public async ValueTask<RemoteControlOperation> ResumeRunAsync(
        string runId,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeRevisionRunRequest(runId, expectedRevision);
        var respBytes = await UnaryAsync(ResumeRunMethod, payload, idempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeControlOperation(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/CancelRun</c>.</summary>
    public async ValueTask<RemoteControlOperation> CancelRunAsync(
        string runId,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeRevisionRunRequest(runId, expectedRevision);
        var respBytes = await UnaryAsync(CancelRunMethod, payload, idempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeControlOperation(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/GetTaskAttempts</c>.</summary>
    public async ValueTask<IReadOnlyList<RemoteTaskAttemptView>> GetTaskAttemptsAsync(string taskId, CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeTaskIdRequest(taskId);
        var respBytes = await UnaryAsync(GetTaskAttemptsMethod, payload, null, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeTaskAttempts(respBytes);
    }

    /// <summary>Invokes <c>crawler.v1.CrawlerControlService/ReplayTask</c>.</summary>
    public async ValueTask<RemoteReplayTaskResponse> ReplayTaskAsync(
        string taskId,
        int additionalAttempts = 1,
        string? auditReason = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeReplayTaskRequest(taskId, additionalAttempts, auditReason);
        var respBytes = await UnaryAsync(ReplayTaskMethod, payload, idempotencyKey, ct).ConfigureAwait(false);
        return CrawlerGrpcWireCodec.DecodeReplayTaskResponse(respBytes);
    }

    /// <summary>Opens server-streaming <c>crawler.v1.CrawlerControlService/WatchRunEvents</c>.</summary>
    public async IAsyncEnumerable<RemoteRunEvent> WatchRunEventsAsync(
        string runId,
        long afterEventSeq = 0,
        bool stopWhenTerminal = true,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        var payload = CrawlerGrpcWireCodec.EncodeWatchRunEventsRequest(runId, afterEventSeq, stopWhenTerminal);
        var callOptions = CreateCallOptions(null, ct);
        using var call = _invoker.AsyncServerStreamingCall(WatchRunEventsMethod, host: null, callOptions, payload);

        while (await call.ResponseStream.MoveNext(ct).ConfigureAwait(false))
        {
            yield return CrawlerGrpcWireCodec.DecodeRunEvent(call.ResponseStream.Current);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsChannel)
        {
            _channel.Dispose();
        }
    }

    private async Task<byte[]> UnaryAsync(
        Method<byte[], byte[]> method,
        byte[] requestBytes,
        string? idempotencyKey,
        CancellationToken ct)
    {
        var options = CreateCallOptions(idempotencyKey, ct);
        using var call = _invoker.AsyncUnaryCall(method, host: null, options, requestBytes);
        return await call.ResponseAsync.ConfigureAwait(false);
    }

    private CallOptions CreateCallOptions(string? idempotencyKey, CancellationToken ct)
    {
        var headers = new Metadata();
        if (!string.IsNullOrWhiteSpace(_bearerToken))
        {
            headers.Add("authorization", $"Bearer {_bearerToken}");
        }

        if (!string.IsNullOrWhiteSpace(idempotencyKey))
        {
            headers.Add("idempotency-key", idempotencyKey.Trim());
        }

        return new CallOptions(headers: headers, cancellationToken: ct);
    }

    private static Method<byte[], byte[]> CreateUnary(string methodName) => new(
        MethodType.Unary,
        ServiceName,
        methodName,
        RawBytesMarshaller,
        RawBytesMarshaller);
}
