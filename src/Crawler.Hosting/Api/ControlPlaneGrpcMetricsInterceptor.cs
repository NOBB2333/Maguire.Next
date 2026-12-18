using System.Diagnostics;
using Crawler.Hosting.ControlPlane;
using Grpc.Core;
using Grpc.Core.Interceptors;

namespace Crawler.Hosting.Api;

/// <summary>
/// gRPC server interceptor recording true gRPC <see cref="StatusCode"/> outcome classes and RPC latency
/// into <see cref="ControlPlaneMetrics"/> instead of misleading HTTP/2 <c>200</c> transport codes (WP09-12).
/// </summary>
public sealed class ControlPlaneGrpcMetricsInterceptor : Interceptor
{
    private readonly ControlPlaneMetrics _metrics;

    /// <summary>Initializes a <see cref="ControlPlaneGrpcMetricsInterceptor"/>.</summary>
    public ControlPlaneGrpcMetricsInterceptor(ControlPlaneMetrics metrics)
    {
        ArgumentNullException.ThrowIfNull(metrics);
        _metrics = metrics;
    }

    /// <inheritdoc />
    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        var sw = Stopwatch.StartNew();
        var mappedStatus = 200;
        try
        {
            var response = await continuation(request, context).ConfigureAwait(false);
            mappedStatus = MapGrpcStatusToHttpEquivalent(context.Status.StatusCode);
            return response;
        }
        catch (RpcException rpcEx)
        {
            mappedStatus = MapGrpcStatusToHttpEquivalent(rpcEx.StatusCode);
            throw;
        }
        catch
        {
            mappedStatus = 500;
            throw;
        }
        finally
        {
            sw.Stop();
            _metrics.RecordApiRequest("grpc", mappedStatus, sw.Elapsed.TotalMilliseconds);
        }
    }

    /// <inheritdoc />
    public override async Task ServerStreamingServerHandler<TRequest, TResponse>(
        TRequest request,
        IServerStreamWriter<TResponse> responseStream,
        ServerCallContext context,
        ServerStreamingServerMethod<TRequest, TResponse> continuation)
    {
        var sw = Stopwatch.StartNew();
        var mappedStatus = 200;
        try
        {
            await continuation(request, responseStream, context).ConfigureAwait(false);
            mappedStatus = MapGrpcStatusToHttpEquivalent(context.Status.StatusCode);
        }
        catch (RpcException rpcEx)
        {
            mappedStatus = MapGrpcStatusToHttpEquivalent(rpcEx.StatusCode);
            throw;
        }
        catch
        {
            mappedStatus = 500;
            throw;
        }
        finally
        {
            sw.Stop();
            _metrics.RecordApiRequest("grpc", mappedStatus, sw.Elapsed.TotalMilliseconds);
        }
    }

    private static int MapGrpcStatusToHttpEquivalent(StatusCode statusCode) => statusCode switch
    {
        StatusCode.OK => 200,
        StatusCode.InvalidArgument or StatusCode.OutOfRange or StatusCode.FailedPrecondition => 400,
        StatusCode.Unauthenticated => 401,
        StatusCode.PermissionDenied => 403,
        StatusCode.NotFound => 404,
        StatusCode.AlreadyExists or StatusCode.Aborted => 409,
        StatusCode.ResourceExhausted => 429,
        StatusCode.Cancelled => 499,
        StatusCode.Unavailable or StatusCode.DeadlineExceeded => 503,
        _ => 500,
    };
}
