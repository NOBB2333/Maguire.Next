namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Base typed control-plane exception translated into RFC 9457 <c>ProblemDetails</c> (HTTP) and standard gRPC status codes.
/// </summary>
public abstract class ControlPlaneException : Exception
{
    /// <summary>Initializes a <see cref="ControlPlaneException"/>.</summary>
    protected ControlPlaneException(int statusCode, string errorCode, string title, string message, Exception? innerException = null)
        : base(message, innerException)
    {
        StatusCode = statusCode;
        ErrorCode = errorCode;
        Title = title;
    }

    /// <summary>Gets the canonical HTTP status code.</summary>
    public int StatusCode { get; }

    /// <summary>Gets the machine-readable error code.</summary>
    public string ErrorCode { get; }

    /// <summary>Gets the RFC 9457 ProblemDetails title.</summary>
    public string Title { get; }
}

/// <summary>HTTP 400 Bad Request / gRPC InvalidArgument.</summary>
public sealed class ControlPlaneValidationException(string message, string errorCode = "validation_failed", Exception? inner = null)
    : ControlPlaneException(400, errorCode, "Invalid Request", message, inner);

/// <summary>HTTP 401 Unauthorized / gRPC Unauthenticated.</summary>
public sealed class ControlPlaneUnauthorizedException(string message = "Authentication credentials are required or invalid.")
    : ControlPlaneException(401, "unauthorized", "Unauthorized", message);

/// <summary>HTTP 403 Forbidden / gRPC PermissionDenied.</summary>
public sealed class ControlPlaneForbiddenException(string message = "Caller is not authorized to access the requested resource.")
    : ControlPlaneException(403, "forbidden", "Forbidden", message);

/// <summary>HTTP 404 Not Found / gRPC NotFound.</summary>
public sealed class ControlPlaneNotFoundException(string message)
    : ControlPlaneException(404, "not_found", "Resource Not Found", message);

/// <summary>HTTP 409 Conflict / gRPC Aborted or FailedPrecondition.</summary>
public sealed class ControlPlaneConflictException(string message, string errorCode = "conflict")
    : ControlPlaneException(409, errorCode, "Conflict", message);

/// <summary>HTTP 503 Service Unavailable / gRPC Unavailable.</summary>
public sealed class ControlPlaneServiceUnavailableException(string message, string errorCode = "service_unavailable")
    : ControlPlaneException(503, errorCode, "Service Unavailable", message);
