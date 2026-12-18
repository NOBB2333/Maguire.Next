using Crawler.Abstractions.ControlPlane;
using Crawler.Hosting.Plugins.Development;
using Crawler.Runtime.Observability;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Bounded background maintenance service executing:
/// 1) Asynchronous durable webhook outbox dispatch with HMAC-SHA256 signing &amp; retry/dead-letter backoff (WP09-07)
///    so commit &amp; SSE paths are NEVER blocked by external webhook HTTP calls.
/// 2) Periodic <see cref="DevelopmentSessionManager.ExpireStaleSessionsAsync"/> cleanup (WP09-14)
///    so abandoned dev sessions unload their collectible ALCs and remove temp workspaces reliably.
/// </summary>
public sealed class HostMaintenanceAndWebhookService : BackgroundService
{
    private readonly ControlPlaneCoordinator _coordinator;
    private readonly ControlPlaneOptions _options;
    private readonly DevelopmentSessionManager? _devSessions;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<HostMaintenanceAndWebhookService> _logger;

    /// <summary>Initializes a <see cref="HostMaintenanceAndWebhookService"/>.</summary>
    public HostMaintenanceAndWebhookService(
        ControlPlaneCoordinator coordinator,
        ControlPlaneOptions options,
        ILogger<HostMaintenanceAndWebhookService> logger,
        DevelopmentSessionManager? devSessions = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(coordinator);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _coordinator = coordinator;
        _options = options;
        _logger = logger;
        _devSessions = devSessions;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var dispatchWebhooks = _options.Role is HostRole.All or HostRole.Coordinator;
        var lastDevCleanupUtc = _timeProvider.GetUtcNow();
        var pollInterval = _options.WebhookPollInterval > TimeSpan.Zero
            ? _options.WebhookPollInterval
            : TimeSpan.FromMilliseconds(250);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (dispatchWebhooks)
                {
                    try
                    {
                        _ = await _coordinator.ProcessDueWebhookDeliveriesAsync(stoppingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
#pragma warning disable CA1031 // Outbox dispatch isolates transient network/storage faults cleanly.
                    catch (Exception ex)
                    {
                        _logger.LogWarning("Webhook outbox dispatch tick failed: {Error}", SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                    }
#pragma warning restore CA1031
                }

                if (_devSessions is not null)
                {
                    var now = _timeProvider.GetUtcNow();
                    if (now - lastDevCleanupUtc >= _options.DevSessionCleanupInterval)
                    {
                        lastDevCleanupUtc = now;
                        try
                        {
                            _ = await _devSessions.ExpireStaleSessionsAsync(stoppingToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                        {
                            break;
                        }
#pragma warning disable CA1031 // Cleanup loop isolates transient errors without terminating host.
                        catch (Exception ex)
                        {
                            _logger.LogWarning("Stale dev session cleanup failed: {Error}", SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                        }
#pragma warning restore CA1031
                    }
                }

                await Task.Delay(dispatchWebhooks ? pollInterval : TimeSpan.FromSeconds(5), stoppingToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown.
        }
    }
}
