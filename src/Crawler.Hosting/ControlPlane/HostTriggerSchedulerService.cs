using Crawler.Abstractions.ControlPlane;
using Crawler.Abstractions.Ports;
using Crawler.Runtime.Observability;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Crawler.Hosting.ControlPlane;

/// <summary>
/// Production Trigger Engine background loop evaluating due <see cref="SchedulePlan"/> entries via
/// <see cref="ITriggerEngine"/> (<c>CronosTriggerEngine</c>) ONLY in <see cref="HostRole.Coordinator"/> and
/// <see cref="HostRole.All"/> roles (TECHNICAL-SPEC.md §8.3, §13.1).
/// </summary>
public sealed class HostTriggerSchedulerService : BackgroundService
{
    private readonly ITriggerEngine _triggerEngine;
    private readonly IControlPlaneStore _controlStore;
    private readonly ControlPlaneCoordinator _coordinator;
    private readonly ControlPlaneEventHub _eventHub;
    private readonly ControlPlaneOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<HostTriggerSchedulerService> _logger;

    /// <summary>Initializes a <see cref="HostTriggerSchedulerService"/>.</summary>
    public HostTriggerSchedulerService(
        ITriggerEngine triggerEngine,
        IControlPlaneStore controlStore,
        ControlPlaneCoordinator coordinator,
        ControlPlaneEventHub eventHub,
        ControlPlaneOptions options,
        ILogger<HostTriggerSchedulerService> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(triggerEngine);
        ArgumentNullException.ThrowIfNull(controlStore);
        ArgumentNullException.ThrowIfNull(coordinator);
        ArgumentNullException.ThrowIfNull(eventHub);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _triggerEngine = triggerEngine;
        _controlStore = controlStore;
        _coordinator = coordinator;
        _eventHub = eventHub;
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_options.Role is not (HostRole.All or HostRole.Coordinator))
        {
            return;
        }

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var occurrences = await _triggerEngine
                        .TriggerDueAsync(_timeProvider.GetUtcNow(), stoppingToken)
                        .ConfigureAwait(false);

                    foreach (var occ in occurrences)
                    {
                        if (occ.CreatedRunId is { IsValid: true } runId)
                        {
                            // Seed the Plan's configured entry Spider Operation & seal trigger producer BEFORE waking workers (WP09-07).
                            await _coordinator.SeedScheduledPlanRunAsync(occ.PlanId, runId, stoppingToken)
                                .ConfigureAwait(false);

                            var run = await _controlStore.GetRunViewAsync(runId, stoppingToken).ConfigureAwait(false);
                            if (run is not null)
                            {
                                await _coordinator.EmitRunEventInternalAsync(
                                    run.RunId,
                                    run.TenantId,
                                    "plan.triggered",
                                    new
                                    {
                                        planId = occ.PlanId.Value,
                                        runId = run.RunId.Value,
                                        scheduledAtUtc = occ.ScheduledAtUtc,
                                        firedAtUtc = occ.FiredAtUtc,
                                    },
                                    stoppingToken).ConfigureAwait(false);
                                _eventHub.SignalWorkerWakeup();
                            }
                        }
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
#pragma warning disable CA1031 // Scheduler loop isolates transient DB failures without terminating host.
                catch (Exception ex)
                {
                    _logger.LogWarning("Trigger scheduler poll error: {Error}", SensitiveDataRedactor.SanitizeExceptionSummary(ex));
                }
#pragma warning restore CA1031

                await Task.Delay(_options.TriggerPollInterval, stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown.
        }
    }
}
