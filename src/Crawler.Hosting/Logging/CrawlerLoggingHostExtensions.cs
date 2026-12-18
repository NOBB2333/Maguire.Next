using System.Globalization;
using Crawler.Abstractions.Observability;
using Crawler.Runtime.Observability;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace Crawler.Hosting.Logging;

/// <summary>
/// Composition root extensions wiring Serilog (as the sole official bounded <see cref="ILoggerProvider"/>)
/// and OpenTelemetry (<c>ActivitySource("Crawler.Runtime")</c> + <c>Meter("Crawler.Runtime")</c>) per Design 11 §1, §4.
/// </summary>
public static class CrawlerLoggingHostExtensions
{
    /// <summary>
    /// Registers Crawler V7's validated bounded Serilog logging pipeline, OpenTelemetry tracing/metrics,
    /// <see cref="RuntimeMetrics"/>, and <see cref="ExecutionObserverDispatcher"/>.
    /// </summary>
    public static IServiceCollection AddCrawlerLoggingAndTelemetry(
        this IServiceCollection services,
        CrawlerLoggingOptions? loggingOptions = null,
        RuntimeObservabilityOptions? observabilityOptions = null,
        ILogEventSink? additionalInnerSink = null,
        IExecutionObserver? executionObserver = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var effectiveLogging = loggingOptions ?? new CrawlerLoggingOptions();
        effectiveLogging.Validate();

        var effectiveObservability = observabilityOptions ?? new RuntimeObservabilityOptions();
        effectiveObservability.Validate();

        var innerSinks = BuildInnerSinks(effectiveLogging, additionalInnerSink);
        var bridge = new BoundedLogEventBridge(
            effectiveLogging,
            innerSinks,
            disposeInnerSinks: true,
            timeProvider: timeProvider);
        var boundedSink = new BoundedSerilogSink(bridge, ownsBridge: true);

        var serilogLogger = new LoggerConfiguration()
            .MinimumLevel.Is(effectiveLogging.MinimumLevel)
            .WriteTo.Sink(boundedSink, effectiveLogging.MinimumLevel)
            .CreateLogger();

        services.AddSingleton(effectiveLogging);
        services.AddSingleton(effectiveObservability);
        services.AddSingleton(bridge);
        services.AddSingleton(boundedSink);
        services.AddSingleton<Serilog.ILogger>(serilogLogger);

        // Register Serilog as the SOLE official ILoggerProvider so logs are never duplicated across competing providers (Design 11 §4).
        services.AddLogging(builder =>
        {
            builder.ClearProviders();
            builder.SetMinimumLevel(LogLevel.Trace);
            builder.AddSerilog(serilogLogger, dispose: true);
        });

        services.TryAddSingleton(sp => new RuntimeMetrics(sp.GetRequiredService<RuntimeObservabilityOptions>()));
        if (executionObserver is not null)
        {
            services.TryAddSingleton(executionObserver);
        }

        services.TryAddSingleton(sp => new ExecutionObserverDispatcher(
            sp.GetRequiredService<RuntimeObservabilityOptions>(),
            sp.GetRequiredService<RuntimeMetrics>(),
            sp.GetRequiredService<ILogger<ExecutionObserverDispatcher>>(),
            sp.GetService<IExecutionObserver>(),
            timeProvider));

        services.AddOpenTelemetry()
            .WithTracing(tracing => tracing.AddSource(RuntimeMetrics.ActivitySourceName))
            .WithMetrics(metrics => metrics.AddMeter(RuntimeMetrics.MeterName));

        return services;
    }

    private static List<ILogEventSink> BuildInnerSinks(CrawlerLoggingOptions options, ILogEventSink? additionalInnerSink)
    {
        var sinks = new List<ILogEventSink>(3);

        if (options.EnableConsole)
        {
            var consoleLogger = new LoggerConfiguration()
                .MinimumLevel.Is(options.MinimumLevel)
                .WriteTo.Console(formatProvider: CultureInfo.InvariantCulture)
                .CreateLogger();
            sinks.Add(new LoggerAdapterSink(consoleLogger));
        }

        if (!string.IsNullOrWhiteSpace(options.FilePath))
        {
            var fileLogger = new LoggerConfiguration()
                .MinimumLevel.Is(options.MinimumLevel)
                .WriteTo.File(
                    path: options.FilePath,
                    rollingInterval: RollingInterval.Day,
                    formatProvider: CultureInfo.InvariantCulture)
                .CreateLogger();
            sinks.Add(new LoggerAdapterSink(fileLogger));
        }

        if (additionalInnerSink is not null)
        {
            sinks.Add(additionalInnerSink);
        }

        return sinks;
    }

    private sealed class LoggerAdapterSink(Logger logger) : ILogEventSink, IDisposable
    {
        public void Emit(LogEvent logEvent) => logger.Write(logEvent);

        public void Dispose() => logger.Dispose();
    }
}
