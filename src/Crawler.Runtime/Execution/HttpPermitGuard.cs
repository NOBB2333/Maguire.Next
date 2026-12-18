using System.Collections.Concurrent;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Runtime.Execution;

/// <summary>
/// Per-attempt ambient HTTP concurrency permit depth tracker using <see cref="AsyncLocal{T}"/> keyed by
/// <c>(RunId, GlobalTaskId, AttemptEpoch)</c> (WP04B-05).
/// Prevents a Spider attempt from holding an outer HTTP concurrency permit while awaiting a nested HTTP call (Design 02 §2–§3),
/// while guaranteeing concurrent independent attempts never collide even when invoked directly outside <see cref="TaskExecutionEngine"/>.
/// </summary>
internal static class HttpPermitGuard
{
    private static readonly AsyncLocal<PermitDepthTracker?> AmbientTracker = new();

    /// <summary>
    /// Creates and installs a fresh isolated tracker for a new Task Attempt scope.
    /// Must be called synchronously before awaiting task dispatch so the reference box flows down the entire attempt.
    /// </summary>
    public static Scope PushAttemptScope()
    {
        var previous = AmbientTracker.Value;
        var current = new PermitDepthTracker();
        AmbientTracker.Value = current;
        return new Scope(previous);
    }

    /// <summary>
    /// Returns the active tracker in the current <see cref="ExecutionContext"/>, or creates and attaches one synchronously
    /// on the caller's context (when <see cref="FixedRequestExecutor"/> is invoked directly outside <see cref="TaskExecutionEngine"/>).
    /// </summary>
    public static PermitDepthTracker EnsureAmbientTracker()
    {
        var tracker = AmbientTracker.Value;
        if (tracker is null)
        {
            tracker = new PermitDepthTracker();
            AmbientTracker.Value = tracker;
        }

        return tracker;
    }

    internal readonly record struct AttemptIdentity(RunId RunId, GlobalTaskId TaskId, AttemptEpoch Attempt);

    internal sealed class PermitDepthTracker
    {
        private readonly ConcurrentDictionary<AttemptIdentity, int> _activeByAttempt = new();

        public int GetActivePermits(AttemptIdentity identity) =>
            _activeByAttempt.TryGetValue(identity, out var count) ? count : 0;

        public void ThrowIfNestedHttpCall(AttemptIdentity identity)
        {
            if (_activeByAttempt.TryGetValue(identity, out var count) && count > 0)
            {
                throw new InvalidOperationException(
                    "Nested HTTP request attempted while holding an active HTTP concurrency permit. " +
                    "Dispose the active CrawlResponse before issuing another HTTP request (Design 02 §2–§3).");
            }
        }

        public void Enter(AttemptIdentity identity) =>
            _activeByAttempt.AddOrUpdate(identity, 1, static (_, current) => current + 1);

        public void Exit(AttemptIdentity identity)
        {
            while (_activeByAttempt.TryGetValue(identity, out var current))
            {
                if (current <= 1)
                {
                    if (_activeByAttempt.TryRemove(new KeyValuePair<AttemptIdentity, int>(identity, current)))
                    {
                        return;
                    }
                }
                else if (_activeByAttempt.TryUpdate(identity, current - 1, current))
                {
                    return;
                }
            }
        }
    }

    internal readonly struct Scope : IDisposable
    {
        private readonly PermitDepthTracker? _previous;

        public Scope(PermitDepthTracker? previous) => _previous = previous;

        public void Dispose() => AmbientTracker.Value = _previous;
    }
}
