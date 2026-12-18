using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Runtime.Execution;

/// <summary>
/// Parses HTTP <c>Set-Cookie</c> response headers and formats deterministic <c>Cookie</c> request headers
/// without relying on shared <c>CookieContainer</c> instances across tenants (Design 02 §4).
/// </summary>
public static class SessionCookieParser
{
    /// <summary>
    /// Extracts cookie mutations from ordered response headers.
    /// A <see langword="null"/> dictionary value indicates that the server expired/deleted that cookie (<c>Max-Age=0</c> or past <c>Expires</c>).
    /// </summary>
    public static Dictionary<string, string?> ExtractSetCookies(
        IReadOnlyList<KeyValuePair<string, string>> responseHeaders,
        DateTimeOffset nowUtc)
    {
        ArgumentNullException.ThrowIfNull(responseHeaders);
        var updates = new Dictionary<string, string?>(StringComparer.Ordinal);

        for (var i = 0; i < responseHeaders.Count; i++)
        {
            var header = responseHeaders[i];
            if (!string.Equals(header.Key, "Set-Cookie", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (TryParseSingleSetCookie(header.Value, nowUtc, out var name, out var value, out var isExpired))
            {
                updates[name] = isExpired ? null : value;
            }
        }

        return updates;
    }

    /// <summary>
    /// Formats a session cookie dictionary into a deterministic RFC 6265 <c>Cookie</c> header value.
    /// </summary>
    public static string FormatCookieHeader(IReadOnlyDictionary<string, string> cookies)
    {
        ArgumentNullException.ThrowIfNull(cookies);
        if (cookies.Count == 0)
        {
            return string.Empty;
        }

        if (cookies.Count == 1)
        {
            foreach (var kvp in cookies)
            {
                return $"{kvp.Key}={kvp.Value}";
            }
        }

        var ordered = new KeyValuePair<string, string>[cookies.Count];
        var idx = 0;
        foreach (var kvp in cookies)
        {
            ordered[idx++] = kvp;
        }

        Array.Sort(ordered, static (a, b) => string.CompareOrdinal(a.Key, b.Key));

        var sb = new StringBuilder(ordered.Length * 32);
        for (var i = 0; i < ordered.Length; i++)
        {
            if (i > 0)
            {
                sb.Append("; ");
            }

            sb.Append(ordered[i].Key);
            sb.Append('=');
            sb.Append(ordered[i].Value);
        }

        return sb.ToString();
    }

    private static bool TryParseSingleSetCookie(
        string? rawHeader,
        DateTimeOffset nowUtc,
        out string name,
        out string value,
        out bool isExpired)
    {
        name = string.Empty;
        value = string.Empty;
        isExpired = false;

        if (string.IsNullOrWhiteSpace(rawHeader))
        {
            return false;
        }

        var span = rawHeader.AsSpan();
        var semiIdx = span.IndexOf(';');
        var pair = semiIdx >= 0 ? span[..semiIdx] : span;
        var eqIdx = pair.IndexOf('=');
        if (eqIdx <= 0)
        {
            return false;
        }

        var rawName = pair[..eqIdx].Trim();
        if (rawName.IsEmpty || ContainsCrLf(rawName))
        {
            return false;
        }

        var rawVal = pair[(eqIdx + 1)..].Trim();
        if (ContainsCrLf(rawVal))
        {
            return false;
        }

        name = rawName.ToString();
        value = rawVal.ToString();

        if (semiIdx >= 0)
        {
            // RFC 6265 §5.3: Max-Age takes strict precedence over Expires when both attributes are present.
            var hasMaxAge = false;
            var maxAgeExpired = false;
            var expiresExpired = false;

            var attrs = span[(semiIdx + 1)..];
            while (!attrs.IsEmpty)
            {
                var nextSemi = attrs.IndexOf(';');
                var attr = nextSemi >= 0 ? attrs[..nextSemi] : attrs;
                attrs = nextSemi >= 0 ? attrs[(nextSemi + 1)..] : ReadOnlySpan<char>.Empty;

                var attrEq = attr.IndexOf('=');
                if (attrEq <= 0)
                {
                    continue;
                }

                var attrName = attr[..attrEq].Trim();
                var attrVal = attr[(attrEq + 1)..].Trim();

                if (attrName.Equals("Max-Age", StringComparison.OrdinalIgnoreCase) &&
                    long.TryParse(attrVal, NumberStyles.Integer, CultureInfo.InvariantCulture, out var maxAge))
                {
                    hasMaxAge = true;
                    maxAgeExpired = maxAge <= 0;
                }
                else if (attrName.Equals("Expires", StringComparison.OrdinalIgnoreCase) &&
                         DateTimeOffset.TryParse(
                             attrVal,
                             CultureInfo.InvariantCulture,
                             DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                             out var expiresAt))
                {
                    expiresExpired = expiresAt <= nowUtc;
                }
            }

            isExpired = hasMaxAge ? maxAgeExpired : expiresExpired;
        }

        return true;
    }

    private static bool ContainsCrLf(ReadOnlySpan<char> value) => value.IndexOfAny('\r', '\n') >= 0;
}

/// <summary>
/// Thread-safe in-memory <see cref="ISessionStore"/> strictly partitioned by <c>(TenantId, SourceId, SessionId)</c>
/// with zero cross-tenant or cross-source cookie/token sharing (Design 02 §4, Design 03 §2).
/// </summary>
public sealed class InMemorySessionStore : ISessionStore
{
    private readonly ConcurrentDictionary<SessionCompositeKey, SessionSnapshot> _sessions = new();
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes an <see cref="InMemorySessionStore"/>.</summary>
    public InMemorySessionStore(TimeProvider? timeProvider = null) =>
        _timeProvider = timeProvider ?? TimeProvider.System;

    /// <summary>Gets the current count of stored session snapshots across all tenants.</summary>
    public int Count => _sessions.Count;

    /// <inheritdoc />
    public ValueTask<SessionSnapshot?> GetAsync(
        TenantId tenantId,
        string sourceId,
        SessionId sessionId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = CreateKey(tenantId, sourceId, sessionId);

        if (!_sessions.TryGetValue(key, out var snapshot))
        {
            return ValueTask.FromResult<SessionSnapshot?>(null);
        }

        if (snapshot.ExpiresAtUtc.HasValue && snapshot.ExpiresAtUtc.Value <= _timeProvider.GetUtcNow())
        {
            _sessions.TryRemove(key, out _);
            return ValueTask.FromResult<SessionSnapshot?>(null);
        }

        return ValueTask.FromResult<SessionSnapshot?>(snapshot);
    }

    /// <inheritdoc />
    public ValueTask SaveAsync(SessionSnapshot snapshot, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(snapshot);

        var key = CreateKey(snapshot.TenantId, snapshot.SourceId, snapshot.SessionId);
        var immutableCopy = CloneImmutable(snapshot);

        _sessions.AddOrUpdate(
            key,
            immutableCopy,
            (_, existing) => immutableCopy.Version >= existing.Version ? immutableCopy : existing);

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask InvalidateAsync(
        TenantId tenantId,
        string sourceId,
        SessionId sessionId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var key = CreateKey(tenantId, sourceId, sessionId);
        _sessions.TryRemove(key, out _);
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Atomically applies <c>Set-Cookie</c> mutations into the isolated <c>(TenantId, SourceId, SessionId)</c> snapshot
    /// while preserving existing tokens and unrelated cookies.
    /// </summary>
    public ValueTask ApplyCookieUpdatesAsync(
        TenantId tenantId,
        string sourceId,
        SessionId sessionId,
        IReadOnlyDictionary<string, string?> cookieUpdates,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(cookieUpdates);
        if (cookieUpdates.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        var key = CreateKey(tenantId, sourceId, sessionId);
        var nowUtc = _timeProvider.GetUtcNow();
        _sessions.AddOrUpdate(
            key,
            _ =>
            {
                var cookies = new Dictionary<string, string>(StringComparer.Ordinal);
                ApplyUpdates(cookies, cookieUpdates);
                return new SessionSnapshot(
                    sessionId,
                    tenantId,
                    key.SourceId,
                    cookies.AsReadOnly(),
                    new Dictionary<string, string>(StringComparer.Ordinal).AsReadOnly(),
                    ExpiresAtUtc: null,
                    Version: 1);
            },
            (_, existing) =>
            {
                var isExpiredExisting = existing.ExpiresAtUtc.HasValue && existing.ExpiresAtUtc.Value <= nowUtc;
                var cookies = isExpiredExisting
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(existing.Cookies, StringComparer.Ordinal);
                ApplyUpdates(cookies, cookieUpdates);
                var tokens = isExpiredExisting
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(existing.Tokens, StringComparer.Ordinal);
                return new SessionSnapshot(
                    sessionId,
                    tenantId,
                    key.SourceId,
                    cookies.AsReadOnly(),
                    tokens.AsReadOnly(),
                    isExpiredExisting ? null : existing.ExpiresAtUtc,
                    checked(existing.Version + 1));
            });

        return ValueTask.CompletedTask;
    }

    private static void ApplyUpdates(Dictionary<string, string> target, IReadOnlyDictionary<string, string?> updates)
    {
        foreach (var kvp in updates)
        {
            if (kvp.Value is null)
            {
                target.Remove(kvp.Key);
            }
            else
            {
                target[kvp.Key] = kvp.Value;
            }
        }
    }

    private static SessionSnapshot CloneImmutable(SessionSnapshot snapshot)
    {
        var cookies = new Dictionary<string, string>(snapshot.Cookies, StringComparer.Ordinal).AsReadOnly();
        var tokens = new Dictionary<string, string>(snapshot.Tokens, StringComparer.Ordinal).AsReadOnly();
        return new SessionSnapshot(
            snapshot.SessionId,
            snapshot.TenantId,
            snapshot.SourceId.Trim(),
            cookies,
            tokens,
            snapshot.ExpiresAtUtc,
            snapshot.Version);
    }

    private static SessionCompositeKey CreateKey(TenantId tenantId, string sourceId, SessionId sessionId)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        if (!sessionId.IsValid)
        {
            throw new ArgumentException("SessionId must be initialized.", nameof(sessionId));
        }

        return new SessionCompositeKey(tenantId.Value, sourceId.Trim(), sessionId.Value);
    }

    private readonly record struct SessionCompositeKey(string TenantId, string SourceId, string SessionId);
}
