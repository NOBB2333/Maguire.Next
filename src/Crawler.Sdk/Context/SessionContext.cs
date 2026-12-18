using System.Collections.ObjectModel;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;

namespace Crawler.Sdk.Context;

/// <summary>
/// Explicit attempt-scoped session view providing isolated access to cookies, tokens, and session invalidation
/// without implicit cross-tenant or cross-request cookie leakage (Design 02 §4, Design 03 §2).
/// </summary>
public sealed class SessionContext
{
    private readonly ISessionStore? _store;
    private readonly Dictionary<string, string> _cookies;
    private readonly Dictionary<string, string> _tokens;
    private readonly Dictionary<string, string?> _mutatedCookies = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string?> _mutatedTokens = new(StringComparer.Ordinal);
    private readonly ReadOnlyDictionary<string, string> _readOnlyCookies;
    private readonly ReadOnlyDictionary<string, string> _readOnlyTokens;
    private readonly ReadOnlyDictionary<string, string?> _readOnlyMutatedCookies;
    private readonly ReadOnlyDictionary<string, string?> _readOnlyMutatedTokens;
    private readonly DateTimeOffset? _expiresAtUtc;
    private long _version;
    private bool _isDirty;

    /// <summary>
    /// Initializes a <see cref="SessionContext"/> from an optional loaded <see cref="SessionSnapshot"/> and <see cref="ISessionStore"/>.
    /// </summary>
    public SessionContext(
        TenantId tenantId,
        string sourceId,
        SessionId? sessionId = null,
        SessionSnapshot? initialSnapshot = null,
        ISessionStore? store = null)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        if (sessionId is { IsValid: false })
        {
            throw new ArgumentException("SessionId, when specified, must be initialized.", nameof(sessionId));
        }

        var normalizedSource = sourceId.Trim();
        if (initialSnapshot is not null)
        {
            if (initialSnapshot.TenantId != tenantId)
            {
                throw new ArgumentException(
                    $"SessionSnapshot TenantId '{initialSnapshot.TenantId}' does not match context TenantId '{tenantId}'.",
                    nameof(initialSnapshot));
            }

            if (!string.Equals(initialSnapshot.SourceId, normalizedSource, StringComparison.Ordinal))
            {
                throw new ArgumentException(
                    $"SessionSnapshot SourceId '{initialSnapshot.SourceId}' does not match context SourceId '{normalizedSource}'.",
                    nameof(initialSnapshot));
            }

            if (sessionId is { IsValid: true } explicitId && initialSnapshot.SessionId != explicitId)
            {
                throw new ArgumentException(
                    $"SessionSnapshot SessionId '{initialSnapshot.SessionId}' does not match explicit SessionId '{explicitId}'.",
                    nameof(initialSnapshot));
            }
        }

        TenantId = tenantId;
        SourceId = normalizedSource;
        Id = sessionId ?? initialSnapshot?.SessionId;
        _store = store;
        _cookies = initialSnapshot is not null
            ? new Dictionary<string, string>(initialSnapshot.Cookies, StringComparer.Ordinal)
            : new Dictionary<string, string>(StringComparer.Ordinal);
        _tokens = initialSnapshot is not null
            ? new Dictionary<string, string>(initialSnapshot.Tokens, StringComparer.Ordinal)
            : new Dictionary<string, string>(StringComparer.Ordinal);
        _readOnlyCookies = _cookies.AsReadOnly();
        _readOnlyTokens = _tokens.AsReadOnly();
        _readOnlyMutatedCookies = _mutatedCookies.AsReadOnly();
        _readOnlyMutatedTokens = _mutatedTokens.AsReadOnly();
        _expiresAtUtc = initialSnapshot?.ExpiresAtUtc;
        _version = initialSnapshot?.Version ?? 0;
    }

    /// <summary>Gets the optional active session identifier.</summary>
    public SessionId? Id { get; }

    /// <summary>Gets the owning tenant scope.</summary>
    public TenantId TenantId { get; }

    /// <summary>Gets the authorized source identifier.</summary>
    public string SourceId { get; }

    /// <summary>Gets a value indicating whether cookies or tokens were modified during this attempt.</summary>
    public bool IsDirty => _isDirty;

    /// <summary>Gets a read-only view of current session cookies.</summary>
    public IReadOnlyDictionary<string, string> Cookies => _readOnlyCookies;

    /// <summary>Gets a read-only view of current session tokens.</summary>
    public IReadOnlyDictionary<string, string> Tokens => _readOnlyTokens;

    /// <summary>Gets cookies explicitly added, updated, or removed (<see langword="null"/> value) during this attempt.</summary>
    public IReadOnlyDictionary<string, string?> MutatedCookies => _readOnlyMutatedCookies;

    /// <summary>Gets tokens explicitly added, updated, or removed (<see langword="null"/> value) during this attempt.</summary>
    public IReadOnlyDictionary<string, string?> MutatedTokens => _readOnlyMutatedTokens;

    /// <summary>Retrieves a cookie value by name, or <see langword="null"/> if absent.</summary>
    public string? GetCookie(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return _cookies.TryGetValue(name, out var value) ? value : null;
    }

    /// <summary>Sets a cookie value for this authorization session scope.</summary>
    public void SetCookie(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var normalized = value ?? string.Empty;
        _cookies[name] = normalized;
        _mutatedCookies[name] = normalized;
        _isDirty = true;
    }

    /// <summary>Removes a cookie from this authorization session scope.</summary>
    public void RemoveCookie(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _cookies.Remove(name);
        _mutatedCookies[name] = null;
        _isDirty = true;
    }

    /// <summary>Retrieves a named token (e.g., CSRF or bearer token) from this session scope, or <see langword="null"/>.</summary>
    public string? GetToken(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return _tokens.TryGetValue(name, out var value) ? value : null;
    }

    /// <summary>Sets a named token for this authorization session scope.</summary>
    public void SetToken(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var normalized = value ?? string.Empty;
        _tokens[name] = normalized;
        _mutatedTokens[name] = normalized;
        _isDirty = true;
    }

    /// <summary>Removes a named token from this authorization session scope.</summary>
    public void RemoveToken(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _tokens.Remove(name);
        _mutatedTokens[name] = null;
        _isDirty = true;
    }

    /// <summary>
    /// Invalidates the active session in memory and in the backing <see cref="ISessionStore"/> if configured.
    /// </summary>
    public async ValueTask InvalidateAsync(CancellationToken ct = default)
    {
        _cookies.Clear();
        _tokens.Clear();
        _mutatedCookies.Clear();
        _mutatedTokens.Clear();
        _isDirty = false;

        if (_store is not null && Id is { IsValid: true } sessionId)
        {
            await _store.InvalidateAsync(TenantId, SourceId, sessionId, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Persists ONLY explicitly mutated cookies and tokens to the backing <see cref="ISessionStore"/>,
    /// reconciling against the latest store snapshot so mid-attempt <c>Set-Cookie</c> rotations and expirations are never clobbered.
    /// </summary>
    public async ValueTask SaveAsync(CancellationToken ct = default)
    {
        if (!_isDirty || _store is null || Id is not { IsValid: true } sessionId)
        {
            return;
        }

        var latest = await _store.GetAsync(TenantId, SourceId, sessionId, ct).ConfigureAwait(false);

        var mergedCookies = latest is not null
            ? new Dictionary<string, string>(latest.Cookies, StringComparer.Ordinal)
            : new Dictionary<string, string>(_cookies, StringComparer.Ordinal);
        foreach (var kvp in _mutatedCookies)
        {
            if (kvp.Value is null)
            {
                mergedCookies.Remove(kvp.Key);
            }
            else
            {
                mergedCookies[kvp.Key] = kvp.Value;
            }
        }

        var mergedTokens = latest is not null
            ? new Dictionary<string, string>(latest.Tokens, StringComparer.Ordinal)
            : new Dictionary<string, string>(_tokens, StringComparer.Ordinal);
        foreach (var kvp in _mutatedTokens)
        {
            if (kvp.Value is null)
            {
                mergedTokens.Remove(kvp.Key);
            }
            else
            {
                mergedTokens[kvp.Key] = kvp.Value;
            }
        }

        var baseVersion = Math.Max(_version, latest?.Version ?? 0);
        var nextVersion = checked(baseVersion + 1);
        var snapshot = new SessionSnapshot(
            sessionId,
            TenantId,
            SourceId,
            mergedCookies.AsReadOnly(),
            mergedTokens.AsReadOnly(),
            latest?.ExpiresAtUtc ?? _expiresAtUtc,
            nextVersion);

        await _store.SaveAsync(snapshot, ct).ConfigureAwait(false);

        _cookies.Clear();
        foreach (var kvp in mergedCookies)
        {
            _cookies[kvp.Key] = kvp.Value;
        }

        _tokens.Clear();
        foreach (var kvp in mergedTokens)
        {
            _tokens[kvp.Key] = kvp.Value;
        }

        _mutatedCookies.Clear();
        _mutatedTokens.Clear();
        _version = nextVersion;
        _isDirty = false;
    }
}
