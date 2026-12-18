using System.Text.Json.Serialization.Metadata;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Sdk.Serialization;

namespace Crawler.Sdk.Http;

/// <summary>
/// Ergonomic static factory helpers for constructing immutable <see cref="RequestSpec"/> snapshots.
/// </summary>
public static class Request
{
    /// <summary>Creates an immutable HTTP GET <see cref="RequestSpec"/>.</summary>
    public static RequestSpec Get(
        string sourceId,
        string uri,
        SessionId? sessionId = null,
        ResponseMode responseMode = ResponseMode.Auto,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        RetryPolicy? retryPolicy = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);
        return new RequestSpec(
            method: "GET",
            uri: new Uri(uri, UriKind.RelativeOrAbsolute),
            sourceId: sourceId,
            headers: headers,
            body: EmptyBodySpec.Instance,
            responseMode: responseMode,
            sessionId: sessionId,
            retryPolicy: retryPolicy,
            idempotency: IdempotencyClass.SafeIdempotent);
    }

    /// <summary>Creates an immutable HTTP POST <see cref="RequestSpec"/> with a UTF-8 JSON body.</summary>
    public static RequestSpec PostJson<T>(
        string sourceId,
        string uri,
        T payload,
        JsonTypeInfo<T>? typeInfo = null,
        SessionId? sessionId = null,
        IdempotencyClass idempotency = IdempotencyClass.NonIdempotent,
        ResponseMode responseMode = ResponseMode.Auto,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        RetryPolicy? retryPolicy = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);
        var utf8 = SpiderJsonSerializer.SerializeToUtf8Bytes(payload, typeInfo);
        return new RequestSpec(
            method: "POST",
            uri: new Uri(uri, UriKind.RelativeOrAbsolute),
            sourceId: sourceId,
            headers: headers,
            body: new JsonUtf8BodySpec(utf8),
            responseMode: responseMode,
            sessionId: sessionId,
            retryPolicy: retryPolicy,
            idempotency: idempotency);
    }

    /// <summary>Creates an immutable HTTP POST <see cref="RequestSpec"/> with a raw binary body.</summary>
    public static RequestSpec PostBytes(
        string sourceId,
        string uri,
        ReadOnlyMemory<byte> content,
        string contentType = "application/octet-stream",
        SessionId? sessionId = null,
        IdempotencyClass idempotency = IdempotencyClass.NonIdempotent,
        ResponseMode responseMode = ResponseMode.Auto,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        RetryPolicy? retryPolicy = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);
        return new RequestSpec(
            method: "POST",
            uri: new Uri(uri, UriKind.RelativeOrAbsolute),
            sourceId: sourceId,
            headers: headers,
            body: new BytesBodySpec(content, contentType),
            responseMode: responseMode,
            sessionId: sessionId,
            retryPolicy: retryPolicy,
            idempotency: idempotency);
    }

    /// <summary>Creates an immutable HTTP POST <see cref="RequestSpec"/> with a URL-encoded form body.</summary>
    public static RequestSpec PostForm(
        string sourceId,
        string uri,
        IEnumerable<KeyValuePair<string, string>> fields,
        SessionId? sessionId = null,
        IdempotencyClass idempotency = IdempotencyClass.NonIdempotent,
        ResponseMode responseMode = ResponseMode.Auto,
        IReadOnlyList<KeyValuePair<string, string>>? headers = null,
        RetryPolicy? retryPolicy = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);
        ArgumentNullException.ThrowIfNull(fields);
        var list = fields is IReadOnlyList<KeyValuePair<string, string>> existing ? existing : [.. fields];
        return new RequestSpec(
            method: "POST",
            uri: new Uri(uri, UriKind.RelativeOrAbsolute),
            sourceId: sourceId,
            headers: headers,
            body: new FormBodySpec(list),
            responseMode: responseMode,
            sessionId: sessionId,
            retryPolicy: retryPolicy,
            idempotency: idempotency);
    }
}
