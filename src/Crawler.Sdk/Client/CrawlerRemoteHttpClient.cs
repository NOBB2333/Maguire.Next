using System.Globalization;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

namespace Crawler.Sdk.Client;

/// <summary>
/// Typed HTTP REST + SSE remote client for <c>Crawler.Host</c> Open Control Plane (<c>/v1/*</c>) (TECHNICAL-SPEC.md §13.1, Design 09).
/// Supports Bearer/API-key auth, <c>Idempotency-Key</c>, 200/202 invoke handling, keyset pagination,
/// SSE <c>Last-Event-ID</c> streaming, and isolated D07 development session management.
/// </summary>
public sealed class CrawlerRemoteHttpClient : IDisposable
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    private readonly HttpClient _http;
    private readonly bool _ownsHttpClient;
    private readonly string? _bearerToken;

    /// <summary>Initializes a new <see cref="CrawlerRemoteHttpClient"/> owning an internal <see cref="HttpClient"/>.</summary>
    public CrawlerRemoteHttpClient(Uri baseAddress, string? bearerToken = null, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(baseAddress);
        _http = new HttpClient
        {
            BaseAddress = baseAddress,
            Timeout = timeout ?? TimeSpan.FromSeconds(60),
        };
        _ownsHttpClient = true;
        _bearerToken = bearerToken;
    }

    /// <summary>Initializes a <see cref="CrawlerRemoteHttpClient"/> wrapping an existing <see cref="HttpClient"/>.</summary>
    public CrawlerRemoteHttpClient(HttpClient httpClient, string? bearerToken = null)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        _http = httpClient;
        _ownsHttpClient = false;
        _bearerToken = bearerToken;
    }

    /// <summary>Queries <c>GET /v1/capabilities</c>.</summary>
    public async ValueTask<RemoteCapabilities> GetCapabilitiesAsync(CancellationToken ct = default)
    {
        using var resp = await SendAsync(HttpMethod.Get, "/v1/capabilities", null, null, ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        return new RemoteCapabilities(
            ApiVersion: GetStr(root, "apiVersion"),
            Role: GetStr(root, "role"),
            WorkerId: GetStr(root, "workerId"),
            StorageProvider: GetStr(root, "storageProvider"),
            SdkVersion: GetStr(root, "sdkVersion"),
            MaxSyncWaitTimeoutMs: GetInt(root, "maxSyncWaitTimeoutMs"),
            InlineResultMaxBytes: GetInt(root, "inlineResultMaxBytes"),
            Features: GetStringArray(root, "features"));
    }

    /// <summary>Queries <c>GET /v1/spiders</c>.</summary>
    public async ValueTask<IReadOnlyList<RemoteSpiderSummary>> ListSpidersAsync(CancellationToken ct = default)
    {
        using var resp = await SendAsync(HttpMethod.Get, "/v1/spiders", null, null, ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        using var doc = JsonDocument.Parse(json);
        var items = new List<RemoteSpiderSummary>();
        if (doc.RootElement.TryGetProperty("items", out var arr) && arr.ValueKind == JsonValueKind.Array)
        {
            foreach (var elem in arr.EnumerateArray())
            {
                items.Add(new RemoteSpiderSummary(
                    GetStr(elem, "spiderId"),
                    GetStr(elem, "packageId"),
                    GetOptStr(elem, "activeVersion"),
                    GetOptStr(elem, "activeContentHash"),
                    GetStr(elem, "state"),
                    ParseOperationsArray(elem, "operations")));
            }
        }

        return items;
    }

    /// <summary>Queries <c>GET /v1/spiders/{spiderId}/operations</c>.</summary>
    public async ValueTask<RemoteSpiderOperations> GetSpiderOperationsAsync(string spiderId, CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Get,
            $"/v1/spiders/{Uri.EscapeDataString(spiderId)}/operations",
            null,
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        return new RemoteSpiderOperations(
            GetStr(root, "spiderId"),
            GetStr(root, "packageId"),
            GetStr(root, "version"),
            GetStr(root, "contentHash"),
            ParseOperationsArray(root, "operations"));
    }

    /// <summary>Invokes <c>POST /v1/spiders/{spiderId}/operations/{operationName}/invoke</c> returning 200 or 202 response.</summary>
    public async ValueTask<RemoteInvocationResponse> InvokeOperationAsync(
        string spiderId,
        string operationName,
        RemoteInvokeRequest? request = null,
        CancellationToken ct = default)
    {
        var req = request ?? new RemoteInvokeRequest();
        var body = new
        {
            input = req.Input,
            businessKey = req.BusinessKey,
            sourceId = req.SourceId,
            waitTimeoutMs = req.WaitTimeoutMs,
            maxAttempts = req.MaxAttempts,
            version = req.Version,
        };
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/spiders/{Uri.EscapeDataString(spiderId)}/operations/{Uri.EscapeDataString(operationName)}/invoke",
            body,
            req.IdempotencyKey,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return ParseInvocation(json, (int)resp.StatusCode);
    }

    /// <summary>Queries live authoritative state via <c>GET /v1/invocations/{invocationId}</c>.</summary>
    public async ValueTask<RemoteInvocationResponse> GetInvocationAsync(string invocationId, CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Get,
            $"/v1/invocations/{Uri.EscapeDataString(invocationId)}",
            null,
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return ParseInvocation(json, (int)resp.StatusCode);
    }

    /// <summary>Creates a new Run via <c>POST /v1/runs</c>.</summary>
    public async ValueTask<RemoteRunView> CreateRunAsync(RemoteCreateRunRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var body = new
        {
            spiderId = request.SpiderId,
            version = request.Version,
            solutionId = request.SolutionId,
            isContinuous = request.IsContinuous,
            seal = request.Seal,
            producerId = request.ProducerId,
            initialTasks = request.InitialTasks,
        };
        using var resp = await SendAsync(HttpMethod.Post, "/v1/runs", body, request.IdempotencyKey, ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return ParseRunView(json);
    }

    /// <summary>Queries <c>GET /v1/runs/{runId}</c>.</summary>
    public async ValueTask<RemoteRunView> GetRunAsync(string runId, CancellationToken ct = default)
    {
        using var resp = await SendAsync(HttpMethod.Get, $"/v1/runs/{Uri.EscapeDataString(runId)}", null, null, ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return ParseRunView(json);
    }

    /// <summary>Queries <c>GET /v1/runs/{runId}/progress</c>.</summary>
    public async ValueTask<RemoteRunProgress> GetRunProgressAsync(string runId, CancellationToken ct = default)
    {
        using var resp = await SendAsync(HttpMethod.Get, $"/v1/runs/{Uri.EscapeDataString(runId)}/progress", null, null, ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteRunProgress>(json, WebJson)!;
    }

    /// <summary>Submits a batch of tasks (and optional producer seal) via <c>POST /v1/runs/{runId}/tasks</c>.</summary>
    public async ValueTask<RemoteSubmitTasksResponse> SubmitRunTasksAsync(
        string runId,
        IReadOnlyList<RemoteTaskInput>? tasks,
        bool seal = false,
        string? producerId = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        var body = new { tasks, seal, producerId };
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/runs/{Uri.EscapeDataString(runId)}/tasks",
            body,
            idempotencyKey,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteSubmitTasksResponse>(json, WebJson)!;
    }

    /// <summary>Queries tasks for a Run with BusinessKey/State/Source/Operation filtering and keyset cursor pagination.</summary>
    public async ValueTask<RemotePagedResult<RemoteTaskView>> QueryRunTasksAsync(
        string runId,
        string? businessKey = null,
        string? sourceId = null,
        string? operation = null,
        string? state = null,
        string? cursor = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        var query = BuildQuery(
            ("businessKey", businessKey),
            ("sourceId", sourceId),
            ("operation", operation),
            ("state", state),
            ("cursor", cursor),
            ("limit", limit.ToString(CultureInfo.InvariantCulture)));
        using var resp = await SendAsync(
            HttpMethod.Get,
            $"/v1/runs/{Uri.EscapeDataString(runId)}/tasks{query}",
            null,
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemotePagedResult<RemoteTaskView>>(json, WebJson)!;
    }

    /// <summary>Queries persisted results for a Run with keyset cursor pagination.</summary>
    public async ValueTask<RemotePagedResult<RemoteResultView>> QueryRunResultsAsync(
        string runId,
        string? taskId = null,
        string? businessKey = null,
        string? cursor = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        var query = BuildQuery(
            ("taskId", taskId),
            ("businessKey", businessKey),
            ("cursor", cursor),
            ("limit", limit.ToString(CultureInfo.InvariantCulture)));
        using var resp = await SendAsync(
            HttpMethod.Get,
            $"/v1/runs/{Uri.EscapeDataString(runId)}/results{query}",
            null,
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemotePagedResult<RemoteResultView>>(json, WebJson)!;
    }

    /// <summary>Pauses a Run via <c>POST /v1/runs/{runId}/pause</c>.</summary>
    public async ValueTask<RemoteControlOperation> PauseRunAsync(
        string runId,
        string mode = "GracefulDrain",
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/runs/{Uri.EscapeDataString(runId)}/pause",
            new { mode, expectedRevision },
            idempotencyKey,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteControlOperation>(json, WebJson)!;
    }

    /// <summary>Resumes a Run via <c>POST /v1/runs/{runId}/resume</c>.</summary>
    public async ValueTask<RemoteControlOperation> ResumeRunAsync(
        string runId,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/runs/{Uri.EscapeDataString(runId)}/resume",
            new { expectedRevision },
            idempotencyKey,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteControlOperation>(json, WebJson)!;
    }

    /// <summary>Cancels a Run via <c>POST /v1/runs/{runId}/cancel</c>.</summary>
    public async ValueTask<RemoteControlOperation> CancelRunAsync(
        string runId,
        long? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/runs/{Uri.EscapeDataString(runId)}/cancel",
            new { expectedRevision },
            idempotencyKey,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteControlOperation>(json, WebJson)!;
    }

    /// <summary>Queries immutable historical Attempts via <c>GET /v1/tasks/{taskId}/attempts</c>.</summary>
    public async ValueTask<IReadOnlyList<RemoteTaskAttemptView>> GetTaskAttemptsAsync(string taskId, CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Get,
            $"/v1/tasks/{Uri.EscapeDataString(taskId)}/attempts",
            null,
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.TryGetProperty("items", out var itemsElem))
        {
            return JsonSerializer.Deserialize<RemoteTaskAttemptView[]>(itemsElem.GetRawText(), WebJson) ?? [];
        }

        return [];
    }

    /// <summary>Replays a failed/dead task via <c>POST /v1/tasks/{taskId}/replay</c>.</summary>
    public async ValueTask<RemoteReplayTaskResponse> ReplayTaskAsync(
        string taskId,
        int additionalAttempts = 1,
        string? auditReason = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/tasks/{Uri.EscapeDataString(taskId)}/replay",
            new { additionalAttempts, auditReason },
            idempotencyKey,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteReplayTaskResponse>(json, WebJson)!;
    }

    /// <summary>Streams real Server-Sent Events from <c>GET /v1/runs/{runId}/events</c> supporting <c>Last-Event-ID</c> resume.</summary>
    public async IAsyncEnumerable<RemoteRunEvent> WatchRunEventsSseAsync(
        string runId,
        long? lastEventId = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, $"/v1/runs/{Uri.EscapeDataString(runId)}/events");
        req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
        ApplyAuthHeader(req);
        if (lastEventId.HasValue && lastEventId.Value > 0)
        {
            req.Headers.TryAddWithoutValidation("Last-Event-ID", lastEventId.Value.ToString(CultureInfo.InvariantCulture));
        }

        using var resp = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (!resp.IsSuccessStatusCode)
        {
            var errBody = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            throw ParseApiException((int)resp.StatusCode, errBody);
        }

        await using var stream = await resp.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using var reader = new StreamReader(stream, Encoding.UTF8);

        string? currentId = null;
        string? currentEvent = null;
        var dataLines = new StringBuilder();

        while (!ct.IsCancellationRequested)
        {
            var line = await reader.ReadLineAsync(ct).ConfigureAwait(false);
            if (line is null)
            {
                break;
            }

            if (line.Length == 0)
            {
                if (dataLines.Length > 0 || !string.IsNullOrEmpty(currentEvent))
                {
                    var data = dataLines.ToString();
                    var eventName = currentEvent ?? "message";
                    long seq = 0;
                    _ = long.TryParse(currentId, NumberStyles.Integer, CultureInfo.InvariantCulture, out seq);

                    var isSnapshot = string.Equals(eventName, "snapshot", StringComparison.OrdinalIgnoreCase);
                    var isResync = string.Equals(eventName, "resync_required", StringComparison.OrdinalIgnoreCase);
                    var effectiveType = eventName;
                    var effectivePayload = data;
                    var occurredAt = DateTimeOffset.UtcNow;

                    if (string.Equals(eventName, "delta", StringComparison.OrdinalIgnoreCase) && !string.IsNullOrWhiteSpace(data))
                    {
                        try
                        {
                            using var doc = JsonDocument.Parse(data);
                            var root = doc.RootElement;
                            if (root.TryGetProperty("eventSeq", out var seqProp))
                            {
                                seq = seqProp.GetInt64();
                            }

                            if (root.TryGetProperty("eventType", out var typeProp) && typeProp.ValueKind == JsonValueKind.String)
                            {
                                effectiveType = typeProp.GetString() ?? eventName;
                            }

                            if (root.TryGetProperty("payload", out var payloadProp))
                            {
                                effectivePayload = payloadProp.GetRawText();
                            }

                            if (root.TryGetProperty("occurredAtUtc", out var tsProp) &&
                                tsProp.ValueKind == JsonValueKind.String &&
                                DateTimeOffset.TryParse(tsProp.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedTs))
                            {
                                occurredAt = parsedTs;
                            }
                        }
                        catch (JsonException)
                        {
                            // Keep raw data if non-JSON.
                        }
                    }

                    yield return new RemoteRunEvent(seq, runId, effectiveType, effectivePayload, occurredAt, isSnapshot, isResync);
                }

                currentId = null;
                currentEvent = null;
                dataLines.Clear();
                continue;
            }

            if (line.StartsWith(':'))
            {
                // Heartbeat comment.
                continue;
            }

            if (line.StartsWith("id:", StringComparison.Ordinal))
            {
                currentId = line[3..].Trim();
            }
            else if (line.StartsWith("event:", StringComparison.Ordinal))
            {
                currentEvent = line[6..].Trim();
            }
            else if (line.StartsWith("data:", StringComparison.Ordinal))
            {
                if (dataLines.Length > 0)
                {
                    dataLines.Append('\n');
                }

                dataLines.Append(line[5..].TrimStart());
            }
        }
    }

    // ==================== D07 Development Session Helpers ====================

    /// <summary>Creates an isolated development session via <c>POST /v1/dev/sessions</c>.</summary>
    public async ValueTask<RemoteDevSession> CreateDevSessionAsync(
        string? developerId = null,
        string? requestedSessionId = null,
        int? ttlMinutes = null,
        CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Post,
            "/v1/dev/sessions",
            new { developerId, requestedSessionId, ttlMinutes },
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteDevSession>(json, WebJson)!;
    }

    /// <summary>Uploads a <c>.spider</c> ZIP archive to <c>POST /v1/dev/sessions/{sessionId}/packages</c>.</summary>
    public async ValueTask<RemoteDevPackageUploadResult> UploadDevPackageArchiveAsync(
        string sessionId,
        string spiderArchivePath,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spiderArchivePath);
        var bytes = await File.ReadAllBytesAsync(spiderArchivePath, ct).ConfigureAwait(false);
        using var req = new HttpRequestMessage(HttpMethod.Post, $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId)}/packages")
        {
            Content = new ByteArrayContent(bytes),
        };
        req.Content.Headers.ContentType = new MediaTypeHeaderValue("application/zip");
        ApplyAuthHeader(req);

        using var resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
        var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        if ((int)resp.StatusCode is 200 or 422)
        {
            return JsonSerializer.Deserialize<RemoteDevPackageUploadResult>(body, WebJson)!;
        }

        throw ParseApiException((int)resp.StatusCode, body);
    }

    /// <summary>Invokes an operation strictly inside an isolated development session via <c>POST /v1/dev/sessions/{sessionId}/invoke</c>.</summary>
    public async ValueTask<RemoteDevInvokeResult> InvokeDevSessionAsync(
        string sessionId,
        string spiderId,
        string operationName,
        object? input = null,
        CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Post,
            $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId)}/invoke",
            new { spiderId, operationName, input },
            null,
            ct).ConfigureAwait(false);
        var json = await ReadSuccessJsonAsync(resp, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<RemoteDevInvokeResult>(json, WebJson)!;
    }

    /// <summary>Closes an isolated development session via <c>DELETE /v1/dev/sessions/{sessionId}</c>.</summary>
    public async ValueTask CloseDevSessionAsync(string sessionId, CancellationToken ct = default)
    {
        using var resp = await SendAsync(
            HttpMethod.Delete,
            $"/v1/dev/sessions/{Uri.EscapeDataString(sessionId)}",
            null,
            null,
            ct).ConfigureAwait(false);
        if (!resp.IsSuccessStatusCode)
        {
            var body = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            throw ParseApiException((int)resp.StatusCode, body);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsHttpClient)
        {
            _http.Dispose();
        }
    }

    private async Task<HttpResponseMessage> SendAsync(
        HttpMethod method,
        string relativePath,
        object? payload,
        string? idempotencyKey,
        CancellationToken ct)
    {
        using var req = new HttpRequestMessage(method, relativePath);
        ApplyAuthHeader(req);
        if (!string.IsNullOrWhiteSpace(idempotencyKey))
        {
            req.Headers.TryAddWithoutValidation("Idempotency-Key", idempotencyKey.Trim());
        }

        if (payload is not null)
        {
            var json = JsonSerializer.Serialize(payload, WebJson);
            req.Content = new StringContent(json, Encoding.UTF8, "application/json");
        }

        return await _http.SendAsync(req, ct).ConfigureAwait(false);
    }

    private void ApplyAuthHeader(HttpRequestMessage request)
    {
        if (!string.IsNullOrWhiteSpace(_bearerToken))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _bearerToken);
        }
    }

    private static async Task<string> ReadSuccessJsonAsync(HttpResponseMessage response, CancellationToken ct)
    {
        var body = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            throw ParseApiException((int)response.StatusCode, body);
        }

        return body;
    }

    private static CrawlerRemoteApiException ParseApiException(int statusCode, string body)
    {
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            return new CrawlerRemoteApiException(
                statusCode,
                GetOptStr(root, "code"),
                GetOptStr(root, "title"),
                GetOptStr(root, "detail"),
                body);
        }
        catch (JsonException)
        {
            return new CrawlerRemoteApiException(statusCode, null, null, null, body);
        }
    }

    private static RemoteInvocationResponse ParseInvocation(string json, int statusCode)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        JsonElement? result = null;
        if (root.TryGetProperty("result", out var resProp) && resProp.ValueKind != JsonValueKind.Null && resProp.ValueKind != JsonValueKind.Undefined)
        {
            result = resProp.Clone();
        }

        RemoteResultReference? resultRef = null;
        if (root.TryGetProperty("resultRef", out var refProp) && refProp.ValueKind == JsonValueKind.Object)
        {
            resultRef = JsonSerializer.Deserialize<RemoteResultReference>(refProp.GetRawText(), WebJson);
        }

        return new RemoteInvocationResponse(
            InvocationId: GetStr(root, "invocationId"),
            RunId: GetStr(root, "runId"),
            TaskId: GetStr(root, "taskId"),
            TenantId: GetStr(root, "tenantId"),
            SpiderId: GetStr(root, "spiderId"),
            SpiderVersion: GetStr(root, "spiderVersion"),
            OperationName: GetStr(root, "operationName"),
            BusinessKey: GetOptStr(root, "businessKey"),
            RunState: GetStr(root, "runState"),
            TaskState: GetStr(root, "taskState"),
            Completed: GetBool(root, "completed"),
            StatusCode: statusCode,
            PollUrl: GetOptStr(root, "pollUrl"),
            CreatedAtUtc: GetDateTimeOffset(root, "createdAtUtc"),
            CompletedAtUtc: GetOptDateTimeOffset(root, "completedAtUtc"),
            Result: result,
            ResultRef: resultRef,
            InlineTruncated: GetBool(root, "inlineTruncated"),
            ErrorCategory: GetOptStr(root, "errorCategory"),
            ErrorSummary: GetOptStr(root, "errorSummary"),
            AttemptCount: GetInt(root, "attemptCount"));
    }

    private static RemoteRunView ParseRunView(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var r = doc.RootElement;
        return new RemoteRunView(
            GetStr(r, "runId"),
            GetStr(r, "tenantId"),
            GetStr(r, "solutionId"),
            GetStr(r, "spiderId"),
            GetStr(r, "spiderVersion"),
            GetStr(r, "packageContentHash"),
            GetStr(r, "state"),
            GetLong(r, "revision"),
            GetBool(r, "isContinuous"),
            GetDateTimeOffset(r, "createdAtUtc"));
    }

    private static IReadOnlyList<RemoteOperationInfo> ParseOperationsArray(JsonElement parent, string prop)
    {
        var ops = new List<RemoteOperationInfo>();
        if (parent.TryGetProperty(prop, out var arr) && arr.ValueKind == JsonValueKind.Array)
        {
            foreach (var o in arr.EnumerateArray())
            {
                ops.Add(new RemoteOperationInfo(
                    GetStr(o, "operationId"),
                    GetStr(o, "inputType"),
                    GetStr(o, "outputType"),
                    GetInt(o, "schemaVersion"),
                    GetBool(o, "isPublic"),
                    GetStr(o, "idempotency"),
                    GetOptStr(o, "description")));
            }
        }

        return ops;
    }

    private static string BuildQuery(params (string Key, string? Value)[] parameters)
    {
        var sb = new StringBuilder();
        foreach (var (k, v) in parameters)
        {
            if (string.IsNullOrWhiteSpace(v))
            {
                continue;
            }

            sb.Append(sb.Length == 0 ? '?' : '&');
            sb.Append(Uri.EscapeDataString(k));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(v));
        }

        return sb.ToString();
    }

    private static string GetStr(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String ? p.GetString() ?? string.Empty : string.Empty;

    private static string? GetOptStr(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String ? p.GetString() : null;

    private static int GetInt(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.Number ? p.GetInt32() : 0;

    private static long GetLong(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.Number ? p.GetInt64() : 0;

    private static bool GetBool(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind is JsonValueKind.True or JsonValueKind.False && p.GetBoolean();

    private static DateTimeOffset GetDateTimeOffset(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String &&
        DateTimeOffset.TryParse(p.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dto)
            ? dto
            : default;

    private static DateTimeOffset? GetOptDateTimeOffset(JsonElement e, string name) =>
        e.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String &&
        DateTimeOffset.TryParse(p.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dto)
            ? dto
            : null;

    private static string[] GetStringArray(JsonElement e, string name)
    {
        if (!e.TryGetProperty(name, out var arr) || arr.ValueKind != JsonValueKind.Array)
        {
            return [];
        }

        var list = new List<string>();
        foreach (var item in arr.EnumerateArray())
        {
            if (item.ValueKind == JsonValueKind.String && item.GetString() is { } s)
            {
                list.Add(s);
            }
        }

        return [.. list];
    }
}
