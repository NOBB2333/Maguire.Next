using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Identifiers;

namespace Crawler.Assets.Catalog;

/// <summary>
/// Thread-safe in-memory reference implementation of <see cref="IAssetCatalogStore"/> enforcing identical
/// monotonic checkpoint version CAS fencing, strict per-tenant <c>(TenantId, ContentSha256)</c> CAS deduplication,
/// scoped HTTP URL validator lookup, and atomic refcount-zero deletion semantics for unit and embedded scenarios.
/// </summary>
public sealed class InMemoryAssetCatalogStore : IAssetCatalogStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string TenantId, string AssetId), AssetCheckpointRecord> _checkpoints = new();
    private readonly Dictionary<string, AssetObjectRecord> _objectsById = new(StringComparer.Ordinal);
    private readonly Dictionary<(string TenantId, string Sha256), string> _objectIdByTenantSha = new();
    private readonly Dictionary<string, AssetReferenceRecord> _referencesById = new(StringComparer.Ordinal);
    private readonly Dictionary<(string TenantId, string SourceId, string AuthScope, string CanonicalUrl), AssetUrlValidatorRecord> _validators = new();
    private readonly Dictionary<(string StoreId, string ObjectKey), PendingObjectDeleteRecord> _pendingDeletes = new();

    /// <inheritdoc />
    public ValueTask<AssetCheckpointRecord?> GetCheckpointAsync(
        TenantId tenantId,
        AssetId assetId,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        if (!assetId.IsValid)
        {
            throw new ArgumentException("AssetId must be initialized.", nameof(assetId));
        }

        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_checkpoints.TryGetValue((tenantId.Value, assetId.Value), out var cp) ? cp : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> SaveCheckpointAsync(AssetCheckpointRecord checkpoint, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        if (!checkpoint.AssetId.IsValid)
        {
            throw new ArgumentException("Checkpoint AssetId must be initialized.", nameof(checkpoint));
        }

        if (!checkpoint.TenantId.IsValid)
        {
            throw new ArgumentException("Checkpoint TenantId must be initialized.", nameof(checkpoint));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(checkpoint.FlushedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(checkpoint.Version);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var cpKey = (checkpoint.TenantId.Value, checkpoint.AssetId.Value);
            if (_checkpoints.TryGetValue(cpKey, out var existing) &&
                existing.Version >= checkpoint.Version)
            {
                return ValueTask.FromResult(false);
            }

            _checkpoints[cpKey] = checkpoint with
            {
                UpdatedAtUtc = checkpoint.UpdatedAtUtc.ToUniversalTime(),
                LastModified = checkpoint.LastModified?.ToUniversalTime(),
            };
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask DeleteCheckpointAsync(TenantId tenantId, AssetId assetId, CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        if (!assetId.IsValid)
        {
            throw new ArgumentException("AssetId must be initialized.", nameof(assetId));
        }

        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _checkpoints.Remove((tenantId.Value, assetId.Value));
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<AssetPublishResult> PublishObjectAndReferenceAsync(
        AssetObjectRecord candidateObject,
        AssetReferenceRecord reference,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(candidateObject);
        ArgumentNullException.ThrowIfNull(reference);
        if (!candidateObject.TenantId.IsValid || !reference.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized on both object and reference.");
        }

        if (candidateObject.TenantId != reference.TenantId)
        {
            throw new ArgumentException(
                "Cross-tenant asset publication is strictly forbidden: object and reference TenantId must match.");
        }

        var normalizedSha = candidateObject.ContentSha256.Trim().ToLowerInvariant();
        ArgumentException.ThrowIfNullOrWhiteSpace(normalizedSha);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var casKey = (candidateObject.TenantId.Value, normalizedSha);
            AssetObjectRecord winningObject;
            bool createdNew;

            if (_objectIdByTenantSha.TryGetValue(casKey, out var existingId) &&
                _objectsById.TryGetValue(existingId, out var existingObj))
            {
                winningObject = existingObj;
                createdNew = false;
            }
            else
            {
                winningObject = candidateObject with
                {
                    ContentSha256 = normalizedSha,
                    CreatedAtUtc = candidateObject.CreatedAtUtc.ToUniversalTime(),
                    RetentionUntilUtc = candidateObject.RetentionUntilUtc?.ToUniversalTime(),
                };
                _objectsById[winningObject.ObjectId] = winningObject;
                _objectIdByTenantSha[casKey] = winningObject.ObjectId;
                createdNew = true;
            }

            var resolvedRef = reference with
            {
                ObjectId = winningObject.ObjectId,
                CreatedAtUtc = reference.CreatedAtUtc.ToUniversalTime(),
            };
            _referencesById.TryAdd(resolvedRef.ReferenceId, resolvedRef);

            return ValueTask.FromResult(new AssetPublishResult(winningObject, resolvedRef, createdNew));
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetObjectRecord?> TryAddReferenceToExistingObjectAsync(
        string objectId,
        TenantId tenantId,
        AssetReferenceRecord reference,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentNullException.ThrowIfNull(reference);
        if (reference.TenantId != tenantId)
        {
            throw new ArgumentException("Reference TenantId must match target TenantId.", nameof(reference));
        }

        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (!_objectsById.TryGetValue(objectId, out var existingObj) || existingObj.TenantId != tenantId)
            {
                return ValueTask.FromResult<AssetObjectRecord?>(null);
            }

            var resolvedRef = reference with
            {
                ObjectId = existingObj.ObjectId,
                CreatedAtUtc = reference.CreatedAtUtc.ToUniversalTime(),
            };
            _referencesById.TryAdd(resolvedRef.ReferenceId, resolvedRef);
            return ValueTask.FromResult<AssetObjectRecord?>(existingObj);
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetObjectRecord?> FindObjectByHashAsync(
        TenantId tenantId,
        string contentSha256,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(contentSha256);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var casKey = (tenantId.Value, contentSha256.Trim().ToLowerInvariant());
            if (_objectIdByTenantSha.TryGetValue(casKey, out var id) && _objectsById.TryGetValue(id, out var obj))
            {
                return ValueTask.FromResult<AssetObjectRecord?>(obj);
            }

            return ValueTask.FromResult<AssetObjectRecord?>(null);
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetObjectRecord?> GetObjectAsync(string objectId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            return ValueTask.FromResult(_objectsById.TryGetValue(objectId, out var obj) ? obj : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> IsObjectKeyCommittedAsync(string storeId, string objectKey, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(objectKey);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            foreach (var obj in _objectsById.Values)
            {
                if (string.Equals(obj.StoreId, storeId, StringComparison.Ordinal) &&
                    string.Equals(obj.ObjectKey, objectKey, StringComparison.Ordinal))
                {
                    return ValueTask.FromResult(true);
                }
            }

            return ValueTask.FromResult(false);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByObjectAsync(
        string objectId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var matches = _referencesById.Values
                .Where(r => string.Equals(r.ObjectId, objectId, StringComparison.Ordinal))
                .OrderBy(static r => r.CreatedAtUtc)
                .ThenBy(static r => r.ReferenceId, StringComparer.Ordinal)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<AssetReferenceRecord>>(matches);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByRunAsync(
        TenantId tenantId,
        RunId runId,
        GlobalTaskId? taskId = null,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var matches = _referencesById.Values
                .Where(r =>
                    r.TenantId == tenantId &&
                    r.RunId == runId &&
                    (taskId is null || !taskId.Value.IsValid || r.TaskId == taskId))
                .OrderBy(static r => r.CreatedAtUtc)
                .ThenBy(static r => r.ReferenceId, StringComparer.Ordinal)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<AssetReferenceRecord>>(matches);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> DeleteReferenceAsync(string referenceId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(referenceId);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            return ValueTask.FromResult(_referencesById.Remove(referenceId));
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetUrlValidatorRecord?> GetUrlValidatorAsync(
        TenantId tenantId,
        string sourceId,
        string authScope,
        string canonicalUrl,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(authScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(canonicalUrl);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var key = (tenantId.Value, sourceId, authScope, canonicalUrl);
            return ValueTask.FromResult(_validators.TryGetValue(key, out var v) ? v : null);
        }
    }

    /// <inheritdoc />
    public ValueTask UpsertUrlValidatorAsync(AssetUrlValidatorRecord validator, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(validator);
        if (!validator.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(validator));
        }

        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var key = (validator.TenantId.Value, validator.SourceId, validator.AuthScope, validator.CanonicalUrl);
            _validators[key] = validator with
            {
                LastModified = validator.LastModified?.ToUniversalTime(),
                UpdatedAtUtc = validator.UpdatedAtUtc.ToUniversalTime(),
            };
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<AssetObjectRecord>> ListExpiredUnreferencedObjectsAsync(
        DateTimeOffset nowUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();
        var utcNow = nowUtc.ToUniversalTime();

        lock (_gate)
        {
            var referencedIds = new HashSet<string>(_referencesById.Values.Select(static r => r.ObjectId), StringComparer.Ordinal);
            var expired = _objectsById.Values
                .Where(o => (!o.RetentionUntilUtc.HasValue || o.RetentionUntilUtc.Value <= utcNow) && !referencedIds.Contains(o.ObjectId))
                .OrderBy(static o => o.CreatedAtUtc)
                .ThenBy(static o => o.ObjectId, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<AssetObjectRecord>>(expired);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> IsStagingKeyOrUploadActiveInCheckpointAsync(
        string? stagingKey,
        string? multipartUploadId,
        CancellationToken ct = default)
    {
        var hasStaging = !string.IsNullOrWhiteSpace(stagingKey);
        var hasUpload = !string.IsNullOrWhiteSpace(multipartUploadId);
        if (!hasStaging && !hasUpload)
        {
            return ValueTask.FromResult(false);
        }

        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            foreach (var cp in _checkpoints.Values)
            {
                if ((hasStaging && string.Equals(cp.StagingKey, stagingKey, StringComparison.Ordinal)) ||
                    (hasUpload && string.Equals(cp.MultipartUploadId, multipartUploadId, StringComparison.Ordinal)))
                {
                    return ValueTask.FromResult(true);
                }
            }

            return ValueTask.FromResult(false);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> TryDeleteUnreferencedObjectAsync(string objectId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (!_objectsById.TryGetValue(objectId, out var obj))
            {
                return ValueTask.FromResult(false);
            }

            foreach (var r in _referencesById.Values)
            {
                if (string.Equals(r.ObjectId, objectId, StringComparison.Ordinal))
                {
                    return ValueTask.FromResult(false);
                }
            }

            _pendingDeletes.TryAdd(
                (obj.StoreId, obj.ObjectKey),
                new PendingObjectDeleteRecord(obj.StoreId, obj.ObjectKey, DateTimeOffset.UtcNow));

            _objectsById.Remove(objectId);
            _objectIdByTenantSha.Remove((obj.TenantId.Value, obj.ContentSha256));

            // Null out any URL validator referencing this deleted object (mirrors ON DELETE SET NULL).
            var validatorKeysToNull = new List<(string, string, string, string)>();
            foreach (var kvp in _validators)
            {
                if (string.Equals(kvp.Value.ObjectId, objectId, StringComparison.Ordinal))
                {
                    validatorKeysToNull.Add(kvp.Key);
                }
            }

            for (var i = 0; i < validatorKeysToNull.Count; i++)
            {
                var k = validatorKeysToNull[i];
                _validators[k] = _validators[k] with { ObjectId = null };
            }

            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<PendingObjectDeleteRecord>> ListPendingDeletesAsync(
        string storeId,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var list = _pendingDeletes.Values
                .Where(p => string.Equals(p.StoreId, storeId, StringComparison.Ordinal))
                .OrderBy(static p => p.DeletedAtUtc)
                .ThenBy(static p => p.ObjectKey, StringComparer.Ordinal)
                .Take(limit)
                .ToArray();
            return ValueTask.FromResult<IReadOnlyList<PendingObjectDeleteRecord>>(list);
        }
    }

    /// <inheritdoc />
    public ValueTask CompletePendingDeleteAsync(
        string storeId,
        string objectKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(objectKey);
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            _pendingDeletes.Remove((storeId, objectKey));
        }

        return ValueTask.CompletedTask;
    }
}
