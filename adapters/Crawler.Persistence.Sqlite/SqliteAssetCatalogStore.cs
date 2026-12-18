using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Identifiers;
using Microsoft.Data.Sqlite;

namespace Crawler.Persistence.Sqlite;

/// <summary>
/// Authoritative single-node SQLite WAL implementation of <see cref="IAssetCatalogStore"/> executing monotonic
/// version-guarded checkpoints, strict per-tenant atomic CAS deduplication (<c>INSERT OR IGNORE</c> + re-select),
/// scoped HTTP conditional URL validators, and refcount-verified orphan deletion inside <c>BEGIN IMMEDIATE</c> transactions
/// (TECHNICAL-SPEC.md §11.2, §12.5.2, R09).
/// </summary>
public sealed class SqliteAssetCatalogStore : IAssetCatalogStore, IDisposable
{
    private readonly SqliteConnectionContext _context;
    private readonly bool _ownsContext;

    /// <summary>Initializes a standalone <see cref="SqliteAssetCatalogStore"/> owning its SQLite WAL write gate.</summary>
    public SqliteAssetCatalogStore(SqlitePersistenceOptions options)
    {
        _context = new SqliteConnectionContext(options);
        _ownsContext = true;
    }

    internal SqliteAssetCatalogStore(SqliteConnectionContext sharedContext, bool ownsContext)
    {
        ArgumentNullException.ThrowIfNull(sharedContext);
        _context = sharedContext;
        _ownsContext = ownsContext;
    }

    /// <summary>Applies SQLite WAL PRAGMAs and idempotent V001–V004 migrations.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new SqliteMigrationRunner(_context).MigrateAsync(ct);

    /// <inheritdoc />
    public async ValueTask<AssetCheckpointRecord?> GetCheckpointAsync(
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

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT asset_id, tenant_id, source_id, canonical_url, strong_etag, last_modified_utc,
                           total_bytes, flushed_bytes, staging_key, staging_file_path, multipart_upload_id,
                           uploaded_parts_json, chunk_digests_json, version, updated_at_utc
                    FROM assets_checkpoint
                    WHERE tenant_id = @tenant_id AND asset_id = @asset_id
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                cmd.Parameters.AddWithValue("@asset_id", assetId.Value);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadCheckpoint(reader) : null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> SaveCheckpointAsync(AssetCheckpointRecord checkpoint, CancellationToken ct = default)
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

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO assets_checkpoint (
                        asset_id, tenant_id, source_id, canonical_url, strong_etag, last_modified_utc,
                        total_bytes, flushed_bytes, staging_key, staging_file_path, multipart_upload_id,
                        uploaded_parts_json, chunk_digests_json, version, updated_at_utc
                    )
                    VALUES (
                        @asset_id, @tenant_id, @source_id, @canonical_url, @strong_etag, @last_modified_utc,
                        @total_bytes, @flushed_bytes, @staging_key, @staging_file_path, @multipart_upload_id,
                        @uploaded_parts_json, @chunk_digests_json, @version, @updated_at_utc
                    )
                    ON CONFLICT(tenant_id, asset_id) DO UPDATE SET
                        source_id = excluded.source_id,
                        canonical_url = excluded.canonical_url,
                        strong_etag = excluded.strong_etag,
                        last_modified_utc = excluded.last_modified_utc,
                        total_bytes = excluded.total_bytes,
                        flushed_bytes = excluded.flushed_bytes,
                        staging_key = excluded.staging_key,
                        staging_file_path = excluded.staging_file_path,
                        multipart_upload_id = excluded.multipart_upload_id,
                        uploaded_parts_json = excluded.uploaded_parts_json,
                        chunk_digests_json = excluded.chunk_digests_json,
                        version = excluded.version,
                        updated_at_utc = excluded.updated_at_utc
                    WHERE assets_checkpoint.version < excluded.version;
                    """;
                cmd.Parameters.AddWithValue("@asset_id", checkpoint.AssetId.Value);
                cmd.Parameters.AddWithValue("@tenant_id", checkpoint.TenantId.Value);
                cmd.Parameters.AddWithValue("@source_id", checkpoint.SourceId);
                cmd.Parameters.AddWithValue("@canonical_url", checkpoint.CanonicalUrl);
                cmd.Parameters.AddWithValue("@strong_etag", (object?)checkpoint.StrongETag ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@last_modified_utc", checkpoint.LastModified.HasValue ? checkpoint.LastModified.Value.ToUniversalTime().UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@total_bytes", checkpoint.TotalBytes.HasValue ? checkpoint.TotalBytes.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("@flushed_bytes", checkpoint.FlushedBytes);
                cmd.Parameters.AddWithValue("@staging_key", (object?)checkpoint.StagingKey ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@staging_file_path", (object?)checkpoint.StagingFilePath ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@multipart_upload_id", (object?)checkpoint.MultipartUploadId ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@uploaded_parts_json", string.IsNullOrWhiteSpace(checkpoint.UploadedPartsJson) ? "[]" : checkpoint.UploadedPartsJson);
                cmd.Parameters.AddWithValue("@chunk_digests_json", string.IsNullOrWhiteSpace(checkpoint.RunningHashOrChunkDigestsJson) ? "[]" : checkpoint.RunningHashOrChunkDigestsJson);
                cmd.Parameters.AddWithValue("@version", checkpoint.Version);
                cmd.Parameters.AddWithValue("@updated_at_utc", checkpoint.UpdatedAtUtc.ToUniversalTime().UtcTicks);

                var rows = await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                return rows == 1;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DeleteCheckpointAsync(TenantId tenantId, AssetId assetId, CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        if (!assetId.IsValid)
        {
            throw new ArgumentException("AssetId must be initialized.", nameof(assetId));
        }

        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM assets_checkpoint WHERE tenant_id = @tenant_id AND asset_id = @asset_id;";
                cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                cmd.Parameters.AddWithValue("@asset_id", assetId.Value);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AssetPublishResult> PublishObjectAndReferenceAsync(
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

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                var createdTicks = candidateObject.CreatedAtUtc.ToUniversalTime().UtcTicks;
                object retentionParam = candidateObject.RetentionUntilUtc.HasValue
                    ? candidateObject.RetentionUntilUtc.Value.ToUniversalTime().UtcTicks
                    : DBNull.Value;

                int inserted;
                await using (var insertObj = conn.CreateCommand())
                {
                    insertObj.Transaction = tx;
                    insertObj.CommandText =
                        """
                        INSERT OR IGNORE INTO assets_object (
                            object_id, tenant_id, store_id, object_key,
                            sha256_hex, byte_length, content_type, version_tag, created_at_utc,
                            content_sha256, size_bytes, media_type, durability_class, etag, retention_until_utc
                        )
                        VALUES (
                            @object_id, @tenant_id, @store_id, @object_key,
                            @sha256, @size_bytes, @media_type, @etag, @created_at_utc,
                            @sha256, @size_bytes, @media_type, @durability_class, @etag, @retention_until_utc
                        );
                        """;
                    insertObj.Parameters.AddWithValue("@object_id", candidateObject.ObjectId);
                    insertObj.Parameters.AddWithValue("@tenant_id", candidateObject.TenantId.Value);
                    insertObj.Parameters.AddWithValue("@store_id", candidateObject.StoreId);
                    insertObj.Parameters.AddWithValue("@object_key", candidateObject.ObjectKey);
                    insertObj.Parameters.AddWithValue("@sha256", normalizedSha);
                    insertObj.Parameters.AddWithValue("@size_bytes", candidateObject.SizeBytes);
                    insertObj.Parameters.AddWithValue("@media_type", candidateObject.MediaType);
                    insertObj.Parameters.AddWithValue("@durability_class", (int)candidateObject.DurabilityClass);
                    insertObj.Parameters.AddWithValue("@etag", (object?)candidateObject.ETag ?? DBNull.Value);
                    insertObj.Parameters.AddWithValue("@created_at_utc", createdTicks);
                    insertObj.Parameters.AddWithValue("@retention_until_utc", retentionParam);

                    inserted = await insertObj.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                AssetObjectRecord winningObject;
                var createdNew = inserted == 1;
                if (createdNew)
                {
                    winningObject = candidateObject with
                    {
                        ContentSha256 = normalizedSha,
                        CreatedAtUtc = new DateTimeOffset(createdTicks, TimeSpan.Zero),
                        RetentionUntilUtc = candidateObject.RetentionUntilUtc?.ToUniversalTime(),
                    };
                }
                else
                {
                    await using var selectObj = conn.CreateCommand();
                    selectObj.Transaction = tx;
                    selectObj.CommandText =
                        """
                        SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                               store_id, object_key, durability_class, etag, created_at_utc, retention_until_utc
                        FROM assets_object
                        WHERE tenant_id = @tenant_id AND content_sha256 = @sha256
                        LIMIT 1;
                        """;
                    selectObj.Parameters.AddWithValue("@tenant_id", candidateObject.TenantId.Value);
                    selectObj.Parameters.AddWithValue("@sha256", normalizedSha);

                    await using var reader = await selectObj.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (!await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        throw new InvalidOperationException("CAS conflict occurred but existing object row was not found.");
                    }

                    winningObject = ReadObject(reader);
                }

                var refCreatedTicks = reference.CreatedAtUtc.ToUniversalTime().UtcTicks;
                var resolvedRef = reference with
                {
                    ObjectId = winningObject.ObjectId,
                    CreatedAtUtc = new DateTimeOffset(refCreatedTicks, TimeSpan.Zero),
                };

                await using (var insertRef = conn.CreateCommand())
                {
                    insertRef.Transaction = tx;
                    insertRef.CommandText =
                        """
                        INSERT OR IGNORE INTO assets_reference (
                            reference_id, ref_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at_utc
                        )
                        VALUES (
                            @ref_id, @ref_id, @object_id, @tenant_id, @run_id, @task_id, @source_id, @canonical_url, @created_at_utc
                        );
                        """;
                    insertRef.Parameters.AddWithValue("@ref_id", resolvedRef.ReferenceId);
                    insertRef.Parameters.AddWithValue("@object_id", resolvedRef.ObjectId);
                    insertRef.Parameters.AddWithValue("@tenant_id", resolvedRef.TenantId.Value);
                    insertRef.Parameters.AddWithValue("@run_id", resolvedRef.RunId is { IsValid: true } r ? r.Value : DBNull.Value);
                    insertRef.Parameters.AddWithValue("@task_id", resolvedRef.TaskId is { IsValid: true } t ? t.Value : DBNull.Value);
                    insertRef.Parameters.AddWithValue("@source_id", resolvedRef.SourceId);
                    insertRef.Parameters.AddWithValue("@canonical_url", resolvedRef.CanonicalUrl);
                    insertRef.Parameters.AddWithValue("@created_at_utc", refCreatedTicks);

                    await insertRef.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return new AssetPublishResult(winningObject, resolvedRef, createdNew);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> TryAddReferenceToExistingObjectAsync(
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

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                AssetObjectRecord? existingObject = null;
                await using (var selectObj = conn.CreateCommand())
                {
                    selectObj.Transaction = tx;
                    selectObj.CommandText =
                        """
                        SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                               store_id, object_key, durability_class, etag, created_at_utc, retention_until_utc
                        FROM assets_object
                        WHERE object_id = @object_id AND tenant_id = @tenant_id
                        LIMIT 1;
                        """;
                    selectObj.Parameters.AddWithValue("@object_id", objectId);
                    selectObj.Parameters.AddWithValue("@tenant_id", tenantId.Value);

                    await using var reader = await selectObj.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        existingObject = ReadObject(reader);
                    }
                }

                if (existingObject is null)
                {
                    return null;
                }

                await using (var insertRef = conn.CreateCommand())
                {
                    insertRef.Transaction = tx;
                    insertRef.CommandText =
                        """
                        INSERT OR IGNORE INTO assets_reference (
                            reference_id, ref_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at_utc
                        )
                        VALUES (
                            @ref_id, @ref_id, @object_id, @tenant_id, @run_id, @task_id, @source_id, @canonical_url, @created_at_utc
                        );
                        """;
                    insertRef.Parameters.AddWithValue("@ref_id", reference.ReferenceId);
                    insertRef.Parameters.AddWithValue("@object_id", existingObject.ObjectId);
                    insertRef.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                    insertRef.Parameters.AddWithValue("@run_id", reference.RunId is { IsValid: true } r ? r.Value : DBNull.Value);
                    insertRef.Parameters.AddWithValue("@task_id", reference.TaskId is { IsValid: true } t ? t.Value : DBNull.Value);
                    insertRef.Parameters.AddWithValue("@source_id", reference.SourceId);
                    insertRef.Parameters.AddWithValue("@canonical_url", reference.CanonicalUrl);
                    insertRef.Parameters.AddWithValue("@created_at_utc", reference.CreatedAtUtc.ToUniversalTime().UtcTicks);

                    await insertRef.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                return existingObject;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> FindObjectByHashAsync(
        TenantId tenantId,
        string contentSha256,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(contentSha256);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                           store_id, object_key, durability_class, etag, created_at_utc, retention_until_utc
                    FROM assets_object
                    WHERE tenant_id = @tenant_id AND content_sha256 = @sha256
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                cmd.Parameters.AddWithValue("@sha256", contentSha256.Trim().ToLowerInvariant());

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadObject(reader) : null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> GetObjectAsync(string objectId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                           store_id, object_key, durability_class, etag, created_at_utc, retention_until_utc
                    FROM assets_object
                    WHERE object_id = @object_id
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("@object_id", objectId);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                return await reader.ReadAsync(token).ConfigureAwait(false) ? ReadObject(reader) : null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> IsObjectKeyCommittedAsync(string storeId, string objectKey, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(objectKey);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT 1
                    FROM assets_object
                    WHERE store_id = @store_id AND object_key = @object_key
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("@store_id", storeId);
                cmd.Parameters.AddWithValue("@object_key", objectKey);
                return await cmd.ExecuteScalarAsync(token).ConfigureAwait(false) is not null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByObjectAsync(
        string objectId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT reference_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at_utc
                    FROM assets_reference
                    WHERE object_id = @object_id
                    ORDER BY created_at_utc ASC, reference_id ASC;
                    """;
                cmd.Parameters.AddWithValue("@object_id", objectId);

                var list = new List<AssetReferenceRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(ReadReference(reader));
                }

                return (IReadOnlyList<AssetReferenceRecord>)list;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByRunAsync(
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

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = taskId is { IsValid: true }
                    ? """
                      SELECT reference_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at_utc
                      FROM assets_reference
                      WHERE tenant_id = @tenant_id AND run_id = @run_id AND task_id = @task_id
                      ORDER BY created_at_utc ASC, reference_id ASC;
                      """
                    : """
                      SELECT reference_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at_utc
                      FROM assets_reference
                      WHERE tenant_id = @tenant_id AND run_id = @run_id
                      ORDER BY created_at_utc ASC, reference_id ASC;
                      """;
                cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                cmd.Parameters.AddWithValue("@run_id", runId.Value);
                if (taskId is { IsValid: true } tid)
                {
                    cmd.Parameters.AddWithValue("@task_id", tid.Value);
                }

                var list = new List<AssetReferenceRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(ReadReference(reader));
                }

                return (IReadOnlyList<AssetReferenceRecord>)list;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteReferenceAsync(string referenceId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(referenceId);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM assets_reference WHERE reference_id = @ref_id;";
                cmd.Parameters.AddWithValue("@ref_id", referenceId);
                return await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) > 0;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AssetUrlValidatorRecord?> GetUrlValidatorAsync(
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

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT tenant_id, source_id, auth_scope, canonical_url, etag, last_modified_utc, object_id, updated_at_utc
                    FROM assets_url_validator
                    WHERE tenant_id = @tenant_id
                      AND source_id = @source_id
                      AND auth_scope = @auth_scope
                      AND canonical_url = @canonical_url
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                cmd.Parameters.AddWithValue("@source_id", sourceId);
                cmd.Parameters.AddWithValue("@auth_scope", authScope);
                cmd.Parameters.AddWithValue("@canonical_url", canonicalUrl);

                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                if (!await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    return null;
                }

                return new AssetUrlValidatorRecord(
                    TenantId: new TenantId(reader.GetString(0)),
                    SourceId: reader.GetString(1),
                    AuthScope: reader.GetString(2),
                    CanonicalUrl: reader.GetString(3),
                    ETag: reader.IsDBNull(4) ? null : reader.GetString(4),
                    LastModified: reader.IsDBNull(5) ? null : new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
                    ObjectId: reader.IsDBNull(6) ? null : reader.GetString(6),
                    UpdatedAtUtc: new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero));
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask UpsertUrlValidatorAsync(AssetUrlValidatorRecord validator, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(validator);
        if (!validator.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(validator));
        }

        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    INSERT INTO assets_url_validator (
                        tenant_id, source_id, auth_scope, canonical_url, etag, last_modified_utc, object_id, updated_at_utc
                    )
                    VALUES (
                        @tenant_id, @source_id, @auth_scope, @canonical_url, @etag, @last_modified_utc, @object_id, @updated_at_utc
                    )
                    ON CONFLICT(tenant_id, source_id, auth_scope, canonical_url) DO UPDATE SET
                        etag = excluded.etag,
                        last_modified_utc = excluded.last_modified_utc,
                        object_id = excluded.object_id,
                        updated_at_utc = excluded.updated_at_utc;
                    """;
                cmd.Parameters.AddWithValue("@tenant_id", validator.TenantId.Value);
                cmd.Parameters.AddWithValue("@source_id", validator.SourceId);
                cmd.Parameters.AddWithValue("@auth_scope", validator.AuthScope);
                cmd.Parameters.AddWithValue("@canonical_url", validator.CanonicalUrl);
                cmd.Parameters.AddWithValue("@etag", (object?)validator.ETag ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@last_modified_utc", validator.LastModified.HasValue ? validator.LastModified.Value.ToUniversalTime().UtcTicks : DBNull.Value);
                cmd.Parameters.AddWithValue("@object_id", (object?)validator.ObjectId ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@updated_at_utc", validator.UpdatedAtUtc.ToUniversalTime().UtcTicks);

                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetObjectRecord>> ListExpiredUnreferencedObjectsAsync(
        DateTimeOffset nowUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        var nowTicks = nowUtc.ToUniversalTime().UtcTicks;

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT o.object_id, o.tenant_id, o.content_sha256, o.size_bytes, o.media_type,
                           o.store_id, o.object_key, o.durability_class, o.etag, o.created_at_utc, o.retention_until_utc
                    FROM assets_object o
                    WHERE (o.retention_until_utc IS NULL OR o.retention_until_utc <= @now_utc)
                      AND NOT EXISTS (SELECT 1 FROM assets_reference r WHERE r.object_id = o.object_id)
                    ORDER BY o.created_at_utc ASC, o.object_id ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@now_utc", nowTicks);
                cmd.Parameters.AddWithValue("@limit", limit);

                var list = new List<AssetObjectRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(ReadObject(reader));
                }

                return (IReadOnlyList<AssetObjectRecord>)list;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> IsStagingKeyOrUploadActiveInCheckpointAsync(
        string? stagingKey,
        string? multipartUploadId,
        CancellationToken ct = default)
    {
        var hasStaging = !string.IsNullOrWhiteSpace(stagingKey);
        var hasUpload = !string.IsNullOrWhiteSpace(multipartUploadId);
        if (!hasStaging && !hasUpload)
        {
            return false;
        }

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = hasStaging && hasUpload
                    ? "SELECT 1 FROM assets_checkpoint WHERE staging_key = @staging_key OR multipart_upload_id = @upload_id LIMIT 1;"
                    : hasStaging
                        ? "SELECT 1 FROM assets_checkpoint WHERE staging_key = @staging_key LIMIT 1;"
                        : "SELECT 1 FROM assets_checkpoint WHERE multipart_upload_id = @upload_id LIMIT 1;";
                if (hasStaging)
                {
                    cmd.Parameters.AddWithValue("@staging_key", stagingKey!);
                }

                if (hasUpload)
                {
                    cmd.Parameters.AddWithValue("@upload_id", multipartUploadId!);
                }

                return await cmd.ExecuteScalarAsync(token).ConfigureAwait(false) is not null;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryDeleteUnreferencedObjectAsync(string objectId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);

        return await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                string? storeId = null;
                string? objectKey = null;

                await using (var selectObj = conn.CreateCommand())
                {
                    selectObj.Transaction = tx;
                    selectObj.CommandText = "SELECT store_id, object_key FROM assets_object WHERE object_id = @object_id LIMIT 1;";
                    selectObj.Parameters.AddWithValue("@object_id", objectId);
                    await using var reader = await selectObj.ExecuteReaderAsync(token).ConfigureAwait(false);
                    if (await reader.ReadAsync(token).ConfigureAwait(false))
                    {
                        storeId = reader.GetString(0);
                        objectKey = reader.GetString(1);
                    }
                }

                if (storeId is null || objectKey is null)
                {
                    return false;
                }

                await using (var checkRefs = conn.CreateCommand())
                {
                    checkRefs.Transaction = tx;
                    checkRefs.CommandText = "SELECT 1 FROM assets_reference WHERE object_id = @object_id LIMIT 1;";
                    checkRefs.Parameters.AddWithValue("@object_id", objectId);
                    if (await checkRefs.ExecuteScalarAsync(token).ConfigureAwait(false) is not null)
                    {
                        return false;
                    }
                }

                await using (var enqueueDelete = conn.CreateCommand())
                {
                    enqueueDelete.Transaction = tx;
                    enqueueDelete.CommandText =
                        """
                        INSERT OR IGNORE INTO assets_pending_delete (store_id, object_key, deleted_at_utc)
                        VALUES (@store_id, @object_key, @deleted_at_utc);
                        """;
                    enqueueDelete.Parameters.AddWithValue("@store_id", storeId);
                    enqueueDelete.Parameters.AddWithValue("@object_key", objectKey);
                    enqueueDelete.Parameters.AddWithValue("@deleted_at_utc", DateTimeOffset.UtcNow.UtcTicks);
                    await enqueueDelete.ExecuteNonQueryAsync(token).ConfigureAwait(false);
                }

                await using var delCmd = conn.CreateCommand();
                delCmd.Transaction = tx;
                delCmd.CommandText =
                    """
                    DELETE FROM assets_object
                    WHERE object_id = @object_id
                      AND NOT EXISTS (SELECT 1 FROM assets_reference WHERE object_id = @object_id);
                    """;
                delCmd.Parameters.AddWithValue("@object_id", objectId);
                return await delCmd.ExecuteNonQueryAsync(token).ConfigureAwait(false) == 1;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PendingObjectDeleteRecord>> ListPendingDeletesAsync(
        string storeId,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        return await _context.ExecuteReadSnapshotAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText =
                    """
                    SELECT store_id, object_key, deleted_at_utc
                    FROM assets_pending_delete
                    WHERE store_id = @store_id
                    ORDER BY deleted_at_utc ASC, object_key ASC
                    LIMIT @limit;
                    """;
                cmd.Parameters.AddWithValue("@store_id", storeId);
                cmd.Parameters.AddWithValue("@limit", limit);

                var list = new List<PendingObjectDeleteRecord>();
                await using var reader = await cmd.ExecuteReaderAsync(token).ConfigureAwait(false);
                while (await reader.ReadAsync(token).ConfigureAwait(false))
                {
                    list.Add(new PendingObjectDeleteRecord(
                        reader.GetString(0),
                        reader.GetString(1),
                        new DateTimeOffset(reader.GetInt64(2), TimeSpan.Zero)));
                }

                return (IReadOnlyList<PendingObjectDeleteRecord>)list;
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask CompletePendingDeleteAsync(
        string storeId,
        string objectKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(objectKey);

        await _context.ExecuteWriteAsync(
            async (conn, tx, token) =>
            {
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM assets_pending_delete WHERE store_id = @store_id AND object_key = @object_key;";
                cmd.Parameters.AddWithValue("@store_id", storeId);
                cmd.Parameters.AddWithValue("@object_key", objectKey);
                await cmd.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsContext)
        {
            _context.Dispose();
        }
    }

    private static AssetCheckpointRecord ReadCheckpoint(SqliteDataReader reader) =>
        new(
            AssetId: new AssetId(reader.GetString(0)),
            TenantId: new TenantId(reader.GetString(1)),
            SourceId: reader.GetString(2),
            CanonicalUrl: reader.GetString(3),
            StrongETag: reader.IsDBNull(4) ? null : reader.GetString(4),
            LastModified: reader.IsDBNull(5) ? null : new DateTimeOffset(reader.GetInt64(5), TimeSpan.Zero),
            TotalBytes: reader.IsDBNull(6) ? null : reader.GetInt64(6),
            FlushedBytes: reader.GetInt64(7),
            StagingKey: reader.IsDBNull(8) ? null : reader.GetString(8),
            StagingFilePath: reader.IsDBNull(9) ? null : reader.GetString(9),
            MultipartUploadId: reader.IsDBNull(10) ? null : reader.GetString(10),
            UploadedPartsJson: reader.GetString(11),
            RunningHashOrChunkDigestsJson: reader.GetString(12),
            Version: reader.GetInt64(13),
            UpdatedAtUtc: new DateTimeOffset(reader.GetInt64(14), TimeSpan.Zero));

    private static AssetObjectRecord ReadObject(SqliteDataReader reader) =>
        new(
            ObjectId: reader.GetString(0),
            TenantId: new TenantId(reader.GetString(1)),
            ContentSha256: reader.GetString(2),
            SizeBytes: reader.GetInt64(3),
            MediaType: reader.GetString(4),
            StoreId: reader.GetString(5),
            ObjectKey: reader.GetString(6),
            DurabilityClass: (StorageDurabilityClass)reader.GetInt32(7),
            ETag: reader.IsDBNull(8) ? null : reader.GetString(8),
            CreatedAtUtc: new DateTimeOffset(reader.GetInt64(9), TimeSpan.Zero),
            RetentionUntilUtc: reader.IsDBNull(10) ? null : new DateTimeOffset(reader.GetInt64(10), TimeSpan.Zero));

    private static AssetReferenceRecord ReadReference(SqliteDataReader reader) =>
        new(
            ReferenceId: reader.GetString(0),
            ObjectId: reader.GetString(1),
            TenantId: new TenantId(reader.GetString(2)),
            RunId: reader.IsDBNull(3) ? null : new RunId(reader.GetString(3)),
            TaskId: reader.IsDBNull(4) ? null : new GlobalTaskId(reader.GetInt64(4)),
            SourceId: reader.GetString(5),
            CanonicalUrl: reader.GetString(6),
            CreatedAtUtc: new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero));
}
