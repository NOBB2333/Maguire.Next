using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Identifiers;
using Npgsql;
using NpgsqlTypes;

namespace Crawler.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL implementation of <see cref="IAssetCatalogStore"/> supporting monotonic version-fenced
/// download checkpoints, strict per-tenant atomic CAS deduplication (<c>ON CONFLICT (tenant_id, content_sha256) DO NOTHING</c>),
/// authorization-scoped HTTP conditional URL validators, and <c>FOR UPDATE</c> refcount-verified orphan GC
/// (TECHNICAL-SPEC.md §11.2, §12.5.2, R09).
/// </summary>
public sealed class PostgresAssetCatalogStore : IAssetCatalogStore, IAsyncDisposable, IDisposable
{
    private readonly PostgresPersistenceOptions _options;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>Initializes a standalone <see cref="PostgresAssetCatalogStore"/> owning its connection pool.</summary>
    public PostgresAssetCatalogStore(PostgresPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
        _ownsDataSource = true;
    }

    internal PostgresAssetCatalogStore(PostgresPersistenceOptions options, NpgsqlDataSource sharedDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sharedDataSource);
        _options = options;
        _dataSource = sharedDataSource;
        _ownsDataSource = false;
    }

    /// <summary>Runs advisory-lock guarded PostgreSQL V001–V004 migrations using this store's connection pool.</summary>
    public ValueTask<IReadOnlyList<string>> MigrateAsync(CancellationToken ct = default) =>
        new PostgresMigrationRunner(_options, _dataSource).MigrateAsync(ct);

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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT asset_id, tenant_id, source_id, canonical_url, strong_etag, last_modified,
                   total_bytes, flushed_bytes, staging_key, staging_file_path, multipart_upload_id,
                   uploaded_parts_json, chunk_digests_json, version, updated_at
            FROM assets.checkpoint
            WHERE tenant_id = @tenant_id AND asset_id = @asset_id
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@asset_id", assetId.Value);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return ReadCheckpoint(reader);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO assets.checkpoint (
                asset_id, tenant_id, source_id, canonical_url, strong_etag, last_modified,
                total_bytes, flushed_bytes, staging_key, staging_file_path, multipart_upload_id,
                uploaded_parts_json, chunk_digests_json, version, updated_at
            )
            VALUES (
                @asset_id, @tenant_id, @source_id, @canonical_url, @strong_etag, @last_modified,
                @total_bytes, @flushed_bytes, @staging_key, @staging_file_path, @multipart_upload_id,
                @uploaded_parts_json, @chunk_digests_json, @version, @updated_at
            )
            ON CONFLICT (tenant_id, asset_id) DO UPDATE SET
                source_id = EXCLUDED.source_id,
                canonical_url = EXCLUDED.canonical_url,
                strong_etag = EXCLUDED.strong_etag,
                last_modified = EXCLUDED.last_modified,
                total_bytes = EXCLUDED.total_bytes,
                flushed_bytes = EXCLUDED.flushed_bytes,
                staging_key = EXCLUDED.staging_key,
                staging_file_path = EXCLUDED.staging_file_path,
                multipart_upload_id = EXCLUDED.multipart_upload_id,
                uploaded_parts_json = EXCLUDED.uploaded_parts_json,
                chunk_digests_json = EXCLUDED.chunk_digests_json,
                version = EXCLUDED.version,
                updated_at = EXCLUDED.updated_at
            WHERE assets.checkpoint.version < EXCLUDED.version;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@asset_id", checkpoint.AssetId.Value);
        cmd.Parameters.AddWithValue("@tenant_id", checkpoint.TenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", checkpoint.SourceId);
        cmd.Parameters.AddWithValue("@canonical_url", checkpoint.CanonicalUrl);
        AddNullableString(cmd, "@strong_etag", checkpoint.StrongETag);
        AddNullableTimestamp(cmd, "@last_modified", checkpoint.LastModified);
        AddNullableLong(cmd, "@total_bytes", checkpoint.TotalBytes);
        cmd.Parameters.AddWithValue("@flushed_bytes", checkpoint.FlushedBytes);
        AddNullableString(cmd, "@staging_key", checkpoint.StagingKey);
        AddNullableString(cmd, "@staging_file_path", checkpoint.StagingFilePath);
        AddNullableString(cmd, "@multipart_upload_id", checkpoint.MultipartUploadId);
        cmd.Parameters.AddWithValue("@uploaded_parts_json", string.IsNullOrWhiteSpace(checkpoint.UploadedPartsJson) ? "[]" : checkpoint.UploadedPartsJson);
        cmd.Parameters.AddWithValue("@chunk_digests_json", string.IsNullOrWhiteSpace(checkpoint.RunningHashOrChunkDigestsJson) ? "[]" : checkpoint.RunningHashOrChunkDigestsJson);
        cmd.Parameters.AddWithValue("@version", checkpoint.Version);
        cmd.Parameters.AddWithValue("@updated_at", checkpoint.UpdatedAtUtc.ToUniversalTime());

        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows == 1;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM assets.checkpoint WHERE tenant_id = @tenant_id AND asset_id = @asset_id;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@asset_id", assetId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            AssetObjectRecord? winningObject = null;
            var createdNew = false;

            for (var attempt = 0; attempt < 3; attempt++)
            {
                await using (var insertObj = new NpgsqlCommand(
                    """
                    INSERT INTO assets.object (
                        object_id, tenant_id, store_id, object_key,
                        sha256_hex, byte_length, content_type, version_tag,
                        content_sha256, size_bytes, media_type, durability_class, etag, created_at, retention_until
                    )
                    VALUES (
                        @object_id, @tenant_id, @store_id, @object_key,
                        @sha256, @size_bytes, @media_type, @etag,
                        @sha256, @size_bytes, @media_type, @durability_class, @etag, @created_at, @retention_until
                    )
                    ON CONFLICT (tenant_id, content_sha256) DO NOTHING
                    RETURNING object_id;
                    """,
                    conn,
                    tx))
                {
                    insertObj.CommandTimeout = _options.CommandTimeoutSeconds;
                    insertObj.Parameters.AddWithValue("@object_id", candidateObject.ObjectId);
                    insertObj.Parameters.AddWithValue("@tenant_id", candidateObject.TenantId.Value);
                    insertObj.Parameters.AddWithValue("@store_id", candidateObject.StoreId);
                    insertObj.Parameters.AddWithValue("@object_key", candidateObject.ObjectKey);
                    insertObj.Parameters.AddWithValue("@sha256", normalizedSha);
                    insertObj.Parameters.AddWithValue("@size_bytes", candidateObject.SizeBytes);
                    insertObj.Parameters.AddWithValue("@media_type", candidateObject.MediaType);
                    insertObj.Parameters.AddWithValue("@durability_class", (short)candidateObject.DurabilityClass);
                    AddNullableString(insertObj, "@etag", candidateObject.ETag);
                    insertObj.Parameters.AddWithValue("@created_at", candidateObject.CreatedAtUtc.ToUniversalTime());
                    AddNullableTimestamp(insertObj, "@retention_until", candidateObject.RetentionUntilUtc);

                    var insertedId = await insertObj.ExecuteScalarAsync(ct).ConfigureAwait(false);
                    if (insertedId is string)
                    {
                        createdNew = true;
                        winningObject = candidateObject with
                        {
                            ContentSha256 = normalizedSha,
                            CreatedAtUtc = candidateObject.CreatedAtUtc.ToUniversalTime(),
                            RetentionUntilUtc = candidateObject.RetentionUntilUtc?.ToUniversalTime(),
                        };
                        break;
                    }
                }

                // Concurrent or prior CAS match within the same tenant: lock existing row FOR SHARE to serialize against GC deletion!
                await using (var selectExisting = new NpgsqlCommand(
                    """
                    SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                           store_id, object_key, durability_class, etag, created_at, retention_until
                    FROM assets.object
                    WHERE tenant_id = @tenant_id AND content_sha256 = @sha256
                    FOR SHARE;
                    """,
                    conn,
                    tx))
                {
                    selectExisting.CommandTimeout = _options.CommandTimeoutSeconds;
                    selectExisting.Parameters.AddWithValue("@tenant_id", candidateObject.TenantId.Value);
                    selectExisting.Parameters.AddWithValue("@sha256", normalizedSha);

                    await using var reader = await selectExisting.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        winningObject = ReadObject(reader);
                        createdNew = false;
                        break;
                    }
                }
            }

            if (winningObject is null)
            {
                throw new InvalidOperationException("Failed to resolve atomic CAS object row after retry.");
            }

            var resolvedReference = reference with
            {
                ObjectId = winningObject.ObjectId,
                CreatedAtUtc = reference.CreatedAtUtc.ToUniversalTime(),
            };

            await using (var insertRef = new NpgsqlCommand(
                """
                INSERT INTO assets.reference (
                    ref_id, reference_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at
                )
                VALUES (
                    @ref_id, @ref_id, @object_id, @tenant_id, @run_id, @task_id, @source_id, @canonical_url, @created_at
                )
                ON CONFLICT (ref_id) DO NOTHING;
                """,
                conn,
                tx))
            {
                insertRef.CommandTimeout = _options.CommandTimeoutSeconds;
                insertRef.Parameters.AddWithValue("@ref_id", resolvedReference.ReferenceId);
                insertRef.Parameters.AddWithValue("@object_id", resolvedReference.ObjectId);
                insertRef.Parameters.AddWithValue("@tenant_id", resolvedReference.TenantId.Value);
                AddNullableString(insertRef, "@run_id", resolvedReference.RunId is { IsValid: true } r ? r.Value : null);
                AddNullableLong(insertRef, "@task_id", resolvedReference.TaskId is { IsValid: true } t ? t.Value : null);
                insertRef.Parameters.AddWithValue("@source_id", resolvedReference.SourceId);
                insertRef.Parameters.AddWithValue("@canonical_url", resolvedReference.CanonicalUrl);
                insertRef.Parameters.AddWithValue("@created_at", resolvedReference.CreatedAtUtc);

                await insertRef.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new AssetPublishResult(winningObject, resolvedReference, createdNew);
        }
        catch
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Preserve original failure.
            }

            throw;
        }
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            AssetObjectRecord? existingObject = null;
            await using (var selectObj = new NpgsqlCommand(
                """
                SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                       store_id, object_key, durability_class, etag, created_at, retention_until
                FROM assets.object
                WHERE object_id = @object_id AND tenant_id = @tenant_id
                FOR SHARE;
                """,
                conn,
                tx))
            {
                selectObj.CommandTimeout = _options.CommandTimeoutSeconds;
                selectObj.Parameters.AddWithValue("@object_id", objectId);
                selectObj.Parameters.AddWithValue("@tenant_id", tenantId.Value);

                await using var reader = await selectObj.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existingObject = ReadObject(reader);
                }
            }

            if (existingObject is null)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            await using (var insertRef = new NpgsqlCommand(
                """
                INSERT INTO assets.reference (
                    ref_id, reference_id, object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at
                )
                VALUES (
                    @ref_id, @ref_id, @object_id, @tenant_id, @run_id, @task_id, @source_id, @canonical_url, @created_at
                )
                ON CONFLICT (ref_id) DO NOTHING;
                """,
                conn,
                tx))
            {
                insertRef.CommandTimeout = _options.CommandTimeoutSeconds;
                insertRef.Parameters.AddWithValue("@ref_id", reference.ReferenceId);
                insertRef.Parameters.AddWithValue("@object_id", existingObject.ObjectId);
                insertRef.Parameters.AddWithValue("@tenant_id", tenantId.Value);
                AddNullableString(insertRef, "@run_id", reference.RunId is { IsValid: true } r ? r.Value : null);
                AddNullableLong(insertRef, "@task_id", reference.TaskId is { IsValid: true } t ? t.Value : null);
                insertRef.Parameters.AddWithValue("@source_id", reference.SourceId);
                insertRef.Parameters.AddWithValue("@canonical_url", reference.CanonicalUrl);
                insertRef.Parameters.AddWithValue("@created_at", reference.CreatedAtUtc.ToUniversalTime());

                await insertRef.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return existingObject;
        }
        catch
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Preserve original failure.
            }

            throw;
        }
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                   store_id, object_key, durability_class, etag, created_at, retention_until
            FROM assets.object
            WHERE tenant_id = @tenant_id AND content_sha256 = @sha256
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@sha256", contentSha256.Trim().ToLowerInvariant());

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadObject(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> GetObjectAsync(string objectId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT object_id, tenant_id, content_sha256, size_bytes, media_type,
                   store_id, object_key, durability_class, etag, created_at, retention_until
            FROM assets.object
            WHERE object_id = @object_id
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@object_id", objectId);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadObject(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<bool> IsObjectKeyCommittedAsync(string storeId, string objectKey, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(objectKey);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT 1
            FROM assets.object
            WHERE store_id = @store_id AND object_key = @object_key
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@store_id", storeId);
        cmd.Parameters.AddWithValue("@object_key", objectKey);
        return await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetReferenceRecord>> ListReferencesByObjectAsync(
        string objectId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT COALESCE(reference_id, ref_id), object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at
            FROM assets.reference
            WHERE object_id = @object_id
            ORDER BY created_at ASC, ref_id ASC;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@object_id", objectId);

        var list = new List<AssetReferenceRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadReference(reader));
        }

        return list;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            taskId is { IsValid: true }
                ? """
                  SELECT COALESCE(reference_id, ref_id), object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at
                  FROM assets.reference
                  WHERE tenant_id = @tenant_id AND run_id = @run_id AND task_id = @task_id
                  ORDER BY created_at ASC, ref_id ASC;
                  """
                : """
                  SELECT COALESCE(reference_id, ref_id), object_id, tenant_id, run_id, task_id, source_id, canonical_url, created_at
                  FROM assets.reference
                  WHERE tenant_id = @tenant_id AND run_id = @run_id
                  ORDER BY created_at ASC, ref_id ASC;
                  """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        if (taskId is { IsValid: true } tid)
        {
            cmd.Parameters.AddWithValue("@task_id", tid.Value);
        }

        var list = new List<AssetReferenceRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadReference(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteReferenceAsync(string referenceId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(referenceId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM assets.reference WHERE reference_id = @ref_id OR ref_id = @ref_id;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@ref_id", referenceId);
        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant_id, source_id, auth_scope, canonical_url, etag, last_modified, object_id, updated_at
            FROM assets.url_validator
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND auth_scope = @auth_scope
              AND canonical_url = @canonical_url
            LIMIT 1;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", sourceId);
        cmd.Parameters.AddWithValue("@auth_scope", authScope);
        cmd.Parameters.AddWithValue("@canonical_url", canonicalUrl);

        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new AssetUrlValidatorRecord(
            TenantId: new TenantId(reader.GetString(0)),
            SourceId: reader.GetString(1),
            AuthScope: reader.GetString(2),
            CanonicalUrl: reader.GetString(3),
            ETag: reader.IsDBNull(4) ? null : reader.GetString(4),
            LastModified: reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5).ToUniversalTime(),
            ObjectId: reader.IsDBNull(6) ? null : reader.GetString(6),
            UpdatedAtUtc: reader.GetFieldValue<DateTimeOffset>(7).ToUniversalTime());
    }

    /// <inheritdoc />
    public async ValueTask UpsertUrlValidatorAsync(AssetUrlValidatorRecord validator, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(validator);
        if (!validator.TenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be initialized.", nameof(validator));
        }

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO assets.url_validator (
                tenant_id, source_id, auth_scope, canonical_url, etag, last_modified, object_id, updated_at
            )
            VALUES (
                @tenant_id, @source_id, @auth_scope, @canonical_url, @etag, @last_modified, @object_id, @updated_at
            )
            ON CONFLICT (tenant_id, source_id, auth_scope, canonical_url) DO UPDATE SET
                etag = EXCLUDED.etag,
                last_modified = EXCLUDED.last_modified,
                object_id = EXCLUDED.object_id,
                updated_at = EXCLUDED.updated_at;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@tenant_id", validator.TenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", validator.SourceId);
        cmd.Parameters.AddWithValue("@auth_scope", validator.AuthScope);
        cmd.Parameters.AddWithValue("@canonical_url", validator.CanonicalUrl);
        AddNullableString(cmd, "@etag", validator.ETag);
        AddNullableTimestamp(cmd, "@last_modified", validator.LastModified);
        AddNullableString(cmd, "@object_id", validator.ObjectId);
        cmd.Parameters.AddWithValue("@updated_at", validator.UpdatedAtUtc.ToUniversalTime());

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetObjectRecord>> ListExpiredUnreferencedObjectsAsync(
        DateTimeOffset nowUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT o.object_id, o.tenant_id, o.content_sha256, o.size_bytes, o.media_type,
                   o.store_id, o.object_key, o.durability_class, o.etag, o.created_at, o.retention_until
            FROM assets.object o
            WHERE (o.retention_until IS NULL OR o.retention_until <= @now_utc)
              AND NOT EXISTS (SELECT 1 FROM assets.reference r WHERE r.object_id = o.object_id)
            ORDER BY o.created_at ASC, o.object_id ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@now_utc", nowUtc.ToUniversalTime());
        cmd.Parameters.AddWithValue("@limit", limit);

        var list = new List<AssetObjectRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadObject(reader));
        }

        return list;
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

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            hasStaging && hasUpload
                ? "SELECT 1 FROM assets.checkpoint WHERE staging_key = @staging_key OR multipart_upload_id = @upload_id LIMIT 1;"
                : hasStaging
                    ? "SELECT 1 FROM assets.checkpoint WHERE staging_key = @staging_key LIMIT 1;"
                    : "SELECT 1 FROM assets.checkpoint WHERE multipart_upload_id = @upload_id LIMIT 1;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        if (hasStaging)
        {
            cmd.Parameters.AddWithValue("@staging_key", stagingKey!);
        }

        if (hasUpload)
        {
            cmd.Parameters.AddWithValue("@upload_id", multipartUploadId!);
        }

        return await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null;
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryDeleteUnreferencedObjectAsync(string objectId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        try
        {
            string storeId;
            string objectKey;

            await using (var lockObj = new NpgsqlCommand(
                "SELECT store_id, object_key FROM assets.object WHERE object_id = @object_id FOR UPDATE;",
                conn,
                tx))
            {
                lockObj.CommandTimeout = _options.CommandTimeoutSeconds;
                lockObj.Parameters.AddWithValue("@object_id", objectId);
                await using var reader = await lockObj.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    await reader.CloseAsync().ConfigureAwait(false);
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return false;
                }

                storeId = reader.GetString(0);
                objectKey = reader.GetString(1);
            }

            await using (var checkRefs = new NpgsqlCommand(
                "SELECT 1 FROM assets.reference WHERE object_id = @object_id LIMIT 1;",
                conn,
                tx))
            {
                checkRefs.CommandTimeout = _options.CommandTimeoutSeconds;
                checkRefs.Parameters.AddWithValue("@object_id", objectId);
                if (await checkRefs.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null)
                {
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return false;
                }
            }

            await using (var enqueueDelete = new NpgsqlCommand(
                """
                INSERT INTO assets.pending_delete (store_id, object_key, deleted_at)
                VALUES (@store_id, @object_key, clock_timestamp())
                ON CONFLICT (store_id, object_key) DO NOTHING;
                """,
                conn,
                tx))
            {
                enqueueDelete.CommandTimeout = _options.CommandTimeoutSeconds;
                enqueueDelete.Parameters.AddWithValue("@store_id", storeId);
                enqueueDelete.Parameters.AddWithValue("@object_key", objectKey);
                await enqueueDelete.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using var delObj = new NpgsqlCommand(
                "DELETE FROM assets.object WHERE object_id = @object_id;",
                conn,
                tx);
            delObj.CommandTimeout = _options.CommandTimeoutSeconds;
            delObj.Parameters.AddWithValue("@object_id", objectId);
            var deleted = await delObj.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return deleted == 1;
        }
        catch
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Preserve original failure.
            }

            throw;
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PendingObjectDeleteRecord>> ListPendingDeletesAsync(
        string storeId,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT store_id, object_key, deleted_at
            FROM assets.pending_delete
            WHERE store_id = @store_id
            ORDER BY deleted_at ASC, object_key ASC
            LIMIT @limit;
            """,
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@store_id", storeId);
        cmd.Parameters.AddWithValue("@limit", limit);

        var list = new List<PendingObjectDeleteRecord>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new PendingObjectDeleteRecord(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetFieldValue<DateTimeOffset>(2).ToUniversalTime()));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask CompletePendingDeleteAsync(
        string storeId,
        string objectKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(objectKey);

        await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand(
            "DELETE FROM assets.pending_delete WHERE store_id = @store_id AND object_key = @object_key;",
            conn);
        cmd.CommandTimeout = _options.CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("@store_id", storeId);
        cmd.Parameters.AddWithValue("@object_key", objectKey);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_ownsDataSource)
        {
            _dataSource.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static AssetCheckpointRecord ReadCheckpoint(NpgsqlDataReader reader) =>
        new(
            AssetId: new AssetId(reader.GetString(0)),
            TenantId: new TenantId(reader.GetString(1)),
            SourceId: reader.GetString(2),
            CanonicalUrl: reader.GetString(3),
            StrongETag: reader.IsDBNull(4) ? null : reader.GetString(4),
            LastModified: reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5).ToUniversalTime(),
            TotalBytes: reader.IsDBNull(6) ? null : reader.GetInt64(6),
            FlushedBytes: reader.GetInt64(7),
            StagingKey: reader.IsDBNull(8) ? null : reader.GetString(8),
            StagingFilePath: reader.IsDBNull(9) ? null : reader.GetString(9),
            MultipartUploadId: reader.IsDBNull(10) ? null : reader.GetString(10),
            UploadedPartsJson: reader.GetString(11),
            RunningHashOrChunkDigestsJson: reader.GetString(12),
            Version: reader.GetInt64(13),
            UpdatedAtUtc: reader.GetFieldValue<DateTimeOffset>(14).ToUniversalTime());

    private static AssetObjectRecord ReadObject(NpgsqlDataReader reader) =>
        new(
            ObjectId: reader.GetString(0),
            TenantId: new TenantId(reader.GetString(1)),
            ContentSha256: reader.GetString(2),
            SizeBytes: reader.GetInt64(3),
            MediaType: reader.GetString(4),
            StoreId: reader.GetString(5),
            ObjectKey: reader.GetString(6),
            DurabilityClass: (StorageDurabilityClass)reader.GetInt16(7),
            ETag: reader.IsDBNull(8) ? null : reader.GetString(8),
            CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(9).ToUniversalTime(),
            RetentionUntilUtc: reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime());

    private static AssetReferenceRecord ReadReference(NpgsqlDataReader reader) =>
        new(
            ReferenceId: reader.GetString(0),
            ObjectId: reader.GetString(1),
            TenantId: new TenantId(reader.GetString(2)),
            RunId: reader.IsDBNull(3) ? null : new RunId(reader.GetString(3)),
            TaskId: reader.IsDBNull(4) ? null : new GlobalTaskId(reader.GetInt64(4)),
            SourceId: reader.GetString(5),
            CanonicalUrl: reader.GetString(6),
            CreatedAtUtc: reader.GetFieldValue<DateTimeOffset>(7).ToUniversalTime());

    private static void AddNullableString(NpgsqlCommand cmd, string name, string? value)
    {
        var p = cmd.Parameters.Add(name, NpgsqlDbType.Text);
        p.Value = value is null ? DBNull.Value : value;
    }

    private static void AddNullableLong(NpgsqlCommand cmd, string name, long? value)
    {
        var p = cmd.Parameters.Add(name, NpgsqlDbType.Bigint);
        p.Value = value.HasValue ? value.Value : DBNull.Value;
    }

    private static void AddNullableTimestamp(NpgsqlCommand cmd, string name, DateTimeOffset? value)
    {
        var p = cmd.Parameters.Add(name, NpgsqlDbType.TimestampTz);
        p.Value = value.HasValue ? value.Value.ToUniversalTime() : DBNull.Value;
    }
}
