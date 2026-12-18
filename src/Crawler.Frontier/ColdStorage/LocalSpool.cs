using System.Buffers.Binary;
using System.Globalization;
using System.IO.Hashing;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Assets;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Frontier;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;

namespace Crawler.Frontier.ColdStorage;

/// <summary>
/// Bounded, crash-safe append-only local spool writer used ONLY as a temporary worker buffer when L2 persistence is
/// transiently unreachable (TECHNICAL-SPEC.md §7.2, R11).
/// Writing to local spool is NEVER a success confirmation; every spooled completion MUST be reconciled through
/// authoritative <see cref="IFrontierStore.CommitBatchAsync"/> with full lease/epoch fencing.
/// On open, scans existing frames, truncates any torn/corrupt tail bytes, and resumes monotonic sequence numbering;
/// releases the OS file handle between flushes so <see cref="LocalSpoolReconciler"/> can atomically rotate the active
/// spool file without racing or wiping concurrent appends (WP06-08).
/// </summary>
public sealed class LocalSpoolWriter : IDisposable
{
    internal static ReadOnlySpan<byte> FrameMagic => "SPOL"u8;
    internal const int FrameHeaderBytes = 12; // magic(4) + length(4) + crc32(4)
    internal const int MaxFramePayloadBytes = 4 * 1024 * 1024;
    internal static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private const int MaxFileShareRetryCount = 25;
    private readonly string _spoolFilePath;
    private readonly long _maxSpoolBytes;
    private readonly bool _flushToDisk;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private long _nextSeq;
    private int _disposed;

    /// <summary>
    /// Initializes a <see cref="LocalSpoolWriter"/> targeting <paramref name="spoolFilePath"/> with a hard byte quota.
    /// If the file already exists, scans all valid frames, truncates any incomplete/corrupt tail bytes cleanly, and
    /// initializes sequence numbering to <c>lastValidSeq + 1</c>.
    /// </summary>
    public LocalSpoolWriter(
        string spoolFilePath,
        long maxSpoolBytes,
        bool flushToDisk = true,
        TimeProvider? timeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spoolFilePath);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxSpoolBytes);

        _spoolFilePath = Path.GetFullPath(spoolFilePath);
        _maxSpoolBytes = maxSpoolBytes;
        _flushToDisk = flushToDisk;
        _timeProvider = timeProvider ?? TimeProvider.System;

        var parent = Path.GetDirectoryName(_spoolFilePath);
        if (!string.IsNullOrEmpty(parent))
        {
            Directory.CreateDirectory(parent);
        }

        // WP06-08: Recover existing spool cleanly on startup — truncate any torn/corrupt tail and resume monotonic SpoolSeq!
        _nextSeq = 1;
        if (File.Exists(_spoolFilePath))
        {
            using var fs = new FileStream(
                _spoolFilePath,
                FileMode.Open,
                FileAccess.ReadWrite,
                FileShare.None,
                16 * 1024,
                FileOptions.SequentialScan);
            var (records, validOffset, truncatedBytes) = ScanFramesSync(fs);
            if (truncatedBytes > 0)
            {
                fs.SetLength(validOffset);
                fs.Flush(_flushToDisk);
            }

            if (records.Count > 0)
            {
                long maxSeq = 0;
                foreach (var rec in records)
                {
                    if (rec.SpoolSeq > maxSeq)
                    {
                        maxSeq = rec.SpoolSeq;
                    }
                }

                _nextSeq = checked(maxSeq + 1);
            }
        }
    }

    /// <summary>Gets the full path to the underlying append-only spool file.</summary>
    public string SpoolFilePath => _spoolFilePath;

    /// <summary>Gets the hard maximum byte quota enforced on the spool file.</summary>
    public long MaxSpoolBytes => _maxSpoolBytes;

    /// <summary>Gets the current on-disk byte length of the active spool file (0 if rotated or not yet created).</summary>
    public long CurrentBytes
    {
        get
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return File.Exists(_spoolFilePath) ? new FileInfo(_spoolFilePath).Length : 0L;
            }
            catch (FileNotFoundException)
            {
                return 0L;
            }
        }
    }

    /// <summary>
    /// Appends a single checksummed, fsynced completion record into the local spool while enforcing <see cref="MaxSpoolBytes"/>.
    /// Throws <see cref="ObjectStoreException"/> (<see cref="ObjectStoreErrorKind.DiskFull"/>) before writing if the frame
    /// would exceed the configured quota, leaving all previously flushed frames completely intact.
    /// </summary>
    public async ValueTask<LocalSpoolRecord> AppendAsync(
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch leaseEpoch,
        WorkerId workerId,
        TaskState outcomeState,
        string? resultPayloadJson = null,
        string? errorMessage = null,
        PartitionId partitionId = default,
        PolicyRevision expectedRunRevision = default,
        string? idempotencyKey = null,
        ErrorCategory errorCategory = ErrorCategory.None,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (!runId.IsValid)
        {
            throw new ArgumentException("RunId must be initialized.", nameof(runId));
        }

        if (!taskId.IsValid)
        {
            throw new ArgumentException("TaskId must be initialized.", nameof(taskId));
        }

        if (!leaseEpoch.IsValid)
        {
            throw new ArgumentException("LeaseEpoch must be initialized.", nameof(leaseEpoch));
        }

        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be initialized.", nameof(workerId));
        }

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var seq = _nextSeq;
            var writtenAt = _timeProvider.GetUtcNow();
            var resolvedIdemKey = string.IsNullOrWhiteSpace(idempotencyKey)
                ? string.Create(CultureInfo.InvariantCulture, $"spool:{taskId.Value}:{leaseEpoch.Value}:{seq}")
                : idempotencyKey.Trim();

            var canonicalSha = ComputeCanonicalSha256Hex(
                runId,
                taskId,
                leaseEpoch,
                workerId,
                outcomeState,
                resultPayloadJson,
                errorMessage,
                resolvedIdemKey);

            var payloadBytes = JsonSerializer.SerializeToUtf8Bytes(
                new SpoolFrameDto(
                    seq,
                    runId.Value,
                    taskId.Value,
                    leaseEpoch.Value,
                    workerId.Value,
                    (int)outcomeState,
                    resultPayloadJson,
                    errorMessage,
                    canonicalSha,
                    writtenAt,
                    partitionId.Value,
                    expectedRunRevision.Value,
                    resolvedIdemKey,
                    (int)errorCategory),
                JsonOptions);

            if (payloadBytes.Length > MaxFramePayloadBytes)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.SizeLimitExceeded,
                    $"Spool record payload ({payloadBytes.Length} bytes) exceeds MaxFramePayloadBytes ({MaxFramePayloadBytes}).");
            }

            var frameLength = checked(FrameHeaderBytes + payloadBytes.Length);
            var crc32 = Crc32.HashToUInt32(payloadBytes);
            var frame = new byte[frameLength];
            FrameMagic.CopyTo(frame.AsSpan(0, 4));
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(4, 4), payloadBytes.Length);
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(8, 4), crc32);
            payloadBytes.CopyTo(frame.AsSpan(FrameHeaderBytes));

            using var stream = await OpenForAppendWithRetryAsync(_spoolFilePath, ct).ConfigureAwait(false);
            var currentLength = stream.Length;
            if (currentLength > _maxSpoolBytes || frameLength > _maxSpoolBytes - currentLength)
            {
                throw new ObjectStoreException(
                    ObjectStoreErrorKind.DiskFull,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Local spool quota exceeded ({currentLength} + {frameLength} > {_maxSpoolBytes} bytes)."));
            }

            stream.Seek(currentLength, SeekOrigin.Begin);
            try
            {
                await stream.WriteAsync(frame, ct).ConfigureAwait(false);
                await stream.FlushAsync(ct).ConfigureAwait(false);
                if (_flushToDisk)
                {
                    stream.Flush(flushToDisk: true);
                }
            }
            catch
            {
                // WP06-08: Roll back partial/unflushed frame bytes on write exception or cancellation!
                try
                {
                    if (stream.Length > currentLength)
                    {
                        stream.SetLength(currentLength);
                        stream.Flush(flushToDisk: _flushToDisk);
                    }
                }
                catch (IOException)
                {
                    // Best-effort rollback.
                }

                throw;
            }

            _nextSeq = checked(seq + 1);

            return new LocalSpoolRecord(
                seq,
                runId,
                taskId,
                leaseEpoch,
                workerId,
                outcomeState,
                resultPayloadJson,
                errorMessage,
                crc32,
                canonicalSha,
                writtenAt,
                partitionId,
                expectedRunRevision,
                resolvedIdemKey,
                errorCategory);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _writeGate.Dispose();
    }

    private static async ValueTask<FileStream> OpenForAppendWithRetryAsync(string path, CancellationToken ct)
    {
        for (var attempt = 0; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                return new FileStream(
                    path,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    16 * 1024,
                    FileOptions.Asynchronous);
            }
            catch (IOException) when (attempt < MaxFileShareRetryCount)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(50, 2 * (attempt + 1))), ct).ConfigureAwait(false);
            }
        }
    }

    internal static (List<LocalSpoolRecord> Records, long ValidOffset, long TruncatedTailBytes) ScanFramesSync(Stream fs)
    {
        var fileLength = fs.Length;
        long validOffset = 0;
        long truncatedTailBytes = 0;
        var validRecords = new List<LocalSpoolRecord>();
        var headerBuf = new byte[FrameHeaderBytes];

        while (validOffset < fileLength)
        {
            if (fileLength - validOffset < FrameHeaderBytes)
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            fs.Seek(validOffset, SeekOrigin.Begin);
            if (!TryReadExactSync(fs, headerBuf))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            if (!headerBuf.AsSpan(0, 4).SequenceEqual(FrameMagic))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            var payloadLen = BinaryPrimitives.ReadInt32LittleEndian(headerBuf.AsSpan(4, 4));
            var storedCrc = BinaryPrimitives.ReadUInt32LittleEndian(headerBuf.AsSpan(8, 4));
            if (payloadLen <= 0 ||
                payloadLen > MaxFramePayloadBytes ||
                payloadLen > fileLength - validOffset - FrameHeaderBytes)
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            var payloadBytes = new byte[payloadLen];
            if (!TryReadExactSync(fs, payloadBytes))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            if (!TryParseValidatedFrame(payloadBytes, storedCrc, out var record))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            validRecords.Add(record!);
            validOffset += FrameHeaderBytes + payloadLen;
        }

        return (validRecords, validOffset, truncatedTailBytes);
    }

    internal static async ValueTask<(List<LocalSpoolRecord> Records, long ValidOffset, long TruncatedTailBytes)> ScanFramesAsync(
        Stream fs,
        CancellationToken ct)
    {
        var fileLength = fs.Length;
        long validOffset = 0;
        long truncatedTailBytes = 0;
        var validRecords = new List<LocalSpoolRecord>();
        var headerBuf = new byte[FrameHeaderBytes];

        while (validOffset < fileLength)
        {
            ct.ThrowIfCancellationRequested();
            if (fileLength - validOffset < FrameHeaderBytes)
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            fs.Seek(validOffset, SeekOrigin.Begin);
            if (!await TryReadExactAsync(fs, headerBuf, ct).ConfigureAwait(false))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            if (!headerBuf.AsSpan(0, 4).SequenceEqual(FrameMagic))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            var payloadLen = BinaryPrimitives.ReadInt32LittleEndian(headerBuf.AsSpan(4, 4));
            var storedCrc = BinaryPrimitives.ReadUInt32LittleEndian(headerBuf.AsSpan(8, 4));
            if (payloadLen <= 0 ||
                payloadLen > MaxFramePayloadBytes ||
                payloadLen > fileLength - validOffset - FrameHeaderBytes)
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            var payloadBytes = new byte[payloadLen];
            if (!await TryReadExactAsync(fs, payloadBytes, ct).ConfigureAwait(false))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            if (!TryParseValidatedFrame(payloadBytes, storedCrc, out var record))
            {
                truncatedTailBytes = fileLength - validOffset;
                break;
            }

            validRecords.Add(record!);
            validOffset += FrameHeaderBytes + payloadLen;
        }

        return (validRecords, validOffset, truncatedTailBytes);
    }

    internal static bool TryParseValidatedFrame(
        byte[] payloadBytes,
        uint storedCrc,
        out LocalSpoolRecord? record)
    {
        record = null;
        var computedCrc = Crc32.HashToUInt32(payloadBytes);
        if (computedCrc != storedCrc)
        {
            return false;
        }

        SpoolFrameDto? dto;
        try
        {
            dto = JsonSerializer.Deserialize<SpoolFrameDto>(payloadBytes, JsonOptions);
        }
        catch (JsonException)
        {
            return false;
        }

        // WP06-08: Defensive validation of every DTO field so corrupt JSON truncates cleanly instead of throwing!
        if (dto is null ||
            dto.SpoolSeq <= 0 ||
            string.IsNullOrWhiteSpace(dto.RunId) ||
            dto.TaskId <= 0 ||
            dto.LeaseEpoch <= 0 ||
            string.IsNullOrWhiteSpace(dto.WorkerId) ||
            dto.PartitionId < 0 ||
            dto.ExpectedRunRevision < 0 ||
            dto.IdempotencyKey is null ||
            !Enum.IsDefined((TaskState)dto.OutcomeState) ||
            !Enum.IsDefined((ErrorCategory)dto.ErrorCategory))
        {
            return false;
        }

        RunId runId;
        GlobalTaskId taskId;
        AttemptEpoch leaseEpoch;
        WorkerId workerId;
        PartitionId partitionId;
        PolicyRevision expectedRunRevision;
        try
        {
            runId = new RunId(dto.RunId);
            taskId = new GlobalTaskId(dto.TaskId);
            leaseEpoch = new AttemptEpoch(dto.LeaseEpoch);
            workerId = new WorkerId(dto.WorkerId);
            partitionId = new PartitionId(dto.PartitionId);
            expectedRunRevision = new PolicyRevision(dto.ExpectedRunRevision);
        }
        catch (ArgumentException)
        {
            return false;
        }

        var outcomeState = (TaskState)dto.OutcomeState;
        var expectedSha = ComputeCanonicalSha256Hex(
            runId,
            taskId,
            leaseEpoch,
            workerId,
            outcomeState,
            dto.ResultPayloadJson,
            dto.ErrorMessage,
            dto.IdempotencyKey);

        if (!FixedTimeEqualsAscii(expectedSha, (dto.Sha256Hex ?? string.Empty).Trim().ToLowerInvariant()))
        {
            return false;
        }

        record = new LocalSpoolRecord(
            dto.SpoolSeq,
            runId,
            taskId,
            leaseEpoch,
            workerId,
            outcomeState,
            dto.ResultPayloadJson,
            dto.ErrorMessage,
            storedCrc,
            expectedSha,
            dto.WrittenAtUtc,
            partitionId,
            expectedRunRevision,
            dto.IdempotencyKey,
            (ErrorCategory)dto.ErrorCategory);
        return true;
    }

    internal static string ComputeCanonicalSha256Hex(
        RunId runId,
        GlobalTaskId taskId,
        AttemptEpoch leaseEpoch,
        WorkerId workerId,
        TaskState outcomeState,
        string? resultPayloadJson,
        string? errorMessage,
        string idempotencyKey)
    {
        var canonical = string.Create(
            CultureInfo.InvariantCulture,
            $"{runId.Value}\u001f{taskId.Value}\u001f{leaseEpoch.Value}\u001f{workerId.Value}\u001f{(int)outcomeState}\u001f{idempotencyKey}\u001f{resultPayloadJson ?? string.Empty}\u001f{errorMessage ?? string.Empty}");
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
    }

    private static bool TryReadExactSync(Stream stream, byte[] buffer)
    {
        var total = 0;
        while (total < buffer.Length)
        {
            var read = stream.Read(buffer, total, buffer.Length - total);
            if (read == 0)
            {
                return false;
            }

            total += read;
        }

        return true;
    }

    private static async ValueTask<bool> TryReadExactAsync(Stream stream, byte[] buffer, CancellationToken ct)
    {
        var total = 0;
        while (total < buffer.Length)
        {
            var read = await stream.ReadAsync(buffer.AsMemory(total, buffer.Length - total), ct).ConfigureAwait(false);
            if (read == 0)
            {
                return false;
            }

            total += read;
        }

        return true;
    }

    private static bool FixedTimeEqualsAscii(string left, string right)
    {
        var a = Encoding.ASCII.GetBytes(left);
        var b = Encoding.ASCII.GetBytes(right);
        return a.Length == b.Length && CryptographicOperations.FixedTimeEquals(a, b);
    }

    internal sealed record SpoolFrameDto(
        long SpoolSeq,
        string RunId,
        long TaskId,
        long LeaseEpoch,
        string WorkerId,
        int OutcomeState,
        string? ResultPayloadJson,
        string? ErrorMessage,
        string Sha256Hex,
        DateTimeOffset WrittenAtUtc,
        int PartitionId,
        long ExpectedRunRevision,
        string IdempotencyKey,
        int ErrorCategory);
}

/// <summary>
/// Crash-recovery reconciler that atomically rotates the active spool file to a sibling <c>.reconciling</c> file,
/// cleanly truncates any incomplete/corrupt tail bytes, submits valid completions through authoritative
/// <see cref="IFrontierStore.CommitBatchAsync"/> preserving original <c>(TaskId, LeaseEpoch, WorkerId)</c> fences,
/// and deletes the rotated <c>.reconciling</c> file ONLY after authoritative acknowledgement (TECHNICAL-SPEC.md §7.2, R11, WP06-08).
/// Concurrent appends to the active spool path create a fresh file and are NEVER wiped during reconciliation!
/// </summary>
public sealed class LocalSpoolReconciler
{
    private const int MaxRotateRetryCount = 25;
    private readonly bool _flushToDisk;

    /// <summary>Initializes a new <see cref="LocalSpoolReconciler"/>.</summary>
    public LocalSpoolReconciler(bool flushToDisk = true)
    {
        _flushToDisk = flushToDisk;
    }

    /// <summary>
    /// Atomically rotates and reconciles all valid frames from <paramref name="spoolFilePath"/> (plus any pre-existing
    /// crash-remnant <c>.reconciling</c> sibling file) through <paramref name="frontierStore"/>, deleting each rotated
    /// file ONLY after authoritative acknowledgement from <see cref="IFrontierStore.CommitBatchAsync"/>.
    /// </summary>
    public ValueTask<SpoolReconciliationSummary> ReconcileAsync(
        string spoolFilePath,
        IFrontierStore frontierStore,
        CancellationToken ct = default) =>
        ReconcileAsync(spoolFilePath, frontierStore, faultInjectionHook: null, ct);

    /// <summary>
    /// Atomically rotates and reconciles all valid frames from <paramref name="spoolFilePath"/> with an optional
    /// <paramref name="faultInjectionHook"/> invoked at <c>"spool.after_commit_before_delete"</c> for crash-recovery testing.
    /// </summary>
    public async ValueTask<SpoolReconciliationSummary> ReconcileAsync(
        string spoolFilePath,
        IFrontierStore frontierStore,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spoolFilePath);
        ArgumentNullException.ThrowIfNull(frontierStore);

        var fullPath = Path.GetFullPath(spoolFilePath);
        var reconcilingPath = fullPath + ".reconciling";

        var totalFrames = 0;
        var committed = 0;
        var fencedRejected = 0;
        long truncatedTailBytes = 0;
        var replayed = 0;

        // Step 1 (WP06-08): If a prior reconciliation crashed after rotating (or after CommitBatchAsync before delete),
        // finish reconciling the sibling .reconciling file FIRST so idempotent replay completes cleanly!
        if (File.Exists(reconcilingPath))
        {
            var prev = await ReconcileRotatedFileAsync(reconcilingPath, frontierStore, faultInjectionHook, ct)
                .ConfigureAwait(false);
            totalFrames += prev.TotalFrames;
            committed += prev.CommittedCount;
            fencedRejected += prev.FencedRejectedCount;
            truncatedTailBytes += prev.TruncatedCorruptTailBytes;
            replayed += prev.IdempotentReplayCount;
        }

        // Step 2 (WP06-08): Atomically rotate the active spool file to .reconciling so concurrent appends write to a
        // brand-new active spool file and are NEVER wiped by truncation/deletion!
        if (await TryRotateActiveSpoolAsync(fullPath, reconcilingPath, ct).ConfigureAwait(false))
        {
            var cur = await ReconcileRotatedFileAsync(reconcilingPath, frontierStore, faultInjectionHook, ct)
                .ConfigureAwait(false);
            totalFrames += cur.TotalFrames;
            committed += cur.CommittedCount;
            fencedRejected += cur.FencedRejectedCount;
            truncatedTailBytes += cur.TruncatedCorruptTailBytes;
            replayed += cur.IdempotentReplayCount;
        }

        return new SpoolReconciliationSummary(
            totalFrames,
            committed,
            fencedRejected,
            truncatedTailBytes,
            replayed);
    }

    private async ValueTask<SpoolReconciliationSummary> ReconcileRotatedFileAsync(
        string reconcilingPath,
        IFrontierStore frontierStore,
        Func<string, CancellationToken, ValueTask>? faultInjectionHook,
        CancellationToken ct)
    {
        List<LocalSpoolRecord> validRecords;
        long truncatedTailBytes;

        using (var fs = new FileStream(
            reconcilingPath,
            FileMode.Open,
            FileAccess.ReadWrite,
            FileShare.None,
            16 * 1024,
            FileOptions.Asynchronous | FileOptions.SequentialScan))
        {
            var (records, validOffset, truncated) = await LocalSpoolWriter.ScanFramesAsync(fs, ct).ConfigureAwait(false);
            validRecords = records;
            truncatedTailBytes = truncated;

            if (truncatedTailBytes > 0)
            {
                fs.SetLength(validOffset);
                await fs.FlushAsync(ct).ConfigureAwait(false);
                if (_flushToDisk)
                {
                    fs.Flush(flushToDisk: true);
                }
            }
        }

        var committed = 0;
        var replayed = 0;
        var fencedRejected = 0;

        if (validRecords.Count > 0)
        {
            // Group into valid CommitBatchRequests ensuring no duplicate TaskId appears within a single batch.
            var batches = BuildCommitBatches(validRecords);

            foreach (var batch in batches)
            {
                var results = await frontierStore.CommitBatchAsync(batch, ct).ConfigureAwait(false);
                foreach (var res in results)
                {
                    switch (res.Status)
                    {
                        case CommitItemStatus.Accepted:
                            committed++;
                            break;

                        case CommitItemStatus.IdempotentReplay:
                            committed++;
                            replayed++;
                            break;

                        case CommitItemStatus.FencedRejected:
                        case CommitItemStatus.NotFound:
                            fencedRejected++;
                            break;
                    }
                }
            }

            if (faultInjectionHook is not null)
            {
                await faultInjectionHook("spool.after_commit_before_delete", ct).ConfigureAwait(false);
            }
        }

        // Delete the rotated .reconciling file ONLY AFTER authoritative CommitBatchAsync acknowledgement succeeds!
        try
        {
            if (File.Exists(reconcilingPath))
            {
                File.Delete(reconcilingPath);
            }
        }
        catch (FileNotFoundException)
        {
            // Already deleted.
        }

        return new SpoolReconciliationSummary(
            validRecords.Count,
            committed,
            fencedRejected,
            truncatedTailBytes,
            replayed);
    }

    private static async ValueTask<bool> TryRotateActiveSpoolAsync(
        string activePath,
        string reconcilingPath,
        CancellationToken ct)
    {
        for (var attempt = 0; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            if (!File.Exists(activePath))
            {
                return false;
            }

            try
            {
                File.Move(activePath, reconcilingPath, overwrite: false);
                return true;
            }
            catch (FileNotFoundException)
            {
                return false;
            }
            catch (IOException) when (attempt < MaxRotateRetryCount && File.Exists(activePath) && !File.Exists(reconcilingPath))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(50, 2 * (attempt + 1))), ct).ConfigureAwait(false);
            }
        }
    }

    private static List<CommitBatchRequest> BuildCommitBatches(List<LocalSpoolRecord> records)
    {
        var batches = new List<CommitBatchRequest>();
        (string RunId, int PartitionId, long Revision)? currentKey = null;
        List<CommitBatchItem>? currentItems = null;
        HashSet<long>? currentTaskIds = null;

        foreach (var rec in records)
        {
            var batchKey = (rec.RunId.Value, rec.PartitionId.Value, rec.ExpectedRunRevision.Value);
            var mustStartNewBatch = currentItems is null ||
                                    currentKey is null ||
                                    batchKey != currentKey.Value ||
                                    currentTaskIds!.Contains(rec.TaskId.Value) ||
                                    currentItems.Count >= 256;

            if (mustStartNewBatch)
            {
                if (currentItems is { Count: > 0 } && currentKey is { } flushedKey)
                {
                    batches.Add(new CommitBatchRequest(
                        new RunId(flushedKey.RunId),
                        new PartitionId(flushedKey.PartitionId),
                        new PolicyRevision(flushedKey.Revision),
                        currentItems));
                }

                currentKey = batchKey;
                currentItems = [];
                currentTaskIds = [];
            }

            currentTaskIds!.Add(rec.TaskId.Value);
            currentItems!.Add(ToCommitBatchItem(rec));
        }

        if (currentItems is { Count: > 0 } && currentKey is { } finalKey)
        {
            batches.Add(new CommitBatchRequest(
                new RunId(finalKey.RunId),
                new PartitionId(finalKey.PartitionId),
                new PolicyRevision(finalKey.Revision),
                currentItems));
        }

        return batches;
    }

    private static CommitBatchItem ToCommitBatchItem(LocalSpoolRecord record)
    {
        TaskExecutionOutcome outcome;
        switch (record.OutcomeState)
        {
            case TaskState.Succeeded:
                CrawlEffects effects = CrawlEffects.Empty;
                if (!string.IsNullOrEmpty(record.ResultPayloadJson))
                {
                    var resultKey = string.Create(
                        CultureInfo.InvariantCulture,
                        $"spool:{record.TaskId.Value}:{record.LeaseEpoch.Value}");
                    effects = new CrawlEffects(results:
                    [
                        new ResultEmission(
                            resultKey,
                            "crawler.spool.result",
                            1,
                            Encoding.UTF8.GetBytes(record.ResultPayloadJson),
                            contentHash: record.Sha256Hex),
                    ]);
                }

                outcome = TaskExecutionOutcome.Succeeded(effects);
                break;

            case TaskState.RetryWait:
                outcome = TaskExecutionOutcome.RetryableFailure(
                    record.ErrorCategory == ErrorCategory.None ? ErrorCategory.TransientNetwork : record.ErrorCategory,
                    record.ErrorMessage ?? "Spooled retryable failure");
                break;

            case TaskState.Dead:
                outcome = TaskExecutionOutcome.PermanentFailure(
                    record.ErrorCategory == ErrorCategory.None ? ErrorCategory.PluginFault : record.ErrorCategory,
                    record.ErrorMessage ?? "Spooled permanent failure");
                break;

            case TaskState.Cancelled:
                outcome = new TaskExecutionOutcome(
                    TaskOutcomeKind.Cancelled,
                    CrawlEffects.Empty,
                    ErrorCategory.Cancelled,
                    record.ErrorMessage ?? "Spooled cancellation");
                break;

            default:
                outcome = TaskExecutionOutcome.PermanentFailure(
                    ErrorCategory.ParseSchemaError,
                    $"Unsupported spooled outcome state '{record.OutcomeState}'.");
                break;
        }

        var idemKey = string.IsNullOrWhiteSpace(record.IdempotencyKey)
            ? string.Create(CultureInfo.InvariantCulture, $"spool:{record.TaskId.Value}:{record.LeaseEpoch.Value}:{record.SpoolSeq}")
            : record.IdempotencyKey;

        return new CommitBatchItem(record.TaskId, record.LeaseEpoch, record.WorkerId, outcome, idemKey);
    }
}
