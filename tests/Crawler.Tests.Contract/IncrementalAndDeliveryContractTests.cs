using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Crawler.Persistence.Sqlite;
using Xunit;

namespace Crawler.Tests.Contract;

public sealed class IncrementalAndDeliveryContractTests
{
    [Fact]
    public async Task SqliteWal_OutboxStore_AtomicClaimLeaseReclaim_Backoff_DeadLetter_AndReopenPersistence()
    {
        using var env = new TempSqliteEnv();
        var clock = new ControllableClock(new DateTimeOffset(2026, 12, 18, 1, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        var evt1 = new EventId("evt-sqlite-1");
        var evt2 = new EventId("evt-sqlite-2");
        var evt3 = new EventId("evt-sqlite-3");

        using (var frontier = new SqliteFrontierStore(opts, clock))
        {
            var applied = await frontier.MigrateAsync();
            Assert.Contains(SqliteMigrationRunner.IncrementalAndDeliverySchemaVersion, applied);
            Assert.Contains(SqliteMigrationRunner.ClusterCoordinationSchemaVersion, applied);
            Assert.Equal(7, applied.Count);
            Assert.Empty(await frontier.MigrateAsync());

            var outbox = frontier.CreateOutboxStore();
            await outbox.EnqueueAsync(
            [
                new OutboxMessage(evt1, "prices", "price.changed", "{\"sku\":\"A\"}"u8.ToArray(), "A", clock.GetUtcNow(), 0),
                new OutboxMessage(evt2, "prices", "price.changed", "{\"sku\":\"B\"}"u8.ToArray(), "B", clock.GetUtcNow(), 0),
                new OutboxMessage(evt3, "prices", "price.changed", "{\"sku\":\"C\"}"u8.ToArray(), "C", clock.GetUtcNow(), 0),
            ]);

            // Atomic claiming hides claimed items from concurrent claimers while lease is active.
            var batchA = await outbox.ClaimPendingBatchAsync(TimeSpan.FromSeconds(10), 2);
            var batchB = await outbox.ClaimPendingBatchAsync(TimeSpan.FromSeconds(10), 2);
            var batchC = await outbox.ClaimPendingBatchAsync(TimeSpan.FromSeconds(10), 2);

            Assert.Equal(2, batchA.Count);
            Assert.Single(batchB);
            Assert.Empty(batchC);
            Assert.Equal(3, batchA.Concat(batchB).Select(static m => m.EventId.Value).Distinct().Count());

            // Simulate dispatcher crash on evt1 (never acked): advance clock past lease -> reclaimed cleanly!
            clock.Advance(TimeSpan.FromSeconds(11));
            var reclaimed = await outbox.ClaimPendingBatchAsync(TimeSpan.FromSeconds(10), 10);
            Assert.Equal(3, reclaimed.Count);

            // Transition evt1 -> Delivered, evt2 -> Failed (+30s backoff), evt3 -> DeadLettered.
            await outbox.MarkDeliveredAsync(evt1);
            await outbox.MarkFailedAsync(evt2, "TransientTimeout", clock.GetUtcNow().AddSeconds(30));
            await outbox.MarkDeadLetterAsync(evt3, "Unroutable");

            // evt2 is hidden until backoff expires.
            Assert.Empty(await outbox.ClaimPendingBatchAsync(TimeSpan.FromSeconds(10), 10));
            clock.Advance(TimeSpan.FromSeconds(31));
            var retryBatch = await outbox.ClaimPendingBatchAsync(TimeSpan.FromSeconds(10), 10);
            Assert.Single(retryBatch);
            Assert.Equal(evt2, retryBatch[0].EventId);
            Assert.Equal(1, retryBatch[0].DeliveryAttempts);
        }

        // Reopen DB from disk and verify durable states survived!
        using (var reopened = new SqliteOutboxStore(opts, clock))
        {
            var r1 = await reopened.GetOutboxRecordAsync(evt1);
            var r2 = await reopened.GetOutboxRecordAsync(evt2);
            var r3 = await reopened.GetOutboxRecordAsync(evt3);

            Assert.Equal(OutboxStatus.Delivered, r1!.Status);
            Assert.NotNull(r1.DeliveredAtUtc);

            Assert.Equal(OutboxStatus.Pending, r2!.Status);
            Assert.Equal(1, r2.DeliveryAttempts);
            Assert.Equal("TransientTimeout", r2.LastError);

            Assert.Equal(OutboxStatus.DeadLettered, r3!.Status);
            Assert.NotNull(r3.DeadLetteredAtUtc);
            Assert.Equal("Unroutable", r3.LastError);
        }
    }

    [Fact]
    public async Task SqliteWal_InboxStore_AtomicDedup_AndTransactionalRollback_SurvivesReopen()
    {
        using var env = new TempSqliteEnv();
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);
        var evt = new EventId("evt-inbox-tx-1");

        using (var frontier = new SqliteFrontierStore(opts))
        {
            await frontier.MigrateAsync();
            var inbox = frontier.CreateInboxStore();

            // Basic dedup per (consumerId, eventId).
            Assert.True(await inbox.TryRecordAsync(new EventId("evt-basic"), "consumer-a"));
            Assert.False(await inbox.TryRecordAsync(new EventId("evt-basic"), "consumer-a"));
            Assert.True(await inbox.TryRecordAsync(new EventId("evt-basic"), "consumer-b"));

            // Failing business callback rolls back the inbox insert inside the SAME transaction!
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await inbox.ExecuteIdempotentTransactionAsync(
                    evt,
                    "consumer-tx",
                    (_, _, _) => ValueTask.FromException(new InvalidOperationException("Business write failed"))));

            // Retry now succeeds as ProcessedFirstTime, and replay returns DuplicateSkipped!
            var executions = 0;
            var res1 = await inbox.ExecuteIdempotentTransactionAsync(
                evt,
                "consumer-tx",
                (_, _, _) => { executions++; return ValueTask.CompletedTask; });
            var res2 = await inbox.ExecuteIdempotentTransactionAsync(
                evt,
                "consumer-tx",
                (_, _, _) => { executions++; return ValueTask.CompletedTask; });

            Assert.Equal(InboxProcessResult.ProcessedFirstTime, res1);
            Assert.Equal(InboxProcessResult.DuplicateSkipped, res2);
            Assert.Equal(1, executions);
        }

        // Reopen from disk -> duplicate still rejected!
        using (var reopened = new SqliteInboxStore(opts))
        {
            Assert.False(await reopened.TryRecordAsync(evt, "consumer-tx"));
        }
    }

    [Fact]
    public async Task SqliteWal_IncrementalStateStore_AllFourLayers_P16ZeroChange_AndAtomicChangedOutbox()
    {
        using var env = new TempSqliteEnv();
        var clock = new ControllableClock(new DateTimeOffset(2026, 12, 18, 2, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        var tenant = new TenantId("tenant-wal");
        var keyA = new RequestValidatorKey(tenant, "src-1", "auth-a", "en", "https://example.test/item/1");
        var keyB = new RequestValidatorKey(tenant, "src-1", "auth-b", "en", "https://example.test/item/1");

        using (var frontier = new SqliteFrontierStore(opts, clock))
        {
            await frontier.MigrateAsync();
            var inc = frontier.CreateIncrementalStateStore();
            var outbox = frontier.CreateOutboxStore();

            // Layer 1 due schedule persistence & ordering.
            var t0 = clock.GetUtcNow();
            await inc.UpsertRefreshScheduleAsync(new RefreshScheduleRecord(
                tenant, "prices", "sku-2", t0, t0, 0, 0.5, TimeSpan.FromMinutes(10), t0.AddMinutes(10), "cur-2", 1));
            await inc.UpsertRefreshScheduleAsync(new RefreshScheduleRecord(
                tenant, "prices", "sku-1", t0, t0, 0, 0.5, TimeSpan.FromMinutes(5), t0.AddMinutes(5), "cur-1", 1));

            var dueAt6 = await inc.ListDueRefreshSchedulesAsync(tenant, "prices", t0.AddMinutes(6));
            Assert.Single(dueAt6);
            Assert.Equal("sku-1", dueAt6[0].EntityKey);

            // Layer 2 scoped validators do not bleed across authScope.
            await inc.UpsertRequestValidatorAsync(new RequestValidatorRecord(
                keyA, "\"etag-a\"", t0, "v1", "p1", 1, Sha256("body-a"), "ref://a", t0));
            Assert.NotNull(await inc.GetRequestValidatorAsync(keyA));
            Assert.Null(await inc.GetRequestValidatorAsync(keyB));

            // Layer 4: Insert -> v1 + 1 history + 1 outbox event in same ACID tx.
            var hashV1 = Sha256("{\"price\":10.00}");
            var out1 = await inc.ConditionalUpsertBusinessEntityAsync(
                new BusinessEntityUpsertRequest(tenant, "product", "sku-1", hashV1, "p1", 1, "{\"price\":10.00}", "src-1", null, null, t0),
                new OutboxMessage(new EventId("evt-wal-v1"), "price.changed", "price.changed", "{\"price\":10.00}"u8.ToArray(), "sku-1", t0, 0));

            Assert.Equal(BusinessUpsertStatus.Inserted, out1.Status);
            Assert.Equal(1L, out1.HistoryVersionCreated);
            Assert.True(out1.ChangedEventEmitted);

            // Layer 4 P16: Unchanged hash -> ONLY last_checked_at updated, 0 new history rows, 0 new outbox events!
            var t1 = t0.AddMinutes(5);
            var outUnchanged = await inc.ConditionalUpsertBusinessEntityAsync(
                new BusinessEntityUpsertRequest(tenant, "product", "sku-1", hashV1, "p1", 1, "{\"price\":10.00}", "src-1", null, null, t1),
                new OutboxMessage(new EventId("evt-wal-should-not-emit"), "price.changed", "price.changed", "{\"price\":10.00}"u8.ToArray(), "sku-1", t1, 0));

            Assert.Equal(BusinessUpsertStatus.UnchangedSkipped, outUnchanged.Status);
            Assert.Null(outUnchanged.HistoryVersionCreated);
            Assert.False(outUnchanged.ChangedEventEmitted);
            Assert.Equal(t1, outUnchanged.Entity.LastCheckedAtUtc);
            Assert.Equal(t0, outUnchanged.Entity.LastChangedAtUtc);
            Assert.Null(await outbox.GetOutboxRecordAsync(new EventId("evt-wal-should-not-emit")));

            // Layer 4: Real change -> v2 + 2nd history row + 2nd outbox event in same ACID tx!
            var t2 = t0.AddMinutes(10);
            var hashV2 = Sha256("{\"price\":14.50}");
            var outV2 = await inc.ConditionalUpsertBusinessEntityAsync(
                new BusinessEntityUpsertRequest(tenant, "product", "sku-1", hashV2, "p1", 1, "{\"price\":14.50}", "src-1", null, null, t2),
                new OutboxMessage(new EventId("evt-wal-v2"), "price.changed", "price.changed", "{\"price\":14.50}"u8.ToArray(), "sku-1", t2, 0));

            Assert.Equal(BusinessUpsertStatus.Updated, outV2.Status);
            Assert.Equal(2L, outV2.HistoryVersionCreated);
            Assert.True(outV2.ChangedEventEmitted);
            Assert.NotNull(await outbox.GetOutboxRecordAsync(new EventId("evt-wal-v1")));
            Assert.NotNull(await outbox.GetOutboxRecordAsync(new EventId("evt-wal-v2")));
        }

        // Reopen from disk and verify entity + 2 history rows persisted cleanly.
        using (var reopened = new SqliteIncrementalStateStore(opts, clock))
        {
            var entity = await reopened.GetBusinessEntityAsync(tenant, "product", "sku-1");
            Assert.NotNull(entity);
            Assert.Equal(2L, entity!.Version);
            Assert.Equal("{\"price\":14.50}", entity.CanonicalPayloadJson);

            var history = await reopened.ListBusinessEntityHistoryAsync(tenant, "product", "sku-1");
            Assert.Equal(2, history.Count);
            Assert.Equal(1L, history[0].Version);
            Assert.Equal(2L, history[1].Version);
        }
    }

    [Fact]
    public async Task SqliteWal_WP07_01_02_08_14_Touch304Monotonic_TwoPhaseInboxCrashReclaim_OutboxClaimEpochFencing_AndDupEventId()
    {
        using var env = new TempSqliteEnv();
        var clock = new ControllableClock(new DateTimeOffset(2026, 12, 18, 4, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);
        var tenant = new TenantId("tenant-wal-reg");

        using var frontier = new SqliteFrontierStore(opts, clock);
        await frontier.MigrateAsync();
        var inc = frontier.CreateIncrementalStateStore();
        var outbox = frontier.CreateOutboxStore();
        var inbox = frontier.CreateInboxStore();

        // 1. WP07-01: TouchBusinessEntityCheckedAtAsync returns null for absent entity, preserves version/payload, and uses monotonic MAX(last_checked_at_utc).
        var t0 = clock.GetUtcNow();
        Assert.Null(await inc.TouchBusinessEntityCheckedAtAsync(tenant, "product", "missing", t0));

        var dupEvtId = new EventId("evt-wal-dup-check");
        var v1 = await inc.ConditionalUpsertBusinessEntityAsync(
            new BusinessEntityUpsertRequest(tenant, "product", "sku-touch", Sha256("v1"), "p1", 1, "{\"price\":10}", "src-1", null, null, t0),
            new OutboxMessage(dupEvtId, "t", "e", "{}"u8.ToArray(), "k", t0, 0));
        Assert.True(v1.ChangedEventEmitted);
        Assert.Equal(dupEvtId, v1.EmittedEventId);

        // WP07-14: Second change reusing already-inserted EventId -> ChangedEventEmitted=false, EmittedEventId=null!
        var t1 = t0.AddMinutes(2);
        var v2 = await inc.ConditionalUpsertBusinessEntityAsync(
            new BusinessEntityUpsertRequest(tenant, "product", "sku-touch", Sha256("v2"), "p1", 1, "{\"price\":20}", "src-1", null, null, t1),
            new OutboxMessage(dupEvtId, "t", "e", "{}"u8.ToArray(), "k", t1, 0));
        Assert.Equal(BusinessUpsertStatus.Updated, v2.Status);
        Assert.False(v2.ChangedEventEmitted);
        Assert.Null(v2.EmittedEventId);

        // Touch with OLDER timestamp t0 + 30s -> keeps v2, keeps price 20, keeps LastCheckedAtUtc == t1!
        var touchedOlder = await inc.TouchBusinessEntityCheckedAtAsync(tenant, "product", "sku-touch", t0.AddSeconds(30));
        Assert.NotNull(touchedOlder);
        Assert.Equal(2L, touchedOlder!.Version);
        Assert.Equal("{\"price\":20}", touchedOlder.CanonicalPayloadJson);
        Assert.Equal(t1, touchedOlder.LastCheckedAtUtc);

        // Touch with NEWER timestamp t1 + 5m -> advances LastCheckedAtUtc while preserving v2!
        var t2 = t1.AddMinutes(5);
        var touchedNewer = await inc.TouchBusinessEntityCheckedAtAsync(tenant, "product", "sku-touch", t2);
        Assert.Equal(t2, touchedNewer!.LastCheckedAtUtc);
        Assert.Equal(2, (await inc.ListBusinessEntityHistoryAsync(tenant, "product", "sku-touch")).Count);

        // 2. WP07-02 & WP07-R2-01: Two-phase crash-safe SQLite inbox lease reclaim & epoch-fenced abort!
        var crashEvt = new EventId("evt-wal-crash-1");
        var claimA = await inbox.TryBeginProcessingAsync(crashEvt, "c-wal", TimeSpan.FromSeconds(5));
        Assert.Equal(InboxClaimOutcome.Acquired, claimA.Outcome);
        Assert.Equal(1L, claimA.ProcessingEpoch);

        var busy = await inbox.TryBeginProcessingAsync(crashEvt, "c-wal", TimeSpan.FromSeconds(5));
        Assert.Equal(InboxClaimOutcome.CurrentlyInProgress, busy.Outcome);
        Assert.Equal(1L, busy.ProcessingEpoch);

        clock.Advance(TimeSpan.FromSeconds(6));
        var claimB = await inbox.TryBeginProcessingAsync(crashEvt, "c-wal", TimeSpan.FromSeconds(5));
        Assert.Equal(InboxClaimOutcome.Acquired, claimB.Outcome);
        Assert.Equal(2L, claimB.ProcessingEpoch);

        // Stale Worker A failing with epoch 1 MUST NOT delete Worker B's epoch-2 Processing row!
        Assert.False(await inbox.TryAbortProcessingAsync(crashEvt, "c-wal", expectedProcessingEpoch: 1L));
        Assert.Equal(InboxClaimOutcome.CurrentlyInProgress, (await inbox.TryBeginProcessingAsync(crashEvt, "c-wal", TimeSpan.FromSeconds(5))).Outcome);

        // Worker B completes; neither stale epoch 1 NOR epoch 2 may delete a Completed row!
        await inbox.CompleteProcessingAsync(crashEvt, "c-wal");
        Assert.False(await inbox.TryAbortProcessingAsync(crashEvt, "c-wal", expectedProcessingEpoch: 1L));
        Assert.False(await inbox.TryAbortProcessingAsync(crashEvt, "c-wal", expectedProcessingEpoch: 2L));
        Assert.Equal(InboxClaimOutcome.AlreadyCompleted, (await inbox.TryBeginProcessingAsync(crashEvt, "c-wal", TimeSpan.FromSeconds(5))).Outcome);

        // Valid matching-epoch abort on an active Processing row removes it cleanly for immediate retry.
        var abortOkEvt = new EventId("evt-wal-abort-ok");
        var abortClaim = await inbox.TryBeginProcessingAsync(abortOkEvt, "c-wal", TimeSpan.FromSeconds(30));
        Assert.Equal(InboxClaimOutcome.Acquired, abortClaim.Outcome);
        Assert.True(await inbox.TryAbortProcessingAsync(abortOkEvt, "c-wal", abortClaim.ProcessingEpoch));
        var reclaimedAfterAbort = await inbox.TryBeginProcessingAsync(abortOkEvt, "c-wal", TimeSpan.FromSeconds(30));
        Assert.Equal(InboxClaimOutcome.Acquired, reclaimedAfterAbort.Outcome);
        Assert.Equal(1L, reclaimedAfterAbort.ProcessingEpoch);

        // 2b. WP07-R2-02: ExecuteIdempotentTransactionAsync MUST throw on active Processing lease (NEVER DuplicateSkipped),
        //     and return DuplicateSkipped ONLY when status == Completed!
        var activeTxEvt = new EventId("evt-wal-tx-active");
        var activeClaim = await inbox.TryBeginProcessingAsync(activeTxEvt, "c-wal-tx", TimeSpan.FromSeconds(30));
        Assert.Equal(InboxClaimOutcome.Acquired, activeClaim.Outcome);
        var txBizRan = 0;
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            inbox.ExecuteIdempotentTransactionAsync(
                activeTxEvt,
                "c-wal-tx",
                (_, _, _) => { txBizRan++; return ValueTask.CompletedTask; }).AsTask());
        Assert.Equal(0, txBizRan);

        // Once the Processing lease expires, ExecuteIdempotentTransactionAsync reclaims & completes atomically!
        clock.Advance(TimeSpan.FromSeconds(31));
        var txRes = await inbox.ExecuteIdempotentTransactionAsync(
            activeTxEvt,
            "c-wal-tx",
            (_, _, _) => { txBizRan++; return ValueTask.CompletedTask; });
        Assert.Equal(InboxProcessResult.ProcessedFirstTime, txRes);
        Assert.Equal(1, txBizRan);
        Assert.False(await inbox.TryAbortProcessingAsync(activeTxEvt, "c-wal-tx", activeClaim.ProcessingEpoch));

        // Now that status == Completed, ExecuteIdempotentTransactionAsync returns DuplicateSkipped!
        var txDup = await inbox.ExecuteIdempotentTransactionAsync(
            activeTxEvt,
            "c-wal-tx",
            (_, _, _) => { txBizRan++; return ValueTask.CompletedTask; });
        Assert.Equal(InboxProcessResult.DuplicateSkipped, txDup);
        Assert.Equal(1, txBizRan);

        // 3. WP07-08: SQLite Outbox claim_epoch fencing rejects stale MarkFailed/MarkDeadLetter.
        var fencedEvt = new EventId("evt-wal-fence-1");
        await outbox.EnqueueAsync([new OutboxMessage(fencedEvt, "t", "e", "{}"u8.ToArray(), "k", clock.GetUtcNow(), 0)]);
        var claim1 = await outbox.ClaimPendingBatchFencedAsync(TimeSpan.FromSeconds(5), 10);
        var c1 = claim1.Single(c => c.Message.EventId == fencedEvt);
        Assert.Equal(1L, c1.ClaimEpoch);

        clock.Advance(TimeSpan.FromSeconds(6));
        var claim2 = await outbox.ClaimPendingBatchFencedAsync(TimeSpan.FromSeconds(30), 10);
        var c2 = claim2.Single(c => c.Message.EventId == fencedEvt);
        Assert.Equal(2L, c2.ClaimEpoch);

        Assert.False(await outbox.TryMarkFailedAsync(fencedEvt, c1.ClaimEpoch, "stale", clock.GetUtcNow().AddMinutes(1)));
        Assert.False(await outbox.TryMarkDeadLetterAsync(fencedEvt, c1.ClaimEpoch, "stale-dlq"));
        Assert.Equal(OutboxStatus.Pending, (await outbox.GetOutboxRecordAsync(fencedEvt))!.Status);
        Assert.True(await outbox.TryMarkDeadLetterAsync(fencedEvt, c2.ClaimEpoch, "valid-dlq"));
        Assert.Equal(OutboxStatus.DeadLettered, (await outbox.GetOutboxRecordAsync(fencedEvt))!.Status);
    }

    private static string Sha256(string s) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(s)));

    private sealed class ControllableClock(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc.ToUniversalTime();

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class TempSqliteEnv : IDisposable
    {
        private readonly string _dir;

        public TempSqliteEnv()
        {
            _dir = Path.Combine(Path.GetTempPath(), $"crawler-wp07-contract-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_dir);
            DbPath = Path.Combine(_dir, "wp07.db");
        }

        public string DbPath { get; }

        public void Dispose()
        {
            try
            {
                if (Directory.Exists(_dir))
                {
                    Directory.Delete(_dir, recursive: true);
                }
            }
            catch
            {
                // Best-effort temp cleanup.
            }
        }
    }
}
