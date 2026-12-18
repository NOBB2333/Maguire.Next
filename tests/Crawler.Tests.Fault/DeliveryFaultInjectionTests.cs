using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Coordination.Redis;
using Crawler.Delivery;
using Crawler.Messaging.RabbitMq;
using Crawler.Persistence.Sqlite;
using RabbitMQ.Client;
using StackExchange.Redis;
using Xunit;

namespace Crawler.Tests.Fault;

public sealed class DeliveryFaultInjectionTests
{
    [Fact]
    public async Task R08_LostPublisherConfirmAfterBrokerReceipt_OutboxRedelivers_InboxDeduplicatesExactlyOnce()
    {
        using var env = new TempSqliteDb();
        var clock = new ControllableFaultClock(new DateTimeOffset(2026, 12, 18, 15, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        using var frontier = new SqliteFrontierStore(opts, clock);
        await frontier.MigrateAsync();
        var outbox = frontier.CreateOutboxStore();
        var inbox = frontier.CreateInboxStore();

        var brokerQueue = new Queue<ConsumedEventEnvelope>();
        var droppedConfirm = false;

        // Fault injector: broker receives and persists the message, then network drops BEFORE publisher confirm returns!
        var faultyPublisher = new FaultDelegatePublisher((msg, _) =>
        {
            brokerQueue.Enqueue(new ConsumedEventEnvelope(
                msg.EventId,
                msg.Topic,
                msg.EventType,
                msg.PartitionKey,
                msg.PayloadUtf8.ToArray(),
                brokerQueue.Count.ToString(CultureInfo.InvariantCulture),
                Redelivered: droppedConfirm,
                ReceivedAtUtc: clock.GetUtcNow()));

            if (!droppedConfirm)
            {
                droppedConfirm = true;
                throw new TimeoutException("Simulated lost publisher confirm AFTER broker persisted message.");
            }

            return ValueTask.CompletedTask;
        });

        var dispatcher = new OutboxDispatcher(
            outbox,
            faultyPublisher,
            new OutboxDispatcherOptions
            {
                MaxDeliveryAttempts = 4,
                BaseRetryDelay = TimeSpan.FromSeconds(1),
                MaxRetryDelay = TimeSpan.FromSeconds(10),
                TimeProvider = clock,
            });

        var eventId = new EventId("evt-fault-confirm-loss");
        await outbox.EnqueueAsync([new OutboxMessage(eventId, "orders.events", "order.paid", "{\"orderId\":99}"u8.ToArray(), "ord-99", clock.GetUtcNow(), 0)]);

        // Dispatch 1: broker got copy #1, confirm lost -> Outbox MUST keep status Pending!
        var d1 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(0, d1.DeliveredCount);
        Assert.Equal(1, d1.FailedRetriedCount);
        Assert.Single(brokerQueue);
        Assert.Equal(OutboxStatus.Pending, (await outbox.GetOutboxRecordAsync(eventId))!.Status);

        // Advance past backoff -> Dispatch 2: redelivers copy #2 -> confirm succeeds -> Outbox marks Delivered!
        clock.Advance(TimeSpan.FromSeconds(2));
        var d2 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(1, d2.DeliveredCount);
        Assert.Equal(2, brokerQueue.Count);
        Assert.Equal(OutboxStatus.Delivered, (await outbox.GetOutboxRecordAsync(eventId))!.Status);

        // Consumer consumes BOTH copies through durable SQLite Inbox -> EXACTLY 1 business side effect!
        var processor = new IdempotentInboxProcessor(inbox, "fault-billing-consumer");
        var sideEffects = 0;

        var res1 = await processor.ProcessAsync(brokerQueue.Dequeue(), (_, _) => { sideEffects++; return ValueTask.CompletedTask; });
        var res2 = await processor.ProcessAsync(brokerQueue.Dequeue(), (_, _) => { sideEffects++; return ValueTask.CompletedTask; });

        Assert.Equal(InboxProcessResult.ProcessedFirstTime, res1);
        Assert.Equal(InboxProcessResult.DuplicateSkipped, res2);
        Assert.Equal(1, sideEffects);
    }

    [Fact]
    public async Task R08_UnroutableRabbitMqRoutingKey_NeverMarkedDelivered_RetriedAndDeadLetteredCleanly()
    {
        await using var rabbit = await EphemeralDockerContainer.StartRabbitMqAsync();
        using var env = new TempSqliteDb();
        var clock = new ControllableFaultClock(new DateTimeOffset(2026, 12, 18, 16, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        using var frontier = new SqliteFrontierStore(opts, clock);
        await frontier.MigrateAsync();
        var outbox = frontier.CreateOutboxStore();

        var suffix = Guid.NewGuid().ToString("N")[..8];
        await using var rmqPub = new RabbitMqEventPublisher(new RabbitMqOptions
        {
            HostName = "127.0.0.1",
            Port = rabbit.HostPort,
            ExchangeName = $"crawler.fault.{suffix}",
            QueueName = $"crawler.fault.q.{suffix}",
            BindingRoutingKey = "valid.only.#",
            MandatoryRouting = true,
            DeclareTopology = true,
        });
        await rmqPub.InitializeAsync();

        var dispatcher = new OutboxDispatcher(
            outbox,
            rmqPub,
            new OutboxDispatcherOptions
            {
                MaxDeliveryAttempts = 3,
                BaseRetryDelay = TimeSpan.FromMilliseconds(500),
                MaxRetryDelay = TimeSpan.FromSeconds(5),
                TimeProvider = clock,
            });

        var evtId = new EventId($"evt-unroutable-{suffix}");
        await outbox.EnqueueAsync([new OutboxMessage(evtId, "nowhere.unmatched.key", "nowhere.evt", "{\"x\":1}"u8.ToArray(), null, clock.GetUtcNow(), 0)]);

        // Attempts 1 and 2: MUST fail with UnroutableMessageException and NEVER be marked Delivered!
        var s1 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(0, s1.DeliveredCount);
        Assert.Equal(1, s1.FailedRetriedCount);
        Assert.Equal(OutboxStatus.Pending, (await outbox.GetOutboxRecordAsync(evtId))!.Status);

        clock.Advance(TimeSpan.FromSeconds(1));
        var s2 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(0, s2.DeliveredCount);
        Assert.Equal(1, s2.FailedRetriedCount);
        Assert.Equal(OutboxStatus.Pending, (await outbox.GetOutboxRecordAsync(evtId))!.Status);

        // Attempt 3: exhausts MaxDeliveryAttempts -> cleanly transitioned to DeadLettered!
        clock.Advance(TimeSpan.FromSeconds(2));
        var s3 = await dispatcher.DispatchOnceAsync();
        Assert.Equal(0, s3.DeliveredCount);
        Assert.Equal(1, s3.DeadLetteredCount);

        var finalRec = await outbox.GetOutboxRecordAsync(evtId);
        Assert.NotNull(finalRec);
        Assert.Equal(OutboxStatus.DeadLettered, finalRec!.Status);
        Assert.Equal(3, finalRec.DeliveryAttempts);
        Assert.NotNull(finalRec.DeadLetteredAtUtc);
        Assert.Contains("UnroutableMessageException", finalRec.LastError!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task R08_BrokerDisconnectOutageDuringDispatch_RetainsPendingInDurableOutbox_DeliversAfterReconnect()
    {
        using var env = new TempSqliteDb();
        var clock = new ControllableFaultClock(new DateTimeOffset(2026, 12, 18, 17, 0, 0, TimeSpan.Zero));
        var opts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        var brokerOnline = false;
        var delivered = new List<EventId>();
        var flakyBroker = new FaultDelegatePublisher((msg, _) =>
        {
            if (!brokerOnline)
            {
                throw new IOException("Simulated broker TCP connection reset during outage.");
            }

            delivered.Add(msg.EventId);
            return ValueTask.CompletedTask;
        });

        var eventIds = Enumerable.Range(1, 10).Select(i => new EventId($"evt-outage-{i:D2}")).ToArray();

        // Phase 1: Enqueue 10 events & dispatch while broker is DOWN -> all 10 retained safely in SQLite Outbox!
        using (var frontier = new SqliteFrontierStore(opts, clock))
        {
            await frontier.MigrateAsync();
            var outbox = frontier.CreateOutboxStore();
            await outbox.EnqueueAsync(eventIds
                .Select(id => new OutboxMessage(id, "events.main", "item.updated", "{\"ok\":true}"u8.ToArray(), id.Value, clock.GetUtcNow(), 0))
                .ToArray());

            var dispatcher = new OutboxDispatcher(
                outbox,
                flakyBroker,
                new OutboxDispatcherOptions
                {
                    BatchSize = 20,
                    MaxDeliveryAttempts = 5,
                    BaseRetryDelay = TimeSpan.FromSeconds(2),
                    MaxRetryDelay = TimeSpan.FromSeconds(10),
                    TimeProvider = clock,
                });

            var duringOutage = await dispatcher.DispatchOnceAsync();
            Assert.Equal(10, duringOutage.ClaimedCount);
            Assert.Equal(0, duringOutage.DeliveredCount);
            Assert.Equal(10, duringOutage.FailedRetriedCount);
            Assert.Empty(delivered);
        }

        // Phase 2: Reopen SQLite DB from disk AFTER process restart + broker comes back online -> all 10 delivered!
        brokerOnline = true;
        clock.Advance(TimeSpan.FromSeconds(3));

        using (var reopenedOutbox = new SqliteOutboxStore(opts, clock))
        {
            var dispatcher = new OutboxDispatcher(
                reopenedOutbox,
                flakyBroker,
                new OutboxDispatcherOptions
                {
                    BatchSize = 20,
                    MaxDeliveryAttempts = 5,
                    BaseRetryDelay = TimeSpan.FromSeconds(2),
                    MaxRetryDelay = TimeSpan.FromSeconds(10),
                    TimeProvider = clock,
                });

            var afterReconnect = await dispatcher.DispatchOnceAsync();
            Assert.Equal(10, afterReconnect.ClaimedCount);
            Assert.Equal(10, afterReconnect.DeliveredCount);
            Assert.Equal(0, afterReconnect.FailedRetriedCount);
            Assert.Equal(10, delivered.Distinct().Count());

            foreach (var id in eventIds)
            {
                var rec = await reopenedOutbox.GetOutboxRecordAsync(id);
                Assert.Equal(OutboxStatus.Delivered, rec!.Status);
            }
        }
    }

    [Fact]
    public async Task R08_RedisFlushRestart_ConservativeFailClosedQuota_ZeroLossOfAuthoritativeDurableState()
    {
        await using var redis = await EphemeralDockerContainer.StartRedisAsync();
        using var env = new TempSqliteDb();
        var clock = new ControllableFaultClock(new DateTimeOffset(2026, 12, 18, 18, 0, 0, TimeSpan.Zero));
        var sqliteOpts = SqlitePersistenceOptions.FromDatabasePath(env.DbPath);

        using var frontier = new SqliteFrontierStore(sqliteOpts, clock);
        await frontier.MigrateAsync();
        var incStore = frontier.CreateIncrementalStateStore();
        var outboxStore = frontier.CreateOutboxStore();

        var tenant = new TenantId("tenant-redis-fault");
        var run = await frontier.CreateRunAsync(new CreateRunRequest(
            tenant,
            new SolutionId("sol-1"),
            new SpiderId("spider-1"),
            new PackageVersionKey("pkg-1", "1.0.0", "sha256:abc"),
            $"idem-redis-fault-{Guid.NewGuid():N}"));

        // Persist authoritative tasks, business entity, history, and outbox event in durable store.
        await frontier.SubmitAsync(run.RunId, new PartitionId(0), [new TaskSubmissionItem(new TaskSpec(TaskKind.Operation, operationId: "op.sync", inputPayloadUtf8: "sku-1"u8.ToArray()))]);
        var bizHash = Convert.ToHexStringLower(SHA256.HashData("{\"sku\":\"sku-1\",\"price\":55.00}"u8));
        var bizEvtId = new EventId("evt-auth-truth-1");
        var upsertRes = await incStore.ConditionalUpsertBusinessEntityAsync(
            new BusinessEntityUpsertRequest(tenant, "product", "sku-1", bizHash, "v1", 1, "{\"sku\":\"sku-1\",\"price\":55.00}", "src-1", run.RunId, null, clock.GetUtcNow()),
            new OutboxMessage(bizEvtId, "price.changed", "price.changed", "{\"price\":55.00}"u8.ToArray(), "sku-1", clock.GetUtcNow(), 0));
        Assert.Equal(BusinessUpsertStatus.Inserted, upsertRes.Status);

        // Configure rebuildable Redis cache + RedisSingleSlotQuotaAuthority!
        var redisConnStr = $"127.0.0.1:{redis.HostPort},allowAdmin=true,abortConnect=false";
        var redisOpts = new RedisCoordinationOptions
        {
            Configuration = redisConnStr,
            TenantId = tenant.Value,
            QuotaHashTag = $"fault-{Guid.NewGuid():N}",
        };

        await using var mux = await ConnectionMultiplexer.ConnectAsync(redisConnStr);
        await using var cache = new RedisCacheCoordinator(redisOpts, mux);
        await using var quota = new RedisSingleSlotQuotaAuthority(redisOpts, mux);

        await cache.SetAsync("hot-sku-1", "{\"price\":55.00}"u8.ToArray(), TimeSpan.FromMinutes(5));
        await quota.InitializeEpochAsync();
        var policy = new ResourcePolicy(ResourceScopeKind.Source, "src-1", ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(1));
        await quota.UpdatePolicyAsync(policy);

        var scope = new ResourceScopeVector(tenantId: tenant, sourceId: "src-1");
        var grantBefore = await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-1"), 1, ResourceKind.RequestConcurrency, scope));
        Assert.True(grantBefore.IsGranted);

        // FAULT INJECTION: Simulate Redis restart / FLUSHDB wiping all volatile RAM state!
        await mux.GetServer("127.0.0.1", redis.HostPort).FlushDatabaseAsync();

        // 1. Quota authority MUST fail closed conservatively (NEVER issue duplicate permits after Redis state loss!).
        var grantDuringFault = await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-2"), 1, ResourceKind.RequestConcurrency, scope));
        Assert.False(grantDuringFault.IsGranted);
        Assert.Equal(WaitReason.GrantUnavailable, grantDuringFault.BlockingWaitReason);

        // 2. Rebuildable cache returns clean cache miss without failing authoritative flow.
        Assert.Null(await cache.GetAsync("hot-sku-1"));

        // 3. ZERO loss of authoritative durable tasks, business entities, history, or outbox events!
        var progress = await frontier.GetProgressAsync(run.RunId);
        Assert.Equal(1, progress.Ready);
        var entity = await incStore.GetBusinessEntityAsync(tenant, "product", "sku-1");
        Assert.NotNull(entity);
        Assert.Equal(1L, entity!.Version);
        Assert.Single(await incStore.ListBusinessEntityHistoryAsync(tenant, "product", "sku-1"));
        Assert.Equal(OutboxStatus.Pending, (await outboxStore.GetOutboxRecordAsync(bizEvtId))!.Status);

        // 4. Operator re-seeds Redis authority epoch -> quota safely resumes!
        await quota.ReSeedAuthorityEpochAsync([policy]);
        var grantAfterRecovery = await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-2"), 1, ResourceKind.RequestConcurrency, scope));
        Assert.True(grantAfterRecovery.IsGranted);
    }

    private sealed class FaultDelegatePublisher(Func<OutboxMessage, CancellationToken, ValueTask> publishAsync) : IEventPublisher
    {
        public ValueTask PublishAsync(OutboxMessage message, CancellationToken ct = default) => publishAsync(message, ct);

        public async ValueTask PublishBatchAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken ct = default)
        {
            for (var i = 0; i < messages.Count; i++)
            {
                await PublishAsync(messages[i], ct);
            }
        }
    }

    private sealed class ControllableFaultClock(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc.ToUniversalTime();

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class TempSqliteDb : IDisposable
    {
        private readonly string _dir;

        public TempSqliteDb()
        {
            _dir = Path.Combine(Path.GetTempPath(), $"crawler-wp07-fault-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_dir);
            DbPath = Path.Combine(_dir, "fault.db");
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

    private sealed class EphemeralDockerContainer : IAsyncDisposable
    {
        private string? _containerId;

        private EphemeralDockerContainer(string containerId, int hostPort)
        {
            _containerId = containerId;
            HostPort = hostPort;
        }

        public int HostPort { get; }

        public static async Task<EphemeralDockerContainer> StartRedisAsync()
        {
            var port = AllocateFreeHostLoopbackPort();
            var id = (await RunDockerCliAsync([
                "run", "-d", "--rm",
                "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:6379"),
                "--label", "crawler.v7.test=wp07",
                "redis:7.4-alpine",
            ])).Trim();

            var handle = new EphemeralDockerContainer(id, port);
            try
            {
                var deadline = DateTimeOffset.UtcNow.AddSeconds(60);
                Exception? lastErr = null;
                while (DateTimeOffset.UtcNow < deadline)
                {
                    try
                    {
                        await using var mux = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},allowAdmin=true,connectTimeout=2000");
                        _ = await mux.GetDatabase().PingAsync();
                        return handle;
                    }
                    catch (Exception ex)
                    {
                        lastErr = ex;
                        await Task.Delay(250);
                    }
                }

                throw new TimeoutException($"Redis container '{id}' failed readiness probe.", lastErr);
            }
            catch
            {
                await handle.DisposeAsync();
                throw;
            }
        }

        public static async Task<EphemeralDockerContainer> StartRabbitMqAsync()
        {
            var port = AllocateFreeHostLoopbackPort();
            var id = (await RunDockerCliAsync([
                "run", "-d", "--rm",
                "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:5672"),
                "--label", "crawler.v7.test=wp07",
                "rabbitmq:4.0-alpine",
            ])).Trim();

            var handle = new EphemeralDockerContainer(id, port);
            try
            {
                var deadline = DateTimeOffset.UtcNow.AddSeconds(90);
                Exception? lastErr = null;
                while (DateTimeOffset.UtcNow < deadline)
                {
                    try
                    {
                        var factory = new ConnectionFactory
                        {
                            HostName = "127.0.0.1",
                            Port = port,
                            RequestedConnectionTimeout = TimeSpan.FromSeconds(2),
                        };
                        await using var conn = await factory.CreateConnectionAsync();
                        if (conn.IsOpen)
                        {
                            return handle;
                        }
                    }
                    catch (Exception ex)
                    {
                        lastErr = ex;
                        await Task.Delay(400);
                    }
                }

                throw new TimeoutException($"RabbitMQ container '{id}' failed readiness probe.", lastErr);
            }
            catch
            {
                await handle.DisposeAsync();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            var id = Interlocked.Exchange(ref _containerId, null);
            if (!string.IsNullOrEmpty(id))
            {
                try
                {
                    await RunDockerCliAsync(["rm", "-f", id]);
                }
                catch
                {
                    // Best-effort cleanup.
                }
            }
        }

        private static int AllocateFreeHostLoopbackPort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }

        private static async Task<string> RunDockerCliAsync(string[] args)
        {
            var dockerExe = FindDockerExecutableOnPath()
                ?? throw new InvalidOperationException("docker CLI is not available on PATH.");

            var psi = new ProcessStartInfo
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };

            if (dockerExe.EndsWith(".cmd", StringComparison.OrdinalIgnoreCase) ||
                dockerExe.EndsWith(".bat", StringComparison.OrdinalIgnoreCase))
            {
                psi.FileName = Environment.GetEnvironmentVariable("ComSpec") ?? "cmd.exe";
                psi.ArgumentList.Add("/d");
                psi.ArgumentList.Add("/c");
                psi.ArgumentList.Add(dockerExe);
            }
            else
            {
                psi.FileName = dockerExe;
            }

            foreach (var arg in args)
            {
                psi.ArgumentList.Add(arg);
            }

            using var proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start docker CLI.");
            var stdoutTask = proc.StandardOutput.ReadToEndAsync();
            var stderrTask = proc.StandardError.ReadToEndAsync();
            await proc.WaitForExitAsync();

            var stdout = await stdoutTask;
            var stderr = await stderrTask;
            if (proc.ExitCode != 0)
            {
                throw new InvalidOperationException($"docker {string.Join(' ', args)} failed ({proc.ExitCode}): {stderr.Trim()}");
            }

            return stdout;
        }

        private static string? FindDockerExecutableOnPath()
        {
            var pathEnv = Environment.GetEnvironmentVariable("PATH");
            if (string.IsNullOrWhiteSpace(pathEnv))
            {
                return null;
            }

            string[] candidates = OperatingSystem.IsWindows()
                ? ["docker.exe", "docker.cmd", "docker.bat"]
                : ["docker"];

            foreach (var dir in pathEnv.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
            {
                var trimmed = dir.Trim().Trim('"');
                if (trimmed.Length == 0)
                {
                    continue;
                }

                foreach (var name in candidates)
                {
                    var full = Path.Combine(trimmed, name);
                    if (File.Exists(full))
                    {
                        return full;
                    }
                }
            }

            return null;
        }
    }
}
