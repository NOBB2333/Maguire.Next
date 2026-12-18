using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Crawler.Abstractions.Delivery;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Incremental;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.Resources;
using Crawler.Benchmarks.WorkloadServer;
using Crawler.Coordination.Redis;
using Crawler.Delivery;
using Crawler.Messaging.Kafka;
using Crawler.Messaging.RabbitMq;
using Crawler.Persistence.PostgreSql;
using Crawler.Runtime.Incremental;
using Npgsql;
using RabbitMQ.Client;
using StackExchange.Redis;
using Xunit;

namespace Crawler.Tests.Integration;

public sealed class Wp07DockerInfrastructureFixture : IAsyncLifetime
{
    private const string RedisImage = "redis:7.4-alpine";
    private const string RabbitMqImage = "rabbitmq:4.0-alpine";
    private const string KafkaImage = "apache/kafka:3.9.0";

    private string? _redisContainerId;
    private string? _rabbitContainerId;
    private string? _kafkaContainerId;

    public int RedisPort { get; private set; }

    public string RedisConnectionString => $"127.0.0.1:{RedisPort},allowAdmin=true,abortConnect=false";

    public int RabbitMqPort { get; private set; }

    public int KafkaPort { get; private set; }

    public string KafkaBootstrapServers => $"127.0.0.1:{KafkaPort}";

    public async Task InitializeAsync()
    {
        try
        {
            var redisTask = StartRedisAsync();
            var rabbitTask = StartRabbitMqAsync();
            var kafkaTask = StartKafkaAsync();
            await Task.WhenAll(redisTask, rabbitTask, kafkaTask);
        }
        catch
        {
            await DisposeAsync();
            throw;
        }
    }

    public async Task DisposeAsync()
    {
        await RemoveContainerBestEffortAsync(_redisContainerId);
        await RemoveContainerBestEffortAsync(_rabbitContainerId);
        await RemoveContainerBestEffortAsync(_kafkaContainerId);
        _redisContainerId = null;
        _rabbitContainerId = null;
        _kafkaContainerId = null;
    }

    private async Task StartRedisAsync()
    {
        var port = AllocateFreeHostLoopbackPort();
        var id = (await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:6379"),
            "--label", "crawler.v7.test=wp07",
            RedisImage,
        ])).Trim();
        _redisContainerId = id;
        RedisPort = port;

        var deadline = DateTimeOffset.UtcNow.AddSeconds(60);
        Exception? lastErr = null;
        while (DateTimeOffset.UtcNow < deadline)
        {
            try
            {
                await using var mux = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},allowAdmin=true,connectTimeout=2000");
                var pong = await mux.GetDatabase().PingAsync();
                if (pong >= TimeSpan.Zero)
                {
                    return;
                }
            }
            catch (Exception ex)
            {
                lastErr = ex;
                await Task.Delay(250);
            }
        }

        throw new TimeoutException($"Redis container '{id}' on port {port} did not become ready.", lastErr);
    }

    private async Task StartRabbitMqAsync()
    {
        var port = AllocateFreeHostLoopbackPort();
        var id = (await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:5672"),
            "--label", "crawler.v7.test=wp07",
            RabbitMqImage,
        ])).Trim();
        _rabbitContainerId = id;
        RabbitMqPort = port;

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
                    return;
                }
            }
            catch (Exception ex)
            {
                lastErr = ex;
                await Task.Delay(400);
            }
        }

        throw new TimeoutException($"RabbitMQ container '{id}' on port {port} did not become ready.", lastErr);
    }

    private async Task StartKafkaAsync()
    {
        var port = AllocateFreeHostLoopbackPort();
        var id = (await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{port}:{port}"),
            "-e", "KAFKA_NODE_ID=1",
            "-e", "KAFKA_PROCESS_ROLES=broker,controller",
            "-e", string.Create(CultureInfo.InvariantCulture, $"KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:{port},CONTROLLER://127.0.0.1:9093"),
            "-e", string.Create(CultureInfo.InvariantCulture, $"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:{port}"),
            "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093",
            "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e", "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS=1",
            "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
            "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
            "--label", "crawler.v7.test=wp07",
            KafkaImage,
        ])).Trim();
        _kafkaContainerId = id;
        KafkaPort = port;

        var deadline = DateTimeOffset.UtcNow.AddSeconds(90);
        Exception? lastErr = null;
        while (DateTimeOffset.UtcNow < deadline)
        {
            try
            {
                using var admin = new AdminClientBuilder(new AdminClientConfig
                {
                    BootstrapServers = $"127.0.0.1:{port}",
                    SocketTimeoutMs = 2000,
                }).Build();
                var meta = admin.GetMetadata(TimeSpan.FromSeconds(2));
                if (meta.Brokers.Count > 0)
                {
                    await KafkaEventPublisher.EnsureTopicExistsAsync($"127.0.0.1:{port}", "wp07-probe", numPartitions: 1);
                    return;
                }
            }
            catch (Exception ex)
            {
                lastErr = ex;
                await Task.Delay(500);
            }
        }

        throw new TimeoutException($"Kafka container '{id}' on port {port} did not become ready.", lastErr);
    }

    private static async Task RemoveContainerBestEffortAsync(string? containerId)
    {
        if (string.IsNullOrWhiteSpace(containerId))
        {
            return;
        }

        try
        {
            await RunDockerCliAsync(["rm", "-f", containerId]);
        }
        catch
        {
            // Best-effort cleanup.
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

[Collection(PostgresIntegrationCollection.Name)]
public sealed class MessagingAndRedisIntegrationTests(
    PostgresContainerFixture postgres,
    Wp07DockerInfrastructureFixture infra) : IClassFixture<Wp07DockerInfrastructureFixture>
{
    private readonly PostgresContainerFixture _postgres = postgres;
    private readonly Wp07DockerInfrastructureFixture _infra = infra;

    [Fact]
    public async Task Redis74_RealDocker_CacheTtl_PubSubWakeup_SingleSlotLuaQuota_AndFlushFailClosed()
    {
        var opts = new RedisCoordinationOptions
        {
            Configuration = _infra.RedisConnectionString,
            KeyPrefix = "crawler",
            TenantId = "tenant-redis-it",
            MaxAllowedTtl = TimeSpan.FromMinutes(10),
            QuotaHashTag = $"slot-{Guid.NewGuid():N}",
        };

        await using var mux = await ConnectionMultiplexer.ConnectAsync(_infra.RedisConnectionString);
        await using var cache = new RedisCacheCoordinator(opts, mux);

        // 1. Strict key prefixing + bounded TTL validation + Get/Set/Remove + TTL expiry.
        Assert.StartsWith("crawler:tenant-redis-it:", cache.FormatKey("k1"), StringComparison.Ordinal);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => cache.SetAsync("bad-ttl", "x"u8.ToArray(), TimeSpan.Zero).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => cache.SetAsync("bad-ttl", "x"u8.ToArray(), TimeSpan.FromDays(30)).AsTask());

        await cache.SetAsync("item-1", "hello-redis-74"u8.ToArray(), TimeSpan.FromSeconds(30));
        var got = await cache.GetAsync("item-1");
        Assert.NotNull(got);
        Assert.Equal("hello-redis-74", Encoding.UTF8.GetString(got!.Value.Span));

        await cache.RemoveAsync("item-1");
        Assert.Null(await cache.GetAsync("item-1"));

        // Short TTL expiration test.
        await cache.SetAsync("ephemeral", "soon-gone"u8.ToArray(), TimeSpan.FromMilliseconds(250));
        await Task.Delay(450);
        Assert.Null(await cache.GetAsync("ephemeral"));

        // 2. Real Redis Pub/Sub WakeupBus delivery.
        var wakeupTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using (var sub = await cache.SubscribeWakeupAsync("outbox-wake", payload =>
        {
            wakeupTcs.TrySetResult(payload);
            return ValueTask.CompletedTask;
        }))
        {
            await Task.Delay(100);
            await cache.PublishWakeupAsync("outbox-wake", "batch-ready-42");
            var received = await wakeupTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("batch-ready-42", received);
        }

        // 3. Single-slot Lua quota authority: concurrency + rate + freeze/confirm + FLUSHDB fail-closed!
        await using var quota = new RedisSingleSlotQuotaAuthority(opts, mux);
        await quota.InitializeEpochAsync();

        var concPolicy = new ResourcePolicy(ResourceScopeKind.Source, "shop-redis", ResourceKind.RequestConcurrency, limit: 3, revision: new PolicyRevision(1));
        var ratePolicy = new ResourcePolicy(ResourceScopeKind.Source, "shop-redis", ResourceKind.RequestRate, limit: 5, burstCapacity: 0, windowSeconds: 60, revision: new PolicyRevision(1));
        await quota.UpdatePolicyAsync(concPolicy);
        await quota.UpdatePolicyAsync(ratePolicy);

        var scope = new ResourceScopeVector(tenantId: new TenantId("tenant-redis-it"), sourceId: "shop-redis");
        var parallelTasks = Enumerable.Range(1, 8)
            .Select(i => Task.Run(async () => await quota.TryAcquireGrantAsync(
                new QuotaGrantRequest(new WorkerId($"w-{i}"), 1, ResourceKind.RequestConcurrency, scope, 1, TimeSpan.FromSeconds(30)))))
            .ToArray();
        var grantResults = await Task.WhenAll(parallelTasks);

        var granted = grantResults.Where(static g => g.IsGranted).ToArray();
        var denied = grantResults.Where(static g => !g.IsGranted).ToArray();
        Assert.Equal(3, granted.Length);
        Assert.Equal(5, denied.Length);
        Assert.All(denied, static d => Assert.Equal(WaitReason.SourceLimit, d.BlockingWaitReason));

        // Freeze worker of grant[0]: occupancy stays preserved in FrozenInFlight (still cannot acquire 4th!).
        var frozenCount = await quota.FreezeWorkerGrantsAsync(granted[0].WorkerId, granted[0].WorkerIncarnation);
        Assert.Equal(1, frozenCount);
        var snapFrozen = await quota.GetScopeSnapshotAsync(ResourceScopeKind.Source, "shop-redis", ResourceKind.RequestConcurrency);
        Assert.Equal(2, snapFrozen.InFlight);
        Assert.Equal(1, snapFrozen.FrozenInFlight);
        Assert.False((await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-extra"), 1, ResourceKind.RequestConcurrency, scope))).IsGranted);

        // Release cannot release frozen grant; ConfirmGrantStoppedAsync reclaims it safely!
        Assert.Equal(0L, await quota.ReleaseConcurrencyGrantAsync(granted[0].GrantId, 1));
        Assert.True(await quota.ConfirmGrantStoppedAsync(granted[0].GrantId));
        Assert.False(await quota.ConfirmGrantStoppedAsync(granted[0].GrantId));

        // Idempotent release of active grant[1].
        Assert.Equal(1L, await quota.ReleaseConcurrencyGrantAsync(granted[1].GrantId, 1));
        Assert.Equal(0L, await quota.ReleaseConcurrencyGrantAsync(granted[1].GrantId, 1));

        // Rate tokens are strictly non-refundable!
        var rateGrant = await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-rate"), 1, ResourceKind.RequestRate, scope, 5));
        Assert.True(rateGrant.IsGranted);
        Assert.Equal(0L, await quota.ReleaseConcurrencyGrantAsync(rateGrant.GrantId, 5));
        Assert.False((await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-rate"), 1, ResourceKind.RequestRate, scope, 1))).IsGranted);

        // Simulate real Redis FLUSHDB / restart wiping boot nonce -> MUST fail closed conservatively!
        var server = mux.GetServer("127.0.0.1", _infra.RedisPort);
        await server.FlushDatabaseAsync();

        var afterFlush = await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-post-flush"), 1, ResourceKind.RequestConcurrency, scope));
        Assert.False(afterFlush.IsGranted);
        Assert.Equal(WaitReason.GrantUnavailable, afterFlush.BlockingWaitReason);

        // Explicitly re-seed authority epoch -> grants resume cleanly!
        await quota.ReSeedAuthorityEpochAsync([concPolicy]);
        var afterReseed = await quota.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-post-reseed"), 1, ResourceKind.RequestConcurrency, scope));
        Assert.True(afterReseed.IsGranted);
    }

    [Fact]
    public async Task RabbitMq40_RealDocker_PublisherConfirms_UnroutableRejection_ManualAck_DlqAndInbox()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var opts = new RabbitMqOptions
        {
            HostName = "127.0.0.1",
            Port = _infra.RabbitMqPort,
            ExchangeName = $"crawler.wp07.{suffix}",
            QueueName = $"crawler.wp07.q.{suffix}",
            BindingRoutingKey = "orders.#",
            PrefetchCount = 4,
            MandatoryRouting = true,
            DeclareTopology = true,
        };

        await using var publisher = new RabbitMqEventPublisher(opts);
        await using var consumer = new RabbitMqEventConsumer(opts);
        await publisher.InitializeAsync();
        await consumer.StartAsync();

        // 1. Valid routed event -> publisher confirm succeeds -> manual ack after inbox processing!
        var inbox = new InMemoryInboxStore();
        var processor = new IdempotentInboxProcessor(inbox, "rmq-consumer-1");
        var evtOk = new EventId($"evt-rmq-ok-{suffix}");
        await publisher.PublishAsync(new OutboxMessage(evtOk, "orders.created", "orders.created", "{\"id\":101}"u8.ToArray(), "ord-101", DateTimeOffset.UtcNow, 0));

        var sideEffects = 0;
        var (receivedOk, procRes) = await processor.ConsumeAndProcessOneAsync(
            consumer,
            TimeSpan.FromSeconds(10),
            (env, _) =>
            {
                Assert.Equal(evtOk, env.EventId);
                Assert.Equal("{\"id\":101}", Encoding.UTF8.GetString(env.PayloadUtf8.Span));
                sideEffects++;
                return ValueTask.CompletedTask;
            });

        Assert.NotNull(receivedOk);
        Assert.Equal(InboxProcessResult.ProcessedFirstTime, procRes);
        Assert.Equal(1, sideEffects);

        // 2. Unroutable routing key with mandatory:true -> broker sends basic.return -> throws UnroutableMessageException!
        var evtUnroutable = new EventId($"evt-rmq-unroutable-{suffix}");
        var unroutableEx = await Assert.ThrowsAsync<UnroutableMessageException>(() =>
            publisher.PublishAsync(new OutboxMessage(evtUnroutable, "unmatched.dead.route", "unmatched.evt", "{}"u8.ToArray(), null, DateTimeOffset.UtcNow, 0)).AsTask());
        Assert.Equal(evtUnroutable, unroutableEx.EventId);
        Assert.Equal((ushort)312, unroutableEx.BrokerReplyCode);

        // 3. RejectAsync(requeue: false) routes permanently failed message into durable Dead-Letter Queue (*.dlq)!
        var evtPoison = new EventId($"evt-rmq-poison-{suffix}");
        await publisher.PublishAsync(new OutboxMessage(evtPoison, "orders.poison", "orders.poison", "{\"poison\":true}"u8.ToArray(), "ord-poison", DateTimeOffset.UtcNow, 0));

        var poisonEnv = await consumer.ReceiveOneAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(poisonEnv);
        Assert.Equal(evtPoison, poisonEnv!.EventId);
        await consumer.RejectAsync(poisonEnv, requeue: false);

        // Read directly from the DLQ using a second RabbitMqEventConsumer!
        await using var dlqConsumer = new RabbitMqEventConsumer(new RabbitMqOptions
        {
            HostName = "127.0.0.1",
            Port = _infra.RabbitMqPort,
            ExchangeName = opts.EffectiveDeadLetterExchangeName,
            QueueName = opts.EffectiveDeadLetterQueueName,
            DeclareTopology = false,
            PrefetchCount = 4,
        });

        var deadLettered = await dlqConsumer.ReceiveOneAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(deadLettered);
        Assert.Equal(evtPoison, deadLettered!.EventId);
        await dlqConsumer.AcknowledgeAsync(deadLettered);
    }

    [Fact]
    public async Task Kafka39_RealDocker_AcksAll_BusinessKeyPartitioning_ManualCommit_AndOffsetReplayZeroDuplicates()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var topic = $"crawler.wp07.kafka.{suffix}";
        await KafkaEventPublisher.EnsureTopicExistsAsync(_infra.KafkaBootstrapServers, topic, numPartitions: 3, replicationFactor: 1);

        var opts = new KafkaOptions
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            DefaultTopic = topic,
            SubscribeTopics = [topic],
            GroupId = $"wp07-group-{suffix}",
            RequireAllAcks = true,
            EnableIdempotence = true,
        };

        using var publisher = new KafkaEventPublisher(opts);
        using var consumer = new KafkaEventConsumer(opts);

        string[] businessKeys = ["sku-alpha", "sku-beta", "sku-gamma"];
        var expectedEvents = new List<EventId>();

        for (var i = 0; i < 12; i++)
        {
            var key = businessKeys[i % businessKeys.Length];
            var evtId = new EventId($"evt-kafka-{suffix}-{i:D2}");
            expectedEvents.Add(evtId);
            await publisher.PublishAsync(new OutboxMessage(
                evtId,
                topic,
                "price.changed",
                Encoding.UTF8.GetBytes($"{{\"seq\":{i},\"key\":\"{key}\"}}"),
                key,
                DateTimeOffset.UtcNow,
                0));
        }

        // First pass: consume all 12 messages manually, verify partition affinity per business key, and commit!
        var inbox = new InMemoryInboxStore();
        var processor = new IdempotentInboxProcessor(inbox, $"kafka-consumer-{suffix}");
        var partitionsByKey = new Dictionary<string, HashSet<int>>(StringComparer.Ordinal);
        var executedEvents = new List<string>();

        for (var i = 0; i < 12; i++)
        {
            var (env, res) = await processor.ConsumeAndProcessOneAsync(
                consumer,
                TimeSpan.FromSeconds(15),
                (e, _) =>
                {
                    executedEvents.Add(e.EventId.Value);
                    return ValueTask.CompletedTask;
                });

            Assert.NotNull(env);
            Assert.Equal(InboxProcessResult.ProcessedFirstTime, res);

            var (_, partition, _) = KafkaEventConsumer.ParseOffsetToken(env!.DeliveryTagOrOffset);
            if (!partitionsByKey.TryGetValue(env.PartitionKey!, out var set))
            {
                set = [];
                partitionsByKey[env.PartitionKey!] = set;
            }

            set.Add(partition);
        }

        Assert.Equal(12, executedEvents.Count);
        // Every identical business partition key MUST map deterministically to a single Kafka partition!
        foreach (var kvp in partitionsByKey)
        {
            Assert.Single(kvp.Value);
        }

        // Explicit offset-0 replay: seek all assigned partitions to Offset.Beginning and replay all 12 events!
        await consumer.ResetToBeginningAsync();
        var replayedDuplicates = 0;
        for (var i = 0; i < 12; i++)
        {
            var (env, res) = await processor.ConsumeAndProcessOneAsync(
                consumer,
                TimeSpan.FromSeconds(15),
                (e, _) =>
                {
                    executedEvents.Add(e.EventId.Value);
                    return ValueTask.CompletedTask;
                });

            Assert.NotNull(env);
            Assert.Equal(InboxProcessResult.DuplicateSkipped, res);
            replayedDuplicates++;
        }

        Assert.Equal(12, replayedDuplicates);
        Assert.Equal(12, executedEvents.Count); // ZERO duplicate business side effects!
    }

    [Fact]
    public async Task EndToEnd_Postgres16_LiveKestrel_RealRabbitMq_RealKafka_P16_And_R08()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var isolatedDbName = $"crawler_wp07_{suffix}";

        // Create a dedicated database inside the shared PG 16 container so fresh V001–V006 migration
        // AND Outbox/Inbox dispatch run with zero cross-test pollution!
        await using (var adminConn = new NpgsqlConnection(_postgres.ConnectionString))
        {
            await adminConn.OpenAsync();
            await using var createDbCmd = new NpgsqlCommand($"CREATE DATABASE \"{isolatedDbName}\";", adminConn);
            await createDbCmd.ExecuteNonQueryAsync();
        }

        var isolatedCsb = new NpgsqlConnectionStringBuilder(_postgres.ConnectionString)
        {
            Database = isolatedDbName,
        };

        try
        {
            await RunEndToEndP16AndR08CoreAsync(isolatedCsb.ConnectionString, suffix);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            try
            {
                await using var adminConn = new NpgsqlConnection(_postgres.ConnectionString);
                await adminConn.OpenAsync();
                await using var dropDbCmd = new NpgsqlCommand(
                    $"DROP DATABASE IF EXISTS \"{isolatedDbName}\" WITH (FORCE);",
                    adminConn);
                await dropDbCmd.ExecuteNonQueryAsync();
            }
            catch
            {
                // Best-effort isolated DB cleanup.
            }
        }
    }

    private async Task RunEndToEndP16AndR08CoreAsync(string isolatedConnectionString, string suffix)
    {
        var pgOpts = new PostgresPersistenceOptions { ConnectionString = isolatedConnectionString };
        await using var frontier = new PostgresFrontierStore(pgOpts);
        var appliedMigrations = await frontier.MigrateAsync();
        Assert.Equal(7, appliedMigrations.Count);
        Assert.Contains(PostgresMigrationRunner.IncrementalAndDeliverySchemaVersion, appliedMigrations);
        Assert.Contains(PostgresMigrationRunner.ClusterCoordinationSchemaVersion, appliedMigrations);
        Assert.Empty(await frontier.MigrateAsync());

        var incStore = frontier.CreateIncrementalStateStore();
        var pgOutbox = frontier.CreateOutboxStore();
        var pgInbox = frontier.CreateInboxStore();
        var engine = new FourLayerIncrementalEngine(incStore);

        await using var workload = await WorkloadServerApp.StartAsync(new WorkloadServerOptions());
        using var http = new HttpClient { BaseAddress = workload.BaseAddress };

        var tenant = new TenantId($"tenant-p16-{suffix}");
        var policy = new RefreshGroupPolicy(
            $"prices-{suffix}",
            tenant,
            "kestrel-live",
            TimeSpan.FromSeconds(5),
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMinutes(10));

        var rmqTopic = $"p16.rmq.{suffix}";
        var kafkaTopic = $"p16.kafka.{suffix}";
        await KafkaEventPublisher.EnsureTopicExistsAsync(_infra.KafkaBootstrapServers, kafkaTopic, numPartitions: 2, replicationFactor: 1);

        var skus = Enumerable.Range(1, 5).Select(i => $"SKU-{suffix}-{i:D2}").ToArray();
        var emittedEventIds = new List<EventId>();

        async Task<(long TotalBytes, int Status304Count, int ChangedCount)> RefreshAllSkusAsync(bool routeToKafka)
        {
            var totalBytes = 0L;
            var count304 = 0;
            var changed = 0;

            foreach (var sku in skus)
            {
                var relPath = $"/api/incremental/product/{sku}";
                var fullUrl = new Uri(workload.BaseAddress, relPath).ToString();
                var valKey = new RequestValidatorKey(tenant, "kestrel-live", "anon", "Accept-Encoding", fullUrl);

                var cond = await engine.BuildConditionalHeadersAsync(valKey, "v1", 1);
                using var req = new HttpRequestMessage(HttpMethod.Get, relPath);
                if (!string.IsNullOrWhiteSpace(cond.IfNoneMatch))
                {
                    req.Headers.TryAddWithoutValidation("If-None-Match", cond.IfNoneMatch);
                }

                using var resp = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead);
                var status = (int)resp.StatusCode;
                var etag = resp.Headers.ETag?.ToString();
                var lastMod = resp.Content.Headers.LastModified;

                Stream? bodyStream = status == 200 ? await resp.Content.ReadAsStreamAsync() : null;
                var outcome = await engine.ProcessResponseAsync(new IncrementalResponseInput(
                    policy,
                    valKey,
                    "product_price",
                    sku,
                    "v1",
                    1,
                    httpStatusCode: status,
                    responseBodyStream: bodyStream,
                    responseETag: etag,
                    responseLastModified: lastMod,
                    cachedPayloadRef: status == 200 ? $"cache://{tenant.Value}/{sku}/{etag}" : null,
                    parseBusinessPayloadAsync: status == 200 ? ParseLiveProductAsync : null,
                    buildChangedEvent: p =>
                    {
                        var evtId = new EventId($"evt-e2e-{suffix}-{sku}-{Guid.NewGuid():N}"[..48]);
                        var evtType = routeToKafka ? "kafka.price.changed" : "rmq.price.changed";
                        var targetTopic = routeToKafka ? kafkaTopic : rmqTopic;
                        return new OutboxMessage(evtId, targetTopic, evtType, Encoding.UTF8.GetBytes(p.CanonicalPayloadJson), sku, DateTimeOffset.UtcNow, 0);
                    }));

                totalBytes += outcome.BodyBytesDownloaded;
                if (outcome.WasNotModified304)
                {
                    count304++;
                }

                if (outcome.BusinessOutcome is { Status: BusinessUpsertStatus.Inserted or BusinessUpsertStatus.Updated } bo)
                {
                    changed++;
                    if (bo.EmittedEventId.HasValue)
                    {
                        emittedEventIds.Add(bo.EmittedEventId.Value);
                    }
                }
            }

            return (totalBytes, count304, changed);
        }

        // Pass 1: Initial live HTTP 200 fetch of 5 products -> 5 entities, 5 history rows, 5 PG Outbox events routed to RabbitMQ!
        var pass1 = await RefreshAllSkusAsync(routeToKafka: false);
        Assert.True(pass1.TotalBytes > 0);
        Assert.Equal(0, pass1.Status304Count);
        Assert.Equal(5, pass1.ChangedCount);
        Assert.Equal(5, emittedEventIds.Count);

        // Pass 2 (P16 0% change): Live Kestrel returns HTTP 304 Not Modified -> 0 body downloaded, 0 history versions, 0 changed events!
        var pass2 = await RefreshAllSkusAsync(routeToKafka: false);
        Assert.Equal(0L, pass2.TotalBytes);
        Assert.Equal(5, pass2.Status304Count);
        Assert.Equal(0, pass2.ChangedCount);
        Assert.Equal(5, emittedEventIds.Count);
        foreach (var sku in skus)
        {
            Assert.Single(await incStore.ListBusinessEntityHistoryAsync(tenant, "product_price", sku));
        }

        // Mutate SKU #3 price live on Kestrel -> Pass 3 detects ONLY that 1 change (4x 304 with 0 bytes, 1x 200 with v2 + Kafka Outbox event)!
        using var mutateResp = await http.PostAsync($"/api/incremental/product/{skus[2]}/price?price=79.95", content: null);
        mutateResp.EnsureSuccessStatusCode();

        var pass3 = await RefreshAllSkusAsync(routeToKafka: true);
        Assert.Equal(4, pass3.Status304Count);
        Assert.Equal(1, pass3.ChangedCount);
        Assert.Equal(6, emittedEventIds.Count);
        Assert.Equal(2, (await incStore.ListBusinessEntityHistoryAsync(tenant, "product_price", skus[2])).Count);

        // R08 End-to-End: Dispatch PG 16 Outbox -> EventRouter -> REAL RabbitMQ 4.0 + REAL Kafka 3.9 -> PG 16 Inbox!
        var rmqOpts = new RabbitMqOptions
        {
            HostName = "127.0.0.1",
            Port = _infra.RabbitMqPort,
            ExchangeName = $"crawler.e2e.{suffix}",
            QueueName = $"crawler.e2e.q.{suffix}",
            BindingRoutingKey = "#",
            MandatoryRouting = true,
            DeclareTopology = true,
        };
        var kafkaOpts = new KafkaOptions
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            DefaultTopic = kafkaTopic,
            SubscribeTopics = [kafkaTopic],
            GroupId = $"e2e-group-{suffix}",
            RequireAllAcks = true,
            EnableIdempotence = true,
        };

        await using var rmqPub = new RabbitMqEventPublisher(rmqOpts);
        await using var rmqConsumer = new RabbitMqEventConsumer(rmqOpts);
        using var kafkaPub = new KafkaEventPublisher(kafkaOpts);
        using var kafkaConsumer = new KafkaEventConsumer(kafkaOpts);

        await rmqPub.InitializeAsync();
        await rmqConsumer.StartAsync();

        var router = new EventRouter(
            new Dictionary<string, IEventPublisher>
            {
                ["rmq"] = rmqPub,
                ["kafka"] = kafkaPub,
            },
            [
                new EventRouteRule("rmq.", rmqTopic, "rmq"),
                new EventRouteRule("kafka.", kafkaTopic, "kafka"),
            ]);

        var dispatcher = new OutboxDispatcher(pgOutbox, router, new OutboxDispatcherOptions { BatchSize = 64 });
        var allLatencies = new List<TimeSpan>();
        var totalDelivered = 0;

        for (var attempt = 0; attempt < 5 && totalDelivered < 6; attempt++)
        {
            var summary = await dispatcher.DispatchOnceAsync();
            totalDelivered += summary.DeliveredCount;
            allLatencies.AddRange(summary.DeliveryLatencies);
            if (summary.ClaimedCount == 0)
            {
                break;
            }
        }

        // Verify all 6 events emitted by this test are marked Delivered in authoritative PostgreSQL 16!
        foreach (var evtId in emittedEventIds)
        {
            var rec = await pgOutbox.GetOutboxRecordAsync(evtId);
            Assert.NotNull(rec);
            Assert.Equal(OutboxStatus.Delivered, rec!.Status);
            Assert.NotNull(rec.DeliveredAtUtc);
            var latency = rec.DeliveredAtUtc!.Value - rec.CreatedAtUtc;
            Assert.True(latency <= TimeSpan.FromSeconds(5), $"R08 P95 delivery latency breached: {latency.TotalMilliseconds:F1}ms > 5000ms.");
        }

        // Consume all 5 RabbitMQ events + 1 Kafka event through PG 16 IdempotentInboxProcessor!
        var pgProcessor = new IdempotentInboxProcessor(pgInbox, $"pg-e2e-consumer-{suffix}");
        var consumedUnique = new ConcurrentBag<string>();

        for (var i = 0; i < 5; i++)
        {
            var (env, res) = await pgProcessor.ConsumeAndProcessOneAsync(
                rmqConsumer,
                TimeSpan.FromSeconds(10),
                (e, _) => { consumedUnique.Add(e.EventId.Value); return ValueTask.CompletedTask; });
            Assert.NotNull(env);
            Assert.Equal(InboxProcessResult.ProcessedFirstTime, res);
        }

        var (kEnv, kRes) = await pgProcessor.ConsumeAndProcessOneAsync(
            kafkaConsumer,
            TimeSpan.FromSeconds(15),
            (e, _) => { consumedUnique.Add(e.EventId.Value); return ValueTask.CompletedTask; });
        Assert.NotNull(kEnv);
        Assert.Equal(InboxProcessResult.ProcessedFirstTime, kRes);

        // Replay Kafka from offset 0 -> PG 16 Inbox deduplicates -> ZERO duplicate side effects!
        await kafkaConsumer.SeekToBeginningAsync();
        var (kReplayEnv, kReplayRes) = await pgProcessor.ConsumeAndProcessOneAsync(
            kafkaConsumer,
            TimeSpan.FromSeconds(15),
            (e, _) => { consumedUnique.Add(e.EventId.Value); return ValueTask.CompletedTask; });
        Assert.NotNull(kReplayEnv);
        Assert.Equal(InboxProcessResult.DuplicateSkipped, kReplayRes);

        Assert.Equal(6, consumedUnique.Count);
        Assert.Equal(6, consumedUnique.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task Redis74_WP07_04_05_07_MultiNodeClusterNonce_WildcardPropagation_IdempotencyConflict_LargeIncarnation_BoundedMemory_AndLiveSnapshots()
    {
        var hashTag = $"reg-{Guid.NewGuid():N}";
        var opts = new RedisCoordinationOptions
        {
            Configuration = _infra.RedisConnectionString,
            TenantId = "tenant-redis-reg",
            QuotaHashTag = hashTag,
        };

        await using var mux = await ConnectionMultiplexer.ConnectAsync(_infra.RedisConnectionString);
        await using var nodeA = new RedisSingleSlotQuotaAuthority(opts, mux);
        await using var nodeB = new RedisSingleSlotQuotaAuthority(opts, mux);

        // 1. WP07-04: Two independent nodes calling InitializeEpochAsync share the EXACT same cluster nonce (SET NX)!
        await nodeA.InitializeEpochAsync();
        await nodeB.InitializeEpochAsync();
        Assert.Equal(nodeA.ActiveBootNonce, nodeB.ActiveBootNonce);

        // 2. WP07-07: Unconfigured scope snapshot returns Limit=long.MaxValue, Available=long.MaxValue!
        var unconfiguredSnap = await nodeA.GetScopeSnapshotAsync(ResourceScopeKind.Source, "unconfigured-src", ResourceKind.RequestConcurrency);
        Assert.Equal(long.MaxValue, unconfiguredSnap.Limit);
        Assert.Equal(long.MaxValue, unconfiguredSnap.Available);
        Assert.Equal(WaitReason.None, unconfiguredSnap.PrimaryWaitReason);

        // 3. WP07-05: Wildcard "*" propagation to active inherited scopes, idle pruning, and inherited -> explicit upgrade!
        await nodeA.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 5, revision: new PolicyRevision(1)));

        var wildScope = new ResourceScopeVector(tenantId: new TenantId("tenant-redis-reg"), sourceId: "src-wild");
        var idleScope = new ResourceScopeVector(tenantId: new TenantId("tenant-redis-reg"), sourceId: "src-idle");

        // Acquire 3 active grants across nodeA and nodeB (proving shared nonce & atomic single-slot coordination!).
        var g1 = await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-a"), 1, ResourceKind.RequestConcurrency, wildScope, 2));
        var g2 = await nodeB.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-b"), 1, ResourceKind.RequestConcurrency, wildScope, 1));
        var gIdle = await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-a"), 1, ResourceKind.RequestConcurrency, idleScope, 1));
        Assert.True(g1.IsGranted && g2.IsGranted && gIdle.IsGranted);

        // Release gIdle -> idle inherited scope "src-idle" must be pruned cleanly!
        Assert.Equal(1L, await nodeA.ReleaseConcurrencyGrantAsync(gIdle.GrantId, 1));

        // WP07-R2-03: GetPolicyAsync MUST return null for inherited-only concrete scopes (matching ListPoliciesAsync)!
        Assert.Null(await nodeA.GetPolicyAsync(ResourceScopeKind.Source, "src-wild", ResourceKind.RequestConcurrency));
        Assert.NotNull(await nodeA.GetPolicyAsync(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency));

        // Dynamically reduce wildcard "*" limit 5 -> 2 (rev 2): active inherited "src-wild" (inFlight=3) MUST enter Draining & block new admission!
        await nodeB.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "*", ResourceKind.RequestConcurrency, limit: 2, revision: new PolicyRevision(2)));
        var snapWildDraining = await nodeA.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-wild", ResourceKind.RequestConcurrency);
        Assert.Equal(2L, snapWildDraining.Limit);
        Assert.Equal(3L, snapWildDraining.InFlight);
        Assert.Equal(PolicyEnforcementState.Draining, snapWildDraining.EnforcementState);
        Assert.False((await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-c"), 1, ResourceKind.RequestConcurrency, wildScope, 1))).IsGranted);

        // Upgrade inherited "src-wild" to an explicit policy with rev=1 (lower than wildcard rev=2) -> MUST succeed (exempt when upgrading inherited->explicit)!
        var upgraded = await nodeA.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-wild", ResourceKind.RequestConcurrency, limit: 6, revision: new PolicyRevision(1)));
        Assert.Equal(6L, upgraded.Limit);
        Assert.Equal(PolicyEnforcementState.Applied, upgraded.EnforcementState);
        Assert.NotNull(await nodeA.GetPolicyAsync(ResourceScopeKind.Source, "src-wild", ResourceKind.RequestConcurrency));

        // Clean up active grants.
        Assert.Equal(2L, await nodeA.ReleaseConcurrencyGrantAsync(g1.GrantId, 2));
        Assert.Equal(1L, await nodeB.ReleaseConcurrencyGrantAsync(g2.GrantId, 1));

        // 4. WP07-05: Conflicting IdempotencyGrantId with different qty or scopeVector MUST throw InvalidOperationException!
        var idemId = $"idem-conflict-{Guid.NewGuid():N}";
        var idemOk = await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(
            new WorkerId("w-idem"), 1, ResourceKind.RequestConcurrency, wildScope, requestedQuantity: 1, idempotencyGrantId: idemId));
        Assert.True(idemOk.IsGranted);

        // Exact replay succeeds without double-deducting.
        var idemReplay = await nodeB.TryAcquireGrantAsync(new QuotaGrantRequest(
            new WorkerId("w-idem"), 1, ResourceKind.RequestConcurrency, wildScope, requestedQuantity: 1, idempotencyGrantId: idemId));
        Assert.True(idemReplay.IsGranted);
        Assert.Equal(idemOk.GrantId, idemReplay.GrantId);

        // Conflicting quantity throws!
        await Assert.ThrowsAsync<InvalidOperationException>(() => nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(
            new WorkerId("w-idem"), 1, ResourceKind.RequestConcurrency, wildScope, requestedQuantity: 2, idempotencyGrantId: idemId)).AsTask());
        // Conflicting scopeVector throws!
        await Assert.ThrowsAsync<InvalidOperationException>(() => nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(
            new WorkerId("w-idem"), 1, ResourceKind.RequestConcurrency, idleScope, requestedQuantity: 1, idempotencyGrantId: idemId)).AsTask());

        Assert.Equal(1L, await nodeA.ReleaseConcurrencyGrantAsync(idemId, 1));

        // 5. WP07-07: Large WorkerIncarnation (DateTimeOffset.UtcNow.UtcTicks >= 6.3e17 > 1e14) MUST round-trip with zero Lua scientific notation error!
        var largeIncarnation = DateTimeOffset.UtcNow.UtcTicks;
        Assert.True(largeIncarnation > 100_000_000_000_000L);
        var bigIncWorker = new WorkerId("w-big-inc");
        var bigGrant = await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(
            bigIncWorker, largeIncarnation, ResourceKind.RequestConcurrency, wildScope, 1));
        Assert.True(bigGrant.IsGranted);
        Assert.Equal(largeIncarnation, bigGrant.WorkerIncarnation);

        var listedBig = await nodeB.ListWorkerGrantsAsync(bigIncWorker, largeIncarnation);
        Assert.Single(listedBig);
        Assert.Equal(largeIncarnation, listedBig[0].WorkerIncarnation);
        Assert.Equal(1, await nodeA.FreezeWorkerGrantsAsync(bigIncWorker, largeIncarnation));
        Assert.True(await nodeB.ConfirmGrantStoppedAsync(bigGrant.GrantId));
        Assert.Empty(await nodeA.ListWorkerGrantsAsync(bigIncWorker, largeIncarnation));

        // 6. WP07-07: Non-idempotent rate grants MUST NOT persist into Redis grants hash (bounded memory under high RPS)!
        var rateScope = new ResourceScopeVector(tenantId: new TenantId("tenant-redis-reg"), sourceId: "src-bounded-rate");
        await nodeA.UpdatePolicyAsync(new ResourcePolicy(ResourceScopeKind.Source, "src-bounded-rate", ResourceKind.RequestRate, limit: 100, burstCapacity: 50, windowSeconds: 1, revision: new PolicyRevision(1)));
        var db = mux.GetDatabase();
        var grantsBefore = await db.HashLengthAsync($"{nodeA.HashSlotPrefix}:grants");
        for (var i = 0; i < 40; i++)
        {
            var rg = await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-rate-burst"), 1, ResourceKind.RequestRate, rateScope, 1));
            Assert.True(rg.IsGranted);
        }

        var grantsAfter = await db.HashLengthAsync($"{nodeA.HashSlotPrefix}:grants");
        Assert.Equal(grantsBefore, grantsAfter); // ZERO leaked entries for non-idempotent rate grants!

        // 6b. WP07-R2-03: Wildcard "*" rate policy update prunes idle inherited rate scopes (cTokens >= cNewCap) while preserving hot throttled ones!
        await nodeA.UpdatePolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source, "*", ResourceKind.RequestRate, limit: 10, burstCapacity: 0, windowSeconds: 10, revision: new PolicyRevision(1)));
        var idleRateScope = new ResourceScopeVector(tenantId: new TenantId("tenant-redis-reg"), sourceId: "src-rate-idle");
        var hotRateScope = new ResourceScopeVector(tenantId: new TenantId("tenant-redis-reg"), sourceId: "src-rate-hot");

        Assert.True((await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-r"), 1, ResourceKind.RequestRate, idleRateScope, 1))).IsGranted); // ~9 tokens left
        Assert.True((await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-r"), 1, ResourceKind.RequestRate, hotRateScope, 9))).IsGranted);  // ~1 token left

        // Both are inherited-only so GetPolicyAsync returns null for both.
        Assert.Null(await nodeA.GetPolicyAsync(ResourceScopeKind.Source, "src-rate-idle", ResourceKind.RequestRate));
        Assert.Null(await nodeA.GetPolicyAsync(ResourceScopeKind.Source, "src-rate-hot", ResourceKind.RequestRate));

        var idleRateField = $"{(int)ResourceScopeKind.Source}\x1fsrc-rate-idle\x1f{(int)ResourceKind.RequestRate}";
        var hotRateField = $"{(int)ResourceScopeKind.Source}\x1fsrc-rate-hot\x1f{(int)ResourceKind.RequestRate}";
        Assert.True(await db.HashExistsAsync($"{nodeA.HashSlotPrefix}:policies", idleRateField));
        Assert.True(await db.SetContainsAsync($"{nodeA.HashSlotPrefix}:inh_fields", idleRateField));
        Assert.True(await db.HashExistsAsync($"{nodeA.HashSlotPrefix}:policies", hotRateField));

        // Update wildcard "*" rate to limit=5 (cNewCap=5): src-rate-idle (~9 >= 5) MUST be pruned; src-rate-hot (~1 < 5) MUST remain!
        await nodeB.UpdatePolicyAsync(new ResourcePolicy(
            ResourceScopeKind.Source, "*", ResourceKind.RequestRate, limit: 5, burstCapacity: 0, windowSeconds: 10, revision: new PolicyRevision(2)));

        Assert.False(await db.HashExistsAsync($"{nodeA.HashSlotPrefix}:policies", idleRateField));
        Assert.False(await db.SetContainsAsync($"{nodeA.HashSlotPrefix}:inh_fields", idleRateField));
        Assert.True(await db.HashExistsAsync($"{nodeA.HashSlotPrefix}:policies", hotRateField));
        var hotSnap = await nodeA.GetScopeSnapshotAsync(ResourceScopeKind.Source, "src-rate-hot", ResourceKind.RequestRate);
        Assert.Equal(5L, hotSnap.Limit);
        Assert.Equal(2L, hotSnap.Revision.Value);
        Assert.True(hotSnap.Available <= 2L, $"Hot inherited rate scope should preserve remaining tokens (~1), got {hotSnap.Available}.");

        // 7. WP07-04: FLUSHDB fails BOTH nodes closed -> explicit shared ReSeed recovers BOTH nodes!
        await mux.GetServer("127.0.0.1", _infra.RedisPort).FlushDatabaseAsync();
        Assert.Equal(WaitReason.GrantUnavailable, (await nodeA.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-a"), 1, ResourceKind.RequestConcurrency, wildScope))).BlockingWaitReason);
        Assert.Equal(WaitReason.GrantUnavailable, (await nodeB.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-b"), 1, ResourceKind.RequestConcurrency, wildScope))).BlockingWaitReason);

        var recoveryNonce = $"recovery-{Guid.NewGuid():N}";
        await nodeA.ReSeedAuthorityEpochAsync([new ResourcePolicy(ResourceScopeKind.Source, "src-wild", ResourceKind.RequestConcurrency, limit: 4, revision: new PolicyRevision(1))], recoveryNonce);
        await nodeB.ReSeedAuthorityEpochAsync(authoritativePolicies: null, explicitNonce: recoveryNonce);
        Assert.True((await nodeB.TryAcquireGrantAsync(new QuotaGrantRequest(new WorkerId("w-b"), 1, ResourceKind.RequestConcurrency, wildScope))).IsGranted);
    }

    [Fact]
    public async Task RabbitMq40_WP07_03_StaleChannelGenerationRejectedAfterReconnect()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var opts = new RabbitMqOptions
        {
            HostName = "127.0.0.1",
            Port = _infra.RabbitMqPort,
            ExchangeName = $"crawler.wp0703.{suffix}",
            QueueName = $"crawler.wp0703.q.{suffix}",
            BindingRoutingKey = "gen.#",
            PrefetchCount = 4,
            MandatoryRouting = true,
            DeclareTopology = true,
        };

        await using var publisher = new RabbitMqEventPublisher(opts);
        await using var consumer = new RabbitMqEventConsumer(opts);
        await publisher.InitializeAsync();
        await consumer.StartAsync();

        var evtId = new EventId($"evt-gen-{suffix}");
        await publisher.PublishAsync(new OutboxMessage(evtId, "gen.item", "gen.item", "{\"v\":1}"u8.ToArray(), "k1", DateTimeOffset.UtcNow, 0));

        // Receive on channel generation 1 without acking yet.
        var gen1Env = await consumer.ReceiveOneAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(gen1Env);
        Assert.Equal(1L, consumer.CurrentChannelGeneration);
        Assert.StartsWith("1:", gen1Env!.DeliveryTagOrOffset, StringComparison.Ordinal);

        // Force channel reconnect -> channel generation increments to 2 and unacked message requeues cleanly on broker!
        await consumer.ReconnectAsync();
        Assert.Equal(2L, consumer.CurrentChannelGeneration);

        // Attempting to Acknowledge or Reject the stale generation-1 envelope MUST be rejected!
        await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.AcknowledgeAsync(gen1Env).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.RejectAsync(gen1Env, requeue: false).AsTask());

        // Redelivered message arrives on channel generation 2 -> AcknowledgeAsync succeeds!
        var gen2Env = await consumer.ReceiveOneAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(gen2Env);
        Assert.Equal(evtId, gen2Env!.EventId);
        Assert.StartsWith("2:", gen2Env.DeliveryTagOrOffset, StringComparison.Ordinal);
        await consumer.AcknowledgeAsync(gen2Env);
    }

    [Fact]
    public async Task Kafka39_WP07_10_SeekToOffsetBeforeAnyReceive_SucceedsDeterministically()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var topic = $"crawler.wp0710.{suffix}";
        await KafkaEventPublisher.EnsureTopicExistsAsync(_infra.KafkaBootstrapServers, topic, numPartitions: 1, replicationFactor: 1);

        var pubOpts = new KafkaOptions
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            DefaultTopic = topic,
            GroupId = $"wp0710-grp-{suffix}",
            RequireAllAcks = true,
            EnableIdempotence = true,
        };

        using var publisher = new KafkaEventPublisher(pubOpts);
        for (var i = 0; i < 5; i++)
        {
            await publisher.PublishAsync(new OutboxMessage(
                new EventId($"evt-seek-{suffix}-{i}"),
                topic,
                "seek.test",
                Encoding.UTF8.GetBytes($"{{\"offset\":{i}}}"),
                "single-partition-key",
                DateTimeOffset.UtcNow,
                0));
        }

        // Open a brand-new consumer and invoke SeekToOffsetAsync BEFORE any ReceiveOneAsync call (WP07-10)!
        using var freshConsumer = new KafkaEventConsumer(new KafkaOptions
        {
            BootstrapServers = _infra.KafkaBootstrapServers,
            DefaultTopic = topic,
            SubscribeTopics = [topic],
            GroupId = $"wp0710-fresh-{suffix}",
        });

        await freshConsumer.SeekToOffsetAsync(topic, partition: 0, offset: 3);

        var env3 = await freshConsumer.ReceiveOneAsync(TimeSpan.FromSeconds(15));
        Assert.NotNull(env3);
        Assert.Equal($"evt-seek-{suffix}-3", env3!.EventId.Value);
        var (_, part3, off3) = KafkaEventConsumer.ParseOffsetToken(env3.DeliveryTagOrOffset);
        Assert.Equal(0, part3);
        Assert.Equal(3L, off3);
        await freshConsumer.AcknowledgeAsync(env3);

        var env4 = await freshConsumer.ReceiveOneAsync(TimeSpan.FromSeconds(15));
        Assert.NotNull(env4);
        Assert.Equal($"evt-seek-{suffix}-4", env4!.EventId.Value);
        await freshConsumer.AcknowledgeAsync(env4);
    }

    [Fact]
    public async Task Postgres16_WP07_01_02_08_14_TransactionalInbox_TwoPhaseLeaseCrash_OutboxEpochFencing_And304Touch()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var isolatedDbName = $"crawler_wp07_reg_{suffix}";

        await using (var adminConn = new NpgsqlConnection(_postgres.ConnectionString))
        {
            await adminConn.OpenAsync();
            await using var createCmd = new NpgsqlCommand($"CREATE DATABASE \"{isolatedDbName}\";", adminConn);
            await createCmd.ExecuteNonQueryAsync();
        }

        var isolatedCs = new NpgsqlConnectionStringBuilder(_postgres.ConnectionString)
        {
            Database = isolatedDbName,
        }.ConnectionString;

        try
        {
            var pgOpts = new PostgresPersistenceOptions { ConnectionString = isolatedCs };
            await using var frontier = new PostgresFrontierStore(pgOpts);
            await frontier.MigrateAsync();
            var pgOutbox = frontier.CreateOutboxStore();
            var pgInbox = frontier.CreateInboxStore();
            var pgInc = frontier.CreateIncrementalStateStore();

            // 1. WP07-02: Real PG 16 ExecuteIdempotentTransactionAsync rolls back BOTH inbox & business write on throw, commits atomically on retry!
            await using (var setupConn = new NpgsqlConnection(isolatedCs))
            {
                await setupConn.OpenAsync();
                await using var ddl = new NpgsqlCommand("CREATE TABLE runtime.wp07_biz_ledger (id TEXT PRIMARY KEY);", setupConn);
                await ddl.ExecuteNonQueryAsync();
            }

            var txEvt = new EventId($"evt-pg-tx-{suffix}");
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await pgInbox.ExecuteIdempotentTransactionAsync(
                    txEvt,
                    "pg-tx-consumer",
                    async (conn, tx, ct) =>
                    {
                        await using var ins = new NpgsqlCommand("INSERT INTO runtime.wp07_biz_ledger (id) VALUES ('row-1');", conn, tx);
                        await ins.ExecuteNonQueryAsync(ct);
                        throw new InvalidOperationException("Simulated business failure before COMMIT");
                    }));

            // Verify rollback left 0 rows in business ledger AND allows retry to succeed as ProcessedFirstTime!
            var retryRes = await pgInbox.ExecuteIdempotentTransactionAsync(
                txEvt,
                "pg-tx-consumer",
                async (conn, tx, ct) =>
                {
                    await using var ins = new NpgsqlCommand("INSERT INTO runtime.wp07_biz_ledger (id) VALUES ('row-1');", conn, tx);
                    await ins.ExecuteNonQueryAsync(ct);
                });
            Assert.Equal(InboxProcessResult.ProcessedFirstTime, retryRes);

            var dupRes = await pgInbox.ExecuteIdempotentTransactionAsync(
                txEvt,
                "pg-tx-consumer",
                (_, _, _) => ValueTask.FromException(new InvalidOperationException("Should never execute on duplicate")));
            Assert.Equal(InboxProcessResult.DuplicateSkipped, dupRes);

            // 2. WP07-02 & WP07-R2-01: Real PG 16 two-phase Processing lease crash recovery & epoch-fenced abort using PostgreSQL clock_timestamp()!
            var crashEvt = new EventId($"evt-pg-crash-{suffix}");
            var pgClaim1 = await pgInbox.TryBeginProcessingAsync(crashEvt, "pg-2p", TimeSpan.FromMilliseconds(1500));
            Assert.Equal(InboxClaimOutcome.Acquired, pgClaim1.Outcome);
            Assert.Equal(1L, pgClaim1.ProcessingEpoch);

            var pgBusy = await pgInbox.TryBeginProcessingAsync(crashEvt, "pg-2p", TimeSpan.FromMilliseconds(1500));
            Assert.Equal(InboxClaimOutcome.CurrentlyInProgress, pgBusy.Outcome);
            Assert.Equal(1L, pgBusy.ProcessingEpoch);

            await Task.Delay(1700);
            var pgClaim2 = await pgInbox.TryBeginProcessingAsync(crashEvt, "pg-2p", TimeSpan.FromSeconds(10));
            Assert.Equal(InboxClaimOutcome.Acquired, pgClaim2.Outcome);
            Assert.Equal(2L, pgClaim2.ProcessingEpoch);

            // Stale Worker A failing with epoch 1 MUST NOT delete Worker B's epoch-2 Processing row!
            Assert.False(await pgInbox.TryAbortProcessingAsync(crashEvt, "pg-2p", expectedProcessingEpoch: 1L));
            Assert.Equal(InboxClaimOutcome.CurrentlyInProgress, (await pgInbox.TryBeginProcessingAsync(crashEvt, "pg-2p", TimeSpan.FromSeconds(10))).Outcome);

            await pgInbox.CompleteProcessingAsync(crashEvt, "pg-2p");
            Assert.False(await pgInbox.TryAbortProcessingAsync(crashEvt, "pg-2p", expectedProcessingEpoch: 1L));
            Assert.False(await pgInbox.TryAbortProcessingAsync(crashEvt, "pg-2p", expectedProcessingEpoch: 2L));
            Assert.Equal(InboxClaimOutcome.AlreadyCompleted, (await pgInbox.TryBeginProcessingAsync(crashEvt, "pg-2p", TimeSpan.FromSeconds(10))).Outcome);

            // Active matching-epoch abort removes incomplete Processing row cleanly.
            var pgAbortEvt = new EventId($"evt-pg-abort-{suffix}");
            var pgAbortClaim = await pgInbox.TryBeginProcessingAsync(pgAbortEvt, "pg-2p", TimeSpan.FromSeconds(30));
            Assert.Equal(InboxClaimOutcome.Acquired, pgAbortClaim.Outcome);
            Assert.True(await pgInbox.TryAbortProcessingAsync(pgAbortEvt, "pg-2p", pgAbortClaim.ProcessingEpoch));
            Assert.Equal(InboxClaimOutcome.Acquired, (await pgInbox.TryBeginProcessingAsync(pgAbortEvt, "pg-2p", TimeSpan.FromSeconds(30))).Outcome);

            // 2b. WP07-R2-02: Real PG 16 ExecuteIdempotentTransactionAsync MUST throw on active Processing lease (NEVER DuplicateSkipped)!
            var pgActiveTxEvt = new EventId($"evt-pg-tx-active-{suffix}");
            var pgActiveClaim = await pgInbox.TryBeginProcessingAsync(pgActiveTxEvt, "pg-tx-active", TimeSpan.FromSeconds(30));
            Assert.Equal(InboxClaimOutcome.Acquired, pgActiveClaim.Outcome);
            var pgActiveBizRan = 0;
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                pgInbox.ExecuteIdempotentTransactionAsync(
                    pgActiveTxEvt,
                    "pg-tx-active",
                    (_, _, _) => { pgActiveBizRan++; return ValueTask.CompletedTask; }).AsTask());
            Assert.Equal(0, pgActiveBizRan);

            await pgInbox.CompleteProcessingAsync(pgActiveTxEvt, "pg-tx-active");
            Assert.Equal(
                InboxProcessResult.DuplicateSkipped,
                await pgInbox.ExecuteIdempotentTransactionAsync(
                    pgActiveTxEvt,
                    "pg-tx-active",
                    (_, _, _) => { pgActiveBizRan++; return ValueTask.CompletedTask; }));
            Assert.Equal(0, pgActiveBizRan);

            // 3. WP07-08: Real PG 16 Outbox claim_epoch fencing rejects stale MarkFailed / MarkDeadLetter!
            var fenceEvt = new EventId($"evt-pg-fence-{suffix}");
            await pgOutbox.EnqueueAsync([new OutboxMessage(fenceEvt, "t", "e", "{}"u8.ToArray(), "k", DateTimeOffset.UtcNow, 0)]);
            var claim1 = await pgOutbox.ClaimPendingBatchFencedAsync(TimeSpan.FromMilliseconds(200), 10);
            var c1 = claim1.Single(c => c.Message.EventId == fenceEvt);
            Assert.Equal(1L, c1.ClaimEpoch);

            await Task.Delay(300);
            var claim2 = await pgOutbox.ClaimPendingBatchFencedAsync(TimeSpan.FromSeconds(30), 10);
            var c2 = claim2.Single(c => c.Message.EventId == fenceEvt);
            Assert.Equal(2L, c2.ClaimEpoch);

            Assert.False(await pgOutbox.TryMarkFailedAsync(fenceEvt, c1.ClaimEpoch, "stale-fail", DateTimeOffset.UtcNow.AddMinutes(1)));
            Assert.False(await pgOutbox.TryMarkDeadLetterAsync(fenceEvt, c1.ClaimEpoch, "stale-dlq"));
            Assert.Equal(OutboxStatus.Pending, (await pgOutbox.GetOutboxRecordAsync(fenceEvt))!.Status);
            Assert.True(await pgOutbox.TryMarkDeadLetterAsync(fenceEvt, c2.ClaimEpoch, "active-dlq"));
            Assert.Equal(OutboxStatus.DeadLettered, (await pgOutbox.GetOutboxRecordAsync(fenceEvt))!.Status);

            // 4. WP07-01 & WP07-14: Real PG 16 TouchBusinessEntityCheckedAtAsync preserves newer v2 + monotonic GREATEST(last_checked_at),
            //    and duplicate EventId returns ChangedEventEmitted=false, EmittedEventId=null!
            var tenant = new TenantId($"t-pg-touch-{suffix}");
            var t0 = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
            var t1 = t0.AddMinutes(5);
            var dupOutboxEvt = new EventId($"evt-pg-dup-{suffix}");

            Assert.Null(await pgInc.TouchBusinessEntityCheckedAtAsync(tenant, "product", "missing", t0));
            var r1 = await pgInc.ConditionalUpsertBusinessEntityAsync(
                new BusinessEntityUpsertRequest(tenant, "product", "sku-pg", "hash-v1", "p1", 1, "{\"p\":10}", "src", null, null, t0),
                new OutboxMessage(dupOutboxEvt, "t", "e", "{}"u8.ToArray(), "sku-pg", t0, 0));
            Assert.True(r1.ChangedEventEmitted);
            Assert.Equal(dupOutboxEvt, r1.EmittedEventId);

            var r2 = await pgInc.ConditionalUpsertBusinessEntityAsync(
                new BusinessEntityUpsertRequest(tenant, "product", "sku-pg", "hash-v2", "p1", 1, "{\"p\":99}", "src", null, null, t1),
                new OutboxMessage(dupOutboxEvt, "t", "e", "{}"u8.ToArray(), "sku-pg", t1, 0));
            Assert.Equal(2L, r2.Entity.Version);
            Assert.False(r2.ChangedEventEmitted);
            Assert.Null(r2.EmittedEventId);

            var touchedOlder = await pgInc.TouchBusinessEntityCheckedAtAsync(tenant, "product", "sku-pg", t0.AddSeconds(30));
            Assert.NotNull(touchedOlder);
            Assert.Equal(2L, touchedOlder!.Version);
            Assert.Equal("{\"p\":99}", touchedOlder.CanonicalPayloadJson);
            Assert.Equal(t1, touchedOlder.LastCheckedAtUtc);
            Assert.Equal(2, (await pgInc.ListBusinessEntityHistoryAsync(tenant, "product", "sku-pg")).Count);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            try
            {
                await using var adminConn = new NpgsqlConnection(_postgres.ConnectionString);
                await adminConn.OpenAsync();
                await using var dropCmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{isolatedDbName}\" WITH (FORCE);", adminConn);
                await dropCmd.ExecuteNonQueryAsync();
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }

    private static async ValueTask<ParsedBusinessPayload> ParseLiveProductAsync(Stream stream, CancellationToken ct)
    {
        using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct);
        var sku = doc.RootElement.GetProperty("sku").GetString()!;
        var price = doc.RootElement.GetProperty("price").GetDecimal();
        var canonical = string.Create(CultureInfo.InvariantCulture, $"{{\"price\":{price:F2},\"sku\":\"{sku}\"}}");
        var hash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
        return new ParsedBusinessPayload(hash, canonical);
    }
}
