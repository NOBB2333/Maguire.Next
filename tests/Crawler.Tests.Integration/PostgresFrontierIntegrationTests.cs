using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Frontier.Identity;
using Crawler.Frontier.Indexing;
using Crawler.Persistence.PostgreSql;
using DotNet.Testcontainers.Builders;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Crawler.Tests.Integration;

public sealed class PostgresContainerFixture : IAsyncLifetime
{
    private const string ImageName = "postgres:16-alpine";
    private const string DatabaseName = "crawler_v7_test";
    private const string Username = "crawler";
    private const string Password = "crawler_v7_test_pw";

    private PostgreSqlContainer? _testcontainer;
    private string? _cliContainerId;

    public string ConnectionString { get; private set; } = string.Empty;

    public string ServerVersion { get; private set; } = string.Empty;

    public string ProvisioningMode { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        try
        {
            try
            {
                _testcontainer = new PostgreSqlBuilder(ImageName)
                    .WithDatabase(DatabaseName)
                    .WithUsername(Username)
                    .WithPassword(Password)
                    .Build();
                await _testcontainer.StartAsync();
                ConnectionString = _testcontainer.GetConnectionString();
                ProvisioningMode = "Testcontainers.PostgreSql";
            }
            catch (DockerUnavailableException)
            {
                // WSL2-backed Docker Engine exposed via docker CLI without Windows named pipe (npipe://./pipe/docker_engine).
                (_cliContainerId, ConnectionString) = await StartEphemeralPostgresViaDockerCliAsync();
                ProvisioningMode = "DockerCli(WSL2-Engine)";
            }

            await using var conn = new NpgsqlConnection(ConnectionString);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand("SELECT version();", conn);
            ServerVersion = (string)(await cmd.ExecuteScalarAsync())!;
        }
        catch
        {
            // Never leak a started container if post-start verification throws (WP02-F19).
            await DisposeAsync();
            throw;
        }
    }

    public async Task DisposeAsync()
    {
        if (_testcontainer is not null)
        {
            await _testcontainer.DisposeAsync();
        }

        if (!string.IsNullOrEmpty(_cliContainerId))
        {
            try
            {
                await RunDockerCliAsync(["rm", "-f", _cliContainerId]);
            }
            catch
            {
                // Best-effort container cleanup.
            }
        }
    }

    private static async Task<(string ContainerId, string ConnectionString)> StartEphemeralPostgresViaDockerCliAsync()
    {
        // Allocate a guaranteed-free Windows host loopback port outside Hyper-V/WinNAT excluded port ranges
        // (avoids WSL2 docker-proxy auto-allocating into Windows excludedportrange blocks such as 32816-32915).
        var hostPort = AllocateFreeHostLoopbackPort();
        var runOut = await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{hostPort}:5432"),
            "-e", $"POSTGRES_DB={DatabaseName}",
            "-e", $"POSTGRES_USER={Username}",
            "-e", $"POSTGRES_PASSWORD={Password}",
            "--label", "crawler.v7.test=integration",
            ImageName,
        ]);

        var containerId = runOut.Trim();
        if (string.IsNullOrWhiteSpace(containerId))
        {
            throw new InvalidOperationException("Failed to start ephemeral postgres:16-alpine container via docker CLI.");
        }

        try
        {
            var portOut = await RunDockerCliAsync(["port", containerId, "5432/tcp"]);
            var mappedPort = ParseMappedPort(portOut);
            var connStr = $"Host=127.0.0.1;Port={mappedPort};Database={DatabaseName};Username={Username};Password={Password};Pooling=true";
            var probeConnStr = $"Host=127.0.0.1;Port={mappedPort};Database={DatabaseName};Username={Username};Password={Password};Pooling=false;Timeout=5";

            var deadline = DateTimeOffset.UtcNow.AddSeconds(90);
            Exception? lastError = null;
            var consecutiveOk = 0;
            while (DateTimeOffset.UtcNow < deadline)
            {
                try
                {
                    await using var conn = new NpgsqlConnection(probeConnStr);
                    await conn.OpenAsync();
                    await using var cmd = new NpgsqlCommand("SELECT 1;", conn);
                    _ = await cmd.ExecuteScalarAsync();
                    consecutiveOk++;
                    if (consecutiveOk >= 2)
                    {
                        return (containerId, connStr);
                    }

                    await Task.Delay(250);
                }
                catch (Exception ex)
                {
                    consecutiveOk = 0;
                    lastError = ex;
                    await Task.Delay(250);
                }
            }

            throw new TimeoutException(
                $"PostgreSQL container '{containerId}' on port {mappedPort} did not become ready within 90s.",
                lastError);
        }
        catch
        {
            try
            {
                await RunDockerCliAsync(["rm", "-f", containerId]);
            }
            catch
            {
                // Best-effort cleanup on failed start.
            }

            throw;
        }
    }

    private static int AllocateFreeHostLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static int ParseMappedPort(string dockerPortOutput)
    {
        foreach (var rawLine in dockerPortOutput.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
        {
            var line = rawLine.Trim();
            var colonIdx = line.LastIndexOf(':');
            if (colonIdx > 0 && int.TryParse(line[(colonIdx + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out var port))
            {
                return port;
            }
        }

        throw new InvalidOperationException($"Unable to parse mapped PostgreSQL port from docker output: '{dockerPortOutput}'.");
    }

    private static async Task<string> RunDockerCliAsync(string[] args)
    {
        var dockerExe = FindDockerExecutableOnPath()
            ?? throw new InvalidOperationException("Neither Windows Docker pipe nor 'docker' CLI on PATH is available.");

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

        using var proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start docker CLI process.");
        var stdoutTask = proc.StandardOutput.ReadToEndAsync();
        var stderrTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync();

        var stdout = await stdoutTask;
        var stderr = await stderrTask;
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"docker {string.Join(' ', args)} failed with exit code {proc.ExitCode}: {stderr.Trim()}");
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

[CollectionDefinition(Name)]
public sealed class PostgresIntegrationCollection : ICollectionFixture<PostgresContainerFixture>
{
    public const string Name = "Postgres16Integration";
}

[Collection(PostgresIntegrationCollection.Name)]
public sealed class PostgresFrontierIntegrationTests(PostgresContainerFixture fixture)
{
    private readonly PostgresContainerFixture _fixture = fixture;

    [Fact]
    public async Task ConcurrentMigrationRunner_AdvisoryLockSerializes10ParallelNodes_AndCreatesAllSchemas()
    {
        Assert.Contains("PostgreSQL 16", _fixture.ServerVersion, StringComparison.OrdinalIgnoreCase);

        var options = new PostgresPersistenceOptions { ConnectionString = _fixture.ConnectionString };
        var migrationTasks = Enumerable.Range(0, 10)
            .Select(_ => Task.Run(async () =>
            {
                var runner = new PostgresMigrationRunner(options);
                return await runner.MigrateAsync();
            }))
            .ToArray();

        var results = await Task.WhenAll(migrationTasks);
        // At most one caller applies any pending migration on a fresh DB, and each version applies at most once (V001 + V002).
        var callersThatApplied = results.Count(static r => r.Count > 0);
        var v001Applied = results.SelectMany(static r => r).Count(static v => v == PostgresMigrationRunner.InitialSchemaVersion);
        var v002Applied = results.SelectMany(static r => r).Count(static v => v == PostgresMigrationRunner.SchedulingSchemaVersion);
        Assert.True(callersThatApplied <= 1, $"Expected <= 1 winning migration runner across 10 concurrent nodes, got {callersThatApplied}.");
        Assert.True(v001Applied <= 1, $"Expected <= 1 V001 migration application across 10 concurrent nodes, got {v001Applied}.");
        Assert.True(v002Applied <= 1, $"Expected <= 1 V002 migration application across 10 concurrent nodes, got {v002Applied}.");

        // Verify all 5 TECHNICAL-SPEC.md §13.2 schemas and migration row exist.
        await using var conn = new NpgsqlConnection(_fixture.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name IN ('runtime', 'frontier', 'cluster', 'assets', 'events')
            ORDER BY schema_name;
            """,
            conn);
        var schemas = new List<string>();
        await using (var reader = await cmd.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                schemas.Add(reader.GetString(0));
            }
        }

        Assert.Equal(["assets", "cluster", "events", "frontier", "runtime"], schemas);
    }

    [Fact]
    public async Task Postgres_100SeedsMultiStageDynamicDiscovery_Produces400GoldenResults_R01_R02()
    {
        await using var harness = await CreateMigratedStoreAsync(useHiLo: true);
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-100-seeds-{Guid.NewGuid():N}"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("pg-worker-1");

        // Submit 2 Blocked tasks + 100 Ready seeds.
        await store.SubmitAsync(
            run.RunId,
            partition,
            [
                new TaskSubmissionItem(MakeOpSpec("op.blocked", "blk-1"), InitialState: TaskState.Blocked),
                new TaskSubmissionItem(MakeOpSpec("op.blocked", "blk-2"), InitialState: TaskState.Blocked),
            ]);

        var seeds = Enumerable.Range(1, 100)
            .Select(i => new TaskSubmissionItem(MakeOpSpec("op.seed", $"seed-{i:D3}")))
            .ToArray();
        var seedAck = await store.SubmitAsync(run.RunId, partition, seeds);
        Assert.Equal(100, seedAck.Count(static a => a.Accepted));

        var initialProgress = await store.GetProgressAsync(run.RunId);
        Assert.Equal(2, initialProgress.Blocked);
        Assert.Equal(100, initialProgress.Ready);

        var processedSeeds = 0;
        while (true)
        {
            var claimed = await store.ClaimBatchAsync(run.RunId, partition, worker, 25, TimeSpan.FromSeconds(60));
            if (claimed.Count == 0)
            {
                break;
            }

            var commits = new List<CommitBatchItem>(claimed.Count);
            foreach (var task in claimed)
            {
                var key = Encoding.UTF8.GetString(task.Spec.InputPayloadUtf8.Span);
                if (task.Spec.OperationId == "op.seed")
                {
                    processedSeeds++;
                    var children = Enumerable.Range(1, 3)
                        .Select(c => MakeOpSpec("op.child", $"{key}:child-{c}"))
                        .ToArray();
                    var res = new ResultEmission($"res:{key}", "SeedDto", 1, Encoding.UTF8.GetBytes(key), key);
                    commits.Add(new CommitBatchItem(
                        task.TaskId,
                        task.LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [res], childTasks: children)),
                        $"idem-{task.TaskId}-{task.LeaseEpoch}"));
                }
                else
                {
                    var res = new ResultEmission($"res:{key}", "ChildDto", 1, Encoding.UTF8.GetBytes(key), key);
                    commits.Add(new CommitBatchItem(
                        task.TaskId,
                        task.LeaseEpoch,
                        worker,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [res])),
                        $"idem-{task.TaskId}-{task.LeaseEpoch}"));
                }
            }

            var acks = await store.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, run.Revision, commits));
            Assert.All(acks, static a => Assert.True(a.Accepted));
        }

        Assert.Equal(100, processedSeeds);

        var finalProgress = await store.GetProgressAsync(run.RunId);
        Assert.Equal(402, finalProgress.Discovered);
        Assert.Equal(402, finalProgress.Admitted);
        Assert.Equal(0, finalProgress.Duplicate);
        Assert.Equal(2, finalProgress.Blocked);
        Assert.Equal(400, finalProgress.Succeeded);

        var allResults = await store.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: 500));
        Assert.Equal(400, allResults.Count);
        Assert.Equal(400, allResults.Select(static r => r.ResultKey).Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task Postgres_NpgsqlBinaryCopy_BulkSubmit260Tasks_ExecutesRealCopyPath()
    {
        await using var harness = await CreateMigratedStoreAsync(bulkCopyThreshold: 100);
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-copy-{Guid.NewGuid():N}"));
        var partition = new PartitionId(3);

        // 250 unique tasks + 10 intra-batch duplicates = 260 items (triggers real Npgsql binary COPY >= 100).
        var items = new List<TaskSubmissionItem>(260);
        for (var i = 1; i <= 250; i++)
        {
            items.Add(new TaskSubmissionItem(MakeOpSpec("op.bulk", $"sku-{i:D4}")));
        }

        for (var i = 1; i <= 10; i++)
        {
            items.Add(new TaskSubmissionItem(MakeOpSpec("op.bulk", $"sku-{i:D4}")));
        }

        var acks = await store.SubmitAsync(run.RunId, partition, items);
        Assert.Equal(1L, store.BulkCopyBatchCount);
        Assert.Equal(250, acks.Count(static a => a.Accepted));
        Assert.Equal(10, acks.Count(static a => a.IsDuplicate));

        var progress = await store.GetProgressAsync(run.RunId);
        Assert.Equal(260, progress.Discovered);
        Assert.Equal(250, progress.Admitted);
        Assert.Equal(10, progress.Duplicate);
        Assert.Equal(250, progress.Ready);

        // Verify all 250 tasks claim cleanly with deserialized specs intact.
        var worker = new WorkerId("pg-copy-worker");
        var claimed = await store.ClaimBatchAsync(run.RunId, partition, worker, 300, TimeSpan.FromSeconds(60));
        Assert.Equal(250, claimed.Count);
        Assert.Equal(250, claimed.Select(static c => c.TaskId).Distinct().Count());
    }

    [Fact]
    public async Task Postgres_ConcurrentDuplicateSubmissions_AndForced128BitCollision_R10()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-dedup-{Guid.NewGuid():N}"));
        var partition = new PartitionId(0);
        var sharedSpec = MakeOpSpec("op.race", "identical-key-777");

        // 20 parallel PostgreSQL transactions racing on the exact same key.
        var raceTasks = Enumerable.Range(0, 20)
            .Select(_ => Task.Run(async () => await store.SubmitAsync(
                run.RunId,
                partition,
                [new TaskSubmissionItem(sharedSpec)])))
            .ToArray();

        var raceResults = (await Task.WhenAll(raceTasks)).SelectMany(static r => r).ToArray();
        Assert.Equal(1, raceResults.Count(static r => r.Accepted));
        Assert.Equal(19, raceResults.Count(static r => r.IsDuplicate));
        var winnerId = raceResults.Single(static r => r.Accepted).TaskId;
        Assert.All(raceResults, r => Assert.Equal(winnerId, r.TaskId));

        // Forced 128-bit Fingerprint128 collision with distinct canonical bytes under parallel submit!
        var collidingFp = new UInt128(0x1111_2222_3333_4444UL, 0xAAAA_BBBB_CCCC_DDDDUL);
        var keyA = new DedupKey(run.TenantId, run.RunId.Value, "src-pg", "auth-pg", TaskKind.Operation, 1, "pg-key-A"u8, collidingFp);
        var keyB = new DedupKey(run.TenantId, run.RunId.Value, "src-pg", "auth-pg", TaskKind.Operation, 1, "pg-key-B"u8, collidingFp);

        var colTasks = new[]
        {
            Task.Run(async () => await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.c", "A"), keyA)])),
            Task.Run(async () => await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.c", "B"), keyB)])),
        };
        var colResults = (await Task.WhenAll(colTasks)).SelectMany(static r => r).ToArray();
        Assert.Equal(2, colResults.Count(static r => r.Accepted));
        Assert.NotEqual(colResults[0].TaskId, colResults[1].TaskId);

        // Resubmitting keyB is now detected as an exact duplicate.
        var dupB = await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.c", "B2"), keyB)]);
        Assert.False(dupB[0].Accepted);
        Assert.True(dupB[0].IsDuplicate);
    }

    [Fact]
    public async Task Postgres_ConcurrentMultiWorkerSkipLocked_ZeroDoubleClaim()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-skiplocked-{Guid.NewGuid():N}"));
        var partition = new PartitionId(0);

        var items = Enumerable.Range(1, 120)
            .Select(i => new TaskSubmissionItem(MakeOpSpec("op.parallel", $"p-{i:D3}")))
            .ToArray();
        await store.SubmitAsync(run.RunId, partition, items);

        var claimedIds = new ConcurrentBag<long>();
        var workers = Enumerable.Range(1, 8).Select(w => Task.Run(async () =>
        {
            var workerId = new WorkerId($"pg-w-{w}");
            while (true)
            {
                var batch = await store.ClaimBatchAsync(run.RunId, partition, workerId, 5, TimeSpan.FromSeconds(60));
                if (batch.Count == 0)
                {
                    break;
                }

                foreach (var task in batch)
                {
                    claimedIds.Add(task.TaskId.Value);
                }
            }
        })).ToArray();

        await Task.WhenAll(workers);

        Assert.Equal(120, claimedIds.Count);
        Assert.Equal(120, claimedIds.Distinct().Count());
    }

    [Fact]
    public async Task Postgres_ConcurrentHardPauseVsClaim_LinearizedUnderForUpdateAndForShare_R03()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-pause-race-{Guid.NewGuid():N}"));
        var partition = new PartitionId(0);

        var items = Enumerable.Range(1, 150)
            .Select(i => new TaskSubmissionItem(MakeOpSpec("op.pause", $"item-{i:D3}")))
            .ToArray();
        await store.SubmitAsync(run.RunId, partition, items);

        var prePauseClaims = new ConcurrentBag<(ClaimedTask Task, WorkerId Worker)>();
        var pauseCompleted = new ManualResetEventSlim(false);
        var claimsAfterPause = 0;

        var claimWorkers = Enumerable.Range(1, 6).Select(w => Task.Run(async () =>
        {
            var workerId = new WorkerId($"claimer-{w}");
            for (var round = 0; round < 20; round++)
            {
                var wasPausedBeforeCall = pauseCompleted.IsSet;
                var batch = await store.ClaimBatchAsync(run.RunId, partition, workerId, 3, TimeSpan.FromSeconds(30));
                if (wasPausedBeforeCall && batch.Count > 0)
                {
                    Interlocked.Add(ref claimsAfterPause, batch.Count);
                }

                foreach (var task in batch)
                {
                    prePauseClaims.Add((task, workerId));
                }

                await Task.Delay(5);
            }
        })).ToArray();

        await Task.Delay(30);
        var paused = await store.PauseRunAsync(run.RunId, PauseMode.HardPause, run.Revision);
        pauseCompleted.Set();
        Assert.Equal(RunState.Paused, paused.State);
        Assert.Equal(run.Revision.Next(), paused.Revision);

        await Task.WhenAll(claimWorkers);

        // Linearizability invariant: ZERO claims initiated after HardPause committed may succeed!
        Assert.Equal(0, claimsAfterPause);

        // Every single task claimed before HardPause MUST be rejected when its real owning worker tries to commit!
        if (!prePauseClaims.IsEmpty)
        {
            var staleCommits = prePauseClaims
                .Select(entry => new CommitBatchItem(
                    entry.Task.TaskId,
                    entry.Task.LeaseEpoch,
                    entry.Worker,
                    TaskExecutionOutcome.Succeeded(new CrawlEffects(
                        results: [new ResultEmission($"stale-{entry.Task.TaskId}", "Stale", 1, "{}"u8.ToArray())])),
                    $"stale-idem-{entry.Task.TaskId}"))
                .ToArray();

            var acks = await store.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, run.Revision, staleCommits));
            Assert.All(acks, static a =>
            {
                Assert.False(a.Accepted);
                Assert.Equal(CommitItemStatus.FencedRejected, a.Status);
            });
        }

        Assert.Empty(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
    }

    [Fact]
    public async Task Postgres_AtomicFanOut_MidTransactionFaultRollback_AndIdempotentReplay_R04()
    {
        var shouldFail = true;
        await using var harness = await CreateMigratedStoreAsync(
            faultHook: (stage, _) =>
            {
                if (shouldFail && stage == "commit.before_tx_commit")
                {
                    throw new IOException("Simulated failure right before PostgreSQL COMMIT.");
                }

                return ValueTask.CompletedTask;
            });
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-atomic-{Guid.NewGuid():N}"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("pg-atomic-worker");

        var sub = await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.p", "parent-1"))]);
        var parentId = sub[0].TaskId!.Value;
        var parent = (await store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60)))[0];

        var effects = new CrawlEffects(
            results: [new ResultEmission("res-pg-1", "ParentDto", 1, "{\"ok\":true}"u8.ToArray())],
            childTasks: [MakeOpSpec("op.c", "child-1"), MakeOpSpec("op.c", "child-2")],
            events: [new EventEmission(new EventId($"evt-pg-{Guid.NewGuid():N}"), "parent.done", 1, "{}"u8.ToArray(), DateTimeOffset.UtcNow)],
            checkpoints: [new CheckpointUpdate("cursor", 1, "{}"u8.ToArray(), "c-1")]);

        await Assert.ThrowsAsync<IOException>(async () =>
            await store.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [new CommitBatchItem(parent.TaskId, parent.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), "idem-pg-atomic")])));

        // Rollback verification: ZERO results, ZERO children, ZERO checkpoints, ZERO outbox, parent still Leased.
        Assert.Empty(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Empty(await store.QueryOutboxAsync(run.RunId));
        Assert.Empty(await store.QueryCheckpointsAsync(parentId));
        var tasksAfterRollback = await store.QueryTasksAsync(new TaskQueryFilter(run.RunId));
        Assert.Single(tasksAfterRollback);
        Assert.Equal(TaskState.Leased, tasksAfterRollback[0].State);

        // Retry without fault -> atomic commit succeeds!
        shouldFail = false;
        var acks = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(parent.TaskId, parent.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), "idem-pg-atomic")]));
        Assert.True(acks[0].Accepted);
        Assert.Equal(2, acks[0].AcceptedChildTasks);

        Assert.Single(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Single(await store.QueryOutboxAsync(run.RunId));
        Assert.Single(await store.QueryCheckpointsAsync(parentId));
        Assert.Equal(3, (await store.QueryTasksAsync(new TaskQueryFilter(run.RunId))).Count);

        // Idempotent replay succeeds without duplicating anything!
        var replay = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(parent.TaskId, parent.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), "idem-pg-atomic")]));
        Assert.True(replay[0].Accepted);
        Assert.Equal(CommitItemStatus.IdempotentReplay, replay[0].Status);
        Assert.Single(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
    }

    [Fact]
    public async Task Postgres_RealClockTimestamp_LeaseExpiryRecovery_AndFencing_R03_R06()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-expiry-{Guid.NewGuid():N}"));
        var partition = new PartitionId(7);
        var workerOld = new WorkerId("pg-old");
        var workerNew = new WorkerId("pg-new");

        await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.exp", "k1"))]);

        // Claim with a comfortable 2s lease so renewal is never raced by parallel CPU saturation,
        // then renew with a short 350ms extension and wait past real PostgreSQL clock_timestamp() expiry.
        var claim1 = (await store.ClaimBatchAsync(run.RunId, partition, workerOld, 1, TimeSpan.FromSeconds(2)))[0];
        Assert.Equal(1L, claim1.LeaseEpoch.Value);

        // Renew while still valid -> shortens/sets new lease window to 350ms from PostgreSQL clock_timestamp().
        var renewOk = await store.RenewLeasesAsync(
            workerOld,
            [new LeaseRenewalItem(claim1.TaskId, claim1.LeaseEpoch)],
            TimeSpan.FromMilliseconds(350));
        Assert.True(renewOk[0].Renewed);

        // Wait past PostgreSQL clock_timestamp() expiry.
        await Task.Delay(550);

        var renewExpired = await store.RenewLeasesAsync(
            workerOld,
            [new LeaseRenewalItem(claim1.TaskId, claim1.LeaseEpoch)],
            TimeSpan.FromSeconds(10));
        Assert.False(renewExpired[0].Renewed);

        var recovered = await store.RecoverExpiredLeasesAsync(partition, 10);
        Assert.True(recovered >= 1);

        var claim2 = (await store.ClaimBatchAsync(run.RunId, partition, workerNew, 1, TimeSpan.FromSeconds(30)))[0];
        Assert.Equal(claim1.TaskId, claim2.TaskId);
        Assert.Equal(2L, claim2.LeaseEpoch.Value);

        var okCommit = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                claim2.TaskId,
                claim2.LeaseEpoch,
                workerNew,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission("pg-new-res", "Res", 1, "\"ok\""u8.ToArray())])),
                "idem-pg-new")]));
        Assert.True(okCommit[0].Accepted);

        var staleCommit = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                claim1.TaskId,
                claim1.LeaseEpoch,
                workerOld,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(
                    results: [new ResultEmission("pg-old-res", "Res", 1, "\"stale\""u8.ToArray())])),
                "idem-pg-old")]));
        Assert.False(staleCommit[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, staleCommit[0].Status);

        var results = await store.QueryResultsAsync(new ResultQueryFilter(run.RunId));
        Assert.Single(results);
        Assert.Equal("pg-new-res", results[0].ResultKey);

        var attempts = await store.QueryAttemptsAsync(claim1.TaskId);
        Assert.Equal(2, attempts.Count);
        Assert.Equal(ErrorCategory.LeaseLost, attempts[0].ErrorCategory);
        Assert.Equal(TaskState.Succeeded, attempts[1].ResultingState);
    }

    [Fact]
    public async Task Postgres_ProducerSealBarrier_And_D03_CrashRecoveryBeforeAndAfterCommit()
    {
        await RunPostgresD03Async(crashBeforeBCommit: true);
        await RunPostgresD03Async(crashBeforeBCommit: false);
    }

    private async Task RunPostgresD03Async(bool crashBeforeBCommit)
    {
        var partition = new PartitionId(crashBeforeBCommit ? 11 : 12);
        var worker1 = new WorkerId("pg-d03-w1");
        var worker2 = new WorkerId("pg-d03-w2");

        RunId runId;
        GlobalTaskId bTaskId;
        var bExecutions = 0;

        // Phase 1: open store, register producer, run A + offline D, execute B, simulate worker crash (dispose store).
        await using (var harness1 = await CreateMigratedStoreAsync())
        {
            var store1 = harness1.Store;
            var run = await store1.CreateRunAsync(
                CreateSampleRunRequest($"pg-d03-{(crashBeforeBCommit ? "before" : "after")}-{Guid.NewGuid():N}"));
            runId = run.RunId;

            await store1.RegisterProducerAsync(runId, "ingress-main", 1);
            var blockedFinal = await store1.TryFinalizeRunAsync(runId);
            Assert.False(blockedFinal.Finalized);

            await store1.SubmitAsync(
                runId,
                partition,
                [
                    new TaskSubmissionItem(MakeOpSpec("op.A", "sku-99")),
                    new TaskSubmissionItem(new TaskSpec(
                        TaskKind.OfflineCompute,
                        operationId: "op.D.offline",
                        inputPayloadUtf8: "offline-99"u8.ToArray())),
                ]);
            await store1.SealProducerAsync(runId, "ingress-main", 1);

            var claims = await store1.ClaimBatchAsync(runId, partition, worker1, 10, TimeSpan.FromSeconds(10));
            Assert.Equal(2, claims.Count);

            var commits = new List<CommitBatchItem>();
            foreach (var c in claims)
            {
                if (c.Spec.OperationId == "op.A")
                {
                    commits.Add(new CommitBatchItem(
                        c.TaskId,
                        c.LeaseEpoch,
                        worker1,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: [MakeOpSpec("op.B", "detail-99")])),
                        $"idem-A-{c.TaskId}"));
                }
                else
                {
                    commits.Add(new CommitBatchItem(
                        c.TaskId,
                        c.LeaseEpoch,
                        worker1,
                        TaskExecutionOutcome.Succeeded(new CrawlEffects(
                            results: [new ResultEmission("res-D", "Offline", 1, "{}"u8.ToArray())])),
                        $"idem-D-{c.TaskId}"));
                }
            }

            await store1.CommitBatchAsync(new CommitBatchRequest(runId, partition, run.Revision, commits));

            // Claim B: use a short 250ms lease when crashing BEFORE commit (so PG clock_timestamp() expires it quickly),
            // and a generous 5s lease when committing BEFORE crash so parallel load never expires it prematurely.
            var bLease = crashBeforeBCommit ? TimeSpan.FromMilliseconds(250) : TimeSpan.FromSeconds(5);
            var bClaim = (await store1.ClaimBatchAsync(runId, partition, worker1, 1, bLease))[0];
            bTaskId = bClaim.TaskId;
            bExecutions++;

            if (!crashBeforeBCommit)
            {
                var bEffects = new CrawlEffects(
                    results: [new ResultEmission("res-B", "Detail", 1, "{\"b\":true}"u8.ToArray())],
                    childTasks: [MakeOpSpec("op.C", "file-99")]);
                var bAck = await store1.CommitBatchAsync(new CommitBatchRequest(
                    runId,
                    partition,
                    run.Revision,
                    [new CommitBatchItem(bClaim.TaskId, bClaim.LeaseEpoch, worker1, TaskExecutionOutcome.Succeeded(bEffects), "idem-B")]));
                Assert.True(bAck[0].Accepted);
            }
        }

        // Wait past PostgreSQL clock_timestamp() lease expiry and open a brand-new store instance.
        await Task.Delay(450);
        await using var harness2 = await CreateMigratedStoreAsync(migrate: false);
        var store2 = harness2.Store;

        var recovered = await store2.RecoverExpiredLeasesAsync(partition, 100);
        Assert.Equal(crashBeforeBCommit ? 1 : 0, recovered);

        var currentRun = (await store2.GetRunAsync(runId))!;
        while (true)
        {
            var claimed = await store2.ClaimBatchAsync(runId, partition, worker2, 10, TimeSpan.FromSeconds(30));
            if (claimed.Count == 0)
            {
                break;
            }

            foreach (var c in claimed)
            {
                if (c.Spec.OperationId == "op.B")
                {
                    bExecutions++;
                    var bEffects = new CrawlEffects(
                        results: [new ResultEmission("res-B", "Detail", 1, "{\"b\":true}"u8.ToArray())],
                        childTasks: [MakeOpSpec("op.C", "file-99")]);
                    await store2.CommitBatchAsync(new CommitBatchRequest(
                        runId,
                        partition,
                        currentRun.Revision,
                        [new CommitBatchItem(c.TaskId, c.LeaseEpoch, worker2, TaskExecutionOutcome.Succeeded(bEffects), $"idem-B-{c.LeaseEpoch}")]));
                }
                else if (c.Spec.OperationId == "op.C")
                {
                    await store2.CommitBatchAsync(new CommitBatchRequest(
                        runId,
                        partition,
                        currentRun.Revision,
                        [new CommitBatchItem(
                            c.TaskId,
                            c.LeaseEpoch,
                            worker2,
                            TaskExecutionOutcome.Succeeded(new CrawlEffects(
                                results: [new ResultEmission("res-C", "File", 1, "{\"c\":true}"u8.ToArray())])),
                            $"idem-C-{c.LeaseEpoch}")]));
                }
            }
        }

        Assert.Equal(crashBeforeBCommit ? 2 : 1, bExecutions);

        var results = await store2.QueryResultsAsync(new ResultQueryFilter(runId));
        var keys = results.Select(static r => r.ResultKey).OrderBy(static k => k, StringComparer.Ordinal).ToArray();
        Assert.Equal(["res-B", "res-C", "res-D"], keys);

        var finalized = await store2.TryFinalizeRunAsync(runId);
        Assert.True(finalized.Finalized);
        Assert.Equal(RunState.Succeeded, finalized.ResultingState);

        var bAttempts = await store2.QueryAttemptsAsync(bTaskId);
        Assert.Equal(crashBeforeBCommit ? 2 : 1, bAttempts.Count);
    }

    [Fact]
    public async Task Postgres_DedupKeyNormalizer_InteropWithAutoDerivedSubmitAndChildFanOut_AndIpv6Brackets_WP02F01_F13()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-interop-{Guid.NewGuid():N}"));
        var partition = new PartitionId(0);
        var worker = new WorkerId("pg-interop-w1");

        var sharedHttpSpec = new TaskSpec(
            TaskKind.HandlerRequest,
            handlerId: "parse.pg.detail",
            request: new RequestSpec("GET", new Uri("https://example.test/pg?a=1&a=2&sig=xyz"), "src-pg"));

        // 1. Submit with explicit DedupKeyNormalizer.Default.BuildKey(...).
        var explicitKey = DedupKeyNormalizer.Default.BuildKey(run.TenantId, run.RunId.Value, sharedHttpSpec);
        var ack1 = await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(sharedHttpSpec, explicitKey)]);
        Assert.True(ack1[0].Accepted);

        // 2. Auto-derived SubmitAsync MUST detect exact duplicate!
        var ack2 = await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(sharedHttpSpec)]);
        Assert.False(ack2[0].Accepted);
        Assert.True(ack2[0].IsDuplicate);
        Assert.Equal(ack1[0].TaskId, ack2[0].TaskId);

        // 3. Atomic child fan-out inside CommitBatchAsync MUST deduplicate against seed!
        var claimed = (await store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60)))[0];
        var commitAck = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(
                claimed.TaskId,
                claimed.LeaseEpoch,
                worker,
                TaskExecutionOutcome.Succeeded(new CrawlEffects(childTasks: [sharedHttpSpec])),
                "pg-idem-child-dup")]));
        Assert.True(commitAck[0].Accepted);
        Assert.Equal(0, commitAck[0].AcceptedChildTasks);
        Assert.Equal(1, commitAck[0].DuplicateChildTasks);

        // 4. WP02-F13: IPv6 host + port vs IPv6 host with 8080 segment MUST be distinct!
        var ipv6WithPort = new TaskSpec(
            TaskKind.HandlerRequest,
            handlerId: "parse.ipv6",
            request: new RequestSpec("GET", new Uri("http://[2001:db8::1]:8080/a"), "src-pg"));
        var ipv6NoPort = new TaskSpec(
            TaskKind.HandlerRequest,
            handlerId: "parse.ipv6",
            request: new RequestSpec("GET", new Uri("http://[2001:db8::1:8080]/a"), "src-pg"));

        var ipv6Ack = await store.SubmitAsync(
            run.RunId,
            partition,
            [new TaskSubmissionItem(ipv6WithPort), new TaskSubmissionItem(ipv6NoPort)]);
        Assert.True(ipv6Ack[0].Accepted);
        Assert.True(ipv6Ack[1].Accepted);
        Assert.NotEqual(ipv6Ack[0].TaskId, ipv6Ack[1].TaskId);
    }

    [Fact]
    public async Task Postgres_NpgsqlBinaryCopy_HandlesForced128BitCollisionInBulkBatch_WP02F19()
    {
        await using var harness = await CreateMigratedStoreAsync(bulkCopyThreshold: 100);
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-copy-col-{Guid.NewGuid():N}"));
        var partition = new PartitionId(15);
        var forcedFp = new UInt128(0xABCD_1234_5678_9000UL, 0xFEDC_BA98_7654_3210UL);

        var keyColA = new DedupKey(run.TenantId, run.RunId.Value, "src-pg", "auth-pg", TaskKind.Operation, 1, "copy-col-A"u8, forcedFp);
        var keyColB = new DedupKey(run.TenantId, run.RunId.Value, "src-pg", "auth-pg", TaskKind.Operation, 1, "copy-col-B"u8, forcedFp);

        // Build 120 items (>= BulkCopyThreshold = 100): 116 regular + 2 distinct colliding-fp items + 2 exact duplicates of colliding items!
        var items = new List<TaskSubmissionItem>(120);
        for (var i = 0; i < 116; i++)
        {
            items.Add(new TaskSubmissionItem(MakeOpSpec("op.copy", $"bulk-{i:D3}")));
        }

        items.Add(new TaskSubmissionItem(MakeOpSpec("op.copy", "col-A"), keyColA));
        items.Add(new TaskSubmissionItem(MakeOpSpec("op.copy", "col-B"), keyColB));
        items.Add(new TaskSubmissionItem(MakeOpSpec("op.copy", "col-A-dup"), keyColA));
        items.Add(new TaskSubmissionItem(MakeOpSpec("op.copy", "col-B-dup"), keyColB));

        var acks = await store.SubmitAsync(run.RunId, partition, items);
        Assert.Equal(1L, store.BulkCopyBatchCount);
        Assert.Equal(118, acks.Count(static a => a.Accepted));
        Assert.Equal(2, acks.Count(static a => a.IsDuplicate));
        Assert.True(acks[116].Accepted);
        Assert.True(acks[117].Accepted);
        Assert.NotEqual(acks[116].TaskId, acks[117].TaskId);
        Assert.True(acks[118].IsDuplicate && acks[118].TaskId == acks[116].TaskId);
        Assert.True(acks[119].IsDuplicate && acks[119].TaskId == acks[117].TaskId);
    }

    [Fact]
    public async Task Postgres_CancelOActive_RetryPromote_ReplayGuards_VoluntaryRelease_InvalidIds_AndPartitionEpoch_WP02()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;

        var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-guards-{Guid.NewGuid():N}"));
        var partition = new PartitionId(21);
        var worker = new WorkerId("pg-worker-guards");

        // WP02-F04: Reject uninitialized default(GlobalTaskId).
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await store.SubmitAsync(
                run.RunId,
                partition,
                [new TaskSubmissionItem(MakeOpSpec("op.bad", "0"), ExplicitTaskId: default(GlobalTaskId))]));

        var sub = await store.SubmitAsync(
            run.RunId,
            partition,
            [
                new TaskSubmissionItem(MakeOpSpec("op.retry", "r1"), MaxAttempts: 3),
                new TaskSubmissionItem(MakeOpSpec("op.dead", "d1"), MaxAttempts: 1),
                new TaskSubmissionItem(MakeOpSpec("op.rel", "rel1"), MaxAttempts: 2),
                new TaskSubmissionItem(MakeOpSpec("op.queued", "q1")),
                new TaskSubmissionItem(MakeOpSpec("op.blocked", "b1"), InitialState: TaskState.Blocked),
            ]);
        var retryTaskId = sub[0].TaskId!.Value;
        var deadTaskId = sub[1].TaskId!.Value;
        var releaseTaskId = sub[2].TaskId!.Value;
        var queuedTaskId = sub[3].TaskId!.Value;

        var claimed = await store.ClaimBatchAsync(run.RunId, partition, worker, 3, TimeSpan.FromSeconds(60));
        var cRetry = claimed.Single(t => t.TaskId == retryTaskId);
        var cDead = claimed.Single(t => t.TaskId == deadTaskId);
        var cRel = claimed.Single(t => t.TaskId == releaseTaskId);

        // WP02-F07: Voluntary ReleaseAsync restores attempt_count back to 0!
        Assert.Equal(1, await store.ReleaseAsync(worker, [new LeaseRenewalItem(cRel.TaskId, cRel.LeaseEpoch)]));
        Assert.Equal(0, (await store.GetTaskAsync(releaseTaskId))!.AttemptCount);

        // WP02-F03: Intra-batch duplicate TaskId in CommitBatchRequest MUST be rejected!
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await store.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [
                    new CommitBatchItem(cRetry.TaskId, cRetry.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(), "dup-1"),
                    new CommitBatchItem(cRetry.TaskId, cRetry.LeaseEpoch, worker, TaskExecutionOutcome.PermanentFailure(ErrorCategory.PluginFault, "x"), "dup-2"),
                ])));

        // WP02-F20: PartitionOwnerEpoch fence rejects mismatched cluster.partition.owner_epoch!
        await using (var rawConn = new NpgsqlConnection(_fixture.ConnectionString))
        {
            await rawConn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                INSERT INTO cluster.partition (partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until, phase, status)
                VALUES (21, 1, 'shard-0', 'w1', 9, clock_timestamp() + interval '5 minutes', 0, 'Active')
                ON CONFLICT (partition_id) DO UPDATE SET
                    owner_id = 'w1',
                    owner_epoch = 9,
                    lease_until = clock_timestamp() + interval '5 minutes',
                    phase = 0,
                    status = 'Active';
                """,
                rawConn);
            await cmd.ExecuteNonQueryAsync();
        }

        var stalePartAck = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(cRetry.TaskId, cRetry.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(), "idem-stale-p")],
            PartitionOwnerEpoch: 8));
        Assert.False(stalePartAck[0].Accepted);
        Assert.Equal(CommitItemStatus.FencedRejected, stalePartAck[0].Status);

        // Commit retryTask (200ms retry delay) and deadTask with valid PartitionOwnerEpoch = 9.
        var commitAck = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [
                new CommitBatchItem(cRetry.TaskId, cRetry.LeaseEpoch, worker, TaskExecutionOutcome.RetryableFailure(ErrorCategory.TransientNetwork, "t", TimeSpan.FromMilliseconds(200)), "idem-pg-r1"),
                new CommitBatchItem(cDead.TaskId, cDead.LeaseEpoch, worker, TaskExecutionOutcome.PermanentFailure(ErrorCategory.ParseSchemaError, "bad"), "idem-pg-d1"),
            ],
            PartitionOwnerEpoch: 9));
        Assert.All(commitAck, static a => Assert.True(a.Accepted));
        Assert.Equal(TaskState.RetryWait, commitAck[0].ResultingState);
        Assert.Equal(TaskState.Dead, commitAck[1].ResultingState);

        // PromoteDueRetryTasksAsync promotes retryTask after 200ms!
        await Task.Delay(300);
        Assert.Equal(1, await store.PromoteDueRetryTasksAsync(partition, 10));
        Assert.Equal(TaskState.Ready, (await store.GetTaskAsync(retryTaskId))!.State);

        // WP02-F17: ReplayTaskAsync with hostile quotes/backslashes/newlines produces valid JSON!
        var hostileReason = "pg \"replay\" \\path\nline2";
        var replayOk = await store.ReplayTaskAsync(deadTaskId, additionalAttempts: 1, auditReason: hostileReason);
        Assert.True(replayOk.Replayed);
        var outbox = await store.QueryOutboxAsync(run.RunId);
        Assert.Single(outbox);
        using var parsed = JsonDocument.Parse(outbox[0].PayloadUtf8);
        Assert.Equal(hostileReason, parsed.RootElement.GetProperty("reason").GetString());

        // Succeed retryTask so we verify committed results are preserved across CancelRunAsync; fail deadTask again.
        var reClaims = await store.ClaimBatchAsync(run.RunId, partition, worker, 5, TimeSpan.FromSeconds(60));
        var reRetry = reClaims.Single(t => t.TaskId == retryTaskId);
        var reDead = reClaims.Single(t => t.TaskId == deadTaskId);
        await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [
                new CommitBatchItem(reRetry.TaskId, reRetry.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(new CrawlEffects(results: [new ResultEmission("pg-kept", "Res", 1, "{}"u8.ToArray())])), "idem-pg-kept"),
                new CommitBatchItem(reDead.TaskId, reDead.LeaseEpoch, worker, TaskExecutionOutcome.PermanentFailure(ErrorCategory.PluginFault, "dead2"), "idem-pg-d2"),
            ]));

        // WP02-F12: CancelRunAsync is O(active), reconciles unswept queued/blocked tasks as Cancelled, preserves committed results!
        var cancelled = await store.CancelRunAsync(run.RunId, run.Revision);
        Assert.Equal(RunState.Cancelled, cancelled.State);
        Assert.Empty(await store.ClaimBatchAsync(run.RunId, partition, worker, 10, TimeSpan.FromSeconds(60)));
        Assert.Equal(TaskState.Cancelled, (await store.GetTaskAsync(queuedTaskId))!.State);

        var progress = await store.GetProgressAsync(run.RunId);
        Assert.Equal(0, progress.Ready);
        Assert.Equal(0, progress.Blocked);
        Assert.Equal(1, progress.Succeeded);
        Assert.Equal(1, progress.Dead);
        Assert.Equal(3, progress.Cancelled);
        Assert.Single(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));

        var swept = await store.SweepCancelledTasksAsync(run.RunId, 10);
        Assert.True(swept >= 1);

        // WP02-F02: ReplayTaskAsync MUST reject replay on terminal Cancelled Run!
        var replayAfterCancel = await store.ReplayTaskAsync(deadTaskId);
        Assert.False(replayAfterCancel.Replayed);
        Assert.Contains("Cancelled", replayAfterCancel.RejectionReason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Postgres_ConcurrentReplayVsCancelRun_ZeroDeadlocks_WP02F02()
    {
        await using var harness = await CreateMigratedStoreAsync();
        var store = harness.Store;
        var partition = new PartitionId(22);
        var worker = new WorkerId("pg-deadlock-w1");

        // Run 8 rounds racing 8 concurrent ReplayTaskAsync calls against CancelRunAsync on the same Run!
        // Under strict lock ordering (runtime.run -> runtime.task), ZERO PostgreSQL 40P01 deadlocks may occur!
        for (var round = 0; round < 8; round++)
        {
            var run = await store.CreateRunAsync(CreateSampleRunRequest($"pg-replay-cancel-{round}-{Guid.NewGuid():N}"));
            var deadItems = Enumerable.Range(0, 8)
                .Select(i => new TaskSubmissionItem(MakeOpSpec("op.dl", $"r{round}-t{i}"), MaxAttempts: 1))
                .ToArray();
            var acks = await store.SubmitAsync(run.RunId, partition, deadItems);
            var taskIds = acks.Select(static a => a.TaskId!.Value).ToArray();

            var claimed = await store.ClaimBatchAsync(run.RunId, partition, worker, 8, TimeSpan.FromSeconds(60));
            var failCommits = claimed
                .Select(c => new CommitBatchItem(
                    c.TaskId,
                    c.LeaseEpoch,
                    worker,
                    TaskExecutionOutcome.PermanentFailure(ErrorCategory.PluginFault, "dead"),
                    $"dead-{c.TaskId}"))
                .ToArray();
            await store.CommitBatchAsync(new CommitBatchRequest(run.RunId, partition, run.Revision, failCommits));

            var startBarrier = new ManualResetEventSlim(false);
            var replayTasks = taskIds.Select(tid => Task.Run(async () =>
            {
                startBarrier.Wait();
                return await store.ReplayTaskAsync(tid, additionalAttempts: 1, auditReason: "race");
            })).ToArray();

            var cancelTask = Task.Run(async () =>
            {
                startBarrier.Wait();
                return await store.CancelRunAsync(run.RunId, run.Revision);
            });

            startBarrier.Set();
            await Task.WhenAll(replayTasks);
            var cancelledRun = await cancelTask;
            Assert.Equal(RunState.Cancelled, cancelledRun.State);

            // Once CancelRunAsync has committed, EVERY subsequent ReplayTaskAsync MUST be rejected!
            foreach (var tid in taskIds)
            {
                var postReplay = await store.ReplayTaskAsync(tid);
                Assert.False(postReplay.Replayed);
            }
        }
    }

    private async ValueTask<PostgresStoreHarness> CreateMigratedStoreAsync(
        bool migrate = true,
        bool useHiLo = false,
        int bulkCopyThreshold = 100,
        Func<string, CancellationToken, ValueTask>? faultHook = null)
    {
        var opts = new PostgresPersistenceOptions
        {
            ConnectionString = _fixture.ConnectionString,
            BulkCopyThreshold = bulkCopyThreshold,
        };

        if (migrate)
        {
            await new PostgresMigrationRunner(opts).MigrateAsync();
        }

        PostgresIdRangeAuthority? authority = null;
        HiLoIdAllocator? allocator = null;
        if (useHiLo)
        {
            authority = new PostgresIdRangeAuthority(opts);
            allocator = new HiLoIdAllocator(authority, new HiLoIdAllocatorOptions { BlockSize = 64 });
        }

        var store = faultHook is null
            ? new PostgresFrontierStore(opts, allocator)
            : new PostgresFrontierStore(opts, allocator, faultHook);
        return new PostgresStoreHarness(store, allocator, authority);
    }

    private sealed class PostgresStoreHarness(
        PostgresFrontierStore store,
        HiLoIdAllocator? allocator,
        PostgresIdRangeAuthority? authority) : IAsyncDisposable
    {
        public PostgresFrontierStore Store { get; } = store;

        public async ValueTask DisposeAsync()
        {
            if (allocator is not null)
            {
                await allocator.DisposeAsync();
            }

            if (authority is not null)
            {
                await authority.DisposeAsync();
            }

            await Store.DisposeAsync();
        }
    }

    private static CreateRunRequest CreateSampleRunRequest(string idempotencyKey) =>
        new(
            new TenantId("tenant-pg"),
            new SolutionId("sol-pg"),
            new SpiderId("spider-pg"),
            new PackageVersionKey("pkg.pg", "1.0.0", "sha256-pg"),
            idempotencyKey);

    private static TaskSpec MakeOpSpec(string operationId, string payload) =>
        new(
            TaskKind.Operation,
            operationId: operationId,
            inputPayloadUtf8: Encoding.UTF8.GetBytes(payload),
            sourceId: "src-pg");
}
