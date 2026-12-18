using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Ports;
using Crawler.Abstractions.StateMachines;
using Crawler.Persistence.PostgreSql;
using Crawler.Persistence.Sqlite;
using DotNet.Testcontainers.Builders;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Crawler.Tests.Fault;

public sealed class FaultPostgresContainerFixture : IAsyncLifetime
{
    private const string ImageName = "postgres:16-alpine";
    private const string DatabaseName = "crawler_v7_fault";
    private const string Username = "crawler";
    private const string Password = "crawler_v7_fault_pw";

    private PostgreSqlContainer? _testcontainer;
    private string? _cliContainerId;

    public string ConnectionString { get; private set; } = string.Empty;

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
            }
            catch (DockerUnavailableException)
            {
                (_cliContainerId, ConnectionString) = await StartEphemeralPostgresViaDockerCliAsync();
            }
        }
        catch
        {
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
        // Allocate a guaranteed-free Windows host loopback port outside Hyper-V/WinNAT excluded port ranges.
        var hostPort = AllocateFreeHostLoopbackPort();
        var runOut = await RunDockerCliAsync([
            "run", "-d", "--rm",
            "-p", string.Create(CultureInfo.InvariantCulture, $"127.0.0.1:{hostPort}:5432"),
            "-e", $"POSTGRES_DB={DatabaseName}",
            "-e", $"POSTGRES_USER={Username}",
            "-e", $"POSTGRES_PASSWORD={Password}",
            "--label", "crawler.v7.test=fault",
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
                $"PostgreSQL fault container '{containerId}' on port {mappedPort} did not become ready within 90s.",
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

public sealed class FrontierFaultInjectionTests(FaultPostgresContainerFixture pgFixture)
    : IClassFixture<FaultPostgresContainerFixture>
{
    private static readonly string[] CommitFaultStages =
    [
        "commit.before_results",
        "commit.after_results_before_children",
        "commit.after_children_before_parent_update",
        "commit.before_tx_commit",
    ];

    private readonly FaultPostgresContainerFixture _pgFixture = pgFixture;

    [Fact]
    public async Task SqliteWal_MultiWorkerFencingStorm_ZeroDuplicateResults_ZeroStaleCommitsAccepted_R01_R04_R06_R10()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-fault-sqlite-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var dbPath = Path.Combine(tempDir, "fault.db");
            var opts = SqlitePersistenceOptions.FromDatabasePath(dbPath);
            using var store = new SqliteFrontierStore(opts);
            await store.MigrateAsync();

            await RunFencingStormAsync(store, runPrefix: "sqlite-storm", taskCount: 30, leaseMs: 120);
        }
        finally
        {
            try
            {
                Directory.Delete(tempDir, recursive: true);
            }
            catch
            {
                // Best-effort cleanup.
            }
        }
    }

    [Fact]
    public async Task Postgres_MultiWorkerFencingStorm_RealClockExpiryAndReclaim_ZeroDeadlocksOrDuplicates_R01_R04_R06_R10()
    {
        var opts = new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString };
        await using var store = new PostgresFrontierStore(opts);
        await store.MigrateAsync();

        await RunFencingStormAsync(store, runPrefix: $"pg-storm-{Guid.NewGuid():N}", taskCount: 30, leaseMs: 250);
    }

    [Fact]
    public async Task SqliteWal_And_Postgres_MidCommitFaultAtEveryStage_LeavesZeroPartialState_R04()
    {
        // Verify ALL 4 commit fault-injection boundaries on real SQLite WAL.
        var tempDir = Path.Combine(Path.GetTempPath(), $"crawler-fault-stages-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var dbPath = Path.Combine(tempDir, "stages.db");
            var sqliteOpts = SqlitePersistenceOptions.FromDatabasePath(dbPath);
            await new SqliteMigrationRunner(sqliteOpts).MigrateAsync();

            foreach (var stage in CommitFaultStages)
            {
                var armed = true;
                using var store = new SqliteFrontierStore(
                    sqliteOpts,
                    timeProvider: null,
                    idAllocator: null,
                    faultInjectionHook: (s, _) =>
                    {
                        if (armed && s == stage)
                        {
                            throw new IOException($"Injected SQLite fault at {s}");
                        }

                        return ValueTask.CompletedTask;
                    });
                await VerifySingleStageRollbackAndRecoveryAsync(store, $"sqlite-{stage}", () => armed = false);
            }
        }
        finally
        {
            try
            {
                Directory.Delete(tempDir, recursive: true);
            }
            catch
            {
                // Best-effort cleanup.
            }
        }

        // Verify ALL 4 commit fault-injection boundaries on real PostgreSQL 16 container.
        var pgOpts = new PostgresPersistenceOptions { ConnectionString = _pgFixture.ConnectionString };
        await new PostgresMigrationRunner(pgOpts).MigrateAsync();

        foreach (var stage in CommitFaultStages)
        {
            var armed = true;
            await using var pgStore = new PostgresFrontierStore(
                pgOpts,
                idAllocator: null,
                faultInjectionHook: (s, _) =>
                {
                    if (armed && s == stage)
                    {
                        throw new IOException($"Injected PostgreSQL fault at {s}");
                    }

                    return ValueTask.CompletedTask;
                });
            await VerifySingleStageRollbackAndRecoveryAsync(pgStore, $"pg-{stage}-{Guid.NewGuid():N}", () => armed = false);
        }
    }

    private static async Task RunFencingStormAsync(IFrontierStore store, string runPrefix, int taskCount, int leaseMs)
    {
        var partition = new PartitionId(0);
        var run = await store.CreateRunAsync(new CreateRunRequest(
            new TenantId("tenant-fault"),
            new SolutionId("sol-fault"),
            new SpiderId("spider-fault"),
            new PackageVersionKey("pkg.fault", "1.0.0", "sha256-fault"),
            runPrefix));

        // Concurrent duplicate submission storm: 2 waves of identical keys submitted in parallel -> strictly taskCount unique parents!
        var seedItems = Enumerable.Range(1, taskCount)
            .Select(i => new TaskSubmissionItem(MakeOpSpec("op.parent", $"p-{i:D3}"), MaxAttempts: 8))
            .ToArray();

        var subWave = await Task.WhenAll(
            Task.Run(async () => await store.SubmitAsync(run.RunId, partition, seedItems)),
            Task.Run(async () => await store.SubmitAsync(run.RunId, partition, seedItems)));

        Assert.Equal(taskCount, subWave.SelectMany(static x => x).Count(static a => a.Accepted));
        Assert.Equal(taskCount, subWave.SelectMany(static x => x).Count(static a => a.IsDuplicate));

        var staleCommitAttempts = 0;
        var staleCommitAccepted = 0;
        var staleCommitRejected = 0;
        var firstAttemptStalled = new ConcurrentDictionary<long, byte>();

        using var stormCts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        // Background recovery loop aggressively recovering expired leases.
        var recoveryTask = Task.Run(async () =>
        {
            while (!stormCts.IsCancellationRequested)
            {
                try
                {
                    await store.RecoverExpiredLeasesAsync(partition, 100, stormCts.Token);
                    await Task.Delay(35, stormCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        // 6 workers racing to claim, intentionally stalling on the first attempt of every even parent task so another worker
        // reclaims at epoch 2, and then BOTH workers race to commit!
        var workers = Enumerable.Range(1, 6).Select(w => Task.Run(async () =>
        {
            var workerId = new WorkerId($"storm-worker-{w}");
            while (!stormCts.IsCancellationRequested)
            {
                var claimed = await store.ClaimBatchAsync(
                    run.RunId,
                    partition,
                    workerId,
                    maxCount: 1,
                    leaseDuration: TimeSpan.FromMilliseconds(leaseMs),
                    ct: stormCts.Token);

                if (claimed.Count == 0)
                {
                    var prog = await store.GetProgressAsync(run.RunId, stormCts.Token);
                    if (prog.Ready == 0 && prog.Leased == 0 && prog.Active == 0 && prog.RetryWait == 0)
                    {
                        break;
                    }

                    await Task.Delay(25, stormCts.Token);
                    continue;
                }

                foreach (var task in claimed)
                {
                    var key = Encoding.UTF8.GetString(task.Spec.InputPayloadUtf8.Span);
                    var isParent = task.Spec.OperationId == "op.parent";

                    // Intentionally stall the first claim of half the parent tasks past lease expiry so reclaim + fencing race happens!
                    var intentionalStall = isParent &&
                                           task.LeaseEpoch.Value == 1 &&
                                           (task.TaskId.Value % 2 == 0) &&
                                           firstAttemptStalled.TryAdd(task.TaskId.Value, 1);

                    if (intentionalStall)
                    {
                        await Task.Delay(leaseMs + 140, stormCts.Token);
                        Interlocked.Increment(ref staleCommitAttempts);

                        var poisonEffects = new CrawlEffects(
                            results: [new ResultEmission($"POISON-{key}", "Poison", 1, "\"stale\""u8.ToArray(), key)],
                            childTasks: [MakeOpSpec("op.poison", $"poison-{key}")],
                            events: [new EventEmission(new EventId($"poison-evt-{task.TaskId}-{task.LeaseEpoch}"), "poison.evt", 1, "{}"u8.ToArray(), DateTimeOffset.UtcNow)]);

                        var staleAck = await store.CommitBatchAsync(
                            new CommitBatchRequest(
                                run.RunId,
                                partition,
                                run.Revision,
                                [new CommitBatchItem(task.TaskId, task.LeaseEpoch, workerId, TaskExecutionOutcome.Succeeded(poisonEffects), $"stale-{task.TaskId}-{task.LeaseEpoch}")]),
                            stormCts.Token);

                        if (staleAck[0].Accepted)
                        {
                            Interlocked.Increment(ref staleCommitAccepted);
                        }
                        else if (staleAck[0].Status == CommitItemStatus.FencedRejected)
                        {
                            Interlocked.Increment(ref staleCommitRejected);
                        }

                        continue;
                    }

                    // Legitimate worker commits exact business result + 2 children (for parent) + outbox event.
                    var effects = isParent
                        ? new CrawlEffects(
                            results: [new ResultEmission($"res:{key}", "ParentRes", 1, Encoding.UTF8.GetBytes(key), key)],
                            childTasks: [MakeOpSpec("op.child", $"{key}:c1"), MakeOpSpec("op.child", $"{key}:c2")],
                            events: [new EventEmission(new EventId($"evt-{runPrefix}-{key}"), "task.done", 1, "{}"u8.ToArray(), DateTimeOffset.UtcNow)])
                        : new CrawlEffects(
                            results: [new ResultEmission($"res:{key}", "ChildRes", 1, Encoding.UTF8.GetBytes(key), key)]);

                    await store.CommitBatchAsync(
                        new CommitBatchRequest(
                            run.RunId,
                            partition,
                            run.Revision,
                            [new CommitBatchItem(task.TaskId, task.LeaseEpoch, workerId, TaskExecutionOutcome.Succeeded(effects), $"ok-{task.TaskId}-{task.LeaseEpoch}")]),
                        stormCts.Token);
                }
            }
        })).ToArray();

        await Task.WhenAll(workers);
        await stormCts.CancelAsync();
        await recoveryTask;

        // Hard R01-R04, R06, R10 assertions:
        Assert.True(staleCommitAttempts > 0, "Storm must actually trigger stale fencing races.");
        Assert.Equal(0, staleCommitAccepted);
        Assert.Equal(staleCommitAttempts, staleCommitRejected);

        var expectedTotalTasks = taskCount * 3; // taskCount parents + 2 children each
        var finalProgress = await store.GetProgressAsync(run.RunId);
        Assert.Equal(0, finalProgress.Dead);
        Assert.Equal(0, finalProgress.Ready);
        Assert.Equal(0, finalProgress.Leased);
        Assert.Equal(expectedTotalTasks, finalProgress.Succeeded);

        // ZERO poison results, ZERO duplicate results, EXACTLY expectedTotalTasks golden results!
        var results = await store.QueryResultsAsync(new ResultQueryFilter(run.RunId, Limit: expectedTotalTasks + 50));
        Assert.Equal(expectedTotalTasks, results.Count);
        Assert.DoesNotContain(results, static r => r.ResultKey.StartsWith("POISON-", StringComparison.Ordinal));
        Assert.Equal(expectedTotalTasks, results.Select(static r => r.ResultKey).Distinct(StringComparer.Ordinal).Count());

        // ZERO poison outbox events!
        var outbox = await store.QueryOutboxAsync(run.RunId, limit: taskCount + 50);
        Assert.Equal(taskCount, outbox.Count);
        Assert.DoesNotContain(outbox, static e => e.EventType == "poison.evt");

        // Finalize Run cleanly.
        var finalized = await store.TryFinalizeRunAsync(run.RunId);
        Assert.True(finalized.Finalized);
        Assert.Equal(RunState.Succeeded, finalized.ResultingState);
    }

    private static async Task VerifySingleStageRollbackAndRecoveryAsync(
        IFrontierStore store,
        string keyPrefix,
        Action disarmFault)
    {
        var partition = new PartitionId(0);
        var worker = new WorkerId("stage-worker");
        var run = await store.CreateRunAsync(new CreateRunRequest(
            new TenantId("tenant-stage"),
            new SolutionId("sol-stage"),
            new SpiderId("spider-stage"),
            new PackageVersionKey("pkg.stage", "1.0.0", "sha256-stage"),
            keyPrefix));

        var sub = await store.SubmitAsync(run.RunId, partition, [new TaskSubmissionItem(MakeOpSpec("op.stage", keyPrefix))]);
        var parentId = sub[0].TaskId!.Value;
        var claimed = (await store.ClaimBatchAsync(run.RunId, partition, worker, 1, TimeSpan.FromSeconds(60)))[0];

        var effects = new CrawlEffects(
            results: [new ResultEmission($"res-{keyPrefix}", "StageRes", 1, "{}"u8.ToArray())],
            childTasks: [MakeOpSpec("op.child", $"{keyPrefix}:c1")],
            events: [new EventEmission(new EventId($"evt-{keyPrefix}"), "stage.done", 1, "{}"u8.ToArray(), DateTimeOffset.UtcNow)],
            checkpoints: [new CheckpointUpdate("stage-cp", 1, "{}"u8.ToArray(), "v1")]);

        await Assert.ThrowsAsync<IOException>(async () =>
            await store.CommitBatchAsync(new CommitBatchRequest(
                run.RunId,
                partition,
                run.Revision,
                [new CommitBatchItem(claimed.TaskId, claimed.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), $"idem-{keyPrefix}")])));

        // Assert ZERO partial writes survived rollback.
        Assert.Empty(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Empty(await store.QueryOutboxAsync(run.RunId));
        Assert.Empty(await store.QueryCheckpointsAsync(parentId));
        var tasksAfterFault = await store.QueryTasksAsync(new TaskQueryFilter(run.RunId));
        Assert.Single(tasksAfterFault);
        Assert.Equal(TaskState.Leased, tasksAfterFault[0].State);

        // Disarm fault and commit cleanly.
        disarmFault();
        var acks = await store.CommitBatchAsync(new CommitBatchRequest(
            run.RunId,
            partition,
            run.Revision,
            [new CommitBatchItem(claimed.TaskId, claimed.LeaseEpoch, worker, TaskExecutionOutcome.Succeeded(effects), $"idem-{keyPrefix}")]));
        Assert.True(acks[0].Accepted);
        Assert.Equal(1, acks[0].AcceptedChildTasks);
        Assert.Single(await store.QueryResultsAsync(new ResultQueryFilter(run.RunId)));
        Assert.Single(await store.QueryOutboxAsync(run.RunId));
        Assert.Single(await store.QueryCheckpointsAsync(parentId));
        Assert.Equal(2, (await store.QueryTasksAsync(new TaskQueryFilter(run.RunId))).Count);
    }

    private static TaskSpec MakeOpSpec(string operationId, string payload) =>
        new(
            TaskKind.Operation,
            operationId: operationId,
            inputPayloadUtf8: Encoding.UTF8.GetBytes(payload),
            sourceId: "src-fault");
}
