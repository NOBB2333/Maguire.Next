using System.Globalization;
using BenchmarkDotNet.Attributes;
using Crawler.Abstractions.Execution;
using Crawler.Abstractions.Identifiers;
using Crawler.Abstractions.Resources;
using Crawler.Scheduling.Fairness;
using Crawler.Scheduling.Resources;

namespace Crawler.Benchmarks.Micro;

/// <summary>
/// Microbenchmarks for P02 (L1 pure-memory scheduling and resource admission across 100 active sources):
/// <see cref="DrrFairScheduler"/>, <see cref="InMemoryQuotaGrantAuthority"/>, and <see cref="ClusterResourceGovernor"/>.
/// </summary>
[MemoryDiagnoser]
public class SchedulerAdmissionBenchmarks : IDisposable
{
    private const int SourceCount = 100;
    private const int BatchOps = 1000;

    private DrrFairScheduler _scheduler = null!;
    private InMemoryQuotaGrantAuthority _authority = null!;
    private ClusterResourceGovernor _governor = null!;
    private QuotaGrantRequest[] _grantRequests = null!;
    private ResourceReservationRequest[] _reservationRequests = null!;
    private int _cursor;

    [GlobalSetup]
    public void Setup()
    {
        var tenantId = new TenantId("bench-tenant");
        var solutionId = new SolutionId("bench-solution");
        var spiderId = new SpiderId("bench-spider");
        var runId = new RunId("bench-run-001");
        var workerId = new WorkerId("bench-worker-01");

        var policies = new List<ResourcePolicy>(SourceCount + 2)
        {
            new(ResourceScopeKind.Global, ResourceScopeKey.GlobalScopeId, ResourceKind.RequestConcurrency, limit: 100_000),
            new(ResourceScopeKind.Tenant, tenantId.Value, ResourceKind.RequestConcurrency, limit: 100_000),
        };

        _scheduler = new DrrFairScheduler(new DrrFairSchedulerOptions
        {
            BaseQuantum = 10.0,
            MaxTotalQueued = 100_000,
        });

        _grantRequests = new QuotaGrantRequest[SourceCount];
        _reservationRequests = new ResourceReservationRequest[SourceCount];

        for (var i = 0; i < SourceCount; i++)
        {
            var sourceId = string.Create(CultureInfo.InvariantCulture, $"source-{i:D3}");
            policies.Add(new ResourcePolicy(
                ResourceScopeKind.Source,
                sourceId,
                ResourceKind.RequestConcurrency,
                limit: 10_000));

            var key = new FairQueueKey(
                TenantId: tenantId,
                SolutionId: solutionId,
                SpiderId: spiderId,
                RunId: runId,
                TaskClass: "json",
                SourceId: sourceId);
            var routeKey = _scheduler.RegisterQueue(key, weight: 1.0, priority: PriorityClass.Normal, explicitRouteKey: i);

            // Seed 10 descriptors per active source so all 100 sources remain continuously backlogged.
            for (var j = 0; j < 10; j++)
            {
                var desc = new TaskDescriptor(
                    taskId: new GlobalTaskId((i * 100L) + j + 1L),
                    leaseEpoch: AttemptEpoch.Initial,
                    bodyRefOrOrdinal: j,
                    dueTicks: 0,
                    routeKey: routeKey,
                    flags: TaskDescriptorFlags.None,
                    priorityClass: PriorityClass.Normal,
                    partitionId: new PartitionId(i % 16));
                _scheduler.Enqueue(in desc, estimatedCost: 1);
            }

            var scope = new ResourceScopeVector(
                tenantId: tenantId,
                solutionId: solutionId,
                spiderId: spiderId,
                runId: runId,
                sourceId: sourceId,
                domain: string.Create(CultureInfo.InvariantCulture, $"src{i:D3}.local"),
                workerId: workerId,
                taskClass: "json");

            _grantRequests[i] = new QuotaGrantRequest(
                workerId,
                workerIncarnation: 1,
                ResourceKind.RequestConcurrency,
                scope,
                requestedQuantity: 1);

            _reservationRequests[i] = new ResourceReservationRequest(
                scope,
                ResourceKind.RequestConcurrency,
                quantity: 1,
                priority: PriorityClass.Normal);
        }

        _authority = new InMemoryQuotaGrantAuthority(policies);
        _governor = new ClusterResourceGovernor(
            _authority,
            new ClusterResourceGovernorOptions
            {
                WorkerId = workerId,
                WorkerIncarnation = 1,
            });
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    [Benchmark(OperationsPerInvoke = BatchOps)]
    public long DrrFairScheduler_100Sources_SelectAndReenqueue()
    {
        long sum = 0;
        for (var i = 0; i < BatchOps; i++)
        {
            if (!_scheduler.TrySelectNext(isRouteEligible: null, out var desc))
            {
                throw new InvalidOperationException("DrrFairScheduler unexpectedly empty.");
            }

            sum += desc.TaskId;
            _scheduler.Enqueue(in desc, estimatedCost: 1);
        }

        return sum;
    }

    [Benchmark(OperationsPerInvoke = BatchOps)]
    public async Task<long> InMemoryQuotaAuthority_100Sources_AcquireRelease()
    {
        long sum = 0;
        for (var i = 0; i < BatchOps; i++)
        {
            var idx = (int)((uint)_cursor++ % SourceCount);
            var grant = await _authority.TryAcquireGrantAsync(_grantRequests[idx]).ConfigureAwait(false);
            if (!grant.IsGranted)
            {
                throw new InvalidOperationException("Quota grant unexpectedly denied on uncontended benchmark.");
            }

            var released = await _authority.ReleaseConcurrencyGrantAsync(grant.GrantId, 1).ConfigureAwait(false);
            sum += released;
        }

        return sum;
    }

    [Benchmark(OperationsPerInvoke = BatchOps)]
    public async Task<long> ClusterResourceGovernor_DrrPlusAdmission_100Sources()
    {
        long sum = 0;
        for (var i = 0; i < BatchOps; i++)
        {
            if (!_scheduler.TrySelectNext(isRouteEligible: null, out var desc))
            {
                throw new InvalidOperationException("DrrFairScheduler unexpectedly empty.");
            }

            var permit = await _governor.AcquireAsync(_reservationRequests[desc.RouteKey]).ConfigureAwait(false);
            await permit.DisposeAsync().ConfigureAwait(false);
            _scheduler.Enqueue(in desc, estimatedCost: 1);
            sum += desc.TaskId;
        }

        return sum;
    }

    /// <summary>Executes a single combined DRR + ClusterResourceGovernor admission cycle for tail-latency sampling.</summary>
    public async ValueTask<long> ExecuteSingleDrrAdmissionAsync()
    {
        if (!_scheduler.TrySelectNext(isRouteEligible: null, out var desc))
        {
            throw new InvalidOperationException("DrrFairScheduler unexpectedly empty.");
        }

        var permit = await _governor.AcquireAsync(_reservationRequests[desc.RouteKey]).ConfigureAwait(false);
        await permit.DisposeAsync().ConfigureAwait(false);
        _scheduler.Enqueue(in desc, estimatedCost: 1);
        return desc.TaskId;
    }

    public void Dispose()
    {
        _governor?.Dispose();
        GC.SuppressFinalize(this);
    }
}
