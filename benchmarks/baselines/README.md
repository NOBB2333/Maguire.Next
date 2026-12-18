# Competitor & Reference Baselines

Per [`TECHNICAL-SPEC.md §2.1, §14, §15.8 & §17`](../../docs/architecture/TECHNICAL-SPEC.md), external competitor repositories are **never** copied into `Crawler.Framework` or added to `Crawler.Framework.slnx`. Competitor builds run in isolated out-of-repo directories using pinned commits and identical workload inputs against `Crawler.Benchmarks.WorkloadServer`.

## Pinned Baseline Commits

| Baseline | Upstream Repository | Pinned Commit SHA | Purpose |
|---|---|---|---|
| DotnetSpider | `https://github.com/dotnetcore/DotnetSpider` | `414facf28e0823c49ddb273348c91cdec4c0975b` | Direct .NET competitor baseline (both original and minimally fixed comparison variants per §14 & `TECH-STACK-AUDIT.md §1`). |

## Isolated Reproduction Procedure (Outside Repo)

```powershell
# Run in an isolated directory OUTSIDE Crawler-V7 (e.g., $env:TEMP\crawler-baselines\DotnetSpider):
git clone https://github.com/dotnetcore/DotnetSpider.git $env:TEMP\crawler-baselines\DotnetSpider
Push-Location $env:TEMP\crawler-baselines\DotnetSpider
git checkout 414facf28e0823c49ddb273348c91cdec4c0975b
Pop-Location
```

## Fair Comparison Rules (§15.1 & §15.5)

1. Same authorized synthetic workload (`Crawler.Benchmarks.WorkloadServer`), identical HTTP version, connection reuse, parsing output golden set, deduplication semantics, and durability guarantees.
2. Primary metric is **Effective Results/s** (verified persisted business outputs), never raw HTTP 200 or in-memory queue spin counts.
3. Missing capabilities on a competitor are marked `N/A`; no unfair rankings across unequal durability or semantics.
4. Any additional competitor baseline (e.g., `Abot`, `Colly`, `spider-rs`, `Crawlee`, `Scrapy`) must pin an exact commit SHA/tag and verify its license before running benchmarks.
