# 实施状态

按总体 WP00–WP11、F01–F09、W01–W18、P01–P18、R01–R18 与详细设计 D01–D11 逐项记录；仅在真实命令运行并通过后标 PASS，保留原始证据与环境。性能挑战与硬门槛分列，禁止删除失败证据。

## 基准环境

- **OS:** Windows 10.0.26300 (win-x64)
- **SDK:** `.NET SDK 11.0.101` (`Commit d203efbcc9`, `Microsoft.NETCore.App 11.0.1`, `Microsoft.AspNetCore.App 11.0.1`), SHA-512 verified from official Microsoft release metadata
- **Container Runtime:** Docker `29.9.0`
- **Git Baseline:** `7812534` (`chore: import V7 design baseline documents`)

## 工作包状态总览

| 工作包 | 当前状态 | 变更范围 | 测试路径 | 验证命令与原始结果 | 遗留/下一步 |
|---|---|---|---|---|---|
| **WP00** | **PASS** | `Crawler.Framework.slnx`, `global.json`, `Directory.Build.props`, `Directory.Build.targets`, `Directory.Packages.props`, `NuGet.config`, `.editorconfig`, 30 个 `.csproj` + 30 个 `packages.lock.json`, `docs/evidence/WP00-PACKAGES-AND-LICENSES.md`, `scripts/verify.ps1`, `benchmarks/baselines/README.md`, `docs/adr/ADR-0001-roslyn-generator-tfm-and-version.md` | `tests/Crawler.Tests.Unit/ArchitectureDependencyTests.cs`, `tests/Crawler.Tests.Contract/AdapterBoundaryContractTests.cs`, `tests/Crawler.Tests.Integration/HostCompositionSmokeTests.cs`, `tests/Crawler.Tests.Fault/EngineIsolationBoundaryTests.cs` | `dotnet restore Crawler.Framework.slnx --locked-mode` (exit 0, 30/30 lockfiles); `dotnet build -c Release --no-restore` (0 warnings, 0 errors); `dotnet test -c Release --no-build` (20/20 PASS); commits `a93854a`, `899b348` | 已通过 |
| **WP01** | **PASS** | `src/Crawler.Abstractions/` (38 files: Identifiers, StateMachines, Execution, Resources, Observability, Ports), `src/Crawler.Sdk/` (12 files: Attributes, Serialization, Http, Context, Spiders, Registration), `src/Crawler.Generators/` (3 files: Roslyn `IIncrementalGenerator` + `CRAWL001`–`CRAWL006` + assembly-scoped registry) | `tests/Crawler.Tests.Unit/{StateMachineTests,IdentityAndDescriptorTests,ResponseOwnershipAndEffectsTests,SpiderGeneratorTests}.cs`, `tests/Crawler.Tests.Contract/SdkContractTests.cs` | `dotnet restore Crawler.Framework.slnx --locked-mode` (exit 0); `dotnet build -c Release --no-restore` (0 warnings, 0 errors); `dotnet test -c Release --no-build` (Unit 51/51, Contract 11/11, Integration 1/1, Fault 4/4 = **67/67 PASS**); 经 `WP01 Architecture Inspector` 复审 11/11 项整改全部 PASS | 进入 Order B (WP04 纵向切片) |
| **WP04** | **IN_PROGRESS** | `Crawler.Transport.Http`, `Crawler.Parsing`, `Crawler.Runtime` (ExecutionEngine, FixedRequestExecutor, Pipeline, 3-boundary Observability), `Crawler.Hosting` (Bounded Serilog + OTel + SDK Composition), `Crawler.Benchmarks.WorkloadServer`, `Crawler.Samples` | 待 WP04 验收 | NOT_RUN | 先实施 Transport.Http + Parsing + WorkloadServer，再接通 Runtime + Hosting + D02/D03/D04/D11 真实集成测试 |
| **WP02–WP03, WP05–WP11** | **NOT_RUN** | 待按顺序推进 | — | NOT_RUN | 依依赖顺序推进 |

## 详细设计门禁（D01–D11）

| ID | 状态 | 证据 |
|---|---|---|
| **D01** | **PASS** | `tests/Crawler.Tests.Contract/SdkContractTests.cs` + `tests/Crawler.Tests.Unit/SpiderGeneratorTests.cs`（真实编译期源生成、重复 ID 诊断 `CRAWL001`–`CRAWL006`、多程序集隔离、普通 C# HMAC 签名、双模式执行与持久化序列化往返，67/67 PASS） |
| D02–D11 | NOT_RUN | 待对应工作包验收后更新 |

## 性能与可靠性门槛（F/W/P/R）

| 组别 | 状态 | 说明 |
|---|---|---|
| F01–F09 / W01–W18 / P01–P18 / R01–R18 | NOT_RUN | 尚未进入对应工作包验收 |
