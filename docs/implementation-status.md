# 实施状态

按总体 WP00–WP11、F01–F09、W01–W18、P01–P18、R01–R18 与详细设计 D01–D11 逐项记录；仅在真实命令运行并通过后标 PASS，保留原始证据与环境。性能挑战与硬门槛分列，禁止删除失败证据。

## 基准环境

- **OS:** Windows 10.0.26300 (win-x64)
- **SDK:** `.NET SDK 11.0.101` (`Commit d203efbcc9`, `Microsoft.NETCore.App 11.0.1`, `Microsoft.AspNetCore.App 11.0.1`), SHA-512 verified from official Microsoft release metadata
- **Container Runtime:** Docker `29.9.0` (`postgres:16-alpine` `sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93`)
- **Git Baseline:** `7812534` (`chore: import V7 design baseline documents`)

## 工作包状态总览

| 工作包 | 当前状态 | 变更范围 | 测试路径 | 验证命令与原始结果 | 遗留/下一步 |
|---|---|---|---|---|---|
| **WP00** | **PASS** | `Crawler.Framework.slnx`, `global.json`, `Directory.Build.props`, `Directory.Build.targets`, `Directory.Packages.props`, `NuGet.config`, `.editorconfig`, 30 个 `.csproj` + 30 个 `packages.lock.json`, `docs/evidence/WP00-PACKAGES-AND-LICENSES.md`, `scripts/verify.ps1`, `benchmarks/baselines/README.md`, `docs/adr/ADR-0001-roslyn-generator-tfm-and-version.md` | `tests/Crawler.Tests.Unit/ArchitectureDependencyTests.cs`, `tests/Crawler.Tests.Contract/AdapterBoundaryContractTests.cs`, `tests/Crawler.Tests.Integration/HostCompositionSmokeTests.cs`, `tests/Crawler.Tests.Fault/EngineIsolationBoundaryTests.cs` | `dotnet restore --locked-mode` + `build -c Release` (0 warnings, 0 errors) + `dotnet test` (20/20 PASS); commits `a93854a`, `899b348` | 已通过 |
| **WP01** | **PASS** | `src/Crawler.Abstractions/`, `src/Crawler.Sdk/`, `src/Crawler.Generators/` | `tests/Crawler.Tests.Unit/{StateMachineTests,IdentityAndDescriptorTests,ResponseOwnershipAndEffectsTests,SpiderGeneratorTests}.cs`, `tests/Crawler.Tests.Contract/SdkContractTests.cs` | `dotnet restore --locked-mode` + `build -c Release` + `dotnet test` (67/67 PASS); 11/11 审计项复审通过; commit `921f5d7` | 已通过 |
| **WP04** | **PASS** | `src/Crawler.Transport.Http/`, `src/Crawler.Parsing/`, `benchmarks/Crawler.Benchmarks.WorkloadServer/`, `src/Crawler.Runtime/`, `src/Crawler.Hosting/` (Bounded Serilog + OTel), `samples/Crawler.Samples/` | `tests/Crawler.Tests.Unit/{SsrfAndHttpTransportTests,ParsingTests,RuntimeAndObservabilityTests,AuditRegressionTests}.cs`, `tests/Crawler.Tests.Contract/TransportAndParsingContractTests.cs`, `tests/Crawler.Tests.Integration/VerticalSliceAcceptanceTests.cs` | `dotnet restore --locked-mode` + `build -c Release` + `dotnet test` (163/163 PASS) + `Crawler.Samples` exit 0; WP04-A (19项) & WP04-B (20项) 复审通过; commits `380d2fa`, `dbff261` | 已通过 |
| **Order C (Plugins/CLI)** | **PASS** | `src/Crawler.Hosting/Plugins/{Packaging,Loading,Registry,Lifecycle,Discovery,Development}`, `host/Crawler.Host/Cli/`, `src/Crawler.Sdk/Serialization/SpiderJsonSerializer.cs` | `tests/Crawler.Tests.Unit/PluginPackagingAndLifecycleTests.cs`, `tests/Crawler.Tests.Integration/HostCliIntegrationTests.cs` | `dotnet restore --locked-mode` + `build -c Release` + `dotnet test` (180/180 PASS); D06 100 插件 `100/100` & 1000 次循环 `1000/1000` 回收; 12/12 审计项复审通过; commit `ded6d0c` | 已通过 |
| **WP02** | **PASS** | `src/Crawler.Abstractions/Identifiers/CanonicalTaskKeyBuilder.cs`, `src/Crawler.Abstractions/Ports/FrontierPorts.cs`, `src/Crawler.Frontier/` (`BoundedL1TaskQueue`, `SlotHandleTable`, `HiLoIdAllocator`, `DedupKeyNormalizer`, `BoundedExactKeyCache`, `InMemoryExactKeyIndex`, `FrontierBufferCoordinator`), `adapters/Crawler.Persistence.Sqlite/` (WAL `BEGIN IMMEDIATE`, V001 迁移, `SqliteFrontierStore`, `SqliteIdRangeAuthority`), `adapters/Crawler.Persistence.PostgreSql/` (多 schema + advisory lock, `SKIP LOCKED`, `FOR SHARE`/`FOR UPDATE`, `unnest` 批处理 + Binary `COPY`, `clock_timestamp()`, `PostgresFrontierStore`, `PostgresIdRangeAuthority`) | `tests/Crawler.Tests.Unit/FrontierAndDedupTests.cs`, `tests/Crawler.Tests.Contract/FrontierStoreContractTests.cs`, `tests/Crawler.Tests.Integration/PostgresFrontierIntegrationTests.cs`, `tests/Crawler.Tests.Fault/FrontierFaultInjectionTests.cs` | `dotnet restore --locked-mode` (exit 0); `dotnet build -c Release --no-restore` (0 warnings, 0 errors); `dotnet test -c Release --no-build` (Unit 161/161, Contract 27/27 [真实 SQLite WAL], Integration 23/23 [真实 PG 16 容器], Fault 7/7 [真实 SQLite + PG 16 风暴与 4 阶段回滚] = **218/218 PASS**, 0 残留容器); 经 `WP02 Architecture Inspector` 20/20 项整改复审通过 | 进入 WP03 (`Crawler.Scheduling` + 全局配额/DRR/时间轮/Cronos TriggerEngine) |
| **WP03** | **IN_PROGRESS** | `src/Crawler.Scheduling/`, PG/SQLite `IQuotaGrantAuthority` & `ISchedulePlanStore` (V002 迁移) | 待验收 | NOT_RUN | 实施层级+横切全局 `ResourceGovernor`、DRR 公平调度、分层时间轮与 Cronos `TriggerEngine` (D08, P02, P14, P17) |
| **WP05–WP11** | **NOT_RUN** | 待按顺序推进 | — | NOT_RUN | 依依赖顺序推进 |

## 详细设计门禁（D01–D11）

| ID | 状态 | 证据 |
|---|---|---|
| **D01** | **PASS** | `SdkContractTests.cs` + `SpiderGeneratorTests.cs` |
| **D02** | **PASS** | `SsrfAndHttpTransportTests.cs` + `VerticalSliceAcceptanceTests.cs` |
| **D03** | **PASS** | `VerticalSliceAcceptanceTests.cs` + `FrontierStoreContractTests.cs`（真实 SQLite WAL 关闭重开）+ `PostgresFrontierIntegrationTests.cs`（真实 PG 16）+ `FrontierFaultInjectionTests.cs`（A→B→C 原子派生、离线零网络、commit 前后崩溃/租约过期恢复零丢失零重复） |
| **D04** | **PASS** | `VerticalSliceAcceptanceTests.cs` + `AuditRegressionTests.cs` + `ArchitectureDependencyTests.cs` |
| **D05** | **PASS** | `PluginPackagingAndLifecycleTests.cs` + `HostCliIntegrationTests.cs` |
| **D06** | **PARTIAL (Native ALC Baseline PASS)** | 原生可回收 ALC 100 插件/1000 循环 100% 回收通过；Natasha/McMaster 隔离对照评测与正式加载器 ADR-0002 待补 |
| **D07** | **NOT_RUN** | 待 WP09 验收 |
| **D08** | **IN_PROGRESS** | 正在 WP03 实施 4 Worker 全局层级/横切配额与真实模拟源实测 |
| **D09–D10** | **NOT_RUN** | 待 WP09 / WP10 验收 |
| **D11** | **PARTIAL (Hard Gates PASS)** | 硬门槛全部 PASS；同机 Release 性能挑战对照待 WP10 |

## 可靠性与性能门槛（R / P / W）

| ID | 状态 | 证据 |
|---|---|---|
| **R01, R02, R03, R04, R06, R10, R17** | **PASS** | 真实 SQLite WAL + 真实 PostgreSQL 16 契约/集成/故障风暴测试（`FrontierAndDedupTests`, `FrontierStoreContractTests`, `PostgresFrontierIntegrationTests`, `FrontierFaultInjectionTests`）：已确认任务零丢失、金样本一致、过期 epoch/wrong owner/HardPause/PartitionOwnerEpoch 100% 拒绝、4 阶段中段回滚原子性、租约过期重领、128 位指纹强碰撞精确去重与 Binary `COPY`、R17 `SlotHandle` ABA 拒绝 |
| **R05, R07–R09, R11–R16, R18** | **NOT_RUN** | 待 WP03 / WP05–WP10 逐项验收（注：R05 O(active) `CancelRunAsync` 与 `FOR UPDATE`/`FOR SHARE` 暂停线性化已在 WP02 验证，端到端集群 H3 P95 延迟门禁待 WP08/WP10） |
| **W01–W18 / P01–P18** | **NOT_RUN** | 待 WP03–WP10 基准与故障工程实测 |
