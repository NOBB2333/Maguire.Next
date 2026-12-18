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
| **WP00** | **PASS** | `Crawler.Framework.slnx`, `global.json`, `Directory.Build.props`, `Directory.Build.targets`, `Directory.Packages.props`, `NuGet.config`, `.editorconfig`, 30 个 `.csproj` + 30 个 `packages.lock.json`, `docs/evidence/WP00-PACKAGES-AND-LICENSES.md`, `scripts/verify.ps1`, `benchmarks/baselines/README.md`, `docs/adr/ADR-0001-roslyn-generator-tfm-and-version.md` | `tests/Crawler.Tests.Unit/ArchitectureDependencyTests.cs`, `tests/Crawler.Tests.Contract/AdapterBoundaryContractTests.cs`, `tests/Crawler.Tests.Integration/HostCompositionSmokeTests.cs`, `tests/Crawler.Tests.Fault/EngineIsolationBoundaryTests.cs` | `dotnet restore --locked-mode` (exit 0, 30/30 lockfiles); `dotnet build -c Release --no-restore` (0 warnings, 0 errors); `dotnet test -c Release --no-build` (20/20 PASS); commits `a93854a`, `899b348` | 已通过 |
| **WP01** | **PASS** | `src/Crawler.Abstractions/` (39 files), `src/Crawler.Sdk/` (12 files), `src/Crawler.Generators/` (3 files: Roslyn `IIncrementalGenerator` + `CRAWL001`–`CRAWL006` + assembly-scoped registry) | `tests/Crawler.Tests.Unit/{StateMachineTests,IdentityAndDescriptorTests,ResponseOwnershipAndEffectsTests,SpiderGeneratorTests}.cs`, `tests/Crawler.Tests.Contract/SdkContractTests.cs` | `dotnet restore --locked-mode` + `build -c Release` (0 warnings, 0 errors) + `dotnet test` (67/67 PASS); 经 `WP01 Architecture Inspector` 11/11 项整改复审通过; commit `921f5d7` | 已通过 |
| **WP04** | **PASS** | WP04-A (`380d2fa`): `src/Crawler.Transport.Http/`, `src/Crawler.Parsing/`, `benchmarks/Crawler.Benchmarks.WorkloadServer/`. WP04-B (`dbff261`): `src/Crawler.Runtime/`, `src/Crawler.Hosting/` (Bounded Serilog + OTel + SDK Composition), `samples/Crawler.Samples/` | `tests/Crawler.Tests.Unit/{SsrfAndHttpTransportTests,ParsingTests,RuntimeAndObservabilityTests,AuditRegressionTests}.cs`, `tests/Crawler.Tests.Contract/TransportAndParsingContractTests.cs`, `tests/Crawler.Tests.Integration/VerticalSliceAcceptanceTests.cs` | `dotnet restore --locked-mode` + `build -c Release` (0 warnings, 0 errors) + `dotnet test` (163/163 PASS) + `Crawler.Samples` exit 0; 经 `WP04-A` (19项) 及 `WP04-B` (20项) Inspector 复审通过 | 已通过 |
| **Order C (Plugins/CLI)** | **PASS** | `src/Crawler.Hosting/Plugins/{Packaging,Loading,Registry,Lifecycle,Discovery,Development}` (14 files, 含 `StjCollectibleCacheEvictor`, `CollectibleAlcPluginLoader`, `PluginLifecycleManager`, `FileBackedPluginStateStore`, `SpiderPackageStagingInstaller`), `host/Crawler.Host/Cli/` (`new spider`/`pack`/`install`/`list`/`activate`/`drain`/`unload`/`test`/`doctor`/`serve`), `src/Crawler.Sdk/Serialization/SpiderJsonSerializer.cs` | `tests/Crawler.Tests.Unit/PluginPackagingAndLifecycleTests.cs`, `tests/Crawler.Tests.Integration/HostCliIntegrationTests.cs` | `dotnet restore --locked-mode` (exit 0); `dotnet build -c Release --no-restore` (0 warnings, 0 errors); `dotnet test -c Release --no-build` (Unit 152/152, Contract 14/14, Integration 10/10, Fault 4/4 = **180/180 PASS**); D06 实测 100 插件 `100/100` 回收、1000 次循环 `1000/1000` 回收 (`heapDeltaKB=-278.9`, `handles=447->429`, `threads=29->21`); 经 `Order C Architecture Inspector` 12/12 项整改复审通过 | 进入 WP02 (Frontier + SQLite/PostgreSQL) |
| **WP02** | **IN_PROGRESS** | `src/Crawler.Frontier/`, `adapters/Crawler.Persistence.Sqlite/`, `adapters/Crawler.Persistence.PostgreSql/` | 待验收 | NOT_RUN | 实施 L1/L2 Frontier、Hi/Lo 发号、精确去重、SQLite WAL & PostgreSQL Npgsql 权威事务与原子派生 (R01–R04, R10, D03) |
| **WP03, WP05–WP11** | **NOT_RUN** | 待按顺序推进 | — | NOT_RUN | 依依赖顺序推进 |

## 详细设计门禁（D01–D11）

| ID | 状态 | 证据 |
|---|---|---|
| **D01** | **PASS** | `tests/Crawler.Tests.Contract/SdkContractTests.cs` + `tests/Crawler.Tests.Unit/SpiderGeneratorTests.cs`（真实编译期源生成、`CRAWL001`–`CRAWL006`、多程序集隔离、普通 C# HMAC 签名、序列化往返） |
| **D02** | **PASS** | `tests/Crawler.Tests.Unit/SsrfAndHttpTransportTests.cs` + `tests/Crawler.Tests.Integration/VerticalSliceAcceptanceTests.cs`（GET/POST JSON/POST 流式文件 SHA-256、跨租户 Cookie 隔离、重定向逐跳计量与脱敏、取消归还许可、无自研协议栈） |
| **D03** | **PARTIAL** | 纵向非线性执行（A→B 同时输出 Result+子任务 C、离线任务零网络请求、命令式/声明式等价输出）在 `VerticalSliceAcceptanceTests.cs` **PASS**；PG/SQLite 真实持久提交与 kill 恢复门禁正在 **WP02** 实施 |
| **D04** | **PASS** | `VerticalSliceAcceptanceTests.cs` + `AuditRegressionTests.cs` + `ArchitectureDependencyTests.cs`（三套普通 C# 签名、独立 Header、延迟/429 准入后重签、框架不改已签字段、零业务 Middleware / `IRequestPreparer` / `PrepareWith`） |
| **D05** | **PASS** | `PluginPackagingAndLifecycleTests.cs` + `HostCliIntegrationTests.cs`（目录/ZIP 规范 SHA-256 一致、PDB、同名私有依赖多版本共存、`.deps.json` 私有 `System.*` 解析、zip-slip/目录炸弹/zip-bomb/Unix symlink/保留名/冲突包拒绝、`new spider -> pack -> install -> list -> test` 真实端到端验证） |
| **D06** | **PARTIAL (Native ALC Baseline PASS)** | 原生可回收 `AssemblyLoadContext` 多版本并发、旧 Run 完整派生、Freeze 保留磁盘卸载内存再重载、真实强引用 `UnloadFailed` 诚实报告、4 线程并发序列化+卸载、100 插件 (`100/100`) & 1000 次装卸循环 (`1000/1000`, `heapDeltaKB=-278.9`) 全部 **PASS**；Natasha/McMaster 隔离对照评测与正式加载器 ADR-0002 待隔离评测阶段补齐 |
| **D07–D10** | **NOT_RUN** | 待对应工作包验收 |
| **D11** | **PARTIAL (Hard Gates PASS)** | 固定三边界观测、100 并发多租户零串用、Observer 异常隔离、低基数指标标签、条数+字节双有界 Serilog 桥接、慢 Sink 降级丢弃计数、插件对象 `WeakReference` GC 卸载安全、JSON/引号/解构凭据全脱敏全部 **PASS**；同机 Release 性能挑战对照待 **WP10** 实测 |

## 性能与可靠性门槛（F/W/P/R）

| 组别 | 状态 | 说明 |
|---|---|---|
| F01–F09 / W01–W18 / P01–P18 / R01–R18 | NOT_RUN | WP02 正在实施 R01–R04、R10、R17 等持久与并发门禁 |
