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
| **WP04** | **PASS** | WP04-A (`380d2fa`): `src/Crawler.Transport.Http/` (`StandardHttpTransport`, DNS-rebinding `SsrfValidator`, LRU `HttpConnectionGroupManager`, RFC 1950 `AutoDeflateStream`, `BoundedDecompressionStream`), `src/Crawler.Parsing/` (`Utf8JsonContentParser`, `AngleSharpHtmlParser`, `XmlForwardContentParser`, `CsvStreamContentParser`, `ContentParserRouter`), `benchmarks/Crawler.Benchmarks.WorkloadServer/`. WP04-B: `src/Crawler.Runtime/` (`FixedRequestExecutor`, `PipelineProcessor`, `TaskExecutionEngine`, `ExecutionObserverDispatcher`, `RuntimeMetrics`, `SensitiveDataRedactor`, `InMemorySessionStore`, `HttpPermitGuard`), `src/Crawler.Hosting/` (`BoundedSerilogSink`, `BoundedLogEventBridge`, `SanitizedLogRecord`, `LocalBaselineResourceGovernor`, `SdkCrawlClientAdapter`, `SdkSpiderDispatcher`), `samples/Crawler.Samples/` | `tests/Crawler.Tests.Unit/{SsrfAndHttpTransportTests,ParsingTests,RuntimeAndObservabilityTests,AuditRegressionTests}.cs`, `tests/Crawler.Tests.Contract/TransportAndParsingContractTests.cs`, `tests/Crawler.Tests.Integration/VerticalSliceAcceptanceTests.cs` | `dotnet restore --locked-mode` (exit 0); `dotnet build -c Release --no-restore` (0 warnings, 0 errors); `dotnet test -c Release --no-build` (Unit 140/140, Contract 14/14, Integration 5/5, Fault 4/4 = **163/163 PASS**); `dotnet run --project samples/Crawler.Samples -c Release --no-build` (exit 0, SHA-256 verified, 1:1 physical HTTP/meter parity); 经 `WP04-A` (19项) 及 `WP04-B` (20项) Inspector 双轮复审通过 | 进入 Order C (`Hosting/Plugins` + `Host` CLI + D05/D06) |
| **Order C (Plugins/CLI)** | **IN_PROGRESS** | `src/Crawler.Hosting/Plugins/{Discovery,Packaging,Registry,Loading,Lifecycle,Development}`, `host/Crawler.Host/` CLI | 待验收 | NOT_RUN | 实施标准包打包/原子安装、原生可回收 ALC 加载/卸载与 Host CLI (D05/D06) |
| **WP02–WP03, WP05–WP11** | **NOT_RUN** | 待按顺序推进 | — | NOT_RUN | 依依赖顺序推进 |

## 详细设计门禁（D01–D11）

| ID | 状态 | 证据 |
|---|---|---|
| **D01** | **PASS** | `tests/Crawler.Tests.Contract/SdkContractTests.cs` + `tests/Crawler.Tests.Unit/SpiderGeneratorTests.cs`（真实编译期源生成、`CRAWL001`–`CRAWL006`、多程序集隔离、普通 C# HMAC 签名、序列化往返） |
| **D02** | **PASS** | `tests/Crawler.Tests.Unit/SsrfAndHttpTransportTests.cs` + `tests/Crawler.Tests.Integration/VerticalSliceAcceptanceTests.cs`（GET/POST JSON/POST 流式文件 SHA-256、跨租户 Cookie 隔离、重定向逐跳计量与脱敏、取消归还许可、无自研协议栈） |
| **D03** | **PARTIAL** | 纵向非线性执行（A→B 同时输出 Result+子任务 C、离线任务零网络请求、命令式/声明式等价输出）在 `VerticalSliceAcceptanceTests.cs` **PASS**；PG/SQLite 真实持久提交与 kill 恢复门禁待 **WP02** 完成后转 PASS |
| **D04** | **PASS** | `VerticalSliceAcceptanceTests.cs` + `AuditRegressionTests.cs` + `ArchitectureDependencyTests.cs`（三套普通 C# 签名、独立 Header、延迟/429 准入后重签、框架不改已签字段、零业务 Middleware / `IRequestPreparer` / `PrepareWith`） |
| **D05–D06** | **IN_PROGRESS** | Order C 正在实施 |
| **D07–D10** | **NOT_RUN** | 待对应工作包验收 |
| **D11** | **PARTIAL (Hard Gates PASS)** | 固定三边界观测、100 并发多租户零串用、Observer 异常隔离、低基数指标标签、条数+字节双有界 Serilog 桥接、慢 Sink 降级丢弃计数、插件对象 `WeakReference` GC 卸载安全、JSON/引号/解构凭据全脱敏在 `RuntimeAndObservabilityTests.cs` + `AuditRegressionTests.cs` + `VerticalSliceAcceptanceTests.cs` **PASS**；同机 Release 性能挑战对照（≤5% CPU / ≤10% P99）待 **WP10** 基准工程实测 |

## 性能与可靠性门槛（F/W/P/R）

| 组别 | 状态 | 说明 |
|---|---|---|
| F01–F09 / W01–W18 / P01–P18 / R01–R18 | NOT_RUN | 尚未进入对应工作包与 WP10 基准/故障验收 |
