# WP00 · Locked NuGet Packages & License Compliance Audit

**Audit Date:** 2026-12-17  
**Target SDK:** `.NET 11.0.101` (`global.json`, `rollForward: latestPatch`, `allowPrerelease: false`)  
**Package Source:** `https://api.nuget.org/v3/index.json` (`NuGet.config` with explicit `packageSourceMapping`)  
**Central Lock File:** [`Directory.Packages.props`](../../Directory.Packages.props) (`ManagePackageVersionsCentrally=true`, `CentralPackageTransitivePinningEnabled=true`, `RestorePackagesWithLockFile=true`)  
**Normative Basis:** [`TECHNICAL-SPEC.md §2.5 & §3`](../architecture/TECHNICAL-SPEC.md), [`11-OBSERVABILITY.md`](../design/11-OBSERVABILITY.md), [`TECH-STACK-AUDIT.md`](TECH-STACK-AUDIT.md)

## 1. Compliance Summary

- **Total Locked Direct NuGet Packages:** 40 (all stable GA SemVer releases; zero prerelease `-*` or floating `*`/`[` versions). Four additional `Microsoft.Extensions.*` abstractions (`Logging.Abstractions`, `DependencyInjection.Abstractions`, `Options`, and `Hosting` under `Microsoft.AspNetCore.App`) were empirically verified as in-box in `.NET 11.0.1` (`Microsoft.NETCore.App.Ref/11.0.1/ref/net11.0`) via NuGet `NU1510` pruning and removed as redundant PackageReferences.
- **License Profile:** 100% permissive or dual-licensed with permissive Apache-2.0 option (`MIT`, `Apache-2.0`, `BSD-3-Clause`, `PostgreSQL`, `MS-PL OR Apache-2.0`, `Apache-2.0 OR MPL-2.0`). Zero GPL/LGPL/AGPL/SSPL packages in production or test dependencies.
- **Automated Enforcement:** [`ArchitectureDependencyTests.cs`](../../tests/Crawler.Tests.Unit/ArchitectureDependencyTests.cs) validates zero forbidden packages, zero prerelease/floating versions, zero inline `<PackageReference Version="...">` overrides, and strict per-project dependency boundaries.

## 2. Locked Package Inventory (40 Direct NuGet Packages + 4 .NET 11 In-Box)

### 2.1 Microsoft Extensions, ASP.NET Core & CLI

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Microsoft.Extensions.Http` | `11.0.1` | MIT | 2026-12-08T17:57:15.46Z | Microsoft | `net10.0,net11.0,.NETFramework4.6.2,.NETStandard2.0` | `Crawler.Transport.Http` | Official `IHttpClientFactory` / `SocketsHttpHandler` pooling integration (§3). (In-box under `Microsoft.AspNetCore.App` in `Crawler.Hosting`.) |
| `Microsoft.AspNetCore.OpenApi` | `11.0.1` | MIT | 2026-12-08T17:57:35.937Z | Microsoft | `net11.0` | `Crawler.Hosting` | Native .NET 11 OpenAPI document generation for Host REST API (§3, D09). |
| `Microsoft.AspNetCore.Mvc.Testing` | `11.0.1` | MIT | 2026-12-08T17:57:36.29Z | Microsoft | `net11.0` | `Crawler.Tests.Integration` | In-process `WebApplicationFactory` host integration testing (test-only). |
| `System.IO.Hashing` | `11.0.1` | MIT | 2026-12-08T17:56:54.64Z | Microsoft | `net10.0,net11.0,.NETFramework4.6.2,.NETStandard2.0` | `Crawler.Frontier` | Official `XxHash3` / `XxHash128` baseline for non-cryptographic routing/fingerprinting (§6.2.5). |
| `System.CommandLine` | `3.0.1` | MIT | 2026-12-08T17:56:56.19Z | Microsoft | `net10.0,.NETStandard2.0` | `Crawler.Host` | Official GA CLI parser for `Crawler.Host` roles and `crawler` subcommands (Design 05/§2.1). |
| `Microsoft.Extensions.{Logging,DependencyInjection}.Abstractions`, `Options`, `Hosting` | *In-Box (`11.0.1`)* | MIT | 2026-12-08 | Microsoft | `net11.0` | All `src/` & `adapters/` | Verified in-box in `Microsoft.NETCore.App.Ref 11.0.1` / `Microsoft.AspNetCore.App.Ref 11.0.1`; explicit `<PackageReference>` pruned by .NET 11 SDK (`NU1510`). |

### 2.2 Logging & Observability (Serilog Sole Official Provider + OpenTelemetry)

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Serilog` | `4.4.2` | Apache-2.0 | 2026-12-04T06:30:19.51Z | Serilog Contributors | `net10.0,.NETFramework4.6.2,.NETFramework4.7.1,net6.0,net8.0,net9.0,.NETStandard2.0` | `Crawler.Hosting` | Owner-mandated sole official structured logging provider; assembled in Hosting only (D11). |
| `Serilog.Extensions.Hosting` | `11.0.1` | Apache-2.0 | 2026-12-04T06:30:53.427Z | Microsoft,Serilog Contributors | `net10.0,net11.0,.NETFramework4.6.2,.NETStandard2.0,.NETStandard2.1` | `Crawler.Hosting` | Bridges `Microsoft.Extensions.Logging.ILogger` to Serilog in Hosting (D11). |
| `Serilog.Sinks.Console` | `6.1.2` | Apache-2.0 | 2026-12-04T06:31:42.16Z | Serilog Contributors | `net10.0,.NETFramework4.6.2,.NETFramework4.7.1,net6.0,net8.0,net9.0,.NETStandard2.0` | `Crawler.Hosting` | Structured console output sink for container/local deployments (D11). |
| `Serilog.Sinks.File` | `8.0.0` | Apache-2.0 | 2026-12-04T06:31:58.567Z | Serilog Contributors | `net10.0,.NETFramework4.6.2,.NETFramework4.7.1,net6.0,net8.0,net9.0,.NETStandard2.0` | `Crawler.Hosting` | Rolling file sink subject to D11 bounded size/retention verification. |
| `Serilog.Sinks.Async` | `2.2.0` | Apache-2.0 | 2026-12-04T06:31:34.447Z | Jezz Santos,Serilog Contributors | `net10.0,.NETFramework4.6.2,.NETFramework4.7.1,net6.0,net8.0,net9.0,.NETStandard2.0` | `Crawler.Hosting` | Bounded-count non-blocking sink (`blockWhenFull=false`, drop monitoring); byte caps enforced upstream per D11. |
| `OpenTelemetry` | `1.22.0` | Apache-2.0 | 2026-12-14T10:09:41.913Z | OpenTelemetry Authors | `net10.0,net11.0,.NETFramework4.6.2,.NETStandard2.0,.NETStandard2.1` | `Crawler.Hosting` | Standard `ActivitySource` / `Meter` telemetry SDK (§3, D11). |
| `OpenTelemetry.Extensions.Hosting` | `1.22.0` | Apache-2.0 | 2026-12-14T10:09:41.423Z | OpenTelemetry Authors | `net10.0,net11.0,.NETFramework4.6.2,.NETStandard2.0` | `Crawler.Hosting` | Host lifecycle integration for OpenTelemetry providers (§3, D11). |
| `OpenTelemetry.Exporter.OpenTelemetryProtocol` | `1.22.0` | Apache-2.0 | 2026-12-14T10:09:40.617Z | OpenTelemetry Authors | `net10.0,net11.0,.NETFramework4.6.2,.NETStandard2.0,.NETStandard2.1` | `Crawler.Hosting` | Stable GA OTLP exporter for traces/metrics/logs to OTel Collector / Prometheus / Grafana (§3, D11). |

### 2.3 Parsing & Scheduling

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `AngleSharp` | `1.11.1` | MIT | 2026-12-06T20:33:05.523Z | AngleSharp | `net10.0,.NETFramework4.6.2,.NETFramework4.7.2,net8.0,.NETStandard2.0` | `Crawler.Parsing` | Standards-compliant HTML5 DOM/selector baseline (§3); FastHtmlParser remains deferred candidate pending golden equivalence. |
| `CsvHelper` | `34.1.0` | MS-PL OR Apache-2.0 | 2026-11-19T02:24:46.673Z | Josh Close | `net10.0,.NETFramework4.7,net8.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Parsing` | Streaming CSV parser under Apache-2.0 dual-license option (§3). |
| `Cronos` | `0.13.0` | MIT | 2026-04-29T09:25:56.1Z | Andrey Dorokhov, Sergey Odinokov | `.NETFramework4.0,.NETFramework4.5,.NETStandard1.0,.NETStandard2.0,net6.0` | `Crawler.Scheduling` | Pure cron expression evaluation with timezone/DST support for custom Trigger Engine (§3; replaces Quartz/Hangfire). |

### 2.4 Persistence & Storage Adapters

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Npgsql` | `11.0.0` | PostgreSQL | 2026-11-20T14:30:36.977Z | Shay Rojansky,Nikita Kazmin,Brar Piening,Nino Floris,Yoh Deadfall,Austin Drenski,Emil Lenngren,Francisco Figueiredo Jr.,Kenji Uno | `net10.0` | `Crawler.Persistence.PostgreSql` | Authoritative PostgreSQL driver with binary COPY and batching; permissive PostgreSQL license (§3). |
| `Microsoft.Data.Sqlite` | `11.0.1` | MIT | 2026-12-08T17:57:30.813Z | Microsoft | `net10.0` | `Crawler.Persistence.Sqlite` | Official SQLite WAL single-node persistence adapter (§3). |
| `AWSSDK.S3` | `4.1.100` | Apache-2.0 | 2026-12-15T19:56:25.847Z | Amazon Web Services | *(multi-targeted lib; no dependencyGroups metadata reported)* | `Crawler.Storage.S3` | Official S3-compatible object store SDK for cloud S3 / SeaweedFS / capability-probed endpoints (§3). |

### 2.5 Coordination & Messaging Adapters

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `StackExchange.Redis` | `3.5.15` | MIT | 2026-12-16T16:18:32.333Z | Stack Exchange, Inc.,Marc Gravell,Nick Craver | `net10.0,.NETFramework4.6.1,.NETFramework4.7.2,net8.0,.NETStandard2.0` | `Crawler.Coordination.Redis` | Official RESP client shared for Redis/Garnet cache, wakeup, and optional quota testing (§3). |
| `RabbitMQ.Client` | `7.3.1` | Apache-2.0 OR MPL-2.0 | 2026-12-15T09:06:49.41Z | Broadcom | `net8.0,.NETStandard2.0` | `Crawler.Messaging.RabbitMq` | Official async AMQP client (Apache-2.0 option) for wakeups and transactional outbox events (§3). |
| `Confluent.Kafka` | `2.16.0` | Apache-2.0 | 2026-10-07T18:04:44.843Z | Confluent Inc.,Andreas Heider | `net10.0,.NETFramework4.6.2,net8.0,.NETStandard2.0` | `Crawler.Messaging.Kafka` | Official partitioned event stream and replay adapter (§3). |

### 2.6 Optional Transport Adapters

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Downloader` | `7.1.0` | MIT | 2026-11-14T14:32:00.737Z | Behzad Khosravifar | `net10.0,net11.0,net8.0,net9.0` | `Crawler.Transport.Downloader` | Required optional multipart download adapter isolated behind `Crawler.Abstractions` (§3, WP05). |
| `Microsoft.Playwright` | `1.66.0` | MIT | 2026-12-11T23:35:39.38Z | Microsoft | `.NETStandard2.0` | `Crawler.Transport.Playwright` | Required isolated browser transport adapter with explicit browser install and pool budgets (§3, WP05). |

### 2.7 gRPC & Protobuf Protocols

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Grpc.AspNetCore` | `2.85.0` | Apache-2.0 | 2026-10-29T04:21:21.347Z | The gRPC Authors | `net10.0,net8.0,net9.0` | `Crawler.Hosting` | Standard gRPC server for Host control and cluster APIs (§3). |
| `Grpc.Net.Client` | `2.85.0` | Apache-2.0 | 2026-10-29T04:21:48.523Z | The gRPC Authors | `net10.0,.NETFramework4.6.2,net8.0,net9.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Sdk`, `Crawler.Cluster` | Standard gRPC client for remote SDK and cluster batch RPC (§3). |
| `Google.Protobuf` | `3.37.0` | BSD-3-Clause | 2026-12-09T16:21:44.12Z | Google Inc. | `net8.0,.NETStandard2.0` | `Crawler.Sdk`, `Crawler.Cluster`, `Crawler.Hosting` | Binary wire serialization for gRPC/Protobuf contracts (§3). |
| `Grpc.Tools` | `2.86.0` | Apache-2.0 | 2026-11-30T12:58:37.737Z | The gRPC Authors | `.NETFramework4.5,.NETStandard2.0` | `Crawler.Cluster`, `Crawler.Hosting` (`PrivateAssets=all`) | Build-time `.proto` code generator; excluded from runtime outputs (§3). |

### 2.8 Roslyn Source Generator

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Microsoft.CodeAnalysis.CSharp` | `5.12.0` | MIT | 2026-11-13T21:52:03.82Z | Microsoft | `net10.0,.NETStandard2.0` | `Crawler.Generators` (`PrivateAssets=all`), `Crawler.Tests.Unit` | Roslyn incremental generator API aligned to `.NET SDK 11.0.101` compiler `5.12.0.0` (ADR-0001). |
| `Microsoft.CodeAnalysis.Analyzers` | `5.12.0` | MIT | 2026-11-13T21:51:56.177Z | Microsoft | *(analyzer-only package)* | `Crawler.Generators` (`PrivateAssets=all`) | Roslyn extended analyzer correctness rules (`EnforceExtendedAnalyzerRules=true`, ADR-0001). |

### 2.9 Testing & Benchmarking (Non-Production Only)

| Package | Locked Version | License | Published (UTC) | Authors | Reported TFMs | Consuming Project(s) | Compliance Rationale |
|---|---|---|---|---|---|---|---|
| `Microsoft.NET.Test.Sdk` | `18.13.0` | MIT | 2026-12-08T18:01:52.96Z | Microsoft | `.NETFramework4.6.2,net8.0` | All 4 `Crawler.Tests.*` | Official VSTest test host SDK (§3). |
| `xunit` | `2.9.3` | Apache-2.0 | 2025-01-08T17:32:14.713Z | jnewkirk,bradwilson | *(metapackage)* | All 4 `Crawler.Tests.*` | Standard unit, contract, integration, and fault test framework (§3). |
| `xunit.runner.visualstudio` | `3.1.5` | Apache-2.0 | 2025-09-27T23:39:53.19Z | jnewkirk,bradwilson | `.NETFramework4.7.2,net8.0` | All 4 `Crawler.Tests.*` (`PrivateAssets=all`) | Visual Studio / `dotnet test` adapter aligned with `xunit` 2.9.3 (v2 line). |
| `FsCheck.Xunit` | `3.6.0` | BSD-3-Clause | 2026-10-21T21:33:56.71Z | Kurt Schelfthout and contributors | `.NETFramework4.6.2,.NETStandard2.0` | `Crawler.Tests.Unit`, `Crawler.Tests.Fault` | Property-based and randomized state-machine testing (§3, §15.7). |
| `Testcontainers` | `4.17.0` | MIT | 2026-11-16T18:06:58.983Z | Andre Hofmeister and contributors | `net10.0,net8.0,net9.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Tests.Integration`, `Crawler.Tests.Fault` | Real container orchestration for integration & fault verification (§3). |
| `Testcontainers.PostgreSql` | `4.17.0` | MIT | 2026-11-16T18:06:58.17Z | Andre Hofmeister and contributors | `net10.0,net8.0,net9.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Tests.Integration`, `Crawler.Tests.Fault` | Real PostgreSQL container testing (no mock substitutes for durability/fencing). |
| `Testcontainers.Redis` | `4.17.0` | MIT | 2026-11-16T18:06:52.047Z | Andre Hofmeister and contributors | `net10.0,net8.0,net9.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Tests.Integration`, `Crawler.Tests.Fault` | Real Redis/Garnet container testing. |
| `Testcontainers.RabbitMq` | `4.17.0` | MIT | 2026-11-16T18:06:55.37Z | Andre Hofmeister and contributors | `net10.0,net8.0,net9.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Tests.Integration`, `Crawler.Tests.Fault` | Real RabbitMQ confirm/ack/fault testing. |
| `Testcontainers.Kafka` | `4.17.0` | MIT | 2026-11-16T18:07:26.68Z | Andre Hofmeister and contributors | `net10.0,net8.0,net9.0,.NETStandard2.0,.NETStandard2.1` | `Crawler.Tests.Integration`, `Crawler.Tests.Fault` | Real Kafka partition/replay/fault testing. |
| `BenchmarkDotNet` | `0.15.8` | MIT | 2025-11-30T02:54:27.83Z | .NET Foundation and contributors | `net6.0,net8.0,.NETStandard2.0` | `Crawler.Benchmarks.Micro`, `Crawler.Benchmarks.EndToEnd` | Statistical micro/component benchmarking with allocation and hardware counters (§3, §15.2). |

## 3. Excluded, Deferred & Forbidden Packages

| Package / Category | Disposition | Rationale |
|---|---|---|
| `OpenTelemetry.Exporter.Prometheus.AspNetCore` | **Excluded (WP00)** | Remains prerelease-only on NuGet (`-rc.*` / `-beta.*`), which violates [`TECHNICAL-SPEC.md §2.5`](../architecture/TECHNICAL-SPEC.md) ("不使用浮动版本、预览包"). Metrics are exported via stable GA `OpenTelemetry.Exporter.OpenTelemetryProtocol` `1.22.0` (OTLP -> OpenTelemetry Collector -> Prometheus/Grafana). May be reconsidered via ADR once a stable GA release ships. |
| `xunit.runner.visualstudio` `4.0.2` | **Not Selected** | Audited (`Apache-2.0`, published `2026-12-04T17:17:57.227Z`); locked `3.1.5` instead to maintain clean compatibility with `xunit` `2.9.3` (xUnit v2 line). |
| Experimental / Benchmark Candidates (`z3l.FastHtmlParser`, `Celerity`, `Faster.Map`, `CRoaring`, `FastFilter`, `Yitter.IdGenerator`, `Natasha`, `McMaster.NETCore.Plugins`, `FASTER`/`Tsavorite`, `RocksDB`, `ZLogger`, `ZeroLog`, `NLog`) | **Deferred (Isolated Evaluation Only)** | Per [`TECHNICAL-SPEC.md §3`](../architecture/TECHNICAL-SPEC.md), candidate libraries must not enter `Directory.Packages.props` or production projects until benchmarked in isolated evaluation against BCL baselines and approved via ADR. |
| Forbidden Packages (`Quartz`, `Hangfire`, `Newtonsoft.Json`, `HtmlAgilityPack`, `RestSharp`, `Furion`, `Volo.Abp`, `TickerQ`, `HttpRemote`) | **Banned (CI-Enforced)** | Explicitly banned by [`TECHNICAL-SPEC.md §3`](../architecture/TECHNICAL-SPEC.md) and automatically blocked by `ArchitectureDependencyTests.Packages_ContainNoForbiddenLibraries_AndUseCentralVersionManagement`. |

## 4. Verification Status

- NuGet catalog metadata verification (versions, licenses, publish timestamps, TFMs): **OBSERVED** (`nuget-audit.json`, 2026-12-17).
- `dotnet restore Crawler.Framework.slnx --locked-mode` (30/30 `packages.lock.json`), `dotnet build -c Release --no-restore` (0 warnings, 0 errors), and `dotnet test -c Release --no-build` (20/20 PASS) on `.NET SDK 11.0.101`: **PASS** (2026-12-18).
