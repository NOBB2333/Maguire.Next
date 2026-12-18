# ADR-0001: Roslyn Source Generator TFM (`netstandard2.0`) and Compiler Version Alignment (`5.12.0`)

- **Status:** Accepted (Pending Owner Ratification; mandated by `TECHNICAL-SPEC.md §2.5` empirical SDK rule)
- **Date:** 2026-12-18
- **Author:** Lead Architect / Review Inspector
- **Related Spec:** `TECHNICAL-SPEC.md §2.5`, `WP00`, `WP01`, `D01`

## Context & Observed Evidence

`TECHNICAL-SPEC.md §2.5` mandates:
> "Generators 也只服务当前 .NET 11 编译器，不做历史兼容。若 Roslyn 分析器加载要求特定 TFM，先用 SDK 实测并提交 ADR，不静默修改；不承诺旧编译器支持。"

During WP01 pre-implementation empirical probing with a minimal `[Generator(LanguageNames.CSharp)]` `IIncrementalGenerator` on `.NET SDK 11.0.101` (Commit `d203efbcc9`), two hard Roslyn compiler diagnostics were directly observed (`O`):

1. **`RS1041` (Roslyn Analyzer TFM Restriction):**
   - Command: `dotnet build src/Crawler.Sdk/Crawler.Sdk.csproj -c Release --no-restore -v normal`
   - Verbatim error:
     `error RS1041: 不应在具有目标框架“.NET 11.0”的程序集中实现此编译器扩展。引用其他目标框架将导致编译器的行为不可预测。`
   - Root cause: Roslyn's `EnforceExtendedAnalyzerRules` and compiler host contract require Roslyn analyzers and incremental source generators to compile against `netstandard2.0`.

2. **`CS9057` (Roslyn Compiler Host Version Mismatch):**
   - Command: `dotnet build src/Crawler.Sdk/Crawler.Sdk.csproj -c Release --no-restore -p:NoWarn=RS1041 -p:EmitCompilerGeneratedFiles=true -v minimal`
   - Verbatim error:
     `CSC : error CS9057: 无法使用分析器程序集“...\Crawler.Generators.dll”，因为它引用的编译器版本“5.13.0.0”比当前正在运行的版本“5.12.0.0”更新。`
   - Observed SDK host assembly in `%LOCALAPPDATA%\Microsoft\dotnet\sdk\11.0.101\Roslyn\bincore\Microsoft.CodeAnalysis.CSharp.dll`: AssemblyVersion `5.12.0.0` (FileVersion `5.1200.26.57004`).
   - Verified official NuGet packages matching SDK `11.0.101`:
     - `Microsoft.CodeAnalysis.CSharp` `5.12.0` (`MIT`, Microsoft, published `2026-11-13T21:52:03.82Z`)
     - `Microsoft.CodeAnalysis.Analyzers` `5.12.0` (`MIT`, Microsoft, published `2026-11-13T21:51:56.177Z`)

## Alternatives Considered

1. **Keep `net11.0` + suppress `RS1041` and keep `5.13.0`:** Rejected — `CS9057` is a hard compiler load failure (`csc` refuses to load the generator), and suppressing `RS1041` causes unpredictable analyzer host loading across MSBuild/IDE processes.
2. **Switch all projects to multi-targeting:** Rejected — violates `TECHNICAL-SPEC.md §2.5` (`.NET 11-only`).
3. **Allow `netstandard2.0` solely on compile-time `Crawler.Generators` + align `Microsoft.CodeAnalysis.*` to `5.12.0` (Chosen):** Satisfies `.NET SDK 11.0.101`'s exact Roslyn host (`5.12.0.0`), keeps ALL 29 runtime/adapter/host/test/benchmark/sample projects strictly `net11.0` only, keeps `LangVersion=15.0` everywhere, and remains a zero-runtime-dependency compile-time analyzer (`ReferenceOutputAssembly="false"`).

## Decision

1. **`src/Crawler.Generators/Crawler.Generators.csproj` ONLY** sets:
   - `<TargetFramework>netstandard2.0</TargetFramework>`
   - `<AllowGeneratorTfmOverride>true</AllowGeneratorTfmOverride>` (activating the explicit escape hatch in `Directory.Build.targets`)
   - `<LangVersion>15.0</LangVersion>` inherited from `Directory.Build.props` (serving only the `.NET 11` compiler; no legacy compiler compatibility promise).
2. **`Directory.Packages.props`** pins `Microsoft.CodeAnalysis.CSharp` and `Microsoft.CodeAnalysis.Analyzers` to `5.12.0` to match `.NET SDK 11.0.101`'s embedded Roslyn `5.12.0.0`.
3. **`ArchitectureDependencyTests.AllProjects_TargetNet11Only_AndEnforceHardBuildConstraints`** strictly enforces `net11.0` on all 29 other projects and explicitly verifies `Crawler.Generators` is the sole `netstandard2.0` Roslyn component with `AllowGeneratorTfmOverride=true`.
4. **Test project wiring for WP01 verification (no extra `.csproj`):**
   - `tests/Crawler.Tests.Unit` references `Crawler.Generators` + `Microsoft.CodeAnalysis.CSharp` (`5.12.0`) to test generator compilation and diagnostics via `CSharpGeneratorDriver`.
   - `tests/Crawler.Tests.Contract` references `Crawler.Generators` (`OutputItemType="Analyzer" ReferenceOutputAssembly="false"`) to verify real end-to-end compile-time Spider registration in D01 contract tests.

## Consequences & Rollback

- **Positive:** Incremental source generation executes cleanly in `dotnet build` and IDE hosts on `.NET SDK 11.0.101` with `EnforceExtendedAnalyzerRules=true` and `TreatWarningsAsErrors=true`.
- **Constraint:** When upgrading `.NET 11.0.x` SDK patches in `global.json`, align `Microsoft.CodeAnalysis.*` to `<=` the SDK's embedded Roslyn version.
- **Rollback:** If a future `.NET` SDK natively supports `net11.0` compiler extensions without `RS1041`, revert `AllowGeneratorTfmOverride` via a superseding ADR.
