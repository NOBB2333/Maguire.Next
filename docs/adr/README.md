# Architecture Decision Records (ADR)

Per [`TECHNICAL-SPEC.md §0 & §16`](../architecture/TECHNICAL-SPEC.md), any change to the following requires a recorded ADR and explicit project owner approval before implementation:

1. Public SDK or external API protocols (`Crawler.Abstractions`, `Crawler.Sdk`, REST/gRPC/SSE contracts).
2. Durable storage or binary segment formats (PostgreSQL/SQLite schemas, L3 segment/manifest wire formats).
3. Solution/project boundaries (the fixed 30 Framework projects and §2.2 dependency whitelist).
4. Approved technology stack or package whitelist (`Directory.Packages.props`, promotion of experimental candidates).
5. Hard correctness, reliability, security, or acceptance thresholds (`F/W/P/R/D`).

## Naming Convention

`ADR-NNNN-short-kebab-title.md` (e.g., `ADR-0001-plugin-loader-selection.md`).

Each ADR must record: **Context & Problem**, **Baseline**, **Candidates & Code Evidence**, **Test Configuration & Raw Results**, **Counter-examples / Risks**, **Decision**, and **Rollback / Replacement Criteria**.
