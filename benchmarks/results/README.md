# Benchmark Results Layout

Per [`TECHNICAL-SPEC.md §2.3 & §15.8`](../../docs/architecture/TECHNICAL-SPEC.md), benchmark artifacts are stored under:

```text
benchmarks/results/{commit}/{machine}/{scenario}/
```

Each run directory records raw JSON/CSV measurements, exact command line, hardware/OS/runtime metadata, workload fixture hashes, and failure logs. Large binary dumps (`raw/*.bin`, `raw/*.seg`) are excluded by `.gitignore`.
