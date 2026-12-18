# Docker Compose Deployment Profiles

Per [`TECHNICAL-SPEC.md §2.3`](../../docs/architecture/TECHNICAL-SPEC.md), this directory hosts reproducible local and integration compose stacks:

- `local`: Minimal single-node host + SQLite/Local storage profile.
- `central`: Central PostgreSQL + Host (`all` role) profile.
- `cluster`: Multi-worker cluster + PostgreSQL + optional Redis/Garnet, RabbitMQ/Kafka, S3-compatible storage.
- `observability`: OpenTelemetry Collector + Prometheus + Grafana stack wired to OTLP (`OpenTelemetry.Exporter.OpenTelemetryProtocol`).

**Security Rule:** Never commit real credentials, tokens, certificates, or `.env` files to this directory. Use placeholder template files only.
