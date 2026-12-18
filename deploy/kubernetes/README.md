# Kubernetes Deployment Manifests

Per [`TECHNICAL-SPEC.md §2.3`](../../docs/architecture/TECHNICAL-SPEC.md), the default Kubernetes packaging layout uses **Kustomize** (`base/` + environment `overlays/`).

Role deployments align with `Crawler.Host` roles (`api`, `coordinator`, `worker`, `all`) and horizontal scaling targets must be backed by measured capacity metrics rather than speculative autoscaling rules.

**Security Rule:** Never commit production secrets, private keys, or live kubeconfig credentials.
