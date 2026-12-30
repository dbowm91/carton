# carton

**Carton** is a Linux-only Rust control plane for microVM origins: artifacts, instances, runs, and cloud-agent-style sessions. It integrates with [SynVoid](https://github.com/dbowm91/synvoid) as the edge (TLS/WAF/proxy) via an optional **edge binder**.

## Quick start

```bash
cargo build --profile ci
cargo xtask verify
cp config/controller.example.toml config/controller.toml
cp config/binder.example.toml config/binder.toml
CARTON_CONTROLLER_KEY=dev-key cargo run -- serve-controller --config-path ./config
```

Controller API is at `/v1/*` with bearer auth (`Authorization: Bearer $CARTON_CONTROLLER_KEY`). P1b adds `serve-binder`, which subscribes to `GET /v1/events` and drives SynVoid agent site apply before instances go `live`.

## Verification

```bash
cargo xtask verify
```

See `docs/testing/verification-contract.md` and `AGENTS.md`.

## Platform

Linux only. Firecracker integration requires `/dev/kvm` for live creates; CI and dev tests use the `process-local` provider (`dev-process` feature).