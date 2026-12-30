# AGENTS.md

Carton is a **Linux-only**, **Rust-only** microVM origin control plane (OCP). It packages workload isolation and lifecycle; SynVoid remains the public edge.

## Verification

Authority: `docs/testing/verification-contract.md`.

```bash
cargo xtask verify
```

Runs: `fmt` → `clippy -D warnings` (profile `ci`) → `cargo deny check` (when installed) → `cargo check --workspace` → workspace tests → `carton-repo-guards`.

## Entry point

`src/main.rs` dispatches through `src/commands/{plan,execute,runtime_launch}.rs` (plan → execute → launch).

## Composition

- **Controller API** (`carton-controller-api`): Axum routes only; no Firecracker imports (guard-enforced).
- **Providers** (`carton-provider` trait): `local-firecracker` and `process-local` (`dev-process` feature).
- **SynVoid client** (`carton-synvoid`): the only crate that may embed `/api/agent/*` paths.
- **Binder** (`carton-binder`): SSE-driven SynVoid agent site upsert + scoped apply (no `/api/config/reload`).

## Configuration

`--config-path` is a **directory** containing `controller.toml`, `node.toml`, or `binder.toml`. Use `--configtest` to validate.

## Documentation map

Start at `architecture/overview.md`. Operator docs live under `docs/`. Milestones: `plans/registry.md`.

## Gotchas

- Do not claim Firecracker works without `/dev/kvm`.
- `process-local` is dev-only; requires `policy.allow_process_local = true` and `dev-process` feature.
- Agents use Carton API/MCP; SynVoid tokens belong in the binder only.