# Verification contract

**Frozen routine gate:** `cargo xtask verify`

1. `cargo fmt --all -- --check`
2. `cargo clippy --workspace --all-targets --profile ci -- -D warnings`
3. `cargo deny check` (skipped locally if `cargo-deny` is not installed; CI should install it)
4. `cargo check --workspace --profile ci`
5. `cargo test --workspace --profile ci`
6. `cargo test -p carton-repo-guards --profile ci`

Firecracker smoke tests require KVM and stay `#[ignore]` until a dedicated suite exists.