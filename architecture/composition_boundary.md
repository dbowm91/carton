# Composition boundary

| Layer | May import | Must not |
|-------|------------|----------|
| `carton-core`, `carton-wire`, `carton-config` | Pure types | Tokio, providers |
| `carton-controller-api` | Store, scheduler, provider registry | Firecracker, `libc` |
| `carton-provider-firecracker` | KVM probe, trait impl | Axum, SynVoid |
| `carton-synvoid` | HTTP client | Guest provisioning |
| `src/controller`, `src/node`, `src/binder` | Composition wiring | Business rules duplicated |

Guards in `tools/carton-repo-guards` enforce controller/Firecracker separation and SynVoid path ownership.