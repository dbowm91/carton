# Provider plugins

The `carton_provider::Provider` trait defines:

- `validate` / `plan_create`
- async `create`, `status`, `delete`, `endpoints`

| Type | Crate | Notes |
|------|-------|--------|
| `local-firecracker` | `carton-provider-firecracker` | Refuses create without KVM |
| `process-local` | `carton-provider-process` | Dev-only (`dev-process` feature) |