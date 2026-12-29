# Carton architecture overview

Carton implements the Origin Control Plane described in the product architecture sketch. Start here for module boundaries.

| Doc | Topic |
|-----|--------|
| [composition_boundary.md](./composition_boundary.md) | Crate import rules |
| [provider_plugin.md](./provider_plugin.md) | `Provider` lifecycle |
| [synvoid_integration.md](./synvoid_integration.md) | Edge binder contract |
| [verification_contract.md](./verification_contract.md) | CI / xtask shape |

```mermaid
flowchart LR
  CLI[carton CLI] --> API[Controller API]
  MCP[carton-mcp] --> API
  API --> Store[(Store)]
  API --> Scheduler
  API --> Providers
  Providers --> Node[Node agent]
  Binder --> Synvoid[SynVoid agent API]
  API --> Binder
```