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
  Binder -->|SSE /v1/events| API
  API --> Outbox[events outbox]
```

## Lifecycle events (P1a)

`GET /v1/events` streams **SSE** (`text/event-stream`) with `Last-Event-ID` replay from the store-backed outbox (in-memory until P2d SQLite). Each frame carries:

| SSE `event:` | When emitted |
|--------------|--------------|
| `instance.ready` | Instance reaches `ready` (payload includes `endpoints`, `labels`) |
| `instance.deleted` | `DELETE /v1/instances/{id}` |
| `instance.live` | Binder `PATCH` sets `live: true` after SynVoid apply (P1b) |
| `binder.apply_failed` | Binder reports SynVoid/apply failure via `POST /v1/binder/apply-failed` |
| `run.endpoint` | Reserved for run endpoint publication |
| `session.expired` | Reserved for session idle/max teardown |

The JSON `data` field uses `carton-events::CartonEvent` (`type` tag + snake_case fields). Heartbeats are SSE comment lines every 15s.

**`live` attestation:** `GET /v1/instances/{id}` exposes `live` (default `false`). Only the binder credential (`server.binder_api_key_env`) may `PATCH /v1/instances/{id}` with `{ "live": true }`. Traffic must not be assumed until P1b binder succeeds.