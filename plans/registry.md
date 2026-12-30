# Milestone registry

| Phase | Status | Notes |
|-------|--------|-------|
| P0 | scaffold landed (PR) | Controller API stubs, node agent, binder skeleton, providers, CLI, MCP stub, xtask verify |
| P1a | landed (PR #2) | SSE `/v1/events`, store outbox, lifecycle events, binder-scoped `live` PATCH |
| P1b | in progress | `serve-binder` SSE loop, SynVoid agent apply path (PR #80), fail-closed `live`, wiremock test |
| P2 | planned | Warm pools, sessions |