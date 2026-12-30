# Milestone registry

| Phase | Status | Notes |
|-------|--------|-------|
| P0 | scaffold landed (PR) | Controller API stubs, node agent, binder skeleton, providers, CLI, MCP stub, xtask verify |
| P1a | landed (PR #2) | SSE `/v1/events`, store outbox, lifecycle events, binder-scoped `live` PATCH |
| P1b | landed (PR #3 + follow-ups) | `serve-binder` SSE loop, SynVoid agent apply, fail-closed `live`, multi-POP `admin_urls`, hardened delete/reconnect/rollback |
| P2 | planned | Warm pools, sessions |