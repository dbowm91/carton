# SynVoid integration

The **edge binder** (`carton-binder` + `carton-synvoid`) upserts agent-owned sites and triggers config reload. Carton publishes `endpoints[]` with `scope: internal`; SynVoid proxies when `[agent_deploy].upstream_allowlist` matches.

Agents must not receive SynVoid admin tokens; use Carton API or MCP only.