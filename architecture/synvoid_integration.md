# SynVoid integration

The **edge binder** (`carton-binder` + `carton-synvoid` + `serve-binder`) subscribes to Carton `GET /v1/events` (SSE). On `instance.ready` it upserts an agent-owned SynVoid site and confirms the data plane before setting `live: true` on the instance (fail closed).

## Minimum SynVoid version

Carton P1b targets SynVoid **main at or after [PR #80](https://github.com/dbowm91/synvoid/pull/80)** (merged 2026-12-30): scoped agent site CRUD, in-process data-plane apply on mutations, and `POST /api/agent/apply`. Agent bearer tokens **cannot** call `POST /api/config/reload` (403).

## HTTP contract (binder → SynVoid)

| Step | Method | Path |
|------|--------|------|
| Upsert (create) | `POST` | `/api/agent/sites` — body `{ "domains", "default_upstream" }` |
| Upsert (update) | `PUT` | `/api/agent/sites/{site_id}` — body `{ "config": … }` |
| Explicit apply | `POST` | `/api/agent/apply` — when mutation `data_plane.applied` is false |
| Upstream probe | `POST` | `/api/agent/sites/{site_id}/check-upstream` — optional pre-`live` gate (`behavior.check_upstream_before_live`) |
| Delete on `instance.deleted` | `DELETE` | `/api/agent/sites/{site_id}` |

Site `POST`/`PUT` responses include `data_plane: { applied, router_epoch?, skipped_reason? }`. The binder does **not** call `/api/config/reload`.

## Carton labels → site

- `synvoid.site_id` (required): SynVoid site id; default sole vhost when domains omitted.
- `synvoid.domains` (optional): JSON array string of extra vhosts; `site_id` is prepended if missing.
- Primary **internal** endpoint URL from `instance.ready` becomes `default_upstream`. Optional pre-check against `http://127.0.0.1` and `http://10.42.` when `upstream_allowlist_check = true`.

## Carton API (binder → controller)

- SSE: tenant/controller API key (`carton.api_key_env`).
- `PATCH /v1/instances/{id}` `{ "live": true | false }`: binder API key (`carton.binder_api_key_env`).
- `POST /v1/binder/apply-failed` on SynVoid/apply errors → `binder.apply_failed` event; instance stays `ready` ∧ ¬`live`.

## Operator prerequisites

- SynVoid `[agent_deploy].enabled = true` and upstream allowlist including carton guest URLs.
- `synvoid --mint-agent-token carton-binder` → binder `CARTON_SYNVOID_AGENT_TOKEN`.
- HTTPS admin with a private CA: set `CARTON_SYNVOID_CA_CERT` to the PEM CA file; use an `admin_url` host that matches the server cert (e.g. `https://127.0.0.1:19441` with IP SAN, not bare `localhost` unless the cert includes it).
- Controller `binder_api_key_env` matches binder `carton.binder_api_key_env`.
- DNS/TLS on the operator SynVoid `main.toml` pointing public vhosts at the edge listener.

## Multi-POP / multi-worker SynVoid

Agent site mutations (`POST/PUT/DELETE /api/agent/sites`) apply to **local disk + the local data plane only**; SynVoid audit marks `propagation: not_applicable` (no automatic mesh replication of agent-created sites). For a small multi-VPS fleet, set `synvoid.admin_urls` to every POP admin API base and the binder upserts each POP before `live: true`. Partial POP failure rolls back earlier POPs and reports `binder.apply_failed`.

When one SynVoid process runs multiple unified workers on a node, optional `fleet.multi_worker_rehash = true` runs `fleet.fleet_rehash_argv` (no shell, cleared env, 60s timeout) after apply; failure leaves the instance not live.

See SynVoid [SMALL_VPS_MESH.md](https://github.com/dbowm91/synvoid/blob/main/docs/SMALL_VPS_MESH.md) (“do not rely on mesh to replicate application files”).

## Security

Agents must not receive SynVoid tokens; use Carton API or MCP only. Only `carton-synvoid` embeds `/api/agent/*` paths (repo guard).