CREATE TABLE artifacts (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    digest TEXT NOT NULL,
    replication_status TEXT NOT NULL,
    source JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE instances (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    node_id TEXT,
    status TEXT NOT NULL,
    live BOOLEAN NOT NULL DEFAULT FALSE,
    endpoints JSONB NOT NULL DEFAULT '[]'::jsonb,
    health JSONB,
    labels JSONB NOT NULL DEFAULT '{}'::jsonb,
    provider_job_id TEXT
);

CREATE INDEX idx_instances_tenant ON instances (tenant);
CREATE INDEX idx_instances_node_id ON instances (node_id);

CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    body JSONB NOT NULL
);

CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    body JSONB NOT NULL
);

CREATE TABLE events_outbox (
    id BIGSERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_events_outbox_created_at ON events_outbox (created_at);

CREATE TABLE nodes (
    host_id TEXT PRIMARY KEY,
    kvm BOOLEAN NOT NULL,
    vcpu_free INT NOT NULL,
    mem_mb_free INT NOT NULL,
    instances_running INT NOT NULL DEFAULT 0,
    schedulable BOOLEAN NOT NULL DEFAULT TRUE,
    last_seen TIMESTAMPTZ NOT NULL,
    token_hash TEXT
);

CREATE INDEX idx_nodes_schedulable ON nodes (schedulable);