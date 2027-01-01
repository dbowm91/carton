-- Durable node stop/delete intents and starting markers survive controller restarts.

CREATE TABLE node_pending_commands (
    command_id TEXT PRIMARY KEY,
    host_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    intent TEXT NOT NULL CHECK (intent IN ('stop', 'delete')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX node_pending_commands_host_idx ON node_pending_commands (host_id);

CREATE TABLE instance_starting_markers (
    instance_id TEXT PRIMARY KEY,
    marked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);