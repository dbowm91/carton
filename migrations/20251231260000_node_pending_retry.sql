-- Retry metadata for durable node stop/delete commands.

ALTER TABLE node_pending_commands
    ADD COLUMN IF NOT EXISTS dispatch_failures INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMPTZ;