-- Per-instance capacity reservation (not user labels); survives status updates.
ALTER TABLE instances
    ADD COLUMN IF NOT EXISTS reserved_vcpu INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS reserved_mem_mb INT NOT NULL DEFAULT 0;

-- Rollback (manual):
-- ALTER TABLE instances DROP COLUMN IF EXISTS reserved_vcpu;
-- ALTER TABLE instances DROP COLUMN IF EXISTS reserved_mem_mb;