ALTER TABLE nodes
    ADD COLUMN IF NOT EXISTS vcpu_reserved INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS mem_mb_reserved INT NOT NULL DEFAULT 0;

-- Rollback (manual):
-- ALTER TABLE nodes DROP COLUMN IF EXISTS vcpu_reserved;
-- ALTER TABLE nodes DROP COLUMN IF EXISTS mem_mb_reserved;