-- Non-negative placement reservation columns (rollback: drop constraints by name).
ALTER TABLE nodes
    DROP CONSTRAINT IF EXISTS nodes_reserved_nonneg_chk;

ALTER TABLE nodes
    ADD CONSTRAINT nodes_reserved_nonneg_chk
    CHECK (vcpu_reserved >= 0 AND mem_mb_reserved >= 0);

ALTER TABLE instances
    DROP CONSTRAINT IF EXISTS instances_reserved_nonneg_chk;

ALTER TABLE instances
    ADD CONSTRAINT instances_reserved_nonneg_chk
    CHECK (reserved_vcpu >= 0 AND reserved_mem_mb >= 0);

-- Rollback (manual):
-- ALTER TABLE nodes DROP CONSTRAINT IF EXISTS nodes_reserved_nonneg_chk;
-- ALTER TABLE instances DROP CONSTRAINT IF EXISTS instances_reserved_nonneg_chk;