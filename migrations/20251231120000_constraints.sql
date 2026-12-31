-- Rollback (manual): ALTER TABLE instances DROP CONSTRAINT IF EXISTS instances_status_check;
-- Rollback (manual): ALTER TABLE nodes DROP CONSTRAINT IF EXISTS nodes_capacity_check;

ALTER TABLE instances
    ADD CONSTRAINT instances_status_check CHECK (
        status IN ('pending', 'scheduling', 'starting', 'ready', 'failed', 'stopped')
    );

ALTER TABLE nodes
    ADD CONSTRAINT nodes_capacity_check CHECK (
        vcpu_free >= 0 AND mem_mb_free >= 0 AND instances_running >= 0
    );