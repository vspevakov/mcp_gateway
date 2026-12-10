ALTER TABLE mcp_approvals
    ADD COLUMN queued_at timestamptz,
    ADD COLUMN approval_selection jsonb,
    DROP CONSTRAINT mcp_approvals_status_check,
    ADD CHECK (status IN ('pending','queued','running','succeeded','failed','unknown','rejected','expired')),
    ADD CHECK (status <> 'queued' OR (queued_at IS NOT NULL AND approval_selection IS NOT NULL));

CREATE INDEX mcp_approvals_queue ON mcp_approvals(queued_at, id) WHERE status = 'queued';

CREATE OR REPLACE FUNCTION guard_approval_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.queued_at, NEW.approval_selection) IS DISTINCT FROM
       ROW(OLD.queued_at, OLD.approval_selection)
       AND NOT (OLD.status = 'pending' AND NEW.status = 'queued') THEN
        RAISE EXCEPTION 'approval_decision_immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW IS NOT DISTINCT FROM OLD
       OR (OLD.status = 'pending' AND NEW.status IN ('queued','running','expired','rejected'))
       OR (OLD.status = 'queued' AND NEW.status = 'running')
       OR (OLD.status = 'running' AND NEW.status IN ('unknown','succeeded','failed'))
       OR (OLD.status = 'unknown' AND NEW.status IN ('succeeded','failed'))
       OR (OLD.status = 'unknown' AND OLD.finished_at IS NULL
           AND NEW.status = 'unknown' AND NEW.finished_at IS NOT NULL) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid_approval_state_change' USING ERRCODE = '23514';
END;
$$;
