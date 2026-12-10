CREATE INDEX mcp_approvals_action ON mcp_approvals(owner, (request->>'name'), status);

CREATE FUNCTION guard_approval_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW IS NOT DISTINCT FROM OLD
       OR (OLD.status = 'pending' AND NEW.status IN ('running','expired','rejected'))
       OR (OLD.status = 'running' AND NEW.status IN ('unknown','succeeded','failed'))
       OR (OLD.status = 'unknown' AND NEW.status IN ('succeeded','failed'))
       OR (OLD.status = 'unknown' AND OLD.finished_at IS NULL
           AND NEW.status = 'unknown' AND NEW.finished_at IS NOT NULL) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid_approval_state_change' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER valid_approval_state BEFORE UPDATE ON mcp_approvals
FOR EACH ROW EXECUTE FUNCTION guard_approval_state();
ALTER TABLE mcp_approvals ENABLE ALWAYS TRIGGER valid_approval_state;
