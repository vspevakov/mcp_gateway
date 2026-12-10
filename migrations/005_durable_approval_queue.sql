-- ALTER holds the table lock until the decision guard and the waiting index are ready.
ALTER TABLE mcp_approvals
    ADD COLUMN IF NOT EXISTS queued_at timestamptz,
    ADD COLUMN IF NOT EXISTS approval_selection jsonb;

-- Only the first queue candidate persisted the intermediate 'queued' status.
DO $upgrade$
BEGIN
    IF EXISTS (SELECT 1 FROM gateway_schema_migrations WHERE version = '005_approval_queue.sql')
       AND NOT EXISTS (SELECT 1 FROM gateway_schema_migrations WHERE version = '006_running_approval_queue.sql') THEN
        UPDATE mcp_approvals SET status = 'running' WHERE status = 'queued';

        -- A mixed 004/005 rollout may already have executed a second card for a waiting action.
        UPDATE mcp_approvals a SET status = 'failed', finished_at = clock_timestamp(),
            result = '{"error":"duplicate_approval_suppressed"}'
        WHERE a.status = 'running' AND a.queued_at IS NOT NULL AND a.started_at IS NULL
          AND EXISTS (
            SELECT 1 FROM mcp_approvals b
            WHERE b.id <> a.id AND b.owner = a.owner
              AND b.request->>'name' = a.request->>'name'
              AND b.request->'arguments' = a.request->'arguments'
              AND (b.status = 'unknown' OR (b.status = 'running' AND b.started_at IS NOT NULL)
                   OR (b.status = 'succeeded' AND b.finished_at >= a.created_at)
                   OR (b.status = 'running' AND b.started_at IS NULL
                       AND (b.queued_at, b.id) < (a.queued_at, a.id)))
          );
        DROP INDEX IF EXISTS mcp_approvals_queue;
        ALTER TABLE mcp_approvals ADD CONSTRAINT approval_legacy_visible CHECK (status <> 'queued');
    END IF;
END;
$upgrade$;

CREATE INDEX IF NOT EXISTS mcp_approvals_waiting ON mcp_approvals(queued_at, id)
    WHERE status = 'running' AND started_at IS NULL AND queued_at IS NOT NULL;

CREATE OR REPLACE FUNCTION guard_approval_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- The original queue writer may still accept a decision during a rolling update.
    IF OLD.status = 'pending' AND NEW.status = 'queued' THEN
        NEW.status := 'running';
    END IF;
    IF ROW(NEW.queued_at, NEW.approval_selection) IS DISTINCT FROM
       ROW(OLD.queued_at, OLD.approval_selection)
       AND NOT (OLD.status = 'pending' AND NEW.status = 'running'
                AND NEW.queued_at IS NOT NULL AND NEW.approval_selection IS NOT NULL
                AND NEW.started_at IS NULL) THEN
        RAISE EXCEPTION 'approval_decision_immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW IS NOT DISTINCT FROM OLD
       OR (OLD.status = 'pending' AND NEW.status IN ('running','expired','rejected'))
       OR (OLD.status = 'running' AND NEW.status = 'running' AND OLD.queued_at IS NOT NULL
           AND OLD.started_at IS NULL AND NEW.started_at IS NOT NULL
           AND ROW(NEW.result, NEW.finished_at) IS NOT DISTINCT FROM ROW(OLD.result, OLD.finished_at))
       OR (OLD.status = 'running' AND NEW.status IN ('unknown','succeeded','failed'))
       OR (OLD.status = 'unknown' AND NEW.status IN ('succeeded','failed'))
       OR (OLD.status = 'unknown' AND OLD.finished_at IS NULL
           AND NEW.status = 'unknown' AND NEW.finished_at IS NOT NULL) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid_approval_state_change' USING ERRCODE = '23514';
END;
$$;
