-- Approval identity, validity window and invocation are fixed at insertion.
CREATE FUNCTION guard_approval_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF ROW(NEW.id, NEW.owner, NEW.conversation_id, NEW.fingerprint,
               NEW.request::text, NEW.created_at, NEW.expires_at)
           IS NOT DISTINCT FROM
           ROW(OLD.id, OLD.owner, OLD.conversation_id, OLD.fingerprint,
               OLD.request::text, OLD.created_at, OLD.expires_at) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'approval_snapshot_immutable' USING ERRCODE = '23514';
END;
$$;

CREATE TRIGGER immutable_approval_row BEFORE UPDATE OR DELETE ON mcp_approvals
FOR EACH ROW EXECUTE FUNCTION guard_approval_snapshot();
CREATE TRIGGER immutable_approval_table BEFORE TRUNCATE ON mcp_approvals
FOR EACH STATEMENT EXECUTE FUNCTION guard_approval_snapshot();
ALTER TABLE mcp_approvals ENABLE ALWAYS TRIGGER immutable_approval_row;
ALTER TABLE mcp_approvals ENABLE ALWAYS TRIGGER immutable_approval_table;
