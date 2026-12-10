CREATE TABLE mcp_approvals (
    id uuid PRIMARY KEY,
    owner text NOT NULL,
    conversation_id text NOT NULL,
    fingerprint text NOT NULL,
    request jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','running','succeeded','failed','unknown','rejected','expired')),
    result jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL DEFAULT now() + interval '15 minutes',
    started_at timestamptz,
    finished_at timestamptz
);
CREATE UNIQUE INDEX mcp_approvals_pending ON mcp_approvals(owner, conversation_id, fingerprint) WHERE status = 'pending';
CREATE INDEX mcp_approvals_conversation ON mcp_approvals(owner, conversation_id, created_at);
