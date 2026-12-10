"""Run after quiescing all Gateway replicas and before replacing the catalog."""

from gateway_common.database import connection


def check_quiescent():
    with connection() as conn:
        busy = conn.execute(
            "SELECT EXISTS(SELECT 1 FROM mcp_approvals WHERE status IN ('queued','running') "
            "OR (status='pending' AND expires_at>now()))"
        ).fetchone()[0]
    if busy:
        raise RuntimeError("Catalog switch blocked by pending, queued or running approvals")


if __name__ == "__main__":
    check_quiescent()
