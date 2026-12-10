from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import psycopg
import pytest

from gateway_common.database import close_pool
from mcp_gateway import access_repository as access
from mcp_gateway.upstream import GatewayError


def test_default_deny_grant_revoke_and_isolation(pg_database):
    assert not access.has_access("alice", "jira")
    assert access.list_allowed_mcp("alice") == []
    assert access.list_allowed_users("jira") == []
    assert access.grant_access("alice", "jira", "admin")
    assert access.has_access("alice", "jira")
    assert not access.has_access("bob", "jira")
    assert not access.has_access("alice", "gitlab")
    access.grant_access("bob", "jira", "admin")
    access.grant_access("alice", "gitlab", "admin")
    assert access.list_allowed_mcp("alice") == ["gitlab", "jira"]
    assert access.list_allowed_users("jira") == ["alice", "bob"]
    assert access.revoke_access("alice", "jira")
    assert not access.has_access("alice", "jira")
    assert not access.revoke_access("alice", "jira")
    assert access.has_access("bob", "jira")
    assert access.has_access("alice", "gitlab")
    close_pool()
    assert access.list_allowed_mcp("alice") == ["gitlab"]


def test_repeat_grant_preserves_author_and_time(pg_database):
    access.grant_access("alice", "jira", "first-admin")
    with psycopg.connect(pg_database) as db:
        before = db.execute("SELECT granted_by, granted_at FROM mcp_access").fetchone()
    assert not access.grant_access("alice", "jira", "second-admin")
    access.replace_allowed_users("jira", ["alice", "alice", "bob"], "second-admin")
    with psycopg.connect(pg_database) as db:
        assert (
            db.execute(
                "SELECT granted_by, granted_at FROM mcp_access WHERE user_id='alice'"
            ).fetchone()
            == before
        )
        assert (
            db.execute("SELECT granted_by FROM mcp_access WHERE user_id='bob'").fetchone()[0]
            == "second-admin"
        )
    assert access.list_allowed_users("jira") == ["alice", "bob"]


def test_replace_and_revoke_all_preserve_other_servers(pg_database):
    access.replace_allowed_users("jira", ["alice", "bob"], "admin")
    access.grant_access("alice", "gitlab", "admin")
    access.replace_allowed_users("jira", ["bob", "carol"], "admin")
    assert access.list_allowed_users("jira") == ["bob", "carol"]
    assert not access.has_access("alice", "jira")
    access.replace_allowed_users("jira", [], "admin")
    assert access.list_allowed_users("jira") == []
    assert access.has_access("alice", "gitlab")


def test_replace_database_failure_rolls_back_deletions(pg_database):
    access.grant_access("alice", "jira", "admin")
    # Вызываем ошибку вставки после того, как замена назначений удалила доступ Alice.
    with psycopg.connect(pg_database) as db:
        db.execute("ALTER TABLE mcp_access ADD CONSTRAINT test_reject_bob CHECK (user_id <> 'bob')")
    with pytest.raises(GatewayError, match="^connection_store_unavailable$"):
        access.replace_allowed_users("jira", ["bob"], "admin")
    assert access.list_allowed_users("jira") == ["alice"]


def test_concurrent_replacements_do_not_merge_lists(pg_database):
    barrier = Barrier(2)

    def replace(users):
        barrier.wait(timeout=5)
        access.replace_allowed_users("jira", users, "admin")

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(replace, [["alice", "bob"], ["carol", "dave"]]))
    assert access.list_allowed_users("jira") in (["alice", "bob"], ["carol", "dave"])


def test_concurrent_duplicate_grants(pg_database):
    with ThreadPoolExecutor(max_workers=8) as executor:
        inserted = list(
            executor.map(lambda _: access.grant_access("alice", "jira", "admin"), range(16))
        )
    assert sum(inserted) == 1
    assert access.list_allowed_users("jira") == ["alice"]


def test_identifiers_are_sql_parameters(pg_database):
    user = "alice'; DELETE FROM mcp_access; --"
    access.grant_access("bob", "jira", "admin")
    access.grant_access(user, "jira", "admin")
    assert access.has_access(user, "jira")
    assert access.has_access("bob", "jira")
    access.revoke_access(user, "jira")
    assert access.list_allowed_users("jira") == ["bob"]


def test_invalid_replacement_does_not_change_grants(pg_database):
    access.grant_access("alice", "jira", "admin")
    for users in (["bob", ""], [" "], [None], "bob"):
        with pytest.raises((ValueError, TypeError)):
            access.replace_allowed_users("jira", users, "admin")
    assert access.list_allowed_users("jira") == ["alice"]
    with pytest.raises(ValueError):
        access.grant_access("bob", "jira", "")
    assert not access.has_access("bob", "jira")


def test_database_failure_does_not_return_permission(pg_empty):
    with pytest.raises(GatewayError, match="^connection_store_unavailable$"):
        access.has_access("alice", "jira")
    with pytest.raises(GatewayError, match="^connection_store_unavailable$"):
        access.list_allowed_mcp("alice")
