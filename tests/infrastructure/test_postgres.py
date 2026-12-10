import json
import shutil
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from cryptography.fernet import Fernet, InvalidToken

from gateway_common.database import close_pool, connection, get_pool
from mcp_gateway.connections import ConnectionStore
from mcp_gateway.import_sqlite import import_connections
from mcp_gateway.migrate import DEFAULT_DIRECTORY, MigrationError, migrate
from mcp_gateway.upstream import GatewayError


def test_schema_indexes_repeat_and_concurrent_migrations(pg_empty):
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(migrate, [pg_empty, pg_empty]))
    assert sorted(map(len, results)) == [0, 5]
    assert migrate(pg_empty) == []
    with psycopg.connect(pg_empty) as db:
        indexes = dict(
            db.execute(
                "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='public'"
            ).fetchall()
        )
        assert "(user_id, mcp_id)" in indexes["mcp_access_pkey"]
        assert "(mcp_id, user_id)" in indexes["mcp_access_by_server"]
        assert "(owner, target)" in indexes["connections_pkey"]
        assert "(user_id, skill_id)" in indexes["skill_access_pkey"]
        assert "(skill_id, user_id)" in indexes["skill_access_by_skill"]
        db.execute(
            "INSERT INTO mcp_access(user_id,mcp_id,granted_by) VALUES ('alice','jira','admin')"
        )
        assert (
            db.execute("SELECT mcp_id FROM mcp_access WHERE user_id=%s", ("bob",)).fetchall() == []
        )
        with pytest.raises(psycopg.errors.UniqueViolation), db.transaction():
            db.execute(
                "INSERT INTO mcp_access(user_id,mcp_id,granted_by) VALUES ('alice','jira','admin')"
            )
        with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
            db.execute(
                "INSERT INTO mcp_access(user_id,mcp_id,granted_by) VALUES ('','jira','admin')"
            )


def test_changed_migration_rejected(pg_database, tmp_path):
    directory = tmp_path / "migrations"
    shutil.copytree(DEFAULT_DIRECTORY, directory)
    file = directory / "001_initial_schema.sql"
    file.write_text(file.read_text() + "\n-- изменено\n")
    with pytest.raises(MigrationError, match="applied_migration_changed"):
        migrate(pg_database, directory)


@pytest.mark.parametrize(
    ("name", "checksum", "error"),
    [
        ("005_approval_queue.sql", "unexpected", "applied_migration_changed"),
        (
            "006_running_approval_queue.sql",
            "7f0f34ceb81de34b7b9b014b22260b5fa6076da82f183751d0fbc271c07797aa",
            "migration_history_mismatch",
        ),
    ],
)
def test_invalid_retired_queue_history_rejected(pg_database, name, checksum, error):
    with psycopg.connect(pg_database) as conn:
        conn.execute(
            "INSERT INTO gateway_schema_migrations(version, checksum) VALUES (%s, %s)",
            (name, checksum),
        )
    with pytest.raises(MigrationError, match=error):
        migrate(pg_database)


def test_failed_migration_rolls_back_schema_and_history(pg_empty, tmp_path):
    directory = tmp_path / "migrations"
    shutil.copytree(DEFAULT_DIRECTORY, directory)
    (directory / "006_broken.sql").write_text(
        "CREATE TABLE partial_table(id INT); SELECT missing_column;"
    )
    with pytest.raises(psycopg.Error):
        migrate(pg_empty, directory)
    with psycopg.connect(pg_empty) as db:
        assert (
            db.execute("SELECT tablename FROM pg_tables WHERE schemaname='public'").fetchall() == []
        )
    (directory / "006_broken.sql").unlink()
    assert len(migrate(pg_empty, directory)) == 5


def test_queue_migration_preserves_existing_approval_ledger(pg_empty, tmp_path):
    directory = tmp_path / "previous_migrations"
    shutil.copytree(DEFAULT_DIRECTORY, directory, ignore=shutil.ignore_patterns("005_*"))
    migrate(pg_empty, directory)
    pending, finished = uuid4(), uuid4()
    with psycopg.connect(pg_empty) as db:
        db.execute(
            "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request,status,result) "
            "VALUES (%s,'alice','chat','next','{}','pending',NULL), "
            "(%s,'alice','chat','previous','{}','succeeded','{\"key\":\"TEST-1\"}')",
            (pending, finished),
        )
    assert migrate(pg_empty) == ["005_durable_approval_queue.sql"]
    with psycopg.connect(pg_empty) as db:
        assert db.execute(
            "SELECT id,status,result,queued_at FROM mcp_approvals ORDER BY fingerprint"
        ).fetchall() == [
            (pending, "pending", None, None),
            (finished, "succeeded", {"key": "TEST-1"}, None),
        ]


def test_upgrade_adopts_waiting_decisions_and_suppresses_previously_executed_duplicate(
    pg_empty, tmp_path
):
    from mcp_gateway.approvals import queued_operations

    directory = tmp_path / "v005"
    shutil.copytree(DEFAULT_DIRECTORY, directory, ignore=shutil.ignore_patterns("005_*"))
    shutil.copyfile(
        Path(__file__).parents[1] / "fixtures" / "legacy_approval_queue.sql",
        directory / "005_approval_queue.sql",
    )
    migrate(pg_empty, directory)
    with psycopg.connect(pg_empty) as conn:

        def enqueue_v005(summary):
            operation = uuid4()
            conn.execute(
                "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request) "
                "VALUES (%s,'alice','chat',%s,%s::jsonb)",
                (
                    operation,
                    summary,
                    json.dumps({"name": "jira__create", "arguments": {"summary": summary}}),
                ),
            )
            conn.execute(
                "UPDATE mcp_approvals SET status='queued',queued_at=now(),approval_selection='{}' "
                "WHERE id=%s",
                (operation,),
            )
            return operation

        waiting = enqueue_v005("waiting")
        duplicate = enqueue_v005("already done")
        conn.execute(
            "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request,status,finished_at) "
            "SELECT gen_random_uuid(),owner,'legacy',fingerprint,request,'succeeded',clock_timestamp() "
            "FROM mcp_approvals WHERE id=%s",
            (duplicate,),
        )
        conn.commit()
        history_before = conn.execute(
            "SELECT * FROM gateway_schema_migrations ORDER BY version"
        ).fetchall()
        assert migrate(pg_empty) == ["005_durable_approval_queue.sql"]
        assert migrate(pg_empty) == []
        assert (
            conn.execute(
                "SELECT * FROM gateway_schema_migrations WHERE version <> '005_durable_approval_queue.sql' "
                "ORDER BY version"
            ).fetchall()
            == history_before
        )
        subsequent = enqueue_v005("submitted during rollout")
        conn.commit()
        assert queued_operations([], 10) == [(str(waiting), "jira"), (str(subsequent), "jira")]
        assert conn.execute(
            "SELECT status, result->>'error' FROM mcp_approvals WHERE id=%s", (duplicate,)
        ).fetchone() == ("failed", "duplicate_approval_suppressed")


def test_import_preserves_ciphertext_repeat_and_conflict(pg_database, tmp_path):
    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    cipher = Fernet(key.read_bytes())
    source = tmp_path / "source.sqlite"
    value = cipher.encrypt(
        json.dumps({"owner": "alice", "target": "jira", "token": "private-token"}).encode()
    )
    with sqlite3.connect(source) as db:
        db.execute(
            "CREATE TABLE connections(owner TEXT, target TEXT, value BLOB, PRIMARY KEY(owner,target))"
        )
        db.execute("INSERT INTO connections VALUES (?,?,?)", ("alice", "jira", value))
    assert import_connections(source, key, pg_database) == 1
    assert import_connections(source, key, pg_database) == 1
    store = ConnectionStore(key)
    assert store.get("alice", "jira") == "private-token"
    with store.db() as db:
        assert db.execute("SELECT value FROM connections").fetchone()[0] == value
    store.put("alice", "jira", "newer-token")
    with pytest.raises(ValueError, match="destination_conflict"):
        import_connections(source, key, pg_database)
    assert store.get("alice", "jira") == "newer-token"
    wrong_key = tmp_path / "wrong-key"
    wrong_key.write_bytes(Fernet.generate_key())
    with pytest.raises(InvalidToken):
        import_connections(source, wrong_key, pg_database)


def test_import_validation_is_atomic(pg_database, tmp_path):
    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    cipher = Fernet(key.read_bytes())
    source = tmp_path / "source.sqlite"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE connections(owner TEXT, target TEXT, value BLOB)")
        db.execute(
            "INSERT INTO connections VALUES (?,?,?)",
            (
                "alice",
                "jira",
                cipher.encrypt(
                    json.dumps({"owner": "alice", "target": "jira", "token": "a"}).encode()
                ),
            ),
        )
        db.execute("INSERT INTO connections VALUES (?,?,?)", ("bob", "jira", b"broken"))
    with pytest.raises(InvalidToken):
        import_connections(source, key, pg_database)
    with psycopg.connect(pg_database) as db:
        assert db.execute("SELECT count(*) FROM connections").fetchone()[0] == 0


def test_pool_reuse_concurrent_users_and_restart(pg_database, tmp_path):
    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    store = ConnectionStore(key)
    pool = get_pool()

    def use(i):
        owner = f"user-{i}"
        store.put(owner, "jira", f"token-{i}")
        return store.get(owner, "jira")

    with ThreadPoolExecutor(max_workers=12) as executor:
        assert list(executor.map(use, range(24))) == [f"token-{i}" for i in range(24)]
    assert get_pool() is pool
    assert pool.get_stats()["pool_size"] <= 8
    close_pool()
    assert ConnectionStore(key).get("user-0", "jira") == "token-0"


def test_database_error_is_redacted(pg_empty):
    with pytest.raises(GatewayError, match="^connection_store_unavailable$"), connection() as db:
        db.execute("SELECT * FROM connections")


def test_schema_check_does_not_create_tables(pg_empty):
    from gateway_common.database import check_schema

    with pytest.raises(GatewayError, match="connection_store_unavailable"):
        check_schema()
    with psycopg.connect(pg_empty) as db:
        assert (
            db.execute("SELECT tablename FROM pg_tables WHERE schemaname='public'").fetchall() == []
        )
    migrate(pg_empty)
    check_schema()


def test_migration_cli(pg_empty):
    import os
    import subprocess
    import sys

    result = subprocess.run(
        [sys.executable, "-m", "mcp_gateway.migrate"],
        env={**os.environ, "GATEWAY_DATABASE_URL": pg_empty},
        capture_output=True,
        text=True,
        check=True,
    )
    assert "001_initial_schema.sql" in result.stdout
    assert pg_empty not in result.stdout + result.stderr


def test_startup_requires_schema(pg_empty):
    from starlette.testclient import TestClient

    from mcp_gateway.api import GatewaySettings, create_app
    from mcp_gateway.config import AuthProfile, GatewayConfig
    from mcp_gateway.service import Gateway
    from tests.helpers.auth import PUBLIC

    cfg = GatewayConfig(
        auth_profiles={"jira": AuthProfile(mode="per_user_token", connection_key="jira")}
    )
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=Gateway(cfg))
    with pytest.raises(GatewayError, match="connection_store_unavailable"), TestClient(app):
        pass
    migrate(pg_empty)
    with TestClient(app):
        pass


def test_previous_development_history_is_rejected_without_data_loss(pg_empty):
    # Старую БД нельзя молча принять за новую или очистить при смене начальной схемы.
    with psycopg.connect(pg_empty) as db:
        db.execute((DEFAULT_DIRECTORY / "000_migration_history.sql").read_text())
        db.execute(
            "INSERT INTO gateway_schema_migrations(version,checksum) VALUES (%s,%s)",
            ("001_connections.sql", "old-checksum"),
        )
        db.execute("CREATE TABLE retained_data(value TEXT)")
        db.execute("INSERT INTO retained_data VALUES ('keep')")
    with pytest.raises(MigrationError, match="migration_history_mismatch"):
        migrate(pg_empty)
    with psycopg.connect(pg_empty) as db:
        assert db.execute("SELECT value FROM retained_data").fetchall() == [("keep",)]
        assert db.execute("SELECT version FROM gateway_schema_migrations").fetchall() == [
            ("001_connections.sql",)
        ]
        assert db.execute("SELECT to_regclass('mcp_access')").fetchone()[0] is None


async def test_async_reads_share_budget_and_release_on_cancel(pg_database):
    import asyncio

    from gateway_common import database

    acquired = asyncio.Event()

    async def hold():
        async with database.async_connection():
            acquired.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(hold())
    await asyncio.wait_for(acquired.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    async with database.async_connection() as conn:
        assert await (await conn.execute("SELECT 1")).fetchone() == (1,)
    pool = database._async_pool
    assert pool.max_size + get_pool().max_size == 8
    assert pool.get_stats()["pool_available"] >= 1
