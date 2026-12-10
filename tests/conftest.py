import os
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from gateway_common.database import close_async_pool, close_pool
from mcp_gateway.migrate import migrate


@pytest.fixture
async def pg_empty(monkeypatch):
    admin_dsn = os.getenv("GATEWAY_TEST_DATABASE_URL")
    if not admin_dsn:
        pytest.fail(
            "Set GATEWAY_TEST_DATABASE_URL to a disposable PostgreSQL instance (CREATEDB required)"
        )
    name = "gateway_test_" + uuid4().hex
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = make_conninfo(admin_dsn, dbname=name)
    close_pool()
    monkeypatch.setenv("GATEWAY_DATABASE_URL", dsn)
    try:
        yield dsn
    finally:
        await close_async_pool()
        close_pool()
        with psycopg.connect(admin_dsn, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def pg_database(pg_empty):
    migrate(pg_empty)
    return pg_empty
