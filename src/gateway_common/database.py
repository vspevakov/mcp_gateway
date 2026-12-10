"""Пул PostgreSQL с ограничением размера на процесс; обработчики запросов не изменяют схему БД."""

import atexit
import os
from contextlib import asynccontextmanager, contextmanager
from threading import Lock

import psycopg
from psycopg_pool import AsyncConnectionPool, ConnectionPool, PoolClosed, PoolTimeout

from gateway_common.errors import GatewayError

_lock = Lock()
_pool = None
_async_pool = None
# Reserve four connections for the ledger and administrative transactions.
POOL_BUDGET = 8
SYNC_CAPACITY = 4


def database_url():
    value = os.getenv("GATEWAY_DATABASE_URL", "")
    if not value:
        raise GatewayError("connections_not_configured")
    return value


def get_pool():
    global _pool
    with _lock:
        if _pool is None:
            _pool = ConnectionPool(
                database_url(),
                min_size=0,
                max_size=SYNC_CAPACITY,
                timeout=5,
                max_waiting=32,
                open=True,
                kwargs={"connect_timeout": 5, "options": "-c statement_timeout=5000"},
            )
        return _pool


@asynccontextmanager
async def async_connection():
    global _async_pool
    try:
        if _async_pool is None:
            _async_pool = AsyncConnectionPool(
                database_url(),
                min_size=0,
                max_size=POOL_BUDGET - SYNC_CAPACITY,
                timeout=5,
                max_waiting=32,
                open=False,
                kwargs={
                    "autocommit": True,
                    "connect_timeout": 5,
                    "options": "-c statement_timeout=5000",
                },
            )
        pool = _async_pool
        await pool.open()
        async with pool.connection() as conn:
            yield conn
    except (psycopg.Error, PoolTimeout, PoolClosed):
        raise GatewayError("connection_store_unavailable") from None


async def close_async_pool():
    global _async_pool
    if _async_pool is not None:
        await _async_pool.close()
        _async_pool = None


@contextmanager
def connection():
    try:
        with get_pool().connection() as conn:
            yield conn
    except (psycopg.Error, PoolTimeout, PoolClosed):
        # Не раскрываем строки подключения, учётные данные, параметры SQL и ошибки внешних сервисов.
        raise GatewayError("connection_store_unavailable") from None


def check_schema():
    """Остановить запуск до приёма запросов, если при развёртывании не применены миграции."""
    with connection() as conn:
        guards = conn.execute(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid='mcp_approvals'::regclass "
            "AND tgname IN ('immutable_approval_row','immutable_approval_table','valid_approval_state') AND tgenabled='A'"
        ).fetchone()[0]
        if guards != 3:
            raise GatewayError("approval_snapshot_guards_missing")
        if not conn.execute(
            "SELECT 1 FROM gateway_schema_migrations WHERE version='005_durable_approval_queue.sql'"
        ).fetchone():
            raise GatewayError("approval_queue_migration_missing")
        conn.execute(
            "SELECT id, owner, conversation_id, status, queued_at, approval_selection "
            "FROM mcp_approvals LIMIT 0"
        )
        conn.execute("SELECT owner, target, value FROM connections LIMIT 0")
        conn.execute("SELECT user_id, mcp_id, granted_by, granted_at FROM mcp_access LIMIT 0")
        conn.execute("SELECT user_id, skill_id, granted_by, granted_at FROM skill_access LIMIT 0")

        conn.execute(
            "SELECT skill_id, version, description, instructions, sha256 FROM skills LIMIT 0"
        )


def close_pool():
    global _pool
    with _lock:
        if _pool is not None:
            _pool.close()
            _pool = None


atexit.register(close_pool)
