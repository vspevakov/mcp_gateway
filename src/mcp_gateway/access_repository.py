"""SQL-операции с правами MCP; вызывающий код должен отдельно проверять права администратора.

Проверки доступа в обработчиках используют асинхронный пул.
Пользователи, каталог и роли здесь не проверяются. Нет назначения — нет доступа;
ошибки базы данных передаются вызывающему коду как исключения.
"""

from gateway_common.database import async_connection, connection

LIST_ALLOWED = "SELECT mcp_id FROM mcp_access WHERE user_id=%s ORDER BY mcp_id"

HAS_ACCESS = "SELECT EXISTS (SELECT 1 FROM mcp_access WHERE user_id=%s AND mcp_id=%s)"


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError("invalid_access_identifier")
    return value


def _lock_server(conn, mcp_id: str) -> None:
    # Последовательно выполняем все изменения прав этого MCP, даже если назначений ещё нет.
    # Блокировка строки не защищает назначения, которые ещё не созданы.
    conn.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        ("mcp_access:" + mcp_id,),
    )


def list_allowed_mcp(user_id: str) -> list[str]:
    """Получить отсортированные ID серверов MCP одним запросом для всего поиска."""
    with connection() as conn:
        rows = conn.execute(
            LIST_ALLOWED,
            (_identifier(user_id),),
        ).fetchall()
    return [row[0] for row in rows]


def has_access(user_id: str, mcp_id: str) -> bool:
    with connection() as conn:
        return conn.execute(
            HAS_ACCESS,
            (_identifier(user_id), _identifier(mcp_id)),
        ).fetchone()[0]


async def async_list_allowed_mcp(user_id: str) -> list[str]:
    async with async_connection() as conn:
        cursor = await conn.execute(LIST_ALLOWED, (_identifier(user_id),))
        return [row[0] for row in await cursor.fetchall()]


async def async_has_access(user_id: str, mcp_id: str) -> bool:
    async with async_connection() as conn:
        cursor = await conn.execute(HAS_ACCESS, (_identifier(user_id), _identifier(mcp_id)))
        return (await cursor.fetchone())[0]


def list_allowed_users(mcp_id: str) -> list[str]:
    with connection() as conn:
        rows = conn.execute(
            "SELECT user_id FROM mcp_access WHERE mcp_id=%s ORDER BY user_id",
            (_identifier(mcp_id),),
        ).fetchall()
    return [row[0] for row in rows]


def grant_access(user_id: str, mcp_id: str, granted_by: str) -> bool:
    """Выдать доступ; вернуть True только для нового назначения. Сохранить автора существующего назначения."""
    values = (_identifier(user_id), _identifier(mcp_id), _identifier(granted_by))
    with connection() as conn:
        _lock_server(conn, mcp_id)
        row = conn.execute(
            "INSERT INTO mcp_access(user_id, mcp_id, granted_by) VALUES (%s, %s, %s) "
            "ON CONFLICT (user_id, mcp_id) DO NOTHING RETURNING user_id",
            values,
        ).fetchone()
    return row is not None


def revoke_access(user_id: str, mcp_id: str) -> bool:
    """Отозвать доступ; вернуть True, только если назначение существовало."""
    values = (_identifier(user_id), _identifier(mcp_id))
    with connection() as conn:
        _lock_server(conn, mcp_id)
        row = conn.execute(
            "DELETE FROM mcp_access WHERE user_id=%s AND mcp_id=%s RETURNING user_id",
            values,
        ).fetchone()
    return row is not None


def replace_allowed_users(mcp_id: str, user_ids: list[str], granted_by: str) -> None:
    """Атомарно заменить назначения сервера. [] отзывает все права; дубликаты игнорируются.

    Существующие назначения сохраняют первоначального автора и время выдачи.
    Конкурентные замены выполняются последовательно; действует последняя выполненная.
    История изменений здесь не ведётся.
    """
    _identifier(mcp_id)
    _identifier(granted_by)
    if not isinstance(user_ids, list):
        raise TypeError("user_ids_must_be_list")
    users = sorted({_identifier(user_id) for user_id in user_ids})
    with connection() as conn:
        _lock_server(conn, mcp_id)
        conn.execute(
            "DELETE FROM mcp_access WHERE mcp_id=%s AND NOT (user_id=ANY(%s::text[]))",
            (mcp_id, users),
        )
        if users:
            with conn.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO mcp_access(user_id, mcp_id, granted_by) VALUES (%s, %s, %s) "
                    "ON CONFLICT (user_id, mcp_id) DO NOTHING",
                    [(user_id, mcp_id, granted_by) for user_id in users],
                )
