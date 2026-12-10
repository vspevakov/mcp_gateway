"""Права независимых skills. Проверка роли администратора — обязанность вызывающего API."""

from gateway_common.database import connection


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError("invalid_skill_access_identifier")
    return value


def _lock_skill(conn, skill_id):
    key = "skill_access:" + skill_id
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))


def list_allowed_skill_ids(user_id: str) -> list[str]:
    """Получить ID независимых skills пользователя одним запросом."""
    with connection() as conn:
        rows = conn.execute(
            "SELECT skill_id FROM skill_access WHERE user_id=%s ORDER BY skill_id",
            (_identifier(user_id),),
        ).fetchall()
    return [row[0] for row in rows]


def has_access(user_id: str, skill_id: str) -> bool:
    with connection() as conn:
        return conn.execute(
            "SELECT EXISTS (SELECT 1 FROM skill_access WHERE user_id=%s AND skill_id=%s)",
            (_identifier(user_id), _identifier(skill_id)),
        ).fetchone()[0]


def list_allowed_users(skill_id: str) -> list[str]:
    with connection() as conn:
        rows = conn.execute(
            "SELECT user_id FROM skill_access WHERE skill_id=%s ORDER BY user_id",
            (_identifier(skill_id),),
        ).fetchall()
    return [row[0] for row in rows]


def grant_access(user_id: str, skill_id: str, granted_by: str) -> bool:
    """Выдать доступ; повторная выдача сохраняет прежнего автора и время."""
    values = tuple(_identifier(v) for v in (user_id, skill_id, granted_by))
    with connection() as conn:
        _lock_skill(conn, skill_id)
        row = conn.execute(
            "INSERT INTO skill_access(user_id,skill_id,granted_by) VALUES (%s,%s,%s) "
            "ON CONFLICT (user_id,skill_id) DO NOTHING RETURNING user_id",
            values,
        ).fetchone()
    return row is not None


def revoke_access(user_id: str, skill_id: str) -> bool:
    values = tuple(_identifier(v) for v in (user_id, skill_id))
    with connection() as conn:
        _lock_skill(conn, skill_id)
        row = conn.execute(
            "DELETE FROM skill_access WHERE user_id=%s AND skill_id=%s RETURNING user_id",
            values,
        ).fetchone()
    return row is not None


def replace_allowed_users(skill_id: str, user_ids: list[str], granted_by: str) -> None:
    """Атомарно заменить назначения одного skill; пустой список отзывает все."""
    for value in (skill_id, granted_by):
        _identifier(value)
    if not isinstance(user_ids, list):
        raise TypeError("user_ids_must_be_list")
    users = sorted({_identifier(user_id) for user_id in user_ids})
    with connection() as conn:
        _lock_skill(conn, skill_id)
        conn.execute(
            "DELETE FROM skill_access WHERE skill_id=%s AND NOT (user_id=ANY(%s::text[]))",
            (skill_id, users),
        )
        if users:
            with conn.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO skill_access(user_id,skill_id,granted_by) VALUES (%s,%s,%s) "
                    "ON CONFLICT (user_id,skill_id) DO NOTHING",
                    [(user_id, skill_id, granted_by) for user_id in users],
                )
