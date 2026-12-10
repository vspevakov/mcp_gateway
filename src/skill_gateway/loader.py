"""Независимый каталог инструкций в Pg. Не подключается к MCP-серверам."""

import hashlib
import re

from gateway_common.database import connection
from gateway_common.errors import GatewayError

MAX_SKILL_BYTES = 24576


def publish(skill_id, version, description, instructions):
    """Добавить неизменяемую версию. Вызывающий код обязан проверить администратора."""
    if (
        not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", skill_id)
        or not re.fullmatch(r"[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}", version)
        or not 1 <= len(description) <= 1000
        or not 1 <= len(instructions.encode("utf-8")) <= MAX_SKILL_BYTES
    ):
        raise ValueError("invalid_skill")
    sha256 = hashlib.sha256(instructions.encode("utf-8")).hexdigest()
    with connection() as conn:
        inserted = conn.execute(
            "INSERT INTO skills(skill_id,version,description,instructions,sha256) "
            "VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING skill_id",
            (skill_id, version, description, instructions, sha256),
        ).fetchone()
        if inserted is None:
            old = conn.execute(
                "SELECT description,instructions,sha256 FROM skills WHERE skill_id=%s AND version=%s",
                (skill_id, version),
            ).fetchone()
            if old != (description, instructions, sha256):
                raise GatewayError("skill_version_already_exists")
    return sha256


def search(owner, query, limit, disabled=(), *, version=None):
    """Фильтровать права в Pg до получения описаний; текст инструкций не читаем."""
    with connection() as conn:
        rows = conn.execute(
            "SELECT DISTINCT ON (s.skill_id) s.skill_id,s.version,s.description,s.sha256 "
            "FROM skills s JOIN skill_access a ON a.skill_id=s.skill_id WHERE a.user_id=%s "
            "AND NOT (s.skill_id=ANY(%s::text[])) "
            "AND (%s::text IS NULL OR s.version=%s) "
            "ORDER BY s.skill_id, string_to_array(s.version, '.')::int[] DESC, s.version DESC",
            (owner, list(disabled), version, version),
        ).fetchall()
    words = set(re.findall(r"\w+", query.casefold()))
    found = []
    for name, row_version, description, sha256 in rows:
        score = sum(word in f"{name} {row_version} {description}".casefold() for word in words)
        if words and not score:
            continue
        found.append(
            (
                score,
                {
                    "name": name,
                    "version": row_version,
                    "description": description,
                    "sha256": sha256,
                },
            )
        )
    return {
        "skills": [
            s
            for _, s in sorted(found, key=lambda p: (-p[0], p[1]["name"], p[1]["version"]))[:limit]
        ]
    }


def load(owner, name, version, sha256, disabled=()):
    """Повторно проверить доступ при загрузке, в том числе после отзыва прав."""
    if name in disabled:
        raise GatewayError("skill_disabled_for_this_task")
    with connection() as conn:
        row = conn.execute(
            "SELECT s.description,s.instructions,s.sha256 FROM skills s "
            "JOIN skill_access a ON a.skill_id=s.skill_id "
            "WHERE a.user_id=%s AND s.skill_id=%s AND s.version=%s",
            (owner, name, version),
        ).fetchone()
    if row is None:
        raise GatewayError("skill_not_found")
    description, instructions, stored_hash = row
    if sha256 != stored_hash:
        raise GatewayError("skill_version_changed_search_again")
    if hashlib.sha256(instructions.encode("utf-8")).hexdigest() != stored_hash:
        raise GatewayError("skill_integrity_failed")
    return {
        "name": name,
        "version": version,
        "description": description,
        "sha256": sha256,
        "instructions": instructions,
    }
