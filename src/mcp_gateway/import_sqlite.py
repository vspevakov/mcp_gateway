"""Атомарный импорт из SQLite в PostgreSQL при остановленном сервисе. Сохраните исходный ключ шифрования."""

import argparse
import json
import sqlite3
from pathlib import Path

import psycopg
from cryptography.fernet import Fernet

from gateway_common.database import database_url


def import_connections(source, key_file, dsn):
    source = Path(source).resolve(strict=True)
    cipher = Fernet(Path(key_file).read_bytes().strip())
    source_db = sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)
    try:
        rows = source_db.execute("SELECT owner, target, value FROM connections").fetchall()
    finally:
        source_db.close()
    # Проверяем все зашифрованные записи и идентификаторы пользователей до начала импорта.
    for owner, target, value in rows:
        data = json.loads(cipher.decrypt(value))
        if (
            data.get("owner") != owner
            or data.get("target") != target
            or not isinstance(data.get("token"), str)
        ):
            raise ValueError("invalid_source_credential")
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        conn.execute("SET LOCAL lock_timeout = '10s'")
        conn.execute("SET LOCAL statement_timeout = '60s'")
        conn.execute("LOCK TABLE connections IN EXCLUSIVE MODE")
        for owner, target, value in rows:
            existing = conn.execute(
                "SELECT value FROM connections WHERE owner=%s AND target=%s", (owner, target)
            ).fetchone()
            if existing is not None:
                if existing[0] != value:
                    raise ValueError("destination_conflict")
                continue
            conn.execute(
                "INSERT INTO connections(owner, target, value) VALUES (%s, %s, %s)",
                (owner, target, value),
            )
    return len(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    args = parser.parse_args()
    try:
        count = import_connections(args.source, args.key_file, database_url())
    except Exception:  # noqa: BLE001 -- CLI не должен выводить учётные данные или расшифрованное содержимое
        raise SystemExit(
            "Import failed; no partial import committed. Verify source, key and destination conflicts."
        ) from None
    print(f"Verified/imported connections: {count}")


if __name__ == "__main__":
    main()
