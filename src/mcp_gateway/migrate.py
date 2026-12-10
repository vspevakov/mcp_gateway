"""Применить доступные для проверки SQL-миграции: python -m mcp_gateway.migrate."""

import argparse
import hashlib
from pathlib import Path

import psycopg

from gateway_common.database import database_url

PACKAGED_DIRECTORY = Path(__file__).resolve().parent / "sql_migrations"
DEFAULT_DIRECTORY = (
    PACKAGED_DIRECTORY
    if PACKAGED_DIRECTORY.is_dir()
    else Path(__file__).resolve().parents[2] / "migrations"
)
LOCK_ID = 736274190
QUEUE_MIGRATION = "005_durable_approval_queue.sql"
# Immutable receipts from the two previously distributed queue candidates.
REPLACED_QUEUE_MIGRATIONS = {
    "005_approval_queue.sql": "a423106437f04988158d56aebd7e692bc6bdfd8efdef045c04075b316eedd1ee",
    "006_running_approval_queue.sql": "7f0f34ceb81de34b7b9b014b22260b5fa6076da82f183751d0fbc271c07797aa",
}


class MigrationError(Exception):
    pass


def _active_history(rows, filenames):
    history = dict(rows)
    if QUEUE_MIGRATION in filenames:
        replaced = [name for name in history if name in REPLACED_QUEUE_MIGRATIONS]
        if replaced:
            baseline = filenames[: filenames.index(QUEUE_MIGRATION)]
            if replaced != list(REPLACED_QUEUE_MIGRATIONS)[: len(replaced)] or not all(
                name in history for name in baseline
            ):
                raise MigrationError("migration_history_mismatch")
            for name in replaced:
                if history.pop(name) != REPLACED_QUEUE_MIGRATIONS[name]:
                    raise MigrationError("applied_migration_changed")
    if list(history) != filenames[: len(history)]:
        raise MigrationError("migration_history_mismatch")
    return history


def migrate(dsn, directory=DEFAULT_DIRECTORY):
    directory = Path(directory)
    bootstrap = directory / "000_migration_history.sql"
    files = sorted(f for f in directory.glob("[0-9][0-9][0-9]_*.sql") if f != bootstrap)
    if not bootstrap.is_file() or not files:
        raise MigrationError("migration_files_missing")
    versions = [f.name.split("_", 1)[0] for f in files]
    if len(versions) != len(set(versions)):
        raise MigrationError("duplicate_migration_version")
    applied_now = []
    # Одна транзакция: при любой ошибке изменения схемы и истории откатываются вместе.
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        conn.execute("SET LOCAL lock_timeout = '30s'")
        conn.execute("SET LOCAL statement_timeout = '60s'")
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        conn.execute(bootstrap.read_text())
        rows = conn.execute(
            "SELECT version, checksum FROM gateway_schema_migrations ORDER BY version"
        ).fetchall()
        applied = _active_history(rows, [f.name for f in files])
        for file in files:
            raw = file.read_bytes()
            checksum = hashlib.sha256(raw).hexdigest()
            if file.name in applied:
                if applied[file.name] != checksum:
                    raise MigrationError("applied_migration_changed")
                continue
            conn.execute(raw.decode("utf-8"))
            conn.execute(
                "INSERT INTO gateway_schema_migrations(version, checksum) VALUES (%s, %s)",
                (file.name, checksum),
            )
            applied_now.append(file.name)
    return applied_now


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=DEFAULT_DIRECTORY)
    args = parser.parse_args()
    try:
        applied = migrate(database_url(), args.directory)
    except Exception:  # noqa: BLE001 -- CLI не должен выводить учётные данные или расшифрованное содержимое
        raise SystemExit(
            "Migration failed; database changes rolled back. Check configuration and migration history."
        ) from None
    print("Applied: " + (", ".join(applied) or "already up to date"))


if __name__ == "__main__":
    main()
