-- Служебная история версий; таблицы приложения создаются нумерованными миграциями.
CREATE TABLE IF NOT EXISTS gateway_schema_migrations (
    version TEXT PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
