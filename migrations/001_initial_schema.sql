-- Личные подключения: данные зашифрованы существующим ключом Fernet.
CREATE TABLE connections (
    owner TEXT NOT NULL,
    target TEXT NOT NULL,
    value BYTEA NOT NULL,
    PRIMARY KEY (owner, target)
);

-- Права на MCP. Пользователями управляет Core, серверами — каталог Gateway.
-- Межсервисных внешних ключей нет. MCP-skills наследуют эти права.
CREATE TABLE mcp_access (
    user_id TEXT NOT NULL CHECK (length(user_id) > 0),
    mcp_id TEXT NOT NULL CHECK (length(mcp_id) > 0),
    granted_by TEXT NOT NULL CHECK (length(granted_by) > 0),
    granted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, mcp_id)
);
-- Первичный ключ ускоряет поиск прав пользователя, этот индекс — список пользователей MCP.
CREATE INDEX mcp_access_by_server ON mcp_access (mcp_id, user_id);

-- Независимые skills и их версии; текст инструкций хранится в PostgreSQL.
CREATE TABLE skills (
    skill_id TEXT NOT NULL CHECK (skill_id ~ '^[a-z][a-z0-9_-]{0,63}$'),
    version TEXT NOT NULL CHECK (version ~ '^[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}$'),
    description TEXT NOT NULL CHECK (length(description) BETWEEN 1 AND 1000),
    instructions TEXT NOT NULL CHECK (octet_length(instructions) BETWEEN 1 AND 24576),
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (skill_id, version)
);

-- Назначение действует на все версии skill. Пользователями управляет Core.
CREATE TABLE skill_access (
    user_id TEXT NOT NULL CHECK (length(user_id) > 0),
    skill_id TEXT NOT NULL CHECK (length(skill_id) > 0),
    granted_by TEXT NOT NULL CHECK (length(granted_by) > 0),
    granted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, skill_id)
);
CREATE INDEX skill_access_by_skill ON skill_access(skill_id, user_id);
