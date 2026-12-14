"""Зашифрованные личные учётные данные MCP в PostgreSQL."""

import hashlib
import json
import os
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

from mcp_gateway.upstream import GatewayError


class CredentialRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    token: SecretStr = Field(min_length=1, max_length=8192)

    method: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]{0,31}$")
    login: str | None = Field(default=None, max_length=200)
    account: str | None = Field(default=None, min_length=1, max_length=200)

    @field_validator("token")
    @classmethod
    def valid_token(cls, token):
        value = token.get_secret_value()
        if not value.isascii() or any(ord(c) < 33 or ord(c) == 127 for c in value):
            raise ValueError("invalid_credential")
        return token


def binding(profile, endpoint):
    return hashlib.sha256((profile.connection_key + "\0" + endpoint).encode()).hexdigest()


READ_CONNECTION = "SELECT value FROM connections WHERE owner=%s AND target=%s"


class ConnectionStore:
    def __init__(self, key_file):
        self.cipher = Fernet(Path(key_file).read_bytes().strip())

    def db(self):
        from gateway_common.database import connection

        return connection()

    def get(self, owner, target):
        with self.db() as db:
            row = db.execute(READ_CONNECTION, (owner, target)).fetchone()
        return self._decrypt(row, owner, target)

    async def async_get(self, owner, target):
        from gateway_common.database import async_connection

        async with async_connection() as db:
            cursor = await db.execute(READ_CONNECTION, (owner, target))
            row = await cursor.fetchone()
        return self._decrypt(row, owner, target)

    def _decrypt(self, row, owner, target):
        if not row:
            raise GatewayError("user_authorization_required")
        try:
            data = json.loads(self.cipher.decrypt(row[0]))
            if data["owner"] != owner or data["target"] != target:
                raise ValueError
            return data["token"]
        except (InvalidToken, ValueError, KeyError):
            raise GatewayError("credential_unavailable") from None

    def put(self, owner, target, token):
        value = self.cipher.encrypt(
            json.dumps({"owner": owner, "target": target, "token": token}).encode()
        )
        with self.db() as db:
            db.execute(
                "INSERT INTO connections(owner, target, value) VALUES (%s,%s,%s) ON CONFLICT(owner,target) DO UPDATE SET value=excluded.value",
                (owner, target, value),
            )

    def delete(self, owner, target):
        with self.db() as db:
            db.execute("DELETE FROM connections WHERE owner=%s AND target=%s", (owner, target))


def configured_store():
    key = os.getenv("GATEWAY_CONNECTION_KEY_FILE")
    if not os.getenv("GATEWAY_DATABASE_URL") or not key:
        raise GatewayError("connections_not_configured")
    try:
        return ConnectionStore(key)
    except (OSError, ValueError):
        # Missing or malformed key: never surface the file path or Fernet diagnostics.
        raise GatewayError("connections_not_configured") from None


def _requires_reauth(name, data):
    """Распознаём отказ авторизации только в ответе утверждённой проверки личности."""
    if not isinstance(data, dict):
        return False
    if data.get("status") in ("needs_connection", "reauth_required"):
        return True
    if data.get("error") in ("invalid_credential", "invalid_token", "token_expired"):
        return True
    if data.get("http_status") == 401:
        return True
    # Старый Jira MCP для управляемого аккаунта возвращает status=error без кода.
    return (
        name == "jira_whoami"
        and data.get("status") == "error"
        and data.get("message") == "Сохранённый токен Jira больше не действует."
    )


async def verify_connection(gateway, session, server, *, saved=False):
    name = server.connection_identity_tool
    if name is None:
        await session.list_tools()
        return
    tools = await gateway.tool_loader.load(session)
    tool = next((item for item in tools if item.name == name), None)
    # Проверка личного токена разрешена только через доверенный инструмент чтения.
    if tool is None or not gateway.can_invoke(server, tool):
        raise GatewayError("identity_probe_unavailable")
    result = await session.call_tool(name, {})
    data = result.structuredContent
    if data is None:
        try:
            data = json.loads(next(item.text for item in result.content if item.type == "text"))
        except (ValueError, StopIteration, RecursionError):
            data = None
    if _requires_reauth(name, data):
        raise GatewayError("invalid_credential")
    if (
        result.isError
        or not isinstance(data, dict)
        or data.get("error")
        or data.get("status") == "error"
        or not isinstance(data.get("username"), str)
        or not data["username"].strip()
    ):
        # При чтении статуса сбой проверки не доказывает, что сохранённый ключ отклонён.
        if saved:
            raise GatewayError("identity_probe_unavailable")
        # Не возвращаем вызывающему коду ответ внешнего сервиса или проверяемый токен.
        raise GatewayError("invalid_credential")
