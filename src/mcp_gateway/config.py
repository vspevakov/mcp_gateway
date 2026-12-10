import hashlib
import ipaddress
import json
import re
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationInfo, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class AuthProfile(StrictModel):
    mode: Literal["none", "trusted_header", "per_user_token"] = "none"
    connection_key: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]{0,23}$")
    managed_connection: bool = False
    candidate_token: SecretStr | None = Field(default=None, exclude=True, repr=False)
    user_header: str = "X-User-Id"
    secret_header: str = "X-MCP-Secret"
    secret_file: Path | None = None
    user_token_files: dict[str, Path] = Field(default_factory=dict, repr=False)

    @model_validator(mode="after")
    def valid(self):
        if self.managed_connection and self.mode != "trusted_header":
            raise ValueError("Managed connections require trusted_header")
        if self.connection_key and (self.mode != "per_user_token" or self.user_token_files):
            raise ValueError("connection_key requires per_user_token without static files")
        for header in (self.user_header, self.secret_header):
            if not re.fullmatch(r"[A-Za-z0-9-]{1,80}", header) or header.lower() in {
                "authorization",
                "x-mcp-connection-version",
                "x-chat-file-grant",
                "x-chat-file-create-grant",
                "x-mcp-write-secret",
                "host",
                "content-length",
                "connection",
                "cookie",
            }:
                raise ValueError("Invalid identity/secret header")
        if self.user_header.lower() == self.secret_header.lower():
            raise ValueError("Identity and secret headers must differ")
        if self.mode == "trusted_header" and not self.secret_file:
            raise ValueError("Trusted identity requires a service secret")
        if self.mode == "per_user_token" and not self.user_token_files and not self.connection_key:
            raise ValueError("Per-user authorization requires token file references")
        if self.mode != "per_user_token" and self.user_token_files:
            raise ValueError("Token references require per_user_token mode")
        if self.mode != "trusted_header" and self.secret_file:
            raise ValueError("Service secret requires an identity delegation mode")
        return self


class ServerConfig(StrictModel):
    id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,23}$")
    endpoint: str
    connect_url: str | None = None
    # Утверждённая оператором проверка только для чтения, возвращающая непустое имя пользователя.
    connection_identity_tool: str | None = Field(default=None, min_length=1, max_length=128)
    description: str = Field(default="", max_length=1200)
    auth_profile: str = "public"
    enabled: bool = True
    allow_http: bool = False
    ca_file: Path | None = None
    # Подключение, initialize и каталог ограничены отдельно от выполнения инструмента.
    max_concurrent_connections: int | None = Field(default=None, ge=1, strict=True)
    timeout_seconds: float = Field(default=30, ge=0.1, le=120)
    # None: инструмент может работать до результата или отмены запроса.
    invoke_timeout_seconds: float | None = Field(default=None, ge=0.1, allow_inf_nan=False)
    # Устаревшее поле принимается для совместимости каталога; права определяются только в PostgreSQL.
    allowed_users: tuple[str, ...] = ()
    # Оператор подтверждает, что аннотации этой команды входят в доверенный контракт сервера.
    # Без доверенной аннотации readOnlyHint=true вызов запрещён.
    trust_read_only_annotations: bool = False
    # Запрет вызова перечисленных инструментов даже при readOnlyHint=true.
    write_tools: tuple[str, ...] = ()
    # Explicit opt-in to user-confirmed execution; never inferred from tool descriptions.
    approval_secret_file: Path | None = None
    approval_tools: tuple[str, ...] = ()
    approval_prepare: dict[str, str] = Field(default_factory=dict)
    # Хеш точного содержимого манифеста, проверенного администратором. None оставляет только поиск инструментов.
    skill_manifest_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")

    @model_validator(mode="after")
    def valid(self, info: ValidationInfo):
        if "__" in self.id:
            raise ValueError("Server id must not contain the tool namespace separator")
        if len(set(self.write_tools)) != len(self.write_tools) or any(
            not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", name) for name in self.write_tools
        ):
            raise ValueError("Invalid write tool denylist")
        if (
            len(set(self.approval_tools)) != len(self.approval_tools)
            or any(not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", name) for name in self.approval_tools)
            or set(self.approval_tools) & set(self.write_tools)
        ):
            raise ValueError("Invalid or conflicting approval tool allowlist")
        for writer, reader in self.approval_prepare.items():
            if (
                writer not in self.approval_tools
                or not self.trust_read_only_annotations
                or reader in self.approval_tools
                or reader in self.write_tools
                or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", reader)
            ):
                raise ValueError("Invalid approval preparation mapping")
        if self.connect_url:
            connect = urlsplit(self.connect_url)
            if (
                connect.scheme != "https"
                or not connect.hostname
                or connect.username
                or connect.password
                or connect.fragment
                or connect.query
            ):
                raise ValueError("connect_url requires HTTPS without credentials/query/fragment")
        url = urlsplit(self.endpoint)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "MCP endpoint must be an HTTP(S) URL without credentials/query/fragment"
            )
        if url.scheme == "http" and not self.allow_http:
            raise ValueError("HTTP requires explicit trusted-network opt-in")
        try:
            address = ipaddress.ip_address(url.hostname)
        except ValueError:
            address = None
        if address and (address.is_link_local or address.is_unspecified or address.is_multicast):
            raise ValueError("Unsupported destination address")
        if (
            self.ca_file is not None
            and info.context != "offline_catalog"
            and not self.ca_file.is_file()
        ):
            raise ValueError("CA file not found")
        return self


class GatewayConfig(StrictModel):
    version: Literal[1] = 1
    auth_profiles: dict[str, AuthProfile] = Field(default_factory=lambda: {"public": AuthProfile()})
    servers: tuple[ServerConfig, ...] = Field(default=(), max_length=64)
    search_timeout_seconds: float = Field(default=10, ge=0.1, le=60)

    @model_validator(mode="after")
    def valid(self):
        if len({s.id for s in self.servers}) != len(self.servers):
            raise ValueError("Duplicate MCP server id")
        if len({s.endpoint for s in self.servers}) != len(self.servers):
            raise ValueError("Duplicate MCP endpoint")
        if any(s.auth_profile not in self.auth_profiles for s in self.servers):
            raise ValueError("Unknown authentication profile")
        for server in self.servers:
            if self.auth_profiles[server.auth_profile].managed_connection:
                url = urlsplit(server.endpoint)
                if url.scheme != "https" and url.hostname not in {"127.0.0.1", "::1"}:
                    raise ValueError("Managed connections require HTTPS")
        return self

    @property
    def digest(self):
        config = self.model_dump(mode="json")
        for profile in config["auth_profiles"].values():
            if not profile["managed_connection"]:
                del profile["managed_connection"]
        for server in config["servers"]:
            if server["max_concurrent_connections"] is None:
                del server["max_concurrent_connections"]
            if not server["approval_prepare"]:
                del server["approval_prepare"]
        value = json.dumps(config, sort_keys=True)
        return hashlib.sha256(value.encode()).hexdigest()


def load_config(path: Path) -> GatewayConfig:
    if path.stat().st_size > 65536:
        raise ValueError("Gateway configuration exceeds 64 KiB")

    class Loader(yaml.SafeLoader):
        pass

    def mapping(loader, node):
        result = {}
        for key_node, value_node in node.value:
            key = loader.construct_object(key_node)
            if key in result:
                raise ValueError("Duplicate YAML key")
            result[key] = loader.construct_object(value_node)
        return result

    Loader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, mapping)
    return GatewayConfig.model_validate(yaml.load(path.read_text(), Loader=Loader))
