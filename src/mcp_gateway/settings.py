"""Настройки процесса Gateway и проверки запросов Core."""

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from mcp_gateway.service import DEFAULT_MAX_CONCURRENT_CONNECTIONS


class GatewaySettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True
    )
    gateway_max_concurrent_connections: int = Field(
        default=DEFAULT_MAX_CONCURRENT_CONNECTIONS, ge=1
    )
    gateway_session_idle_seconds: float = Field(default=15, ge=0, le=120)
    gateway_search_cache_ttl_seconds: float = Field(default=30, ge=0, allow_inf_nan=False)
    gateway_invoke_catalog_ttl_seconds: float = Field(default=300, ge=0, allow_inf_nan=False)
    gateway_search_cache_max_entries: int = Field(default=4096, ge=1)
    gateway_search_name_weight: float = Field(default=4.0, ge=0, allow_inf_nan=False)
    gateway_search_description_weight: float = Field(default=1.0, ge=0, allow_inf_nan=False)
    gateway_config_file: Path = Path("config/mcp.yaml")
    gateway_core_public_key_file: Path | None = None
    gateway_core_public_key: str = ""
    gateway_core_key_id: str = "core-v1"
    gateway_core_issuer: str = "agent-core"
    gateway_core_audience: str = "mcp-gateway"
    gateway_core_admin_audience: str = "mcp-gateway-admin"
    gateway_allowed_hosts: list[str] = [
        "localhost",
        "localhost:*",
        "127.0.0.1",
        "127.0.0.1:*",
        "gateway",
        "gateway:*",
    ]
