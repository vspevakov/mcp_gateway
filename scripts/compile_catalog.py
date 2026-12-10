"""Собрать проверенные манифесты серверов в общую конфигурацию Gateway."""

import argparse
import json
from pathlib import Path

import yaml

from mcp_gateway.config import GatewayConfig


def check_inventory(root, server):
    """Compare a reviewed tools/list snapshot with the actual write policy."""
    path = root / "inventory" / (server["id"] + ".json")
    if not path.is_file():
        raise ValueError(f"Missing tools inventory: {path.name}")
    inventory = json.loads(path.read_text(encoding="utf-8"))
    tools = inventory["tools"]
    names = {t["name"] for t in tools}
    if (
        not names
        or len(names) != len(tools)
        or any(t["effect"] not in ("read", "write") for t in tools)
    ):
        raise ValueError(f"Invalid inventory: {path.name}")
    writes = {t["name"] for t in tools if t["effect"] == "write"}
    policy = set(server.get("approval_tools", [])) | set(server.get("write_tools", []))
    readers = set(server.get("approval_prepare", {}).values())
    if writes != policy or not readers <= names - writes:
        raise ValueError(f"Tool policy mismatch: {path.name}")


def compile_catalog(root: Path, *, require_inventory=False) -> dict:
    result = {"version": 1, "auth_profiles": {}, "servers": []}
    for path in sorted((root / "servers").glob("*.json")):
        item = json.loads(path.read_text(encoding="utf-8"))
        if set(item) != {"server", "auth_profile"}:
            raise ValueError(f"Unexpected manifest fields: {path.name}")
        server, profile = item["server"], item["auth_profile"]
        ident = server["id"]
        if path.stem != ident:
            raise ValueError(f"Filename must match server ID: {path.name}")
        profile_id = server["auth_profile"]
        if profile_id in result["auth_profiles"]:
            raise ValueError(f"Duplicate auth profile: {profile_id}")
        allowed_profiles = (
            {"mode": "per_user_token", "connection_key": ident},
            {"mode": "none"},
        )
        managed = {
            "mode": "trusted_header",
            "managed_connection": True,
            "secret_file": f"/run/secrets/{ident}_service",
        }
        if profile == managed:
            if (
                profile["managed_connection"] is not True
                or not server["endpoint"].startswith("https://")
                or server.get("allow_http")
                or "connect_url" in server
                or server.get("approval_secret_file", f"/run/secrets/{ident}_write")
                != f"/run/secrets/{ident}_write"
            ):
                raise ValueError(f"Invalid managed server: {path.name}")
        elif profile not in allowed_profiles:
            raise ValueError(
                f"Expected supported authentication profile without secrets: {path.name}"
            )
        result["auth_profiles"][profile_id] = profile
        result["servers"].append(server)
    if not result["servers"]:
        raise ValueError("Catalog must not be empty")
    GatewayConfig.model_validate(result, context="offline_catalog")
    if require_inventory:
        for server in result["servers"]:
            if server.get("enabled", True):
                check_inventory(root, server)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=Path, default=Path("catalog"))
    parser.add_argument("--output", type=Path, default=Path("dist/mcp.yaml"))
    parser.add_argument("--require-inventory", action="store_true")
    args = parser.parse_args()
    data = compile_catalog(args.catalog, require_inventory=args.require_inventory)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )
    print(f"Validated {len(data['servers'])} MCP servers")
