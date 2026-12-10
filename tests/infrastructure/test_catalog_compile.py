import importlib.util
import json
from pathlib import Path

import pytest

from mcp_gateway.config import GatewayConfig

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "catalog_compiler", ROOT / "scripts/compile_catalog.py"
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


@pytest.fixture
def managed_entry():
    return {
        "server": {
            "id": "managed",
            "endpoint": "https://managed.example.invalid/mcp",
            "auth_profile": "managed",
            "approval_tools": ["publish"],
        },
        "auth_profile": {
            "mode": "trusted_header",
            "managed_connection": True,
            "secret_file": "/run/secrets/managed_service",
        },
    }


def write_entry(root, entry, filename="managed.json"):
    directory = root / "servers"
    directory.mkdir()
    (directory / filename).write_text(json.dumps(entry), encoding="utf-8")


def test_example_catalog_is_disabled():
    result = module.compile_catalog(ROOT / "catalog", require_inventory=True)
    (server,) = result["servers"]
    assert server["id"] == "demo"
    assert server["enabled"] is False
    assert server["endpoint"] == "https://demo.example.invalid/mcp"
    assert result["auth_profiles"][server["auth_profile"]] == {"mode": "none"}


def test_managed_catalog_preserves_connection_and_policy(tmp_path, managed_entry):
    write_entry(tmp_path, managed_entry)
    result = module.compile_catalog(tmp_path)
    assert result["servers"] == [managed_entry["server"]]
    assert result["auth_profiles"] == {"managed": managed_entry["auth_profile"]}


def test_secret_in_manifest_rejected(tmp_path, managed_entry):
    managed_entry["auth_profile"]["token"] = "fixture-value"
    write_entry(tmp_path, managed_entry)
    with pytest.raises(ValueError, match="without secrets"):
        module.compile_catalog(tmp_path)


def test_filename_must_match_id(tmp_path, managed_entry):
    write_entry(tmp_path, managed_entry, filename="wrong.json")
    with pytest.raises(ValueError, match="Filename"):
        module.compile_catalog(tmp_path)


def test_empty_catalog_rejected(tmp_path):
    with pytest.raises(ValueError, match="empty"):
        module.compile_catalog(tmp_path)


def test_reviewed_identity_probe_survives_compilation(tmp_path, managed_entry):
    managed_entry["server"]["connection_identity_tool"] = "whoami"
    write_entry(tmp_path, managed_entry)
    result = module.compile_catalog(tmp_path)
    assert result["servers"][0]["connection_identity_tool"] == "whoami"


@pytest.mark.parametrize(
    "section,field,value,message",
    [
        ("server", "endpoint", "http://127.0.0.1/mcp", "Invalid managed server"),
        ("auth_profile", "secret_file", "/run/secrets/other_service", "without secrets"),
        ("server", "connect_url", "https://example.test/connect", "Invalid managed server"),
    ],
)
def test_invalid_managed_catalog(tmp_path, managed_entry, section, field, value, message):
    managed_entry[section][field] = value
    write_entry(tmp_path, managed_entry)
    with pytest.raises(ValueError, match=message):
        module.compile_catalog(tmp_path)


def test_inventory_and_runtime_ca_validation(tmp_path, managed_entry):
    managed_entry["server"]["ca_file"] = str(tmp_path / "missing.pem")
    write_entry(tmp_path, managed_entry)
    with pytest.raises(ValueError, match="Missing tools"):
        module.compile_catalog(tmp_path, require_inventory=True)
    inventory = tmp_path / "inventory" / "managed.json"
    inventory.parent.mkdir()
    inventory.write_text('{"tools":[{"name":"publish","effect":"read"}]}')
    with pytest.raises(ValueError, match="policy mismatch"):
        module.compile_catalog(tmp_path, require_inventory=True)
    inventory.write_text('{"tools":[{"name":"publish","effect":"write"}]}')
    compiled = module.compile_catalog(tmp_path, require_inventory=True)
    with pytest.raises(ValueError, match="CA file not found"):
        GatewayConfig.model_validate(compiled)
