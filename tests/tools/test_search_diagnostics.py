import importlib.util
import json
import subprocess
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from mcp.types import ListToolsResult, Tool

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.tools.search import SearchWeights
from mcp_gateway.upstream import GatewayError

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "diagnose_search", ROOT / "scripts/diagnose_search.py"
)
diagnostic = importlib.util.module_from_spec(spec)
spec.loader.exec_module(diagnostic)


def test_comparison_uses_same_catalog_and_shows_known_lexical_limitations():
    label, servers, raw, _ = diagnostic.offline_catalog(ROOT / "examples/search_catalog.json")
    cases = diagnostic.read_json(ROOT / "examples/search_queries.json")
    report = diagnostic.compare(servers, raw, cases, 5, SearchWeights())
    assert "Synthetic" in label
    assert report["quality"]["new"]["top1_hits"] > report["quality"]["old"]["top1_hits"]
    by_query = {row["query"]: row for row in report["queries"]}
    assert by_query["search issues"]["old"][0]["tool"] == "jira:jira_admin_help"
    assert by_query["search issues"]["new"][0]["tool"] == "jira:jira_search_issues"
    assert by_query["найти задачи"]["new"] == []
    assert by_query["comment"]["new"] == []
    assert by_query["comment"]["old"]


def test_diagnostic_cli_writes_explanations_and_benchmark_without_secrets(tmp_path):
    output = tmp_path / "comparison.json"
    result = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/diagnose_search.py"),
            "--query",
            "search issues",
            "--repeats",
            "1",
            "--output",
            str(output),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=20,
        check=True,
    )
    report = json.loads(output.read_text())
    assert len(report["queries"]) == 1
    assert report["benchmark"]["old"]["samples"] == report["benchmark"]["new"]["samples"] == 1
    assert "excludes PostgreSQL" in report["benchmark"]["scope"]
    assert report["queries"][0]["new"][0]["matched_name"] == ["issues", "search"]
    assert "name=" in result.stdout


async def test_live_diagnostic_respects_acl_and_never_invokes_tools(monkeypatch):
    config = GatewayConfig(
        servers=tuple(
            ServerConfig(id=name, endpoint=f"https://{name}.invalid/mcp")
            for name in ("allowed", "hidden", "broken")
        )
    )
    contacts = []
    session = SimpleNamespace(
        list_tools=AsyncMock(
            return_value=ListToolsResult(tools=[Tool(name="read", inputSchema={})])
        ),
        call_tool=AsyncMock(side_effect=AssertionError("Diagnostic must never invoke tools")),
    )

    @asynccontextmanager
    async def connect(server, profile, owner):
        contacts.append(server.id)
        if server.id == "broken":
            raise GatewayError("upstream_unavailable")
        yield session

    permissions = AsyncMock(return_value=["allowed", "broken"])
    monkeypatch.setattr("mcp_gateway.access_repository.async_list_allowed_mcp", permissions)
    gateway = Gateway(config, connector=connect)
    monkeypatch.setattr(diagnostic, "load_config", lambda path: config)
    monkeypatch.setattr(diagnostic, "Gateway", lambda cfg: gateway)
    _, servers, raw, unavailable = await diagnostic.live_catalog(Path("unused"), "alice")
    permissions.assert_called_once_with("alice")
    assert contacts == ["allowed", "broken"]
    assert list(servers) == list(raw) == ["allowed"]
    assert unavailable == ["broken"]
    session.call_tool.assert_not_awaited()
