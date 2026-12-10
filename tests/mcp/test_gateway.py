import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import httpx
import pytest
from mcp.types import ToolAnnotations
from pydantic import ValidationError

from mcp_gateway.config import GatewayConfig, load_config
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError, LimitedTransport, headers_for
from tests.helpers.auth import headers as core_headers
from tests.helpers.gateway import app, client, config, serve, upstream


async def test_search_catalog_contains_all_visible_servers_even_with_result_limit():
    @asynccontextmanager
    async def connector(server, _auth, _owner):
        if server.id == "offline":
            raise GatewayError("upstream_unavailable")
        yield server.id

    cfg = GatewayConfig.model_validate(
        {
            "search_timeout_seconds": 1,
            "servers": [
                {
                    "id": name,
                    "endpoint": f"https://{name}.test/mcp",
                    "allowed_users": users,
                    "trust_read_only_annotations": True,
                }
                for name, users in [
                    ("knowledge", []),
                    ("jira", ["alice"]),
                    ("offline", []),
                    ("private", ["bob"]),
                ]
            ],
        }
    )
    gateway = Gateway(cfg, connector=connector)

    async def discover(_session):
        from mcp.types import Tool

        return [
            Tool(
                name="read",
                description="Read",
                inputSchema={},
                annotations=ToolAnnotations(readOnlyHint=True),
            )
        ]

    gateway.tool_loader.load = discover
    result = await gateway.search("alice", "*", 1)
    assert len(result["tools"]) == 1
    assert result["servers"] == [
        {
            "id": "knowledge",
            "status": "available",
            "tool_count": 1,
            "description": "",
            "skill_lookup": False,
        },
        {
            "id": "jira",
            "status": "available",
            "tool_count": 1,
            "description": "",
            "skill_lookup": False,
        },
        {
            "id": "offline",
            "status": "unavailable",
            "tool_count": None,
            "description": "",
            "skill_lookup": False,
        },
    ]
    assert "private" not in json.dumps(result)


async def test_gateway_enforces_trusted_task_selection_over_real_mcp(tmp_path):
    from mcp_gateway.selection import SELECTION_HEADER, CapabilitySelection

    secret = tmp_path / "secret"
    secret.write_text("upstream-test-secret")
    calls = []
    async with serve(upstream("alpha", calls)) as a, serve(upstream("beta", calls)) as b:
        gateway = Gateway(config([("alpha", a), ("beta", b)], secret))
        async with serve(app(gateway)) as url:
            async with client(url) as unrestricted:
                full = (
                    await unrestricted.call_tool("search_tools", {"query": "whoami"})
                ).structuredContent
                alpha = next(t for t in full["tools"] if t["server"] == "alpha")
            headers = {
                SELECTION_HEADER: CapabilitySelection(disabled_servers=["alpha"]).model_dump_json()
            }
            async with client(url, extra_headers=headers) as selected:
                scoped = (
                    await selected.call_tool("search_tools", {"query": "whoami"})
                ).structuredContent
                assert {t["server"] for t in scoped["tools"]} == {"beta"}
                result = await selected.call_tool(
                    "invoke_tool",
                    {
                        "name": alpha["name"],
                        "arguments": {},
                        "schema_hash": alpha["schema_hash"],
                        "config_digest": full["config_digest"],
                    },
                )
                assert result.structuredContent == {"error": "tool_not_found"}
            assert calls == []
            async with httpx.AsyncClient(trust_env=False) as http:
                denied = await http.post(
                    url + "/mcp/",
                    headers=core_headers("alice", {"allowed_servers": ["admin"]}),
                )
                assert denied.status_code == 401


async def test_writes_schema_changes_invalid_arguments_and_access_are_blocked(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("upstream-test-secret")
    calls = []
    async with serve(upstream("team", calls)) as upstream_url:
        gateway = Gateway(config([("team", upstream_url)], secret, allowed_users=["alice"]))
        found = await gateway.search("alice", "*", 10)
        read = next(t for t in found["tools"] if t["invocable"])
        write = next(t for t in found["tools"] if not t["invocable"])
        cases = [
            ("alice", write, {"value": "x"}, write["schema_hash"], "write_execution_disabled"),
            ("bob", read, {}, read["schema_hash"], "tool_not_found"),
            ("alice", read, {}, "0" * 64, "tool_schema_changed"),
        ]
        for owner, tool, arguments, digest, code in cases:
            with pytest.raises(GatewayError, match=code):
                await gateway.invoke(
                    owner,
                    tool["name"],
                    arguments,
                    digest,
                    gateway.catalog_digest(await gateway.visible_servers("alice")),
                )
        assert not (await gateway.search("bob", "*", 10))["tools"]
        assert calls == []
        # Аннотации команды без утверждённой политики доверия не разрешают вызов без подтверждения.
        blocked = Gateway(
            config([("team", upstream_url)], secret, trust_read_only_annotations=False)
        )
        tool = (await blocked.search("alice", "whoami", 1))["tools"][0]
        with pytest.raises(GatewayError, match="write_execution_disabled"):
            await blocked.invoke(
                "alice",
                tool["name"],
                {},
                tool["schema_hash"],
                blocked.catalog_digest(await blocked.visible_servers("alice")),
            )


async def test_authentication_required_and_new_endpoint_only_changes_config(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("upstream-test-secret")
    calls = []
    async with serve(upstream("alpha", calls)) as a, serve(upstream("beta", calls)) as b:
        file = tmp_path / "mcp.yaml"
        first = config([("alpha", a)], secret)
        file.write_text(json.dumps(first.model_dump(mode="json")))
        async with serve(app(Gateway(load_config(file)))) as url:
            async with httpx.AsyncClient() as http:
                assert (await http.post(url + "/mcp/", json={})).status_code == 401
                assert (
                    await http.post(
                        url + "/mcp/", headers={"Authorization": "Bearer core-test-token"}, json={}
                    )
                ).status_code == 401
            async with client(url) as session:
                assert (
                    len(
                        (
                            await session.call_tool("search_tools", {"query": "whoami"})
                        ).structuredContent["tools"]
                    )
                    == 1
                )
        second = config([("alpha", a), ("beta", b)], secret)
        file.write_text(json.dumps(second.model_dump(mode="json")))
        async with serve(app(Gateway(load_config(file)))) as url, client(url) as session:
            found = (await session.call_tool("search_tools", {"query": "whoami"})).structuredContent
            assert len(found["tools"]) == 2 and found["config_digest"] != first.digest


async def test_unavailable_peer_does_not_hide_working_server(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("upstream-test-secret")
    calls = []
    async with serve(upstream("alpha", calls)) as url:
        gateway = Gateway(config([("alpha", url), ("offline", "http://127.0.0.1:1")], secret))
        found = await gateway.search("alice", "whoami", 10)
        assert len(found["tools"]) == 1
        assert found["unavailable_servers"] == [
            {"server": "offline", "error": "upstream_unavailable"}
        ]
        tool = found["tools"][0]
        with pytest.raises(GatewayError, match="gateway_config_changed"):
            await gateway.invoke("alice", tool["name"], {}, tool["schema_hash"], "0" * 64)
        assert calls == []


async def test_remote_schema_references_are_rejected_without_fetching(tmp_path):
    from mcp.types import ListToolsResult, Tool

    class Session:
        async def list_tools(self, cursor=None):
            return ListToolsResult(
                tools=[Tool(name="unsafe", inputSchema={"$ref": "http://169.254.169.254/"})]
            )

    gateway = Gateway(config([("team", "https://team.test")], tmp_path / "secret"))
    with pytest.raises(GatewayError, match="invalid_tool_schema"):
        await gateway.tool_loader.load(Session())


async def test_invalid_arguments_do_not_execute_read_tool(tmp_path):
    from mcp.types import ListToolsResult, Tool

    (tmp_path / "secret").write_text("test-secret")
    calls = []

    class Session:
        async def list_tools(self, cursor=None):
            return ListToolsResult(
                tools=[
                    Tool(
                        name="read",
                        inputSchema={
                            "type": "object",
                            "properties": {"limit": {"type": "integer", "maximum": 10}},
                            "required": ["limit"],
                            "additionalProperties": False,
                        },
                        annotations=ToolAnnotations(readOnlyHint=True),
                    )
                ]
            )

        async def call_tool(self, name, arguments):
            calls.append(arguments)

    @asynccontextmanager
    async def connector(*args):
        yield Session()

    gateway = Gateway(
        config([("team", "https://team.test")], tmp_path / "secret"), connector=connector
    )
    found = await gateway.search("alice", "*", 1)
    tool = found["tools"][0]
    for arguments in ({"limit": 100}, {"limit": "5"}, {"limit": 1, "owner": "bob"}):
        with pytest.raises(GatewayError, match="invalid_tool_arguments"):
            await gateway.invoke(
                "alice",
                tool["name"],
                arguments,
                tool["schema_hash"],
                gateway.catalog_digest(await gateway.visible_servers("alice")),
            )
    assert calls == []


@pytest.mark.parametrize(
    "change",
    [
        {"endpoint": "https://user:password@example.com/mcp"},
        {"endpoint": "http://example.com/mcp", "allow_http": False},
        {"endpoint": "http://169.254.169.254/", "allow_http": True},
        {"auth_profile": "missing"},
    ],
)
def test_invalid_endpoint_configuration(change):
    with pytest.raises(ValidationError):
        GatewayConfig.model_validate(
            {"servers": [{"id": "a", "endpoint": "https://a/mcp", **change}]}
        )


def test_duplicate_config_keys_and_token_identity(tmp_path):
    file = tmp_path / "mcp.yaml"
    file.write_text("version: 1\nversion: 1\nservers: []\n")
    with pytest.raises(ValueError, match="Duplicate"):
        load_config(file)
    token = tmp_path / "token"
    token.write_text("alice-only-token")
    profile = SimpleNamespace(mode="per_user_token", user_token_files={"alice": token})
    assert headers_for(profile, "alice") == {"Authorization": "Bearer alice-only-token"}
    with pytest.raises(GatewayError, match="user_authorization_required"):
        headers_for(profile, "bob")


async def test_response_compression_cannot_bypass_size_limit():
    transport = LimitedTransport(verify=True)
    await transport.inner.aclose()
    transport.inner = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            content=b"",
        )
    )
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(GatewayError, match="unsupported_response_encoding"):
            await client.get("https://fixture.invalid/mcp")


@pytest.fixture(autouse=True)
def database_grants(pg_database):
    from mcp_gateway.access_repository import grant_access

    for server in ["knowledge", "jira", "offline", "alpha", "beta", "team"]:
        grant_access("alice", server, "test-admin")
    for server in ["private"]:
        grant_access("bob", server, "test-admin")
