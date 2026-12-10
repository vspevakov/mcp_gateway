import asyncio

from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from mcp.types import ToolAnnotations

from mcp_gateway import access_repository, service
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import Gateway


async def test_confluence_responds_while_two_jira_calls_are_pending(pg_database, monkeypatch):
    jira = FastMCP("jira")
    confluence = FastMCP("confluence")
    servers = {"jira": jira, "confluence": confluence}
    read_only = ToolAnnotations(readOnlyHint=True)
    jira_entered = asyncio.Event()
    resume_jira = asyncio.Event()
    jira_requests = []

    @jira.tool(annotations=read_only)
    async def read_issue(issue: str) -> str:
        jira_requests.append(issue)
        jira_entered.set()
        await resume_jira.wait()
        return issue

    @confluence.tool(annotations=read_only)
    async def read_page() -> str:
        return "Confluence page"

    def connector(server, profile, owner):
        return create_connected_server_and_client_session(servers[server.id])

    config = GatewayConfig(
        servers=tuple(
            ServerConfig(
                id=name, endpoint=f"https://{name}.test/mcp", trust_read_only_annotations=True
            )
            for name in servers
        )
    )
    for name in servers:
        access_repository.grant_access("alice", name, "admin")
    gateway = Gateway(config, connector=connector, max_concurrent_connections=2)
    discovery = await gateway.search("alice", "*", 10)
    tools = {tool["server"]: tool for tool in discovery["tools"]}

    async def invoke(server, arguments):
        tool = tools[server]
        scoped = gateway.restricted(CapabilitySelection())
        response = await scoped.invoke(
            "alice", tool["name"], arguments, tool["schema_hash"], discovery["config_digest"]
        )
        return response["result"]["content"][0]["text"]

    # На прогретом каталоге после валидации Gateway сразу запрашивает слот.
    # Отправляем Confluence только когда второй запрос Jira дошёл до этой точки.
    second_ready = asyncio.Event()
    validate = service.validate_instance

    async def observe_validation(schema, arguments):
        await validate(schema, arguments)
        if arguments.get("issue") == "TEST-2":
            second_ready.set()

    monkeypatch.setattr(service, "validate_instance", observe_validation)
    async with asyncio.TaskGroup() as group:
        first = group.create_task(invoke("jira", {"issue": "TEST-1"}))
        try:
            await asyncio.wait_for(jira_entered.wait(), 3)
            second = group.create_task(invoke("jira", {"issue": "TEST-2"}))
            await asyncio.wait_for(second_ready.wait(), 3)
            page = await asyncio.wait_for(invoke("confluence", {}), 2)
            assert page == "Confluence page"
            assert not first.done() and not second.done()
            assert jira_requests == ["TEST-1"]
        finally:
            resume_jira.set()
        async with asyncio.timeout(3):
            assert await first == "TEST-1"
            assert await second == "TEST-2"
    assert jira_requests == ["TEST-1", "TEST-2"]
