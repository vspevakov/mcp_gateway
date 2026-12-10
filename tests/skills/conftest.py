from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from mcp.types import (
    CallToolResult,
    ListToolsResult,
    ReadResourceResult,
    TextResourceContents,
    Tool,
    ToolAnnotations,
)

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.tools.skill_models import (
    MANIFEST_URI,
    ServiceManifest,
    SkillDescriptor,
    digest,
    manifest_text,
)


@pytest.fixture
def skill_fixture():
    texts = {name: f"Instructions for {name}" for name in ("common", "secret")}
    descriptors = tuple(
        SkillDescriptor(
            id=name,
            version="1.0.0",
            description=f"{name} description",
            content_uri=f"skill://{name}/1.0.0",
            sha256=digest(text),
            tools=("read",),
        )
        for name, text in texts.items()
    )
    manifest = manifest_text(ServiceManifest(skills=descriptors))
    resources = {MANIFEST_URI: ("application/json", manifest)}
    resources.update({s.content_uri: ("text/markdown", texts[s.id]) for s in descriptors})
    reads, contacts, calls = [], [], []
    available_tools = [
        Tool(name="read", inputSchema={}, annotations=ToolAnnotations(readOnlyHint=True))
    ]

    class Session:
        async def read_resource(self, uri):
            uri = str(uri)
            reads.append(uri)
            mime, text = resources[uri]
            return ReadResourceResult(
                contents=[TextResourceContents(uri=uri, mimeType=mime, text=text)]
            )

        async def list_tools(self, cursor=None):
            return ListToolsResult(tools=available_tools)

        async def call_tool(self, name, arguments):
            calls.append(name)
            return CallToolResult(content=[], structuredContent={"ok": True})

    @asynccontextmanager
    async def connector(server, profile, owner):
        contacts.append((server.id, owner))
        yield Session()

    cfg = GatewayConfig(
        servers=tuple(
            ServerConfig(
                id=name,
                endpoint=f"https://{name}.test/mcp",
                skill_manifest_sha256=digest(manifest),
                trust_read_only_annotations=True,
            )
            for name in ("alpha", "beta")
        )
    )
    return SimpleNamespace(
        gateway=Gateway(cfg, connector=connector),
        session=Session(),
        resources=resources,
        reads=reads,
        contacts=contacts,
        calls=calls,
        descriptors=descriptors,
        manifest_hash=digest(manifest),
        tools=available_tools,
    )
