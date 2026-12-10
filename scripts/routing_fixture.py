"""Синтетический каталог для одинаковых quality/load сравнений двухэтапного поиска."""

import json
from pathlib import Path

from mcp.types import Tool, ToolAnnotations

from mcp_gateway.config import GatewayConfig, ServerConfig

DOMAINS = json.loads(
    (Path(__file__).resolve().parents[1] / "examples/routing_domains.json").read_text()
)
INPUT = {
    "type": "object",
    "properties": {"record_id": {"type": "string"}},
    "required": ["record_id"],
    "additionalProperties": False,
}
OUTPUT = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "record_id": {"type": "string"},
        "value": {"type": "string"},
    },
    "required": ["server", "record_id", "value"],
    "additionalProperties": False,
}


def tool_description(index, server_id, topic):
    return (
        f"Read {topic} record details for dataset {index} from {server_id}. "
        "Look up a record by its identifier and return its current value. This operation only reads existing records."
    )


def fixture():
    servers, raw = [], {}
    for i, (topic, description) in enumerate(DOMAINS):
        sid = f"server{i:02d}"
        servers.append(
            ServerConfig(
                id=sid,
                endpoint=f"https://fixture.invalid/{sid}",
                description=description,
                trust_read_only_annotations=True,
            )
        )
        raw[sid] = [
            Tool(
                name=f"get_record_{j:03d}",
                description=tool_description(j, sid, topic),
                inputSchema=INPUT,
                outputSchema=OUTPUT,
                annotations=ToolAnnotations(readOnlyHint=True),
            )
            for j in range(256)
        ]
    return GatewayConfig(servers=tuple(servers)), raw
