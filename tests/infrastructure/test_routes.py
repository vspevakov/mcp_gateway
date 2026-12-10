from mcp_gateway.config import GatewayConfig
from mcp_gateway.service import Gateway
from tests.helpers.gateway import app


def test_route_contract():
    routes = app(Gateway(GatewayConfig())).routes
    expected = {
        "/readyz": {"GET", "HEAD"},
        "/healthz": {"GET", "HEAD"},
        "/internal/servers": {"GET", "HEAD"},
        "/internal/servers/{server_id}": {"GET", "HEAD"},
        "/internal/connections": {"GET", "HEAD"},
        "/internal/connections/{server_id}": {"PUT", "DELETE"},
        "/internal/approvals": {"GET", "HEAD", "POST"},
        "/internal/admin/mcp-submissions": {"POST"},
        "/internal/mcp-submissions": {"POST"},
        "/internal/admin/servers": {"GET", "HEAD"},
        "/internal/admin/servers/{server_id}/access": {"GET", "HEAD"},
        "/internal/admin/servers/{server_id}/access/{user_id}": {"PUT", "DELETE"},
        "/mcp": None,
    }
    assert len(routes) == len(expected)
    assert {r.path: getattr(r, "methods", None) for r in routes} == expected
