"""HTTP routes share the authentication middleware of the parent application."""

from .access import router as access
from .approvals import router as approvals
from .connections import router as connections
from .health import router as health
from .servers import router as servers
from .submissions import router as submissions


def http_routes(gateway):
    return [
        *connections.routes(gateway),
        *submissions.routes(),
        *access.routes(gateway),
        *approvals.routes(gateway),
        *health.routes(gateway),
        *servers.routes(gateway),
    ]
