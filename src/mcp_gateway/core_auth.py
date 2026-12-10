"""Контекст пользователя, подписанный Core. Заголовки идентификации от вызывающей стороны не являются доверенными."""

import jwt
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key
from starlette.requests import Request
from starlette.responses import JSONResponse

from mcp_gateway.selection import CapabilitySelection


class CoreAuth:
    @staticmethod
    def validate_key(value):
        try:
            key = load_pem_public_key(value.encode())
            if not isinstance(key, RSAPublicKey) or key.key_size < 2048:
                raise ValueError
            return key
        except (ValueError, TypeError):
            raise ValueError(
                "Gateway requires a core RSA public key of at least 2048 bits"
            ) from None

    def __init__(
        self, app, *, public_key, key_id, issuer, audience, admin_audience="mcp-gateway-admin"
    ):
        self.app = app
        self.key = self.validate_key(public_key)
        if not all((key_id, issuer, audience)):
            raise ValueError("Core token identity required")
        if not admin_audience or admin_audience == audience:
            raise ValueError("Admin audience must differ from agent audience")
        self.key_id, self.issuer, self.audience = key_id, issuer, audience
        self.admin_audience = admin_audience

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].startswith(("/mcp", "/internal")):
            admin_request = scope["path"] == "/internal/admin" or scope["path"].startswith(
                "/internal/admin/"
            )
            try:
                supplied = Request(scope).headers.get("Authorization", "")
                if not supplied.startswith("Bearer ") or len(supplied) > 16384:
                    raise ValueError
                token = supplied[7:]
                header = jwt.get_unverified_header(token)
                if header.get("alg") != "RS256" or header.get("kid") != self.key_id:
                    raise ValueError
                claims = jwt.decode(
                    token,
                    self.key,
                    algorithms=["RS256"],
                    issuer=self.issuer,
                    audience=self.admin_audience if admin_request else self.audience,
                    options={
                        "strict_aud": True,
                        "require": [
                            "iss",
                            "aud",
                            "sub",
                            "iat",
                            "nbf",
                            "exp",
                            "jti",
                            "contract",
                            "selection",
                        ],
                    },
                )
                owner = claims["sub"]
                if (
                    not isinstance(owner, str)
                    or not owner.strip()
                    or len(owner) > 200
                    or not owner.isascii()
                    or any(ord(c) < 32 or ord(c) == 127 for c in owner)
                    or claims["contract"] != "core-gateway-v1"
                    or not isinstance(claims["jti"], str)
                    or not 1 <= len(claims["jti"]) <= 100
                    or any(type(claims[k]) is not int for k in ("iat", "nbf", "exp"))
                    or not 0 < claims["exp"] - claims["iat"] <= 300
                    or claims["nbf"] != claims["iat"]
                ):
                    raise ValueError
                conversation = claims.get("conversation_id")
                if conversation is not None:
                    from uuid import UUID

                    if not isinstance(conversation, str):
                        raise ValueError
                    conversation = str(UUID(conversation))
                approval_ui = claims.get("approval_ui", False)
                if type(approval_ui) is not bool:
                    raise ValueError
                selection = CapabilitySelection.model_validate(claims["selection"])
                permissions = claims.get("permissions", []) if admin_request else []
                if not isinstance(permissions, list) or not all(
                    isinstance(p, str) for p in permissions
                ):
                    raise ValueError
                access_admin = admin_request and "mcp:access:manage" in permissions
            except (ValueError, TypeError, KeyError, jwt.PyJWTError):
                await JSONResponse({"error": "unauthorized"}, 401)(scope, receive, send)
                return
            if admin_request and not access_admin:
                await JSONResponse({"error": "forbidden"}, 403)(scope, receive, send)
                return
            scope.setdefault("state", {}).update(
                core_owner=owner,
                core_connection_ui=claims.get("connection_ui") is True,
                core_selection=selection,
                core_access_admin=access_admin,
                core_conversation=conversation,
                core_approval_ui=approval_ui,
            )
        # Административные полномочия не передаются внешним MCP и не дают права вызова tools.
        await self.app(scope, receive, send)
