"""Временный ключ только для тестов; учётных данных окружения развёртывания здесь нет."""

import time
from uuid import uuid4

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

PRIVATE = rsa.generate_private_key(public_exponent=65537, key_size=2048)
PUBLIC = (
    PRIVATE.public_key()
    .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    .decode()
)


def headers(owner="alice", selection=None, **overrides):
    now = int(time.time())
    claims = {
        "iss": "agent-core",
        "aud": "mcp-gateway",
        "sub": owner,
        "iat": now,
        "nbf": now,
        "exp": now + 60,
        "jti": str(uuid4()),
        "contract": "core-gateway-v1",
        "selection": selection or {},
        **overrides,
    }
    return {
        "Authorization": "Bearer "
        + jwt.encode(claims, PRIVATE, algorithm="RS256", headers={"kid": "core-v1"})
    }
