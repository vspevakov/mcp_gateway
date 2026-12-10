"""Ограничение размера ответов обоих направлений Gateway."""

import json

from gateway_common.errors import GatewayError


def bounded_result(result):
    """Проверить размер JSON-ответа в байтах перед возвратом клиенту."""
    if len(json.dumps(result, ensure_ascii=False).encode()) > 65536:
        raise GatewayError("search_result_too_large")
    return result
