"""Изолированный процесс JSON Schema. В stdout только результат, без схем и аргументов."""

import hashlib
import json
import sys
from collections import OrderedDict

from jsonschema import Draft202012Validator
from referencing import Registry


def check_schema(schema):
    if schema is None:
        return
    pending = [schema]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            for key, nested in value.items():
                if key in {"$ref", "$dynamicRef"} and not str(nested).startswith("#"):
                    raise ValueError("External references are unsupported")
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    Draft202012Validator.check_schema(schema)


class ValidatorCache:
    """LRU bounded by count and canonical schema bytes, local to one worker."""

    def __init__(self, max_entries=128, max_bytes=2 * 1024 * 1024):
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.entries = OrderedDict()
        self.size = 0

    def get(self, schema):
        # Same canonical bytes as Tool.schema_hash. Never trust a caller-supplied hash.
        encoded = json.dumps(schema, sort_keys=True).encode()
        key = hashlib.sha256(encoded).hexdigest()
        if key in self.entries:
            self.entries.move_to_end(key)
            return self.entries[key][0]
        check_schema(schema)
        validator = Draft202012Validator(schema, registry=Registry())
        size = len(encoded)
        if size <= self.max_bytes:
            while self.entries and (
                len(self.entries) >= self.max_entries or self.size + size > self.max_bytes
            ):
                _, (_, removed) = self.entries.popitem(last=False)
                self.size -= removed
            self.entries[key] = (validator, size)
            self.size += size
        return validator


def validate(cache, job):
    if "instance" in job:
        cache.get(job["schemas"][0]).validate(job["instance"])
    else:
        for schema in job["schemas"]:
            if schema is not None:
                cache.get(schema)


def main():
    cache = ValidatorCache()
    for line in sys.stdin.buffer:
        try:
            validate(cache, json.loads(line))
        except Exception:  # noqa: BLE001 -- never return diagnostics or user data
            print("invalid", flush=True)
        else:
            print("ok", flush=True)
        del line


if __name__ == "__main__":
    main()
