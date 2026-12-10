"""Память только об успешной проверке содержимого схем, без пользовательских прав."""

import asyncio
import hashlib
import json
from collections import OrderedDict


class SchemaChecks:
    def __init__(self, max_entries=128):
        self.max_entries = max_entries
        self.valid = OrderedDict()
        self.locks = {}

    async def check(self, schemas, validate):
        # В одном каталоге сотни tools часто повторяют одни и те же схемы.
        unique = {}
        for schema in schemas:
            if schema is not None:
                encoded = json.dumps(schema, sort_keys=True).encode()
                unique.setdefault(hashlib.sha256(encoded).digest(), schema)
        if not unique:
            return
        key = hashlib.sha256(b"".join(sorted(unique))).digest()
        if key in self.valid:
            self.valid.move_to_end(key)
            return
        lock, users = self.locks.get(key, (asyncio.Lock(), 0))
        self.locks[key] = (lock, users + 1)
        try:
            async with lock:
                if key in self.valid:
                    self.valid.move_to_end(key)
                    return
                await validate(list(unique.values()))
                # Ошибки и отмена не запоминаются; хранится только отпечаток успешной проверки.
                self.valid[key] = None
                while len(self.valid) > self.max_entries:
                    self.valid.popitem(last=False)
        finally:
            _, users = self.locks[key]
            if users == 1:
                del self.locks[key]
            else:
                self.locks[key] = (lock, users - 1)
