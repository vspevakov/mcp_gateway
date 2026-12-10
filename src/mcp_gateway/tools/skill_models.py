"""Описания версий skills сервиса. Без сетевых запросов и изменения прав доступа."""

import hashlib
import json
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

MANIFEST_URI = "service://manifest"
MAX_MANIFEST_BYTES = 32768
MAX_SKILL_BYTES = 24576
Identifier = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
Version = Annotated[str, Field(pattern=r"^[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}$")]


class SkillDescriptor(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    id: Identifier
    version: Version
    description: str = Field(min_length=1, max_length=1000)
    content_uri: str = Field(max_length=150)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    tools: tuple[Annotated[str, Field(min_length=1, max_length=128)], ...] = Field(
        default=(), max_length=16
    )

    @model_validator(mode="after")
    def canonical_resource(self):
        if self.content_uri != f"skill://{self.id}/{self.version}":
            raise ValueError("Skill resource must have a canonical URI")
        if len(self.tools) != len(set(self.tools)):
            raise ValueError("Duplicate skill tool")
        return self


class ServiceManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    contract_version: Literal["1.0"] = "1.0"
    skills: tuple[SkillDescriptor, ...] = Field(default=(), max_length=32)

    @model_validator(mode="after")
    def unique_versions(self):
        keys = [(s.id, s.version) for s in self.skills]
        if len(keys) != len(set(keys)):
            raise ValueError("Duplicate skill version")
        return self


def digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def manifest_text(manifest: ServiceManifest) -> str:
    return json.dumps(
        manifest.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
