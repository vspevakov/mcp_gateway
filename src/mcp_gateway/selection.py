"""Ограничения пользователя могут только сужать права Gateway, выданные администратором."""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator

ServerId = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,31}$")]
SkillId = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,100}$")]
SELECTION_HEADER = "X-Assistant-Capabilities"


class CapabilitySelection(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    disabled_servers: list[ServerId] = Field(default_factory=list, max_length=64)
    disabled_skills: list[SkillId] = Field(default_factory=list, max_length=64)

    @field_validator("disabled_servers", "disabled_skills")
    @classmethod
    def canonical(cls, value):
        return sorted(set(value))


def selection_data(value):
    return CapabilitySelection.model_validate(value or {}).model_dump(mode="json")
