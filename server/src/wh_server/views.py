"""Response models shared by several routers (CONTRACTS §4)."""

from __future__ import annotations

from pydantic import BaseModel

from .database import Row


class UserView(BaseModel):
    id: str
    username: str
    display_name: str
    is_admin: bool
    disabled: bool
    created_at: float

    @classmethod
    def of(cls, row: Row) -> UserView:
        return cls.model_validate({field: row[field] for field in cls.model_fields})


class ApiKeyView(BaseModel):
    id: str
    label: str
    prefix: str
    created_at: float
    last_used_at: float | None
    revoked_at: float | None

    @classmethod
    def of(cls, row: Row) -> ApiKeyView:
        return cls.model_validate({field: row[field] for field in cls.model_fields})


class IssuedApiKey(BaseModel):
    key: ApiKeyView
    token: str

STORAGE_MARKER = ".wh-storage"

class StorageView(BaseModel):
    id: str
    name: str
    description: str
    marker: str = STORAGE_MARKER

    @classmethod
    def of(cls, row: Row) -> StorageView:
        return cls(id=row["id"], name=row["name"], description=row["description"])
