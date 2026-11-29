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
STORAGE_CONTAINER_ROOT = "/data"
# A storage's name is its directory inside every worker container (CONTRACTS §7).
STORAGE_NAME_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"

def storage_container_path(name: str) -> str:
    """Canonical path of a storage inside worker containers: ``/data/<name>``."""
    return f"{STORAGE_CONTAINER_ROOT}/{name}"

def storage_path_ok(name: str, path: str) -> bool:
    return path.rstrip("/") == storage_container_path(name)

def storage_path_error(name: str, path: str) -> str:
    return f"storage {name} at {path}, expected {storage_container_path(name)}"

class StorageView(BaseModel):
    id: str
    name: str
    description: str
    container_path: str
    marker: str = STORAGE_MARKER

    @classmethod
    def of(cls, row: Row) -> StorageView:
        return cls(
            id=row["id"], name=row["name"], description=row["description"],
            container_path=storage_container_path(row["name"]),
        )
