"""Invite redemption: ``POST /api/v1/enroll`` (CONTRACTS §4.1)."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..auth.credentials import validate_label, validate_password
from ..deps import Deps, get_deps
from ..errors import ApiError
from ..services import identity
from ..views import ApiKeyView, IssuedApiKey, UserView

router = APIRouter(prefix="/api/v1", tags=["auth"])


class EnrollRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    invite_code: str = Field(min_length=1, max_length=256)
    label: str
    password: str | None = None

    @field_validator("label")
    @classmethod
    def _label(cls, value: str) -> str:
        return validate_label(value)

    @field_validator("password")
    @classmethod
    def _password(cls, value: str | None) -> str | None:
        return None if value is None else validate_password(value)


class EnrollResponse(BaseModel):
    user: UserView
    api_key: IssuedApiKey
    orchestrator_url: str


@router.post("/enroll", response_model=EnrollResponse)
async def enroll(payload: EnrollRequest, deps: Deps = Depends(get_deps)) -> EnrollResponse:
    password_hash = None if payload.password is None else await deps.passwords.hash(payload.password)
    try:
        user, key, token = await identity.enroll(
            deps.db,
            invite_code=payload.invite_code,
            label=payload.label,
            password_hash=password_hash,
            now=deps.clock(),
        )
    except identity.InvalidInvite as exc:
        raise ApiError(401, "INVALID_INVITE", str(exc)) from exc
    return EnrollResponse(
        user=UserView.of(user),
        api_key=IssuedApiKey(key=ApiKeyView.of(key), token=token),
        orchestrator_url=deps.config.public_url,
    )
