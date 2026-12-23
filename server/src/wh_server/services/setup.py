"""One-command client setup (CONTRACTS §4.1, §10).

``POST /api/v1/setup-tokens`` (web session) issues a single-use token behind
``curl -fsSL <WH_PUBLIC_URL>/setup/<token> | bash``. ``GET /setup/<token>``
renders ``client/install/setup.sh.tmpl`` without consuming; ``redeem`` consumes
atomically and returns a new API key for the token's user plus, if requested, a
personal persistent worker install command.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..auth.credentials import hash_token, new_api_key, new_secret, validate_label
from ..auth.principal import Principal
from ..database import Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import groups as groups_repo
from ..repos import install_tokens as install_tokens_repo
from ..repos import setup_tokens as tokens_repo
from ..repos import users as users_repo
from . import install

TTL_SECONDS = 3600
SETUP_TEMPLATE = Path("client/install/setup.sh.tmpl")

class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")

class SetupTokenCreate(_Strict):
    label: str | None = None
    worker: Literal["none", "persistent"] = "none"
    pool: bool = True

    @field_validator("label")
    @classmethod
    def _label(cls, value: str | None) -> str | None:
        return None if value is None else validate_label(value)

class SetupTokenView(BaseModel):
    token: str
    command: str
    expires_at: float
    worker: Literal["none", "persistent"]

class SetupRedeemRequest(_Strict):
    hostname: str = Field(min_length=1, max_length=253)
    label: str | None = None

    @field_validator("label")
    @classmethod
    def _label(cls, value: str | None) -> str | None:
        return None if value is None else validate_label(value)

class SetupBundle(BaseModel):
    api_key: str
    orchestrator_url: str
    worker_install_command: str | None

def setup_command(public_url: str, token: str) -> str:
    return f"curl -fsSL {public_url}/setup/{token} | bash"

async def create_token(deps: Deps, principal: Principal, req: SetupTokenCreate) -> SetupTokenView:
    if req.worker == "persistent" and await groups_repo.get_personal_group(deps.db, principal.user_id) is None:
        raise ApiError(409, "NO_PERSONAL_GROUP", "the caller has no personal worker group")
    token = new_secret()
    now = deps.clock()
    async with deps.db.transaction() as tx:
        await tokens_repo.insert_token(
            tx,
            token_id=str(uuid.uuid4()),
            token_hash=hash_token(token),
            user_id=principal.user_id,
            label=req.label,
            worker=req.worker,
            pool=req.pool and req.worker == "persistent",
            now=now,
            expires_at=now + TTL_SECONDS,
        )
    return SetupTokenView(
        token=token,
        command=setup_command(deps.config.public_url, token),
        expires_at=now + TTL_SECONDS,
        worker=req.worker,
    )

async def _owner_is_active(conn: Any, row: Row) -> bool:
    user = await users_repo.get_user(conn, row["user_id"])
    return user is not None and not user["disabled"]

async def render_setup(deps: Deps, token: str) -> str:
    """The setup script for a redeemable token (does not consume it); 404 otherwise."""
    row = await tokens_repo.get_redeemable(deps.db, hash_token(token), now=deps.clock())
    if row is None or not await _owner_is_active(deps.db, row):
        raise not_found("setup token")
    template = install.asset(deps, SETUP_TEMPLATE)
    return template.replace("{{PUBLIC_URL}}", deps.config.public_url).replace("{{TOKEN}}", token)

async def redeem(deps: Deps, token: str, req: SetupRedeemRequest) -> SetupBundle:
    """Consume a token once: new API key (+ personal worker install command); 404 when not redeemable."""
    now = deps.clock()
    api_key, api_key_hash, prefix = new_api_key()
    worker_token: str | None = None
    async with deps.db.transaction() as tx:
        row = await tokens_repo.consume(tx, hash_token(token), now=now)
        if row is None or not await _owner_is_active(tx, row):
            raise not_found("setup token")  # rolls the consume back for a disabled owner
        label = req.label or row["label"] or validate_label(f"setup {req.hostname}"[:100])
        await users_repo.insert_api_key(
            tx,
            key_id=str(uuid.uuid4()),
            user_id=row["user_id"],
            label=label,
            token_hash=api_key_hash,
            prefix=prefix,
            now=now,
        )
        if row["worker"] == "persistent":
            group = await groups_repo.get_personal_group(tx, row["user_id"])
            if group is None:
                raise ApiError(409, "NO_PERSONAL_GROUP", "the user has no personal worker group")
            worker_token = new_secret()
            await install_tokens_repo.insert_token(
                tx,
                token_id=str(uuid.uuid4()),
                token_hash=hash_token(worker_token),
                kind="persistent",
                group_id=group["id"],
                created_by=row["user_id"],
                lease_spec=None,
                pool=bool(row.get("pool", 0)),
                now=now,
                expires_at=now + install.DEFAULT_TTL_SECONDS,
            )
    return SetupBundle(
        api_key=api_key,
        orchestrator_url=deps.config.public_url,
        worker_install_command=None
        if worker_token is None
        else install.install_command(deps.config.public_url, worker_token),
    )
