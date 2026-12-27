"""Worker install tokens, the installer script and the redeemed bundle (CONTRACTS §4.2/§4.3, ARCHITECTURE §13).

Tokens are single use and stored hashed. ``GET /install/<token>`` renders the
installer without consuming; ``redeem`` consumes atomically and mints a
short-lived pre-auth key for the group's tag (or an ephemeral one plus a local
lease for ephemeral personal installs).
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ..auth.credentials import hash_token, new_secret
from ..auth.principal import Principal
from ..database import Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import groups as groups_repo
from ..repos import install_tokens as tokens_repo
from ..repos import storages as storages_repo
from ..repos import users as users_repo
from ..repos import workers as workers_repo
from ..tailnet_tags import EPHEMERAL_TAG, pool_tag
from ..views import StorageView
from . import leases as leases_service

DEFAULT_TTL_SECONDS = 3600
MAX_TTL_SECONDS = 7 * 24 * 3600
PERSISTENT_KEY_SECONDS = 3600
INSTALL_TEMPLATE = Path("worker/install/install.sh.tmpl")
START_SCRIPT = Path("worker/start-wh.sh")
SERVICE_TEMPLATE = Path("worker/install/wh-worker.service.tmpl")
POOL_SERVICE_TEMPLATE = Path("worker/install/wh-worker-pool.service.tmpl")
POOL_WATCH_SCRIPT = Path("worker/wh-pool-watch.py")

class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")

class GroupInstallTokenCreate(_Strict):
    ttl_seconds: int = Field(default=DEFAULT_TTL_SECONDS, ge=60, le=MAX_TTL_SECONDS)

class PersonalInstallTokenCreate(_Strict):
    kind: Literal["persistent", "ephemeral"]
    ttl_seconds: int = Field(default=DEFAULT_TTL_SECONDS, ge=60, le=MAX_TTL_SECONDS)
    lease: leases_service.LeaseSpec | None = None
    pool: bool = True

    @model_validator(mode="after")
    def _lease_matches_kind(self) -> PersonalInstallTokenCreate:
        if self.kind == "ephemeral":
            if self.lease is None or self.lease.launcher != "local":
                raise ValueError("ephemeral installs need a lease with launcher 'local'")
            self.pool = False
        elif self.lease is not None:
            raise ValueError("persistent installs take no lease")
        return self

class RedeemRequest(_Strict):
    hostname: str = Field(min_length=1, max_length=253)
    machine_id_hash: str | None = Field(default=None, max_length=128)

class InstallTokenView(BaseModel):
    token: str
    command: str
    expires_at: float
    kind: Literal["persistent", "ephemeral"]
    group_id: str

def install_command(public_url: str, token: str) -> str:
    return f"curl -fsSL {public_url}/install/{token} | bash"

async def _issue(
    deps: Deps,
    *,
    group_id: str,
    kind: str,
    created_by: str,
    ttl_seconds: int,
    lease_spec: dict[str, Any] | None,
    pool: bool = False,
) -> InstallTokenView:
    token = new_secret()
    now = deps.clock()
    async with deps.db.transaction() as tx:
        await tokens_repo.insert_token(
            tx,
            token_id=str(uuid.uuid4()),
            token_hash=hash_token(token),
            kind=kind,
            group_id=group_id,
            created_by=created_by,
            lease_spec=lease_spec,
            now=now,
            expires_at=now + ttl_seconds,
            pool=pool,
        )
    return InstallTokenView(
        token=token,
        command=install_command(deps.config.public_url, token),
        expires_at=now + ttl_seconds,
        kind=kind,  # type: ignore[arg-type]
        group_id=group_id,
    )

async def create_group_token(
    deps: Deps, admin: Principal, group_id: str, req: GroupInstallTokenCreate
) -> InstallTokenView:
    """Persistent installer for a shared/named group (personal groups use the personal route)."""
    group = await groups_repo.get_group(deps.db, group_id)
    if group is None:
        raise not_found("group")
    if group["kind"] == "personal":
        raise ApiError(409, "PERSONAL_GROUP", "personal workers are installed by their owner")
    return await _issue(
        deps, group_id=group_id, kind="persistent", created_by=admin.user_id,
        ttl_seconds=req.ttl_seconds, lease_spec=None,
    )

async def create_personal_token(
    deps: Deps, principal: Principal, req: PersonalInstallTokenCreate
) -> InstallTokenView:
    group = await groups_repo.get_personal_group(deps.db, principal.user_id)
    if group is None:
        raise ApiError(409, "NO_PERSONAL_GROUP", "the caller has no personal worker group")
    return await _issue(
        deps,
        group_id=group["id"],
        kind=req.kind,
        created_by=principal.user_id,
        ttl_seconds=req.ttl_seconds,
        lease_spec=None if req.lease is None else req.lease.model_dump(),
        pool=req.pool and req.kind == "persistent",
    )

def asset(deps: Deps, relative: Path) -> str:
    path = deps.config.assets_dir / relative
    try:
        return path.read_text()
    except OSError as exc:
        raise ApiError(503, "ASSET_MISSING", f"installer asset {relative} is unavailable") from exc

async def render_installer(deps: Deps, token: str) -> str:
    """The installer script for a redeemable token (does not consume it); 404 otherwise."""
    row = await tokens_repo.get_redeemable(deps.db, hash_token(token), now=deps.clock())
    if row is None:
        raise not_found("install token")
    template = asset(deps, INSTALL_TEMPLATE)
    return (
        template.replace("{{PUBLIC_URL}}", deps.config.public_url)
        .replace("{{TOKEN}}", token)
        .replace("{{KIND}}", row["kind"])
    )

async def _creator_is_active(deps: Deps, row: Row) -> bool:
    user = await users_repo.get_user(deps.db, row["created_by"])
    return user is not None and not user["disabled"]

async def redeem(deps: Deps, token: str, req: RedeemRequest) -> dict[str, Any]:
    """Consume a token once and return the ``InstallBundle``; 404 for unknown, used or expired tokens."""
    files = {
        "start-wh.sh": asset(deps, START_SCRIPT),
        "wh-worker.service": asset(deps, SERVICE_TEMPLATE),
    }
    if deps.config.worker_image is None:
        raise ApiError(503, "WORKER_IMAGE_UNSET", "WH_WORKER_IMAGE is not configured")
    now = deps.clock()
    token_hash = hash_token(token)
    preview = await tokens_repo.get_redeemable(deps.db, token_hash, now=now)
    if preview is None or not await _creator_is_active(deps, preview):
        raise not_found("install token")
    group = await groups_repo.get_group(deps.db, preview["group_id"])
    if group is None:
        raise not_found("install token")
    ephemeral = preview["kind"] == "ephemeral"
    tag = EPHEMERAL_TAG if ephemeral else group["tailnet_tag"]
    # Make sure the tag exists in the policy before a node joins with it (idempotent). Tags are
    # ensured here, lazily, rather than when users or groups are created (CONTRACTS §3).
    await deps.headscale.ensure_tag(tag)

    # Mint the key before consuming so a Headscale failure (502) does not burn the token; a
    # losing concurrent redeem leaves only an unused single-use key that expires on its own.
    include_pool = (not ephemeral) and group["kind"] == "personal" and bool(preview.get("pool"))
    pool_authkey: str | None = None
    pool_tag_name: str | None = None
    if include_pool:
        owner = await users_repo.get_user(deps.db, preview["created_by"])
        if owner is None or owner["disabled"]:
            raise not_found("install token")
        pool_tag_name = pool_tag(owner["username"])
        files["wh-worker-pool.service"] = asset(deps, POOL_SERVICE_TEMPLATE)
        files["wh-pool-watch.py"] = asset(deps, POOL_WATCH_SCRIPT)

    if ephemeral:
        lease_spec = leases_service.LeaseSpec.model_validate(preview["lease_spec"])
        authkey = await deps.headscale.create_preauth_key(
            tags=[tag], ephemeral=True, reusable=False, expires_in_seconds=lease_spec.max_pending_seconds,
        )
    else:
        authkey = await deps.headscale.create_preauth_key(
            tags=[tag], ephemeral=False, reusable=False, expires_in_seconds=PERSISTENT_KEY_SECONDS
        )
    if include_pool and pool_tag_name is not None:
        await deps.headscale.ensure_tag(pool_tag_name)
        pool_authkey = await deps.headscale.create_preauth_key(
            tags=[pool_tag_name], ephemeral=False, reusable=False, expires_in_seconds=PERSISTENT_KEY_SECONDS
        )

    lease: dict[str, Any] | None = None
    lease_token: str | None = None
    async with deps.db.transaction() as tx:
        row = await tokens_repo.consume(tx, token_hash, now=now)
        if row is None:
            raise not_found("install token")
        if ephemeral:
            lease, lease_token = await leases_service.create_local_lease_for_install(
                deps, tx, owner_user_id=row["created_by"], actor_id=f"install_token:{row['id']}",
                spec=row["lease_spec"], now=now,
            )
            await tokens_repo.set_worker(tx, row["id"], lease["worker_id"])
        required = await storages_repo.list_group_storages(tx, row["group_id"])

    if lease is not None:
        worker_kind = "ephemeral"
        worker_id = lease["worker_id"]
        worker_name = lease["spec"]["name"]
    else:
        # The server assigns the persistent worker's id; the row is created on first registration.
        worker_kind = "personal" if group["kind"] == "personal" else "shared"
        worker_id = str(uuid.uuid4())
        worker_name = req.hostname
    bundle: dict[str, Any] = {
        "authkey": authkey,
        "tags": [tag],
        "login_server": deps.config.headscale_url,
        "orchestrator_registration_url": deps.config.registration_url,
        "worker_kind": worker_kind,
        "group_id": group["id"],
        "worker_id": worker_id,
        "worker_name": worker_name,
        "hostname": workers_repo.worker_hostname(worker_kind, worker_id),
        "image": deps.config.worker_image,
        "required_storages": [StorageView.of(storage).model_dump() for storage in required],
        "files": files,
    }
    if include_pool and pool_authkey is not None and pool_tag_name is not None:
        pool_worker_id = str(uuid.uuid4())
        bundle["pool"] = {
            "authkey": pool_authkey,
            "tags": [pool_tag_name],
            "worker_kind": "pool",
            "worker_id": pool_worker_id,
            "worker_name": f"{worker_name}-pool",
            "hostname": workers_repo.worker_hostname("pool", pool_worker_id),
        }
    if ephemeral:
        bundle["lease_token"] = lease_token
        bundle["lease"] = lease
    return bundle

