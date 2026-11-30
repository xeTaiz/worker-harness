"""One-command client setup (CONTRACTS §4.1): issue (web session), script (not consuming), redeem."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from ..auth.principal import Principal, require_web_user
from ..deps import Deps, get_deps
from ..services import setup

router = APIRouter(tags=["setup"])

@router.post("/api/v1/setup-tokens", response_model=setup.SetupTokenView)
async def create_setup_token(
    payload: setup.SetupTokenCreate,
    principal: Principal = Depends(require_web_user),
    deps: Deps = Depends(get_deps),
) -> setup.SetupTokenView:
    return await setup.create_token(deps, principal, payload)

# ``curl -fsSL <WH_PUBLIC_URL>/setup/<token> | bash``
@router.get("/setup/{token}")
async def setup_script(token: str, deps: Deps = Depends(get_deps)) -> PlainTextResponse:
    script = await setup.render_setup(deps, token)
    return PlainTextResponse(script, media_type="text/x-shellscript", headers={"Cache-Control": "no-store"})

@router.post("/api/v1/setup/{token}/redeem", response_model=setup.SetupBundle)
async def redeem(
    token: str, payload: setup.SetupRedeemRequest, deps: Deps = Depends(get_deps)
) -> setup.SetupBundle:
    return await setup.redeem(deps, token, payload)
