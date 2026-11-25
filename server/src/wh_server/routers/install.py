"""Public installer endpoints (CONTRACTS §4.3): the script (not consuming) and single-use redeem."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from ..deps import Deps, get_deps
from ..services import install

router = APIRouter(tags=["install"])

async def _installer(token: str, deps: Deps) -> PlainTextResponse:
    script = await install.render_installer(deps, token)
    return PlainTextResponse(
        script, media_type="text/x-shellscript", headers={"Cache-Control": "no-store"}
    )

# ``curl -fsSL <WH_PUBLIC_URL>/install/<token> | bash`` (the install command) and the API alias.
@router.get("/install/{token}")
async def installer(token: str, deps: Deps = Depends(get_deps)) -> PlainTextResponse:
    return await _installer(token, deps)

@router.get("/api/v1/install/{token}")
async def installer_api(token: str, deps: Deps = Depends(get_deps)) -> PlainTextResponse:
    return await _installer(token, deps)

@router.post("/api/v1/install/{token}/redeem")
async def redeem(
    token: str, payload: install.RedeemRequest, deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await install.redeem(deps, token, payload)
