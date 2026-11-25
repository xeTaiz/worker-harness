from __future__ import annotations

from pathlib import Path

import httpx

from conftest import PUBLIC_URL, make_config
from wh_server.app import create_control_app
from wh_server.deps import Deps


async def test_web_dir_served_at_root_and_admin(tmp_path: Path, deps: Deps) -> None:
    web = tmp_path / "web"
    (web / "admin").mkdir(parents=True)
    (web / "index.html").write_text("board")
    (web / "admin" / "index.html").write_text("admin")
    deps.config = make_config(tmp_path, web_dir=web)
    transport = httpx.ASGITransport(app=create_control_app(deps))
    async with httpx.AsyncClient(transport=transport, base_url=PUBLIC_URL) as client:
        assert (await client.get("/")).text == "board"
        assert (await client.get("/admin/")).text == "admin"
        assert (await client.get("/api/v1/health")).json() == {"status": "ok"}


async def test_missing_web_dir_is_skipped(tmp_path: Path, deps: Deps) -> None:
    deps.config = make_config(tmp_path, web_dir=tmp_path / "absent")
    transport = httpx.ASGITransport(app=create_control_app(deps))
    async with httpx.AsyncClient(transport=transport, base_url=PUBLIC_URL) as client:
        assert (await client.get("/")).status_code == 404
