"""``wh-server serve`` and ``wh-server bootstrap-admin --username NAME``."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import logging
import sys
from collections.abc import Sequence

import uvicorn

from .adapters.headscale import HeadscaleHttpClient
from .adapters.tailscale import TailscaleSshTransport, TailscaleWhois
from .app import create_control_app, create_registration_app
from .background import run_background
from .auth.credentials import PasswordService, normalize_username, validate_password
from .clock import system_clock
from .config import Config, ConfigError, db_path_from_env
from .database import Database, Row
from .deps import Deps
from .services import identity


async def serve(config: Config) -> None:
    db = await Database.open(config.db_path)
    headscale = HeadscaleHttpClient.create(
        config.headscale_admin_url, config.read_headscale_api_key(), user=config.headscale_user
    )
    deps = Deps(
        db=db,
        config=config,
        tailnet=TailscaleWhois(config.tailscale_socket),
        transport=TailscaleSshTransport(config.tailscale_socket),
        headscale=headscale,
        passwords=PasswordService(),
    )
    servers = [
        uvicorn.Server(
            uvicorn.Config(
                create_control_app(deps),
                host=config.bind_host,
                port=config.api_port,
                proxy_headers=False,
                log_level="info",
            )
        ),
        uvicorn.Server(
            uvicorn.Config(
                create_registration_app(deps),
                host=config.bind_host,
                port=config.registration_port,
                proxy_headers=False,
                log_level="info",
            )
        ),
    ]
    try:
        await asyncio.gather(*(server.serve() for server in servers), run_background(deps))
    finally:
        await headscale.aclose()
        await db.close()


def prompt_new_password() -> str:
    """Ask twice without echo; raises ValueError on mismatch or a weak password."""
    first = getpass.getpass("Password: ")
    if getpass.getpass("Repeat password: ") != first:
        raise ValueError("passwords do not match")
    return validate_password(first)


async def bootstrap_admin(db_path: str, username: str, password: str) -> Row:
    passwords = PasswordService()
    db = await Database.open(db_path)
    try:
        return await identity.bootstrap_admin(
            db,
            username=username,
            display_name=username,
            password_hash=await passwords.hash(password),
            now=system_clock(),
        )
    finally:
        await db.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wh-server")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve", help="run the control API and registration listeners")
    bootstrap = commands.add_parser("bootstrap-admin", help="create the first administrator")
    bootstrap.add_argument("--username", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.command == "serve":
        try:
            config = Config.from_env()
        except ConfigError as exc:
            print(f"wh-server: {exc}", file=sys.stderr)
            return 2
        asyncio.run(serve(config))
        return 0

    try:
        username = normalize_username(args.username)
        password = prompt_new_password()
    except ValueError as exc:
        print(f"wh-server: {exc}", file=sys.stderr)
        return 2
    try:
        user = asyncio.run(bootstrap_admin(str(db_path_from_env()), username, password))
    except (identity.AlreadyBootstrapped, identity.IdentityConflict) as exc:
        print(f"wh-server: {exc}", file=sys.stderr)
        return 1
    print(f"created administrator {user['username']} ({user['id']}) and the shared group")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
