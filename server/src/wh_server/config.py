"""Process configuration from the environment (CONTRACTS §1)."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_DB_PATH = "/var/lib/wh/wh.sqlite"
DEFAULT_ASSETS_DIR = "/opt/wh/assets"
LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


class ConfigError(RuntimeError):
    """The environment does not describe a usable server configuration."""


@dataclass(frozen=True)
class Config:
    db_path: Path
    public_url: str
    web_origin: str
    web_dir: Path | None
    tailscale_socket: str
    headscale_url: str
    headscale_api_key_file: Path
    headscale_user: str
    worker_image: str | None
    trusted_proxy_hops: int
    assets_dir: Path
    # ``WH_TUNNEL_DOMAIN``: tunnels are served on ``<label>.<tunnel_domain>`` (CONTRACTS §4.7).
    tunnel_domain: str
    api_port: int = 12889
    registration_port: int = 12888
    bind_host: str = "0.0.0.0"
    # ``WH_REGISTRATION_URL``: base URL workers POST ``<base>/register`` to over the
    # Tailnet (CONTRACTS §4.3 ``orchestrator_registration_url``).
    registration_url: str = "http://wh-orchestrator:12888"
    # ``WH_HEADSCALE_API_URL``: where the orchestrator reaches the Headscale admin
    # API (e.g. ``http://wh-headscale:8080`` on a shared Docker network). Empty:
    # ``headscale_url``, which stays the login server handed to workers.
    headscale_api_url: str = ""
    # ``WH_DERP_HOST``, ``WH_DERP_PORT`` (HTTPS), ``WH_DERP_STUN_PORT`` (UDP): the DERP relay of
    # SSH connections, served as ``/api/v1/derpmap.json``. None: no SSH access.
    derp_host: str | None = None
    derp_port: int = 443
    derp_stun_port: int = 3478

    @property
    def headscale_admin_url(self) -> str:
        return self.headscale_api_url or self.headscale_url

    @property
    def web_origin_is_loopback(self) -> bool:
        return (urlsplit(self.web_origin).hostname or "") in LOOPBACK_HOSTS

    def tunnel_origin(self, label: str) -> str:
        """Browser origin of the tunnel ``label``: scheme and port follow ``WH_PUBLIC_URL``."""
        parts = urlsplit(self.public_url)
        port = f":{parts.port}" if parts.port is not None else ""
        return f"{parts.scheme}://{label}.{self.tunnel_domain}{port}"

    def read_headscale_api_key(self) -> str:
        try:
            key = self.headscale_api_key_file.read_text().strip()
        except OSError as exc:
            raise ConfigError(f"cannot read WH_HEADSCALE_API_KEY_FILE: {exc}") from exc
        if not key:
            raise ConfigError("WH_HEADSCALE_API_KEY_FILE is empty")
        return key

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        env = os.environ if env is None else env
        public_url = _base_url(_required(env, "WH_PUBLIC_URL"), "WH_PUBLIC_URL")
        web_origin = parse_origin(env.get("WH_WEB_ORIGIN", "").strip() or public_url)
        web_dir = env.get("WH_WEB_DIR", "").strip()
        return cls(
            db_path=db_path_from_env(env),
            public_url=public_url,
            web_origin=web_origin,
            web_dir=Path(web_dir) if web_dir else None,
            tailscale_socket=env.get("WH_TAILSCALE_SOCKET", "").strip()
            or "/var/run/tailscale/tailscaled.sock",
            headscale_url=_base_url(_required(env, "WH_HEADSCALE_URL"), "WH_HEADSCALE_URL"),
            headscale_api_key_file=Path(_required(env, "WH_HEADSCALE_API_KEY_FILE")),
            headscale_user=env.get("WH_HEADSCALE_USER", "").strip() or "wh",
            worker_image=env.get("WH_WORKER_IMAGE", "").strip() or None,
            trusted_proxy_hops=_int(env, "WH_TRUSTED_PROXY_HOPS", 0, 0, 8),
            assets_dir=Path(env.get("WH_ASSETS_DIR", "").strip() or DEFAULT_ASSETS_DIR),
            tunnel_domain=parse_tunnel_domain(
                env.get("WH_TUNNEL_DOMAIN", "").strip()
                or f"t.{urlsplit(public_url).hostname or ''}",
                web_origin=web_origin,
            ),
            api_port=_int(env, "WH_API_PORT", 12889, 1, 65535),
            registration_port=(registration_port := _int(env, "WH_REGISTRATION_PORT", 12888, 1, 65535)),
            registration_url=_base_url(
                env.get("WH_REGISTRATION_URL", "").strip()
                or f"http://wh-orchestrator:{registration_port}",
                "WH_REGISTRATION_URL",
            ),
            headscale_api_url=_base_url(api_url, "WH_HEADSCALE_API_URL")
            if (api_url := env.get("WH_HEADSCALE_API_URL", "").strip())
            else "",
            derp_host=parse_derp_host(derp_host)
            if (derp_host := env.get("WH_DERP_HOST", "").strip())
            else None,
            derp_port=_int(env, "WH_DERP_PORT", 443, 1, 65535),
            derp_stun_port=_int(env, "WH_DERP_STUN_PORT", 3478, 1, 65535),
        )


def db_path_from_env(env: Mapping[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    return Path(env.get("WH_DB_PATH", "").strip() or DEFAULT_DB_PATH)


def parse_origin(raw: str) -> str:
    """Normalize an exact browser origin; https required except on loopback."""
    parts = urlsplit(raw)
    if (
        parts.scheme not in {"https", "http"}
        or not parts.netloc
        or parts.path not in {"", "/"}
        or parts.query
        or parts.fragment
    ):
        raise ConfigError("WH_WEB_ORIGIN must be an origin like https://wh.example")
    if parts.scheme == "http" and (parts.hostname or "") not in LOOPBACK_HOSTS:
        raise ConfigError("WH_WEB_ORIGIN must use https except for loopback development")
    return f"{parts.scheme}://{parts.netloc}"


def _is_dns_name(name: str) -> bool:
    """A lowercase DNS name with at least two labels; no IP address, no port."""
    labels = name.split(".")
    return (
        len(labels) >= 2
        and all(_DNS_LABEL.fullmatch(label) for label in labels)
        and not labels[-1].isdecimal()
    )

def parse_derp_host(raw: str) -> str:
    host = raw.lower().rstrip(".")
    if not _is_dns_name(host):
        raise ConfigError("WH_DERP_HOST must be a DNS name like derp.example, without scheme or port")
    return host

def parse_tunnel_domain(raw: str, *, web_origin: str) -> str:
    """Normalize ``WH_TUNNEL_DOMAIN``: a DNS name (no IP, no port) that does not contain the
    control origin's host, so the control UI can never be mistaken for a tunnel host."""
    domain = raw.strip().lower().rstrip(".")
    if not _is_dns_name(domain):
        raise ConfigError(
            "WH_TUNNEL_DOMAIN must be a DNS name like t.wh.example "
            "(set it explicitly when WH_PUBLIC_URL uses an IP address)"
        )
    control_host = urlsplit(web_origin).hostname or ""
    if control_host == domain or control_host.endswith(f".{domain}"):
        raise ConfigError("WH_TUNNEL_DOMAIN must not contain the WH_WEB_ORIGIN host")
    return domain


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} must be set")
    return value


def _base_url(raw: str, name: str) -> str:
    parts = urlsplit(raw)
    if parts.scheme not in {"https", "http"} or not parts.netloc or parts.query or parts.fragment:
        raise ConfigError(f"{name} must be an http(s) base URL")
    return raw.rstrip("/")


def _int(env: Mapping[str, str], name: str, default: int, low: int, high: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    if not raw.isdecimal() or not low <= int(raw) <= high:
        raise ConfigError(f"{name} must be an integer from {low} to {high}")
    return int(raw)
