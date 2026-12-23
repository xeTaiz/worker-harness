from __future__ import annotations

from pathlib import Path

import pytest

from wh_server.config import Config, ConfigError

BASE = {
    "WH_PUBLIC_URL": "https://wh.example/",
    "WH_HEADSCALE_URL": "https://hs.example",
    "WH_HEADSCALE_API_KEY_FILE": "/run/secrets/hs",
}


def test_defaults_and_derived_values() -> None:
    config = Config.from_env(BASE)
    assert config.public_url == "https://wh.example"
    assert config.web_origin == "https://wh.example"
    assert config.db_path == Path("/var/lib/wh/wh.sqlite")
    assert config.assets_dir == Path("/opt/wh/assets")
    assert (config.api_port, config.registration_port, config.trusted_proxy_hops) == (12889, 12888, 0)
    assert config.web_dir is None
    assert not config.web_origin_is_loopback


@pytest.mark.parametrize(
    "override",
    [
        {"WH_PUBLIC_URL": ""},
        {"WH_HEADSCALE_URL": ""},
        {"WH_WEB_ORIGIN": "http://wh.example"},
        {"WH_WEB_ORIGIN": "https://wh.example/path"},
        {"WH_TRUSTED_PROXY_HOPS": "9"},
        {"WH_API_PORT": "x"},
    ],
)
def test_invalid_environment_is_rejected(override: dict[str, str]) -> None:
    with pytest.raises(ConfigError):
        Config.from_env({**BASE, **override})


def test_http_origin_allowed_only_on_loopback() -> None:
    config = Config.from_env({**BASE, "WH_WEB_ORIGIN": "http://127.0.0.1:8080"})
    assert config.web_origin == "http://127.0.0.1:8080"
    assert config.web_origin_is_loopback


def test_headscale_api_key_file(tmp_path: Path) -> None:
    key_file = tmp_path / "key"
    config = Config.from_env({**BASE, "WH_HEADSCALE_API_KEY_FILE": str(key_file)})
    with pytest.raises(ConfigError):
        config.read_headscale_api_key()
    key_file.write_text("  secret\n")
    assert config.read_headscale_api_key() == "secret"


def test_derp_relay() -> None:
    assert Config.from_env(BASE).derp_host is None
    config = Config.from_env({**BASE, "WH_DERP_HOST": "DERP.Example."})
    assert (config.derp_host, config.derp_port, config.derp_stun_port) == ("derp.example", 443, 3478)
    config = Config.from_env({
        **BASE, "WH_DERP_HOST": "derp.example", "WH_DERP_PORT": "8443", "WH_DERP_STUN_PORT": "3479",
    })
    assert (config.derp_port, config.derp_stun_port) == (8443, 3479)

@pytest.mark.parametrize("host", ["https://derp.example", "derp.example:443", "10.0.0.1"])
def test_invalid_derp_host_is_rejected(host: str) -> None:
    with pytest.raises(ConfigError):
        Config.from_env({**BASE, "WH_DERP_HOST": host})

def test_tunnel_domain_default_and_origins() -> None:
    config = Config.from_env(BASE)
    assert config.tunnel_domain == "t.wh.example"
    assert config.tunnel_origin("0123456789ab") == "https://0123456789ab.t.wh.example"
    explicit = Config.from_env({**BASE, "WH_TUNNEL_DOMAIN": "T.Tunnels.Example."})
    assert explicit.tunnel_domain == "t.tunnels.example"
    local = Config.from_env({
        **BASE, "WH_PUBLIC_URL": "http://127.0.0.1:8080", "WH_TUNNEL_DOMAIN": "t.localhost",
    })
    assert local.tunnel_origin("0123456789ab") == "http://0123456789ab.t.localhost:8080"


@pytest.mark.parametrize(
    "env",
    [
        {"WH_PUBLIC_URL": "http://127.0.0.1:8080"},  # no DNS name to derive a default from
        {"WH_TUNNEL_DOMAIN": "localhost"},
        {"WH_TUNNEL_DOMAIN": "10.0.0.1"},
        {"WH_TUNNEL_DOMAIN": "t.example:443"},
        {"WH_TUNNEL_DOMAIN": "wh.example"},  # would swallow the control host
        {"WH_TUNNEL_DOMAIN": "example"},
    ],
)
def test_invalid_tunnel_domain_is_rejected(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError):
        Config.from_env({**BASE, **env})
