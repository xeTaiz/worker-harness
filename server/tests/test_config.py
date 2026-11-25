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
