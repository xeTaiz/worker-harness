"""Orchestrator entrypoint supervision and health probes, with fake tailscale/wh-server.

Run: cd server && uv run pytest ../deploy/tests
"""

from __future__ import annotations

import os
import signal
import stat
import subprocess
import time
from pathlib import Path

import pytest

DEPLOY = Path(__file__).resolve().parents[1]
ENTRYPOINT = DEPLOY / "orchestrator" / "entrypoint.sh"
HEALTHCHECK = DEPLOY / "orchestrator" / "healthcheck.sh"


def executable(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


@pytest.fixture
def box(tmp_path):
    """FAKE_STATE: what `tailscale status --json` reports; FAKE_IP: `tailscale ip -4` output."""
    bin_dir = tmp_path / "bin"
    executable(bin_dir / "tailscaled", "#!/bin/bash\nexec sleep 300\n")
    executable(
        bin_dir / "tailscale",
        "#!/bin/bash\n"
        'for a in "$@"; do\n'
        '  case "$a" in\n'
        '    status) printf \'{"BackendState": "%s"}\\n\' "$FAKE_STATE"; exit 0 ;;\n'
        '    ip) [ -n "${FAKE_IP:-}" ] && echo "$FAKE_IP"; exit 0 ;;\n'
        '    up) exit "${FAKE_UP_EXIT:-0}" ;;\n'
        "  esac\n"
        "done\n",
    )
    executable(bin_dir / "wh-server", "#!/bin/bash\nexec sleep 300\n")
    executable(bin_dir / "curl", '#!/bin/bash\nexit "${FAKE_CURL_EXIT:-0}"\n')
    state = tmp_path / "ts-state"
    state.mkdir()
    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "HOME": str(tmp_path),
        "TS_LOGIN_SERVER": "https://hs.example",
        "TS_AUTHKEY_FILE": str(tmp_path / "authkey"),
        "TS_STATE_DIR": str(state),
        "WH_TAILSCALE_SOCKET": str(tmp_path / "run" / "ts.sock"),
        "WH_DB_PATH": str(tmp_path / "db" / "wh.sqlite"),
        "WH_TAILNET_READY_FILE": str(tmp_path / "ready" / "tailnet-ready"),
        "TS_UP_TIMEOUT": "5",
    }
    return {"tmp": tmp_path, "env": env, "state": state, "ready": tmp_path / "ready" / "tailnet-ready"}


def start(box, **env: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        ["bash", str(ENTRYPOINT)], env={**box["env"], **env},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True,
    )


def stop(process: subprocess.Popen[str]) -> str:
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
    output, _ = process.communicate(timeout=30)
    return output


def test_rejected_identity_without_authkey_exits_nonzero(box):
    # Saved identity exists, Headscale no longer accepts it, no pre-auth key.
    (box["state"] / "tailscaled.state").write_text("{}")
    process = start(box, FAKE_STATE="NeedsLogin")
    try:
        code = process.wait(timeout=60)
    finally:
        output = stop(process)
    assert code != 0
    assert "Tailnet bootstrap failed" in output
    assert not box["ready"].exists()


def test_successful_join_writes_readiness_and_keeps_serving(box):
    (box["state"] / "tailscaled.state").write_text("{}")
    box["ready"].parent.mkdir(parents=True)
    box["ready"].write_text("stale from a previous run\n")
    process = start(box, FAKE_STATE="Running", FAKE_IP="100.64.0.7")
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not (
            box["ready"].exists() and box["ready"].read_text().strip() == "100.64.0.7"
        ):
            time.sleep(0.1)
        assert box["ready"].read_text().strip() == "100.64.0.7"
        time.sleep(0.5)
        assert process.poll() is None  # a finished bootstrap does not end the container
    finally:
        stop(process)


def health(box, mode: str, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["bash", str(HEALTHCHECK), mode], env={**box["env"], **env},
                          capture_output=True, text=True, timeout=30)


def test_healthcheck_separates_liveness_from_tailnet_readiness(box):
    assert health(box, "live", FAKE_STATE="NeedsLogin").returncode == 0
    not_joined = health(box, "ready", FAKE_STATE="Running")
    assert not_joined.returncode == 1 and "bootstrap" in not_joined.stdout
    box["ready"].parent.mkdir(parents=True)
    box["ready"].write_text("100.64.0.7\n")
    assert health(box, "ready", FAKE_STATE="Running").returncode == 0
    logged_out = health(box, "ready", FAKE_STATE="NeedsLogin")
    assert logged_out.returncode == 1 and "NeedsLogin" in logged_out.stdout
    assert health(box, "live", FAKE_CURL_EXIT="7").returncode == 1
