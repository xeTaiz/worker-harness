"""Hermetic fixtures for the client setup script (fakes record argv as JSON lines)."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

TEMPLATE = Path(__file__).resolve().parents[1] / "setup.sh.tmpl"
TOKEN = "stp_ABC123"
SHA = "0123456789abcdef0123456789abcdef01234567"

# Real tools the script (and the fakes) use; nothing else from the host is on PATH,
# so a host omp/claude/bun/git can never leak into a test.
REAL_TOOLS = (
    "bash", "sh", "env", "curl", "python3", "tar", "gzip", "hostname", "mktemp", "cat", "cp", "mv", "rm",
    "mkdir", "chmod", "cmp", "dirname", "basename", "head", "tail", "touch", "uname", "grep", "date",
)

RECORD_ARGV = (
    'python3 -c \'import json, os, sys; '
    'open(os.environ["FAKE_LOG"], "a").write(json.dumps([os.path.basename(sys.argv[1])] + sys.argv[2:]) + "\\n")\' '
    '"$0" "$@"\n'
)

FAKES = {
    "omp": RECORD_ARGV + """case "$1 $2" in
  "plugin install") exit "${FAKE_OMP_INSTALL_STATUS:-0}" ;;
  "plugin list") printf '%s\\n' "${FAKE_OMP_PLUGINS:-[]}" ;;
esac
exit 0
""",
    "claude": RECORD_ARGV + 'case "$2" in add) exit "${FAKE_CLAUDE_ADD_STATUS:-0}" ;; esac\nexit 0\n',
    "bun": RECORD_ARGV + """if [ "$1" = install ]; then
  python3 -c 'import json, os; open(os.environ["FAKE_LOG"], "a").write(json.dumps(["bun-cwd", os.getcwd()]) + "\\n")'
  mkdir -p node_modules/@modelcontextprotocol/sdk && touch node_modules/.installed
  exit "${FAKE_BUN_INSTALL_STATUS:-0}"
fi
if [ "$1" = build ]; then
  [ "${FAKE_BUN_BUILD_STATUS:-0}" = 0 ] || exit "$FAKE_BUN_BUILD_STATUS"
  for outfile; do :; done
  cat "$2" >"$outfile"
fi
exit 0
""",
    "tailcat": "exit 0\n",
    "git": RECORD_ARGV + f"""if [ "$1" = clone ]; then
  [ "${{FAKE_GIT_CLONE_STATUS:-0}}" = 0 ] || exit "$FAKE_GIT_CLONE_STATUS"
  for dest; do :; done
  mkdir -p "$dest/client/src/mcp" "$dest/client/src/cli"
  echo '{{"name": "worker-harness-client"}}' >"$dest/client/package.json"
  echo 'console.log("mcp")' >"$dest/client/src/mcp/main.ts"
  printf '%s\\n' '#!/usr/bin/env bun' 'console.log("wh")' >"$dest/client/src/cli/main.ts"
  exit 0
fi
for arg; do [ "$arg" = rev-parse ] && echo {SHA}; done
exit 0
""",
}


def write_executable(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def render(public_url: str, token: str = TOKEN) -> str:
    return TEMPLATE.read_text().replace("{{PUBLIC_URL}}", public_url).replace("{{TOKEN}}", token)


class FakeOrchestrator:
    def __init__(self):
        self.requests: list[tuple[str, dict]] = []
        self.files: dict[str, bytes] = {}
        self.status = 200
        self.payload: dict = {}
        outer = self
        worker_stub = (
            "#!/bin/bash\n"
            'echo "$1" >>"$HOME/worker-installed"\n'
            'exit "${FAKE_WORKER_STATUS:-0}"\n'
        )
        bun_stub = (
            "#!/bin/bash\n"
            'mkdir -p "$HOME/.bun/bin"\n'
            f"cat >\"$HOME/.bun/bin/bun\" <<'EOF'\n#!/bin/bash\n{FAKES['bun']}EOF\n"
            'chmod +x "$HOME/.bun/bin/bun"\n'
        )

        class Handler(BaseHTTPRequestHandler):
            def _send(self, status: int, data: bytes, kind: str):
                self.send_response(status)
                self.send_header("Content-Type", kind)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, json.loads(body)))
                self._send(outer.status, json.dumps(outer.payload).encode(), "application/json")

            def do_GET(self):
                if self.path.startswith("/install/"):
                    token = self.path.rsplit("/", 1)[1]
                    script = worker_stub.replace('"$1"', token)
                    self._send(200, script.encode(), "text/x-shellscript")
                elif self.path == "/bun-install":
                    self._send(200, bun_stub.encode(), "text/x-shellscript")
                elif self.path in outer.files:
                    self._send(200, outer.files[self.path], "application/octet-stream")
                else:
                    self._send(404, b"not found", "text/plain")

            def log_message(self, format, *args):  # noqa: A002 - base class signature
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def respond(self, status: int = 200, worker: bool = False, **overrides):
        payload = {
            "api_key": "whk_secretkey1",
            "orchestrator_url": "https://orch.example:12888",
            "worker_install_command": f"curl -fsSL {self.url}/install/wtok_1 | bash" if worker else None,
        }
        payload.update(overrides)
        self.status, self.payload = status, payload


class Host:
    def __init__(self, tmp: Path):
        self.tmp = tmp
        self.home = tmp / "home"
        self.home.mkdir()
        self.fake_bin = tmp / "bin"
        self.real_bin = tmp / "realbin"
        self.fake_bin.mkdir()
        self.real_bin.mkdir()
        for tool in REAL_TOOLS:
            found = shutil.which(tool, path="/usr/bin:/bin")
            assert found, f"{tool} is needed by the tests"
            os.symlink(found, self.real_bin / tool)
        self.log = tmp / "calls.jsonl"
        self.tty = tmp / "tty"
        self.server = FakeOrchestrator()
        self.server.respond()
        self.config = self.home / ".config" / "worker-harness"
        self.secrets = self.home / ".config" / "agent-secrets"
        self.key_file = self.secrets / "worker-harness.api-key"
        self.client = self.home / ".local" / "share" / "worker-harness" / "client"
        self.wh = self.home / ".local" / "bin" / "wh"
        self.add("tailcat")

    def add(self, *names: str):
        for name in names:
            write_executable(self.fake_bin / name, "#!/bin/bash\n" + FAKES[name])

    def env(self, **extra: str) -> dict[str, str]:
        env = {
            "PATH": f"{self.fake_bin}:{self.real_bin}",
            "HOME": str(self.home),
            "USER": "tester",
            "LOGNAME": "tester",
            "LANG": "C.UTF-8",
            "FAKE_LOG": str(self.log),
            # No terminal unless a test writes answers (the real /dev/tty would block).
            "WH_SETUP_TTY": str(self.tty),
        }
        env.update(extra)
        return env

    def run(self, answers: str | None = None, token: str = TOKEN, **extra: str) -> subprocess.CompletedProcess:
        """Pipe the rendered script into bash, exactly like `curl ... | bash`."""
        if answers is None:
            self.tty.unlink(missing_ok=True)
        else:
            self.tty.write_text(answers)
        return subprocess.run(
            ["bash"], input=render(self.server.url, token), env=self.env(**extra),
            capture_output=True, text=True, timeout=60, cwd=self.tmp,
        )

    def calls(self, name: str) -> list[list[str]]:
        if not self.log.exists():
            return []
        lines = [json.loads(line) for line in self.log.read_text().splitlines() if line]
        return [call[1:] for call in lines if call[0] == name]


@pytest.fixture
def host(tmp_path: Path):
    value = Host(tmp_path)
    yield value
    value.server.server.shutdown()
    value.server.server.server_close()
