"""Shared helpers for worker tests (fakes record argv as JSON lines)."""

from __future__ import annotations

import importlib.util
import json
import re
import stat
import sys
from pathlib import Path
from types import ModuleType

WORKER_DIR = Path(__file__).resolve().parents[1]


def load_daemon() -> ModuleType:
    spec = importlib.util.spec_from_file_location("wh_worker_daemon", WORKER_DIR / "daemon" / "wh_worker_daemon.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["wh_worker_daemon"] = module
    spec.loader.exec_module(module)
    return module


def write_executable(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(content)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def read_calls(log: Path) -> list[list[str]]:
    """Each fake CLI appends `[name, *argv]` as one JSON line to $FAKE_LOG."""
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text().splitlines() if line]


def read_env_file(path: str | Path) -> dict[str, str]:
    """The container environment as Apptainer 1.4.5 and Singularity 3.8.1 read `--env-file`.

    Measured, also with SingularityCE 4.6.0: a backslash outside of quotes stays in the value
    (a shell would drop it). `$` and backticks are expanded inside the container, also after
    a backslash. In quotes, a value comes back changed if it has a backslash at the end,
    before a quote or before another backslash."""
    values = {}
    for line in Path(path).read_text().splitlines():
        name, value = line.split("=", 1)
        assert name.isidentifier() and not re.search(r"[$`]", value), f"the container would expand {line}"
        if value.startswith('"'):
            match = re.fullmatch(r'"((?:[^"\\]|\\["\\])*)"', value)
            assert match, f"not one quoted value: {line}"
            value = re.sub(r'\\(["\\])', r"\1", match[1])
            assert not re.search(r'\\(["\\]|$)', value), f"the runtimes misread {line}"
        elif value.startswith("'"):
            value = value[1:-1]
        values[name] = value
    return values

RECORD_ARGV = (
    'python3 -c \'import json, os, sys; '
    'open(os.environ["FAKE_LOG"], "a").write(json.dumps([os.path.basename(sys.argv[1])] + sys.argv[2:]) + "\\n")\' '
    '"$0" "$@"\n'
)


def hermetic_env(tmp_path: Path, fake_bin: Path, **extra: str) -> dict[str, str]:
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    env = {
        "PATH": f"{fake_bin}:/usr/bin:/bin",
        "HOME": str(home),
        "USER": "tester",
        "LOGNAME": "tester",
        "LANG": "C.UTF-8",
        "FAKE_LOG": str(tmp_path / "calls.jsonl"),
    }
    env.update(extra)
    return env
