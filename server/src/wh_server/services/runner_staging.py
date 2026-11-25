"""Worker-side files of jobs (CONTRACTS §6): runner staging, job directories, runner calls, logs.

The runner asset (``<WH_ASSETS_DIR>/runner/wh_runner.py``) is staged once per
worker and content hash to ``<harness_dir>/bin/wh_runner-<sha256[:12]>.py``.
Staging is remembered in memory per database; a runner call that finds the
file missing re-stages it and retries once. File contents always travel over
stdin (base64), never through shell quoting.
"""

from __future__ import annotations

import base64
import functools
import hashlib
import json
import shlex
import weakref
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..database import Database
from ..deps import Deps
from ..ports import TransportResult, WorkerRecord

RUNNER_ASSET = Path("runner") / "wh_runner.py"
LOG_FILE = "output.log"
LOG_CHUNK_BYTES = 65536

# Writes {name: {"content": str, "mode": int}} from stdin JSON into the directory argv[1].
_WRITE_FILES = (
    "import json,os,sys\n"
    "d=sys.argv[1]\n"
    "for n,f in json.load(sys.stdin).items():\n"
    " p=os.path.join(d,n);t=p+'.tmp'\n"
    " with open(t,'w') as h: h.write(f['content'])\n"
    " os.chmod(t,f['mode']);os.replace(t,p)\n"
)

_staged: weakref.WeakKeyDictionary[Database, set[tuple[str, str]]] = weakref.WeakKeyDictionary()

@dataclass(frozen=True)
class Runner:
    content: bytes
    digest: str

    @property
    def filename(self) -> str:
        return f"wh_runner-{self.digest[:12]}.py"

@functools.lru_cache(maxsize=8)
def _load_runner(path: str) -> Runner:
    content = Path(path).read_bytes()
    return Runner(content=content, digest=hashlib.sha256(content).hexdigest())

def load_runner(deps: Deps) -> Runner:
    return _load_runner(str(deps.config.assets_dir / RUNNER_ASSET))

def runner_path(worker: WorkerRecord, runner: Runner) -> str:
    return f"{worker.harness_dir.rstrip('/')}/bin/{runner.filename}"

def job_dir(worker: WorkerRecord, job_id: str) -> str:
    return f"{worker.harness_dir.rstrip('/')}/jobs/{job_id}"

def runner_command(worker: WorkerRecord, runner: Runner, args: list[str]) -> str:
    """``python3 <runner> <args…>`` exactly as sent to the worker."""
    return shlex.join(["python3", runner_path(worker, runner), *args])

def _runner_missing(result: TransportResult) -> bool:
    return result.exit_code == 2 and "can't open file" in result.stderr

async def _stage(deps: Deps, worker: WorkerRecord, runner: Runner) -> TransportResult:
    target = runner_path(worker, runner)
    directory = target.rsplit("/", 1)[0]
    temporary = f"{target}.tmp"
    command = (
        f"mkdir -p {shlex.quote(directory)} && base64 -d > {shlex.quote(temporary)}"
        f" && chmod 0755 {shlex.quote(temporary)} && mv -f {shlex.quote(temporary)} {shlex.quote(target)}"
    )
    return await deps.transport.run(worker, command, stdin=base64.b64encode(runner.content))

async def ensure_runner(deps: Deps, worker: WorkerRecord, *, force: bool = False) -> Runner | str:
    """The staged runner, or an error message when staging failed."""
    runner = load_runner(deps)
    staged = _staged.setdefault(deps.db, set())
    key = (worker.id, runner.digest)
    if force or key not in staged:
        staged.discard(key)
        result = await _stage(deps, worker, runner)
        if result.exit_code != 0:
            return f"staging the runner failed ({result.exit_code}): {result.stderr.strip()}"
        staged.add(key)
    return runner

@dataclass(frozen=True)
class RunnerReply:
    """Parsed runner output; ``view`` is None when the call produced no JSON object."""

    view: dict[str, Any] | None
    error: str | None

async def run_runner(
    deps: Deps, worker: WorkerRecord, args: list[str], *, timeout: float = 60
) -> RunnerReply:
    """Run one runner command, staging (or re-staging a vanished) runner as needed."""
    for attempt in range(2):
        runner = await ensure_runner(deps, worker, force=attempt > 0)
        if isinstance(runner, str):
            return RunnerReply(None, runner)
        result = await deps.transport.run(worker, runner_command(worker, runner, args), timeout=timeout)
        if _runner_missing(result) and attempt == 0:
            continue
        return _parse(result)
    raise AssertionError("unreachable")

def _parse(result: TransportResult) -> RunnerReply:
    try:
        view = json.loads(result.stdout)
    except ValueError:
        view = None
    if isinstance(view, dict):
        return RunnerReply(view, view.get("error") if isinstance(view.get("error"), str) else None)
    detail = result.stderr.strip() or result.stdout.strip()
    return RunnerReply(None, f"runner call failed ({result.exit_code}): {detail}")

async def write_job_dir(
    deps: Deps, worker: WorkerRecord, job_id: str, files: dict[str, tuple[str, int]]
) -> str | None:
    """Create the job directory with ``{name: (content, mode)}``; an error message on failure."""
    directory = job_dir(worker, job_id)
    payload = json.dumps({name: {"content": content, "mode": mode} for name, (content, mode) in files.items()})
    command = (
        f"mkdir -p {shlex.quote(directory)} && python3 -c {shlex.quote(_WRITE_FILES)} {shlex.quote(directory)}"
    )
    result = await deps.transport.run(worker, command, stdin=payload.encode())
    if result.exit_code != 0:
        return f"writing the job directory failed ({result.exit_code}): {result.stderr.strip()}"
    return None

async def log_tail(deps: Deps, worker: WorkerRecord, job_id: str, lines: int) -> tuple[list[str], bool]:
    """Last ``lines`` lines of the job log and whether earlier lines exist."""
    path = shlex.quote(f"{job_dir(worker, job_id)}/{LOG_FILE}")
    command = f"if [ -f {path} ]; then wc -l < {path}; tail -n {int(lines)} {path}; fi"
    result = await deps.transport.run(worker, command)
    if result.exit_code != 0 or not result.stdout:
        return [], False
    count, _, body = result.stdout.partition("\n")
    tail = body.splitlines()
    try:
        total = int(count.strip())
    except ValueError:
        total = len(tail)
    return tail, total > len(tail)

async def log_chunk(deps: Deps, worker: WorkerRecord, job_id: str, offset: int) -> bytes | None:
    """Up to ``LOG_CHUNK_BYTES`` log bytes from ``offset``; None when unreadable."""
    path = shlex.quote(f"{job_dir(worker, job_id)}/{LOG_FILE}")
    command = (
        f"if [ -f {path} ]; then tail -c +{int(offset) + 1} {path} | head -c {LOG_CHUNK_BYTES} | base64 -w0; fi"
    )
    result = await deps.transport.run(worker, command)
    if result.exit_code != 0:
        return None
    try:
        return base64.b64decode(result.stdout.strip(), validate=True)
    except ValueError:
        return None
