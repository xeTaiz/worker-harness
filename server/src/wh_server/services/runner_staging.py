"""Worker-side files of jobs (CONTRACTS §6): runner staging, job directories, runner calls, logs.

The runner asset (``<WH_ASSETS_DIR>/runner/wh_runner.py``) is staged once per
worker and content hash to ``<harness_dir>/bin/wh_runner-<sha256[:12]>.py``.
Staging is remembered in memory per database and serialized per (worker,
digest), so concurrent first launches stage once; each upload goes to a unique
temporary name that is atomically renamed into place. A runner call that finds
the file missing re-stages it and retries once. File contents always travel
over stdin (base64), never through shell quoting.
"""

from __future__ import annotations

import asyncio
import base64
import codecs
import functools
import hashlib
import json
import re
import shlex
import uuid
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..database import Database
from ..deps import Deps
from ..ports import TransportResult, WorkerRecord

RUNNER_ASSET = Path("runner") / "wh_runner.py"
LOG_FILE = "output.log"
LOG_CHUNK_BYTES = 65536
LOG_TAIL_BYTES = 1024 * 1024
# The commands that write files on a worker end with this code when the worker itself could not
# write them. SSH, the shell and timeouts have other codes (255, 126, 127, 124).
WRITE_ERROR_EXIT_CODE = 74

# Writes {name: {"content": str, "mode": int}} from stdin JSON into the directory argv[1].
_WRITE_FILES = (
    "import json,os,sys\n"
    "d=sys.argv[1]\n"
    "for n,f in json.load(sys.stdin).items():\n"
    " p=os.path.join(d,n);t=p+'.tmp'\n"
    " with open(t,'w') as h: h.write(f['content'])\n"
    " os.chmod(t,f['mode']);os.replace(t,p)\n"
)

@dataclass
class _Staging:
    staged: set[tuple[str, str]] = field(default_factory=set)
    locks: dict[tuple[str, str], asyncio.Lock] = field(default_factory=dict)

_staging: weakref.WeakKeyDictionary[Database, _Staging] = weakref.WeakKeyDictionary()

@dataclass(frozen=True)
class WriteError:
    """Files were not written on the worker, so nothing that needs them was started."""

    message: str
    on_worker: bool
    """The worker reported the error itself. False: no connection, a timeout or a lost reply, so
    a later attempt may work."""

def _write_error(what: str, result: TransportResult) -> WriteError:
    return WriteError(
        f"{what} failed ({result.exit_code}): {result.stderr.strip()}",
        on_worker=result.exit_code == WRITE_ERROR_EXIT_CODE,
    )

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
    temporary = f"{target}.{uuid.uuid4().hex}.tmp"
    # A lost connection can cut off the upload and still let the rest of the command run, even after
    # a later upload succeeded. The checksum keeps such a file from replacing a complete runner.
    tmp = shlex.quote(temporary)
    failed = f"{{ rm -f {tmp}; exit {WRITE_ERROR_EXIT_CODE}; }}"
    command = (
        f"mkdir -p {shlex.quote(directory)} && base64 -d > {tmp} || {failed}; "
        f"echo {shlex.quote(f'{runner.digest}  {temporary}')} | sha256sum -c --status"
        f" || {{ rm -f {tmp}; echo 'the upload is incomplete' >&2; exit 1; }}; "
        f"chmod 0755 {tmp} && mv -f {tmp} {shlex.quote(target)} || {failed}"
    )
    return await deps.transport.run(worker, command, stdin=base64.b64encode(runner.content))

async def ensure_runner(deps: Deps, worker: WorkerRecord, *, force: bool = False) -> Runner | WriteError:
    """The staged runner, or the error when staging failed.

    Serialized per (worker, digest): callers that waited for a concurrent first
    staging reuse it. ``force`` (the file vanished) always uploads again; the
    unique temporary names keep concurrent uploads from clobbering each other.
    """
    runner = load_runner(deps)
    staging = _staging.setdefault(deps.db, _Staging())
    key = (worker.id, runner.digest)
    if not force and key in staging.staged:
        return runner
    async with staging.locks.setdefault(key, asyncio.Lock()):
        if not force and key in staging.staged:
            return runner  # staged by a concurrent caller meanwhile
        staging.staged.discard(key)
        result = await _stage(deps, worker, runner)
        if result.exit_code != 0:
            return _write_error("staging the runner", result)
        staging.staged.add(key)
    return runner

@dataclass(frozen=True)
class RunnerReply:
    """Parsed runner output; ``view`` is None when the call produced no JSON object.

    ``staging_error`` is set only when the runner command was never executed.
    """

    view: dict[str, Any] | None
    error: str | None
    staging_error: WriteError | None = None

async def run_runner(
    deps: Deps, worker: WorkerRecord, args: list[str], *, timeout: float = 60
) -> RunnerReply:
    """Run one runner command, staging (or re-staging a vanished) runner as needed."""
    for attempt in range(2):
        runner = await ensure_runner(deps, worker, force=attempt > 0)
        if isinstance(runner, WriteError):
            return RunnerReply(None, runner.message, staging_error=runner)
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
) -> WriteError | None:
    """Create the job directory with ``{name: (content, mode)}``; the error on failure."""
    directory = job_dir(worker, job_id)
    payload = json.dumps({name: {"content": content, "mode": mode} for name, (content, mode) in files.items()})
    command = (
        f"mkdir -p {shlex.quote(directory)} && python3 -c {shlex.quote(_WRITE_FILES)} {shlex.quote(directory)}"
        f" || exit {WRITE_ERROR_EXIT_CODE}"
    )
    result = await deps.transport.run(worker, command, stdin=payload.encode())
    if result.exit_code != 0:
        return _write_error("writing the job directory", result)
    return None

@dataclass(frozen=True)
class LogPage:
    lines: list[str]
    truncated: bool
    """The log has more than ``lines``: earlier ones for a tail, later ones for a read from an offset."""
    next_offset: int
    """Raw byte offset at which the next read continues."""


def collapse(line: str) -> str:
    """What a terminal shows of a line redrawn with carriage returns: the last non-empty segment."""
    return line.rstrip("\r").rpartition("\r")[2]


def _text_lines(data: bytes) -> list[str]:
    lines = data.decode(errors="replace").split("\n")
    if not lines[-1]:
        lines.pop()
    return [collapse(line) for line in lines]


def _drop_cut_start(body: bytes) -> bytes:
    """Drop the fragment before the first line (or redraw) boundary; a body without one stays."""
    boundary = re.search(rb"\r?\n|\r", body)
    if boundary is not None and boundary.end() < len(body):
        return body[boundary.end():]
    return body.lstrip(bytes(range(0x80, 0xC0)))  # rest of a UTF-8 character


async def log_tail(deps: Deps, worker: WorkerRecord, job_id: str, lines: int, *, ended: bool) -> LogPage:
    """Last ``lines`` lines of the job log, from at most its last ``LOG_TAIL_BYTES``.

    An unterminated last line is included; unless the job ``ended``, ``next_offset`` is its
    start, so the next read returns it whole.
    """
    path = shlex.quote(f"{job_dir(worker, job_id)}/{LOG_FILE}")
    # The size is taken once and bounds the read: the log may grow meanwhile.
    command = (
        f"if [ -f {path} ]; then n=$(wc -c < {path}); s=$((n > {LOG_TAIL_BYTES} ? n - {LOG_TAIL_BYTES} : 0));"
        f" echo $n; tail -c +$((s + 1)) {path} | head -c $((n - s)) | tail -n {int(lines)} | base64 -w0; fi"
    )
    result = await deps.transport.run(worker, command)
    if result.exit_code != 0:  # stdout may be cut anywhere
        return LogPage([], False, 0)
    size_text, _, encoded = result.stdout.partition("\n")
    try:
        size = int(size_text)
        body = base64.b64decode(encoded.strip(), validate=True)
    except ValueError:  # no log yet
        return LogPage([], False, 0)
    truncated = size > len(body)
    unterminated = len(body) - (body.rfind(b"\n") + 1)
    if truncated and len(body) == LOG_TAIL_BYTES:
        body = _drop_cut_start(body)
    return LogPage(_text_lines(body), truncated, size if ended else size - unterminated)


async def log_after(deps: Deps, worker: WorkerRecord, job_id: str, offset: int, *, ended: bool) -> LogPage:
    """Complete lines of one chunk from ``offset``; the unterminated last line only once the job ``ended``.

    A full chunk without a newline counts as one line, cut between UTF-8 characters.
    """
    chunk = await log_chunk(deps, worker, job_id, offset) or b""
    full = len(chunk) == LOG_CHUNK_BYTES
    end = chunk.rfind(b"\n") + 1
    if full and end == 0:
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        decoder.decode(chunk)
        end = len(chunk) - len(decoder.getstate()[0])
    elif ended and not full:
        end = len(chunk)
    return LogPage(_text_lines(chunk[:end]), full, offset + end)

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
