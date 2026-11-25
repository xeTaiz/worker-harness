"""Bounded subprocess execution shared by the Tailscale adapters."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Protocol

from ..ports import TransportResult

MAX_OUTPUT_BYTES = 4 * 1024 * 1024
TIMEOUT_EXIT_CODE = 124


class CommandRunner(Protocol):
    async def __call__(
        self, argv: Sequence[str], *, stdin: bytes | None, timeout: float
    ) -> TransportResult: ...


async def _read_bounded(stream: asyncio.StreamReader, limit: int) -> tuple[bytes, bool]:
    """Read the stream to EOF, keeping at most ``limit`` bytes; report truncation."""
    kept = bytearray()
    truncated = False
    while chunk := await stream.read(65536):
        room = limit - len(kept)
        if room > 0:
            kept += chunk[:room]
        if len(chunk) > room:
            truncated = True
    return bytes(kept), truncated


async def _feed(process: asyncio.subprocess.Process, stdin: bytes | None) -> None:
    assert process.stdin is not None
    try:
        if stdin:
            process.stdin.write(stdin)
            await process.stdin.drain()
    except (BrokenPipeError, ConnectionResetError):
        pass
    finally:
        process.stdin.close()


async def run_command(
    argv: Sequence[str],
    *,
    stdin: bytes | None = None,
    timeout: float = 60,
    max_output_bytes: int = MAX_OUTPUT_BYTES,
) -> TransportResult:
    """Run ``argv`` without a shell; kill on timeout (exit 124); bound each output stream."""
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout_stream, stderr_stream = process.stdout, process.stderr
    assert stdout_stream is not None and stderr_stream is not None

    async def collect() -> tuple[tuple[bytes, bool], tuple[bytes, bool], int]:
        _, out, err = await asyncio.gather(
            _feed(process, stdin),
            _read_bounded(stdout_stream, max_output_bytes),
            _read_bounded(stderr_stream, max_output_bytes),
        )
        return out, err, await process.wait()

    try:
        (stdout, out_cut), (stderr, err_cut), code = await asyncio.wait_for(collect(), timeout)
    except TimeoutError:
        if process.returncode is None:
            process.kill()
        await process.wait()
        return TransportResult(
            exit_code=TIMEOUT_EXIT_CODE, stdout="", stderr=f"timed out after {timeout:g}s"
        )
    stderr_text = stderr.decode(errors="replace")
    if out_cut or err_cut:
        stderr_text += f"\n[output truncated to {max_output_bytes} bytes per stream]"
    return TransportResult(
        exit_code=code, stdout=stdout.decode(errors="replace"), stderr=stderr_text
    )
