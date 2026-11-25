"""The single SQLite connection and its transaction discipline.

One aiosqlite connection in autocommit mode is shared by the process. Every
statement runs under one asyncio lock, so a read never observes another
task's uncommitted writes. Writes that must be atomic use
``async with db.transaction() as tx`` (``BEGIN IMMEDIATE``); inside it the
owning task may call ``db.fetchone``/``db.fetchall``/``db.execute`` again
without deadlocking (the call joins the open transaction).

Repositories take a :class:`Conn` (either the database or an open
transaction) so callers decide the transaction boundary.
"""

from __future__ import annotations

import asyncio
import contextvars
import sqlite3
from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Protocol

import aiosqlite

from .migrations import apply_migrations

Params = Sequence[Any] | dict[str, Any]
Row = dict[str, Any]

IntegrityError = sqlite3.IntegrityError


class Conn(Protocol):
    async def execute(self, sql: str, params: Params = ()) -> int: ...
    async def fetchone(self, sql: str, params: Params = ()) -> Row | None: ...
    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]: ...


class Transaction:
    """Statements of one open ``BEGIN IMMEDIATE`` transaction."""

    def __init__(self, connection: aiosqlite.Connection) -> None:
        self._connection = connection

    async def execute(self, sql: str, params: Params = ()) -> int:
        cursor = await self._connection.execute(sql, params)
        rowcount = cursor.rowcount
        await cursor.close()
        return rowcount

    async def executemany(self, sql: str, rows: Iterable[Params]) -> None:
        await self._connection.executemany(sql, rows)

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        async with self._connection.execute(sql, params) as cursor:
            row = await cursor.fetchone()
        return dict(row) if row is not None else None

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        async with self._connection.execute(sql, params) as cursor:
            rows = await cursor.fetchall()
        return [dict(row) for row in rows]


class Database:
    def __init__(self, connection: aiosqlite.Connection) -> None:
        self._connection = connection
        self._lock = asyncio.Lock()
        self._active: contextvars.ContextVar[Transaction | None] = contextvars.ContextVar(
            f"wh_tx_{id(self)}", default=None
        )

    @classmethod
    async def open(cls, path: Path | str) -> Database:
        """Open (creating if needed) the database and apply pending migrations."""
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        connection = await aiosqlite.connect(str(path), isolation_level=None)
        connection.row_factory = sqlite3.Row
        try:
            await connection.execute("PRAGMA foreign_keys = ON")
            await connection.execute("PRAGMA journal_mode = WAL")
            await connection.execute("PRAGMA busy_timeout = 5000")
            await apply_migrations(connection)
        except BaseException:
            await connection.close()
            raise
        return cls(connection)

    async def close(self) -> None:
        await self._connection.close()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Transaction]:
        """``BEGIN IMMEDIATE`` … ``COMMIT``; rolls back on any exception."""
        if self._active.get() is not None:
            raise RuntimeError("nested transactions are not supported")
        async with self._lock:
            tx = Transaction(self._connection)
            await self._connection.execute("BEGIN IMMEDIATE")
            token = self._active.set(tx)
            try:
                yield tx
            except BaseException:
                await self._connection.execute("ROLLBACK")
                raise
            else:
                await self._connection.execute("COMMIT")
            finally:
                self._active.reset(token)

    async def execute(self, sql: str, params: Params = ()) -> int:
        """Run one statement (atomic by itself); joins the caller's open transaction."""
        active = self._active.get()
        if active is not None:
            return await active.execute(sql, params)
        async with self.transaction() as tx:
            return await tx.execute(sql, params)

    async def fetchone(self, sql: str, params: Params = ()) -> Row | None:
        active = self._active.get()
        if active is not None:
            return await active.fetchone(sql, params)
        async with self._lock:
            return await Transaction(self._connection).fetchone(sql, params)

    async def fetchall(self, sql: str, params: Params = ()) -> list[Row]:
        active = self._active.get()
        if active is not None:
            return await active.fetchall(sql, params)
        async with self._lock:
            return await Transaction(self._connection).fetchall(sql, params)

    async def user_version(self) -> int:
        row = await self.fetchone("PRAGMA user_version")
        return int(next(iter(row.values()))) if row else 0
