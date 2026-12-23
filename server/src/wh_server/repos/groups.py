"""Worker groups and their members."""

from __future__ import annotations

from ..database import Conn, Row, Transaction

GROUP_COLUMNS = "id, name, kind, owner_user_id, tailnet_tag, created_at"


async def insert_group(
    tx: Transaction,
    *,
    group_id: str,
    name: str,
    kind: str,
    tailnet_tag: str,
    owner_user_id: str | None,
    now: float,
) -> None:
    """Insert a group; raises ``IntegrityError`` on a duplicate name/tag or second shared group."""
    await tx.execute(
        """INSERT INTO worker_groups (id, name, kind, owner_user_id, tailnet_tag, created_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (group_id, name, kind, owner_user_id, tailnet_tag, now),
    )


async def get_group(conn: Conn, group_id: str) -> Row | None:
    return await conn.fetchone(f"SELECT {GROUP_COLUMNS} FROM worker_groups WHERE id=?", (group_id,))


async def get_group_by_tag(conn: Conn, tailnet_tag: str) -> Row | None:
    return await conn.fetchone(
        f"SELECT {GROUP_COLUMNS} FROM worker_groups WHERE tailnet_tag=?", (tailnet_tag,)
    )


async def get_personal_group(conn: Conn, user_id: str) -> Row | None:
    return await conn.fetchone(
        f"SELECT {GROUP_COLUMNS} FROM worker_groups WHERE kind='personal' AND owner_user_id=?",
        (user_id,),
    )


async def list_groups(conn: Conn) -> list[Row]:
    return await conn.fetchall(f"SELECT {GROUP_COLUMNS} FROM worker_groups ORDER BY kind, name")


async def list_user_groups(conn: Conn, user_id: str) -> list[Row]:
    columns = ", ".join(f"g.{c.strip()}" for c in GROUP_COLUMNS.split(","))
    return await conn.fetchall(
        f"""SELECT {columns} FROM worker_groups AS g
            JOIN group_members AS m ON m.group_id = g.id
            WHERE m.user_id=? ORDER BY g.kind, g.name""",
        (user_id,),
    )


async def is_member(conn: Conn, group_id: str, user_id: str) -> bool:
    row = await conn.fetchone(
        "SELECT 1 FROM group_members WHERE group_id=? AND user_id=?", (group_id, user_id)
    )
    return row is not None


async def add_member(tx: Transaction, group_id: str, user_id: str) -> None:
    await tx.execute(
        "INSERT OR IGNORE INTO group_members (group_id, user_id) VALUES (?, ?)", (group_id, user_id)
    )


async def set_members(tx: Transaction, group_id: str, user_ids: list[str]) -> None:
    """Replace the member set; raises ``IntegrityError`` for unknown user ids."""
    await tx.execute("DELETE FROM group_members WHERE group_id=?", (group_id,))
    await tx.executemany(
        "INSERT INTO group_members (group_id, user_id) VALUES (?, ?)",
        [(group_id, user_id) for user_id in dict.fromkeys(user_ids)],
    )


async def list_member_ids(conn: Conn, group_id: str) -> list[str]:
    rows = await conn.fetchall(
        "SELECT user_id FROM group_members WHERE group_id=? ORDER BY user_id", (group_id,)
    )
    return [row["user_id"] for row in rows]


async def share_named_group(conn: Conn, user_a: str, user_b: str) -> bool:
    """Whether ``user_a`` and ``user_b`` share at least one ``named`` group (``shared`` excluded)."""
    row = await conn.fetchone(
        """SELECT 1 FROM group_members AS ma
           JOIN group_members AS mb ON mb.group_id = ma.group_id
           JOIN worker_groups AS g ON g.id = ma.group_id
           WHERE g.kind = 'named' AND ma.user_id = ? AND mb.user_id = ?
           LIMIT 1""",
        (user_a, user_b),
    )
    return row is not None

