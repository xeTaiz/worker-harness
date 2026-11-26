"""Users, API keys and web sessions."""

from __future__ import annotations

from ..database import Conn, Row, Transaction

USER_COLUMNS = "id, username, display_name, password_hash, is_admin, disabled, created_at, updated_at"
KEY_COLUMNS = "id, user_id, label, prefix, created_at, last_used_at, revoked_at"
LAST_USED_RESOLUTION_SECONDS = 60.0


def _user(row: Row) -> Row:
    row["is_admin"] = bool(row["is_admin"])
    row["disabled"] = bool(row["disabled"])
    return row


async def get_user(conn: Conn, user_id: str) -> Row | None:
    row = await conn.fetchone(f"SELECT {USER_COLUMNS} FROM users WHERE id=?", (user_id,))
    return _user(row) if row else None


async def get_user_by_username(conn: Conn, username: str) -> Row | None:
    row = await conn.fetchone(f"SELECT {USER_COLUMNS} FROM users WHERE username=?", (username,))
    return _user(row) if row else None


async def list_users(conn: Conn) -> list[Row]:
    rows = await conn.fetchall(f"SELECT {USER_COLUMNS} FROM users ORDER BY username")
    return [_user(row) for row in rows]


async def insert_user(
    tx: Transaction,
    *,
    user_id: str,
    username: str,
    display_name: str,
    password_hash: str | None,
    is_admin: bool,
    now: float,
) -> None:
    """Insert a user; raises ``IntegrityError`` when the username exists."""
    await tx.execute(
        """INSERT INTO users (id, username, display_name, password_hash, is_admin, disabled,
               created_at, updated_at) VALUES (?, ?, ?, ?, ?, 0, ?, ?)""",
        (user_id, username, display_name, password_hash, int(is_admin), now, now),
    )


async def count_other_enabled_admins(conn: Conn, user_id: str) -> int:
    row = await conn.fetchone(
        "SELECT COUNT(*) AS n FROM users WHERE is_admin=1 AND disabled=0 AND id!=?", (user_id,)
    )
    return int(row["n"]) if row else 0


async def update_user(
    tx: Transaction, user_id: str, *, display_name: str, disabled: bool, is_admin: bool, now: float
) -> None:
    await tx.execute(
        "UPDATE users SET display_name=?, disabled=?, is_admin=?, updated_at=? WHERE id=?",
        (display_name, int(disabled), int(is_admin), now, user_id),
    )


async def set_password_hash(tx: Transaction, user_id: str, password_hash: str, *, now: float) -> bool:
    """Replace the password and end every web session of the user; False if no such user."""
    changed = await tx.execute(
        "UPDATE users SET password_hash=?, updated_at=? WHERE id=?", (password_hash, now, user_id)
    )
    if changed:
        await delete_user_sessions(tx, user_id)
    return bool(changed)


async def rehash_password(conn: Conn, user_id: str, new_hash: str, *, expected_hash: str) -> bool:
    """Compare-and-swap upgrade of a hash's parameters; a concurrent change wins."""
    return bool(
        await conn.execute(
            "UPDATE users SET password_hash=? WHERE id=? AND password_hash=?",
            (new_hash, user_id, expected_hash),
        )
    )


# ── API keys ──────────────────────────────────────────────────────────


async def insert_api_key(
    tx: Transaction, *, key_id: str, user_id: str, label: str, token_hash: str, prefix: str, now: float
) -> Row:
    await tx.execute(
        """INSERT INTO api_keys (id, user_id, label, token_hash, prefix, created_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (key_id, user_id, label, token_hash, prefix, now),
    )
    row = await tx.fetchone(f"SELECT {KEY_COLUMNS} FROM api_keys WHERE id=?", (key_id,))
    assert row is not None
    return row


async def list_api_keys(conn: Conn, user_id: str) -> list[Row]:
    return await conn.fetchall(
        f"SELECT {KEY_COLUMNS} FROM api_keys WHERE user_id=? ORDER BY created_at, id", (user_id,)
    )


async def revoke_api_key(conn: Conn, user_id: str, key_id: str, *, now: float) -> bool:
    """Revoke the user's key (idempotent); False when the user has no such key."""
    row = await conn.fetchone("SELECT 1 FROM api_keys WHERE id=? AND user_id=?", (key_id, user_id))
    if row is None:
        return False
    await conn.execute(
        "UPDATE api_keys SET revoked_at=? WHERE id=? AND revoked_at IS NULL", (now, key_id)
    )
    return True


async def revoke_all_api_keys(conn: Conn, user_id: str, *, now: float) -> None:
    await conn.execute(
        "UPDATE api_keys SET revoked_at=? WHERE user_id=? AND revoked_at IS NULL", (now, user_id)
    )


async def resolve_api_key(conn: Conn, token_hash: str, *, now: float) -> tuple[str, Row] | None:
    """(key id, user) for an unrevoked key of an enabled user; refreshes ``last_used_at``."""
    row = await conn.fetchone(
        """SELECT k.id AS key_id, k.last_used_at AS key_last_used_at, u.* FROM api_keys AS k
           JOIN users AS u ON u.id = k.user_id
           WHERE k.token_hash=? AND k.revoked_at IS NULL AND u.disabled=0""",
        (token_hash,),
    )
    if row is None:
        return None
    key_id = row.pop("key_id")
    last_used = row.pop("key_last_used_at")
    if last_used is None or now - last_used >= LAST_USED_RESOLUTION_SECONDS:
        await conn.execute("UPDATE api_keys SET last_used_at=? WHERE id=?", (now, key_id))
    return key_id, _user(row)


# ── Web sessions ──────────────────────────────────────────────────────


async def insert_web_session(
    conn: Conn,
    *,
    session_id: str,
    user_id: str,
    token_hash: str,
    csrf_token: str,
    now: float,
    expires_at: float,
    password_hash: str,
) -> bool:
    """Issue a session only while ``password_hash`` is current and the user enabled.

    The single conditional INSERT makes a login that verified a password lose
    against a password change or disable committed before it.
    """
    inserted = await conn.execute(
        """INSERT INTO web_sessions (id, user_id, token_hash, csrf_token, created_at, expires_at)
           SELECT ?, ?, ?, ?, ?, ? WHERE EXISTS (
               SELECT 1 FROM users WHERE id=? AND password_hash=? AND disabled=0)""",
        (session_id, user_id, token_hash, csrf_token, now, expires_at, user_id, password_hash),
    )
    await conn.execute("DELETE FROM web_sessions WHERE expires_at <= ?", (now,))
    return bool(inserted)


async def resolve_web_session(conn: Conn, token_hash: str, *, now: float) -> tuple[Row, Row] | None:
    """(session {id, csrf_token, expires_at}, user) for a live session of an enabled user."""
    row = await conn.fetchone(
        """SELECT s.id AS session_id, s.csrf_token AS session_csrf, s.expires_at AS session_expires,
                  u.* FROM web_sessions AS s JOIN users AS u ON u.id = s.user_id
           WHERE s.token_hash=? AND s.expires_at > ? AND u.disabled=0""",
        (token_hash, now),
    )
    if row is None:
        return None
    session = {
        "id": row.pop("session_id"),
        "csrf_token": row.pop("session_csrf"),
        "expires_at": row.pop("session_expires"),
    }
    return session, _user(row)


async def delete_web_session(conn: Conn, session_id: str) -> None:
    await conn.execute("DELETE FROM web_sessions WHERE id=?", (session_id,))


async def delete_user_sessions(conn: Conn, user_id: str) -> None:
    """End every browser session of the user: web sessions and tunnel cookies/tickets."""
    await conn.execute("DELETE FROM web_sessions WHERE user_id=?", (user_id,))
    await conn.execute("DELETE FROM tunnel_sessions WHERE user_id=?", (user_id,))
    await conn.execute("DELETE FROM tunnel_tickets WHERE user_id=?", (user_id,))
