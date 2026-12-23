"""Schema v7: one tailcat SSH listener per worker, user and client key."""

VERSION = 7

SQL = """
CREATE TABLE ssh_listeners (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    client_key TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    last_used_at REAL NOT NULL,
    UNIQUE (worker_id, user_id, client_key)
);
"""
