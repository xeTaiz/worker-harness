"""Schema v5: one-command client setup tokens (CONTRACTS §4.1).

``setup_tokens`` are single-use, short-lived tokens behind
``curl -fsSL <WH_PUBLIC_URL>/setup/<token> | bash``. Redeeming one issues a new
API key for ``user_id`` and, when ``worker`` is ``persistent``, a personal
worker install token. Only the sha256 of the token is stored.
"""

VERSION = 5

SQL = """
CREATE TABLE setup_tokens (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    label TEXT,
    worker TEXT NOT NULL CHECK (worker IN ('none', 'persistent')),
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    redeemed_at REAL
);
CREATE INDEX setup_tokens_by_user ON setup_tokens(user_id);
"""
