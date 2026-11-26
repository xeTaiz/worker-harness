"""Schema v3: isolated tunnel origins (CONTRACTS §4.7).

* ``tunnels.label``: the tunnel's DNS label (first 12 hex of the id), unique, so a
  ``<label>.<WH_TUNNEL_DOMAIN>`` host resolves to exactly one tunnel.
* ``tunnel_tickets``: one-time, 60 s tickets the owner exchanges on the tunnel origin
  for a ``wh_tunnel`` cookie (only the sha256 of the ticket is stored).
* ``tunnel_sessions``: those cookies (sha256 only), bound to one tunnel and one user.
"""

VERSION = 3

SQL = """
ALTER TABLE tunnels ADD COLUMN label TEXT;
UPDATE tunnels SET label = substr(replace(id, '-', ''), 1, 12);
CREATE UNIQUE INDEX tunnels_by_label ON tunnels(label);

CREATE TABLE tunnel_tickets (
    token_hash TEXT PRIMARY KEY,
    tunnel_id TEXT NOT NULL REFERENCES tunnels(id) ON DELETE CASCADE,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE INDEX tunnel_tickets_by_tunnel ON tunnel_tickets(tunnel_id);
CREATE INDEX tunnel_tickets_by_expiry ON tunnel_tickets(expires_at);

CREATE TABLE tunnel_sessions (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    tunnel_id TEXT NOT NULL REFERENCES tunnels(id) ON DELETE CASCADE,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE INDEX tunnel_sessions_by_tunnel ON tunnel_sessions(tunnel_id);
CREATE INDEX tunnel_sessions_by_user ON tunnel_sessions(user_id);
CREATE INDEX tunnel_sessions_by_expiry ON tunnel_sessions(expires_at);
"""
