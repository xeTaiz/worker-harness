"""Schema v9: notebooks hold their own worker port; tunnels are gone (CONTRACTS §4.7).

``notebooks.remote_port`` comes from the notebook's tunnel. It is NULL only when that tunnel is
unknown. The table is rebuilt because SQLite cannot drop a column with a foreign key.
"""

VERSION = 9

SQL = """
CREATE TABLE notebooks_new (
    id TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    job_id TEXT REFERENCES jobs(id) ON DELETE SET NULL,
    remote_port INTEGER CHECK (remote_port BETWEEN 1 AND 65535),
    cwd TEXT NOT NULL,
    notebook_path TEXT,
    url_token TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('starting', 'running', 'stopped', 'failed')),
    created_at REAL NOT NULL,
    stopped_at REAL
);
INSERT INTO notebooks_new (
    id, owner_user_id, worker_id, job_id, remote_port, cwd, notebook_path, url_token, state,
    created_at, stopped_at
)
SELECT
    n.id, n.owner_user_id, n.worker_id, n.job_id, t.remote_port, n.cwd, n.notebook_path,
    n.url_token, n.state, n.created_at, n.stopped_at
FROM notebooks AS n LEFT JOIN tunnels AS t ON t.id = n.tunnel_id;
DROP TABLE notebooks;
ALTER TABLE notebooks_new RENAME TO notebooks;
CREATE INDEX notebooks_by_owner ON notebooks(owner_user_id, state);

DROP TABLE tunnel_sessions;
DROP TABLE tunnel_tickets;
DROP TABLE tunnels;
"""
