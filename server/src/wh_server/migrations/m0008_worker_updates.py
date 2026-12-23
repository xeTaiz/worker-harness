"""Schema v8: the latest image update of each worker (CONTRACTS §4.3).

``cancelled`` is internal: the worker may have started before the cancel, and its report must
still find the update. ``sent_at`` is the first sending; ``started_at`` when the worker first
reported the update's id.
"""

VERSION = 8

SQL = """
CREATE TABLE worker_updates (
    worker_id TEXT PRIMARY KEY REFERENCES workers(id) ON DELETE CASCADE,
    id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('waiting', 'installing', 'succeeded', 'failed', 'cancelled')),
    force INTEGER NOT NULL DEFAULT 0 CHECK (force IN (0, 1)),
    message TEXT,
    requested_by TEXT REFERENCES users(id) ON DELETE SET NULL,
    requested_at REAL NOT NULL,
    sent_at REAL,
    started_at REAL,
    finished_at REAL
);
"""
