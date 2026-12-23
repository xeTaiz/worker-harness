"""Schema v6: pool workers, preemptible jobs, per-job storages, and OOM failure reasons."""

VERSION = 6
FOREIGN_KEYS_OFF = True

SQL = """
CREATE TABLE workers_new (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('personal', 'shared', 'ephemeral', 'pool')),
    group_id TEXT NOT NULL REFERENCES worker_groups(id),
    owner_user_id TEXT REFERENCES users(id) ON DELETE CASCADE,
    tailnet_node_id TEXT,
    tailnet_hostname TEXT,
    tailnet_dns_name TEXT,
    tailnet_addresses TEXT NOT NULL DEFAULT '[]',
    tailnet_tags TEXT NOT NULL DEFAULT '[]',
    ssh_user TEXT,
    harness_dir TEXT,
    machine_id_hash TEXT,
    boot_id TEXT,
    daemon_version TEXT,
    status TEXT NOT NULL DEFAULT 'offline' CHECK (status IN ('online', 'offline', 'degraded')),
    health_reasons TEXT NOT NULL DEFAULT '[]',
    gpus TEXT NOT NULL DEFAULT '[]',
    cpu TEXT NOT NULL DEFAULT '{}',
    ram TEXT NOT NULL DEFAULT '{}',
    disk TEXT NOT NULL DEFAULT '{}',
    environment TEXT NOT NULL DEFAULT '{}',
    pool_enabled INTEGER NOT NULL DEFAULT 1 CHECK (pool_enabled IN (0, 1)),
    queue_revision INTEGER NOT NULL DEFAULT 0,
    stop_requested INTEGER NOT NULL DEFAULT 0 CHECK (stop_requested IN (0, 1)),
    created_at REAL NOT NULL,
    registered_at REAL,
    last_heartbeat REAL,
    CHECK ((kind = 'shared') = (owner_user_id IS NULL))
);
INSERT INTO workers_new (
    id, name, kind, group_id, owner_user_id,
    tailnet_node_id, tailnet_hostname, tailnet_dns_name, tailnet_addresses, tailnet_tags,
    ssh_user, harness_dir, machine_id_hash, boot_id, daemon_version,
    status, health_reasons, gpus, cpu, ram, disk, environment,
    pool_enabled, queue_revision, stop_requested, created_at, registered_at, last_heartbeat
)
SELECT
    id, name, kind, group_id, owner_user_id,
    tailnet_node_id, tailnet_hostname, tailnet_dns_name, tailnet_addresses, tailnet_tags,
    ssh_user, harness_dir, machine_id_hash, boot_id, daemon_version,
    status, health_reasons, gpus, cpu, ram, disk, environment,
    1, queue_revision, stop_requested, created_at, registered_at, last_heartbeat
FROM workers;
DROP TABLE workers;
ALTER TABLE workers_new RENAME TO workers;
CREATE INDEX workers_by_group ON workers(group_id);
CREATE INDEX workers_by_owner ON workers(owner_user_id);
CREATE UNIQUE INDEX workers_by_node ON workers(tailnet_node_id) WHERE tailnet_node_id IS NOT NULL;
CREATE INDEX workers_by_heartbeat ON workers(status, last_heartbeat);

CREATE TABLE events_new (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    recipient TEXT,
    type TEXT NOT NULL CHECK (type IN (
        'job_started', 'job_finished', 'job_failed', 'job_stopped', 'job_lost',
        'job_preempting',
        'worker_ready', 'worker_degraded', 'lease_failed', 'lease_ended',
        'checkpoint_requested'
    )),
    worker_id TEXT,
    job_id TEXT,
    lease_id TEXT,
    details TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
INSERT INTO events_new (
    sequence, user_id, recipient, type, worker_id, job_id, lease_id, details, created_at
)
SELECT
    sequence, user_id, recipient, type, worker_id, job_id, lease_id, details, created_at
FROM events;
DROP TABLE events;
ALTER TABLE events_new RENAME TO events;
CREATE INDEX events_by_user ON events(user_id, sequence);

ALTER TABLE jobs ADD COLUMN preemptible INTEGER NOT NULL DEFAULT 0 CHECK (preemptible IN (0, 1));
ALTER TABLE jobs ADD COLUMN storages TEXT NOT NULL DEFAULT '[]';
ALTER TABLE jobs ADD COLUMN failure_reason TEXT;

ALTER TABLE install_tokens ADD COLUMN pool INTEGER NOT NULL DEFAULT 0 CHECK (pool IN (0, 1));
ALTER TABLE setup_tokens ADD COLUMN pool INTEGER NOT NULL DEFAULT 0 CHECK (pool IN (0, 1));

UPDATE jobs SET state='failed', failure_reason='the server lost track of this job' WHERE state='lost';
"""
