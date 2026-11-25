"""Schema v1: the complete stage-1 data model (ARCHITECTURE §4, CONTRACTS §4-§5).

Conventions: ids are UUID text; timestamps are Unix seconds (REAL); JSON
columns hold UTF-8 JSON text; booleans are 0/1 integers.
"""

VERSION = 1

SQL = """
CREATE TABLE users (
    id TEXT PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    display_name TEXT NOT NULL,
    password_hash TEXT,
    is_admin INTEGER NOT NULL DEFAULT 0 CHECK (is_admin IN (0, 1)),
    disabled INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0, 1)),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE api_keys (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    label TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    prefix TEXT NOT NULL,
    created_at REAL NOT NULL,
    last_used_at REAL,
    revoked_at REAL
);
CREATE INDEX api_keys_by_user ON api_keys(user_id, created_at);

CREATE TABLE web_sessions (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash TEXT NOT NULL UNIQUE,
    csrf_token TEXT NOT NULL,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE INDEX web_sessions_by_user ON web_sessions(user_id);
CREATE INDEX web_sessions_by_expiry ON web_sessions(expires_at);

CREATE TABLE invites (
    id TEXT PRIMARY KEY,
    code_hash TEXT NOT NULL UNIQUE,
    created_by TEXT NOT NULL REFERENCES users(id),
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    used_at REAL
);
CREATE INDEX invites_by_user ON invites(user_id);

CREATE TABLE worker_groups (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('shared', 'personal', 'named')),
    owner_user_id TEXT REFERENCES users(id) ON DELETE CASCADE,
    tailnet_tag TEXT NOT NULL UNIQUE,
    created_at REAL NOT NULL,
    CHECK ((kind = 'personal') = (owner_user_id IS NOT NULL)),
    UNIQUE (kind, name)
);
CREATE UNIQUE INDEX worker_groups_one_shared ON worker_groups(kind) WHERE kind = 'shared';
CREATE UNIQUE INDEX worker_groups_one_personal_per_user
    ON worker_groups(owner_user_id) WHERE kind = 'personal';

CREATE TABLE group_members (
    group_id TEXT NOT NULL REFERENCES worker_groups(id) ON DELETE CASCADE,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    PRIMARY KEY (group_id, user_id)
);
CREATE INDEX group_members_by_user ON group_members(user_id);

CREATE TABLE storages (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE group_storages (
    group_id TEXT NOT NULL REFERENCES worker_groups(id) ON DELETE CASCADE,
    storage_id TEXT NOT NULL REFERENCES storages(id) ON DELETE CASCADE,
    PRIMARY KEY (group_id, storage_id)
);

CREATE TABLE workers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('personal', 'shared', 'ephemeral')),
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
    queue_revision INTEGER NOT NULL DEFAULT 0,
    stop_requested INTEGER NOT NULL DEFAULT 0 CHECK (stop_requested IN (0, 1)),
    created_at REAL NOT NULL,
    registered_at REAL,
    last_heartbeat REAL,
    CHECK ((kind = 'shared') = (owner_user_id IS NULL))
);
CREATE INDEX workers_by_group ON workers(group_id);
CREATE INDEX workers_by_owner ON workers(owner_user_id);
CREATE INDEX workers_by_node ON workers(tailnet_node_id);
CREATE INDEX workers_by_heartbeat ON workers(status, last_heartbeat);

CREATE TABLE worker_storages (
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    storage_id TEXT NOT NULL REFERENCES storages(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    observed_at REAL NOT NULL,
    write_verified_at REAL,
    PRIMARY KEY (worker_id, storage_id)
);
CREATE INDEX worker_storages_by_storage ON worker_storages(storage_id);

CREATE TABLE install_tokens (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('persistent', 'ephemeral')),
    group_id TEXT NOT NULL REFERENCES worker_groups(id) ON DELETE CASCADE,
    created_by TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    lease_spec TEXT,
    worker_id TEXT REFERENCES workers(id) ON DELETE SET NULL,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    redeemed_at REAL,
    CHECK ((kind = 'ephemeral') = (lease_spec IS NOT NULL))
);
CREATE INDEX install_tokens_by_group ON install_tokens(group_id);

CREATE TABLE leases (
    id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL UNIQUE REFERENCES workers(id) ON DELETE CASCADE,
    owner_user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    launcher TEXT NOT NULL CHECK (launcher IN ('slurm', 'local')),
    request_id TEXT NOT NULL,
    spec TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    authkey TEXT,
    state TEXT NOT NULL CHECK (state IN (
        'reserved', 'submitted', 'pending', 'starting', 'ready',
        'ending', 'ended', 'failed', 'cancelled'
    )),
    scheduler_job_id TEXT,
    reason TEXT,
    initial_job_id TEXT REFERENCES jobs(id) ON DELETE SET NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    observed_at REAL,
    ready_at REAL,
    finished_at REAL,
    expires_at REAL NOT NULL,
    UNIQUE (owner_user_id, request_id)
);
CREATE INDEX leases_by_owner ON leases(owner_user_id, created_at);
CREATE INDEX leases_by_state ON leases(state, expires_at);

CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    actor_id TEXT NOT NULL,
    worker_id TEXT REFERENCES workers(id) ON DELETE SET NULL,
    worker_name TEXT NOT NULL,
    lease_id TEXT REFERENCES leases(id) ON DELETE SET NULL,
    name TEXT NOT NULL,
    command TEXT NOT NULL,
    cwd TEXT,
    gpu_count INTEGER NOT NULL DEFAULT 0 CHECK (gpu_count >= 0),
    gpu_indices TEXT NOT NULL DEFAULT '[]',
    cpu_hint INTEGER,
    state TEXT NOT NULL CHECK (state IN (
        'queued', 'starting', 'running', 'stopping', 'finished',
        'failed', 'stopped', 'lost', 'waiting_for_worker'
    )),
    queue_position INTEGER,
    priority TEXT NOT NULL DEFAULT 'normal',
    expected_seconds REAL,
    submission_key TEXT,
    submission_digest TEXT,
    recipient TEXT,
    exit_code INTEGER,
    exit_signal INTEGER,
    stop_reason TEXT,
    stop_requested_at REAL,
    runner_pid INTEGER,
    runner_pgid INTEGER,
    runner_boot_id TEXT,
    runner_version TEXT,
    descendants_exited INTEGER CHECK (descendants_exited IN (0, 1)),
    launch_error TEXT,
    gpu_idle_since REAL,
    last_probe_at REAL,
    created_at REAL NOT NULL,
    started_at REAL,
    finished_at REAL,
    CHECK ((submission_key IS NULL) = (submission_digest IS NULL))
);
CREATE INDEX jobs_by_worker_queue ON jobs(worker_id, state, queue_position);
CREATE INDEX jobs_by_owner ON jobs(owner_user_id, created_at);
CREATE INDEX jobs_by_state ON jobs(state);
CREATE UNIQUE INDEX jobs_unique_submission_key
    ON jobs(owner_user_id, submission_key) WHERE submission_key IS NOT NULL;
CREATE UNIQUE INDEX jobs_unique_queue_slot
    ON jobs(worker_id, queue_position) WHERE state = 'queued' AND queue_position IS NOT NULL;

CREATE TABLE queue_changes (
    id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    actor_user_id TEXT REFERENCES users(id) ON DELETE SET NULL,
    actor_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    from_position INTEGER NOT NULL,
    to_position INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX queue_changes_by_worker ON queue_changes(worker_id, created_at);

CREATE TABLE queue_change_impacts (
    change_id TEXT NOT NULL REFERENCES queue_changes(id) ON DELETE CASCADE,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    delay_seconds REAL NOT NULL,
    PRIMARY KEY (change_id, job_id)
);
CREATE INDEX queue_change_impacts_by_job ON queue_change_impacts(job_id);

CREATE TABLE queue_previews (
    id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    actor_user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    actor_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    from_position INTEGER NOT NULL,
    to_position INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    impacts TEXT NOT NULL DEFAULT '[]',
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    committed_at REAL
);
CREATE INDEX queue_previews_by_expiry ON queue_previews(expires_at);

CREATE TABLE events (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    recipient TEXT,
    type TEXT NOT NULL CHECK (type IN (
        'job_started', 'job_finished', 'job_failed', 'job_stopped', 'job_lost',
        'worker_ready', 'worker_degraded', 'lease_failed', 'lease_ended',
        'checkpoint_requested'
    )),
    worker_id TEXT,
    job_id TEXT,
    lease_id TEXT,
    details TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX events_by_user ON events(user_id, sequence);

CREATE TABLE tunnels (
    id TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    remote_port INTEGER NOT NULL CHECK (remote_port BETWEEN 1 AND 65535),
    transport TEXT NOT NULL DEFAULT 'orch' CHECK (transport IN ('orch', 'tailcat')),
    address TEXT,
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'closed')),
    created_at REAL NOT NULL,
    closed_at REAL
);
CREATE INDEX tunnels_by_owner ON tunnels(owner_user_id, state);
CREATE INDEX tunnels_by_worker ON tunnels(worker_id);

CREATE TABLE notebooks (
    id TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
    job_id TEXT REFERENCES jobs(id) ON DELETE SET NULL,
    tunnel_id TEXT REFERENCES tunnels(id) ON DELETE SET NULL,
    cwd TEXT NOT NULL,
    notebook_path TEXT,
    url_token TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('starting', 'running', 'stopped', 'failed')),
    created_at REAL NOT NULL,
    stopped_at REAL
);
CREATE INDEX notebooks_by_owner ON notebooks(owner_user_id, state);

CREATE TABLE settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    bootstrap_user_id TEXT REFERENCES users(id),
    shared_group_id TEXT REFERENCES worker_groups(id),
    bootstrapped_at REAL
);
INSERT INTO settings (id) VALUES (1);
"""
