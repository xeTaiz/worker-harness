# Worker Harness (forreal): architecture

Status: draft for review. Supersedes nothing yet; the existing `worker-harness`
deployment stays untouched. This system is a new deployment: new orchestrator,
new workers, new Headscale, new database. No data migration.

## 1. Scope

In scope:

- Multi-user control plane: users, API keys, browser sessions, one-time invites.
- Worker groups as the access primitive; worker kinds `personal`, `shared`,
  `ephemeral`.
- Jobs on workers with one supervisor contract; shared GPU queue; CPU jobs start
  immediately.
- Ephemeral workers with two launchers: Slurm (`sbatch` from the user's machine)
  and local (admin drops an extra worker instance onto a host).
- Storages with on-disk identity markers.
- Headscale integration: group tags, policy, pre-auth keys, one-line installer.
- Tunnels and Marimo owned by users.
- Clients: OMP/pi extension and MCP server (Claude Code) sharing one API client;
  web UI (public job board, user pages, admin pages).
- Stage 2: tailcat gateway for API access and direct per-tunnel connections.

Out of scope (removed, not deferred inside this codebase):

- Pi agent orchestration (orchestrator/pm/task sessions), session bridge, Herdr,
  semantic router, TUI, local-DB CLI paths.
- Mount management (rclone etc. stays host-managed by users).
- Hostile-user isolation. Users sharing a worker share its OS account and files.

## 2. Principles

1. The server derives every authority from an authenticated principal. Clients
   never supply owners, groups or recipients as authorization input.
2. Access to compute flows through worker groups. Ownership of work flows
   through users.
3. A worker's identity and group come from its Tailnet identity (node + tags),
   never from its self-report. Ephemeral workers additionally hold a scoped
   registration token.
4. One job supervisor, one launch/probe/stop contract, for every worker kind.
5. Cluster and machine credentials stay on the user's machine. The server stores
   no SSH keys for clusters.
6. Schema is versioned (`PRAGMA user_version`, numbered migrations). No
   per-boot ALTER probing.
7. Modules are small and single-purpose: routers per resource, repositories per
   aggregate, transport separate from command construction.

## 3. Topology

```mermaid
flowchart LR
  subgraph VPS
    HS[Headscale]
    DERP[derper<br>(stage 2, open relay for tailcat)]
    ORCH[orchestrator<br>API :12889 / registration :12888]
    WEB[web UI]
    AUTH[Authelia]
    GW[wh-gateway<br>(stage 2)]
  end
  subgraph Tailnet[Tailnet: orchestrator + workers only]
    PW[personal workers]
    SW[shared workers]
    EW[ephemeral workers<br>Slurm / local]
  end
  CLI[extension / MCP client] -->|stage 1: HTTPS + API key| ORCH
  CLI -.->|stage 2: tailcat| GW --> ORCH
  ORCH -->|tailscale ssh| PW & SW & EW
  PW & SW & EW -->|heartbeat :12888| ORCH
  WEB --> ORCH
  AUTH -.protects admin pages.- WEB
  ORCH -->|admin API| HS
```

Users are not Tailnet members. A user's personal worker is (it is a worker).

## 4. Entities and schema v1

```mermaid
erDiagram
  USER ||--o{ API_KEY : has
  USER ||--o{ WEB_SESSION : has
  INVITE }o--|| USER : "created by admin"
  USER }o--o{ WORKER_GROUP : member
  WORKER_GROUP ||--o{ WORKER : contains
  WORKER_GROUP }o--o{ STORAGE : requires
  WORKER }o--o{ STORAGE : "observes marker"
  WORKER ||--o| LEASE : "ephemeral only"
  USER ||--o{ LEASE : reserves
  USER ||--o{ JOB : owns
  WORKER ||--o{ JOB : runs
  USER ||--o{ EVENT : receives
  USER ||--o{ TUNNEL : owns
  USER ||--o{ NOTEBOOK : owns
  QUEUE_CHANGE }o--|| USER : "actor"
```

Tables (key columns only):

| Table | Columns |
| --- | --- |
| `users` | id, username, display_name, password_hash, is_admin, disabled, created_at |
| `api_keys` | id, user_id, label, token_hash, prefix, created_at, last_used_at, revoked_at |
| `web_sessions` | id, user_id, token_hash, csrf_token, expires_at |
| `invites` | id, code_hash, created_by, user_id (target), expires_at, used_at |
| `worker_groups` | id, name, kind (`shared`/`personal`/`named`), tailnet_tag, created_at |
| `group_members` | group_id, user_id |
| `storages` | id (UUID, written into `.wh-storage`), name, description |
| `group_storages` | group_id, storage_id (required set) |
| `workers` | id, name, kind (`personal`/`shared`/`ephemeral`), group_id, tailnet_node_id, machine_id_hash, status, telemetry columns, last_heartbeat |
| `worker_storages` | worker_id, storage_id, path, observed_at, write_verified_at |
| `leases` | worker_id, owner_user_id, launcher (`slurm`/`local`), request_id, policy JSON, token_hash, state, scheduler fields, initial_job_id, finished_at |
| `jobs` | id, owner_user_id, actor_id, worker_id, name, command, gpu_count, gpu_indices, cpu_hint, state, queue_position, submission_key, priority, expected_seconds, runner proof fields, created/started/finished |
| `queue_changes` | id, worker_id, actor_id, job_id, from/to, created_at, plus `queue_change_impacts` (job_id, delay_seconds) |
| `events` | sequence, user_id, recipient (optional sub-address), worker_id, job_id, type, details, created_at |
| `tunnels` | id, label (DNS label of the tunnel origin), owner_user_id, worker_id, remote_port, transport (`orch`/`tailcat`), address, state; plus `tunnel_tickets` and `tunnel_sessions` (hashed, bound to tunnel + user) |
| `notebooks` | id, owner_user_id, worker_id, job_id, url_token_hash, state |
| `settings` | singleton: bootstrap_user_id, headscale config refs |

Dropped versus the old systems: `pi_sessions*`, `failures` (folded into events),
`port_forwards` (now `tunnels`), `zerotier_ip`, anonymous mode, operator token,
`EXIT:` markers, `cluster:` id prefixes, `notify_recipient_id` as authority.

## 5. Identity and credentials

| Credential | Who | How issued | Used for |
| --- | --- | --- | --- |
| Web session (cookie + CSRF) | humans in browser | login | web pages, key management |
| API key `whk_…` | humans via clients | web page, one-command setup (`/setup/<token>`), or invite redemption | extension, MCP, CLI |
| Invite code (one-time) | new user's client | admin web page | `POST /enroll` (stage 2: also registers the tailcat client key) |
| Worker identity | workers | Tailnet node + tag (WhoIs) | registration, heartbeat |
| Lease token | ephemeral workers | client generates, server stores hash | first registration of a lease |

Bootstrap: `orchestrator bootstrap-admin --username …` creates the first admin
and the `shared` group. Every user gets a `personal` group on creation.

Client credential lookup (extension and MCP): `WH_API_KEY`, then
`WH_API_KEY_FILE`, then `${AGENT_SECRETS_DIR:-~/.config/agent-secrets}/worker-harness.api-key`.
Fail closed.

## 6. Access rules

| Resource | User sees | Admin sees |
| --- | --- | --- |
| Worker | workers of groups they belong to | all |
| Job detail, logs, stop | own jobs | all (read), stop own unless break-glass |
| Queue board for a worker | all jobs on visible workers (redacted: no command/logs for others' jobs) | all |
| Reorder on a worker | `shared`/`named`: any member, audited; `personal`/ephemeral: owner only | all |
| Events stream | own events | own events (orchestrator logs hold the rest) |
| Tunnels, notebooks | own | all |
| Storages | storages of their groups | all |
| Job board (per-GPU timeline) | anonymous: shared/named workers, read-only; signed in: every visible worker, reorder where allowed | all |

## 7. Workers

Kinds:

| Kind | Group | Lifetime | Typical host |
| --- | --- | --- | --- |
| `personal` | owner's `personal` group | persistent | the user's own machine; mounts every share the user needs, including cluster shares; preferred for admin work, data moves and Slurm preparation |
| `shared` | `shared` or a `named` group | persistent | GPU servers |
| `ephemeral` | reserving user's `personal` group | one lease | a Slurm allocation, or an extra instance on any host |

Registration (port 12888):

1. Orchestrator resolves the peer address with Tailscale WhoIs: node id, hostname,
   tags.
2. Tag `tag:wh-worker-<group>` determines the group; `tag:wh-personal-<user>`
   determines a personal worker; `tag:wh-ephemeral` requires a valid lease token.
3. Self-reported fields are telemetry only (GPUs, CPU load, RAM, disk, storage
   markers, machine-id hash, local disks, `~/.cache` target, home mounts,
   root overlay).

The extension compares the local `/etc/machine-id` hash with personal workers
and labels the match `this machine`, so agents know they may also act directly.

Isolation: every worker container is started `--contain` with its own
persistent home (`~/.local/share/wh-worker/state/<instance>/home`) and its own
`/tmp`; the installing user's home (in particular `~/.ssh` and `~/.config`), the
host `/tmp` and site-wide bind paths are not visible. Persistent workers keep a
writable root overlay in the same state directory (an overlay directory on
rootless Apptainer, an ext3 image on SUID installations, otherwise
`--writable-tmpfs` with a log line), so installs survive restarts; on SUID hosts
without fakeroot jobs are not root inside, so `apt` still cannot install system
packages. Personal workers may mount chosen non-hidden host home folders at the
same place in the worker home (`~/Work/...` keeps working); the installer offers
a checklist. This protects the installer's host files; it is not isolation
between the users of one worker: a persistent worker's home and overlay are
shared by every job on it, so a shared worker is a trusted-group environment.
On shared machines install workers under a dedicated host account.

## 8. Storages

- Each share root contains `.wh-storage` with the storage UUID.
- The storage name is also its directory inside worker containers: every worker
  sees a share at `/data/<storage name>` whatever its host mount path (installer
  and hand-written `storages.json` use `name` = storage name), so a job command is
  portable across workers. Names match `[a-z0-9][a-z0-9_-]{0,63}`.
- Workers report which markers they see and at which path. A required storage at
  another path makes the worker `degraded` with a visible reason; an optional one
  is flagged on that storage only (`path_ok: false`). Write verification only
  uses workers that see the share at its canonical path.
- A group's required storages that a worker does not see make it `degraded` with
  a visible reason.
- Write propagation is checked separately: a write probe per (worker, storage)
  on first sighting and on demand, recorded as `write_verified_at`. Read-only
  observation never implies write visibility.
- Slurm mapping verification reads the same marker on the login node and runs
  the write probe from the user's personal worker.
- Besides shares, `storages.json` may list local disks (`"local": true`,
  mounted at `/local/<name>`, no marker, never shared or verified) and one
  `~/.cache` target inside a share or local disk (default
  `.wh-cache/<worker hostname>`, avoiding cross-machine lock contention on
  SMB/rclone shares; a shared path is allowed).

## 9. Jobs

- CPU jobs (`gpu_count = 0`) start immediately on any visible worker. Agents read
  CPU telemetry and choose cores and workers themselves.
- GPU jobs enter the per-worker FIFO. Priority is metadata, not ordering.
  Reordering uses preview/commit with an audit trail of delays caused to others.
- GPU idle handoff (600 s of non-display inactivity while another GPU job waits)
  applies to `shared`/`named` workers only, never to personal or ephemeral ones.
- Idempotent submission via `submission_key` (same key and digest replays, a
  different digest conflicts).
- The initial job of a lease is the only job that waits for its worker to
  register.

Supervisor contract (one `wh-runner`, merged from both predecessors):

| Operation | Behavior |
| --- | --- |
| `run` | subreaper; writes `runtime.json`; executes the job script with the GPU mask |
| `stop` | sticky TERM to the process tree, KILL after grace; records reason |
| `signal checkpoint` | USR1 to the job (Slurm warning time) |
| proof | `result.json` with exit code, `descendants_exited`, `boot_id`, `finished_at`; only this marks completion |

Probe states seen by the orchestrator: `absent`, `starting`, `running`,
`finished`, `lost`, `launch_failed`.

## 10. Ephemeral workers (leases)

One mechanism, two launchers:

| Step | Slurm launcher | Local launcher |
| --- | --- | --- |
| reserve | client `POST /api/v1/leases` (owner = principal) with token hash and policy | same |
| Tailnet key | orchestrator mints an ephemeral, single-use pre-auth key with `tag:wh-ephemeral` | same |
| stage | client copies run directory to the cluster share via its SSH profile | client writes run directory locally |
| start | `sbatch` on the login node from the user's machine | `systemd-run --user` transient unit with a unique instance name |
| observe | client reports scheduler state | client reports unit state |
| end | walltime or cancel; Headscale drops the ephemeral node | stop or TTL; same |

Ephemeral workers live in the reserving user's personal group, so only that user
(and admins) see them. Parallel instances on one host use unique instance names
and must not leak loop devices (stop must terminate every process in the
container: instance started with a PID namespace).

## 11. Events

One table, keyed by user. Types: `job_started`, `job_finished`, `job_failed`,
`job_stopped`, `worker_ready`, `worker_start_failed`, `worker_degraded`,
`lease_finished`, `checkpoint_requested`. `recipient` is an optional sub-address
so a specific client session gets its own events; the SSE route only ever
returns the caller's events.

## 12. Tunnels and notebooks

- Stage 1: tunnels are authenticated HTTP/WebSocket reverse proxies at the
  orchestrator, forwarding over the Tailnet. Each tunnel is served on its own
  origin `<label>.<WH_TUNNEL_DOMAIN>` (wildcard DNS + certificate), dispatched by
  `Host` on the control listener, so a tunnelled app's JavaScript never shares an
  origin with the control UI (whose `wh_session` cookie is host-only) or with
  another tunnel. Browsers log in with a one-time ticket swapped for a per-tunnel
  `wh_tunnel` cookie; agents send their bearer API key. Raw TCP tunnels arrive with
  tailcat in stage 2.
- Stage 2: each tunnel is a `tailcat serve <port> --allow=<owner client keys>`
  process on the worker; the owner receives the address; traffic is peer-to-peer.
- Marimo runs with native token auth; the token is delivered only to the owner.

## 13. Headscale integration and installer

- Creating a group: orchestrator adds `tag:wh-worker-<group>` (tag owner and ACL
  rules modelled on the worker tag) to the Headscale policy (policy stored in the
  Headscale database) and saves it.
- Group page: `curl -fsSL https://<orch>/install/<one-time-token> | bash`. Runs as
  the current user: downloads the image, writes config, installs systemd user
  units, joins with a short-lived single-use pre-auth key for the group tag,
  lists the group's required storages and reports which markers it sees.
- Personal worker installer: same, with `tag:wh-personal-<user>`.
- Client setup ("Get started" tab): `curl -fsSL https://<orch>/setup/<one-time-token> | bash`
  stores a new API key, installs the OMP extension and the Claude Code MCP server
  where those clients exist and optionally chains into the personal worker installer
  (CONTRACTS §4.1, §10.1).
- Ephemeral nodes: ephemeral pre-auth keys, removed by Headscale when offline.
- Minimum Headscale version to be confirmed against: database policy mode,
  tags on pre-auth keys, WhoIs.

## 14. Stage 2: tailcat

- `wh-gateway` (Go, tailcat library) next to the orchestrator: persistent server
  key and pre-shared key (stable address), pinned DERP region,
  `AllowClient` looks up registered client node keys, `DisconnectClient` on
  revocation, forwards to the API port. The API still requires the API key.
- Client: extension/MCP ships the tailcat CLI (or libtailcat via Bun FFI) and runs
  `forward <addr> <local>:<api>` with a persistent client key.
- `POST /enroll` (public): one-time invite code + client public key → API key +
  gateway address. Only public write endpoint.
- DERP: a separate `derper` container. Headscale's embedded DERP verifies clients
  against Tailnet nodes by default and would reject tailcat clients.
- Soak test (multi-day connection through DERP and across client restarts) before
  relying on it.

## 15. Repository layout

```
worker-harness/
  server/            FastAPI app (routers/, repos/, migrations/, services/)
  runner/            wh-runner (stdlib only, staged onto workers)
  worker/            image (Dockerfile, Singularity.def), entrypoint, daemon, launcher
  client/            TypeScript: shared API client, OMP/pi extension, MCP server, Slurm client
  web/               web UI (board, user pages, admin)
  deploy/            compose for VPS (orchestrator, web, headscale, derper), installer templates
  gateway/           stage 2, Go
  docs/
```

Provenance (taken from, then adapted):

| Component | Source |
| --- | --- |
| auth, auth routes, queue board, scheduling estimate, usage | `worker-harness` multi-user branch |
| leases, Slurm client, discovery, setup wizard, allocation wrapper, job events | local-slurm branch (server + extension) |
| runner | both `job_runner.py` versions, merged |
| worker daemon telemetry, Tailnet identity reuse | multi-user branch |
| worker Slurm mode, multi-root binds, `--contain` | local-slurm branch |
| web UI | multi-user branch minus Pi views |

## 16. Open items

- O1 Extension packaging: monorepo `client/`. OMP marketplaces accept
  `git-subdir` plugin sources, so the extension installs from a subdirectory.
- O2 Headscale version on the new host.
- O3 GitHub remote for this repository.
