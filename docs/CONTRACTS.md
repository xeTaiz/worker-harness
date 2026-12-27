# Cross-component contracts (stage 1)

Normative for every slice. `ARCHITECTURE.md` explains why; this file fixes
names, shapes and commands. Change it only together with every consumer.

## 0. Tooling and layout

| Dir | Language | Package / entry | Test command |
| --- | --- | --- | --- |
| `server/` | Python 3.12, FastAPI, pydantic v2, aiosqlite, argon2-cffi, httpx, uvicorn | `server/src/wh_server/`, console script `wh-server` | `cd server && uv run pytest` |
| `runner/` | Python ≥3.9 stdlib only (runs on workers and Slurm nodes) | `runner/wh_runner.py` | `cd server && uv run pytest ../runner/tests` |
| `worker/` | bash + Python ≥3.9 stdlib daemon | `worker/daemon/wh_worker_daemon.py`, `worker/start-wh.sh`, `worker/entrypoint.sh`, `worker/image/` | `cd server && uv run pytest ../worker/tests` |
| `client/` | TypeScript on Bun | `client/src/`; OMP extension manifest in `client/package.json` | `cd client && bun test` |
| `web/` | static HTML/CSS/vanilla JS, no build step | `web/index.html` (board + user), `web/admin/index.html` | `cd client && bun test ../web/tests` (DOM-free logic tests only) |
| `deploy/` | compose, Dockerfiles, templates | `deploy/` | `cd server && uv run pytest ../deploy/tests` |
| `tests/e2e/` | pytest, real components on loopback | `tests/e2e/test_stack.py` | `cd server && uv run pytest ../tests/e2e` |

`uv` lives at `~/.local/bin/uv` in the dev sandbox. No test may touch the real
home config, the network, Headscale or a real Tailnet.

## 1. Server process and config

One process, two listeners: control API `WH_API_PORT` (default 12889), worker
registration `WH_REGISTRATION_PORT` (default 12888). The control app also serves
`WH_WEB_DIR` statically at `/` (board/user UI) and `/admin/` (admin UI).

| Env | Meaning |
| --- | --- |
| `WH_DB_PATH` | SQLite file (default `/var/lib/wh/wh.sqlite`) |
| `WH_PUBLIC_URL` | external base URL of the control API, e.g. `https://wh.example` |
| `WH_WEB_ORIGIN` | exact browser origin for CSRF/Origin checks |
| `WH_WEB_DIR` | static web root |
| `WH_TAILSCALE_SOCKET` | tailscaled socket used for WhoIs and `tailscale ssh` |
| `WH_HEADSCALE_URL`, `WH_HEADSCALE_API_KEY_FILE`, `WH_HEADSCALE_USER` | Headscale (>= 0.28) admin API; user named as owner of the harness tags in the policy (`<user>@`) |
| `WH_WORKER_IMAGE` | image reference installers download (docker ref or SIF URL) |
| `WH_TRUSTED_PROXY_HOPS` | number of trusted reverse-proxy hops for client IP |
| `WH_ASSETS_DIR` | installer/runner assets (default `/opt/wh/assets`: `worker/` without tests, `runner/wh_runner.py`, `client/install/` without tests) |
| `WH_REGISTRATION_URL` | base URL workers use for `/register` (default `http://wh-orchestrator:<WH_REGISTRATION_PORT>`); returned in install bundles and lease grants |
| `WH_DERP_HOST` | DNS name (no scheme, no port) of the DERP relay for SSH to workers (§4.3); unset: no SSH access. The relay must accept clients that are not registered in its tailnet. If connections fail with an immediate EOF, check `derp.server.verify_clients` of its Headscale |
| `WH_DERP_PORT`, `WH_DERP_STUN_PORT` | HTTPS port (default 443) and STUN UDP port (default 3478) of that relay |

Images: `xetaiz/wh-orch:forreal` (orchestrator, OCI) and the worker SIF built from `worker/image/Singularity.def`, pushed as `oras://docker.io/xetaiz/wh-worker:forreal-sif` (`WH_WORKER_IMAGE`). `xetaiz/wh-worker:forreal` (OCI) is the build base only.
Public URL of the first deployment: `https://worker-harness.d0me.xyz`. Headscale:
`https://wh-hs.d0me.xyz`, MagicDNS base `wh.d0me.xyz`. `GET /api/v1/health`, `GET /api/v1/derpmap.json` and `GET /worker-update.sh` are public.

CLI: `wh-server serve`, `wh-server bootstrap-admin --username NAME` (prompts the
password twice, no echo; creates the admin, the `shared` group and the admin's
`personal` group; fails if already bootstrapped).

## 2. Ports (dependency inversion)

`wh_server/ports.py` defines Protocols; production adapters live beside them;
fakes live in `wh_server/testing/fakes.py`. Routers receive them via app state.

```python
class TailnetIdentity(BaseModel):
    node_id: str; hostname: str; dns_name: str; addresses: list[str]; tags: list[str]

class TailnetResolver(Protocol):
    async def whois(self, peer_ip: str) -> TailnetIdentity | None: ...

class TransportResult(BaseModel):
    exit_code: int; stdout: str; stderr: str

class WorkerTransport(Protocol):  # production: `tailscale ssh <ssh_user>@<dns_name> <cmd>`
    async def run(self, worker: "WorkerRecord", command: str, *, stdin: bytes | None = None,
                  timeout: float = 60) -> TransportResult: ...

class HeadscaleClient(Protocol):
    async def ensure_tag(self, tag: str) -> None: ...            # adds tagOwners + ACL rules, saves policy
    async def create_preauth_key(self, *, tags: list[str], ephemeral: bool, reusable: bool,
                                 expires_in_seconds: int) -> str: ...  # tags-only key (no user): the tags own the node
    async def delete_node(self, node_id: str) -> None: ...
```

Fakes record calls and are configurable (identities by IP, scripted transport
responses keyed by command prefix, deterministic preauth keys).

## 3. Errors, auth, CSRF

- Errors: HTTP status plus `{"detail": {"code": "UPPER_SNAKE", "message": "..."}}`.
  Validation errors keep FastAPI's 422 shape.
- Inaccessible private objects: 404 `NOT_FOUND` (never 403 leaking existence).
- Bearer `Authorization: Bearer whk_<token_urlsafe(32)>` = API key. Invalid bearer
  never falls back to the cookie.
- Cookie `wh_session` (HttpOnly, SameSite=Strict, Secure unless loopback) = web
  session, 12 h absolute. Cookie mutations need `Origin == WH_WEB_ORIGIN` and
  header `X-CSRF-Token`.
- `Principal { user_id, username, is_admin, credential_kind: "api_key"|"web_session", actor_id }`,
  `actor_id` = `api_key:<uuid>` / `web_session:<uuid>`.
- Dependencies: `require_user` (any), `require_web_user`, `require_admin_web`
  (admin + web session; admin API keys get 403 `WEB_SESSION_REQUIRED`).
- Login rate limit: 5 failures/min per username and per client IP → 429.
- Headscale outages never turn a committed change into a 500: tags are ensured lazily where a key is minted (install-token redeem, lease creation, group creation before insert); adapter failures map to 502 `HEADSCALE_UNAVAILABLE` and leave no partial state. Policy read-modify-write is serialized in-process.

## 4. Control API (`/api/v1`)

Timestamps are Unix seconds (float). IDs are UUID strings.

### 4.1 Auth and enrollment

| Method path | Auth | Body → Response |
| --- | --- | --- |
| POST `/auth/login` | public | `{username,password}` → `{user, csrf_token}` + cookie |
| POST `/auth/logout` | web | → 204 |
| GET `/auth/me` | web | → `{user, csrf_token}` |
| POST `/auth/password` | web | `{current_password,new_password}` → 204 (revokes own sessions) |
| GET `/auth/keys` | web | → `[ApiKeyView]` |
| POST `/auth/keys` | web | `{label}` → 201 `{key: ApiKeyView, token}` (token shown once) |
| DELETE `/auth/keys/{id}` | web | → 204 |
| POST `/enroll` | public, one-time invite | `{invite_code, label, password?}` → `{user, api_key: {key, token}, orchestrator_url}`; sets password if given |
| POST `/setup-tokens` | web | `{label?, worker: "none"\|"persistent" = "none", pool: bool = true}` → `SetupTokenView` (single use, 1 h) |
| GET `/setup/{token}` (no `/api/v1`) | public | → `text/x-shellscript` client setup script (does not consume) |
| POST `/setup/{token}/redeem` | public, single use | `{hostname, label?}` → `SetupBundle` |

`UserView {id, username, display_name, is_admin, disabled, created_at}`.
`ApiKeyView {id, label, prefix, created_at, last_used_at, revoked_at}`.
`SetupTokenView {token, command, expires_at, worker}` where
`command = "curl -fsSL <WH_PUBLIC_URL>/setup/<token> | bash"`.
`SetupBundle {api_key, orchestrator_url, worker_install_command: str|null}`: redeeming issues a
new API key for the token's user (label: request `label`, else the token's, else
`setup <hostname>`) and, for `worker: "persistent"`, a personal persistent install token
(§4.3, 1 h) whose `command` is `worker_install_command`. Tokens are stored hashed; unknown,
used, expired tokens and tokens of disabled users are 404 (a disabled user's token is not
consumed). The script is `WH_ASSETS_DIR/client/install/setup.sh.tmpl` with `{{PUBLIC_URL}}`
and `{{TOKEN}}` replaced; it is described in §10.

### 4.2 Admin (`require_admin_web`)

| Method path | Body → Response |
| --- | --- |
| GET/POST `/admin/users` | POST `{username, display_name, is_admin, password?}` → 201 `UserView` (also creates personal group) |
| PATCH `/admin/users/{id}` | `{display_name?, disabled?, is_admin?}` → `UserView` |
| POST `/admin/users/{id}/password` | `{password}` → 204 |
| POST `/admin/users/{id}/invites` | `{ttl_seconds=86400}` → 201 `{code, expires_at}` |
| GET/POST `/admin/groups` | POST `{name}` (`[a-z0-9-]{2,32}`) → 201 `GroupView`; calls `HeadscaleClient.ensure_tag("tag:wh-worker-<name>")` |
| PUT `/admin/groups/{id}/members` | `{user_ids}` → `GroupView` |
| PUT `/admin/groups/{id}/storages` | `{storage_ids}` → `GroupView` |
| POST `/admin/groups/{id}/install-tokens` | `{ttl_seconds=3600}` → `InstallTokenView` |
| GET/POST `/admin/storages` | POST `{name, description}` (`name` matches `[a-z0-9][a-z0-9_-]{0,63}`, else 422; rows created earlier are left as they are) → 201 `StorageView` (id is the marker content) |
| POST `/admin/storages/{id}/verify` | → `StorageVerification` (write probe, §7) |

`GroupView {id, name, kind: "shared"|"personal"|"named", tailnet_tag, members: [UserView], storages: [StorageView]}`.
`StorageView {id, name, description, container_path, marker: ".wh-storage"}`; `container_path` = `/data/<name>`, the fixed path of the share inside every worker container (§7).
`StorageVerification {storage_id, verified_at, writer: {worker_id, worker_name, path}|null, results: [{worker_id, worker_name, path, role: "writer"|"reader"|"skipped", ok, write_verified_at: float|null, error: str|null}]}` (`writer` null = no online worker reports the storage at its canonical path). Holders reporting a non-canonical path take no part: they are listed with `role: "skipped"`, `ok: false`, `error: "non-canonical path <path>"`.
`InstallTokenView {token, command, expires_at, kind: "persistent"|"ephemeral", group_id}` where
`command = "curl -fsSL <WH_PUBLIC_URL>/install/<token> | bash"`.

### 4.3 Workers, storages, installers

| Method path | Auth | Body → Response |
| --- | --- | --- |
| GET `/workers` | user | → `[WorkerView]` (visible only) |
| GET `/workers/{id}` | user | → `WorkerView` |
| PATCH `/workers/{id}/pool` | owner/admin | `{enabled: bool}` → `WorkerView` (pool workers only; `false` drains active and queued jobs with 60 s grace) |
| POST `/workers/{id}/ssh` | visible worker | `{client_key: "nodekey:<64 lowercase hex>"}` → `{address, derpmap_url}`; starts or reuses the caller's tailcat listener for this key |
| POST `/workers/{id}/update` | `require_admin_web` | `{force: bool = false}` (body optional) → `WorkerView`; requests an image update, see **Updates** below |
| DELETE `/workers/{id}/update` | `require_admin_web` | → `WorkerView`; cancels a waiting update |
| POST `/workers/update` | `require_admin_web` | → `{requested: [{worker_id, name}], unsupported: [{worker_id, name}], command}`; requests an update of every persistent worker that supports it. `requested` includes workers with an earlier pending update, which stays as it is |
| GET `/worker-update.sh` (no `/api/v1`) | public | → `text/x-shellscript`, the static `WH_ASSETS_DIR/worker/install/worker-update.sh` for the first update of a worker (§9) |
| GET `/derpmap.json` | public | → Tailscale DERP map with one region (ID 900, code `wh`) from `WH_DERP_*`; 404 when `WH_DERP_HOST` is unset |
| GET `/storages` | user | → `[StorageView]` of the user's groups |
| POST `/workers/personal/install-tokens` | user | `{kind: "persistent"|"ephemeral", ttl_seconds?, lease?: LeaseSpec, pool?: bool = true}` → `InstallTokenView` (personal group of caller) |
| GET `/install/{token}` | public | → `text/x-shellscript` installer (does not consume); also at `/api/v1/install/{token}` |
| POST `/api/v1/install/{token}/redeem` | public, single use | `{hostname, machine_id_hash}` → `InstallBundle` |

`WorkerView {id, name, hostname, kind: "personal"|"shared"|"ephemeral"|"pool", group: {id,name,kind}, status: "online"|"offline"|"degraded", health_reasons: [str], machine_id_hash: str|null, gpus: [Gpu], cpu: {cores, load1, used_percent}|null, ram: {total_gb, used_gb}|null, storages: [{storage_id, name, path, write_verified_at, path_ok: bool, path_error: str|null}], missing_storages: [StorageView], lease: LeaseView|null, local_volumes: [{name, path, total_gb, free_gb}]|null, cache_path: str|null, home_mounts: [str]|null, overlay: {kind: "dir"|"image"|"tmpfs"|"none", size_mb: int|null, free_mb: int|null}|null, pool_enabled: bool|null, owner_active: bool|null, owner_active_reason: str|null, memory_limit_mb: int|null, image_revision: str|null, update_supported: bool, activity: {jobs: int, sessions: int|null}, update: WorkerUpdate|null, last_heartbeat: float|null}`.
`path_ok` = the reported path equals the storage's `container_path`; otherwise `path_error = "storage <name> at <path>, expected /data/<name>"`. A storage required by the worker's group at a wrong path makes the worker `degraded` with that string as health reason; an optional storage at a wrong path is storage-scoped only (entry `path_ok: false`, worker status unaffected). Either way the storage counts as observed (not in `missing_storages`).
`Gpu {index, uuid, name, memory_total_mb, memory_used_mb, utilization_percent, busy, allocated_job_id, usable}`. Telemetry fields may be null (no heartbeat yet, or activity unknown). `usable` is the single server-side eligibility predicate (known idle activity and not claimed by the harness); dispatch, forecasts and every client display use it, and null `busy` never means free.
`name` is a display name; `hostname` is a DNS-safe label generated by the server (`wh-<kind>-<first 8 hex of worker id>`), used as Tailnet hostname and instance name.
`machine_id_hash` is returned for `personal` and `pool` workers to their owner; `home_mounts` is returned only for `personal` workers to their owner. A `pool` worker is visible to its owner, admins, and users sharing at least one `named` group with the owner (`shared` excluded).
`local_volumes`, `cache_path`, `home_mounts` and `overlay` echo the worker's last `WorkerReport` (§5); each is null when the daemon did not report it (older daemons, or no heartbeat yet).

`InstallBundle {authkey, tags, login_server, orchestrator_registration_url, worker_kind, group_id, worker_id, worker_name, hostname, image, required_storages: [StorageView], lease_token?: str, lease?: LeaseView, pool?: {authkey, tags, worker_kind: "pool", worker_id, worker_name, hostname}, files: {"start-wh.sh": str, "wh-worker.service": str, "wh-worker-pool.service"?: str, "wh-pool-watch.py"?: str}}`.
`image` is a SIF reference with a startscript (`oras://…` SIF built from `worker/image/Singularity.def`, or an https SIF URL); OCI images without a startscript are not valid worker images.
`login_server` = `WH_HEADSCALE_URL`. `orchestrator_registration_url` is a base URL (`http://<orch tailnet addr>:12888`); the daemon POSTs `<base>/register`.
`tags` (InstallBundle, LeaseGrant) is informational: the Tailnet tag is bound to the pre-auth key (Headscale >= 0.28 assigns a tagged key's tags at registration and rejects `--advertise-tags` on pre-auth-key logins), so no worker-side config (`worker.json`, lease settings) carries tags.
Ephemeral registration without a valid lease token: 401 `LEASE_TOKEN_REQUIRED` / `INVALID_LEASE_TOKEN`. A known `worker_id` returning with a different kind, group or owner: 409 `IDENTITY_CONFLICT`.

**Updates.** A restart ends every job and session in the worker's container, so an update waits
until nothing runs there, unless an administrator forces it.
`WorkerUpdate {id, state: "waiting"|"installing"|"succeeded"|"failed", force, message: str|null, waiting_for: {jobs, sessions}|null, requested_by: str|null, requested_at, finished_at: float|null}`
is the worker's latest update (`null`: none, or cancelled). `activity`, and `waiting_for` while
`waiting`, count what a restart would end now: `jobs` is the larger of the server's active jobs and
the reported number, `sessions` is `null` when the worker did not report it. While `waiting`,
`message` says what the update waits for, otherwise it is the worker's message.

1. `waiting`: from the request on, no queued job of the worker starts. New jobs, CPU jobs included and
   also while the worker is offline, are `queued`. Running jobs continue. The held queue ends no other
   job: no preemption of the paired pool worker and no GPU idle handoff.
2. `installing`: a heartbeat response carried the update (§5). It does so when the server has no
   active job on the worker and the report shows `activity` 0/0. With `force`, at once. A job that is
   `starting` but not launched yet then stays so and is launched after the update.
3. The worker confirms the update with the first `update_result` that has its id. Until then, for
   5 minutes after the first sending, every such heartbeat carries the same update, and a report
   with activity means that the worker ignored it: back to `waiting`.
4. `succeeded` or `failed`: as reported. Also `failed`: when a report more than 6 minutes after the
   first sending still does not confirm the update, 30 minutes after the first sending when the
   worker is silent since, and 30 minutes after the confirmation when there is no result. Queued jobs
   then start. A later `succeeded` or `failed` with the same id is still recorded. A first
   confirmation after that holds the jobs again, because the restart may still come.

Jobs must not start before a restart that can still come. The launcher gives up 24 minutes after it
accepted the update (§9), and the last activity check and the stop can add about a minute. The hold
lasts 30 minutes from the confirmation, which comes after the acceptance. The launcher looks for an
update every 5 seconds, and the next report confirms it. So a report that does not name the update
one minute after the last sending means that the launcher did not accept it.

Results with another id are ignored. A cancelled update that the worker reports as `installing` had
already started, so it counts again. A new request replaces an ended update with a new id. A request
for a waiting update keeps its id and can only add `force`.
Errors: 409 `UPDATE_NOT_SUPPORTED` (the last report had no `update_supported: true`: the message has
the command for the first update; ephemeral workers are never updated), 409 `UPDATE_IN_PROGRESS`
(request or cancel while `installing`), 404 `NOT_FOUND` (cancel without a pending update).

**SSH access.** The orchestrator only authorizes: SSH data goes from the client's
tailcat to the listener on the worker, directly or through the DERP relay. There is
one listener per worker, user and client key (`ssh_listeners`), run by
`/usr/local/lib/wh/wh_listener.py` in the worker image with directory
`<harness_dir>/ssh/<listener id>` and session records in `<harness_dir>/sessions`.
Sessions on `shared` workers get no GPUs.

Errors of `POST /workers/{id}/ssh`: 404 `NOT_FOUND` (unknown, invisible or never
registered worker), 409 `POOL_UNSUPPORTED`, 409 `WORKER_OFFLINE`, 503
`RELAY_NOT_CONFIGURED`, 409 `WORKER_IMAGE_OUTDATED` (the image has no listener
helper), 502 `LISTENER_FAILED` (message: the helper's error), 422 for a malformed key.

Every 30 s the server stops listeners whose credential is no longer valid (revoked
key, expired session, disabled user), whose worker the user can no longer see, or
that had no request for 24 h. On a reachable worker access ends within 2 minutes of
a revocation. Clients repeat the request during long sessions. A listener keeps its
row until it was stopped, also while its worker is offline. The row is also deleted
when the worker image has no listener helper, because the worker then restarted.

### 4.4 Jobs and queue

| Method path | Auth | Body → Response |
| --- | --- | --- |
| POST `/jobs` | user | `JobCreate` → 201 `JobView` (replay → 200 same job); waits up to 20 s for the launch, then returns the job as `starting` while the launch goes on |
| GET `/jobs` | user | `?worker_id&state&limit` → own `[JobView]` (admins: `?all=true`) |
| GET `/jobs/{id}` | owner/admin | → `JobView` |
| PATCH `/jobs/{id}` | owner | `{name?, expected_seconds?, priority?, gpus?}` (queued only), `{min_vram_gb?, min_ram_gb?, min_cpus?}` (until the job has ended) → `JobView` |
| POST `/jobs/{id}/stop` | owner | `{reason?}` → `JobView` |
| GET `/jobs/{id}/logs` | owner/admin | `?tail=200` or `?after=<byte offset>` (both: 422 `INVALID_QUERY`) → `{lines: [str], truncated, next_offset}` |
| GET `/jobs/{id}/logs/stream` | owner/admin | `?after=<byte offset>` or `Last-Event-ID`; SSE `event: log`, `id: <byte offset after the line>`, data = one complete line; keepalive comment every 15 s; final `event: end`, data = terminal job state |
| GET `/workers/{id}/queue` | visible worker | → `QueueBoard` |
| POST `/workers/{id}/queue/preview` | see rules | `{job_id, to_position}` → `QueuePreview` |
| POST `/workers/{id}/queue/commit` | same actor | `{preview_id}` → `QueueBoard` |
| GET `/queue/changes` | user | `?worker_id` → `[QueueChange]` |
| GET `/usage` | user | → `{per_user: [...], per_worker: [...]}` (gpu_seconds, cpu_job_seconds) |
| GET `/board` | optional | → `JobBoard` (anonymous: shared/named workers only) |

`JobCreate {worker_id, name, command, gpu_count=0, gpus?: [int], min_vram_gb?, min_ram_gb?, min_cpus?, cwd?, expected_seconds?, priority="normal" (low|normal|high), storages?: [str], submission_key?, recipient?}`.
Pool workers require `pool_enabled` (else 409 `POOL_DISABLED`) and non-empty `storages` all observed on the worker (else 422 `MISSING_STORAGE`); non-pool workers reject non-empty `storages` with 422 `STORAGES_POOL_ONLY`. Every job on a pool worker gets `preemptible: true`, `WH_PREEMPTIBLE=1`, and `WH_PREEMPT_GRACE=60`. Preemption stops pool jobs with `stop_reason: "preempted"` and 60 s grace (triggered by owner host activity, paired personal GPU job submission, or `pool_enabled: false`). A personal job for exact GPUs preempts only pool jobs on these GPUs, and only if it can start then. No pool job is preempted for a job that would still wait for a job ahead of it. SSH access and notebooks on pool workers return 409 `POOL_UNSUPPORTED`.
CPU job on an offline or never-registered worker: 409 `WORKER_UNAVAILABLE`, unless an image update is pending.
`gpu_count == 0` starts immediately; `> 0` enters the worker's queue. CPU jobs are `queued` only on a paused pool worker or while an image update is pending (§4.3), and afterwards start without waiting for queued GPU jobs.
`gpus` (all worker kinds): the job runs on exactly these GPUs of the worker, started together. The order is kept in `gpu_indices` and `CUDA_VISIBLE_DEVICES`, so the first one is the job's `cuda:0`. `gpu_count` may be omitted and becomes the length of the list. Without `gpus`, the job takes any `gpu_count` GPUs, lowest free index first. The server stores the device UUIDs and resolves them to indices when the job is claimed, so a new numbering does no harm. Errors (all 422): `INVALID_GPUS` for an empty list, duplicates or a different explicit `gpu_count`, and `UNKNOWN_GPU` for an index that the worker does not currently report with a UUID (the message lists the available ones).
`min_vram_gb` (per GPU), `min_ram_gb` and `min_cpus` (numbers > 0) declare what the job needs at least. They are information for other users only: the server does not check, reserve or limit anything because of them. Everyone who may see the job in `QueueBoard` or `JobBoard` sees them. `min_vram_gb` for a job without GPUs: 422 `INVALID_REQUIREMENTS`.
Queue rule: each worker has one ordered queue, and queued GPU jobs are considered in this order on the usable GPUs. A job for exact GPUs starts when all of them are free and not reserved, else they are reserved for it. A job for any GPUs starts on the lowest free GPUs that are not reserved. If there are too few, all GPU jobs behind it wait. So jobs for different GPUs pass each other, and no job behind a waiting job can take its GPUs. A job whose GPU is no longer reported stays `queued` and reserves only its other GPUs.
PATCH: an omitted field stays unchanged. An explicit null clears a minimum, or returns a job from `gpus` to any GPUs with the same `gpu_count`. Other fields cannot be null (422 `INVALID_UPDATE`). A `gpus` list also sets `gpu_count`. Other `gpus` than before, also in another order, move the job to the end of the queue, because its old place could delay other jobs without a preview. The same `gpus` change nothing. `gpus` on a job without GPUs: 422 `INVALID_GPUS`. A field that needs a queued job, or any field on a job that has ended: 409 `JOB_NOT_QUEUED`.
The digest for `submission_key` includes `gpus` and the minimums only when they are set, so keys used before these fields existed still replay.
`JobView {id, worker_id, owner: {id, username}, name, command, cwd, gpu_count, gpus: [int|null]|null, min_vram_gb, min_ram_gb, min_cpus, gpu_indices, state, queue_position, priority, expected_seconds, submission_key, created_at, started_at, finished_at, exit_code, stop_reason, preemptible, storages, failure_reason, lease_id, worker_offline_since, worker_update}`.
`gpus` is null for a job that takes any GPUs, else the current indices of its GPUs in the requested order, with null for a GPU that the worker no longer reports. The minimums are null when not declared. `gpu_indices` has the GPUs of a started job.
`worker_update` is `"waiting"` or `"installing"` while the job is `queued` and a pending image update of its worker keeps it from starting (§4.3), else null. `QueueBoard` and the workers of `JobBoard` have the same field for the whole queue.
States: `queued`, `starting`, `running`, `stopping`, `finished`, `failed`, `stopped`, `waiting_for_worker` (lease initial job only).
Jobs on an offline worker keep their state and GPUs and are probed again when it returns; `worker_offline_since` is the worker's last heartbeat while the job is active and the worker is offline, else null. When the worker's lease has ended, its active jobs end. A job that ends without a result (process gone, job directory missing, allocation ended) is `failed`, or `stopped` when a stop was requested, with a `failure_reason`; jobs are never restarted automatically. A job that provably was not launched, because the connection to the worker failed before the launch command, stays `starting` with its GPUs and is launched again. While its worker is offline, the paired worker (personal or pool worker of the same machine) can take these GPUs. The job then goes from `starting` back to `queued`, to the front of the queue and without GPUs or an event, and waits for them. The same happens to a job for exact GPUs when the worker returns with another GPU numbering. There is no other way back to `queued`. It is `failed` with a `failure_reason` when the worker itself cannot write the job's files, or when launching failed for 10 minutes while the worker was online. A stop ends such a job as `stopped` at the latest with the next reconcile pass, and at once when the worker is offline and no launch command was ever sent.
`{id}` in the `/jobs/{id}` paths may be a prefix of 8-35 characters that is unique among the caller's jobs (admins: all jobs). Several matches: 409 `AMBIGUOUS_JOB_ID`.
Logs: `next_offset` (raw bytes) is the `after` of the next read. `tail` reads at most the last 1 MiB, `truncated` = earlier output exists; the unterminated last line of an unfinished job is included, and `next_offset` is its start. `after` returns the complete lines of one 64 KiB chunk, `truncated` = the chunk was full, read again; a full chunk without a newline counts as one line, and an unterminated last line is returned only when the job is terminal. Of a line redrawn with carriage returns, logs and stream return the last non-empty segment.
`QueueBoard {worker_id, revision, worker_update, entries: [{job_id, position, owner: {username}, name, gpu_count, gpus, min_vram_gb, min_ram_gb, min_cpus, expected_seconds, eta_start, eta_assumed, state, mine}]}` (`gpus` and the minimums as in `JobView`; others' entries: no command; active jobs have `position: null`, `eta_start = started_at`, `eta_assumed: false`; queued `eta_start` is the `JobBoard` projection's `start`, `null` when the worker is offline or the job cannot be projected; `eta_assumed` = the projection's `start_assumed`).
`QueuePreview {preview_id, worker_id, job_id, from_position, to_position, revision, impacts: [{job_id, owner: {username}, delay_seconds}], expires_at}` (only jobs whose projected start changes; projected with the `JobBoard` rules).
`JobBoard`, the per-GPU timeline (`GET /board`). Optional auth: anonymous callers see shared workers of
shared/named groups only, with `can_reorder: false` and `mine: false`; a valid session cookie or API key
sees every worker visible to the caller (§6, incl. personal/ephemeral; admins all) with `can_reorder` and
`mine` filled. Invalid or expired credentials of any kind are treated as anonymous (never 401 on this route).
```
{generated_at, assumed_seconds: 3600, horizon_seconds: 604800,
 workers: [{id, name, kind, group: {id, name, kind}, status, worker_update, revision, can_reorder,
  gpus: [{index, uuid, name, memory_total_mb, memory_nominal_gb: int|null,
          vram_class: "<24"|">=24"|">=48"|">=80", usable, external_busy,
          new_job: {tail_start: float|null, head_start: float|null, assumed: bool}}],
   jobs: [{job_id, owner: {username}, name, priority: "low"|"normal"|"high", gpu_count,
           gpus: [int|null]|null, min_vram_gb: float|null, min_ram_gb: float|null, min_cpus: float|null,
           gpu_indices: [int],          // actual for starting/running/stopping, projected for queued
           state, queue_position: int|null, start: float, end: float,
           start_assumed: bool, end_assumed: bool,
           expected_seconds: int|null, mine,
           delay: {total_seconds: int, moved_ahead: [{username, moves: int, delay_seconds: int}]}}],
   new_job: [{gpu_name: str|null, vram_class, tail_start: float|null, head_start: float|null, assumed: bool}]}]}
```
Workers are ordered by group name, worker name; `jobs` lists active GPU jobs (by start) then queued jobs
(by `queue_position`); CPU-only jobs are not on the board. `memory_nominal_gb` is the marketed size,
`round(memory_total_mb / 1024)` (half up; drivers report a bit less, e.g. A6000 49140 → 48, 4090 24564 → 24;
`null` when unknown), and `vram_class` uses its thresholds (unknown counts as `<24`). `external_busy`: a reported GPU neither claimed by a harness job nor
usable (busy, unknown activity or no UUID).
Projection (one pure module, shared with dispatch, QueueBoard ETAs and previews): per-GPU slot simulation of the
queue rule. A queued job for any GPUs starts at the latest of the start of the last such job ahead of it and the
time its `gpu_count`-th GPU frees, on the lowest-index GPUs free then. A queued job for exact GPUs starts at the
latest of that same start and the time its last GPU frees, and does not hold back jobs for other GPUs. A GPU
frees for a job when all jobs ahead that use it have ended. Queued CPU jobs start at `generated_at`. While an
image update is pending, no queued job starts before all active jobs ended, and every start is
`start_assumed`. Active jobs keep their
`started_at` (else `created_at`) and end at `started_at + expected_seconds`; if unknown or already past,
at `generated_at + assumed_seconds` (`end_assumed`). A queued job without `expected_seconds` runs
`assumed_seconds` (`end_assumed`). `external_busy` GPUs free at `generated_at + assumed_seconds`. A start
that waits on an assumed release or follows an assumed start is `start_assumed` (its end too). Jobs that
cannot be projected get `start = generated_at`, `end = start + duration`, `gpu_indices: []`, both flags true.
This is the case when the worker is offline, when one of the job's exact GPUs is no longer reported (GPU jobs
behind it that need its other GPUs then wait too), or when `gpu_count` is above the number of GPUs that remain
(all GPU jobs behind it then wait too). Jobs beyond
`horizon_seconds` are still returned; the client splits days. `new_job`: one entry per distinct
(`gpu_name`, `vram_class`) among the worker's `gpus`, in order of first appearance in `gpus`: start of a
hypothetical 1-GPU job of unknown duration for exactly the GPU of that class where it starts first, appended
to the queue (`tail_start`) or placed first (`head_start`); `null` when unprojectable; `assumed` when either
start is assumed or null. `gpus[].new_job`: the same for that single GPU (`"gpus": [index]`). Clients
aggregate per VRAM class over the matching worker-level entries only (a free small GPU never makes a busy
large class look available) and show each GPU row its own
`gpus[].new_job` (identical GPUs freeing at different times get different waits). `delay`: sum of positive `queue_change_impacts` of the job,
grouped by the actor of each committed change (`moves` = changes that delayed it), largest first.
`QueueChange {id, worker_id, job_id, job_name, actor: {username}, from_position, to_position, revision, created_at, impacts}`.
Reorder rules: shared/named workers any member, personal/ephemeral only the owner; previews expire after 60 s and bind actor + revision.
Queue errors: `JOB_NOT_QUEUED` (409), `INVALID_GPUS`, `UNKNOWN_GPU`, `INVALID_REQUIREMENTS`, `INVALID_POSITION` (422), `REORDER_FORBIDDEN` (403), `PREVIEW_ACTOR_MISMATCH` (403), `PREVIEW_EXPIRED`, `PREVIEW_COMMITTED`, `QUEUE_CHANGED` (409).

### 4.5 Leases (ephemeral workers)

| Method path | Auth | Body → Response |
| --- | --- | --- |
| POST `/leases` | user | `LeaseCreate` → 201 `LeaseGrant` (replay by `request_id` → 200) |
| GET `/leases` | user | → own `[LeaseView]` |
| GET `/leases/{id}` | owner/admin | → `LeaseView` |
| PATCH `/leases/{id}` | owner | `LeaseObservation` → `LeaseView` |

`LeaseSpec {name, launcher: "slurm"|"local", gpu_count, cpus?, memory_mb?, walltime_seconds, max_pending_seconds=86400, slurm?: {cluster, partition, account?, qos?}}`. `name` is a display name only.
`LeaseCreate {request_id, token_hash (sha256 hex of the client-generated lease token), spec: LeaseSpec, initial_job?: {name, command, gpu_count, cwd?, expected_seconds?}}`.
`LeaseGrant {lease: LeaseView, worker_id, hostname, authkey, tags: ["tag:wh-ephemeral"], login_server, orchestrator_registration_url, initial_job_id?}`.
Lease settings JSON (staged for `start-wh.sh --lease`) carries `login_server` and uses `hostname` (never the display name) as `worker_name`; it carries no tags.
`LeaseView {id, worker_id, owner: {id, username}, spec, state, scheduler_job_id, reason, created_at, ready_at, finished_at, expires_at}`.
Deadlines: before `ready`, `expires_at = created_at + max_pending_seconds` (the join key is valid that long); at `ready`, `expires_at = ready_at + walltime_seconds + 300`. Execution walltime is measured from allocation start, never from reservation.
States: `reserved → submitted → pending → starting → ready → ending → ended` plus `failed`, `cancelled`.
`LeaseObservation {state, scheduler_job_id?, reason?, observed_at}` (client-side transitions up to `starting`, and `cancelled`/`failed`/`ended`; `ready` comes only from registration).
A worker whose lease is terminal or expired still gets `stop_requested: true` from `/register` (same worker id, valid token hash) instead of 401.

### 4.6 Events

GET `/events?after=<seq>&recipient=<str>` (user): SSE, `id: <sequence>`,
`event: wh-event`, data = `Event`; keepalive comment every 15 s. With `?once=1`
returns JSON `[Event]` and closes. Only the caller's events; `recipient` filters
to events tagged with that sub-address (events without a recipient are always
included).
`Event {sequence, type, worker_id, job_id, lease_id, recipient, details, created_at}`.
Types: `job_started`, `job_finished`, `job_failed`, `job_stopped`,
`job_preempting`, `worker_ready`, `worker_degraded`, `lease_failed`, `lease_ended`, `checkpoint_requested`.

### 4.7 Notebooks

| Method path | Auth | Body → Response |
| --- | --- | --- |
| POST `/notebooks` | user, visible worker | `{worker_id, cwd, notebook_path?}` → 201 `NotebookView` (starts marimo as a CPU job with a random token) |
| GET `/notebooks`, GET `/notebooks/{id}`, DELETE `/notebooks/{id}` | owner | DELETE stops the job |

`NotebookView {id, worker_id, job_id, remote_port, marimo_token, state}` (owner only). marimo
listens on `127.0.0.1:<remote_port>` of the worker. The server reserves the port before it submits
the job: the lowest port from 28000 to 28999 that no `starting` or `running` notebook on the worker
uses, else 409 `NO_FREE_PORT`. The port is free again when the notebook has ended or is deleted, or
when the job cannot be submitted. `job_id` is null while the job is being submitted. `remote_port`
is null only for old stopped notebooks whose port is unknown.

The server does not forward traffic to worker ports. Clients open a notebook through a tailcat
forward (§10) at `http://127.0.0.1:<local port>/?access_token=<marimo_token>`.

## 5. Registration API (port 12888)

POST `/register` with `WorkerReport`; ephemeral workers add
`Authorization: Bearer <lease token>`.

`WorkerReport {worker_id, name, ssh_user, harness_dir, machine_id_hash, boot_id, daemon_version, gpus: [Gpu without allocated_job_id] + per-GPU {workload_process_count, display_only, activity_valid}, cpu: {cores, load1, used_percent}, ram: {total_gb, used_gb}, disk: {total_gb, used_gb}, storages: [{storage_id, path}], lease_id?, startup_error?, local_volumes?: [{name, path, total_gb, free_gb}], cache_path?: str|null, home_mounts?: [str], overlay?: {kind: "dir"|"image"|"tmpfs"|"none", size_mb: int|null, free_mb: int|null}, pool_host?: {owner_active: bool, owner_active_reason: str|null, memory_limit_mb: int|null, oom_kill_count: int|null, pool_gpu_uuids: [str]}, image_revision?: str|null, update_supported?: bool, activity?: {jobs: int, sessions: int}|null, update_result?: {id, status: "installing"|"succeeded"|"failed", message: str}|null}`.
GPU telemetry fields (`utilization_percent`, `memory_used_mb`, `busy`, `workload_process_count`) are `null` when `activity_valid` is false (fail closed); the server accepts null.
Container environment (all optional; absent from older daemons, and a report without a field clears the previous value):
`local_volumes` = statvfs of each `/local/<name>` the launcher lists in `WH_LOCAL_VOLUMES` (comma-separated names); `cache_path` = resolved target of `$HOME/.cache` when it is a symlink into `/data` or `/local`, else null; `home_mounts` = host `$HOME` folder names mounted at `<container home>/<name>` (personal workers only); `overlay` = root filesystem overlay: `dir` (overlay directory, rootless fakeroot) or `image` (ext3 image) persist across restarts, `tmpfs` (`--writable-tmpfs`) does not, `none` = read-only; `size_mb` = configured size (null for `dir`/`tmpfs` when unbounded), `free_mb` = free space in the overlay when measurable.

Image updates (all optional; absent from older daemons): `image_revision` = git revision the image was
built from, at most 64 characters (`-dirty` appended when tracked files were modified);
`update_supported` = the host launcher can update this worker; `activity` = harness jobs
(`wh_runner… launch` processes, also those the server no longer tracks) and interactive or SSH sessions
that now run in this container; `update_result` = progress or outcome of the last update the worker
accepted, repeated in every report, `message` at most 500 characters. Updates by `worker-update.sh`
(§9) have ids of their own, which the server does not know and ignores.

Server: WhoIs(peer IP) → tags decide kind/group:
`tag:wh-worker-<group>` → shared/named; `tag:wh-personal-<username>` → personal;
`tag:wh-ephemeral` → requires valid lease token, group = owner's personal.
No identity or no matching tag → 403 `UNKNOWN_NODE`. A `worker_id` bound to a
different `node_id` → 409 `IDENTITY_CONFLICT`. A node that returns under a new `worker_id`
(same kind, group and owner) supersedes its old worker row: 409 `IDENTITY_CONFLICT` while the
old row is not offline and has active jobs; once it is offline, those jobs end.

Response `{worker_id, kind, group_id, status, heartbeat_seconds: 30, stop_requested: bool, update: {id, force: bool}|null}`.
`update` asks the worker to install the current image (§4.3 **Updates**, §9). The same id is repeated until a report has an `update_result` with it, so the daemon passes each id on once. Older daemons ignore the field.
`status` is `degraded` when a required storage of the group is missing or reported at a path other than `/data/<storage name>` (reason `storage <name> at <path>, expected /data/<name>`), or the daemon reported a startup error. Unknown markers and optional storages at wrong paths are never degrading (§4.3).
Offline after 120 s without report.
A lease token whose lease is terminal or expired, presented by that lease's own
worker, is answered `200` with `stop_requested: true` (nothing is recorded), so
the daemon exits. The Tailnet node of a finished lease is deleted once its
worker is offline (immediately if it already is; else by the offline sweep).

## 6. Runner contract (`wh_runner.py`)

Staged by the orchestrator to `<harness_dir>/bin/wh_runner-<sha256[:12]>.py`.
Job directory `<harness_dir>/jobs/<job_id>/`, written by the orchestrator before launch:

| File | Writer | Content |
| --- | --- | --- |
| `script.sh` | orchestrator | `#!/bin/bash` + `cd <cwd>` + command |
| `env.json` | orchestrator | `{"CUDA_VISIBLE_DEVICES": "0,1" or "", "WH_JOB_ID": ..., ...}` |
| `sandbox.json` | orchestrator (pool only) | `{"network": false, "storages": ["/data/..."], "oom_score_adj": 1000, "pool_host_file": "/var/lib/wh/pool-host.json"}` |
| `launch.json` | runner `launch` | `{requested_at}` |
| `runtime.json` | runner | `{job_id, pid, pgid, boot_id, started_at, runner_version}` |
| `output.log` | runner | combined stdout/stderr |
| `result.json` | runner | `{exit_code, signal, finished_at, boot_id, descendants_exited: true, stop_reason, oom: bool}` |
| `launch_error.json` | runner | `{error, at}` |

Commands (all print one JSON object to stdout, exit 0 unless the command itself failed):

| Command | Behavior |
| --- | --- |
| `launch <jobdir>` | detaches (double fork, new session), becomes subreaper, writes `runtime.json`, runs `script.sh`; returns after `runtime.json` exists or `launch_error.json` was written |
| `probe <jobdir>` | `{state: absent|starting|running|finished|lost|launch_failed, runtime?, result?}`; `lost` = launched, but no process that runs or can still start the job is left (or boot changed), no result; without `runtime` when it died before `runtime.json` |
| `stop <jobdir> --reason R --grace S` | TERM to the whole tree, KILL after S; sticky; result records `stop_reason` |
| `signal <jobdir> --name checkpoint` | USR1 to the job's process group |

Completion is proven only by `result.json` with `descendants_exited: true`.

## 7. Storage markers and write verification

Root of every share contains `.wh-storage` whose first line is the storage UUID.
Canonical path: a storage's name is its container directory; every worker must
see it at `/data/<storage name>` (`StorageView.container_path`), whatever the
host mount path, so job commands are portable across workers.
Workers scan `WH_STORAGE_ROOTS` (colon-separated container paths, default all
direct children of `/data`) and report `{storage_id, path}`.
Write verification (`POST /admin/storages/{id}/verify`): only online workers
reporting the storage at its canonical path take part (others: `skipped`,
`ok: false`, `error: "non-canonical path <path>"`). Pick one as writer, write
`<path>/.wh-probe-<uuid>` with a random payload through `WorkerTransport`, then
read it on every other such worker within 30 s (250 ms polling). Set
`write_verified_at` for writer and readers that saw the exact payload. Probes
are left in place.

## 8. Tailnet tags and Headscale policy

| Tag | Holder |
| --- | --- |
| `tag:wh-orchestrator` | orchestrator |
| `tag:wh-worker-<group>` | shared/named workers (`shared` group: `tag:wh-worker-shared`) |
| `tag:wh-personal-<username>` | personal workers |
| `tag:wh-pool-<username>` | preemptible pool workers paired with the user's personal machine |
| `tag:wh-ephemeral` | lease workers (ephemeral pre-auth keys) |

ACL rules per worker tag: orchestrator → worker `*` (all ports; the
orchestrator uses only SSH) and Tailscale SSH as `["autogroup:nonroot", "root"]`
(the installing user, or `root` for a fakeroot worker, §9: Tailscale SSH maps
`autogroup:nonroot` to any account except uid 0); worker → orchestrator `:12888`.
`HeadscaleClient.ensure_tag` adds exactly these rules for a new tag, plus
`tagOwners` entries for the tag and `tag:wh-orchestrator` when missing (Headscale
0.28 rejects a policy whose rules name a tag without an owner), and adds missing
users to an existing orchestrator → tag SSH rule; it never removes anything and
writes nothing when the policy is up to date. `wh-server sync-policy` runs
`ensure_tag` for every group's `tailnet_tag` and `tag:wh-ephemeral`.

## 9. Worker launcher and image

- Image built from `worker/image/Dockerfile` (label `org.worker-harness.runtime=1`),
  SIF via apptainer. Contains tailscale, python3, the daemon, nvidia userspace
  bits via `--nv`.
- `entrypoint.sh`: userspace tailscaled with `--ssh`; passes `TS_AUTHKEY` to
  `tailscale up` only when the backend state is `NeedsLogin`; never passes
  `--advertise-tags` (the tag comes from the tagged pre-auth key; Headscale
  >= 0.28 rejects advertised tags on pre-auth-key logins); starts the daemon.
- `start-wh.sh <sif> [--instance NAME] [--lease SETTINGS_JSON]`: always uses
  `instance start` (PID namespace is implied; never pass `--no-init`) so stopping
  it ends every process; unique instance names allow parallel instances; binds
  storage host paths to `/data/<name>` from `~/.config/wh-worker/storages.json`
  (`[{"name": "<storage name>", "host_path": "/abs/path"}]`). `name` must equal
  the server's storage name: any other name lands the share at a non-canonical
  path, which the server reports (§4.3, §7). Hand-written files follow the same rule.
  Further optional `storages.json` entries: local disks
  `{"name": "<name>", "host_path": "/abs", "local": true}` → `/local/<name>`
  (no marker, not a storage, reported as `local_volumes`), and at most one
  `{"cache": "/data/<name>/<dir>"}` (or `/local/<name>/<dir>`, inside a
  configured entry; normalized, no `:`/`,`), passed as `WH_CACHE_TARGET`.
- Isolation (persistent and lease workers alike): `--contain
  --no-mount=cwd,hostfs --home <state>/home:<container home>
  --workdir <state>/work`, where `<state>` is
  `~/.local/share/wh-worker/state/<instance>` (lease: `<run dir>/runtime`). The
  worker sees its own persistent home, its own `/tmp` and `/var/tmp`, the
  storages, local disks and its credentials; never the host home (`~/.ssh`,
  `~/.config`), working directory, hostfs or site-wide `bind path` entries.
  `--contain` alone keeps the site-wide entries out. Do not add `bind-paths` to
  `--no-mount`: since SingularityCE 4.4.0 it also leaves out `/etc/resolv.conf`,
  and the worker then cannot find the login server.
  `worker.json` `home_mounts: ["Work", ...]` (personal workers; names of
  non-hidden directories directly in the host home, never resolving to or
  containing `~/.ssh`/`~/.config`) binds `~/<name>` at `<container home>/<name>`.
  This protects the installing user's host files; everyone whose jobs run on a
  persistent worker shares its home and overlay (a trusted-group environment).
- Root overlay (persistent workers only; `worker.json` `overlay`:
  `auto` (default) | `dir` | `image` | `tmpfs`, `overlay_size_mb` default 20480):
  `dir` = `--overlay <state>/overlay` for rootless Apptainer when the kernel
  mounts overlayfs unprivileged (Linux >= 5.11) or `fuse-overlayfs` exists;
  `image` = `--overlay <state>/overlay.img`, an ext3 image created once with
  `<runtime> overlay create --size <overlay_size_mb> [--sparse]` (`--sparse` when
  the runtime's help lists it; Singularity 3.8 does not) for SUID runtimes, then
  reused; otherwise `--writable-tmpfs` with a log line (changes are lost on
  restart). On SUID hosts without fakeroot the user inside is the host user, so
  `apt` still cannot install system packages; user-level installs in writable
  paths persist.
- Container env from `start-wh.sh`: `WH_LOCAL_VOLUMES` (comma-separated local
  disk names), `WH_HOME_MOUNTS` (comma-separated), `WH_CACHE_TARGET`,
  `WH_OVERLAY_KIND` (`dir|image|tmpfs|none`), `WH_OVERLAY_SIZE_MB` (image only).
  The entrypoint links `$HOME/.cache` → `WH_CACHE_TARGET` (creating the
  target; a real `~/.cache` is moved to `~/.cache.old` once) and removes a stale
  link when no target is set. The daemon reports them as `local_volumes`
  (statvfs of `/local/<name>`), `home_mounts`, `cache_path` (resolved
  `$HOME/.cache` link into `/data` or `/local`) and `overlay` (`free_mb` =
  statvfs of `/`) (§5).
- Fakeroot: Tailscale SSH needs CAP_SETGID to switch to the SSH user, which a
  rootless runtime lacks. `start-wh.sh` adds `--fakeroot` when
  `WH_FAKEROOT=1`, or, with `WH_FAKEROOT` unset, when the runtime is rootless
  (`<runtime> buildcfg` reports `*_SUID_INSTALL=0`, or `=1` without a setuid
  `LIBEXECDIR/{apptainer,singularity}/bin/starter-suid`, or the config file has
  `allow setuid = no`; not when invoked as root) and the user (name or uid) has
  ranges in `/etc/subuid` and `/etc/subgid`; `WH_FAKEROOT=0` disables it, SUID
  installations and an unreadable `buildcfg` launch without it. Under fakeroot
  the SSH user is the image's `root` (`SSH_USER`/`USER`/`LOGNAME=root`, so the
  daemon reports `ssh_user: root`; home `/root`, bound to `<state>/home`);
  container root maps to the host user, so files jobs write on bind mounts are
  owned by the host user. Without fakeroot the SSH user is the invoking host
  user (home `/home/<user>`). The chosen mode is logged.
- Persistent install: systemd user unit `wh-worker.service`, plus optional paired pool worker unit
  `wh-worker-pool.service` (`~/.config/wh-worker-pool`, `start-wh.sh --pool`, `wh-pool-watch.py`,
  `MemoryMax=50% RAM`, `CPUWeight=idle`, `IOWeight=1`, `bwrap` per-job sandbox with no network,
  read-only rootfs, and only declared `/data/<storage>` mounts). The pool instance gets
  `--bind /dev/full`, because `bwrap --dev` needs it and `--contain` leaves it out. Ephemeral local
  install: `systemd-run --user --unit wh-ephemeral-<lease> --property=RuntimeMaxSec=<walltime>`.
- The install command updates an existing worker in place: if the user already has a complete
  persistent worker on the host, a persistent install runs `worker-update.sh` instead. The worker
  keeps its id, settings and files, and the token is not redeemed. Ephemeral installs are not affected.
- `WH_NEW_WORKER=1` creates a new worker and keeps the files of the old one: after the download it stops
  the old worker and renames its state directory to
  `~/.local/share/wh-worker/old-state/<hostname>-<time>`. Only the Tailnet identity, the SSH listener
  keys and runtime files are deleted from it. If any other file is left, also a job log, the directory
  stays, and the installer prints where the files are and how to move them into the new worker's home.
  Links on the host that point into the old state directory have to be set again.
- The installer records the absolute runtime path it found as `runtime` in
  `worker.json` / lease settings (systemd user units have a minimal PATH), and
  `overlay_size_mb: 20480` for persistent workers.
- The installer asks (via `/dev/tty`) for the host path of every storage the group
  requires, suggests mounts whose `.wh-storage` matches, rejects paths without the
  right marker and writes `~/.config/wh-worker/storages.json` with
  `name` = storage name, so jobs see each share at `/data/<storage name>`.
  Without a terminal it uses found mounts and reports the rest as missing.
  Persistent installs then ask for optional local disks, an optional `~/.cache`
  target (a configured `/data/<name>` or `/local/<name>` plus a directory,
  default `.wh-cache/<worker hostname>` to avoid cross-machine lock contention on
  SMB/rclone; a shared path is allowed) and, for personal workers, which non-hidden
  host home folders to mount (`home_mounts`; `.ssh`/`.config` are never offered).
  Without a terminal existing local disks and cache are kept and `home_mounts` is `[]`.
- Slurm: `worker/slurm/wh-allocation.sh` runs `start-wh.sh --lease` inside the
  allocation and handles signals/walltime.
- Updates (persistent workers): when a heartbeat response has `update` (§5), the daemon checks
  its activity again unless `force` is true, then writes `<WH_DIR>/update-requested`: line 1
  the id, line 2 `force` for a forced update. The launcher on the host reacts to that marker.
  It downloads the image while the old instance still runs, validates it, checks the activity
  again directly before the stop unless forced, stops the instance and starts one with the new
  image and host files. It gives up when it cannot stop the instance within 24 minutes after it
  accepted the marker: later the server may have started jobs again (§4.3). For the same reason
  the daemon ignores an `update` whose report was sent more than 15 s ago, and the launcher
  reports an update as `failed` when its marker is 45 s old or older.
  Jobs of all users can write to `WH_DIR`, so the host trusts nothing in it: it accepts only a
  strictly matched id and flag, and never follows a symlink there. The image reference comes
  only from `image` in the host's `worker.json`. The installer writes it from the bundle; without
  it the launcher uses `oras://docker.io/xetaiz/wh-worker:forreal-sif`.
- Acceptance of a new image: every start of the instance gets a random `WH_START_ID`. The daemon
  writes it to `<WH_DIR>/reported` after its first completed report. When that file has the id of
  this start within 180 s, the launcher accepts the image. Otherwise it starts the previous image
  and host files again.
- Releases: every worker (instance) has its own directory
  `~/.local/share/wh-worker/images/releases/<instance>/`: one directory per release with the image
  and its host files, `current` (symlink to the accepted release), `trial` (a release that is not
  accepted yet) and `result.json` (the last `update_result`). `status/` has a copy of `result.json`
  for the daemon and is mounted read-only at `/etc/wh/update`. Under `--fakeroot` a job can make
  that mount writable, so the host never reads `status/`, and a job could forge the `update_result`
  that the daemon reports. `WH_UPDATE_DIR` names the mount point. It is set only by a launcher that
  can update the worker, and the daemon then reports `update_supported: true`. The personal and the
  pool worker of one host update independently, also at the same time. They share only the
  installed `start-wh.sh`, which selects the worker's release.
- Host files: the image contains the matching `start-wh.sh`, `wh-pool-watch.py` and
  `worker-update.sh` in `/usr/local/share/wh/host/`. They are installed together with the image.
- First update: a worker whose launcher or image does not support updates gets one command on its
  host, as the worker's user: `curl -fsSL <WH_PUBLIC_URL>/worker-update.sh | bash`. It keeps the
  worker id, configuration, state and storages, and waits until the worker is idle. It runs as the
  user unit `wh-worker-update.service`, which continues after a kill or a reboot and disables
  itself at the end. A new image whose check was interrupted 3 times counts as failed. Stopping the
  unit during a check brings the previous version back.
- Downloads: temporary files go next to the image, through `TMPDIR`, `APPTAINER_TMPDIR` and
  `SINGULARITY_TMPDIR`. SingularityCE 4.x reads only `TMPDIR` for this.
- Replaced names: jobs can write to `WH_DIR`. If `work`, `work/tmp`, `work/var_tmp` or a used overlay
  name is a link or has the wrong file type, the launcher moves it to
  `<state>.replaced-<name>-<time>-<pid>` without following it and starts with an empty one. If `home`
  was replaced, the worker does not start, because an empty home would hide the files of all users.
  The message names the repair. An old marker that cannot be deleted is renamed. A home mount that
  is blocked is skipped with a warning and not reported.
- Container environment: the launcher writes it to `<state>.env`, beside `WH_DIR` and not in it,
  so that jobs cannot change it. Each line is `NAME="value"`, with a backslash before `\` and `"`.
  The runtimes do not read back every value: `$`, a backtick, a line break, or a `\` at the end or
  before `"` or another `\` stops the start. In the display name, `$`, backticks and `\` become `_`.
- Ended entrypoint: when the daemon or tailscaled ends, the entrypoint ends the other one and
  exits. Jobs go on, but the worker is offline. The launcher checks every 30 s whether a job or a
  session is left in the container. When none is left, it stops the instance and exits with an
  error, and the unit starts the worker again (`Restart=on-failure`). After a `stop_requested` it
  stops the instance at once and exits 0.

## 10. Client

- Credential: `WH_API_KEY`, then `WH_API_KEY_FILE`, then
  `${AGENT_SECRETS_DIR:-~/.config/agent-secrets}/worker-harness.api-key`; fail closed with a clear message.
- Base URL: `WH_ORCHESTRATOR_URL`, then `~/.config/worker-harness/config.json`
  `{"orchestrator_url"}`.
- One API module (`client/src/api.ts`) used by the OMP extension
  (`client/src/extension/`) and the MCP server (`client/src/mcp/`).
- Tools: `wh_read` (logs, jobs, workers) and `wh_dispatch` (run, stop, move, tunnel,
  notebook, cluster_submit). `tunnel` takes `op` list, add
  or remove; `notebook` takes `op` list, start or stop. `move` edits a queued job and previews `to_position`;
  `confirm: true` commits the move. `worker` parameters accept ID, name or hostname
  (case-insensitive). Slash commands: `/wh-usage` shows usage, `/wh-pool [on|off|status]`
  toggles or inspects this machine's pool worker, `/cluster-add` adds a Slurm cluster.
- SSH: `wh ssh <worker> [command]` (`client/src/cli/main.ts`, installed as
  `~/.local/bin/wh`) runs `ssh -F ~/.config/worker-harness/ssh_config` with the arguments
  unchanged, also as `rsync -e 'wh ssh'`. Its `ProxyCommand` `wh ssh-proxy <worker>` calls
  POST `/workers/{id}/ssh` (repeated hourly) and connects with `tailcat`. Connections are
  shared for 10 minutes through `$XDG_RUNTIME_DIR/worker-harness/` (else `/tmp/wh-<uid>/`);
  keepalives end one whose worker is gone after about 30 s.
  `wh install-ssh-config` adds a `Host wh-*` block to `~/.ssh/config` for other programs;
  there a leading `wh-` is removed when the full name matches no worker, and a connection
  ends with its last session. `.env` and `bunfig.toml` in the current directory have no effect.
- Tunnels: `tunnel` `op: "add"` opens a direct forward with `tailcat forward` and the same access
  as `wh ssh` (POST `/workers/{id}/ssh`, repeated hourly), at `http://127.0.0.1:<port>`; the port
  is the remote port when it is free. For the worker on this machine it is always another one,
  because its services share the loopback of the machine and need the remote port themselves. A
  shared worker on the same machine cannot be recognized: there, start the service before the
  tunnel. The forward listens on loopback only, so the URL is valid only on the machine where the
  session runs. It is open once the worker answers through tailcat, at most 10 s after tailcat
  started. There is no other path: when tailcat is missing, the worker does not answer, or the
  server refuses (`RELAY_NOT_CONFIGURED`, `WORKER_IMAGE_OUTDATED`, `LISTENER_FAILED` and others),
  the call fails with an error that names the reason.
- Notebooks: `notebook` `op: "start"` starts marimo on a worker (§4.7). An agent then opens it with
  `tunnel` `op: "add"` to `remote_port`, a user with `wh tunnel <worker> <remote_port>`. The address
  is the printed URL plus `/?access_token=<marimo_token>`.
- Forwards have IDs `local-<port>` and belong to the agent session: `list` and `remove`
  include them, and they end with the session or its process. A second tailcat mapping leads
  to port 1 of the worker, which refuses connections; when a check there every 15 s gets no
  answer, tailcat is started again on the same local port. A forward is closed when the server
  refuses access or the connection stays down for 5 minutes; `list` then shows why. While it is down, `add` and `list`
  show `reconnecting` with the last error. Within a session a local port is never given to
  another target, also not after its forward has ended, and parallel `add` calls for the same
  worker and port share one forward.
- `wh tunnel <worker> <port>` opens such a forward in the foreground and prints the URL on
  stdout. Ctrl-C ends it with exit code 0. When the forward
  cannot be opened or is lost, it says what to do and exits with 1.
- `wh each --workers a,b [--timeout 60] -- <command>` runs `wh ssh` for each worker in parallel,
  without stdin. When a worker is done, its last 200 lines are printed with the prefix
  `[worker] `, stdout and stderr apart. Of a line over 8192 characters the end is shown after
  `(cut) `. Failed, timed out and unreachable (ssh exit code 255)
  workers are listed on stderr at the end; the exit code is 0 only if all succeeded. The timeout
  ends ssh, not a command that already runs on the worker.
- `wh wait <job>...` reads each job every 10 s until it has ended and prints its state and last
  20 log lines, each with the prefix `| `. Server and network errors are retried, except 400,
  401, 403, 404, 409 and 422. `worker offline since <time>` goes to stderr once per offline
  period. The exit code is 0 only if every job is `finished` with exit code 0. Otherwise it is
  that of the first other job in the order given, and 1 when that job has none or 0 (for example
  a preempted job that exits with 0).
- The end of a job is never lost, and normally told to the agent session once. In OMP, `run`
  starts a host background job (`ctx.startAsyncJob`) that waits like `wh wait`: `finished`
  resolves, other end states reject with the same text. The job's final event is skipped only
  when the session transcript shows that result, as an `async-result` message or in an answer of
  the `wait` tool. It is delivered when the agent has been idle for about 5 s without the result
  in the transcript, and when the session starts again without it. Without `startAsyncJob`, at the
  job limit (`async.maxJobs`), after a cancel or when the session ends first, the final event is
  delivered as well. `/new`, `/fork` and branches start another session with its own events: the
  end of a job that the old session started is told when that session is resumed. Claude Code
  always gets the event. Final events carry the last 20 log lines as `log_tail`, cut to their last
  2000 characters; `job_started` is not delivered.
- `run` takes `notify`, a JavaScript regular expression that is checked before the job is
  submitted. The first matching log line (first 10000 characters of a line) is delivered once.
  The watch ends with the job, or with a message when checking one line took over 100 ms.
- When the event stream ends for good (for example 401), `run` recommends `wh wait` and refuses
  `notify`.
- Session state: `${XDG_STATE_HOME:-~/.local/state}/worker-harness/sessions/<hash>.json` with
  `{recipient, after, since, watches: [{job_id, pattern}], results: [{job_id, host_job_id, since,
  event?}]}`. `after` is the event cursor; it only grows and passes an event only after its
  delivery or after it was saved in `results`. Open `watches` resume with the session. `results`
  are background job results that the transcript has not confirmed. All Claude Code sessions with
  one `--client-key` share a file: changes hold a `flock` on `<hash>.json.lock`, and a `flock` per
  watch lets one process follow it. When that process ends, another running session takes over
  within 30 s, else the next one that starts. Where `flock` is not supported, all work without it.
- tailcat client keys: a pool `wh-1`, `wh-2`, … in
  `~/.config/worker-harness/tailcat/keys/`. A listener serves one tailcat process per key,
  so an exclusive `flock` on `tailcat/wh-<n>.lock` is held until the process has ended.
- "This machine": sha256 hex of `/etc/machine-id` contents (trimmed) equals a
  personal or pool worker's `machine_id_hash` → labelled `this machine`.
- Slurm client state: `${XDG_STATE_HOME:-~/.local/state}/worker-harness/slurm/`,
  cluster profiles `~/.config/worker-harness/clusters.json` with managed SSH configs, known_hosts,
  setup drafts and lock files beside it. The per-machine cluster SSH key pair is
  `${AGENT_SECRETS_DIR:-~/.config/agent-secrets}/worker-harness-cluster.ed25519{,.pub}` (0600, directory 0700).
  A key left at the old `<clusters.json dir>/id_ed25519` is moved there once (managed configs are
  repointed, then the old pair is deleted) on the next `/cluster-add`, `cluster_submit` or lease poll.

### 10.1 Client install (`client/install/setup.sh.tmpl`)

`curl -fsSL <WH_PUBLIC_URL>/setup/<token> | bash` (web "Get started" tab, §4.1), run as the
user on their own machine:

1. Checks `curl` and `python3` before redeeming. If `bun` is not on PATH, asks on the terminal
   whether to run the official bun installer; otherwise the `wh` command and Claude Code are
   skipped.
2. Redeems the token (`{hostname}`) and writes `${AGENT_SECRETS_DIR:-~/.config/agent-secrets}/worker-harness.api-key` (0600) and
   merges `orchestrator_url` into `~/.config/worker-harness/config.json`. An existing different key is replaced only if
   the user agrees on the terminal; otherwise (or without a terminal) it is kept and the new key
   is written to `worker-harness.api-key.new` with a warning.
3. OMP (`omp` on PATH): `omp plugin install github:xeTaiz/worker-harness`; only after that
   succeeds, the old `pi-worker-harness` plugin is uninstalled if present.
4. bun available: a copy of `client/` from the public repo (`git clone --depth 1`, or the
   `main` tarball without git) with `bun install --production` at
   `${XDG_DATA_HOME:-~/.local/share}/worker-harness/client`.
5. `wh` command: bundled from that copy into `~/.local/bin/wh`, then `wh install-ssh-config`.
   Another program at that path is kept as `wh.bak-<timestamp>`. Installs tailcat 0.8.0
   (checksum verified, only on Linux x86_64) into `~/.local/bin` if there is none.
6. Claude Code (`claude` on PATH): `claude mcp remove -s user worker-harness` and
   `claude mcp add -s user worker-harness -- <bun> --no-env-file --config=/dev/null <dir>/src/mcp/main.ts --client-key claude-<hostname>`
   (the flags keep bun from loading `.env` and `bunfig.toml` of the project Claude Code runs in).
7. Runs `worker_install_command` if present (the worker installer, §4.3).
8. Prints a summary and how to verify (`omp`: tools `wh_read`/`wh_dispatch`; `claude mcp list`).

Reruns update in place (one key file, one client copy, one MCP entry). Optional parts that fail
are reported in the summary; the exit status is nonzero only when no key was stored.
