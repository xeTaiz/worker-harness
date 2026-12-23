# Deploying the orchestrator (stage 1)

This guide walks through the first deployment on a new host. It uses the existing
Headscale at `https://wh-hs.d0me.xyz` with MagicDNS base `wh.d0me.xyz`, and SWAG
with Authelia as the HTTPS front at `https://worker-harness.d0me.xyz`
(`WH_PUBLIC_URL` and `WH_WEB_ORIGIN`).

Images: the orchestrator is `xetaiz/wh-orch:forreal` (compose default; override
with `WH_ORCH_IMAGE`). Workers run the SIF
`oras://docker.io/xetaiz/wh-worker:forreal-sif` (`WH_WORKER_IMAGE`, pulled by
installers as-is). It is built from `worker/image/Singularity.def` on top of the
OCI build base `xetaiz/wh-worker:forreal` and must keep its `%startscript`:
`apptainer instance start` runs only the startscript, so an image converted
from `docker://` would start an instance that never registers (installers and
`start-wh.sh` refuse such images). Build and push both with:

```bash
worker/image/build-sif.sh --push   # docker build + apptainer build + apptainer push oras://…
```

| File | Purpose |
| --- | --- |
| `orchestrator/Dockerfile`, `orchestrator/entrypoint.sh`, `orchestrator/healthcheck.sh` | orchestrator image: `wh-server`, tailscaled, web UI, worker/runner assets |
| `compose.yml` | service `wh-orch` |
| `update.sh` | update and rollback of the production orchestrator (see Operations) |
| `env.example` | template for `wh.env` |
| `headscale/policy.base.hujson` | base Headscale policy |
| `proxy/swag-wh.subdomain.conf` | SWAG sites for `worker-harness.d0me.xyz` (control origin) and `*.t.worker-harness.d0me.xyz` (tunnel origins) |

## Image layout and environment

| Path / env | Content |
| --- | --- |
| `WH_WEB_DIR=/opt/wh/web` | copy of `web/` |
| `WH_ASSETS_DIR=/opt/wh/assets` | `worker/` → `assets/worker/` (`start-wh.sh`, `entrypoint.sh`, daemon, Slurm wrapper, installer templates); `runner/wh_runner.py` → `assets/runner/wh_runner.py`; `client/install/` → `assets/client/install/` (`setup.sh.tmpl`, the one-command client setup) |
| `WH_DB_PATH=/var/lib/wh/wh.sqlite` | database, volume `wh-data` |
| `/var/lib/tailscale` | Tailnet identity, volume `tailscale-state` |
| `WH_TAILSCALE_SOCKET=/var/run/tailscale/tailscaled.sock` | tailscaled socket used by WhoIs and `tailscale ssh` |
| `WH_HEADSCALE_API_KEY_FILE=/run/secrets/headscale_api_key` | compose secret |
| `TS_AUTHKEY_FILE=/run/secrets/ts_authkey` | compose secret, orchestrator pre-auth key |
| `TS_LOGIN_SERVER`, `TS_HOSTNAME` | Tailnet join (from `wh.env`); the tag comes only from the tagged pre-auth key |

tailscaled runs in kernel (TUN) mode, so the container needs `/dev/net/tun` and
`NET_ADMIN`. The registration listener has to see real Tailnet peer addresses
for WhoIs, and userspace networking would hide them. On start the entrypoint
restores the saved identity. It passes the pre-auth key to `tailscale up` only
when the backend state is `NeedsLogin`, so restarting with a spent single-use
key never logs the node out.

The entrypoint supervises the Tailnet join: if it fails permanently (saved
identity rejected and no pre-auth key, or tailscaled gone) the container exits
non-zero instead of serving an API no worker can reach. The container
HEALTHCHECK (`wh-healthcheck ready`) requires both API liveness and a completed
join with tailscaled `Running`; `wh-healthcheck live` checks only the API.

## Secrets the operator creates

Create exactly these three. They stay on the host, mode `600`, and are never committed:

1. `deploy/secrets/headscale_api_key`: a Headscale API key (step 2).
2. `deploy/secrets/ts_authkey`: a single-use pre-auth key for
   `tag:wh-orchestrator` (step 2). It is only needed for the first join and may
   be emptied afterwards (the file itself must stay, because compose mounts it).
3. The first admin's password, which you type at `bootstrap-admin` (step 6).

`wh.env` holds no secrets, but keep it at `600` too.

## 1. Prepare Headscale (on the Headscale host)

The orchestrator edits the policy through the Headscale API (`ensure_tag` when
a group is created), which needs the policy to live in the database. In
Headscale's `config.yaml`:

```yaml
policy:
  mode: database
```

Restart Headscale, then create the user named in the policy's tag owners
(`wh@`). It must match `WH_HEADSCALE_USER`. Since Headscale 0.28 tagged nodes
are owned by their tags, not by this user; it only owns the tags in the policy:

```bash
headscale users create wh
```

Apply the base policy. It contains tag owners for `tag:wh-orchestrator`,
`tag:wh-worker-shared` and `tag:wh-ephemeral`, plus the ACL and SSH rules from
CONTRACTS §8:

```bash
headscale policy set -f deploy/headscale/policy.base.hujson
headscale policy get            # check
```

Each new group (`tag:wh-worker-<group>`) and each personal worker
(`tag:wh-personal-<user>`) gets its rules from the orchestrator's `ensure_tag`.
The comment block in `policy.base.hujson` describes what it appends.

SSH rules allow `autogroup:nonroot` and `root`: workers on rootless Apptainer
run under `--fakeroot` and are reached as their in-container `root` (the
unprivileged host user), which Tailscale SSH never matches by
`autogroup:nonroot`. To bring an existing policy up to date (for example SSH
rules without `root`, which make fakeroot workers answer `tailnet policy does
not permit you to SSH as user`), run:

```bash
docker compose -f deploy/compose.yml exec wh-orch wh-server sync-policy
```

It re-runs `ensure_tag` for every group's tag and `tag:wh-ephemeral`; it only
adds what is missing.

## 2. Create the two Headscale credentials

```bash
headscale apikeys create --expiration 365d
#  -> paste into deploy/secrets/headscale_api_key
headscale preauthkeys create --tags tag:wh-orchestrator --expiration 1h -o json
#  -> paste the "key" value into deploy/secrets/ts_authkey
```

The pre-auth key is single-use (no `--reusable`) and not ephemeral, so the
orchestrator node keeps its identity across restarts. This layout needs
Headscale 0.28 or newer: the tag comes only from the tagged key (no `--user`:
the tag owns the node). Neither the orchestrator nor workers pass
`--advertise-tags`; Headscale rejects advertised tags on pre-auth-key logins.

## 3. Prepare the host

Install Docker with the Compose plugin and check out this repository, e.g. at
`/docker/worker-harness`. SWAG must be attached to a Docker network
that `wh-orch` joins too (default name `proxy`):

```bash
docker network inspect proxy >/dev/null 2>&1 || docker network create proxy
docker network connect proxy swag   # if SWAG is not on it yet
```

If the network has another name, set `WH_PROXY_NETWORK` in the shell or in
`deploy/.env` before running compose.

## 4. Write the env file and secrets

```bash
cd /docker/worker-harness
cp deploy/env.example deploy/wh.env && chmod 600 deploy/wh.env
install -d -m 700 deploy/secrets
install -m 600 /dev/null deploy/secrets/headscale_api_key
install -m 600 /dev/null deploy/secrets/ts_authkey
$EDITOR deploy/secrets/headscale_api_key deploy/secrets/ts_authkey deploy/wh.env
```

`deploy/wh.env` for this deployment:

```dotenv
TS_LOGIN_SERVER=https://wh-hs.d0me.xyz
TS_HOSTNAME=wh-orchestrator
WH_PUBLIC_URL=https://worker-harness.d0me.xyz
WH_WEB_ORIGIN=https://worker-harness.d0me.xyz
WH_HEADSCALE_URL=https://wh-hs.d0me.xyz
WH_HEADSCALE_USER=wh
WH_WORKER_IMAGE=oras://docker.io/xetaiz/wh-worker:forreal-sif
WH_TRUSTED_PROXY_HOPS=1
WH_TUNNEL_DOMAIN=t.worker-harness.d0me.xyz
WH_DERP_HOST=headscale.d0me.xyz
```

`WH_TRUSTED_PROXY_HOPS=1` is correct when SWAG is the only proxy in front of the
API. Add one for every additional proxy that appends to `X-Forwarded-For`.

`WH_TUNNEL_DOMAIN` is the parent domain of the tunnel origins: every tunnel is
served at its own origin `https://<label>.t.worker-harness.d0me.xyz/` (label =
first 12 hex characters of the tunnel id), never under the control origin
(CONTRACTS §4.7). A tunnelled app (marimo, Jupyter, a dev server) therefore runs
in a different browser origin and cannot read or use the control session
(review finding R4). Unset, the server uses `t.<host of WH_PUBLIC_URL>`, which is
the same value here. It needs the wildcard DNS record and certificate from
step 5.

## 5. Start the orchestrator

```bash
docker compose -f deploy/compose.yml config >/dev/null   # validates env + secrets paths
docker compose -f deploy/compose.yml pull                # xetaiz/wh-orch:forreal
docker compose -f deploy/compose.yml up -d               # or `up -d --build` to build from this checkout
docker compose -f deploy/compose.yml logs -f wh-orch     # wait for "Tailnet ready"
docker compose -f deploy/compose.yml ps                  # wh-orch becomes "healthy" once the API is up AND the Tailnet join completed
```

On the Headscale host, `headscale nodes list` should show `wh-orchestrator`
tagged `tag:wh-orchestrator`. Workers reach it as
`wh-orchestrator.wh.d0me.xyz:12888`. From now on restarts reuse the saved
identity, and you may empty `deploy/secrets/ts_authkey`.

Reverse proxy: copy `deploy/proxy/swag-wh.subdomain.conf` to SWAG's
`/config/nginx/proxy-confs/worker-harness.subdomain.conf`. It has two server
blocks: the control origin `worker-harness.d0me.xyz`, and the tunnel origins
`*.t.worker-harness.d0me.xyz`, which go to the same `wh-orch:12889` (wh-orch
dispatches by Host header) with WebSocket upgrade, no buffering, 1 h timeouts
and no Authelia (wh-orch authenticates tunnel traffic itself with one-time
tickets, a per-origin cookie, or bearer API keys).

Tunnel origins need, in addition to the usual control-domain setup:

- DNS: a wildcard record `*.t.worker-harness.d0me.xyz` (A/AAAA to the SWAG host,
  or a CNAME to its name).
- Certificate: a wildcard for `*.t.worker-harness.d0me.xyz`. Wildcards require
  the DNS challenge, and `SUBDOMAINS=wildcard` covers only one level
  (`*.d0me.xyz`), so add the second level explicitly in SWAG's environment:

  ```dotenv
  VALIDATION=dns
  DNSPLUGIN=<provider>   # e.g. cloudflare; credentials in /config/dns-conf/<provider>.ini
  EXTRA_DOMAINS=*.t.worker-harness.d0me.xyz
  ```

  Recreate the SWAG container after changing its environment and check the
  log for the new certificate.

Make sure the certificate covers both `worker-harness.d0me.xyz` and
`*.t.worker-harness.d0me.xyz`, Authelia is configured
(`authelia-server.conf` / `authelia-location.conf`), and an Authelia access rule
exists for `worker-harness.d0me.xyz` paths `^/admin/` and `^/api/v1/admin/`.
Do not put an Authelia rule on `*.t.worker-harness.d0me.xyz`.
Then restart SWAG:

```bash
docker restart swag
curl -fsS https://worker-harness.d0me.xyz/api/v1/health
```

If the reverse proxy runs directly on the host rather than in Docker, point it
at `http://127.0.0.1:12889` (published by compose on loopback only), for the
control domain and for `*.t.worker-harness.d0me.xyz`, and pass the original
`Host` header through.

## 6. Bootstrap the first admin

```bash
docker compose -f deploy/compose.yml exec -it wh-orch wh-server bootstrap-admin --username admin
```

This prompts for the password twice and creates the admin, the `shared` group
and the admin's `personal` group. Running it a second time fails.

## 7. First group and storage

Sign in at `https://worker-harness.d0me.xyz/admin/` (Authelia first, then the harness login).

- Groups: the `shared` group already exists (`tag:wh-worker-shared`). Creating
  another group, e.g. `lab`, makes the orchestrator add `tag:wh-worker-lab` to
  the Headscale policy. Check it with `headscale policy get`. Add members on the
  group page.
- Storages: create one (name, description). The page shows its ID. At the root
  of that share, on every host that mounts it, write the marker:

  ```bash
  echo <storage-id> > /path/to/share/.wh-storage
  ```

  Attach the storage to the group as a required storage. Workers of the group
  that do not see the marker report as `degraded`.

## 8. Install the first worker

On the group page (e.g. `shared`), create an install token. The page shows a
one-line command:

```bash
curl -fsSL https://worker-harness.d0me.xyz/install/<token> | bash
```

Run it on the worker host as the user that should own jobs, not as root. The
installer first checks the host (curl, python3, apptainer/singularity, a
running systemd user instance) and only then redeems the one-time token. It
downloads `WH_WORKER_IMAGE`, writes the config, installs the systemd
user unit `wh-worker.service`, and joins the Tailnet with a short-lived
single-use pre-auth key for the group tag. The Tailnet hostname is the
server-generated `wh-<kind>-<8 hex of the worker id>`; the host's own name
is only the display name. It also lists the group's required
storages and the markers it sees. Add storage host paths to
`~/.config/wh-worker/storages.json` if the installer asks for them. Enable
lingering so the unit survives logout:

```bash
loginctl enable-linger "$USER"
```

The worker appears as `online` under Workers in the web UI within about 30 s.
After that, `POST /admin/storages/{id}/verify` (the "verify" button) runs the
write probe across all workers reporting the storage.

## 9. Onboard users

Each user signs in to the web UI, opens **Get started**, optionally ticks "also
set up this machine as my personal worker", and runs the shown command on their
own machine:

```bash
curl -fsSL https://worker-harness.d0me.xyz/setup/<token> | bash
```

It stores a new API key, installs the OMP extension and/or registers the Claude
Code MCP server (whichever is installed) and, if ticked, runs the personal
worker installer. The token is single use and valid for one hour.

## Operations

- Upgrade: `docker compose -f deploy/compose.yml pull && docker compose -f deploy/compose.yml up -d`
  (or `git pull` and `up -d --build` when building locally).
- Production (worker-harness.d0me.xyz) does not use the in-repo layout above, see
  "Production updates".
- Backup: volumes `worker-harness_wh-data` (SQLite) and
  `worker-harness_tailscale-state` (node identity).
- Lost Tailnet identity: create a new orchestrator pre-auth key (step 2),
  write it to `deploy/secrets/ts_authkey`, and restart. The entrypoint uses it
  once the backend reports `NeedsLogin`.

### Production updates

The operator compose file is `/docker/worker-harness-mu/compose.yml`. That directory is not
a git repository. Its `wh-orch` service builds from `./worker-harness-forreal`, a git
checkout of origin, with `deploy/orchestrator/Dockerfile`. `deploy/update.sh` deploys a
pushed commit (another directory can be given with `--project DIR`):

```bash
cd /docker/worker-harness-mu/worker-harness-forreal
git fetch origin && git show <commit>:deploy/update.sh | bash -s -- <commit>
```

This runs the script of the new commit, so it also works when the deployed version has none.

1. It refuses, without changing anything, if tracked files are modified, the commit is
   unknown or not a descendant of the deployed one, disk space is low, another update
   runs, or an earlier one did not finish.
2. It builds the image while the old version keeps serving.
3. It stops `wh-orch`, saves the database, and starts the new version.
4. It waits up to 180 s until the container runs without restarts, has logged
   `Tailnet ready`, and passes `wh-healthcheck ready` (`WH_UPDATE_HEALTH_TIMEOUT` changes
   the limit).
5. If a step fails or is interrupted, it restores the old commit, image and database and
   starts the old version. Data written by the failed version is lost.

Exit code 0 means done, 1 means that the old version still runs or runs again, and 2 means
that `wh-orch` needs attention. The message names the log and the backup.

To go back to the version before the last update:

```bash
deploy/update.sh --rollback         # shows what would be lost
deploy/update.sh --rollback --yes
```

An old server cannot use a newer database, so this also restores the backup taken at that
update. Everything written since then is lost. The current database is saved first. Only one
step back is possible. If that commit does not contain `deploy/update.sh`, the script is gone
from the checkout afterwards; `git show` still works.

Backups (`wh-<time>-<commit>.sqlite`) and logs are in
`/docker/worker-harness-mu/update-backups`. They are never overwritten or deleted
automatically, and contain all data of the server, so keep them private.

Running jobs survive the restart: runners are detached on the workers, a worker counts as
offline only after 120 s without a heartbeat, and its jobs keep their state and GPUs until
it returns.

### Worker updates

Workers are updated by an admin from the web UI. An update waits until no job and no SSH
session runs on the worker, unless it is forced. Workers installed before this feature need
one manual update first. Run it on the worker host as the user that owns the worker:

```bash
curl -fsSL https://<host>/worker-update.sh | bash
```
