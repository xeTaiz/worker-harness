# Ibex cluster setup debugging handoff

## Goal and current state

Debug `/cluster-add Ibex` on the machine actually running OMP and holding the managed Ibex SSH connection. User storage was verified manually; the additional c2324 project mapping has not verified. Do not assume the project failure is another five-second delay or keep increasing timeouts without evidence.

Latest published feature branches at handoff preparation:
- Extension `xeTaiz/pi-worker-harness`, `feature/local-slurm`: `6eb05519f64616aacc1c10c4c5360eda11552e85`.
- Parent `xeTaiz/worker-harness`, `feature/local-slurm`: `bc544b231ef7e26d1c94f033c27d30885b527967`.

These are investigation baselines, not claims about the receiving machine's installed version. Verify its actual plugin revision and restart/load state before attributing behavior to current code. On the source workstation the feature worktree was `/home/dome/Work/worker-harness-local-slurm`; the original main worktree was left alone.

## What the verifier actually does

`extensions/pi-worker-harness/slurm/client.ts`, `verifySharedMappings`:

1. Uses the data catalogue to select existing ordinary workers advertising `/data/shared/<storage_id>` or descendants. Advertisement alone does not prove identity.
2. Sends an ordinary synchronous worker job to write a random 64-character hex token into `/data/shared/<storage_id>/.wh-probe-<uuid>` (`sync_timeout=30`, no PTY). Requires returned status `done`, exit zero. This is not a Slurm allocation.
3. Runs Python through the configured strict SSH connection to the login host. Resolves/validates the configured root, polls only for absence of the same probe directory entry for up to 30 seconds using a monotonic clock and 250 ms intervals, then strictly resolves the probe, checks containment, reads at most 1024 characters, and compares exact contents.
4. Current version LEAVES PROBES IN PLACE on success, failure and cancellation. The user explicitly requested this. There is no automatic deletion. Verification also runs during job submission, so retained markers accumulate per mapping.

The login command does not create the file. It only reads the worker-created file after the mounted storage makes it visible. Strict path resolution is local symlink/containment validation, not translation between storage-server and login-node path namespaces.

Probe SSH timeout is 45 seconds. Transport stdout is hard-bounded (probe 1024 bytes; default 2 MiB). Stderr retains a rolling last 8192 bytes, without failing solely for verbosity; errors include the last 4096 stderr bytes. Exact stdout matching is deliberate; unexpected stdout is not stripped. Ibex prints a login banner to stderr; it is incidental to the observed missing-file failures.

`slurm/setup.ts` surfaces textual `SlurmClientError.evidence` for initial verification and rejected review edits, strips control characters and bounds it to 8192 characters. Structured payloads are not serialized. Failed review edits preserve the previous verified draft.

## Two distinct mounts — do not conflate them

| Storage ID | Worker destination | Observed rclone source | Configured login-node root |
| --- | --- | --- | --- |
| `ibex` | `/data/shared/ibex` | `Ibex:weka_user/engeld` | `/ibex/user/engeld` |
| `ibex_c2324` | `/data/shared/ibex_c2324` | `Ibex:weka_projects/c2324` | `/ibex/project/c2324` |

`findmnt` on KW60898 established both destinations are `fuse.rclone`. Repository services `systemd/rclone-ibex.service` and `systemd/rclone-ibex_c2324.service` configure full VFS caching, 500G cache limit, 8760h max age and 50G min free, without a write-back override. Rclone documents a default five-second idle-after-close interval before upload: https://rclone.org/commands/rclone_mount/#vfs-file-caching . This is NOT an upload-completion guarantee. Live effective process flags were not obtained.

`/weka_user/engeld` does not exist on the login node; `/ibex/user/engeld` does. This is consistent with different storage-server and client namespaces, not proof of an incorrect mapping. Do not require those names to have matching device/inode values.

## Established evidence

### User mount

The user successfully read the first persistent user-storage marker on the login node. A second controlled test started a login-side watcher BEFORE a worker created a fresh file:
- Worker write started: `2026-11-02T08:18:58.399654+00:00`.
- Worker file closed: `2026-11-02T08:18:58.401795+00:00`.
- Login node first read: `2026-11-02T08:19:03.576499+00:00`.
- Timestamp difference after close: 5.174704 seconds, consistent with write-back delay (timestamps are from different machines, so clock offset is a caveat).

This result applies to `ibex`, NOT to `ibex_c2324`. A subsequent automatic attempt progressed from user-storage verification to the project failure.

### Project mount

The automatic project probe `.wh-probe-4114d375-6e37-4814-b409-e109ad8d0166` was written on KW60898 by job `84e2c2ef-7856-47b4-9db2-faab2fd4be0e`, recorded `done`, exit 0. Worker path was `/data/shared/ibex_c2324/` plus that filename. The login-side read of `/ibex/project/c2324/` plus that filename timed out after 30 seconds. This occurred before cleanup was removed; the old cleanup job ran afterward. Do not use that old filename for a fresh test.

A separate persistent project marker was created successfully and read back on the worker. The user could not read it on the login node, even with the same 30-second polling Python logic. A later worker check still found its exact 104-byte payload and original modification time. Thus this manual marker was NOT deleted; it remained worker-visible but login-invisible.

User directly confirmed these existing directories on the login node:
- `/ibex/project/c2324/DRRT`
- `/ibex/project/c2324/MotionSegCode`
- `/ibex/project/c2324/Depth-Anything-3`

All were owned by `engeld`, group `ibex-c2324`, and also appear in the worker's project root. The user reported `test -w /ibex/project/c2324` succeeds. Matching names make a wholly unrelated root less likely, but do not prove live identity. `test -w` does not prove actual writes can commit: quota, backend errors, different rclone credentials, upload backlog, or a different/mirrored backing directory remain possible. None has been established as the project root cause.

## Preserve these files

The user explicitly said: **“just stop deleting them.”** Do not delete or overwrite existing diagnostic markers, clear rclone caches, or restart mounts as a debugging shortcut.

On KW60898, preserve:
- `/data/shared/ibex/.wh-storage-probe-da09f910-b0fc-473e-9171-4ceb1e0fcc08`, payload `WH_STORAGE_ID=da09f910-b0fc-473e-9171-4ceb1e0fcc08`.
- `/data/shared/ibex/.wh-visibility-probe-ffa7e20f-f669-4a2a-be70-051f7c458ddc`, payload identifier `WH_VISIBILITY_ID=ffa7e20f-f669-4a2a-be70-051f7c458ddc` and the write-start timestamp above.
- `/data/shared/ibex_c2324/.wh-project-storage-probe-3476433a-87a4-473f-baca-7fd7d3e34146`, payload:

H1
```text
WH_PROJECT_STORAGE_ID=3476433a-87a4-473f-baca-7fd7d3e34146
CREATED_UTC=2026-11-02T11:19:09.550289+00:00
```

Last observed project marker size: 104 bytes; mtime `2026-11-02T11:19:09.552000+00:00`. These are historical observations: inspect current state without recreating or removing files.

## Available access and previous blockers

KW60898 worker ID: `ed453a36-c2b7-4e9a-9ecc-af74b086e6c1`; reported DNS `kw60898.hs.d0me.xyz`, SSH user `engeld`. Reconfirm worker identity/availability if needed; these values were observed during debugging.

Use Worker Harness tools for worker metadata/jobs and managed execution. Existing job records and logs can be inspected without rerunning probes. Worker job logs are not the login-side SSH stderr. Worker metadata exposes destination paths, not host bind sources or VFS upload state.

The rclone mount is a HOST systemd user service, outside the worker container. Inside the worker, process inspection found no rclone processes and `journalctl` was not installed. Source launcher does not bind the host journal/systemd sockets into the container. A failed container journal query is not evidence that rclone has no errors.

On the source workstation, no managed Ibex SSH config existed at the default local path. A direct read-only host journal SSH attempt failed locally with:
`Bad owner or permissions on /etc/ssh/ssh_config.d/20-omarchy-keepalive.conf`.
No SSH configuration was modified or bypassed. Do not confuse this local access failure with an rclone upload error. The receiving machine may have the necessary access.

Managed setup state normally lives beside the cluster config in the Worker Harness config directory. Respect `WH_CLUSTER_CONFIG`, `XDG_CONFIG_HOME` and actual installation settings; do not assume the default path. Locate the saved Ibex draft and its SSH alias/config path, without dumping private keys or enrollment tokens. Runtime SSH uses the managed config, BatchMode, strict known-host checking, a 10-second connect timeout, and non-interactive `bash -c`. Do not substitute an interactive shell whose modules/PATH differ.

## Recommended investigation sequence

1. Establish the receiving machine's actual plugin revision, saved mappings and managed connection. Keep the known user mapping; do not guess new project roots or translate `/weka_*` names literally onto the login node.
2. Obtain the project rclone service state and upload errors from KW60898 HOST as the mount-owning account. Read-only starting commands:

H2
```sh
systemctl --user status rclone-ibex_c2324.service --no-pager -l
journalctl --user -u rclone-ibex_c2324.service -n 150 --no-pager -o short-iso
```

Use the relevant historical interval or inspect current errors; do not blindly restrict to “last two hours” now. Look for the retained marker names, failed uploads, quota/permission errors, retries and backlog. Do not dump `rclone.conf`, process environments or credentials. Do not restart the service or discard dirty cache.
3. If needed, perform a real direct write on the login-node project filesystem under a NEW unique hidden filename, preserving it and reporting the result. This is stronger than `test -w` and can expose quota/I/O failures. Do not overwrite or delete existing markers.
4. A reverse-direction unique marker (login write, worker read) can help establish the shared namespace. Account for rclone directory/negative caching: a negative worker lookup is not by itself proof of a wrong mapping. A positive read of an unpredictable identifier is useful evidence.
5. Fix only the cause supported by these observations. Do not add more retries, change global caching, weaken containment, suppress errors, or alter mappings merely to make setup advance.

Do not submit Slurm allocations, deploy workers/images or modify mount/SSH configuration without user authorization. No charged allocation was approved during this investigation.

## Prior fixes and verification baseline

- Python 3.9 compatibility: five remote `os.path.realpath(..., strict=True)` calls became `str(Path(...).resolve(strict=True))`. User Ibex Python is 3.9.18; the original expression failed with an unexpected-keyword TypeError. Removing strict resolution would not make an absent file readable.
- SSH stdout/stderr budgets separated; verbose stderr retained in bounded memory rather than rejected solely for volume. Both setup verification error paths now surface bounded textual evidence.
- Bounded probe visibility wait added after the measured user-mount delay.
- Automatic probe deletion removed at explicit user request. This preserves evidence; it does NOT solve project uploads.

Latest observed full Bun suite: 485 passed, 0 failures, 3820 assertions, 16 files, 7.78 seconds. Separate actual verifier/physical-file retention smoke passed six scenarios, including success with fresh filenames, mismatch, missing root, a real 30-second timeout, SSH failure and cancellation, with zero automatic cleanup jobs. Private test fixtures were removed; user markers were not.

Earlier real Python 3.9.23 client suite: 47 passed, 363 assertions, 2.52 seconds; actual emitted-script smoke accepted a real five-second delayed file. That interpreter and all throwaway drivers were temporary and have been removed. Do not rerun stale `/tmp` paths. These are local proofs, not proof that project storage works live.

## Git and source-worktree caution

The handoff is added to the parent repository's `feature/local-slurm` branch. Preserve unrelated changes: the source worktree had a user deletion of `Dsymptoms.md` and an untracked `specs/multi-user.md`. Do not stage them. Do not change credentials to address incidental credential-store warnings from prior successful pushes.

Extension upgrade, if the receiving machine needs the baseline:

H3
```sh
omp plugin install --force 'github:xeTaiz/pi-worker-harness#feature/local-slurm'
```

Restart OMP afterward. Do not prescribe another upgrade as a substitute for inspecting the failing project upload.
