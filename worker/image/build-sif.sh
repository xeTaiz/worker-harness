#!/usr/bin/env bash
# Build the worker images and optionally push the SIF (CONTRACTS §1).
#
#   worker/image/build-sif.sh [--push] [--from-registry]
#
# 1. docker build the OCI build base  xetaiz/wh-worker:forreal  (worker/image/Dockerfile)
#    with the git revision, plus `-dirty` if tracked files are modified
# 2. apptainer build the SIF from worker/image/Singularity.def, bootstrapping
#    from the local Docker daemon (default) or, with --from-registry, from the
#    pushed OCI image (docker://)
# 3. check the SIF's %startscript launches wh-entrypoint
# 4. with --push: docker push the OCI base, apptainer push the SIF to
#    oras://docker.io/xetaiz/wh-worker:forreal-sif  (the WH_WORKER_IMAGE value)
#
# Env overrides: WH_WORKER_OCI_IMAGE, WH_WORKER_SIF_REF, WH_WORKER_SIF (output path).
set -euo pipefail

oci_image="${WH_WORKER_OCI_IMAGE:-xetaiz/wh-worker:forreal}"
sif_ref="${WH_WORKER_SIF_REF:-oras://docker.io/xetaiz/wh-worker:forreal-sif}"
worker_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
sif="${WH_WORKER_SIF:-$worker_dir/image/wh-worker.sif}"
push=0
bootstrap=docker-daemon

for arg in "$@"; do
  case "$arg" in
    --push) push=1 ;;
    --from-registry) bootstrap=docker ;;
    *) echo "usage: build-sif.sh [--push] [--from-registry]" >&2; exit 2 ;;
  esac
done

log() { echo "[build-sif] $*" >&2; }
runtime=apptainer
command -v "$runtime" >/dev/null 2>&1 || runtime=singularity
command -v "$runtime" >/dev/null 2>&1 || { log "ERROR: apptainer is required"; exit 1; }
command -v docker >/dev/null 2>&1 || { log "ERROR: docker is required"; exit 1; }

revision="$(git -C "$worker_dir" describe --always --abbrev=40 --exclude='*' --dirty)"
log "building OCI base $oci_image from revision $revision"
docker build -f "$worker_dir/image/Dockerfile" --build-arg "WH_REVISION=$revision" -t "$oci_image" "$worker_dir"
if [ "$bootstrap" = docker ]; then
  log "pushing OCI base $oci_image (the SIF bootstraps from the registry)"
  docker push "$oci_image"
fi

log "building $sif from Singularity.def ($bootstrap://$oci_image)"
"$runtime" build --force \
  --build-arg "BOOTSTRAP=$bootstrap" --build-arg "BASE_IMAGE=$oci_image" \
  "$sif" "$worker_dir/image/Singularity.def"

"$runtime" inspect --startscript "$sif" | grep -q 'wh-entrypoint' \
  || { log "ERROR: $sif has no startscript running wh-entrypoint"; exit 1; }

if [ "$push" = 1 ]; then
  [ "$bootstrap" = docker ] || docker push "$oci_image"
  log "pushing $sif to $sif_ref"
  "$runtime" push "$sif" "$sif_ref"
  log "set WH_WORKER_IMAGE=$sif_ref"
else
  log "built $sif; push with: $runtime push $sif $sif_ref"
fi
