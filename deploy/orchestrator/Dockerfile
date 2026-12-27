# Worker Harness orchestrator image.
# Build context: repository root (see deploy/compose.yml).
#
# Layout inside the image:
#   /opt/wh/web             static web root (WH_WEB_DIR)
#   /opt/wh/assets/worker   worker launcher, entrypoint, daemon, Slurm wrapper,
#                           installer templates (WH_ASSETS_DIR/worker)
#   /opt/wh/assets/runner   wh_runner.py staged onto workers (WH_ASSETS_DIR/runner)
#   /opt/wh/assets/client/install  one-command client setup template
#                           (WH_ASSETS_DIR/client/install/setup.sh.tmpl)
#   /var/lib/tailscale      tailscaled identity (volume)
#   /var/lib/wh             SQLite database (volume)

# The same version as in worker/image/Dockerfile, which explains why it is fixed.
ARG TAILSCALE_IMAGE=docker.io/tailscale/tailscale:v1.104.7

FROM ${TAILSCALE_IMAGE} AS tailscale

FROM python:3.12-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl iproute2 iptables openssh-client procps tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=tailscale /usr/local/bin/tailscale /usr/local/bin/tailscaled /usr/local/bin/

COPY server /src/server
RUN pip install /src/server && rm -rf /src

COPY web /opt/wh/web
COPY worker /opt/wh/assets/worker
COPY runner/wh_runner.py /opt/wh/assets/runner/wh_runner.py
COPY client/install /opt/wh/assets/client/install

COPY deploy/orchestrator/entrypoint.sh /usr/local/bin/wh-entrypoint
COPY deploy/orchestrator/healthcheck.sh /usr/local/bin/wh-healthcheck
RUN chmod 0755 /usr/local/bin/wh-entrypoint /usr/local/bin/wh-healthcheck

ENV WH_WEB_DIR=/opt/wh/web \
    WH_ASSETS_DIR=/opt/wh/assets \
    WH_DB_PATH=/var/lib/wh/wh.sqlite \
    WH_TAILSCALE_SOCKET=/var/run/tailscale/tailscaled.sock \
    WH_API_PORT=12889 \
    WH_REGISTRATION_PORT=12888 \
    WH_TAILNET_READY_FILE=/run/wh/tailnet-ready

VOLUME ["/var/lib/tailscale", "/var/lib/wh"]
EXPOSE 12889 12888

# Healthy = API alive AND joined to the Tailnet (`wh-healthcheck live` checks
# only the API). A permanent Tailnet bootstrap failure exits the container.
HEALTHCHECK --interval=10s --timeout=5s --start-period=60s --retries=6 \
    CMD ["/usr/local/bin/wh-healthcheck", "ready"]

ENTRYPOINT ["/usr/bin/tini", "-s", "-g", "--", "/usr/local/bin/wh-entrypoint"]
