# Worker Harness worker OCI build base (CONTRACTS §1). Not run directly:
# worker/image/build-sif.sh builds this as xetaiz/wh-worker:forreal, then the
# worker SIF from Singularity.def (which adds the %startscript that
# `apptainer instance start` needs) and pushes it as
# oras://docker.io/xetaiz/wh-worker:forreal-sif.
FROM nvcr.io/nvidia/cuda:12.6.3-cudnn-devel-ubuntu24.04
LABEL org.worker-harness.runtime="1"

ENV DEBIAN_FRONTEND=noninteractive
ENV PATH=/usr/local/cuda/bin:/usr/local/nvidia/bin:${PATH}

# Drop NVIDIA apt sources: the base image pins CUDA already and those mirrors
# are a frequent source of flaky builds.
RUN rm -f /etc/apt/sources.list.d/*nvidia* /etc/apt/sources.list.d/cuda* \
    && find /etc/apt/sources.list.d -type f -name '*.list' -exec sed -i '/developer\.download\.nvidia\.com/d' {} + \
    && apt-get update -o Acquire::Retries=5 \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl wget git openssh-client jq rsync file vim less \
        python3 python3-pip python3-venv iproute2 procps bubblewrap \
        build-essential cmake ninja-build pkg-config ccache \
        ripgrep fd-find unzip zstd rclone iputils-ping gh \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && ln -sf /usr/bin/fdfind /usr/local/bin/fd \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# uv installs per-job Python environments; marimo serves notebooks run as jobs.
RUN pip3 install --break-system-packages --no-cache-dir uv marimo

# The same version as in deploy/orchestrator/Dockerfile: behind a Headscale before 0.29.8,
# Tailscale 1.106 and later cannot connect to peers with an older version
# (https://github.com/juanfont/headscale/issues/3745).
ARG TAILSCALE_VERSION=1.104.7
RUN curl -fsSL https://tailscale.com/install.sh | TAILSCALE_VERSION="$TAILSCALE_VERSION" sh

# tailcat serves direct SSH access (wh_listener.py starts it, wh-session runs each session).
ARG TAILCAT_VERSION=0.8.0
ARG TAILCAT_SHA256=46a243659c28249f42702ecad4af136a388d5c8f7a77a7eaaa77f98495d5ba61
RUN curl -fsSL -o /tmp/tailcat.tar.gz \
        "https://github.com/tailscale/tailcat/releases/download/v${TAILCAT_VERSION}/tailcat_${TAILCAT_VERSION}_linux_amd64.tar.gz" \
    && echo "${TAILCAT_SHA256}  /tmp/tailcat.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/tailcat.tar.gz -C /usr/local/bin --no-same-owner tailcat \
    && rm /tmp/tailcat.tar.gz

# Keep CUDA on PATH for login shells even under --cleanenv.
RUN sed -i 's|^PATH="\(/usr/local/sbin.*\)"|PATH="/usr/local/cuda/bin:/usr/local/nvidia/bin:\1"|' /etc/environment \
    && (grep -q '/usr/local/cuda/bin' /etc/environment \
        || echo 'PATH="/usr/local/cuda/bin:/usr/local/nvidia/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"' >> /etc/environment)

COPY daemon/wh_worker_daemon.py /usr/local/lib/wh/wh_worker_daemon.py
COPY wh_listener.py /usr/local/lib/wh/wh_listener.py
COPY entrypoint.sh /usr/local/bin/wh-entrypoint
COPY wh-session.sh /usr/local/bin/wh-session
RUN chmod 0755 /usr/local/bin/wh-entrypoint /usr/local/bin/wh-session \
        /usr/local/lib/wh/wh_worker_daemon.py /usr/local/lib/wh/wh_listener.py

# The host files that belong to this image. An update installs them with it.
COPY start-wh.sh wh-pool-watch.py install/worker-update.sh /usr/local/share/wh/host/
# Reported by the daemon as image_revision. Last, because it changes with every commit.
ARG WH_REVISION=
RUN chmod 0755 /usr/local/share/wh/host/* \
    && printf '%s\n' "$WH_REVISION" >/usr/local/share/wh/revision

WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/wh-entrypoint"]
