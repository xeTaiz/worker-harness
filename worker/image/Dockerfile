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

RUN curl -fsSL https://tailscale.com/install.sh | sh

# Keep CUDA on PATH for login shells even under --cleanenv.
RUN sed -i 's|^PATH="\(/usr/local/sbin.*\)"|PATH="/usr/local/cuda/bin:/usr/local/nvidia/bin:\1"|' /etc/environment \
    && (grep -q '/usr/local/cuda/bin' /etc/environment \
        || echo 'PATH="/usr/local/cuda/bin:/usr/local/nvidia/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"' >> /etc/environment)

COPY daemon/wh_worker_daemon.py /usr/local/lib/wh/wh_worker_daemon.py
COPY entrypoint.sh /usr/local/bin/wh-entrypoint
RUN chmod 0755 /usr/local/bin/wh-entrypoint /usr/local/lib/wh/wh_worker_daemon.py

WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/wh-entrypoint"]
