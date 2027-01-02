# The reference image for Noli's container threads: the tools an agent expects, and nothing of
# Noli's own. Claude Code, Codex and noli-bridge arrive in a read-only volume at run time, so an
# app update never needs a new image.
#
# Build for both CPUs:
#   docker buildx build --platform linux/arm64,linux/amd64 containers/image
#
# The Ubuntu packages are whatever its archive serves on the day. A published build is therefore
# pinned by its own digest, never by a tag.
FROM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09

LABEL org.opencontainers.image.title="Noli container threads" \
      org.opencontainers.image.source="https://github.com/Noli-HQ/noli"

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      bash \
      build-essential \
      ca-certificates \
      curl \
      git \
      jq \
      less \
      patch \
      pkg-config \
      procps \
      python3 \
      python3-pip \
      python3-venv \
      ripgrep \
      unzip \
      xz-utils \
 && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
ARG NODE_VERSION=26.15.1
RUN set -eu; \
    case "$TARGETARCH" in \
      arm64) cpu=arm64 sha=47740c479c839dec174bfffccda8207540211c4d33031759fa168472f2fa6420 ;; \
      amd64) cpu=x64 sha=382e7f8a496c242fcfa2063d23d7904cb5b0629a6cb059e26548f047511e41ae ;; \
      *) echo "Unsupported CPU: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    curl -fsSL --proto '=https' -o /tmp/node.tar.xz \
      "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${cpu}.tar.xz"; \
    echo "$sha  /tmp/node.tar.xz" | sha256sum -c -; \
    tar -xJf /tmp/node.tar.xz -C /usr/local --strip-components=1 --no-same-owner \
      --exclude='*/CHANGELOG.md' --exclude='*/README.md'; \
    rm /tmp/node.tar.xz; \
    node --version; \
    npm --version

# The thread's files belong to the host's user ID, which Git would otherwise refuse as another
# owner. System-wide, because the agent's home is mounted over at run time.
RUN git config --system --add safe.directory /workspace

# Noli names the user ID of every process itself and mounts a matching /etc/passwd. This user is for
# anyone who runs the image on its own, where the default would be root.
RUN install -d -o ubuntu -g ubuntu /workspace
USER ubuntu
WORKDIR /workspace
CMD ["/bin/bash"]
