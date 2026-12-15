# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

FROM rust:1.88.0-bookworm@sha256:af306cfa71d987911a781c37b59d7d67d934f49684058f96cf72079c3626bfe0 AS quorum-builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY .claude/skills/quorum/SKILL.md ./.claude/skills/quorum/SKILL.md
COPY quorum-core ./quorum-core
COPY quorum ./quorum
RUN cargo build --locked --release --bin quorum

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS codex-fetcher
ARG CODEX_VERSION=0.146.0
ARG CODEX_SHA256=3c89125af1d7c98abec8beb551292ef99daca52e204e5852a9139feae2c467e5
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates=20250419+deb13u1 curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/codex
RUN curl --fail --location --show-error \
      "https://github.com/openai/codex/releases/download/rust-v${CODEX_VERSION}/codex-package-x86_64-unknown-linux-musl.tar.gz" \
      --output /tmp/codex.tar.gz \
    && printf '%s  %s\n' "${CODEX_SHA256}" /tmp/codex.tar.gz | sha256sum --check --strict \
    && tar --extract --gzip --file /tmp/codex.tar.gz --directory /opt/codex \
    && curl --fail --location --show-error \
      "https://raw.githubusercontent.com/openai/codex/rust-v${CODEX_VERSION}/LICENSE" \
      --output /opt/codex/LICENSE \
    && curl --fail --location --show-error \
      "https://raw.githubusercontent.com/openai/codex/rust-v${CODEX_VERSION}/NOTICE" \
      --output /opt/codex/NOTICE \
    && rm /tmp/codex.tar.gz

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS gh-fetcher
# `gh api --allow-escape-sequences` (job-log fetch, quorum/src/serve/merge.rs
# and repository_service.rs) needs gh >= 2.97.0. Debian trixie/sid packages
# `gh` only up to 2.46.0, so `gh` ships from the upstream release .deb,
# sha256-verified below, instead of apt.
ARG GH_VERSION=2.107.0
ARG GH_SHA256=eef63efde703127117947baa68b4b21d29b3959a839a5ff131bcbad5e1967ba2
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates=20250419+deb13u1 curl \
    && rm -rf /var/lib/apt/lists/*
RUN curl --fail --location --show-error \
      "https://github.com/cli/cli/releases/download/v${GH_VERSION}/gh_${GH_VERSION}_linux_amd64.deb" \
      --output /tmp/gh.deb \
    && printf '%s  %s\n' "${GH_SHA256}" /tmp/gh.deb | sha256sum --check --strict \
    && dpkg-deb --extract /tmp/gh.deb /opt/gh \
    && rm /tmp/gh.deb

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
ARG GIT_VERSION=1:2.47.3-0+deb13u1
ARG TINI_VERSION=0.19.0-3+b8
RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
      ca-certificates=20250419+deb13u1 \
      git="${GIT_VERSION}" \
      openssh-client \
      tini="${TINI_VERSION}" \
    && rm -rf /var/lib/apt/lists/*

COPY --from=quorum-builder /src/target/release/quorum /usr/local/bin/quorum
COPY --from=codex-fetcher /opt/codex /opt/codex
COPY --from=gh-fetcher /opt/gh/usr/bin/gh /usr/bin/gh
COPY LICENSE /usr/share/doc/quorum/LICENSE
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY docker/health.sh /usr/local/bin/quorum-health
COPY docker/serve-codex.toml /usr/share/quorum/serve-codex.toml
RUN chmod 0555 /usr/local/bin/entrypoint.sh /usr/local/bin/quorum-health \
    && chmod 0444 /usr/share/quorum/serve-codex.toml
RUN install --directory --owner=10001 --group=10001 \
      /home/quorum \
      /data /data/quorum /data/repos /data/worktrees \
    && install --directory --owner=10001 --group=10001 --mode=0700 /run/quorum \
    && printf 'quorum:x:10001:\n' >> /etc/group \
    && printf 'quorum:x:10001:10001:Quorum runtime:/home/quorum:/bin/sh\n' >> /etc/passwd \
    && install --directory /usr/share/doc/codex \
    && cp /opt/codex/LICENSE /opt/codex/NOTICE /usr/share/doc/codex/

# Release builds pass the published version and the source commit; a plain
# local build keeps the distinguishable defaults "dev" and "unknown".
ARG QUORUM_VERSION=dev
ARG QUORUM_REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/ag2trust/quorum" \
      org.opencontainers.image.version="${QUORUM_VERSION}" \
      org.opencontainers.image.revision="${QUORUM_REVISION}" \
      org.opencontainers.image.licenses="MIT AND Apache-2.0" \
      org.opencontainers.image.description="Self-hostable Quorum runtime"

# QUORUM_HOME is daemon-home authority for `quorum init`/`serve`/`web` only;
# every managed provider spawn strips it (and any GitHub credential) before
# exec, so it never reaches agent runtime input. See docker/entrypoint.sh.
ENV HOME=/home/quorum \
    QUORUM_HOME=/data/quorum \
    PATH=/opt/codex/bin:/usr/local/bin:/usr/bin:/bin
VOLUME ["/data"]
WORKDIR /data/repos
USER 10001:10001

# Readiness: supervisor and both children live, /data paths usable, selected
# repository DB compatible, daemon authority Alive, loopback Web answers HTTP.
# Worst-case probe runtime is ~9s (5s status + 2s HTTP + kill grace).
HEALTHCHECK --interval=30s --timeout=15s --start-period=120s --retries=3 \
  CMD ["/usr/local/bin/quorum-health", "readiness"]

ENTRYPOINT ["/usr/bin/tini", "-g", "--"]
CMD ["/usr/local/bin/entrypoint.sh"]
