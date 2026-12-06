FROM rust:1.98.0-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.9.4 /uv /usr/local/bin/uv

ARG JUST_VERSION=1.58.0
ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python
RUN rustup component add clippy rustfmt \
    && cargo install just --locked --version "${JUST_VERSION}" \
    && uv python install 3.13.9 \
    && groupadd --gid 1000 vscode \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash vscode

COPY --from=eclipse-temurin:21-jdk-jammy@sha256:d8f38a1b0dd10ea48bfdd161614157d29ef6154ca86371446dcd54cadcda8faf /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk LANG=C.UTF-8
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV CARGO_HOME=/home/vscode/.cargo UV_PYTHON_DOWNLOADS=never
RUN apt-get update \
    && apt-get install -y --no-install-recommends libsystemc-dev=2.3.4-2 \
    && rm -rf /var/lib/apt/lists/*
USER vscode
