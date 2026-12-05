FROM rust:1.98.0-bookworm

ARG JUST_VERSION=1.58.0
RUN rustup component add clippy rustfmt \
    && cargo install just --locked --version "${JUST_VERSION}" \
    && groupadd --gid 1000 vscode \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash vscode

ENV CARGO_HOME=/home/vscode/.cargo
USER vscode
