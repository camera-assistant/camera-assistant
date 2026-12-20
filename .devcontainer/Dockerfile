FROM mcr.microsoft.com/devcontainers/base:ubuntu-24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libssl-dev pkg-config python3 unzip xz-utils \
    && rm -rf /var/lib/apt/lists/*

ARG MISE_VERSION=2026.11.8
RUN case "$(dpkg --print-architecture)" in \
        amd64) arch=x64 ;; \
        arm64) arch=arm64 ;; \
        *) exit 1 ;; \
    esac && \
    curl -fsSL "https://github.com/jdx/mise/releases/download/v${MISE_VERSION}/mise-v${MISE_VERSION}-linux-${arch}" -o /usr/local/bin/mise && \
    chmod +x /usr/local/bin/mise

ENV PATH="/home/vscode/.local/share/mise/shims:${PATH}"
