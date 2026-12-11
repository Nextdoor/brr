# syntax=docker/dockerfile:1

# Dev container for brr — bakes the nix develop environment into /etc/profile.d/
# so that all shells (login, non-login, VS Code tasks) get the right env vars.

FROM mcr.microsoft.com/devcontainers/base:ubuntu-24.04

# Install Nix (no systemd init — we only need nix at build time)
RUN curl --proto '=https' --tlsv1.2 -sSf -L \
        https://install.determinate.systems/nix \
    | sh -s -- install linux --init none --no-confirm

# Copy flake files and bake the dev environment into a profile.d script.
# `nix print-dev-env` outputs a sourceable bash script with the complete environment.
# Needs a temporary nix-daemon since the Determinate installer uses multi-user mode.
# Remove LINENO assignment which conflicts with zsh's read-only LINENO.
COPY flake.nix flake.lock /tmp/brr-flake/
COPY .devcontainer/cache-dev-env.sh /tmp/cache-dev-env.sh
RUN cd /tmp/brr-flake && /tmp/cache-dev-env.sh \
    && rm -rf /tmp/brr-flake /tmp/cache-dev-env.sh
