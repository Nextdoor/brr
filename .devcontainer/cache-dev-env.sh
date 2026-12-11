#!/usr/bin/env bash
# Bake the nix develop environment into /etc/profile.d/ at Docker build time.
set -euo pipefail

. /nix/var/nix/profiles/default/etc/profile.d/nix-daemon.sh

nix-daemon &
for i in $(seq 1 30); do [ -S /nix/var/nix/daemon-socket/socket ] && break; sleep 0.5; done

nix print-dev-env | grep -v '^LINENO=' > /etc/profile.d/01-nix-brr.sh
