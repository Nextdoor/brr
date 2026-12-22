#!/usr/bin/env bash
#
# Record real Valkey's replies to the golden-test scripts into
# crates/brr-server/testdata/valkey/<version>/.
#
# Each image runs as a single-node cluster that owns every slot, which is how
# brr's golden test state looks. The scripts live in
# crates/brr-server/src/resp_protocol_server/tests/valkey_golden.rs and the
# dataset is TEST_ENTRIES in .../resp_protocol_server/test_helpers.rs; this
# script only starts Valkey and runs its ignored `record_valkey_golden` test.
#
# Usage:
#   ./scripts/record-valkey-golden.sh [IMAGE...]
#
# With no arguments, records every image in IMAGES below.
#
# Scope: a manual tool for refreshing the recordings, run on Linux against a
# local Docker daemon. It needs Docker and cargo-nextest; the recorder reaches each
# container on the container's bridge-network address, which Docker Desktop
# on macOS does not route to from the host.
#
# What it guards against: sending commands to any server but the container
# it started. The script itself only talks to Valkey through `docker exec`
# on that container's ID. The recorder (the Rust test) is the only network
# client, and it checks on every connection, before sending anything else,
# that the server's run ID is the one this script read inside the container.

set -euo pipefail

# Paths below, and cargo, are relative to the repository root.
cd "$(dirname "$0")/.."

# Pin exact versions: a recording names the version it came from, and moving a
# tag would silently change what brr is compared against.
IMAGES=(
    valkey/valkey:8.0.14
    valkey/valkey:9.2.2
)

PORT=6379
# Both servers run in this zone; brr's golden test state uses the same one
# (GOLDEN_ZONE in valkey_golden.rs).
ZONE=golden-az
CONTAINER=

if ! command -v cargo-nextest >/dev/null; then
    echo "error: needs cargo-nextest (cargo install cargo-nextest)" >&2
    exit 1
fi

# Docker writes each container's ID here as soon as it creates it, so the
# container is removed even if `docker run` itself times out or is
# interrupted before printing the ID.
WORK=$(mktemp -d)
CIDFILE="$WORK/cid"

cleanup() {
    if [[ -z "$CONTAINER" && -s "$CIDFILE" ]]; then
        CONTAINER=$(<"$CIDFILE")
    fi
    if [[ -n "$CONTAINER" ]]; then
        timeout 60 docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
        CONTAINER=
    fi
    rm -f "$CIDFILE"
}
trap 'cleanup; rm -rf "$WORK"' EXIT

# Run valkey-cli inside container $1 against its own server, with CRs
# stripped, giving up after 5 seconds. A failed or timed-out exec prints
# nothing, which every caller rejects.
valkey() {
    local container="$1"
    shift
    timeout 5 docker exec "$container" valkey-cli -p "$PORT" "$@" 2>/dev/null | tr -d '\r' || true
}

record() {
    local image="$1"
    echo "==> $image"
    # Pull first, with a limit, so a stalled pull fails instead of hanging.
    if ! timeout 600 docker pull --quiet "$image" >/dev/null; then
        echo "error: could not pull $image" >&2
        exit 1
    fi
    # No --name: concurrent runs must not remove each other's containers.
    # A lone cluster node only learns its own address from a peer, so it
    # announces the container's first address itself, as CLUSTER SLOTS and
    # SHARDS report it; the check below makes sure that is the address the
    # recorder connects to.
    CONTAINER=$(timeout 60 docker run -d --rm --cidfile "$CIDFILE" --entrypoint sh "$image" -c \
        "exec valkey-server --port $PORT --protected-mode no \
            --cluster-enabled yes \
            --cluster-announce-ip \$(hostname -i | cut -d' ' -f1) \
            --availability-zone $ZONE --save '' --appendonly no")
    local host
    host=$(timeout 60 docker inspect -f '{{.NetworkSettings.Networks.bridge.IPAddress}}' "$CONTAINER")
    if [[ -z "$host" ]]; then
        echo "error: no bridge-network address for $image" >&2
        exit 1
    fi

    # Everything here goes through `docker exec` on the container's ID, so
    # it reaches this container and nothing else.
    local ready=
    for _ in $(seq 50); do
        if [[ "$(valkey "$CONTAINER" PING)" == PONG ]]; then
            ready=1
            break
        fi
        sleep 0.2
    done
    if [[ -z "$ready" ]]; then
        echo "error: $image did not answer PING" >&2
        exit 1
    fi
    local myself
    myself=$(valkey "$CONTAINER" CLUSTER NODES | grep myself || true)
    if [[ "$myself" != *" $host:$PORT@"* ]]; then
        echo "error: $image announces '$myself', not $host:$PORT" >&2
        exit 1
    fi
    local run_id
    run_id=$(valkey "$CONTAINER" INFO server | sed -n 's/^run_id://p')
    if [[ ! "$run_id" =~ ^[0-9a-f]{40}$ ]]; then
        echo "error: no run ID from $image: '$run_id'" >&2
        exit 1
    fi
    local added
    added=$(valkey "$CONTAINER" CLUSTER ADDSLOTSRANGE 0 16383)
    if [[ "$added" != OK ]]; then
        echo "error: CLUSTER ADDSLOTSRANGE on $image replied '$added'" >&2
        exit 1
    fi
    ready=
    for _ in $(seq 50); do
        if grep -qx 'cluster_state:ok' <<<"$(valkey "$CONTAINER" CLUSTER INFO)"; then
            ready=1
            break
        fi
        sleep 0.2
    done
    if [[ -z "$ready" ]]; then
        echo "error: $image did not reach cluster_state:ok" >&2
        exit 1
    fi

    BRR_VALKEY_GOLDEN_ADDR="$host:$PORT" BRR_VALKEY_GOLDEN_RUN_ID="$run_id" \
        cargo nextest run -p brr-server \
        --run-ignored only --no-capture -E 'test(record_valkey_golden)'
    cleanup
}

if [[ $# -gt 0 ]]; then
    IMAGES=("$@")
fi
for image in "${IMAGES[@]}"; do
    record "$image"
done
