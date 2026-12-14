#!/usr/bin/env bash
#
# Run brr's Miri (undefined-behavior) suites.
#
#   scripts/miri.sh              # every suite
#   scripts/miri.sh brr-sstfile  # one or more named suites
#   scripts/miri.sh --list       # print suite names (CI builds its matrix from this)
#
# CI (.github/workflows/component-miri.yml) runs one job per suite; locally
# the same command reproduces a CI job exactly. See docs/development/miri.md.
#
# MIRIFLAGS from the environment are added after each suite's own flags, e.g.
#   MIRIFLAGS=-Zmiri-seed=7 scripts/miri.sh brr-sstfile
#
# Miri cannot execute FFI (RocksDB, the zstd C library, the xxph3 shim), raw
# syscalls, io_uring, or sockets, and it aborts the whole test binary at the
# first unsupported operation. Each suite therefore either runs a whole target
# whose unsupported tests carry #[cfg_attr(miri, ignore = "...")], or filters
# to modules that are known to be runnable.
#
# Every invocation states the minimum number of tests it must pass. Filters are
# substring matches, so a renamed module silently matches nothing, and a test
# newly ignored under Miri silently drops coverage; both fail the floor. Raise
# a floor when you add Miri-runnable tests. Lower one only when tests are
# deleted or genuinely cannot run under Miri, and say why in the commit.

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

log_dir="${MIRI_LOG_DIR:-target/miri-logs}"

# run_miri LABEL MIN_PASSED SUITE_MIRIFLAGS CARGO_TEST_ARGS...
#
# Runs `cargo miri test CARGO_TEST_ARGS...` with SUITE_MIRIFLAGS
# followed by any MIRIFLAGS the caller set, then sums the
# "N passed" counts over every test binary the invocation ran and fails if the
# total is below MIN_PASSED.
run_miri() {
    local label=$1 min=$2 flags="$3${MIRIFLAGS:+ $MIRIFLAGS}"
    shift 3
    mkdir -p "$log_dir"
    local log="$log_dir/$label.log"
    echo "::group::miri $label: MIRIFLAGS='$flags' cargo miri test $*"
    MIRIFLAGS="$flags" cargo miri test "$@" 2>&1 | tee "$log"
    echo "::endgroup::"
    local passed
    passed=$(sed -nE 's/^test result: ok\. ([0-9]+) passed.*/\1/p' "$log" | awk '{s += $1} END {print s + 0}')
    if ((passed < min)); then
        echo "::error::miri $label passed $passed tests, below its floor of $min (scripts/miri.sh)"
        return 1
    fi
    echo "miri $label: $passed passed (floor $min)"
    if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
        echo "| $label | $passed | $min |" >>"$GITHUB_STEP_SUMMARY"
    fi
}

# ---------------------------------------------------------------------------
# Suites. Each function is one CI job.
# ---------------------------------------------------------------------------

# RESP2/RESP3 parsing and serialization: fully pure, lib + integration tests
# (doctests are unsupported under Miri). fuzz_seed_replay reads the committed
# fuzz seeds from disk, so it runs separately with isolation off and the rest
# stays isolated.
suite_brr-protocol() {
    run_miri brr-protocol 283 "" -p brr-protocol --lib --tests -- --skip _seeds
    run_miri brr-protocol-fuzz-seeds 8 "-Zmiri-disable-isolation" \
        -p brr-protocol --test fuzz_seed_replay
}

# The SST parsing core: blocks, varints, internal keys, checksums, bloom
# parsing and both probe formats (the new format hashes with the Rust XXPH3
# port under Miri), the reader's short-file rejection in open and its
# read_raw_block checks over an in-memory BlockReader, its index walker and
# properties parser, the io_uring reader's AlignedBuf, and the
# pure LZ4/Snappy codecs. Tests that reach zstd, RocksDB fixtures, or real I/O
# are individually ignored under Miri. block_lookup_alloc checks the block
# lookup's allocation bound through a counting global allocator; the other
# integration tests build RocksDB fixtures.
#
# fuzz_seed_replay runs each fuzz harness over its committed seed corpus, so
# the parsers see the malformed inputs the fuzzers kept; it reads the seeds
# from disk, hence isolation off. zstd inputs take the decompression-error
# path under Miri (the C library is stubbed out).
suite_brr-sstfile() {
    run_miri brr-sstfile 196 "" -p brr-sstfile --lib --test block_lookup_alloc
    run_miri brr-sstfile-fuzz-seeds 6 "-Zmiri-disable-isolation" \
        -p brr-sstfile --test fuzz_seed_replay
}

# The multi-file store: the flat SharedIndex (Eytzinger lower_bound, prefix
# stripping, multi-get dedup), scan-cursor encoding, and the block cache's
# budget accounting. Tests that build RocksDB fixtures are ignored under Miri.
#
# sst_cache runs separately because dropping moka's cache unpins a
# crossbeam-epoch handle whose intrusive list (crossbeam-epoch 0.9.18,
# `Local::element_of`) violates Stacked Borrows but passes Tree Borrows; its
# global collector also outlives the test, which Miri reports as a leak. Both
# are in the dependency, not brr; drop the split if moka is replaced.
suite_brr-sstdb() {
    run_miri brr-sstdb 65 "" -p brr-sstdb --lib -- --skip sst_cache::
    run_miri brr-sstdb-sst-cache 8 "-Zmiri-tree-borrows -Zmiri-ignore-leaks" \
        -p brr-sstdb --lib sst_cache::
}

# Isolation is off because state, content-store, and update tests use real
# temp directories and the wall clock. Left out: the engine, the keyspace
# store's download/open/verification paths, the coordinator's core loop, and
# the end-to-end tests, all of which drive io_uring, object stores, or RocksDB
# fixtures; plus tests marked `cfg_attr(miri, ignore)` for hard links,
# cachestat, or setpriority (none of which Miri implements) or for being too
# slow to interpret (each successful AmazonS3 client build takes ~10 minutes).
suite_brr-storage() {
    run_miri brr-storage 226 "-Zmiri-disable-isolation" -p brr-storage --lib -- \
        access::tests \
        config::tests \
        coordinator::error::tests \
        coordinator::reconciler::tests \
        coordinator::types::tests \
        cpu::tests \
        keyspace_store::content_store::tests \
        keyspace_store::downloader::directio::tests \
        keyspace_store::slot_validation::tests \
        keyspace_store::state::tests \
        keyspace_store::update::tests \
        manifest:: \
        tests::store_updates \
        tests::versioned_updates \
        util::tests
    run_miri brr-storage-fuzz-seeds 1 "-Zmiri-disable-isolation" \
        -p brr-storage --test fuzz_seed_replay
}

# Metric catalogs, per-worker accumulators, the underscore-prefix recorder
# layer, histograms, and the command timer (on a mock clock: quanta's TSC
# calibration uses inline assembly). Leak checks stay on.
suite_brr-metrics() {
    run_miri brr-metrics 19 "" -p brr-metrics --lib
}

# The server's pure layers: config parsing (including Kubernetes quantities),
# topology construction and slot-range tiling, CLUSTER/INFO/SCAN command
# rendering and the cluster view, scan cursors, keyspace routing, self-identity
# and server phases. Left out: the connection/IO paths (compio, sockets),
# the coordinator wiring (reads the host's cgroup limits), and profiling.
suite_brr-server() {
    run_miri brr-server 158 "" -p brr-server --lib -- \
        config::tests \
        topology:: \
        resp_protocol_server::commands:: \
        resp_protocol_server::keyspace::tests \
        resp_protocol_server::scan::tests \
        self_identity::tests \
        server_phase::tests \
        --skip topology::k8s::
}

# The Kubernetes topology watcher, driven through a tower-test mock API server
# (no sockets). About 12 minutes on its own, so it runs as its own job.
suite_brr-server-k8s() {
    run_miri brr-server-k8s 45 "" -p brr-server --lib topology::k8s::
}

# ---------------------------------------------------------------------------

suites() {
    declare -F | awk '{print $3}' | sed -n 's/^suite_//p'
}

if [[ "${1:-}" == "--list" ]]; then
    suites
    exit 0
fi

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf '| Miri run | Passed | Floor |\n|---|---|---|\n' >>"$GITHUB_STEP_SUMMARY"
fi

if (($# == 0)); then
    mapfile -t selected < <(suites)
else
    selected=("$@")
fi

for s in "${selected[@]}"; do
    if ! declare -F "suite_$s" >/dev/null; then
        echo "unknown Miri suite: $s (known: $(suites | tr '\n' ' '))" >&2
        exit 2
    fi
    "suite_$s"
done
