# syntax=docker/dockerfile:1

# Stage 1: Planner — generate a dependency-only recipe
FROM rust:1.95-bookworm AS planner
RUN cargo install cargo-chef --locked
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo chef prepare --recipe-path recipe.json

# Two images build from this file:
#   runtime (default)  brr and brr-pprof-top on distroless, the image
#                      deployments run
#   tools              brr-valkey-loader and brr-testgen,
#                      plus the debugging and benchmarking tools
# They compile in separate stages, so the server image never builds the
# RocksDB C++ library that only the tools link (valkey-loader reads SSTs
# through it and testgen writes them), which is most of a cold build.

# Stage 2: Server dependencies (cached unless Cargo.toml/Cargo.lock change)
# perl (in the base image) drives OpenSSL's Configure for the vendored,
# statically linked build.
FROM rust:1.95-bookworm AS cook-server
RUN rustup component add rustfmt && cargo install cargo-chef --locked
WORKDIR /build
COPY .cargo .cargo
COPY --from=planner /build/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json \
    --package brr-server --features vendored,profiling

# Stage 3: Server binaries
FROM cook-server AS builder-server
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release --package brr-server --features vendored,profiling \
    && mkdir /build/.data-dir

# Stage 2t: Tool dependencies, including librocksdb-sys
# - clang/libclang-dev: bindgen generates the RocksDB bindings
FROM rust:1.95-bookworm AS cook-tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    clang \
    libclang-dev \
    && rm -rf /var/lib/apt/lists/* \
    && rustup component add rustfmt \
    && cargo install cargo-chef --locked
WORKDIR /build
COPY .cargo .cargo
COPY --from=planner /build/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json \
    --package brr-valkey-loader --package brr-testgen

# Stage 3t: Tool binaries
FROM cook-tools AS builder-tools
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release \
    --package brr-valkey-loader --package brr-testgen

# Stage 4: Tools and debugging image (Ubuntu, for standard tooling)
#
# Everything an operator reaches for lives here, not in the server image:
# run it as a `kubectl debug` ephemeral container against a live brr pod, as
# the benchmark chart's setup Job and benchmark pod, or locally for the tool
# binaries. No default entrypoint; run a tool explicitly, e.g.
# `--entrypoint brr-testgen`.
#
# - curl, wget: HTTP utilities
# - htop: interactive process viewer
# - fio: flexible I/O tester for storage benchmarking
# - gdb: debugger, for attaching to running brr processes and inspecting core dumps
# - iproute2: provides ss (socket stats) and nstat (network counter stats)
# - jq: JSON processing (metrics, config inspection)
# - linux-tools-common, linux-tools-generic: ships `perf` (record/stat/sched/trace),
#   reached via the `linux-tools-common`-provided /usr/bin/perf wrapper. Invoked
#   from a `kubectl debug --target=brr --profile=sysadmin --image=<this image>`
#   ephemeral container that runs as root, so no file caps are needed on the
#   binary; the brr serving container itself never runs perf and has no added
#   capabilities. perf and gdb resolve brr's symbols through /proc/<pid>/root,
#   so the server binary need not be copied here.
# - lsof: list open files and sockets
# - valkey-tools: provides valkey-cli for talking to brr's Valkey-compatible API
# - rocksdb-tools: ldb and sst_dump for inspecting RocksDB data and SST files
# - strace: system call tracing
# - vmtouch: portable file system cache diagnostics and control
# - sysstat: iostat, sar, pidstat for I/O and CPU profiling
# - memtier-benchmark: Valkey/Memcache benchmarking tool (from packages.redis.io)
# - gpg, lsb-release: needed to add the Redis APT repo, which is only there for
#   memtier-benchmark (not packaged in the Ubuntu archive)
FROM ubuntu:24.04 AS tools
LABEL org.opencontainers.image.source="https://github.com/Nextdoor/brr"
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    gpg \
    lsb-release \
    && curl -fsSL https://packages.redis.io/keys/deb -o /tmp/redis.key \
    && gpg --show-keys --with-colons /tmp/redis.key \
       | grep -qx 'fpr:::::::::7D18B3118601AE8E7164060C1DAFBC586C45B649:' \
    && gpg --dearmor -o /usr/share/keyrings/redis-archive-keyring.gpg /tmp/redis.key \
    && rm /tmp/redis.key \
    && echo "deb [signed-by=/usr/share/keyrings/redis-archive-keyring.gpg] https://packages.redis.io/deb $(lsb_release -cs) main" \
       > /etc/apt/sources.list.d/redis.list \
    && apt-get update && apt-get install -y --no-install-recommends \
    fio \
    gdb \
    htop \
    iproute2 \
    jq \
    linux-tools-common \
    linux-tools-generic \
    lsof \
    memtier-benchmark \
    valkey-tools \
    rocksdb-tools \
    strace \
    sysstat \
    unzip \
    vmtouch \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Install AWS CLI v2
RUN curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-$(uname -m).zip" -o /tmp/awscliv2.zip && \
    unzip -q /tmp/awscliv2.zip -d /tmp && \
    /tmp/aws/install && \
    rm -rf /tmp/aws /tmp/awscliv2.zip

# Create non-root user (UID 10000 to avoid conflicts)
RUN useradd --create-home --uid 10000 brr

WORKDIR /data
RUN chown brr:brr /data
USER brr

COPY --from=builder-tools /build/target/release/brr-valkey-loader /usr/local/bin/brr-valkey-loader
COPY --from=builder-tools /build/target/release/brr-testgen /usr/local/bin/brr-testgen

# Server image, the default target (keep it last).
#
# Holds only what brr needs at run time: glibc and libgcc_s (OpenSSL is
# vendored and linked statically), CA certificates for S3 over TLS, and the
# binaries. No shell, package manager or debugging tools. Debian 12 matches
# the bookworm builder's glibc. To debug a live pod, attach the tools image:
#   kubectl debug -it <pod> --target=brr --image=<brr-tools image> -- bash
FROM gcr.io/distroless/cc-debian12 AS runtime
LABEL org.opencontainers.image.source="https://github.com/Nextdoor/brr"
COPY --from=builder-server /build/target/release/brr /usr/local/bin/brr
COPY --from=builder-server /build/target/release/brr-pprof-top /usr/local/bin/brr-pprof-top

# Same UID/GID as the tools image and the chart's podSecurityContext. Numeric,
# so the kubelet can verify runAsNonRoot without an /etc/passwd entry.
COPY --from=builder-server --chown=10000:10000 /build/.data-dir /data
WORKDIR /data
USER 10000:10000

# Expose RESP server port
EXPOSE 6379

ENTRYPOINT ["/usr/local/bin/brr"]
