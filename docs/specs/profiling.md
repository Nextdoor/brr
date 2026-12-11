# Profiling Endpoints

Expose pprof-compatible CPU and heap profiles on the HTTP status server when
profiling support is enabled.

## Purpose

These endpoints let operators capture CPU and heap profiles from a running
process without attaching a debugger or stopping the server. They are intended
for diagnosis under real workload, not for routine health checking.

## Responsibilities

- Provide an on-demand CPU profile endpoint
- Provide an on-demand heap profile endpoint
- Return pprof-compatible output that common tooling can consume
- Keep profiling completely absent when the feature is not compiled in

## Tradeoffs and Constraints

- When the profiling feature is not compiled in, the profiling routes do not
  exist and add no runtime overhead.
- CPU profiling is serialized. Only one CPU profile may run at a time.
- Heap profiling depends on allocator profiling being active; if that support is
  unavailable, heap capture fails instead of returning partial data.
- These endpoints are debugging tools and may take time to respond, especially
  CPU profiles that intentionally wait for the requested sampling window.

## Symbolication

Both endpoints return self-contained pprof protobuf with embedded function
names, source filenames, and line numbers. No separate binary or debug-info file
is needed to read the output with `go tool pprof`.

- **CPU profiles** are symbolicated at collection time by the `pprof` crate,
  which resolves addresses via `backtrace::resolve` against the running binary.
- **Heap profiles** are symbolicated by `jemalloc_pprof` (with its `symbolize`
  cargo feature enabled), which resolves each captured allocation-site address
  against the running binary before encoding the protobuf. The heap endpoint
  forwards the encoded bytes unchanged and emits a structured log line summarizing
  how many locations were symbolicated, warning loudly if symbolication produced
  nothing.

  Symbolication relies on debug info being present in the running binary; the
  release profile keeps line tables (`debug = 1`) for this reason.

## Enablement

Build the server with the `profiling` cargo feature to expose these routes.

## Endpoints

### `GET /debug/pprof/profile`

CPU profile.

Query parameters:

| Param | Default | Valid Range |
|-------|---------|-------------|
| `seconds` | `30` | `1..=120` |

Responses:

| Status | Meaning |
|--------|---------|
| `200` | Uncompressed pprof protobuf |
| `400` | `seconds` is outside the allowed range |
| `429` | Another CPU profile is already in progress |
| `500` | Profiling failed internally |

### `GET /debug/pprof/heap`

Heap allocation profile.

Responses:

| Status | Meaning |
|--------|---------|
| `200` | Gzipped pprof protobuf |
| `500` | Heap profiling is unavailable or the dump failed |

## Behavioral Scenarios

| Scenario | `/debug/pprof/profile` | `/debug/pprof/heap` |
|----------|------------------------|---------------------|
| Profiling feature is not compiled in | `404` | `404` |
| Profiling feature is enabled and idle | `200` after the requested sampling duration | `200` |
| A CPU profile is already running | `429` | `200` |
| `seconds` is less than 1 or greater than 120 | `400` | N/A |
| Heap profiling support is unavailable at runtime | N/A | `500` |
| An internal profiler failure occurs | `500` | `500` |

## Related Documentation

- [HttpStatusServer](./http-status-server.md)
- [Metrics](./metrics.md)
