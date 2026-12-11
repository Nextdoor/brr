# PID Lock File

Prevents multiple brr server instances from operating on the same data
directory simultaneously.

## Purpose

Concurrent brr processes sharing a data directory can corrupt the
content-addressed store, clash on staging downloads, and produce inconsistent
keyspace state. The PID lock file is a kernel-mediated advisory lock that
detects and blocks this situation at startup rather than letting it manifest as
silent data corruption at runtime.

## Responsibilities

- Acquire exclusive ownership of a data directory before any storage
  initialization occurs
- Block briefly when another process holds the lock, then abort if the lock is
  not released within a fixed timeout
- Release the lock automatically when the process exits, whether cleanly or via
  crash

## Tradeoffs and Constraints

- **Exclusion is enforced by `flock`, not by PID checking.** The kernel holds
  the lock on behalf of the process and releases it automatically when the
  process exits for any reason — clean shutdown, SIGKILL, crash, OOM-kill. This
  eliminates PID recycling bugs and TOCTOU races inherent in PID-only schemes.
- **The lock is advisory, not mandatory.** It prevents accidental concurrent use
  of the same data directory by cooperating brr processes. It does not protect
  against arbitrary external programs writing into the directory.
- **The lock file is never deleted.** Deleting a lock file introduces a race
  where two processes can each `flock` different inodes at the same path. The
  file is created once and left on disk permanently. The `flock` — not the
  file's existence — is what provides exclusion.
- **The PID in the file is diagnostic, not authoritative.** The file contains
  the holding process's PID so that error messages and operators can identify
  who holds the lock. It is not used for stale-lock detection.
- **The timeout is fixed but not infinite.** Waiting indefinitely would hide
  deployment problems; failing immediately would be too aggressive during
  rolling restarts where the old process is still draining.

## Lock File Location

The lock file is stored at `{data_dir}/brr.pid`, where `data_dir` is the
storage data directory from `StorageConfig`. The file contains the current
process's PID as a plain-text decimal integer followed by a newline.

## Acquisition Behavior

Lock acquisition runs during startup, before storage initialization begins.

1. **Open the lock file.** Open `{data_dir}/brr.pid` with `O_RDWR | O_CREAT`.
   If the data directory does not yet exist, create it first (as part of normal
   storage initialization).

2. **Retry nonblocking `flock` with a timeout.** Request an exclusive lock
   (`LOCK_EX | LOCK_NB`) on the file descriptor. If another process holds it,
   retry with a short sleep until the timeout (30 seconds in server startup).

3. **Lock acquired.** Truncate the file and write the current process's PID.
   Hold the file descriptor open for the lifetime of the process. Proceed with
   storage initialization.

4. **Timeout expired.** Read the PID from the file (if present) for
   diagnostics. Abort startup with an error message indicating the data
   directory is locked and which PID appears to hold it.

## Release Behavior

The lock is released by the kernel when the process's file descriptor is
closed. This happens automatically when the process exits for any reason:

- **Clean shutdown** (SIGINT, SIGTERM): the process exits, the kernel closes
  all file descriptors, the `flock` is released.
- **Crash or SIGKILL**: same — the kernel closes all file descriptors, the
  `flock` is released.
- **Power loss or hard reboot**: `flock` locks are in-memory kernel state and do
  not survive reboot. After a reboot there is no competing process, so the next
  `flock` call succeeds immediately on the existing file.

The lock file itself is never removed. It remains on disk as a stable path for
future processes to `flock` against.

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| Startup, no existing lock file | File is created, `flock` acquired, PID written; startup proceeds |
| Startup, lock file exists but no process holds the `flock` | `flock` acquired immediately, PID overwritten; startup proceeds |
| Startup, another brr process holds the `flock` | Startup blocks up to the configured timeout waiting for the lock |
| Lock holder exits during the wait | `flock` is acquired, PID overwritten; startup proceeds |
| Timeout expires while lock is still held | Startup aborts with an error identifying the holding PID |
| Previous process crashed (SIGKILL, OOM, etc.) | Kernel already released the `flock`; new process acquires it immediately |
| Power loss / hard reboot | `flock` state is gone; new process acquires it immediately on the surviving file |
| Lock file contains stale PID from a dead process | Irrelevant — the PID is not checked; only the `flock` matters |
| Data directory does not yet exist at startup | Directory is created first; then lock file is created and locked |

## Related Documentation

- [ShardServer](./shard-server.md)
- [Overview](../overview.md)
