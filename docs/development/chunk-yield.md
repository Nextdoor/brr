# Connection scheduling experiment

Resident command batches can execute multiple chunks without returning Pending.
The experiment adds a cooperative yield between chunks and independently controls
how many task polls compio runs before servicing I/O. It is disabled by default.

Each setting lives in the `[server]` section of the TOML config, with a Helm
value under `config.server` and an environment variable that overrides the TOML
value at startup:

| TOML (`[server]`) | Helm (`config.server`) | Env override | Default | Meaning |
| --- | --- | --- | --- | --- |
| `chunk_yield` | `chunkYield` | `BRR_CHUNK_YIELD` (`0`/`1`) | `false` | Enables yielding between command chunks |
| `chunk_yield_budget` | `chunkYieldBudget` | `BRR_CHUNK_YIELD_BUDGET` | `16` | Positive command count before yielding at the next chunk boundary; inert unless yielding is on |
| `uring_event_interval` | `uringEventInterval` | `BRR_URING_EVENT_INTERVAL` | unset (compio default `61`) | Positive number of task polls per executor tick, at most `u32::MAX` |

Settings are resolved once per process into the shared server state. A zero
budget or interval is rejected when the TOML is parsed; an invalid env value
fails startup naming the variable, and the old driver-poll modes `2` and `3` are
rejected rather than silently running a different experiment. The configured
settings are logged by each network thread when either departs from its
default. The event interval applies to all kernel-flag fallback paths.

A yield joins the end of the ready queue. compio can revisit a self-waking task
within the same executor tick, so yielding does not by itself guarantee a driver
poll. The event interval bounds task polls per tick; an interval of `1` returns
to the runtime's I/O poll after each task poll. This is a task-poll count, not a
wall-clock deadline. Smaller values can increase syscall overhead substantially.
The connection handler never polls the driver directly.

The command budget spans parse/drain iterations within a read cycle. Commands
and intermediate response flushes that actually return Pending reset that budget.
Finishing the final chunk does not add a yield before sending its replies.
Command timers start after voluntary yielding, while the batch timer includes
the fairness wait. Replies retain their original order.

Yielding is only possible at command-chunk boundaries. It does not preempt a
large MGET or a synchronous page fault. A command budget smaller than the
16-command chunk size still yields only between chunks.

## Comparing configurations

Rebuild the binary before comparing these configurations. Keep the command
budget fixed initially and compare both client latency and CPU/throughput:

| Arm | `BRR_CHUNK_YIELD` | `BRR_CHUNK_YIELD_BUDGET` | `BRR_URING_EVENT_INTERVAL` |
| --- | --- | --- | --- |
| Baseline | `0` | `16` | `61` |
| Plain yield, original interval | `1` | `16` | `61` |
| More frequent I/O polling | `1` | `16` | `8`, then `4` |
| Poll after every task | `1` | `16` | `1` |
| Interval-only control | `0` | `16` | Match the corresponding enabled arm |

For example, from the repository root, using an existing fixture (the env vars
override whatever the TOML or Helm values say, which is what makes them handy
for a one-off arm):

```bash
direnv exec . env BRR_CHUNK_YIELD=1 BRR_CHUNK_YIELD_BUDGET=16 \
  BRR_URING_EVENT_INTERVAL=4 ./target/release/brr \
  serve-in-place /path/to/manifests/bench.json --bind 127.0.0.1:6389
```

Use the same offered command rate and command/key distribution across arms,
including realistic MGET sizes and cache misses. Counterbalance run order and
collect all reporting intervals. A single server percentile scrape describes
only the latest publish interval, not the entire client run. Initial waiting
before the socket read resumes remains outside the server batch timer; retain
client measurements to observe that delay.
