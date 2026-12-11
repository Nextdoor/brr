# CI Configuration

The GitHub Actions workflows run on GitHub-hosted runners by default. A repo
that has its own runners points the workflows at them through repository
variables (Settings → Secrets and variables → Actions → Variables); nothing
runner-specific is committed to the workflows.

## Runner variables

Each variable holds a JSON `runs-on` value: a quoted label, an array of
labels, or a `{"group": ..., "labels": [...]}` object. The workflows expand it
with `format()`, so `{0}` is replaced by an id unique to the job (the run id,
plus a suffix where one run starts several jobs of the same class), and any
other literal brace in the value must be doubled, as `format()` requires.

| Variable | Used by | Default when unset |
| --- | --- | --- |
| `CI_RUNNER` | builds, tests, sanitizers, per-PR fuzzing, nightly fuzz coverage and reporting, arm64 Docker images (brr and brr-tools) | `"ubuntu-24.04-arm"` |
| `CI_RUNNER_X64` | amd64 Docker images (brr and brr-tools) | `"ubuntu-24.04"` |
| `FUZZ_RUNNER` | nightly fuzz targets | `"ubuntu-24.04-arm"` |
| `BENCH_RUNNER` | memtier disk sweep and bottleneck hunt | `"ubuntu-24.04-arm"` |

For example, a [RunsOn](https://runs-on.com) setup using the classes in
`.github/runs-on.yml` sets:

```text
CI_RUNNER     = ["runs-on={0}","runner=ci-arm64"]
CI_RUNNER_X64 = ["runs-on={0}","runner=ci-x64"]
FUZZ_RUNNER   = ["runs-on={0}","runner=fuzz-arm64"]
BENCH_RUNNER  = ["runs-on={0}","runner=bench-arm64-nvme"]
```

## Benchmarks

The full benchmark sweep (main pushes and PRs labelled `run-benchmarks`)
serves its data set from local NVMe instance storage mounted at
`/mnt/ephemeral`, which GitHub-hosted runners don't have. It runs only when
the `BENCHMARKS_ENABLED` variable is `true` and `BENCH_RUNNER` names a runner
with that storage. Without it the sweep jobs are skipped and the
`run-benchmarks` label has no effect.

The critical-path microbenchmarks (valgrind instruction counts) need no
special hardware and always run.

## Codex PR review

`codex-pr-review.yml` reviews same-repository, non-draft PRs with Codex and
posts the findings as PR comments. It needs an `OPENAI_API_KEY` secret and
runs only when the `CODEX_REVIEW_ENABLED` variable is `true`. Without it the
review job is skipped.
