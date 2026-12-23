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

## Image cleanup

`ghcr-cleanup.yml` runs daily and deletes `main-<sha8>` and `test-<sha8>`
images of `brr` and `brr-tools` from GHCR once they are more than 30 days old,
along with untagged images that no tag refers to. It always keeps release
images and the latest `main-<sha8>` image, whatever its age. Don't pin a
long-lived deployment to a `main-<sha8>` tag; use a release.

Publishing a release retags the `main-<sha8>` image of the tagged commit
without rebuilding it, so release only commits whose image still exists. The
draft release targets the tip of `main`, whose image is kept once its build
has succeeded.

A manual run (Actions → GHCR Cleanup → Run workflow) is a dry run unless you
clear the `dry-run` box. Set `older-than` to something shorter, such as
`1 day`, to preview candidates when nothing has reached 30 days yet.

The workflow's repository needs the Admin role on both packages (package
settings → Manage Actions access). A dry run does not check this. Without it
the job fails, and may first leave some expired tags pointing at an empty image.
