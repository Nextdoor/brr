#!/usr/bin/env bash
# Restore a fuzz target's durable corpus from the newest `fuzz-corpus-<target>`
# workflow artifact uploaded on the repository's default branch.
#
# The nightly fuzz job (.github/workflows/fuzz-nightly.yml) minimizes each
# target's corpus and uploads it as an artifact; that artifact chain *is* the
# durable corpus. Keeping it in GitHub means any fork gets the same behaviour
# with no credentials or infrastructure: a fresh fork simply has no artifacts
# yet and starts from the committed seeds.
#
# Used by CI (nightly restore, per-PR/main warm start) and locally to pull the
# corpus for reproducing or extending a run:
#
#   scripts/fuzz-corpus-fetch.sh resp_parse crates/brr-protocol/fuzz/corpus/resp_parse
#
# Exit status: 0 when the corpus was restored *or* no artifact exists yet (a
# legitimate cold start); non-zero on any API/download/extract error, so a
# caller that must not silently regress to a seed-only corpus can fail on it.
#
# Requires: gh (authenticated; GH_TOKEN in CI), unzip. CI sets
# FUZZ_CORPUS_BRANCH to the default branch to save an API call per target.
#
# Usage:
#   scripts/fuzz-corpus-fetch.sh <target> <dest_dir> [<owner/repo>]
set -euo pipefail

target="${1:?target}"
dest="${2:?destination corpus dir}"
repo="${3:-${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}}"
name="fuzz-corpus-${target}"

# Only trust corpora grown on the default branch of this repository: a
# workflow_dispatch of the nightly from a feature branch also uploads, and a
# fork PR's head branch can be named like the default branch.
default_branch="${FUZZ_CORPUS_BRANCH:-$(gh api "repos/${repo}" --jq .default_branch)}"

# Take the newest live match by creation time (the list order is not reliably
# newest-first). An empty result is a cold start, not an error.
artifact_id="$(gh api "repos/${repo}/actions/artifacts?name=${name}&per_page=100" \
  --jq "[.artifacts[] | select(.expired == false
          and .workflow_run.head_branch == \"${default_branch}\"
          and .workflow_run.head_repository_id == .workflow_run.repository_id)]
        | sort_by(.created_at) | last | .id // empty")"

if [[ -z "$artifact_id" ]]; then
  echo "No live ${name} artifact on ${repo}@${default_branch}; starting from committed seeds."
  exit 0
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

gh api "repos/${repo}/actions/artifacts/${artifact_id}/zip" > "${tmp}/corpus.zip"
mkdir -p "$dest"
# Corpus files are content-addressed (name == hash of contents), so -o only
# ever overwrites a file with identical bytes.
unzip -q -o "${tmp}/corpus.zip" -d "$dest"
echo "Restored ${name} (artifact ${artifact_id}): $(find "$dest" -type f | wc -l) files in ${dest}"
