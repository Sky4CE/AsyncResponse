#!/usr/bin/env bash
# auto-retry.yml's gate: re-runs what did not succeed in a finished CI or CodeQL run on main, but only
# when EVERY job that did not succeed is provably an infrastructure failure.
#
#   GH_REPO=<owner/name> RUN_ID=<id> ATTEMPT=<n> WORKFLOW=<name> ./scripts/auto-retry-failed-jobs.sh
#
# A job that ended neither green nor skipped must be explained in one of two ways:
#
#   1. It FAILED, and its log matches a known flake signature and carries no executed-test or build
#      failure. scripts/ci-retryable-failure.sh decides, as it does for ci.yml's in-job retry.
#   2. It NEVER STARTED: no hosted runner picked it up. There is no log to classify, so GitHub's own
#      record of the job decides: no step, no runner, and the note "The job was not acquired by
#      Runner of type hosted". Nothing was executed, so a re-run cannot hide a failure.
#
# "cancelled" alone explains nothing. A never-started job ends that way, but so does one that ran into
# its timeout-minutes — a hanging test, or a thousand failing ones — and one superseded in a
# concurrency group. Any job without an explanation blocks the re-run, whatever the others are:
# rerun-failed-jobs is per run, so one retryable job would carry the unexplained one along for a
# second chance to land green on main.
#
# Environment:
#   GH_REPO   owner/name of the repository (required)
#   RUN_ID    the finished workflow run (required)
#   ATTEMPT   which attempt of it finished (required; auto-retry.yml stops after the fifth)
#   WORKFLOW  its name, for the messages (default: CI)
#   GH_TOKEN  token with actions: write and checks: read (the workflow passes GITHUB_TOKEN)
# Inputs arrive through the environment, never interpolated into this script by the workflow, and
# are validated before they reach a URL. Every decision is a ::warning:: on the auto-retry run.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="${GH_REPO:-}"
run_id="${RUN_ID:-}"
attempt="${ATTEMPT:-}"
workflow="${WORKFLOW:-CI}"

NEVER_STARTED_NOTE="The job was not acquired by Runner of type hosted"

fail() {
  echo "::error::$1"
  exit 1
}

[[ "$repo" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || fail "GH_REPO '$repo' is not an owner/name pair."
[[ "$run_id" =~ ^[0-9]+$ ]] || fail "RUN_ID '$run_id' is not a run id."
[[ "$attempt" =~ ^[0-9]+$ ]] || fail "ATTEMPT '$attempt' is not a number."

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# Does GitHub itself say that no hosted runner picked this job up? (A job's id is its check run's id.)
# An answer that cannot be read is a no.
never_started() {
  gh api "repos/$repo/check-runs/$1/annotations" 2>/dev/null \
    | jq -e --arg note "$NEVER_STARTED_NOTE" \
        'any(.[]; .annotation_level == "failure" and ((.message // "") | startswith($note)))' > /dev/null
}

# curl, not `gh api`: the test runner's log is full of ANSI colour codes, and the runner's gh refuses
# to output such a response ("pass --allow-escape-sequences") — a flag other gh versions do not even
# have. That refusal is also what emptied the earlier whole-run `gh run view --log-failed`. The
# endpoint answers with a redirect to a signed URL; curl follows it and drops the token on the
# cross-host hop.
fetch_log() {
  curl -fsSL \
    -H "Authorization: Bearer ${GH_TOKEN:-}" \
    -H "Accept: application/vnd.github+json" \
    -H "X-GitHub-Api-Version: 2022-11-28" \
    "https://api.github.com/repos/$repo/actions/jobs/$1/logs"
}

# One line per job that ended neither green nor skipped: id, conclusion, whether it ever had a runner
# or a step, name.
jobs=$(gh api --paginate "repos/$repo/actions/runs/$run_id/jobs?per_page=100" | jq -r '
  .jobs[]
  | select((.conclusion // "none") | IN("success", "skipped", "neutral") | not)
  | [.id, (.conclusion // "none"),
     (if ((.steps // []) | length) == 0 and (.runner_id // 0) == 0 then "untouched" else "ran" end),
     .name]
  | @tsv')
echo "Jobs of $workflow run $run_id (attempt $attempt) that did not succeed:"; echo "${jobs:-<none listed>}"

flaky=""
waiting=""
waiting_count=0
waiting_id=""
unexplained=""
real=""
while IFS=$'\t' read -r job_id conclusion state job_name; do
  [ -n "$job_id" ] || continue
  if [ "$state" = "untouched" ] && never_started "$job_id"; then
    waiting="${waiting:+$waiting, }$job_id ($job_name)"
    waiting_count=$((waiting_count + 1))
    waiting_id="$job_id"
    continue
  fi
  if [ "$conclusion" != "failure" ]; then
    unexplained="${unexplained:+$unexplained, }$job_id ($job_name: ended '$conclusion', and not for want of a runner)"
    continue
  fi
  # A log that cannot be fetched explains nothing — an unreadable failure cannot be proven a flake.
  if ! fetch_log "$job_id" > "$work/$job_id.log" 2> "$work/$job_id.err"; then
    echo "::warning::Could not fetch the log of job $job_id ($job_name): $(tr '\n' ' ' < "$work/$job_id.err")"
    unexplained="${unexplained:+$unexplained, }$job_id ($job_name, log unavailable)"
    continue
  fi
  # This log is not the console text ci.yml's in-job retry tees: it opens with a UTF-8 BOM and every
  # line carries a timestamp prefix. The classifier strips both before it splits the log per failed
  # test, and answers "real" when the run summary reports failed tests it could not find.
  # Exit 0 = flake (retryable), 1 = a real executed-test or build failure, 2 = unmatched,
  # 3 = unreadable; the first line names the evidence.
  verdict=0
  evidence=$("$here/ci-retryable-failure.sh" "$work/$job_id.log") || verdict=$?
  case "$verdict" in
    0) flaky="${flaky:+$flaky, }$job_id ($job_name: $evidence)" ;;
    1) real="${real:+$real, }$job_id ($job_name: $evidence)" ;;
    *) unexplained="${unexplained:+$unexplained, }$job_id ($job_name: $evidence)" ;;
  esac
done <<< "$jobs"

retryable="${flaky}${flaky:+${waiting:+, }}${waiting:+never started: $waiting}"
if [ -n "$real" ]; then
  echo "::warning::Not re-running $workflow run $run_id (attempt $attempt): failed job(s) $real contain an executed-test or build failure; a correctness failure is never retried into green (retryable jobs alongside: ${retryable:-none})."
  exit 0
fi
if [ -n "$unexplained" ]; then
  echo "::warning::Not re-running $workflow run $run_id (attempt $attempt): nothing explains job(s) $unexplained; an unexplained failure is treated as real (retryable jobs alongside: ${retryable:-none})."
  exit 0
fi
if [ -z "$retryable" ]; then
  echo "::warning::Not re-running $workflow run $run_id (attempt $attempt): it lists no job that did not succeed."
  exit 0
fi

if [ -n "$flaky" ]; then
  echo "::warning::Re-running failed jobs of $workflow run $run_id (attempt $attempt of 5): every failed job matched a known infrastructure flake signature and none carried a test or build failure ($retryable). A green re-run of this run is a flake, not a clean pass."
else
  echo "::warning::Re-running $workflow run $run_id (attempt $attempt of 5): no hosted runner picked up $waiting, and every other job succeeded. Nothing in it has run yet, so the re-run is its first result."
fi

# A single never-started job is re-run by itself: GitHub does not document whether rerun-failed-jobs
# covers cancelled jobs. That endpoint takes one job per attempt, so anything more goes through
# rerun-failed-jobs, and so does a job GitHub will not re-run on its own.
if [ -z "$flaky" ] && [ "$waiting_count" -eq 1 ]; then
  if gh api --method POST "repos/$repo/actions/jobs/$waiting_id/rerun"; then
    exit 0
  fi
  echo "GitHub refused to re-run job $waiting_id by itself; re-running the run's failed jobs instead."
fi
gh api --method POST "repos/$repo/actions/runs/$run_id/rerun-failed-jobs"
