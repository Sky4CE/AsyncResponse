#!/usr/bin/env bash
# Self-test for scripts/auto-retry-failed-jobs.sh, the gate auto-retry.yml re-runs a failed main run
# through. Stub `gh` and `curl` on PATH answer from fixture files and record every POST; jq and the log
# classifier are the real ones. Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older copy of the gate.
gate="${CI_AUTO_RETRY_SCRIPT:-$here/../auto-retry-failed-jobs.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
cat > "$work/bin/gh" <<'STUB'
#!/usr/bin/env bash
# gh api [--paginate] [--method POST] <path> [--jq <filter>]
method=GET path="" filter=""
while [ $# -gt 0 ]; do
  case "$1" in
    api | --paginate) ;;
    --method) method="$2"; shift ;;
    --jq) filter="$2"; shift ;;
    *) path="$1" ;;
  esac
  shift
done
if [ "$method" = POST ]; then
  printf '%s\n' "$path" >> "$STUB_DIR/posts"
  if [ -e "$STUB_DIR/refuse-single-job" ] && [[ "$path" == */actions/jobs/*/rerun ]]; then
    echo "gh: this job cannot be re-run (HTTP 403)" >&2
    exit 1
  fi
  echo '{}'
  exit 0
fi
file=""
case "$path" in
  repos/o/r/actions/runs/77/jobs\?per_page=100) file="$STUB_DIR/jobs.json" ;;
  repos/o/r/check-runs/*/annotations) id="${path#repos/o/r/check-runs/}"; file="$STUB_DIR/notes.${id%%/*}.json" ;;
esac
if [ -z "$file" ] || [ ! -e "$file" ]; then
  echo "gh: Not Found (HTTP 404): $path" >&2
  exit 1
fi
if [ -n "$filter" ]; then jq -r "$filter" "$file"; else cat "$file"; fi
STUB
cat > "$work/bin/curl" <<'STUB'
#!/usr/bin/env bash
# The log of the job named by the last argument, …/actions/jobs/<id>/logs.
url="${!#}"
id="${url#https://api.github.com/repos/o/r/actions/jobs/}"
file="$STUB_DIR/log.${id%%/*}"
if [ ! -e "$file" ]; then
  echo "curl: (22) The requested URL returned error: 404" >&2
  exit 22
fi
cat "$file"
STUB
chmod +x "$work/bin/gh" "$work/bin/curl"

failures=0
dir=""
# The shapes below are copied from real jobs of this repository (runs of 2026-12-22).
begin() { dir="$work/$1"; case_name="$1"; mkdir -p "$dir"; : > "$dir/jobs"; : > "$dir/posts"; }
# job <id> <conclusion> <steps> <runner_id> <name>
job() {
  jq -nc --argjson id "$1" --arg conclusion "$2" --argjson steps "$3" --argjson runner "$4" --arg name "$5" \
    '{id: $id, name: $name, conclusion: $conclusion, runner_id: $runner, steps: [range($steps) | {number: (. + 1)}]}' >> "$dir/jobs"
}
# note <id> <message> [<message>...]: the failure annotations GitHub left on the job
note() {
  local id="$1"; shift
  jq -nc '[$ARGS.positional[] | {annotation_level: "failure", message: .}] + [{annotation_level: "notice", message: "Due to capacity constraints, jobs targeting macOS arm64 runners may experience longer queue times."}]' --args "$@" > "$dir/notes.$id.json"
}
log() { printf '%b' "$2" > "$dir/log.$1"; }
# verdict <expected POSTs, space separated, or "none"> <text the output must contain> [expected exit]
verdict() {
  local expected="$1" text="$2" expected_code="${3:-0}" output posts code=0
  [ -e "$dir/jobs.json" ] || [ -e "$dir/no-jobs" ] || jq -sc '{total_count: length, jobs: .}' "$dir/jobs" > "$dir/jobs.json"
  output=$(env PATH="$work/bin:$PATH" STUB_DIR="$dir" GH_REPO="${repo_override:-o/r}" RUN_ID=77 ATTEMPT=1 WORKFLOW=CI GH_TOKEN=stub bash "$gate" 2>&1) || code=$?
  posts=$(tr '\n' ' ' < "$dir/posts")
  posts="${posts% }"
  if [ "${posts:-none}" != "$expected" ] || [ "$code" != "$expected_code" ] || [[ "$output" != *"$text"* ]]; then
    echo "FAIL $case_name: expected exit $expected_code, POST '$expected' and '$text'; got exit $code, POST '${posts:-none}' and:"
    printf '%s\n' "$output" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $case_name: ${posts:-no re-run}"
  fi
}

unacquired="The job was not acquired by Runner of type hosted even after multiple attempts"
out_of_time="The job has exceeded the maximum execution time of 45m0s"
stopped="The operation was canceled."
flake_log="  failed AsyncResponse.IntegrationTests.Boot.Baz (12ms)\n  Xunit.Sdk.TestPipelineException: Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n"
real_log="  failed AsyncResponse.Tests.KafkaSubscriberTests.Foo (3s)\n  Assert.True() Failure\n"
rerun_failed="repos/o/r/actions/runs/77/rerun-failed-jobs"
rerun_mac="repos/o/r/actions/jobs/20/rerun"

# ---- A job that no hosted runner ever picked up ----

begin never-started-is-re-run-by-itself
job 10 success 8 1000008245 "build-and-test"
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
job 30 skipped 0 0 "redis-compat"
note 20 "$unacquired"
verdict "$rerun_mac" "no hosted runner picked up 20 (unit-tests-cross-platform (macos-latest)), and every other job succeeded"

begin never-started-falls-back-when-github-refuses-the-single-job
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
note 20 "$unacquired"
touch "$dir/refuse-single-job"
verdict "$rerun_mac $rerun_failed" "GitHub refused to re-run job 20 by itself"

begin two-never-started-jobs-go-together
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
job 21 cancelled 0 0 "unit-tests-cross-platform (windows-latest)"
note 20 "$unacquired"
note 21 "$unacquired"
verdict "$rerun_failed" "no hosted runner picked up 20 (unit-tests-cross-platform (macos-latest)), 21 (unit-tests-cross-platform (windows-latest))"

begin never-started-next-to-a-flake
job 11 failure 9 1000008246 "integration-tests (data)"
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
log 11 "$flake_log"
note 20 "$unacquired"
verdict "$rerun_failed" "flake: Fixture' threw in InitializeAsync), never started: 20 (unit-tests-cross-platform (macos-latest))"

# The second page of a paginated answer counts too: gh prints one JSON document per page.
begin never-started-on-the-second-page
printf '%s' '{"total_count":2,"jobs":[{"id":10,"name":"build-and-test","conclusion":"success","runner_id":5,"steps":[{"number":1}]}]}{"total_count":2,"jobs":[{"id":20,"name":"mac","conclusion":"cancelled","runner_id":0,"steps":[]}]}' > "$dir/jobs.json"
note 20 "$unacquired"
verdict "$rerun_mac" "no hosted runner picked up 20 (mac)"

# ---- It must never carry a real failure along ----

begin never-started-next-to-a-real-failure
job 12 failure 9 1000008247 "unit-tests-cross-platform (windows-latest)"
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
log 12 "$real_log"
note 20 "$unacquired"
verdict none "contain an executed-test or build failure"

# A job that ran out of time — a hanging test, or a thousand failing ones — ends "cancelled" as well.
# This is run 51013136251: all three jobs "cancelled", only the first for want of a runner.
begin never-started-next-to-jobs-that-ran-out-of-time
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
job 21 cancelled 8 1000008245 "unit-tests-cross-platform (windows-latest)"
job 10 cancelled 18 1000008265 "build-and-test"
note 20 "$unacquired"
note 21 "The job has exceeded the maximum execution time of 20m0s" "$stopped"
note 10 "$out_of_time" "$stopped"
verdict none "nothing explains job(s) 21 (unit-tests-cross-platform (windows-latest): ended 'cancelled'"

begin out-of-time-alone
job 10 cancelled 18 1000008265 "build-and-test"
note 10 "$out_of_time" "$stopped"
verdict none "nothing explains job(s) 10 (build-and-test: ended 'cancelled'"

begin flake-next-to-a-job-that-ran-out-of-time
job 11 failure 9 1000008246 "integration-tests (data)"
job 10 cancelled 18 1000008265 "build-and-test"
log 11 "$flake_log"
note 10 "$out_of_time" "$stopped"
verdict none "nothing explains job(s) 10 (build-and-test: ended 'cancelled'"

# ---- What only looks like a job that never started ----

begin cancelled-while-queued-for-another-reason
job 40 cancelled 0 0 "coverage"
note 40 "Canceling since a higher priority waiting request for 'benchmark-publish' exists"
verdict none "nothing explains job(s) 40 (coverage: ended 'cancelled', and not for want of a runner)"

begin the-same-words-from-a-job-that-ran
job 41 cancelled 5 1000008250 "build-and-test"
note 41 "$unacquired"
verdict none "nothing explains job(s) 41"

begin the-note-cannot-be-read
job 20 cancelled 0 0 "unit-tests-cross-platform (macos-latest)"
verdict none "nothing explains job(s) 20"

# ---- What the gate did before, unchanged ----

begin flake-alone
job 11 failure 9 1000008246 "integration-tests (data)"
log 11 "$flake_log"
verdict "$rerun_failed" "A green re-run of this run is a flake, not a clean pass"

begin real-failure-alone
job 12 failure 9 1000008247 "unit-tests-cross-platform (macos-latest)"
log 12 "$real_log"
verdict none "contain an executed-test or build failure"

begin flake-next-to-a-real-failure
job 11 failure 9 1000008246 "integration-tests (data)"
job 12 failure 9 1000008247 "build-and-test"
log 11 "$flake_log"
log 12 "$real_log"
verdict none "contain an executed-test or build failure"

begin unmatched-failure
job 12 failure 9 1000008247 "analyze"
log 12 "Error: code scanning is not enabled for this repository\n"
verdict none "nothing explains job(s) 12 (analyze: unmatched)"

begin log-unavailable
job 12 failure 9 1000008247 "build-and-test"
verdict none "nothing explains job(s) 12 (build-and-test, log unavailable)"

begin nothing-failed
job 10 success 8 1000008245 "build-and-test"
verdict none "it lists no job that did not succeed"

# ---- Fail closed ----

begin the-jobs-cannot-be-listed
touch "$dir/no-jobs"
verdict none "HTTP 404" 1

begin bad-repo
job 11 failure 9 1000008246 "integration-tests (data)"
log 11 "$flake_log"
repo_override="o/r?x=1"
verdict none "::error::GH_REPO 'o/r?x=1' is not an owner/name pair." 1
unset repo_override

if [ "$failures" -ne 0 ]; then
  echo "$failures auto-retry self-test(s) failed"
  exit 1
fi
echo "all auto-retry self-tests passed"
