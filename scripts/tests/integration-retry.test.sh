#!/usr/bin/env bash
# Self-test for the second attempt that the integration jobs of ci.yml give their own tests after an infrastructure
# flake. Runs the test step of both jobs as it stands in the workflow file, against a stub `dotnet` that prints the
# log of a test run; the classifier is the real one. Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# Overridable so a new case can be shown to FAIL against older copies of the file.
workflow="${CI_WORKFLOWS_DIR:-$root/.github/workflows}/ci.yml"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
# Attempt N ends as line N of $STUB_DIR/attempts says.
cat > "$work/bin/dotnet" <<'STUB'
#!/usr/bin/env bash
echo run >> "$STUB_DIR/runs"
case "$(sed -n "$(wc -l < "$STUB_DIR/runs" | tr -d ' ')p" "$STUB_DIR/attempts")" in
  green) printf 'Test run summary: Passed!\n  total: 2\n  failed: 0\n  succeeded: 2\n' ;;
  boot) printf "  failed AsyncResponse.IntegrationTests.Boot.Baz (12ms)\n  Xunit.Sdk.TestPipelineException: Class fixture type 'AsyncResponse.IntegrationTests.CloudBatchFixture' threw in InitializeAsync\nTest run summary: Failed!\n  total: 2\n  failed: 1\n"; exit 2 ;;
  assertion) printf '  failed AsyncResponse.IntegrationTests.Foo.Bar (3s)\n  Assert.True() Failure\nTest run summary: Failed!\n  total: 2\n  failed: 1\n'; exit 2 ;;
  *) echo "stub: an attempt nobody expected"; exit 64 ;;
esac
STUB
chmod +x "$work/bin/dotnet"

# block <job> <key>: the lines under `<key>:` of the job's test step, without their indentation
block() {
  awk -v job="  $1:" -v key="        $2:" '
    /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { in_job = ($0 == job); in_step = 0 }
    in_job && /^      - / { in_step = ($0 ~ /^      - name: Test \(integration/) }
    in_step && in_block && /^ ? ? ? ? ? ? ? ?[^ ]/ { in_block = 0 }
    in_step && in_block { sub(/^          /, ""); print }
    in_step && (index($0, key) == 1) { in_block = 1 }' "$workflow"
}

failures=0
# This log is itself classified when another step of build-and-test fails: a passing case prints its name only, and
# a failing one what it got with underscores for the spaces, which no signature matches.
problem() { echo "FAIL $case_name: $1; the step printed:"; sed 's/^/    /; s/ /_/g' "$dir/output"; failures=$((failures + 1)); }

# attempts <job> <minutes the step has been running for when the first attempt ends> <how each attempt ends>...
attempts() {
  local job="$1" minutes="$2"; shift 2
  case_name="$job: $minutes minutes, $*"
  dir="$work/$job-$minutes-$(echo "$*" | tr ' ' '-')"
  mkdir -p "$dir/scripts"
  printf '%s\n' "$@" > "$dir/attempts"
  : > "$dir/runs"
  ln -s "$root/scripts/ci-retryable-failure.sh" "$dir/scripts/ci-retryable-failure.sh"
  printf '#!/usr/bin/env bash\nwhile [ "$1" != "--" ]; do shift; done\nshift\nexec "$@"\n' > "$dir/scripts/coverage-collect.sh"
  chmod +x "$dir/scripts/coverage-collect.sh"
  {
    block "$job" env | sed -n 's/^\([A-Z_]*\): "\{0,1\}\([^"]*\)"\{0,1\}$/export \1="\2"/p'
    # bash counts on from the value that SECONDS is given.
    echo "SECONDS=$((minutes * 60))"
    block "$job" run
  } | sed 's/\${{ github\.workspace }}/./g; s/\${{ matrix\.batch }}/data/g' > "$dir/step.sh"
  code=0
  (cd "$dir" && env PATH="$work/bin:$PATH" STUB_DIR="$dir" bash -e step.sh) > "$dir/output" 2>&1 || code=$?
}
# ended <expected exit> <expected number of attempts>
ended() {
  local runs
  runs=$(wc -l < "$dir/runs" | tr -d ' ')
  if [ "$code $runs" = "$1 $2" ]; then echo "ok   $case_name"; else problem "expected exit $1 after $2 attempt(s), got exit $code after $runs"; fi
}
# verdict <expected exit of the classifier>: what auto-retry.yml makes of the job's log
verdict() {
  local got=0
  "$root/scripts/ci-retryable-failure.sh" "$dir/output" > /dev/null || got=$?
  if [ "$got" = "$1" ]; then echo "ok   $case_name, and then auto-retry.yml"; else problem "expected the classifier to end with $1, got $got"; fi
}

for job in integration-tests-aot integration-tests; do
  # The two jobs have limits of their own. A first attempt that takes a third of it leaves time for a second one.
  limit=$(block "$job" env | sed -n 's/^JOB_MINUTES: "\([0-9]*\)"$/\1/p')

  attempts "$job" 5 green
  ended 0 1

  attempts "$job" $((limit / 3)) boot green
  ended 0 2

  attempts "$job" 5 assertion green
  ended 1 1
  verdict 1

  attempts "$job" 5 boot assertion
  ended 2 2
  verdict 1

  # A second attempt that the time limit cuts off ends the job as "cancelled", and auto-retry.yml does not touch such
  # a job. One that ends as failed, on a log that shows the flake, it re-runs.
  attempts "$job" $((limit * 2 / 3)) boot green
  ended 1 1
  verdict 0
done

if [ "$failures" -ne 0 ]; then
  echo "$failures in-job retry self-test(s) failed"
  exit 1
fi
echo "all in-job retry self-tests passed"
