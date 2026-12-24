#!/usr/bin/env bash
# Checks rules that the files in .github/workflows have to keep and that a review misses easily: which jobs may
# hold a token that can write, or the key to nuget.org, and what a release waits for. Reads the files as text,
# job by job, comments left out. Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# Overridable so a new rule can be shown to FAIL against older copies of the files.
workflows="${CI_WORKFLOWS_DIR:-$root/.github/workflows}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# $work/<workflow>/<job> holds the text of each job, $work/<workflow>/on-top what stands above the jobs.
for file in "$workflows"/*.yml; do
  target="$work/$(basename "$file" .yml)"
  mkdir -p "$target"
  : > "$target/on-top"
  awk -v target="$target" '
    BEGIN { part = "on-top" }
    /^[[:space:]]*#/ { next }
    /^jobs:/ { jobs = 1; next }
    jobs && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { part = $1; sub(/:$/, "", part) }
    { print > (target "/" part) }' "$file"
done

failures=0
# rule <name> <what breaks it, one per line; nothing = the rule holds>
rule() {
  if [ -z "$2" ]; then echo "ok   $1"; return; fi
  echo "FAIL $1:"
  printf '%s\n' "$2" | sed 's/^/    /'
  failures=$((failures + 1))
}
# jobs: the file of every job, one per line. named <file>: how a failure calls it.
jobs() { find "$work" -mindepth 2 -type f -not -name on-top | sort; }
named() { local job="${1#"$work"/}"; echo "${job%%/*}.yml, job ${job#*/}"; }
# can_write <job> [<scope>]: whether the job's token may write, by its own permissions or else the workflow's
can_write() {
  local from="$1"
  grep -q '^    permissions:' "$1" || from="$(dirname "$1")/on-top"
  grep -Eq "^ *${2:-[a-z-]+}: write" "$from"
}
runs_dotnet() { grep -Eq '(^|[[:space:]])dotnet [a-z]' "$1"; }

# Without the block the token has whatever the repository's settings give it.
rule "every-workflow-limits-its-token" "$(
  for file in "$work"/*/on-top; do
    grep -q '^permissions:' "$file" || echo "$(basename "$(dirname "$file")").yml has no permissions of its own above its jobs"
  done)"

# A build, a test and a tool run code from packages. Whoever controls one of those packages controls the job.
rule "no-foreign-code-next-to-a-token-that-can-change-the-repository" "$(
  jobs | while IFS= read -r job; do
    if can_write "$job" contents && runs_dotnet "$job"; then echo "$(named "$job") may write contents and runs dotnet: publish from a job of its own"; fi
  done)"

rule "no-stored-token-that-can-write-next-to-foreign-code" "$(
  jobs | while IFS= read -r job; do
    if can_write "$job" && runs_dotnet "$job" && grep -q 'uses: actions/checkout@' "$job" && ! grep -q 'persist-credentials: false' "$job"; then
      echo "$(named "$job") runs dotnet and leaves a token that can write in .git/config: add persist-credentials: false"
    fi
  done)"

# An artifact is made by the job that runs foreign code. Unpacked over the working copy it could bring git hooks,
# which then run next to the token.
rule "no-artifact-is-unpacked-over-the-working-copy" "$(
  jobs | while IFS= read -r job; do
    awk '
      /^      - / { if (download && !path) bad = 1; download = 0; path = 0 }
      /uses: actions\/download-artifact@/ { download = 1 }
      /^          path: [^.]/ { path = 1 }
      END { if (download && !path) bad = 1; exit !bad }' "$job" && echo "$(named "$job") downloads an artifact without a path of its own"
  done || true)"

# The environment is what makes GitHub ask somebody before the key is handed out.
rule "the-nuget-key-is-given-to-one-job-behind-the-environment" "$(
  holders=$(jobs | while IFS= read -r job; do if grep -q 'secrets\.NUGET_API_KEY' "$job"; then echo "$job"; fi; done)
  [ "$(grep -c . <<< "$holders")" -eq 1 ] || echo "expected one job with NUGET_API_KEY, found: ${holders:-none}"
  while IFS= read -r job; do
    [ -n "$job" ] || continue
    grep -q '^    environment: nuget$' "$job" || echo "$(named "$job") uses the key without 'environment: nuget'"
    if runs_dotnet "$job"; then echo "$(named "$job") runs dotnet next to the key: build, test and pack in another job"; fi
  done <<< "$holders")"

# publish.yml releases a commit when these two workflows are green for it. What runs elsewhere stops no release.
rule "a-release-waits-for-ci-and-for-codeql" "$(
  gates=$(cat "$work"/publish/* | grep -c 'scripts/require-ci-success\.sh' || true)
  [ "$gates" -eq 2 ] || echo "publish.yml calls scripts/require-ci-success.sh $gates time(s)"
  grep -q 'CI_WORKFLOW_FILE: codeql\.yml' "$work"/publish/* || echo "publish.yml does not ask for the CodeQL run")"

runs_on_every_push() { ! grep -E '^    if:' "$1" | grep -qv "^    if: github.event_name != 'schedule'$"; }

rule "ci-runs-the-stress-harness-on-every-push" "$(
  harness=$(grep -El 'AsyncResponse\.Benchmarks -- *(stress|$)' "$work"/ci/* || true)
  if [ -z "$harness" ]; then echo "no job of ci.yml runs the stress harness"
  elif ! runs_on_every_push "$harness"; then echo "$(named "$harness") does not run on every push"; fi)"

oldest=$(sed -n 's/^| \*\*Redis\*\* \([0-9.]*\)+.*/\1/p' "$root/docs/configuration.md")
rule "ci-tests-the-oldest-supported-redis-on-every-push" "$(
  [ -n "$oldest" ] || echo "docs/configuration.md no longer names the oldest supported Redis where this test looks for it"
  grep -Eq "^ +- \{.* image: library/redis, tag: \"$oldest\"" "$work/ci/redis-compat" || echo "the job redis-compat of ci.yml does not start Redis $oldest"
  runs_on_every_push "$work/ci/redis-compat" || echo "the job redis-compat of ci.yml does not run on every push")"

# The weekly legs on other server versions pick their tests by class name. missed_by <leg> <what every test of
# that server has in its source>: the classes that none of the leg's filters matches, by the names of their files
missed_by() {
  local filters file name filter
  filters=$(awk -v leg="$1" '/^ +- leg: / { mine = ($3 == leg) } mine' "$work/ci/other-versions" | grep -o -- '--filter-class "[^"]*"' | cut -d'"' -f2)
  if [ -z "$filters" ]; then echo "the job other-versions of ci.yml has no leg $1 that names classes"; return; fi
  grep -lE "$2" "$root"/tests/AsyncResponse.IntegrationTests/*Tests.cs | while IFS= read -r file; do
    name=$(basename "$file" .cs)
    while IFS= read -r filter; do
      # shellcheck disable=SC2053 # the filter is a pattern
      if [[ "$name" == $filter ]]; then continue 2; fi
    done <<< "$filters"
    echo "$name has $2, and no filter of the leg $1 matches it"
  done
}
rule "the-weekly-legs-find-every-test-of-their-server" "$(
  missed_by rabbitmq-4 '[Ff]ixture\.RabbitMq'
  missed_by mariadb-11 '[Ff]ixture\.MySql|MatrixStore\.MySql')"

# The legs on .NET 8 build the integration project without the tests that host the sample, which has no .NET 8 build.
rule "the-net8-legs-leave-out-every-test-that-hosts-the-sample" "$(
  left_out=$(grep -o '<Compile Remove="[^"]*"' "$root/tests/AsyncResponse.IntegrationTests/AsyncResponse.IntegrationTests.csproj")
  grep -l 'WebApplicationFactory' "$root"/tests/AsyncResponse.IntegrationTests/*.cs | while IFS= read -r file; do
    [[ "$left_out" == *"$(basename "$file")"* ]] || echo "$(basename "$file") uses WebApplicationFactory and is not in the project's list of files that other frameworks leave out"
  done)"

# A variable nobody reads leaves the leg on the default versions, and green.
rule "every-variable-the-weekly-legs-set-is-read" "$(
  grep -oE 'ASYNCRESPONSE_ITEST_[A-Z0-9_]+' "$work/ci/other-versions" | sort -u | while IFS= read -r variable; do
    grep -rqE "$variable|\"${variable%_*}\"" "$root/tests" --include='*.cs' --include='*.csproj' || echo "nothing under tests reads $variable"
  done)"

# On UTC, where all hosted runners are, a local time taken for UTC goes unnoticed.
rule "one-unit-leg-runs-outside-utc" "$(
  grep -Eq '^ +TZ: (America|Europe)/' "$work/ci/build-and-test" || echo "no step of build-and-test sets TZ")"

rule "ci-runs-every-script-test" "$(
  for test in "$root"/scripts/tests/*.test.sh; do
    grep -q "scripts/tests/$(basename "$test")" "$work/ci/build-and-test" || echo "ci.yml does not run scripts/tests/$(basename "$test")"
  done)"

if [ "$failures" -ne 0 ]; then
  echo "$failures workflow rule(s) broken"
  exit 1
fi
echo "all workflow rules hold"
