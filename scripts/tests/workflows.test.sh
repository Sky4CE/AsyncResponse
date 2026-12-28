#!/usr/bin/env bash
# Checks rules that the files in .github/workflows have to keep and that a review misses easily: which jobs may
# hold a token that can write, or the key to nuget.org, what a release waits for, and what has to happen after one.
# Reads the files as text, job by job, comments left out: what somebody has commented out does not count as there.
# Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# Overridable so a new rule can be shown to FAIL against older copies of the files.
workflows="${CI_WORKFLOWS_DIR:-$root/.github/workflows}"
work="$(mktemp -d)"
sample="$(mktemp -d)"
trap 'rm -rf "$work" "$sample"' EXIT

# take_apart <workflow file> <folder>: <folder>/<job> gets the text of each job, <folder>/on-top what stands above them
take_apart() {
  mkdir -p "$2"
  : > "$2/on-top"
  awk -v target="$2" '
    BEGIN { part = "on-top"; apostrophe = sprintf("%c", 39) }
    # A line without its comment. A # in quotes begins none, nor does one without a blank in front of it.
    function code(line,   i, sign, quote) {
      for (i = 1; i <= length(line); i++) {
        sign = substr(line, i, 1)
        if (sign == "\\" && quote != apostrophe) i++
        else if (quote != "") { if (sign == quote) quote = "" }
        else if (sign == "\"" || sign == apostrophe) quote = sign
        else if (sign == "#" && (i == 1 || substr(line, i - 1, 1) ~ /[[:space:]]/)) line = substr(line, 1, i - 1)
      }
      sub(/[[:space:]]+$/, "", line)
      return line
    }
    { line = code($0) }
    line == "" { next }
    line ~ /^jobs:/ { jobs = 1; next }
    jobs && line ~ /^  [A-Za-z0-9_-]+:$/ { part = substr(line, 3, length(line) - 3) }
    { print line > (target "/" part) }' "$1"
}
# $work/<workflow>/<job>
for file in "$workflows"/*.yml; do take_apart "$file" "$work/$(basename "$file" .yml)"; done

# xml <file>: a project or props file without its comments, which can span lines: all lines become one, which is cut
# behind each comment.
xml() { tr '\n' ' ' < "$1" | sed 's/-->/&\'$'\n''/g' | sed 's/<!--.*-->$//'; }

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
# minutes_of <job>: its time limit; nothing when it has none, or one that is no plain number
minutes_of() { sed -n 's/^    timeout-minutes: \([0-9][0-9]*\)$/\1/p' "$1"; }

# Most rules ask whether a text is there, so they depend on this one.
rule "what-is-commented-out-does-not-count" "$(
  cat > "$sample/workflow.yml" <<'YAML'
on: push # not on a schedule
jobs:
  build: # the first job
    steps:
      # - run: bash scripts/one.sh
      - run: true # bash scripts/two.sh
      - run: echo "it's # no comment" 'nor is " # this' \" # but this
      - run: echo "${#list[@]}" docs/page.md#anchor
YAML
  cat > "$sample/expected" <<'YAML'
  build:
    steps:
      - run: true
      - run: echo "it's # no comment" 'nor is " # this' \"
      - run: echo "${#list[@]}" docs/page.md#anchor
YAML
  take_apart "$sample/workflow.yml" "$sample/parts"
  diff "$sample/expected" "$sample/parts/build" || echo "that is how it reads a workflow"
  printf '%s\n' '<a /><!-- <b /> --><c />' '<!-- once more:' '  <b />' '-->' '<d' '  e="f" />' > "$sample/project"
  read_as=$(xml "$sample/project" | tr -d ' \n')
  [ "$read_as" = '<a/><c/><de="f"/>' ] || echo "of a project file it reads $read_as")"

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

# A gate that gets lost in an edit stops nothing, and nobody misses it. And publish.yml runs only for a release, so a
# permission that a gate lacks would show first on that day.
rule "a-release-asks-every-gate" "$(
  build="$work/publish/build"
  for gate in require-protected-environment require-no-serious-alerts require-no-serious-advisories; do
    grep -q "scripts/$gate\.sh" "$build" || echo "publish.yml, job build does not run scripts/$gate.sh"
  done
  for permission in actions security-events; do
    grep -q "^      $permission: read$" "$build" || echo "publish.yml, job build lacks the permission $permission: read"
  done
  first=$(grep -Eo -m 1 'scripts/[a-z-]+\.sh' "$build" || true)
  [ "$first" = scripts/require-protected-environment.sh ] || echo "publish.yml, job build runs ${first:-nothing} first: settings that are missing should not take an hour to show"
  grep -Eq '^ +(- )?(if|continue-on-error):' "$build" && echo "publish.yml, job build has a step that can be skipped, or can fail without stopping the release (if, continue-on-error)"
  awk '/CI_WORKFLOW_FILE: codeql\.yml/ { scanned = 1 } /require-no-serious-alerts\.sh/ && !scanned { early = 1 } END { exit !early }' "$build" \
    && echo "publish.yml, job build asks for alerts before the commit's CodeQL run has ended"
  grep -q '^    needs: build$' "$work/publish/publish" || echo "publish.yml, job publish does not wait for the job build")"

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
  left_out=$(xml "$root/tests/AsyncResponse.IntegrationTests/AsyncResponse.IntegrationTests.csproj" | grep -o '<Compile Remove="[^"]*"')
  grep -l 'WebApplicationFactory' "$root"/tests/AsyncResponse.IntegrationTests/*.cs | while IFS= read -r file; do
    [[ "$left_out" == *"$(basename "$file")"* ]] || echo "$(basename "$file") uses WebApplicationFactory and is not in the project's list of files that other frameworks leave out"
  done)"

# A variable nobody reads leaves the leg on the default versions, and green. The comments that explain it do not read it.
rule "every-variable-the-weekly-legs-set-is-read" "$(
  grep -rl 'ASYNCRESPONSE_ITEST_' "$root/tests" --include='*.cs' --include='*.csproj' | while IFS= read -r file; do
    if [[ "$file" == *.csproj ]]; then xml "$file"; else grep -v '^ *//' "$file"; fi
  done > "$sample/readers"
  grep -oE 'ASYNCRESPONSE_ITEST_[A-Z0-9_]+' "$work/ci/other-versions" | sort -u | while IFS= read -r variable; do
    grep -qE "$variable|\"${variable%_*}\"" "$sample/readers" || echo "nothing under tests reads $variable"
  done)"

# A job that its time limit ends counts as cancelled, and auto-retry.yml re-runs no such job. So the test step does not
# begin a second attempt that cannot end in time (integration-retry.test.sh tries that), for which it has to know the limit.
rule "a-job-that-repeats-its-tests-knows-its-time-limit" "$(
  jobs | while IFS= read -r job; do
    grep -q 'run_integration_tests 2' "$job" || continue
    minutes=$(minutes_of "$job")
    if [ -z "$minutes" ]; then echo "$(named "$job") has no plain timeout-minutes"
    elif ! grep -q "^          JOB_MINUTES: \"$minutes\"$" "$job"; then echo "$(named "$job") has $minutes minutes and does not tell its test step (JOB_MINUTES)"; fi
  done)"

# no_less <job> <job>: the first one must not have less time than the second
no_less() {
  local own other
  own=$(minutes_of "$work/ci/$1") other=$(minutes_of "$work/ci/$2")
  [ "${own:-0}" -ge "${other:-1000}" ] || echo "the job $1 of ci.yml has ${own:-no} minutes, and $2 has ${other:-no plain number of them}"
}
# The same suite, on runners that are slower than the Linux ones.
rule "the-unit-suite-has-no-less-time-on-other-systems" "$(no_less unit-tests-cross-platform build-and-test)"

# README.md promises these systems and both kinds of processor, and GitHub's labels come and go.
rule "the-unit-suite-runs-on-windows-on-macos-and-on-arm" "$(
  machines=$(sed -n 's/^        os: //p' "$work/ci/unit-tests-cross-platform")
  for part in windows- macos- -arm; do
    [[ "$machines" == *"$part"* ]] || echo "ci.yml, job unit-tests-cross-platform has no machine with '$part' in its name, only ${machines:-none}"
  done)"

# On UTC, where all hosted runners are, a local time taken for UTC goes unnoticed.
rule "one-unit-leg-runs-outside-utc" "$(
  grep -Eq '^ +TZ: (America|Europe)/' "$work/ci/build-and-test" || echo "no step of build-and-test sets TZ")"

# The chart action reads nothing but the mean time from BenchmarkDotNet's own report.
rule "the-dashboard-shows-what-the-micro-benchmarks-allocate" "$(
  grep -q 'scripts/merge-benchmark-reports\.sh' "$work/benchmarks/benchmark" || echo "benchmarks.yml, job benchmark does not run scripts/merge-benchmark-reports.sh"
  grep -q 'output-file-path: results/benchmark-allocations\.json$' "$work/benchmarks/publish" || echo "benchmarks.yml, job publish draws no chart from benchmark-allocations.json")"

# Only a push to main runs a publishing job, so a file that nobody hands over shows first there.
rule "every-chart-gets-its-file" "$(
  jobs | while IFS= read -r job; do
    { grep -o 'output-file-path: results/.*' "$job" || true; } | cut -d/ -f2 | while IFS= read -r file; do
      grep -hEq "^ +$file$" "$(dirname "$job")"/* || echo "$(named "$job") draws a chart from $file, which no job of that workflow uploads"
    done
  done)"

# missing_baseline <src/Directory.Build.props> <commit under test> <tags, as `git show-ref --tags -d` prints them>
# Names the last stable release when packing compares the public API with none, or with an older one. Two kinds of tag do
# not count. The one on the commit under test: that release is on its way, and not on nuget.org yet. And one whose
# release was given up, for which the props file says so: there is nothing to compare with.
missing_baseline() {
  local commit tag here=" " released="" given_up newest baseline
  while read -r commit tag; do
    # "v1.2.3^{}" is the commit that the annotated tag v1.2.3 names.
    tag="${tag#refs/tags/}" tag="${tag%^*}"
    if [ "$commit" = "$2" ]; then here+="$tag "; fi
  done <<< "$3"
  given_up=" $(sed -n 's/.*Not released: \(v[0-9]*\.[0-9]*\.[0-9]*\).*/\1/p' "$1" | tr '\n' ' ')"
  while read -r commit tag; do
    tag="${tag#refs/tags/}"
    [[ "$tag" =~ ^v([0-9]+\.[0-9]+\.[0-9]+)([+][0-9A-Za-z.-]+)?$ ]] || continue
    if [[ "$here" != *" $tag "* && "$given_up" != *" v${BASH_REMATCH[1]} "* ]]; then released+="${BASH_REMATCH[1]}"$'\n'; fi
  done <<< "$3"
  newest=$(newest_of <<< "$released")
  [ -n "$newest" ] || return 0
  baseline=$(xml "$1" | sed -n 's/.*<PackageValidationBaselineVersion>\([0-9.]*\)<.*/\1/p' | tail -1)
  if [ -z "$baseline" ] || [ "$(printf '%s\n' "$baseline" "$newest" | newest_of)" != "$baseline" ]; then
    echo "v$newest is released, and PackageValidationBaselineVersion in src/Directory.Build.props is ${baseline:-not set}: see docs/operations.md#after-a-release"
  fi
}
newest_of() { sort -t. -k1,1n -k2,2n -k3,3n | tail -1; }

rule "packing-compares-the-public-api-with-the-last-release" "$(
  # A checkout of depth 1 brings no tags by itself, and without them this rule would always hold.
  grep -q '^          fetch-tags: true$' "$work/ci/build-and-test" || echo "ci.yml, job build-and-test checks out without fetch-tags: true, so this test sees no release"
  if commit=$(git -C "$root" rev-parse HEAD 2>&1); then missing_baseline "$root/src/Directory.Build.props" "$commit" "$(git -C "$root" show-ref --tags -d || true)"
  else echo "cannot read the tags of $root: $commit"; fi)"

# That rule does nothing before the first release, so it is tried here with releases that do not exist.
rule "that-comparison-notices-a-release" "$(
  # tried <version it has to ask for, or "nothing"> <what the props file says> [<commit>=<tag>...]
  tried() {
    local expected="$1" said tag tags=""
    printf '<Project>\n  <PropertyGroup>\n    <Version>0.1.0</Version>\n    %s\n  </PropertyGroup>\n</Project>\n' "$2" > "$work/props"
    for tag in "${@:3}"; do tags+="${tag%%=*} refs/tags/${tag#*=}"$'\n'; done
    said=$(missing_baseline "$work/props" head "$tags")
    if [ "${said:-nothing}" != nothing ]; then said="${said%% is released*}"; fi
    [ "${said:-nothing}" = "$expected" ] || echo "expected it to ask for $expected, and it asked for ${said:-nothing}, with '$2' and the tags ${*:3}"
  }
  baseline() { echo "<PackageValidationBaselineVersion>$1</PackageValidationBaselineVersion>"; }
  tried nothing ""
  tried v0.1.0 "" old=v0.1.0
  tried v0.1.0 "" object=v0.1.0 "old=v0.1.0^{}"
  tried v0.1.0 "" old=v0.1.0+build.7
  tried nothing "$(baseline 0.1.0)" old=v0.1.0
  tried v0.2.0 "$(baseline 0.1.0)" old=v0.1.0 newer=v0.2.0
  # Of two values the last one counts, as for MSBuild.
  tried nothing "$(baseline 0.1.0) <!-- and then --> $(baseline 0.2.0)" old=v0.1.0 newer=v0.2.0
  tried v0.10.0 "$(baseline 0.9.0)" newer=v0.10.0 old=v0.9.0
  tried v0.1.0 "<!-- $(baseline 0.1.0) -->" old=v0.1.0
  tried v0.1.0 "$(printf '<!-- not yet:\n    %s\n    -->' "$(baseline 0.1.0)")" old=v0.1.0
  # A clone that has not fetched the newest tag yet.
  tried nothing "$(baseline 0.2.0)" old=v0.1.0
  # A preview promises no compatibility.
  tried nothing "" old=v0.1.0-preview.1 other=nightly another=v1
  # The commit under test is the release: tagged while its CI run was still going on, or run again later.
  tried nothing "" head=v0.1.0
  tried nothing "" object=v0.1.0 "head=v0.1.0^{}"
  tried v0.1.0 "" old=v0.1.0 head=v0.2.0
  # The release of v0.2.0 failed for good; v0.2.1 is to follow, and its commit needs a green CI run.
  tried nothing "$(baseline 0.1.0) <!-- Not released: v0.2.0 -->" old=v0.1.0 newer=v0.2.0
  tried v0.2.1 "$(baseline 0.1.0) <!-- Not released: v0.2.0 -->" old=v0.1.0 newer=v0.2.0 newest=v0.2.1
  tried v0.2.1 "$(baseline 0.1.0) <!-- Not released: v0.2.10 -->" old=v0.2.1)"

rule "ci-runs-every-script-test" "$(
  for test in "$root"/scripts/tests/*.test.sh; do
    grep -q "scripts/tests/$(basename "$test")" "$work/ci/build-and-test" || echo "ci.yml does not run scripts/tests/$(basename "$test")"
  done)"

if [ "$failures" -ne 0 ]; then
  echo "$failures workflow rule(s) broken"
  exit 1
fi
echo "all workflow rules hold"
