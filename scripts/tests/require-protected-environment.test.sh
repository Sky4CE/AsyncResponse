#!/usr/bin/env bash
# Self-test for scripts/require-protected-environment.sh, the first gate of a release. A stub `gh` on PATH answers
# from fixture files, for the environment and for the list of branches and tags that may use it, and records every
# question; jq is the real one. Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older copy of the gate.
gate="${CI_ENVIRONMENT_GATE:-$here/../require-protected-environment.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
# A fixture "HTTP <status> <text>" is an error of the API, a missing one its 404. As the real gh does, the stub
# prints the body of an error like any other answer; only the exit code and stderr tell them apart.
cat > "$work/bin/gh" <<'STUB'
#!/usr/bin/env bash
if [ $# -ne 2 ] || [ "$1" != api ]; then echo "stub: unexpected call: gh $*" >&2; exit 64; fi
printf '%s\n' "$2" >> "$STUB_DIR/asked"
case "$2" in
  repos/o/r/environments/nuget) file="$STUB_DIR/environment" ;;
  repos/o/r/environments/nuget/deployment-branch-policies) file="$STUB_DIR/refs" ;;
  *) echo "stub: unexpected path: $2" >&2; exit 64 ;;
esac
status=404 text="Not Found"
if [ -e "$file" ]; then
  if ! grep -q '^HTTP ' "$file"; then cat "$file"; exit 0; fi
  read -r _ status text < "$file"
fi
printf '{"message":"%s","status":"%s"}' "$text" "$status"
echo "gh: $text (HTTP $status)" >&2
exit 1
STUB
chmod +x "$work/bin/gh"

failures=0
dir="" case_name=""
begin() { case_name="$1"; dir="$work/$1"; mkdir -p "$dir"; : > "$dir/asked"; }

# The shapes of GitHub's documentation, and of the environment `github-pages` that this repository has.
reviewers='{"id":1,"type":"required_reviewers","prevent_self_review":false,"reviewers":[{"type":"User","reviewer":{"login":"octocat"}}]}'
no_reviewers='{"id":1,"type":"required_reviewers","prevent_self_review":false,"reviewers":[]}'
timer='{"id":2,"type":"wait_timer","wait_timer":30}'
ref_rule='{"id":3,"type":"branch_policy"}'
selected='{"protected_branches":false,"custom_branch_policies":true}'
protected_branches='{"protected_branches":true,"custom_branch_policies":false}'
# environment <protection rules> <branch and tag policy> [<whether administrators may bypass, or nothing>]
environment() {
  local bypass="${3-false}"
  printf '{"id":7,"name":"nuget"%s,"protection_rules":[%s],"deployment_branch_policy":%s}' \
    "${bypass:+,\"can_admins_bypass\":$bypass}" "$1" "$2" > "$dir/environment"
}
# refs [<branch|tag>:<name pattern>...]: what may use the environment when only selected branches and tags may
refs() {
  local ref list=""
  for ref in "$@"; do list="${list:+$list,}{\"id\":9,\"name\":\"${ref#*:}\",\"type\":\"${ref%%:*}\"}"; done
  printf '{"total_count":%s,"branch_policies":[%s]}' "$#" "$list" > "$dir/refs"
}
# verdict <expected exit> <text the output must contain>...
verdict() {
  local expected_code="$1" output code=0 text missing=""; shift
  output=$(env PATH="$work/bin:$PATH" STUB_DIR="$dir" GH_REPO="${repo_override:-o/r}" GH_TOKEN=stub bash "$gate" 2>&1) || code=$?
  for text in "$@"; do [[ "$output" == *"$text"* ]] || missing="${missing:+$missing, }'$text'"; done
  if [ "$code" != "$expected_code" ] || [ -n "$missing" ]; then
    echo "FAIL $case_name: expected exit $expected_code${missing:+ and $missing}; got exit $code and:"
    printf '%s\n' "$output" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $case_name"
  fi
}
# asked <number of questions>
asked() {
  local count
  count=$(wc -l < "$dir/asked" | tr -d ' ')
  if [ "$count" != "$1" ]; then echo "FAIL $case_name: expected $1 question(s) to GitHub, saw $count"; failures=$((failures + 1)); fi
}

begin protected-as-the-docs-ask
environment "$timer,$reviewers,$ref_rule" "$selected"
refs tag:v\*
verdict 0 "The GitHub environment 'nuget' asks a reviewer, and only tags may use it."
asked 2

# GitHub creates it for the job that names it, without any protection.
begin the-environment-does-not-exist
verdict 1 "::error::There is no GitHub environment 'nuget'" "docs/operations.md#settings-the-release-relies-on"
asked 1

# What it looks like after GitHub has created it: a job that names it starts at once.
begin created-by-a-job-that-named-it
environment "" null true
verdict 1 "it asks no reviewer" "it is not limited to selected tags" "administrators may bypass its rules"

begin a-wait-timer-asks-nobody
environment "$timer,$ref_rule" "$selected"
refs tag:v\*
verdict 1 "it asks no reviewer"

begin a-reviewer-rule-without-a-reviewer
environment "$no_reviewers,$ref_rule" "$selected"
refs tag:v\*
verdict 1 "it asks no reviewer"

begin reviewers-but-any-ref
environment "$reviewers" null
verdict 1 "it is not limited to selected tags"

# While the repository has no protected branch, GitHub lets every branch pass this one.
begin protected-branches-only
environment "$reviewers,$ref_rule" "$protected_branches"
verdict 1 "it is not limited to selected tags"

begin a-branch-may-use-it-too
environment "$reviewers,$ref_rule" "$selected"
refs tag:v\* branch:main
verdict 1 "the branch rule 'main' lets more in than release tags"

begin no-tag-may-use-it
environment "$reviewers,$ref_rule" "$selected"
refs
verdict 1 "no tag may use it, so a release cannot"

begin administrators-may-bypass
environment "$reviewers,$ref_rule" "$selected" true
refs tag:v\*
verdict 1 "administrators may bypass its rules"

# GitHub's documentation does not list this member.
begin an-answer-that-is-silent-on-administrators
environment "$reviewers,$ref_rule" "$selected" ""
refs tag:v\*
verdict 0 "asks a reviewer"

# ---- Fail closed ----

begin github-refuses-to-say
echo "HTTP 403 Resource not accessible by integration" > "$dir/environment"
verdict 1 "::error::Could not read the GitHub environment 'nuget'" "Resource not accessible by integration (HTTP 403)"

begin github-is-out-of-order
echo "HTTP 503 Service Unavailable" > "$dir/environment"
verdict 1 "::error::Could not read the GitHub environment 'nuget'"

begin the-list-of-refs-cannot-be-read
environment "$reviewers,$ref_rule" "$selected"
echo "HTTP 502 Bad Gateway" > "$dir/refs"
verdict 1 "::error::Could not read which branches and tags may use the GitHub environment 'nuget'"

begin an-answer-that-is-no-json
echo "<html>Unicorn!</html>" > "$dir/environment"
verdict 1 "::error::Could not make sense of"

begin an-empty-answer
: > "$dir/environment"
verdict 1 "::error::Could not make sense of"

begin an-answer-about-something-else
echo '{"total_count":0,"environments":[]}' > "$dir/environment"
verdict 1 "::error::Could not make sense of"

begin a-list-of-refs-that-is-none
environment "$reviewers,$ref_rule" "$selected"
echo '{"message":"ok"}' > "$dir/refs"
verdict 1 "::error::Could not make sense of"

begin bad-repo
repo_override="o/r?x=1"
verdict 1 "::error::GH_REPO 'o/r?x=1' is not an owner/name pair."
asked 0
unset repo_override

if [ "$failures" -ne 0 ]; then
  echo "$failures environment self-test(s) failed"
  exit 1
fi
echo "all environment self-tests passed"
