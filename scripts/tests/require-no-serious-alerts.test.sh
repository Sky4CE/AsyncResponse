#!/usr/bin/env bash
# Self-test for scripts/require-no-serious-alerts.sh, the release gate that asks what code scanning has found. A stub
# `gh` on PATH prints one fixture file and records the question; jq is the real one. Runs in the build-and-test CI
# job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older copy of the gate.
gate="${CI_ALERTS_GATE:-$here/../require-no-serious-alerts.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
cat > "$work/bin/gh" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_DIR/asked"
cat "$STUB_DIR/answer"
[ ! -e "$STUB_DIR/error" ] || { cat "$STUB_DIR/error" >&2; exit 1; }
STUB
chmod +x "$work/bin/gh"

# alert <number> <security severity|null> <severity|null>
alert() {
  jq -nc --argjson number "$1" --arg security "$2" --arg severity "$3" '
    def known: if . == "null" then null else . end;
    {number: $number, state: "open", html_url: "https://github.com/o/r/security/code-scanning/\($number)",
     rule: {id: "cs/path-injection", description: "Uncontrolled data used in path expression", severity: ($severity | known), security_severity_level: ($security | known)},
     most_recent_instance: {ref: "refs/heads/main", location: {path: "src/Secret/Place.cs", start_line: 42}}}'
}
list() { local IFS=,; printf '[%s]' "$*"; }

failures=0
# expect <name> <exit> <text the output must contain> <answer> [<what gh says on stderr when the call fails>]
expect() {
  local name="$1" expected_code="$2" text="$3" output code=0
  dir="$work/$name"
  mkdir -p "$dir"
  printf '%s' "$4" > "$dir/answer"
  [ -z "${5:-}" ] || printf '%s\n' "$5" > "$dir/error"
  output=$(env PATH="$work/bin:$PATH" STUB_DIR="$dir" GH_REPO="${repo_override:-o/r}" GH_TOKEN=stub bash "$gate" 2>&1) || code=$?
  # The log of a release is public, and what the alerts say is not.
  if [ "$code" != "$expected_code" ] || [[ "$output" != *"$text"* ]] || [[ "$output" == *Secret* ]] || [[ "$output" == *"path expression"* ]]; then
    echo "FAIL $name: expected exit $expected_code and '$text', and nothing of what an alert says; got exit $code and:"
    printf '%s\n' "$output" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $name"
  fi
}

expect nothing-open 0 "Code scanning has no open serious alert on main (0 open in all)." "[]"
if [ "$(cat "$dir/asked")" != "api --paginate repos/o/r/code-scanning/alerts?ref=refs/heads/main&state=open&per_page=100" ]; then
  echo "FAIL the-question: gh was called with '$(cat "$dir/asked")'"; failures=$((failures + 1))
else
  echo "ok   the-question"
fi

expect a-high-alert 1 "high: https://github.com/o/r/security/code-scanning/12" "$(list "$(alert 12 high error)")"
expect a-critical-alert 1 "::error::Code scanning has 1 open serious alert(s) on main" "$(list "$(alert 13 critical error)")"
expect minor-alerts-only 0 "(4 open in all)" "$(list "$(alert 1 medium warning)" "$(alert 2 low note)" "$(alert 3 null warning)" "$(alert 4 null note)")"
expect a-high-alert-among-minor-ones 1 "::error::Code scanning has 1 open serious alert(s)" \
  "$(list "$(alert 1 medium error)" "$(alert 2 high warning)" "$(alert 3 low note)")"
# A rule without a security severity: GitHub's own check on a pull request fails for an error as well.
expect an-error-without-a-security-severity 1 "error: https://github.com/o/r/security/code-scanning/5" "$(list "$(alert 5 null error)")"
# gh prints one list per page, or one list of all pages, depending on its version.
expect a-high-alert-on-the-second-page 1 "code-scanning/102" "$(list "$(alert 1 low note)")$(list "$(alert 102 high error)")"

# ---- Fail closed ----

expect an-alert-that-names-no-severity 1 "unknown: https://github.com/o/r/security/code-scanning/6" "$(list "$(alert 6 null null)")"
expect an-alert-of-a-new-severity 1 "severe: https://github.com/o/r/security/code-scanning/7" "$(list "$(alert 7 severe warning)")"
expect no-permission 1 "::error::Could not read the code scanning alerts of main" \
  '{"message":"Resource not accessible by integration","status":"403"}' "gh: Resource not accessible by integration (HTTP 403)"
expect no-analysis-at-all 1 "::error::Could not read the code scanning alerts of main" \
  '{"message":"no analysis found","status":"404"}' "gh: no analysis found (HTTP 404)"
expect the-second-page-fails 1 "::error::Could not read the code scanning alerts of main" "[]" "gh: Bad Gateway (HTTP 502)"
expect an-answer-that-is-no-json 1 "::error::Could not make sense of the code scanning alerts of main" "<html>Unicorn!</html>"
expect an-empty-answer 1 "::error::Could not make sense of the code scanning alerts of main" ""
expect an-answer-that-is-no-list 1 "::error::Could not make sense of the code scanning alerts of main" '{"message":"ok"}'
expect a-list-of-something-else 1 "::error::Could not make sense of the code scanning alerts of main" '["high"]'

repo_override="o/r?x=1"
expect bad-repo 1 "::error::GH_REPO 'o/r?x=1' is not an owner/name pair." "[]"
if [ -e "$dir/asked" ]; then echo "FAIL bad-repo-no-call: gh was called"; failures=$((failures + 1)); fi
unset repo_override

if [ "$failures" -ne 0 ]; then
  echo "$failures code-scanning self-test(s) failed"
  exit 1
fi
echo "all code-scanning self-tests passed"
