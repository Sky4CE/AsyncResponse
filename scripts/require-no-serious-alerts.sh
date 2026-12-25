#!/usr/bin/env bash
# Release gate: succeeds only when code scanning has no open serious alert on main.
#
#   GH_REPO=<owner/name> ./scripts/require-no-serious-alerts.sh
#
# A green CodeQL run says that the scan ran, not that it found nothing: what it finds becomes an alert of the
# repository, and the run ends green all the same. publish.yml asks here after scripts/require-ci-success.sh has seen
# the commit's CodeQL run end, so what that run found is among the alerts. They are those of main as it is now: a
# finding that main has fixed since an older commit was tagged is not among them.
#
#   no open alert, or minor ones only (medium, low, warning, note)  → exit 0
#   one that is critical, high, an error, or of unknown severity    → exit 1, with a link to each
#   the alerts cannot be read                                       → exit 1 (fail closed)
#
# It prints links and nothing else: the log of a release is public, and what the alerts say is not.
#
# Environment:
#   GH_REPO   owner/name of the repository (required)
#   GH_TOKEN  token for `gh` with security-events: read (the workflow passes github.token)
set -euo pipefail

repo="${GH_REPO:-}"

fail() {
  echo "::error::$1"
  exit 1
}

[[ "$repo" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || fail "GH_REPO '$repo' is not an owner/name pair."

errors="$(mktemp)"
trap 'rm -f "$errors"' EXIT

if ! alerts=$(gh api --paginate "repos/$repo/code-scanning/alerts?ref=refs/heads/main&state=open&per_page=100" 2> "$errors"); then
  fail "Could not read the code scanning alerts of main, and a release needs to know them: $(tr '\n' ' ' < "$errors")"
fi
# The first line is the number of open alerts, every other one a serious alert. gh prints one list per page or one
# list of all pages, depending on its version; no list at all is no answer.
if ! report=$(jq -rs '
      if length == 0 or any(.[]; type != "array") then error("not a list of alerts") else add end
      | length, (.[] | (.rule.security_severity_level // .rule.severity // "unknown") as $severity
                     | select($severity | IN("medium", "low", "warning", "note", "none") | not) | "\($severity): \(.html_url)")' <<< "$alerts" 2> "$errors"); then
  fail "Could not make sense of the code scanning alerts of main, and a release needs to know them: $(tr '\n' ' ' < "$errors")"
fi

open="${report%%$'\n'*}"
if [ "$report" = "$open" ]; then
  echo "Code scanning has no open serious alert on main ($open open in all)."
  exit 0
fi
serious="${report#*$'\n'}"
printf '%s\n' "$serious"
fail "Code scanning has $(grep -c '' <<< "$serious") open serious alert(s) on main, listed above. Release a commit that fixes them. If one does not concern the packages, dismiss it on GitHub with the reason and re-run this job."
