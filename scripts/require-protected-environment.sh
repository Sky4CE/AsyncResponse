#!/usr/bin/env bash
# Release gate: succeeds only when the GitHub environment that holds the NuGet key is protected.
#
#   GH_REPO=<owner/name> ./scripts/require-protected-environment.sh
#
# To a workflow an open environment looks like a protected one: a job that names one without reviewers starts at
# once, and one that does not exist is created on the spot, without any protection. So publish.yml asks for the
# settings, before anything else. They are listed in docs/operations.md#settings-the-release-relies-on.
#
#   it asks a reviewer, only selected tags may use it,
#   and administrators may not bypass that             → exit 0
#   one of these is missing, or the environment is     → exit 1, naming all that is missing
#   GitHub gives no usable answer                      → exit 1 (fail closed: unknown is not protected)
#
# Environment:
#   GH_REPO              owner/name of the repository (required)
#   GH_TOKEN             token for `gh` with actions: read (the workflow passes github.token)
#   RELEASE_ENVIRONMENT  name of the environment (default: nuget)
set -euo pipefail

repo="${GH_REPO:-}"
environment="${RELEASE_ENVIRONMENT:-nuget}"
hint="Make the settings in docs/operations.md#settings-the-release-relies-on, then re-run this job."

fail() {
  echo "::error::$1"
  exit 1
}

[[ "$repo" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || fail "GH_REPO '$repo' is not an owner/name pair."
[[ "$environment" =~ ^[A-Za-z0-9_.-]+$ ]] || fail "RELEASE_ENVIRONMENT '$environment' is not a plain name."

errors="$(mktemp)"
trap 'rm -f "$errors"' EXIT

if ! settings=$(gh api "repos/$repo/environments/$environment" 2> "$errors"); then
  if grep -q '(HTTP 404)' "$errors"; then
    fail "There is no GitHub environment '$environment'. GitHub would create it for the job that names it, without any protection. $hint"
  fi
  fail "Could not read the GitHub environment '$environment', and unknown is not protected: $(tr '\n' ' ' < "$errors")"
fi

# Which branches and tags may use it is a list of its own. There is one only when the environment is limited to
# selected ones. "Protected branches only" is no limit: while no branch is protected, GitHub lets all of them pass.
refs='{"branch_policies": []}'
if [ "$(jq -r '.deployment_branch_policy.custom_branch_policies == true' 2> /dev/null <<< "$settings")" = true ]; then
  if ! refs=$(gh api "repos/$repo/environments/$environment/deployment-branch-policies" 2> "$errors"); then
    fail "Could not read which branches and tags may use the GitHub environment '$environment', and unknown is not protected: $(tr '\n' ' ' < "$errors")"
  fi
fi

# With -n there is always exactly one verdict. An answer that is no JSON, or lacks one of the two lists, ends jq.
if ! missing=$(jq -nr --argjson settings "$settings" --argjson refs "$refs" '
      [ (if any($settings.protection_rules[]; .type == "required_reviewers" and (.reviewers | length) > 0) then empty else "it asks no reviewer" end),
        (if $settings.deployment_branch_policy.custom_branch_policies != true then "it is not limited to selected tags"
         elif any($refs.branch_policies[]; .type == "tag") then empty
         else "no tag may use it, so a release cannot" end),
        ($refs.branch_policies[] | select(.type != "tag") | "the branch rule \u0027\(.name)\u0027 lets more in than release tags"),
        (if $settings.can_admins_bypass == true then "administrators may bypass its rules" else empty end) ]
      | if length == 0 then "nothing" else join("; ") end' 2> "$errors"); then
  fail "Could not make sense of what GitHub says about the environment '$environment', and unknown is not protected: $(tr '\n' ' ' < "$errors")"
fi
[ "$missing" = nothing ] || fail "The GitHub environment '$environment' does not protect the release: $missing. $hint"

echo "The GitHub environment '$environment' asks a reviewer, and only tags may use it."
