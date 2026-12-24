#!/usr/bin/env bash
# Sends the packed packages, and then their symbol packages, to nuget.org.
#
#   NUGET_API_KEY=<key> ./scripts/push-packages.sh <directory-with-packages>
#
# Repeated for the same commit it completes a release that failed half-way. For another commit under the same
# version it stops before the first push (scripts/check-published-versions.sh).
#
# - Abstractions and Core go first. Whoever restores a provider package the moment it appears has to find the
#   packages it pins, and a push that fails half-way leaves packages that can be installed.
# - Packages are pushed WITHOUT --skip-duplicate. nuget.org refuses a version from the moment it has it, but
#   shows it only after validating it, so the check before the push can miss one. When the feed refuses a
#   duplicate, this script waits until the package can be seen and compares its commit.
# - Symbol packages go in a loop of their own, all of them, in every run: with a package, NuGet sends the
#   symbols only when it has just pushed that package, so symbols that failed once would never be sent again.
#
# Environment:
#   NUGET_API_KEY               the key to push with (required)
#   PUSH_CONFLICT_WAIT_SECONDS  how long to wait for the feed to show a package it refuses (default: 1800)
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
directory="${1:?usage: push-packages.sh <directory-with-packages>}"
feed="https://api.nuget.org/v3/index.json"
conflict_wait="${PUSH_CONFLICT_WAIT_SECONDS:-1800}"

fail() {
  echo "::error::$1"
  exit 1
}

[ -n "${NUGET_API_KEY:-}" ] || fail "NUGET_API_KEY is empty. It belongs into the GitHub environment 'nuget', see docs/operations.md#releasing."
for package in "$directory"/*.nupkg; do
  [ -e "$package" ] || fail "There is no package in '$directory'."
  [ -e "${package%.nupkg}.snupkg" ] || fail "$(basename "$package") has no symbol package next to it."
done

states=$(bash "$here/check-published-versions.sh" "$directory") || exit 1

push() {
  local name output state
  name=$(basename "$1")
  echo "Pushing $name"
  if output=$(dotnet nuget push "$1" --no-symbols --api-key "$NUGET_API_KEY" --source "$feed" 2>&1); then
    printf '%s\n' "$output"
    return
  fi
  printf '%s\n' "$output"
  [[ "$output" == *"success: 409"* ]] || fail "The feed did not accept $name. Re-run this job when the cause is gone; it goes on where this run stopped."
  echo "The feed has this version of $name but did not show it. Waiting until it does, to see which commit it is from."
  state=$(FEED_WAIT_SECONDS="$conflict_wait" bash "$here/check-published-versions.sh" "$1") || exit 1
  [[ "$state" == "published "* ]] || fail "The feed refuses $name as a duplicate and does not show it after $conflict_wait seconds. Look at the package on nuget.org, then re-run this job."
  echo "$name is on the feed already, from this commit."
}

abstractions=()
core=()
others=()
while read -r state package; do
  case "$state $(basename "$package")" in
    published*) echo "$(basename "$package") is on the feed already, from this commit." ;;
    "missing AsyncResponse.Abstractions."*) abstractions+=("$package") ;;
    "missing AsyncResponse.Core."*) core+=("$package") ;;
    missing*) others+=("$package") ;;
  esac
done <<< "$states"
for package in ${abstractions[@]+"${abstractions[@]}"} ${core[@]+"${core[@]}"} ${others[@]+"${others[@]}"}; do
  push "$package"
done

# --skip-duplicate: the feed has these symbols already, or is still validating them.
for symbols in "$directory"/*.snupkg; do
  echo "Pushing $(basename "$symbols")"
  dotnet nuget push "$symbols" --api-key "$NUGET_API_KEY" --source "$feed" --skip-duplicate
done
