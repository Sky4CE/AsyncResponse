#!/usr/bin/env bash
# Asks nuget.org which of the packed packages it already has, and from which commit. Runs before the first push.
#
#   ./scripts/check-published-versions.sh <directory-with-nupkg-files | package.nupkg>...
#
# The packages of one version are compiled against each other's internals, so all of them have to come from
# one commit, and a published version can never be replaced. A release that failed half-way and is repeated
# from another commit would mix two, and nothing later could tell: the exact version pins and the check at
# application start compare version numbers only. The commit stands in every package's .nuspec
# (<repository commit="…">), so the feed itself can say where its copy came from.
#
# One line per package on stdout, which scripts/push-packages.sh reads:
#   published <file>   the feed has it, from the same commit: an earlier run of this release pushed it
#   missing <file>     the feed does not show it
# Exit 1, with the reason on stderr, when
#   the feed has a package of this version from another commit;
#   the feed gives no usable answer: an unreadable feed is not an empty one;
#   the packed packages do not all name one and the same commit.
# Exit 2 when there is nothing to check.
#
# Environment:
#   FEED_WAIT_SECONDS  how long to go on asking for packages the feed does not show (default: 0 = ask once).
#                      nuget.org shows a package only after validating it, minutes after the push.
#   FEED_POLL_SECONDS  pause between two rounds of questions (default: 30)
set -euo pipefail

feed="https://api.nuget.org/v3-flatcontainer"
wait_seconds="${FEED_WAIT_SECONDS:-0}"
poll_seconds="${FEED_POLL_SECONDS:-30}"
sha='^[0-9a-f]{40}([0-9a-f]{24})?$'

fail() {
  echo "::error::$1" >&2
  exit 1
}

[[ "$wait_seconds" =~ ^[0-9]+$ ]] || fail "FEED_WAIT_SECONDS '$wait_seconds' is not a whole number of seconds."
[[ "$poll_seconds" =~ ^[0-9]+$ ]] || fail "FEED_POLL_SECONDS '$poll_seconds' is not a whole number of seconds."

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

packages=()
for argument in "$@"; do
  if [ -d "$argument" ]; then
    while IFS= read -r package; do packages+=("$package"); done < <(find "$argument" -maxdepth 1 -name '*.nupkg' -not -name '*.symbols.nupkg' | sort)
  else
    packages+=("$argument")
  fi
done
if [ ${#packages[@]} -eq 0 ]; then
  echo "check-published-versions: no .nupkg files to check" >&2
  exit 2
fi

# The text of a simple element of a .nuspec, and the commit its <repository> element names.
element() { sed -n "s/.*<$1>\([^<]*\)<\/$1>.*/\1/p" "$2"; }
commit_of() { sed 's/>/>\'$'\n''/g' "$1" | sed -n '/<repository /s/.*[[:space:]]commit="\([^"]*\)".*/\1/p'; }

# What was packed: one line per package with its id, version (without build metadata, which the feed ignores)
# and file.
commit=""
packed=()
for package in "${packages[@]}"; do
  name=$(basename "$package")
  unzip -p "$package" '*.nuspec' > "$work/packed.nuspec" 2>/dev/null || true
  id=$(element id "$work/packed.nuspec")
  version=$(element version "$work/packed.nuspec")
  version="${version%%+*}"
  own=$(commit_of "$work/packed.nuspec")
  [[ "$id" =~ ^[A-Za-z0-9_.-]+$ && "$version" =~ ^[0-9A-Za-z.-]+$ ]] || fail "$name: its .nuspec names no usable id and version."
  [[ "$own" =~ $sha ]] || fail "$name: its .nuspec does not name the commit it was built from."
  commit="${commit:-$own}"
  [ "$own" = "$commit" ] || fail "$name was built from commit $own and other packages from $commit. One version has to come from one commit: pack all of them again."
  packed+=("$id $version $package")
done

# Sets `answer` to the commit the feed's copy was built from, or to "missing".
ask_feed() {
  local path status
  path=$(printf '%s/%s/%s.nuspec' "$1" "$2" "$1" | tr '[:upper:]' '[:lower:]')
  status=$(curl --silent --show-error --location --max-time 60 --retry 4 --retry-all-errors --output "$work/feed.nuspec" --write-out '%{http_code}' "$feed/$path") \
    || fail "Could not ask the feed whether it has $1 $2 ($feed/$path). Re-run this job once nuget.org answers."
  case "$status" in
    200)
      answer=$(commit_of "$work/feed.nuspec")
      [[ "$answer" =~ $sha ]] || fail "The feed has $1 $2 but does not say which commit it was built from ($feed/$path). Use a new version number." ;;
    404) answer="missing" ;;
    *) fail "The feed answered HTTP $status when asked whether it has $1 $2 ($feed/$path). Re-run this job once nuget.org answers." ;;
  esac
}

deadline=$((SECONDS + wait_seconds))
while :; do
  missing=()
  for entry in "${packed[@]}"; do
    read -r id version package <<< "$entry"
    ask_feed "$id" "$version"
    if [ "$answer" = "missing" ]; then
      missing+=("$entry")
    elif [ "$answer" = "$commit" ]; then
      echo "published $package"
    else
      fail "$id $version is on the feed already, built from commit $answer; these packages are built from $commit. Finish that release from its own commit, or release this one under a new version number."
    fi
  done
  if [ ${#missing[@]} -eq 0 ] || [ "$SECONDS" -ge "$deadline" ]; then break; fi
  echo "The feed does not show ${#missing[@]} package(s) yet; asking again for up to $((deadline - SECONDS)) more second(s)." >&2
  sleep "$poll_seconds"
  packed=("${missing[@]}")
done
for entry in ${missing[@]+"${missing[@]}"}; do
  read -r id version package <<< "$entry"
  echo "missing $package"
done
