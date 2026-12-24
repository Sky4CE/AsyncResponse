#!/usr/bin/env bash
# Self-test for scripts/push-packages.sh, which sends the packages of a release to nuget.org. Stub `dotnet`,
# `curl` and `unzip` on PATH stand for the push command, the feed and the packages; the check of the published
# versions (scripts/check-published-versions.sh) is the real one. Runs in the build-and-test CI job; no .NET,
# no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older way to push.
push="${CI_PUSH_SCRIPT:-$here/../push-packages.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
# The feed by its rules. A version it has answers 409 from the moment of the push. It shows a package only some
# time later ($FEED/unseen: how many more requests for packages it has are answered with 404).
# NuGet by its rules: the symbols go along with a package that was really pushed, unless --no-symbols, or alone.
cat > "$work/bin/dotnet" <<'STUB'
#!/usr/bin/env bash
[ "${1:-} ${2:-}" = "nuget push" ] || { echo "stub: unexpected call: dotnet $*" >&2; exit 64; }
pattern="$3"; shift 3
skip="" symbols_too=yes
while [ $# -gt 0 ]; do
  case "$1" in
    --skip-duplicate) skip=yes ;;
    --no-symbols) symbols_too="" ;;
    --source | --api-key) shift ;;
    *) echo "stub: unexpected option: $1" >&2; exit 64 ;;
  esac
  shift
done
# send <file>: 0 = accepted, 1 = refused, 2 = skipped as a duplicate
send() {
  local name status="" refusal="Forbidden"
  name=$(basename "$1")
  echo "$name" >> "$FEED/attempts"
  # REFUSE="<file name> <status>": what the feed answers for that file in this run.
  [ "$name" != "${REFUSE%% *}" ] || status="${REFUSE##* }"
  if [ -z "$status" ] && [ -e "$FEED/$name" ]; then
    if [ -n "$skip" ]; then echo "warn : $name already exists at feed"; return 2; fi
    status=409 refusal="A package with this ID and version already exists and cannot be modified."
  fi
  if [ -n "$status" ]; then
    echo "error: Response status code does not indicate success: $status ($refusal)." >&2
    return 1
  fi
  cp "$1" "$FEED/$name"
  mkdir -p "$FEED/lower-case"
  cp "$1" "$FEED/lower-case/$(tr '[:upper:]' '[:lower:]' <<< "$name")"
  echo "Your package was pushed."
}
for file in $pattern; do
  code=0
  send "$file" || code=$?
  [ "$code" -ne 1 ] || exit 1
  if [ "$code" -eq 0 ] && [ -n "$symbols_too" ] && [[ "$file" == *.nupkg ]]; then send "${file%.nupkg}.snupkg" || [ $? -eq 2 ] || exit 1; fi
done
STUB
# curl … --output <file> --write-out '%{http_code}' https://…/<id>/<version>/<id>.nuspec
cat > "$work/bin/curl" <<'STUB'
#!/usr/bin/env bash
output=/dev/null url="${!#}"
while [ $# -gt 0 ]; do [ "$1" != --output ] || output="$2"; shift; done
if [ -n "${FEED_DOWN:-}" ]; then echo "curl: (6) Could not resolve host: api.nuget.org" >&2; printf 000; exit 6; fi
IFS=/ read -r id version _ <<< "${url#https://api.nuget.org/v3-flatcontainer/}"
package="$FEED/lower-case/$id.$version.nupkg"
[ -e "$package" ] || { printf 404; exit 0; }
unseen=0
[ ! -e "$FEED/unseen" ] || read -r unseen < "$FEED/unseen"
if [ "$unseen" -gt 0 ]; then echo $((unseen - 1)) > "$FEED/unseen"; printf 404; exit 0; fi
cp "$package" "$output"
printf 200
STUB
cat > "$work/bin/unzip" <<'STUB'
#!/usr/bin/env bash
# unzip -p <package> '*.nuspec': a "package" here is just its .nuspec
[ "$1" = "-p" ] && [ -s "$2" ] || exit 11
cat "$2"
STUB
chmod +x "$work/bin/dotnet" "$work/bin/curl" "$work/bin/unzip"

commit_a="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
commit_b="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
ids="AsyncResponse.Abstractions AsyncResponse.Channels.Redis AsyncResponse.Core AsyncResponse.Testing AsyncResponse.Transports.Redis"

failures=0
dir="" case_name="" code=0 output=""
begin() { case_name="$1"; dir="$work/$1"; mkdir -p "$dir/feed"; }
# release <commit> [NAME=value...]: packs the five packages from that commit and runs the push once.
# BEFORE=<command> runs in between, REFUSE and FEED_DOWN tell the stubs what goes wrong.
release() {
  local commit="$1" id; shift
  rm -rf "$dir/artifacts"
  mkdir -p "$dir/artifacts"
  for id in $ids; do
    printf '<?xml version="1.0" encoding="utf-8"?>\n<package>\n  <metadata>\n    <id>%s</id>\n    <version>0.2.0</version>\n    <repository type="git" url="https://github.com/o/r" branch="refs/tags/v0.2.0" commit="%s" />\n  </metadata>\n</package>\n' \
      "$id" "$commit" > "$dir/artifacts/$id.0.2.0.nupkg"
    cp "$dir/artifacts/$id.0.2.0.nupkg" "$dir/artifacts/$id.0.2.0.snupkg"
  done
  rm -f "$dir/feed/attempts"
  code=0
  output=$(cd "$dir" && env PATH="$work/bin:$PATH" FEED="$dir/feed" NUGET_API_KEY=stub-key FEED_POLL_SECONDS=0 "$@" \
    bash -c 'eval "${BEFORE:-:}"; exec bash -e "$1" ./artifacts' - "$push" 2>&1) || code=$?
}
# report <problem, or nothing> [<what was looked at>]
report() {
  if [ -z "$1" ]; then echo "ok   $case_name${2:+: $2}"; return; fi
  echo "FAIL $case_name${2:+, $2}: $1; exit $code and:"
  printf '%s\n' "$output" | sed 's/^/    /'
  failures=$((failures + 1))
}
# ended <expected exit> <text the output must contain> [<which run>]
ended() {
  if [ "$code" != "$1" ]; then report "expected exit $1" "${3:-}"
  elif [[ "$output" != *"$2"* ]]; then report "expected the output to say '$2'" "${3:-}"
  else report "" "${3:-}"; fi
}
# feed_holds <packages> <symbol packages> <commit they all come from>
feed_holds() {
  local file packages=0 symbols=0 foreign=0
  for file in "$dir/feed"/*nupkg; do
    [ -e "$file" ] || continue
    case "$file" in *.snupkg) symbols=$((symbols + 1)) ;; *) packages=$((packages + 1)) ;; esac
    grep -q "$3" "$file" || foreign=$((foreign + 1))
  done
  if [ "$packages $symbols $foreign" = "$1 $2 0" ]; then report "" "the feed holds $1 packages and $2 symbol packages of one commit"
  else report "expected $1 packages and $2 symbol packages of one commit, found $packages and $symbols, $foreign of them of another" "the feed"; fi
}
# sent <expected file names, in this order>: what this run tried to push. "nothing" = no attempt at all.
sent() {
  local tried="nothing"
  [ ! -e "$dir/feed/attempts" ] || tried=$(tr '\n' ' ' < "$dir/feed/attempts" | sed 's/ $//')
  if [ "$tried" = "$*" ]; then report "" "what it pushed"; else report "expected it to try $*, not $tried" "what it pushed"; fi
}

abstractions="AsyncResponse.Abstractions.0.2.0"
core="AsyncResponse.Core.0.2.0"
channel="AsyncResponse.Channels.Redis.0.2.0"
testing="AsyncResponse.Testing.0.2.0"
transport="AsyncResponse.Transports.Redis.0.2.0"
all_symbols="$abstractions.snupkg $channel.snupkg $core.snupkg $testing.snupkg $transport.snupkg"

# Whoever restores a provider package the moment it appears has to find Abstractions and Core.
begin first-release
release "$commit_a"
ended 0 ""
sent "$abstractions.nupkg $core.nupkg $channel.nupkg $testing.nupkg $transport.nupkg $all_symbols"
feed_holds 5 5 "$commit_a"

begin half-published-then-the-tag-is-moved
release "$commit_a" REFUSE="$testing.nupkg 403"
ended 1 "403" "first run, commit A"
release "$commit_b"
ended 1 "AsyncResponse.Abstractions 0.2.0 is on the feed already, built from commit $commit_a" "second run, commit B"
sent nothing

begin half-published-then-repeated
release "$commit_a" REFUSE="$testing.nupkg 403"
ended 1 "403" "first run"
release "$commit_a"
ended 0 "" "second run"
sent "$testing.nupkg $transport.nupkg $all_symbols"
feed_holds 5 5 "$commit_a"

begin symbols-fail-once
release "$commit_a" REFUSE="$core.snupkg 503"
ended 1 "503" "first run"
release "$commit_a"
ended 0 "" "second run"
feed_holds 5 5 "$commit_a"

# nuget.org shows a package only after it has validated it. A tag moved inside those minutes meets a feed that
# looks empty: three packages are there, and none of them can be seen yet.
begin tag-moved-while-the-feed-still-validates
release "$commit_a" REFUSE="$testing.nupkg 403"
echo 5 > "$dir/feed/unseen"
release "$commit_b"
ended 1 "AsyncResponse.Abstractions 0.2.0 is on the feed already, built from commit $commit_a" "second run, commit B"
sent "$abstractions.nupkg"
feed_holds 3 0 "$commit_a"

begin repeated-while-the-feed-still-validates
release "$commit_a" REFUSE="$testing.nupkg 403"
echo 5 > "$dir/feed/unseen"
release "$commit_a"
ended 0 "" "second run"
feed_holds 5 5 "$commit_a"

# A version the feed refuses and never shows: deleted by hand, or its validation hangs.
begin refused-as-a-duplicate-and-never-shown
release "$commit_a"
echo 1000000 > "$dir/feed/unseen"
release "$commit_a" PUSH_CONFLICT_WAIT_SECONDS=1 FEED_POLL_SECONDS=1
ended 1 "The feed refuses $abstractions.nupkg as a duplicate and does not show it after 1 seconds" "second run"

begin the-feed-cannot-be-read
release "$commit_a" FEED_DOWN=yes
ended 1 "Could not ask the feed"
sent nothing

# Only a duplicate is worth waiting for.
begin a-refused-push-ends-the-run-at-once
release "$commit_a" REFUSE="$core.nupkg 403"
ended 1 "The feed did not accept $core.nupkg"
sent "$abstractions.nupkg $core.nupkg"

begin no-key
release "$commit_a" NUGET_API_KEY=
ended 1 "NUGET_API_KEY is empty"
sent nothing

begin a-package-without-symbols
release "$commit_a" BEFORE="rm artifacts/$testing.snupkg"
ended 1 "$testing.nupkg has no symbol package"
sent nothing

begin no-packages
release "$commit_a" BEFORE="rm -r artifacts/*"
ended 1 "There is no package in './artifacts'"
sent nothing

if [ "$failures" -ne 0 ]; then
  echo "$failures push self-test(s) failed"
  exit 1
fi
echo "all push self-tests passed"
