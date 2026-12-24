#!/usr/bin/env bash
# Self-test for scripts/check-published-versions.sh, which decides before a release's first push whether nuget.org
# has packages of this version from another commit. A stub `curl` on PATH answers for the feed, one line of
# answers per package, and records what was asked; a stub `unzip` prints the package, which here is just its
# .nuspec. Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older copy of the check.
check="${CI_PUBLISHED_CHECK:-$here/../check-published-versions.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
# The Nth question for a package gets the Nth word of $STUB_DIR/answers/<path>, the last one repeats:
# a commit = 200 and a .nuspec that names it, exit:<n> = curl itself fails, <file> = 200 and that file's text,
# <number> = that HTTP status. A package without answers is not on the feed (404).
cat > "$work/bin/curl" <<'STUB'
#!/usr/bin/env bash
output=/dev/null url="${!#}"
while [ $# -gt 0 ]; do [ "$1" != --output ] || output="$2"; shift; done
echo "$url" >> "$STUB_DIR/asked"
path="${url#https://api.nuget.org/v3-flatcontainer/}"
answers="$STUB_DIR/answers/${path//\//_}"
[ -e "$answers" ] || { printf 404; exit 0; }
read -r answer rest < "$answers"
[ -z "$rest" ] || echo "$rest" > "$answers"
case "$answer" in
  exit:*) echo "curl: (${answer#exit:}) stub failure" >&2; printf 000; exit "${answer#exit:}" ;;
  [1-5][0-9][0-9]) printf '%s' "$answer" ;;
  /*) cp "$answer" "$output"; printf 200 ;;
  *) printf '<package><metadata><id>x</id><repository type="git" commit="%s" /></metadata></package>' "$answer" > "$output"; printf 200 ;;
esac
STUB
cat > "$work/bin/unzip" <<'STUB'
#!/usr/bin/env bash
# unzip -p <package> '*.nuspec'
[ "$1" = "-p" ] && [ -s "$2" ] || exit 11
cat "$2"
STUB
chmod +x "$work/bin/curl" "$work/bin/unzip"

ours="0123456789abcdef0123456789abcdef01234567"
other="fedcba9876543210fedcba9876543210fedcba98"
abstractions="AsyncResponse.Abstractions"
core="AsyncResponse.Core"
kafka="AsyncResponse.Transports.Kafka"

failures=0
dir=""
begin() { case_name="$1"; dir="$work/$1"; mkdir -p "$dir/artifacts" "$dir/answers"; }
# package <id> [<version>] [<commit>]
package() {
  local id="$1" version="${2:-0.2.0}" commit="${3-$ours}"
  printf '\xEF\xBB\xBF<?xml version="1.0" encoding="utf-8"?>\n<package>\n  <metadata>\n    <id>%s</id>\n    <version>%s</version>\n    <description>commit="1111111111111111111111111111111111111111"</description>\n    <repository type="git" url="https://github.com/o/r" branch="refs/tags/v0.2.0" commit="%s" />\n    <dependencies>\n      <group targetFramework="net8.0" />\n    </dependencies>\n  </metadata>\n</package>\n' \
    "$id" "$version" "$commit" > "$dir/artifacts/$id.${version%%+*}.nupkg"
}
# feed <id> <version> <answer>...: ids and versions are lower case on the feed
feed() { local path="$1_$2_$1.nuspec"; shift 2; echo "$*" > "$dir/answers/$path"; }
# verdict <expected exit> <expected stdout, one word pair per line joined by ", "> <text stderr must contain> [NAME=value...]
verdict() {
  local expected_code="$1" expected="$2" text="$3" output errors code=0; shift 3
  output=$(cd "$dir" && env PATH="$work/bin:$PATH" STUB_DIR="$dir" FEED_POLL_SECONDS=0 "$@" bash "$check" artifacts 2> "$dir/errors") || code=$?
  output=$(printf '%s' "$output" | sed 's/artifacts\///' | tr '\n' ',')
  errors=$(cat "$dir/errors")
  if [ "$code" != "$expected_code" ] || { [ "$code" = 0 ] && [ "$output" != "$expected" ]; } || [[ "$errors" != *"$text"* ]]; then
    echo "FAIL $case_name: expected exit $expected_code, '$expected' and '$text'; got exit $code, '$output' and:"
    printf '%s\n' "$errors" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $case_name"
  fi
}
# asked <number of questions>
asked() {
  local count=0
  [ ! -e "$dir/asked" ] || count=$(wc -l < "$dir/asked" | tr -d ' ')
  if [ "$count" != "$1" ]; then echo "FAIL $case_name: expected $1 questions to the feed, saw $count"; failures=$((failures + 1)); fi
}

begin nothing-on-the-feed
package "$abstractions"; package "$core"
verdict 0 "missing $abstractions.0.2.0.nupkg,missing $core.0.2.0.nupkg" ""
asked 2

# The feed's addresses are lower case and carry no build metadata.
begin address-of-a-prerelease-with-build-metadata
package "$kafka" 1.0.0-Preview.2+0a1b2c3
feed asyncresponse.transports.kafka 1.0.0-preview.2 "$ours"
verdict 0 "published $kafka.1.0.0-Preview.2.nupkg" ""

begin an-earlier-run-of-this-release
package "$abstractions"; package "$core"; package "$kafka"
feed asyncresponse.core 0.2.0 "$ours"
verdict 0 "published $core.0.2.0.nupkg,missing $abstractions.0.2.0.nupkg,missing $kafka.0.2.0.nupkg" ""

begin a-release-of-another-commit
package "$abstractions"; package "$core"; package "$kafka"
feed asyncresponse.core 0.2.0 "$other"
verdict 1 "" "::error::$core 0.2.0 is on the feed already, built from commit $other; these packages are built from $ours."

# An unreadable feed is not an empty one.
begin the-feed-cannot-be-reached
package "$core"
feed asyncresponse.core 0.2.0 exit:6
verdict 1 "" "::error::Could not ask the feed whether it has $core 0.2.0"

begin the-feed-is-out-of-order
package "$core"
feed asyncresponse.core 0.2.0 503
verdict 1 "" "::error::The feed answered HTTP 503 when asked whether it has $core 0.2.0"

begin the-feed-refuses-to-say
package "$core"
feed asyncresponse.core 0.2.0 403
verdict 1 "" "::error::The feed answered HTTP 403"

begin an-answer-that-is-no-package
package "$core"
echo '<html>Please sign in</html>' > "$dir/page"
feed asyncresponse.core 0.2.0 "$dir/page"
verdict 1 "" "does not say which commit it was built from"

begin a-published-package-that-names-no-commit
package "$core"
echo '<package><metadata><id>AsyncResponse.Core</id><repository type="git" url="https://github.com/o/r" /></metadata></package>' > "$dir/page"
feed asyncresponse.core 0.2.0 "$dir/page"
verdict 1 "" "does not say which commit it was built from"

begin a-published-package-that-names-its-commit-first
package "$core"
printf '<package><metadata><repository commit="%s" type="git" /></metadata></package>' "$ours" > "$dir/page"
feed asyncresponse.core 0.2.0 "$dir/page"
verdict 0 "published $core.0.2.0.nupkg" ""

# nuget.org shows a package minutes after it was pushed.
begin shown-after-a-while
package "$abstractions"; package "$core"
feed asyncresponse.abstractions 0.2.0 "$ours"
feed asyncresponse.core 0.2.0 404 404 "$ours"
verdict 0 "published $abstractions.0.2.0.nupkg,published $core.0.2.0.nupkg" "does not show 1 package(s) yet" FEED_WAIT_SECONDS=600
asked 4

begin shown-after-a-while-from-another-commit
package "$core"
feed asyncresponse.core 0.2.0 404 404 "$other"
verdict 1 "" "built from commit $other" FEED_WAIT_SECONDS=600

begin never-shown
package "$core"
verdict 0 "missing $core.0.2.0.nupkg" "" FEED_WAIT_SECONDS=1 FEED_POLL_SECONDS=1

begin asked-once-without-a-wait
package "$core"
feed asyncresponse.core 0.2.0 404 "$ours"
verdict 0 "missing $core.0.2.0.nupkg" ""
asked 1

# What is about to be pushed has to come from one commit, and has to say so.
begin packages-of-two-commits
package "$abstractions"; package "$core" 0.2.0 "$other"
verdict 1 "" "::error::$core.0.2.0.nupkg was built from commit $other and other packages from $ours"
asked 0

begin a-package-that-names-no-commit
package "$core" 0.2.0 ""
verdict 1 "" "::error::$core.0.2.0.nupkg: its .nuspec does not name the commit it was built from"
asked 0

begin no-nuspec-inside
: > "$dir/artifacts/$core.0.2.0.nupkg"
verdict 1 "" "::error::$core.0.2.0.nupkg: its .nuspec names no usable id and version"

begin no-packages
verdict 2 "" "no .nupkg files"

begin a-wait-that-is-no-number
package "$core"
verdict 1 "" "::error::FEED_WAIT_SECONDS '30m' is not a whole number of seconds." FEED_WAIT_SECONDS=30m
asked 0

if [ "$failures" -ne 0 ]; then
  echo "$failures published-version self-test(s) failed"
  exit 1
fi
echo "all published-version self-tests passed"
