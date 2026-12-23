#!/usr/bin/env bash
# Self-test for scripts/verify-package-dependencies.sh, the last check of the packages before they go to
# nuget.org. Each "package" here is just its .nuspec: a stub `unzip` on PATH prints the file. Runs in the
# build-and-test CI job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older copy of the check.
check="${CI_PACKAGE_CHECK:-$here/../verify-package-dependencies.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
cat > "$work/bin/unzip" <<'STUB'
#!/usr/bin/env bash
# unzip -p <package> '*.nuspec'
[ "$1" = "-p" ] && [ -s "$2" ] || exit 11
cat "$2"
STUB
chmod +x "$work/bin/unzip"

failures=0
dir=""
begin() { case_name="$1"; dir="$work/$1"; mkdir -p "$dir"; }
# package <id> <version> <group> [<group>...]
package() {
  local id="$1" version="$2"; shift 2
  {
    printf '<?xml version="1.0" encoding="utf-8"?>\n<package xmlns="http://schemas.microsoft.com/packaging/2013/05/nuspec.xsd">\n  <metadata>\n    <id>%s</id>\n    <version>%s</version>\n' "$id" "$version"
    printf '    <repository type="git" url="https://github.com/o/r" commit="0123456789abcdef" />\n    <dependencies>\n'
    printf '%s\n' "$@"
    printf '    </dependencies>\n  </metadata>\n</package>\n'
  } > "$dir/$id.${version%%+*}.nupkg"
}
# group <framework> [<dependency id>=<version>...]
group() {
  local framework="$1"; shift
  if [ $# -eq 0 ]; then printf '      <group targetFramework="%s" />' "$framework"; return; fi
  printf '      <group targetFramework="%s">\n' "$framework"
  for dependency in "$@"; do
    printf '        <dependency id="%s" version="%s" exclude="Build,Analyzers" />\n' "${dependency%%=*}" "${dependency#*=}"
  done
  printf '      </group>'
}
# verdict <expected exit> <text the output must contain>
verdict() {
  local output code=0
  output=$(env PATH="$work/bin:$PATH" bash "$check" "$dir" 2>&1) || code=$?
  if [ "$code" != "$1" ] || [[ "$output" != *"$2"* ]]; then
    echo "FAIL $case_name: expected exit $1 and '$2'; got exit $code and:"
    printf '%s\n' "$output" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $case_name"
  fi
}

core="AsyncResponse.Core"
kafka="AsyncResponse.Transports.Kafka"

begin every-sibling-pinned
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
package "$core" 0.2.0 "$(group net8.0 'AsyncResponse.Abstractions=[0.2.0]' Microsoft.Extensions.Options=10.0.16)" "$(group net10.0 'AsyncResponse.Abstractions=[0.2.0]')"
package "$kafka" 0.2.0 "$(group net8.0 "$core=[0.2.0]" Confluent.Kafka=2.16.0)" "$(group net10.0 "$core=[0.2.0]" Confluent.Kafka=2.16.0)"
verdict 0 "3 package(s), 4 sibling dependency/dependencies, each pinned to its package's own version"

begin a-prerelease-with-build-metadata
package "$kafka" 1.0.0-preview.2+0a1b2c3 "$(group net8.0 "$core=[1.0.0-preview.2]")" "$(group net10.0 "$core=[1.0.0-preview.2+0a1b2c3]")"
verdict 0 "1 package(s), 2 sibling dependency/dependencies"

# The package installs without Core.
begin the-sibling-dependency-is-gone
package "$kafka" 0.2.0 "$(group net8.0 Confluent.Kafka=2.16.0)" "$(group net10.0 Confluent.Kafka=2.16.0)"
verdict 1 "has no dependency on a sibling AsyncResponse package for net8.0"

begin the-sibling-dependency-is-gone-for-one-framework
package "$kafka" 0.2.0 "$(group net8.0 "$core=[0.2.0]")" "$(group net10.0)"
verdict 1 "has no dependency on a sibling AsyncResponse package for net10.0"

begin no-dependencies-at-all
package "$kafka" 0.2.0
verdict 1 "has no dependency on a sibling AsyncResponse package for any target framework"

# The package installs a Core it refuses to start with.
begin pinned-to-another-version
package "$kafka" 0.2.0 "$(group net8.0 "$core=[0.1.0]")" "$(group net10.0 "$core=[0.2.0]")"
verdict 1 "depends on $core with version '[0.1.0]' for net8.0 (expected exactly [0.2.0], its own version)"

begin pinned-to-the-release-of-its-preview
package "$kafka" 0.2.0-preview.1 "$(group net8.0 "$core=[0.2.0]")"
verdict 1 "expected exactly [0.2.0-preview.1]"

begin an-open-range
package "$kafka" 0.2.0 "$(group net8.0 "$core=0.2.0")"
verdict 1 "depends on $core with version '0.2.0'"

begin a-closed-range
package "$kafka" 0.2.0 "$(group net8.0 "$core=[0.2.0, 1.0.0)")"
verdict 1 "depends on $core with version '[0.2.0, 1.0.0)'"

begin no-nuspec-inside
: > "$dir/$kafka.0.2.0.nupkg"
verdict 1 "no .nuspec inside the package"

begin no-packages
verdict 2 "no .nupkg files"

if [ "$failures" -ne 0 ]; then
  echo "$failures package-check self-test(s) failed"
  exit 1
fi
echo "all package-check self-tests passed"
