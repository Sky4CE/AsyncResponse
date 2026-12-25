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
commit=' commit="0123456789abcdef0123456789abcdef01234567"'
# Every case has its own src tree: the projects, and the frameworks all of them are built for.
begin() {
  case_name="$1"; dir="$work/$1"
  mkdir -p "$dir/src"
  printf '<Project>\n  <PropertyGroup>\n    <TargetFrameworks>net8.0;net10.0</TargetFrameworks>\n  </PropertyGroup>\n</Project>\n' > "$dir/src/Directory.Build.props"
}
# project <id>: a project under src
project() { mkdir -p "$dir/src/$1"; : > "$dir/src/$1/$1.csproj"; }
# package <id> <version> <group> [<group>...]: a packed package, and its project
package() {
  local id="$1" version="$2"; shift 2
  project "$id"
  {
    printf '<?xml version="1.0" encoding="utf-8"?>\n<package xmlns="http://schemas.microsoft.com/packaging/2013/05/nuspec.xsd">\n  <metadata>\n    <id>%s</id>\n    <version>%s</version>\n' "$id" "$version"
    printf '    <repository type="git" url="https://github.com/o/r"%s />\n    <dependencies>\n' "$commit"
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
  output=$(env PATH="$work/bin:$PATH" bash "$check" "$dir" "$dir/src" 2>&1) || code=$?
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

# The solution lists by hand what is packed. A project that is missing there keeps its old version on the feed,
# and its exact pin on the old Core then holds back every application that uses it.
begin a-project-without-a-package
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
package "$core" 0.2.0 "$(group net8.0 'AsyncResponse.Abstractions=[0.2.0]')" "$(group net10.0 'AsyncResponse.Abstractions=[0.2.0]')"
project "$kafka"
verdict 1 "$kafka: is a project under src and was not packed"

begin a-package-without-a-project
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
package "$core" 0.2.0 "$(group net8.0 'AsyncResponse.Abstractions=[0.2.0]')" "$(group net10.0 'AsyncResponse.Abstractions=[0.2.0]')"
rm -r "$dir/src/$core"
verdict 1 "$core.0.2.0.nupkg: is no project under src"

begin a-package-left-over-from-another-version
package AsyncResponse.Abstractions 0.1.0 "$(group net8.0)" "$(group net10.0)"
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
verdict 1 "AsyncResponse.Abstractions: was packed 2 times"

begin half-of-a-package-is-missing
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
package "$core" 0.2.0 "$(group net10.0 'AsyncResponse.Abstractions=[0.2.0]')"
verdict 1 "$core.0.2.0.nupkg: is not built for net8.0"

begin half-of-the-package-without-siblings-is-missing
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)"
verdict 1 "AsyncResponse.Abstractions.0.2.0.nupkg: is not built for net10.0"

# What the props file asks for is not what stands in one of its comments.
begin half-of-a-package-is-missing-and-a-comment-asks-for-the-other-half-only
package AsyncResponse.Abstractions 0.2.0 "$(group net10.0)"
cat > "$dir/src/Directory.Build.props" <<'XML'
<Project>
  <PropertyGroup>
    <!-- Once .NET 8 is out of support:
    <TargetFrameworks>net10.0</TargetFrameworks>
    -->
    <TargetFrameworks Condition="'$(TargetFrameworks)' == ''">net8.0;net10.0</TargetFrameworks>
  </PropertyGroup>
</Project>
XML
verdict 2 "names no TargetFrameworks"

begin a-comment-that-asks-for-one-framework-more
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
cat > "$dir/src/Directory.Build.props" <<'XML'
<Project>
  <PropertyGroup>
    <TargetFrameworks>net8.0;net10.0</TargetFrameworks>
    <!-- Once all providers build for it:
    <TargetFrameworks>net8.0;net10.0;net11.0</TargetFrameworks> -->
  </PropertyGroup>
</Project>
XML
verdict 0 "1 package(s)"

begin a-package-for-one-framework-more
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)" "$(group net11.0)"
verdict 0 "1 package(s)"

# publish.yml refuses to push a package that does not say which commit it is from. Better found on every push
# than on the day of a release.
begin a-package-that-names-no-commit
commit="" package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
verdict 1 "AsyncResponse.Abstractions.0.2.0.nupkg: does not name the commit it was built from"

begin no-projects
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
rm -r "$dir/src/AsyncResponse.Abstractions"
verdict 2 "no projects"

begin no-frameworks
package AsyncResponse.Abstractions 0.2.0 "$(group net8.0)" "$(group net10.0)"
echo '<Project />' > "$dir/src/Directory.Build.props"
verdict 2 "names no TargetFrameworks"

begin no-nuspec-inside
project "$kafka"
: > "$dir/$kafka.0.2.0.nupkg"
verdict 1 "no .nuspec inside the package"

begin no-packages
verdict 2 "no .nupkg files"

if [ "$failures" -ne 0 ]; then
  echo "$failures package-check self-test(s) failed"
  exit 1
fi
echo "all package-check self-tests passed"
