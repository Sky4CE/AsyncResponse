#!/usr/bin/env bash
# Self-test for scripts/require-no-serious-advisories.sh, the release gate that asks for known vulnerabilities in the
# packages the shipped ones depend on. A stub `dotnet` on PATH prints one report per project, in the format of
# `dotnet list package --format json`; jq is the real one. Runs in the build-and-test CI job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older copy of the gate.
gate="${CI_ADVISORIES_GATE:-$here/../require-no-serious-advisories.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin"
# The real command ends with 0 whatever it finds. It ends with 1 when it cannot tell, or prints a "problem".
cat > "$work/bin/dotnet" <<'STUB'
#!/usr/bin/env bash
if [ "${1:-} ${3:-}" != "list package" ]; then echo "stub: unexpected call: dotnet $*" >&2; exit 64; fi
project=$(basename "$2" .csproj)
shift 3
echo "$project" >> "$STUB_DIR/asked"
if [ "$*" != "--vulnerable --include-transitive --no-restore --format json --output-version 1" ]; then
  echo "stub: unexpected options: $*" >&2; exit 64
fi
cat "$STUB_DIR/report.$project"
[ ! -e "$STUB_DIR/broken.$project" ] || { echo "error: Unable to load the service index" >&2; exit 1; }
STUB
chmod +x "$work/bin/dotnet"

failures=0
dir="" case_name=""
# Every case has a source tree of its own: two projects, restored, without findings.
begin() {
  case_name="$1"; dir="$work/$1"
  mkdir -p "$dir/src"
  : > "$dir/asked"
  props ""
  project AsyncResponse.Core
  project AsyncResponse.Transports.Kafka
}
# project <name> [<framework>...]: a project under src, and what the report says about its frameworks
project() {
  local name="$1" frameworks=""; shift
  mkdir -p "$dir/src/$name"
  echo '<Project />' > "$dir/src/$name/$name.csproj"
  restored "$name"
  if [ $# -gt 0 ]; then frameworks=",\"frameworks\":[$(IFS=,; echo "$*")]"; fi
  report "$name" "{\"path\":\"/build/src/$name/$name.csproj\"$frameworks}"
}
# props <text>: what stands in a props file for all projects
props() { printf '<Project>\n  <ItemGroup>\n    %s\n  </ItemGroup>\n</Project>\n' "$1" > "$dir/Directory.Packages.props"; }
accept() { printf '<NuGetAuditSuppress Include="https://github.com/advisories/%s" />' "$1"; }
# restored <name> [<advisory>...]: the assets file of a restore that has accepted these advisories for this project
restored() {
  local name="$1" advisory list=""; shift
  for advisory in "$@"; do list="${list:+$list,}\"https://github.com/advisories/$advisory\":null"; done
  if [ -n "$list" ]; then list=",\"suppressedAdvisories\":{$list}"; fi
  mkdir -p "$dir/src/$name/obj"
  printf '{"version":3,"project":{"version":"0.1.0","restore":{"projectName":"%s","restoreAuditProperties":{"enableAudit":"true","auditLevel":"low","auditMode":"all"%s}}}}' \
    "$name" "$list" > "$dir/src/$name/obj/project.assets.json"
}
# report <name> <projects> [<problems>]
report() {
  printf '{"version":1,"parameters":"--vulnerable --include-transitive"%s,"sources":["https://api.nuget.org/v3/index.json"],"projects":[%s]}' \
    "${3:+,\"problems\":[$3]}" "$2" > "$dir/report.$1"
}
# framework <name> <direct packages> <transitive packages>; package <id> <version> <severity> <advisory>
framework() { printf '{"framework":"%s","topLevelPackages":[%s],"transitivePackages":[%s]}' "$1" "$2" "$3"; }
package() { printf '{"id":"%s","resolvedVersion":"%s","vulnerabilities":[{"severity":"%s","advisoryurl":"https://github.com/advisories/%s"}]}' "$@"; }
# verdict <expected exit> <text the output must contain>...
verdict() {
  local expected_code="$1" code=0 text missing=""; shift
  output=$(env PATH="$work/bin:$PATH" STUB_DIR="$dir" bash "$gate" "$dir/src" 2>&1) || code=$?
  for text in "$@"; do [[ "$output" == *"$text"* ]] || missing="${missing:+$missing, }'$text'"; done
  if [ "$code" != "$expected_code" ] || [ -n "$missing" ]; then
    echo "FAIL $case_name: expected exit $expected_code${missing:+ and $missing}; got exit $code and:"
    printf '%s\n' "$output" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $case_name"
  fi
}

begin nothing-known
verdict 0 "2 project(s) under src: no package they use has a known High or Critical vulnerability."
if [ "$(tr '\n' ' ' < "$dir/asked")" != "AsyncResponse.Core AsyncResponse.Transports.Kafka " ]; then
  echo "FAIL every-project-is-asked: $(tr '\n' ' ' < "$dir/asked")"; failures=$((failures + 1))
fi

begin a-high-one-behind-a-dependency
project AsyncResponse.Transports.Kafka "$(framework net8.0 "" "$(package System.Text.Json 8.0.4 High GHSA-1)")"
verdict 1 "System.Text.Json 8.0.4: High, https://github.com/advisories/GHSA-1" "::error::" "Directory.Packages.props"

begin a-critical-one-in-a-direct-dependency
project AsyncResponse.Core "$(framework net8.0 "" "")" "$(framework net10.0 "$(package Npgsql 8.0.2 Critical GHSA-2)" "")"
verdict 1 "Npgsql 8.0.2: Critical, https://github.com/advisories/GHSA-2"

begin minor-ones-only
project AsyncResponse.Core "$(framework net8.0 "$(package Npgsql 8.0.2 Moderate GHSA-2)" "$(package System.Text.Json 8.0.4 Low GHSA-1)")"
verdict 0 "no package they use has a known High or Critical vulnerability"

# A package that the SDK adds by itself comes with a "problem" that only explains its mark in the report.
auto_referenced='{"level":"warning","text":"(A) : Auto-referenced package."}'
begin a-minor-one-in-a-package-of-the-sdk
report AsyncResponse.Core "{\"path\":\"/build/src/AsyncResponse.Core/AsyncResponse.Core.csproj\",\"frameworks\":[$(framework net8.0 "$(package Microsoft.NET.ILLink.Tasks 8.0.11 Moderate GHSA-3)" "")]}" "$auto_referenced"
verdict 0 "no package they use has a known High or Critical vulnerability"

begin a-high-one-in-a-package-of-the-sdk
report AsyncResponse.Core "{\"path\":\"/build/src/AsyncResponse.Core/AsyncResponse.Core.csproj\",\"frameworks\":[$(framework net8.0 "$(package Microsoft.NET.ILLink.Tasks 8.0.11 High GHSA-3)" "")]}" "$auto_referenced"
verdict 1 "Microsoft.NET.ILLink.Tasks 8.0.11: High, https://github.com/advisories/GHSA-3"

begin the-same-one-in-every-project
found="$(framework net8.0 "" "$(package System.Text.Json 8.0.4 High GHSA-1)")"
project AsyncResponse.Core "$found" "${found/net8.0/net10.0}"
project AsyncResponse.Transports.Kafka "$found"
verdict 1 "::error::"
if [ "$(grep -c 'GHSA-1' <<< "$output")" -ne 1 ]; then echo "FAIL $case_name: expected one line for it"; failures=$((failures + 1)); fi

# ---- NuGet's own way to accept an advisory: the restore honours the item, but the report still lists the advisory ----

high="$(framework net8.0 "" "$(package System.Text.Json 8.0.4 High GHSA-1)")"

begin an-accepted-one
props "$(accept GHSA-1)"
project AsyncResponse.Core "$high"
restored AsyncResponse.Core GHSA-1
verdict 0 "Accepted (NuGetAuditSuppress): System.Text.Json 8.0.4: High, https://github.com/advisories/GHSA-1"

begin an-accepted-one-next-to-another
props "$(accept GHSA-1)"
project AsyncResponse.Core "$(framework net8.0 "$(package Npgsql 8.0.2 High GHSA-11)" "$(package System.Text.Json 8.0.4 High GHSA-1)")"
restored AsyncResponse.Core GHSA-1
verdict 1 $'\nNpgsql 8.0.2: High, https://github.com/advisories/GHSA-11' "Accepted (NuGetAuditSuppress): System.Text.Json"

# The restore still warns about it in the other project, whose users get the package as well.
begin accepted-in-one-project-and-used-by-two
project AsyncResponse.Core "$high"
project AsyncResponse.Transports.Kafka "$high"
echo "<Project><ItemGroup>$(accept GHSA-1)</ItemGroup></Project>" > "$dir/src/AsyncResponse.Core/AsyncResponse.Core.csproj"
restored AsyncResponse.Core GHSA-1
verdict 1 "Accepted (NuGetAuditSuppress): System.Text.Json" $'\nSystem.Text.Json 8.0.4: High'

begin commented-out-again
props "<!-- $(accept GHSA-1) -->"
project AsyncResponse.Core "$high"
verdict 1 "System.Text.Json 8.0.4: High"

begin commented-out-again-over-several-lines
props "$(printf '<!-- Accepted once. It does concern us, so:\n    %s\n    -->' "$(accept GHSA-1)")"
project AsyncResponse.Core "$high"
verdict 1 "System.Text.Json 8.0.4: High"

# The props file and what the restore of SDK 10.0.101 made of it, both copied from a real run.
begin what-a-real-restore-accepted
props "$(accept GHSA-a)
    <!-- Accepted once. It does concern us, so:
    $(accept GHSA-commented-out)
    -->
    <NuGetAuditSuppress
        Include=\"https://github.com/advisories/GHSA-b\" />
    $(accept GHSA-removed)
    <NuGetAuditSuppress Remove=\"https://github.com/advisories/GHSA-removed\" />
  </ItemGroup>
  <ItemGroup Condition=\"'\$(NotThere)' == 'yes'\">
    $(accept GHSA-conditional)"
project AsyncResponse.Core "$(framework net8.0 "" "$(for id in a b commented-out removed conditional; do package "P.$id" 1.0.0 High "GHSA-$id"; done | sed 's/}{/},{/g')")"
restored AsyncResponse.Core GHSA-a GHSA-b
verdict 1 "Accepted (NuGetAuditSuppress): P.a 1.0.0" "Accepted (NuGetAuditSuppress): P.b 1.0.0" $'\nP.commented-out 1.0.0: High' $'\nP.removed 1.0.0: High' $'\nP.conditional 1.0.0: High'

# ---- Fail closed ----

begin a-severity-it-does-not-know
project AsyncResponse.Core "$(framework net8.0 "" "$(package System.Text.Json 8.0.4 "" GHSA-1)")"
verdict 1 "System.Text.Json 8.0.4: unknown, https://github.com/advisories/GHSA-1"

begin the-command-fails
touch "$dir/broken.AsyncResponse.Transports.Kafka"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Transports.Kafka uses" "Unable to load the service index"

# A source without vulnerability data is a warning, and the exit code stays 0.
begin a-source-that-knows-no-vulnerabilities
report AsyncResponse.Core '{"path":"/build/src/AsyncResponse.Core/AsyncResponse.Core.csproj"}' '{"level":"warning","text":"Audit source nuget.org did not provide any vulnerability data."}'
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses" "did not provide any vulnerability data"

begin such-a-source-next-to-a-package-of-the-sdk
report AsyncResponse.Core '{"path":"/build/src/AsyncResponse.Core/AsyncResponse.Core.csproj"}' "$auto_referenced"',{"level":"warning","text":"Audit source nuget.org did not provide any vulnerability data."}'
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses" "did not provide any vulnerability data"

begin not-restored
rm "$dir/src/AsyncResponse.Core/obj/project.assets.json"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

begin a-restore-that-was-cut-off
echo '{"version":3,"project":{' > "$dir/src/AsyncResponse.Core/obj/project.assets.json"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

begin a-report-that-is-no-json
echo "Welcome to .NET 10.0!" > "$dir/report.AsyncResponse.Core"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

begin a-report-behind-other-output
{ echo "Determining projects to restore..."; cat "$dir/report.AsyncResponse.Core"; } > "$dir/report" && mv "$dir/report" "$dir/report.AsyncResponse.Core"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses" "Determining projects to restore"

begin two-reports-in-one-answer
found="$(framework net8.0 "" "$(package System.Text.Json 8.0.4 High GHSA-1)")"
cat "$dir/report.AsyncResponse.Core" > "$dir/first"
project AsyncResponse.Core "$found"
cat "$dir/first" "$dir/report.AsyncResponse.Core" > "$dir/both" && mv "$dir/both" "$dir/report.AsyncResponse.Core"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

begin an-empty-report
: > "$dir/report.AsyncResponse.Core"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

begin a-report-without-the-project
report AsyncResponse.Core ""
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

# What the SDK prints itself when it cannot even start the report.
begin a-report-of-an-error-only
echo '{"version":1,"problems":[{"text":"Restore failed. Run `dotnet restore` for more details on the issue.","level":"error"}]}' > "$dir/report.AsyncResponse.Core"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses" "Restore failed"

begin a-report-on-another-project
cp "$dir/report.AsyncResponse.Transports.Kafka" "$dir/report.AsyncResponse.Core"
verdict 1 "::error::Could not tell the known vulnerabilities of what AsyncResponse.Core uses"

begin no-projects
rm -r "$dir/src"
mkdir "$dir/src"
verdict 1 "::error::There is no project under '$dir/src'."

if [ "$failures" -ne 0 ]; then
  echo "$failures advisory self-test(s) failed"
  exit 1
fi
echo "all advisory self-tests passed"
