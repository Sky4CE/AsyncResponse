#!/usr/bin/env bash
# Release gate: succeeds only when no package that the shipped ones use has a known High or Critical vulnerability.
#
#   ./scripts/require-no-serious-advisories.sh [<directory-with-the-projects>]      (after `dotnet restore`)
#
# `dotnet restore` knows the same advisories, but only warns, because a new one must not break every pull request
# (Directory.Build.props). A release is where somebody has to look: every application that installs a package gets its
# dependencies too, and a published version cannot be replaced.
#
#   nothing known, or Low and Moderate only            → exit 0
#   High, Critical or of unknown severity, in a direct → exit 1, naming package, version and advisory
#   or a transitive dependency of a project
#   a report is missing or cannot be read              → exit 1 (fail closed)
#
# An advisory that does not concern the packages is accepted in NuGet's own way: a <NuGetAuditSuppress> item, with the
# reason next to it, in a props file of the repository or in a project under src. Every restore honours such an item, but
# not every SDK's `dotnet list package`. So this script asks the restore: project.assets.json has the advisories that it
# accepted for that project. An item that is commented out, or behind a condition that does not hold, is not among them.
set -euo pipefail

source_directory="${1:-$(dirname "${BASH_SOURCE[0]}")/../src}"

fail() {
  echo "::error::$1"
  exit 1
}

projects=$(find "$source_directory" -name '*.csproj' -not -path '*/bin/*' -not -path '*/obj/*' | sort)
[ -n "$projects" ] || fail "There is no project under '$source_directory'."

found=""
count=0
while IFS= read -r project; do
  name=$(basename "$project" .csproj)
  # The command ends with 0 whatever it finds, so the report decides. A "problem" in it can be a source that has no
  # vulnerability data: only a warning to NuGet, but then the report is empty for want of an answer. One "problem" is
  # none: it explains the mark of a package that the SDK adds by itself.
  if ! report=$(dotnet list "$project" package --vulnerable --include-transitive --no-restore --format json --output-version 1) \
    || ! serious=$(jq -rs --arg file "/$name.csproj" --slurpfile assets "$(dirname "$project")/obj/project.assets.json" '
          ($assets[0].project.restore.restoreAuditProperties.suppressedAdvisories // {} | keys) as $accepted
          | if length != 1 then error("no report") else .[0] end
          | [(.problems // [])[].text | select(. != "(A) : Auto-referenced package.")] as $problems
          | if $problems != [] then error($problems | join(" ")) else . end
          | if [.projects[].path | endswith($file)] != [true] then error("not a report on this project") else . end
          | .projects[].frameworks[]? | (.topLevelPackages[]?, .transitivePackages[]?) as $package | $package.vulnerabilities[]
          | select(.severity | IN("Low", "Moderate") | not) | .advisoryurl as $url
          | (if any($accepted[]; . == $url) then "Accepted (NuGetAuditSuppress): " else "" end)
            + "\($package.id) \($package.resolvedVersion): \(if .severity == "" then "unknown" else .severity end), \($url)"' <<< "$report"); then
    printf '%s\n' "$report"
    fail "Could not tell the known vulnerabilities of what $name uses, and a release needs to know them. The reason is above; re-run this job when it is gone."
  fi
  found+="$serious"$'\n'
  count=$((count + 1))
done <<< "$projects"

# Most projects use the same packages.
found=$(sed '/^$/d' <<< "$found" | sort -u)
[ -z "$found" ] || printf '%s\n' "$found"
if [ -n "$(grep -v '^Accepted ' <<< "$found")" ]; then
  fail "The packages use a dependency with a known High or Critical vulnerability, listed above. Move it to a fixed version in Directory.Packages.props. If the vulnerability does not concern the packages, accept it there: <NuGetAuditSuppress Include=\"<address of the advisory>\" />, with the reason."
fi
echo "$count project(s) under src: no package they use has a known High or Critical vulnerability."
