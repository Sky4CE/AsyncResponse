#!/usr/bin/env bash
# Fails when a packed AsyncResponse package does not depend on exactly the SIBLING AsyncResponse
# packages of its own version: a dependency that is missing, open, or pinned to another version.
#
# The packages are one product split along provider lines: Core grants InternalsVisibleTo to every
# provider package and the providers compile against those internals, a surface no public-API
# baseline tracks. An open ">= x" range — what NuGet writes for a ProjectReference by default — lets
# a restore pair Core 0.2.0 with Transports.Redis 0.1.0 and the application dies with
# MissingMethodException at the first call across the seam. src/Directory.Build.targets rewrites
# those ranges to "[x]" through a PRIVATE NuGet pack target (_GetProjectReferenceVersions); this
# script is the check from outside, so an SDK that renames or drops that target is caught here
# rather than by a user at runtime. It is also the last look before nuget.org, where a published
# version cannot be replaced: a package that lost its dependency installs without Core, and one
# pinned to another version installs a Core it refuses to start with.
#
# Every package but AsyncResponse.Abstractions needs a sibling in EACH of its target-framework groups.
#
# The packages also have to be complete: one for each project under src, and each of them built for every
# framework that src/Directory.Build.props names. What gets packed is listed by hand, in AsyncResponse.slnx. A
# provider that is missing there stays at its old version on the feed, and its exact pin on the old Core then
# keeps every application that uses it from updating any package.
#
# And every package has to name the commit it was built from: before a release is pushed,
# scripts/check-published-versions.sh compares it with what nuget.org already has.
#
# Usage: verify-package-dependencies.sh <directory-with-nupkg-files> [<directory-with-the-projects>]
set -euo pipefail

directory=${1:-./artifacts}
source_directory=${2:-$(dirname "${BASH_SOURCE[0]}")/../src}

if [ ! -d "$directory" ]; then
    echo "verify-package-dependencies: '$directory' is not a directory" >&2
    exit 2
fi

packages=()
while IFS= read -r package; do packages+=("$package"); done < <(find "$directory" -maxdepth 1 -name '*.nupkg' -not -name '*.symbols.nupkg' | sort)

if [ ${#packages[@]} -eq 0 ]; then
    echo "verify-package-dependencies: no .nupkg files in '$directory'" >&2
    exit 2
fi

projects=$(cd "$source_directory" && find . -name '*.csproj' -not -path '*/bin/*' -not -path '*/obj/*' -exec basename {} .csproj \; | sort)
if [ -z "$projects" ]; then
    echo "verify-package-dependencies: no projects under '$source_directory'" >&2
    exit 2
fi

# Without the comments, which can span lines: all lines become one, which is cut behind each comment.
frameworks=$(tr '\n' ' ' < "$source_directory/Directory.Build.props" | sed 's/-->/&\'$'\n''/g' | sed 's/<!--.*-->$//' \
    | sed -n 's/.*<TargetFrameworks>\(.*\)<\/TargetFrameworks>.*/\1/p' | tr ';' ' ')
if [ -z "$frameworks" ]; then
    echo "verify-package-dependencies: '$source_directory/Directory.Build.props' names no TargetFrameworks" >&2
    exit 2
fi

failures=0
checked=0
packed=""
fail() {
    echo "FAIL $name: $1" >&2
    failures=$((failures + 1))
}
attribute() { printf '%s' "$1" | sed -n "s/.*[[:space:]]$2=\"\([^\"]*\)\".*/\1/p"; }
end_group() {
    if [ "$siblings" -eq 0 ] && [ "$id" != "AsyncResponse.Abstractions" ]; then
        fail "has no dependency on a sibling AsyncResponse package for ${framework:-any target framework}; it would install without the packages it is compiled against"
    fi
}

for package in "${packages[@]}"; do
    name=$(basename "$package")
    # The .nuspec is the packed manifest; unzip -p writes it to stdout without extracting.
    nuspec=$(unzip -p "$package" '*.nuspec' 2>/dev/null || true)
    if [ -z "$nuspec" ]; then
        fail "no .nuspec inside the package"
        continue
    fi

    id=$(printf '%s' "$nuspec" | sed -n 's/.*<id>\([^<]*\)<\/id>.*/\1/p')
    version=$(printf '%s' "$nuspec" | sed -n 's/.*<version>\([^<]*\)<\/version>.*/\1/p')
    # Build metadata ("1.2.3+sha") does not count in a comparison of versions.
    version=${version%%+*}
    if [ -z "$id" ] || [ -z "$version" ]; then
        fail "its .nuspec names no id or no version"
        continue
    fi

    packed+="$id"$'\n'
    if ! grep -qxF "$id" <<< "$projects"; then
        fail "is no project under src"
    fi

    # One XML element per line. A <group> holds the dependencies of one target framework, and an empty
    # one is written as <group ... />.
    groups=0
    commit=""
    built_for=" "
    framework=""
    siblings=0
    while IFS= read -r element; do
        case "$element" in
            *"<repository "*)
                commit=$(attribute "$element" commit) ;;
            *"<group "*)
                groups=$((groups + 1))
                framework=$(attribute "$element" targetFramework)
                built_for+="$framework "
                siblings=0
                case "$element" in *"/>") end_group ;; esac ;;
            *"</group>"*)
                end_group ;;
            *"<dependency "*)
                sibling=$(attribute "$element" id)
                case "$sibling" in
                    AsyncResponse|AsyncResponse.*) ;;
                    *) continue ;;
                esac

                siblings=$((siblings + 1))
                checked=$((checked + 1))
                # "[1.2.3]" and nothing else: a bare version (">= 1.2.3") or a range lets a mismatched
                # sibling resolve, and another version is a mismatch by itself.
                pinned=$(attribute "$element" version)
                case "$pinned" in
                    "[$version]"|"[$version+"*"]") ;;
                    *) fail "depends on $sibling with version '$pinned' for ${framework:-any target framework} (expected exactly [$version], its own version)" ;;
                esac ;;
        esac
    done < <(printf '%s' "$nuspec" | sed 's/>/>\'$'\n''/g')
    [ "$groups" -gt 0 ] || end_group
    [[ "$commit" =~ ^[0-9a-f]{40}([0-9a-f]{24})?$ ]] || fail "does not name the commit it was built from (<repository commit=...>), which a release needs"
    for framework in $frameworks; do
        [[ "$built_for" == *" $framework "* ]] || fail "is not built for $framework, as src/Directory.Build.props asks of every package"
    done
done

while IFS= read -r name; do
    count=$(grep -cxF "$name" <<< "$packed" || true)
    if [ "$count" -eq 0 ]; then
        fail "is a project under src and was not packed; is it listed in AsyncResponse.slnx?"
    elif [ "$count" -gt 1 ]; then
        fail "was packed $count times; the directory holds packages of another version as well"
    fi
done <<< "$projects"

if [ "$failures" -gt 0 ]; then
    echo "verify-package-dependencies: $failures problem(s) with the packages" >&2
    exit 1
fi

echo "verify-package-dependencies: ${#packages[@]} package(s), $checked sibling dependency/dependencies, each pinned to its package's own version; one package for each project under src, each built for $frameworks"
