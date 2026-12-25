#!/usr/bin/env bash
# Turns BenchmarkDotNet's reports, one per benchmark class, into the two files that benchmarks.yml publishes.
#
#   ./scripts/merge-benchmark-reports.sh <directory to search> <directory for the two files>
#
#   benchmark-report.json        all benchmarks in BenchmarkDotNet's own format, from which github-action-benchmark
#                                takes the mean times, and nothing else
#   benchmark-allocations.json   so this is a second list, in that action's custom format: what each benchmark allocates
#
# Fails when there is no report, or when no benchmark says what it allocates: without entries a series would just end.
set -euo pipefail

search="${1:?usage: merge-benchmark-reports.sh <directory to search> <directory for the two files>}"
target="${2:?usage: merge-benchmark-reports.sh <directory to search> <directory for the two files>}"

fail() {
  echo "::error::$1"
  exit 1
}

reports=()
while IFS= read -r report; do reports+=("$report"); done < <(find "$search" -path '*BenchmarkDotNet.Artifacts/results/*-report-full-compressed.json' | sort)
[ ${#reports[@]} -gt 0 ] || fail "There is no BenchmarkDotNet report under '$search'."
printf '%s\n' "${reports[@]}"

mkdir -p "$target"
jq -s '{ Benchmarks: [.[].Benchmarks[]] }' "${reports[@]}" > "$target/benchmark-report.json" || fail "Could not read the BenchmarkDotNet reports listed above."
# A benchmark that was not measured has no number, and the action refuses a list with such an entry.
jq '[.Benchmarks[] | select(.Memory.BytesAllocatedPerOperation != null) | { name: .FullName, unit: "B/op", value: .Memory.BytesAllocatedPerOperation }]' \
  "$target/benchmark-report.json" > "$target/benchmark-allocations.json"

benchmarks=$(jq '.Benchmarks | length' "$target/benchmark-report.json")
allocations=$(jq 'length' "$target/benchmark-allocations.json")
[ "$allocations" -gt 0 ] || fail "No benchmark says what it allocates ($benchmarks in all). Do the benchmark classes still have [MemoryDiagnoser]?"
echo "Merged ${#reports[@]} report(s): $benchmarks benchmark(s), $allocations of them with allocations."
