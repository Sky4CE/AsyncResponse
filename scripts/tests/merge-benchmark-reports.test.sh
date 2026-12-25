#!/usr/bin/env bash
# Self-test for scripts/merge-benchmark-reports.sh, which turns BenchmarkDotNet's reports into the two files that the
# benchmark dashboard is drawn from. The reports below have the shape of real ones. Runs in the build-and-test CI
# job; no .NET, no network.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new case can be shown to FAIL against an older way to merge.
merge="${CI_MERGE_SCRIPT:-$here/../merge-benchmark-reports.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failures=0
dir="" case_name=""
begin() { case_name="$1"; dir="$work/$1"; mkdir -p "$dir"; }
# report <class> <benchmark>...: a benchmark is <method>=<bytes per operation, null, or nothing for no memory at all>
report() {
  local class="$1" benchmark memory list=""; shift
  for benchmark in "$@"; do
    memory="${benchmark#*=}"
    [ -z "$memory" ] || memory="{\"Gen0Collections\":381,\"TotalOperations\":524288,\"BytesAllocatedPerOperation\":$memory}"
    list="${list:+$list,}{\"FullName\":\"AsyncResponse.Benchmarks.$class.${benchmark%%=*}(Entries: 128)\",\"Statistics\":{\"Mean\":1541.2,\"StandardDeviation\":3.1},\"Memory\":${memory:-null}}"
  done
  mkdir -p "$dir/BenchmarkDotNet.Artifacts/results"
  printf '{"Title":"%s","HostEnvironmentInfo":{},"Benchmarks":[%s]}' "$class" "$list" \
    > "$dir/BenchmarkDotNet.Artifacts/results/AsyncResponse.Benchmarks.$class-report-full-compressed.json"
}
# verdict <expected exit> <text the output must contain> [<jq filter that has to be true> <file>]...
verdict() {
  local expected_code="$1" text="$2" output code=0 problem=""; shift 2
  output=$(cd "$dir" && bash "$merge" . out 2>&1) || code=$?
  if [ "$code" != "$expected_code" ]; then problem="expected exit $expected_code, got $code"
  elif [[ "$output" != *"$text"* ]]; then problem="expected the output to say '$text'"; fi
  while [ -z "$problem" ] && [ $# -gt 0 ]; do
    jq -e "$1" "$dir/out/$2" > /dev/null || problem="$2 is not as expected: $(jq -c . "$dir/out/$2" 2>&1)"
    shift 2
  done
  if [ -n "$problem" ]; then
    echo "FAIL $case_name: $problem; the output was:"
    printf '%s\n' "$output" | sed 's/^/    /'
    failures=$((failures + 1))
  else
    echo "ok   $case_name"
  fi
}

begin two-reports
report ChannelBenchmarks RoundTrip=6088 Fanout=592
report IngressBenchmarks Raw=0
verdict 0 "Merged 2 report(s): 3 benchmark(s), 3 of them with allocations." \
  '[.Benchmarks[].FullName | capture("\\.(?<name>[A-Za-z]+)\\(").name] | sort == ["Fanout", "Raw", "RoundTrip"]' benchmark-report.json \
  '.Benchmarks | all(.Statistics.Mean == 1541.2)' benchmark-report.json \
  'map(select(.name == "AsyncResponse.Benchmarks.ChannelBenchmarks.RoundTrip(Entries: 128)")) == [{name: "AsyncResponse.Benchmarks.ChannelBenchmarks.RoundTrip(Entries: 128)", unit: "B/op", value: 6088}]' benchmark-allocations.json \
  'map(.value) | sort == [0, 592, 6088]' benchmark-allocations.json

# The chart action refuses a list with an entry that has no number.
begin a-benchmark-that-was-not-measured
report ChannelBenchmarks RoundTrip=6088 Fanout=null Attach=
verdict 0 "Merged 1 report(s): 3 benchmark(s), 1 of them with allocations." \
  '.Benchmarks | length == 3' benchmark-report.json 'map(.value) == [6088]' benchmark-allocations.json

begin no-allocations-at-all
report ChannelBenchmarks RoundTrip= Fanout=null
verdict 1 "::error::No benchmark says what it allocates"

begin a-report-without-benchmarks
report ChannelBenchmarks
verdict 1 "::error::"

begin no-report
verdict 1 "::error::There is no BenchmarkDotNet report under '.'."

begin a-report-that-is-cut-off
report ChannelBenchmarks RoundTrip=6088
printf '{"Title":"IngressBenchmarks","Benchmarks":[' > "$dir/BenchmarkDotNet.Artifacts/results/AsyncResponse.Benchmarks.IngressBenchmarks-report-full-compressed.json"
verdict 1 "::error::Could not read the BenchmarkDotNet reports"

if [ "$failures" -ne 0 ]; then
  echo "$failures benchmark-report self-test(s) failed"
  exit 1
fi
echo "all benchmark-report self-tests passed"
