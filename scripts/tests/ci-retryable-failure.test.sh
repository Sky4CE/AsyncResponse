#!/usr/bin/env bash
# Self-test for scripts/ci-retryable-failure.sh: one fixture log per verdict, including the mixed
# log (a fixture-boot flake AND an executed-test assertion failure) that the in-job retry used to
# retry into green, the executed-test NullReferenceException the whole-log scan could not see, and
# the ten-thousand-assertion log that killed the old `grep | head` pipeline with SIGPIPE. Runs in
# the build-and-test CI job; no .NET involved.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Overridable so a new fixture can be shown to FAIL against an older copy of the classifier.
classifier="${CI_RETRY_CLASSIFIER:-$here/../ci-retryable-failure.sh}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failures=0
own_output="$work/own-output.txt"
# This script runs inside build-and-test, and that job's log is itself classified when one of its other
# steps fails. Evidence printed here would become the verdict on the whole job, so a passing case prints
# its name only, and a failing one what it got with underscores for the spaces, which no signature matches.
report() { printf '%s\n' "$1" | tee -a "$own_output"; }
defused() { printf '%s' "${1// /_}"; }
expect() {
  local name="$1" expected_code="$2" expected_prefix="$3" content="$4"
  local file="$work/$name.log"
  printf '%b' "$content" > "$file"
  local output code=0
  output=$("$classifier" "$file") || code=$?
  if [ "$code" != "$expected_code" ] || [[ "$output" != "$expected_prefix"* ]]; then
    report "FAIL $name: expected exit $expected_code with '$(defused "$expected_prefix")…', got exit $code with '$(defused "$output")'"
    failures=$((failures + 1))
  else
    report "ok   $name"
  fi
}

expect pure-fixture-flake 0 "flake: Fixture' threw in InitializeAsync" \
  "  failed AsyncResponse.IntegrationTests.Foo\n  Xunit.Sdk.TestPipelineException: Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n"
expect matrix-fixture-flake 0 "flake: Fixture' threw in InitializeAsync" \
  "Xunit.Sdk.TestPipelineException: Collection fixture type 'AsyncResponse.IntegrationTests.MatrixDatabaseLightFixture' threw in InitializeAsync\n"
# SQLITE_BUSY is a flake only in the EF Core storm tests it was written for (round 65): there the
# busy timeout is the test's own, on a slow runner disk.
expect sqlite-locked-in-an-ef-core-storm-test 0 "flake: SQLite Error 5: 'database is locked'" \
  "  failed AsyncResponse.Tests.EFCoreDurableFlowStateStoreTests.EFCoreStore_ConcurrentSaveLoadDeleteStorm_WithScopedDbContext (41s 12ms)\n  Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'.\n"
expect runner-lost 0 "flake: The runner has received a shutdown signal" \
  "The runner has received a shutdown signal. This can happen when the runner service is stopped.\n"
# The finding: a boot flake in the same log as an executed test that failed on its merits.
expect mixed-fixture-and-assertion 1 "real: Assert.Equal() Failure" \
  "Class fixture type 'AsyncResponse.IntegrationTests.BrokersBatchFixture' threw in InitializeAsync\n  failed AsyncResponse.IntegrationTests.Bar\n  Assert.Equal() Failure: Values differ\nExpected: 2\nActual:   1\n"
expect mixed-fixture-and-xunit-exception 1 "real: Xunit.Sdk.XunitException" \
  "Fixture' threw in InitializeAsync\nXunit.Sdk.XunitException: timed out waiting for the flow\n"
expect pure-assertion 1 "real: Assert.True() Failure" \
  "  failed AsyncResponse.IntegrationTests.Baz\n  Assert.True() Failure\n"
expect assert-fail 1 "real: Assert.Fail()" \
  "  Assert.Fail(): Timed out waiting for a log message\n"
expect build-error 1 "real: error CS1002" \
  "Program.cs(12,4): error CS1002: ; expected\n"
expect ansi-coloured-assertion 1 "real: Assert.Equal() Failure" \
  "\e[31mFixture' threw in InitializeAsync\e[0m\n\e[91m  Assert.Equal() Failure: Values differ\e[0m\n"
# A test that EXECUTED and failed for a reason no signature explains is a real failure, not an
# unmatched one: its block has neither an assertion nor a flake signature.
expect executed-test-unexplained-exception 1 "real: System.TimeoutException: the container did not answer in AsyncResponse.IntegrationTests.Qux" \
  "  failed AsyncResponse.IntegrationTests.Qux\n  System.TimeoutException: the container did not answer\n"
expect unmatched-without-test-blocks 2 "unmatched" \
  "System.TimeoutException: the container did not answer\n"
expect empty 2 "unmatched" ""

# ---- Round 37: the two inputs the classifier got wrong, plus the block splitter's edge cases. ----

# 1. A fixture-boot flake (retryable on its own) next to an executed test that died with a
#    NullReferenceException. No assertion signature anywhere, so the whole-log scan saw only the
#    flake and retried the job — the correctness failure could pass on attempt 2.
expect fixture-flake-plus-executed-nre 1 "real: System.NullReferenceException: Object reference not set to an instance of an object. in AsyncResponse.IntegrationTests.Foo.Bar" \
  "  failed AsyncResponse.IntegrationTests.Boot.Baz (12ms)\n  Xunit.Sdk.TestPipelineException: Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n    at Xunit.v3.FixtureMappingManager.GetFixture(Type)\n\n  failed AsyncResponse.IntegrationTests.Foo.Bar (3s 40ms)\n  System.NullReferenceException: Object reference not set to an instance of an object.\n     at AsyncResponse.IntegrationTests.Foo.Bar() in /src/tests/Foo.cs:line 42\n"

# 2. Ten thousand assertion failures in one log. `grep -o … | head -n 1` under pipefail: head
#    closed the pipe while grep was still writing, grep died of SIGPIPE, the pipeline "failed",
#    the `if` skipped the real-failure branch, and the fixture-flake line further down retried it.
ten_thousand="Class fixture type 'AsyncResponse.IntegrationTests.BrokersBatchFixture' threw in InitializeAsync\n"
for _ in $(seq 1 10000); do
  ten_thousand+="  failed AsyncResponse.IntegrationTests.Many (1ms)\n  Assert.Equal() Failure: Values differ\n"
done
expect ten-thousand-assertions 1 "real: Assert.Equal() Failure in AsyncResponse.IntegrationTests.Many" "$ten_thousand"

# The boot error's own exception text lives INSIDE the fixture block; it does not make the block real.
expect fixture-block-with-inner-exception 0 "flake: Fixture' threw in InitializeAsync" \
  "  failed AsyncResponse.IntegrationTests.Boot.Baz (12ms)\n  Xunit.Sdk.TestPipelineException: Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n  ---- System.Net.Http.HttpRequestException: Connection refused (localhost:8080)\n  ---- System.TimeoutException: the container did not answer\n     at Aspire.Hosting.DistributedApplication.StartAsync()\n"

# The "failed" line itself wrapped in colour codes still opens a block.
expect ansi-failed-line-with-nre 1 "real: System.NullReferenceException" \
  "\e[31m  failed AsyncResponse.IntegrationTests.Boot.Baz\e[0m\n\e[91m  Xunit.Sdk.TestPipelineException: Class fixture type 'XFixture' threw in InitializeAsync\e[0m\n\e[31m  failed AsyncResponse.IntegrationTests.Foo.Bar (3s)\e[0m\n\e[91m  System.NullReferenceException: boom\e[0m\n"

# A passed/skipped line or the summary ends a block: the assertion after the summary belongs to no
# test, and the whole-log scan still reports it.
expect block-ends-at-summary 1 "real: Assert.True() Failure" \
  "  failed AsyncResponse.IntegrationTests.Boot.Baz\n  Xunit.Sdk.TestPipelineException: Class fixture type 'XFixture' threw in InitializeAsync\n  passed AsyncResponse.IntegrationTests.Ok (1ms)\nTest run summary: Failed!\n  Assert.True() Failure\n"

# Build errors outrank everything, blocks included.
expect build-error-with-flake-blocks 1 "real: error MSB3027" \
  "  failed AsyncResponse.IntegrationTests.Boot.Baz\n  Xunit.Sdk.TestPipelineException: Class fixture type 'XFixture' threw in InitializeAsync\nerror MSB3027: Could not copy\n"

# ---- The jobs/logs API shape: what auto-retry.yml actually feeds the classifier. ----
#
# Every fixture above is console text, the shape the in-job retry tees. The log auto-retry.yml
# downloads is different: a UTF-8 BOM opens it, every line starts with a timestamp, the colour
# codes come AFTER the timestamp, and a "from <assembly>" line sits between a failed test and its
# exception. The line-anchored block splitter matched nothing in it, so the verdict fell back to the
# whole-log scan and the mixed log below — a boot flake next to an executed test's
# NullReferenceException — was retried. Shapes copied from a real failed integration-tests leg.
ts="2026-09-21T16:02:31.9876543Z "
dll="/home/runner/work/AsyncResponse/AsyncResponse/tests/AsyncResponse.IntegrationTests/bin/Release/net10.0/AsyncResponse.IntegrationTests.dll (net10.0|x64)"
api_flake_block="${ts}\e[m\e[31mfailed\e[m AsyncResponse.IntegrationTests.Boot.Baz \e[90m(12ms)\e[m\n${ts}  from ${dll}\n${ts}\e[31m  Xunit.Sdk.TestPipelineException: Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n${ts}\e[m\e[90m    at Xunit.v3.FixtureMappingManager.GetFixture(Type)\n"
api_nre_block="${ts}\e[m\e[31mfailed\e[m AsyncResponse.IntegrationTests.Foo.Bar \e[90m(3s 040ms)\e[m\n${ts}  from ${dll}\n${ts}\e[31m  System.NullReferenceException: Object reference not set to an instance of an object.\n${ts}\e[m\e[90m    at AsyncResponse.IntegrationTests.Foo.Bar() in /src/tests/Foo.cs:line 42\n"
api_summary() { printf '%s' "${ts}\e[m\e[m${dll} \e[31mfailed with $1 error(s)\e[m \e[90m(3m 24s)\e[m\n${ts}Exit code: 2\n${ts}\e[31mTest run summary: Failed!\n${ts}\e[m  total: 333\n${ts}\e[31m  failed: $1\n${ts}\e[m  succeeded: 330\n${ts}  skipped: 0\n"; }

# The reproduced finding. The evidence line is the exception, not the "from <assembly>" line.
expect api-log-fixture-flake-plus-executed-nre 1 "real: System.NullReferenceException: Object reference not set to an instance of an object. in AsyncResponse.IntegrationTests.Foo.Bar" \
  "\xEF\xBB\xBF${ts}Current runner version: '2.337.0'\n${api_flake_block}${api_nre_block}$(api_summary 2)"
# The timestamp strip must not cost the flake verdict its retry.
expect api-log-pure-fixture-flake 0 "flake: Fixture' threw in InitializeAsync" \
  "\xEF\xBB\xBF${ts}Current runner version: '2.337.0'\n${api_flake_block}$(api_summary 1)"
# The BOM sits in front of the FIRST line's timestamp; left in place it hides that line's test.
expect api-log-bom-on-the-failed-line 1 "real: System.NullReferenceException" \
  "\xEF\xBB\xBF${api_nre_block}${api_flake_block}$(api_summary 2)"
expect console-log-bom-on-the-failed-line 1 "real: System.NullReferenceException" \
  "\xEF\xBB\xBF  failed AsyncResponse.IntegrationTests.Foo.Bar (3s)\n  System.NullReferenceException: boom\n  failed AsyncResponse.IntegrationTests.Boot.Baz\n  Xunit.Sdk.TestPipelineException: Class fixture type 'XFixture' threw in InitializeAsync\n"
# An in-job retry puts two runs — two summaries — in one job log; their counts add up to the blocks.
expect api-log-two-attempts-both-flakes 0 "flake: Fixture' threw in InitializeAsync" \
  "${api_flake_block}${api_flake_block}$(api_summary 2)${api_flake_block}$(api_summary 1)"

# Fail closed. The runner says tests failed, and the splitter cannot find them (a format this
# script does not know, a prefix nobody anticipated): the whole-log scan is NOT a substitute for
# per-test judgement, so a flake signature elsewhere in the log earns no retry.
expect summary-reports-failures-but-no-blocks 1 "real: the log reports 'failed: 1'" \
  "Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n[x] AsyncResponse.IntegrationTests.Foo.Bar\n  System.NullReferenceException: boom\nTest run summary: Failed!\n  total: 10\n  failed: 1\n  succeeded: 9\n"
expect assembly-result-reports-errors-but-no-blocks 1 "real: the log reports 'failed with 2 error(s)'" \
  "Class fixture type 'AsyncResponse.IntegrationTests.DataBatchFixture' threw in InitializeAsync\n${dll} failed with 2 error(s) (3m 24s)\n"
expect summary-reports-more-failures-than-blocks 1 "real: the log reports" \
  "${api_flake_block}[x] AsyncResponse.IntegrationTests.Foo.Bar\n  System.NullReferenceException: boom\n$(api_summary 2)"

# The per-assembly result line ends the last failed test: the test host's captured output follows
# it, and a flake signature logged in there is not that test's exception.
expect host-output-after-the-assembly-result-is-not-the-last-test 1 "real: System.NullReferenceException: boom in AsyncResponse.IntegrationTests.Foo.Bar" \
  "  failed AsyncResponse.IntegrationTests.Foo.Bar (3s)\n  System.NullReferenceException: boom\n${dll} failed with 1 error(s) (3m 24s)\nExit code: 2\n  Standard output: warn: Microsoft.EntityFrameworkCore.Database.Command[0]\n        SQLite Error 5: 'database is locked'.\nTest run summary: Failed!\n  total: 10\n  failed: 1\n"

# ---- Round 65: the SQLite signature is scoped to the tests it excuses. ----
#
# The SQLite flow store serializes its in-process writers so they never see SQLITE_BUSY; a
# regression of exactly that guarantee prints this string from the store's OWN tests, and an
# unscoped signature retried it toward green on main.
expect sqlite-locked-in-the-sqlite-store-tests-is-real 1 "real: Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'. in AsyncResponse.Tests.SqliteFlowStateStoreTests.ConcurrentCheckpoints_NeverLoseARevision" \
  "  failed AsyncResponse.Tests.SqliteFlowStateStoreTests.ConcurrentCheckpoints_NeverLoseARevision (3s 40ms)\n  Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'.\n     at Microsoft.Data.Sqlite.SqliteException.ThrowExceptionForRC(Int32 rc, sqlite3 db)\nTest run summary: Failed!\n  total: 10\n  failed: 1\n"
# Another EF Core test of the same class is not a storm test either.
expect sqlite-locked-in-another-ef-core-test-is-real 1 "real: Microsoft.Data.Sqlite.SqliteException" \
  "  failed AsyncResponse.Tests.EFCoreDurableFlowStateStoreTests.EFCoreStore_RoundTripsState (1s)\n  Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'.\n"
# The jobs/logs API shape of the storm-test flake still earns its retry.
expect api-log-sqlite-locked-in-an-ef-core-storm-test 0 "flake: SQLite Error 5: 'database is locked'" \
  "\xEF\xBB\xBF${ts}\e[m\e[31mfailed\e[m AsyncResponse.Tests.EFCoreDurableFlowStateStoreTests.EFCoreStore_ConcurrentSaveLoadDeleteStorm_WithDbContextFactory \e[90m(40s)\e[m\n${ts}  from ${dll}\n${ts}\e[31m  Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'.\n$(api_summary 1)"
# Outside any failed-test block there is no test name to scope by: never a flake on its own.
expect sqlite-locked-outside-a-test-block-is-unmatched 2 "unmatched" \
  "Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'.\n"

# ---- Round 69: the sample apps a batch fixture waits for are the product. ----
#
# The shape of two real runs whose apps found their port taken: every test of the batch fails on the
# fixture, the runner prints the output it captured, app by app, and its summary comes last.
sut_block() { printf '%s' "failed AsyncResponse.IntegrationTests.KafkaTransportTests.Worker_RoundTrips (0ms)\n  from ${dll}\n  Xunit.MicrosoftTestingPlatform.XunitException: Collection fixture type 'AsyncResponse.IntegrationTests.BrokersBatchFixture' threw in InitializeAsync\n  ---- System.InvalidOperationException : SUT app '$1' $2\n  -------- $3\n    \n    ----- Inner Stack Trace -----\n    at AsyncResponse.IntegrationTests.IntegrationFixture.WireAppsAsync(String[] names) in /src/tests/IntegrationFixture.cs:line 184\n"; }
never_started="did not start: Stopped waiting for resource to become healthy because it failed to start."
app_line() { printf '%s' "  fail: AsyncResponse.IntegrationTests.AppHost.Resources.$1[0]\n        266: 2026-10-07T22:05:33.7320000Z $2\n"; }
port_taken="Unhandled exception. System.IO.IOException: Failed to bind to address http://127.0.0.1:32773: address already in use."
run_end() { printf '%s' "${dll} failed with $1 error(s) (1m 03s)\nExit code: ${3:-2}\n  Standard output: info: Aspire.Hosting.DistributedApplication[0]\n        Distributed application started. Press Ctrl+C to shut down.\n$2Test run summary: Failed!\n  total: $1\n  failed: $1\n"; }
rabbit_never_started="$(sut_block itest-app-rabbitmq "$never_started" "Aspire.Hosting.DistributedApplicationException : Stopped waiting for resource 'itest-app-rabbitmq'")"

# The finding: an app that crashes at start was retried until it came up.
expect sample-app-crashes-at-start 1 "real: SUT app 'itest-app-rabbitmq' did not come up" \
  "${rabbit_never_started}$(run_end 1 "$(app_line itest-app-rabbitmq "Unhandled exception. System.NullReferenceException: Object reference not set to an instance of an object.")")"
expect sample-app-refuses-the-reset 1 "real: SUT app 'itest-app-postgresql' did not come up" \
  "$(sut_block itest-app-postgresql "refused /test/reset: Response status code does not indicate success: 500 (Internal Server Error)." "System.Net.Http.HttpRequestException : 500")$(run_end 1 "")"
# The two runs were right to be retried: another process of the runner had the port.
expect sample-app-finds-its-port-taken 0 "flake: SUT app 'itest-app-rabbitmq' found its port taken" \
  "${rabbit_never_started}$(run_end 1 "$(app_line itest-app-rabbitmq "$port_taken")")"
expect api-log-sample-app-finds-its-port-taken 0 "flake: SUT app 'itest-app-rabbitmq' found its port taken" \
  "\xEF\xBB\xBF${ts}$(printf '%s' "${rabbit_never_started}$(run_end 1 "$(app_line itest-app-rabbitmq "$port_taken")")" | sed "s/\\\\n/\\\\n${ts}/g")Complete job name: integration-tests (brokers)\n"
# Somebody else's clash excuses nobody, not even an app whose name starts the same way.
expect sample-app-next-to-another-ones-port-clash 1 "real: SUT app 'itest-app-rabbitmq' did not come up" \
  "${rabbit_never_started}$(run_end 1 "$(app_line itest-app-rabbitmq-early-ack "$port_taken")$(app_line itest-app-rabbitmq "Unhandled exception. System.TimeoutException: boom")")"
# Nor does the clash of the first attempt excuse the second one, in the one log they share.
expect sample-app-port-clash-then-a-crash 1 "real: SUT app 'itest-app-rabbitmq' did not come up" \
  "${rabbit_never_started}$(run_end 1 "$(app_line itest-app-rabbitmq "$port_taken")")${rabbit_never_started}$(run_end 1 "")"
# A container that does not come up carries no app's name, and stays a flake.
expect container-that-does-not-start 0 "flake: Fixture' threw in InitializeAsync" \
  "failed AsyncResponse.IntegrationTests.KafkaTransportTests.Worker_RoundTrips (0ms)\n  Xunit.MicrosoftTestingPlatform.XunitException: Collection fixture type 'AsyncResponse.IntegrationTests.BrokersBatchFixture' threw in InitializeAsync\n  ---- Aspire.Hosting.DistributedApplicationException : Dependency resource 'pubsub' failed to start.\n$(run_end 1 "")"
expect sample-app-named-outside-a-test-block 1 "real: SUT app 'itest-app-sqs' did not come up" \
  "Collection fixture type 'AsyncResponse.IntegrationTests.CloudBatchFixture' threw in InitializeAsync\n  SUT app 'itest-app-sqs' did not start: boom\n"

# A test host that dies takes the unfinished tests with it, and no block says so. The AOT leg runs four
# batches in one host, so a flake in an earlier one can stand next to it.
expect fixture-flake-then-the-test-host-dies 1 "real: Exit code: 134" \
  "  failed AsyncResponse.IntegrationTests.Boot.Baz\n  Xunit.Sdk.TestPipelineException: Class fixture type 'XFixture' threw in InitializeAsync\npassed AsyncResponse.IntegrationTests.Ok (1ms)\nStack overflow.\n   at AsyncResponse.ReflectionExtensions.ResolveType(System.String)\n$(run_end 1 "" 134)"
# Windows ends a crashed process with a negative code. This one is its stack overflow.
expect ef-core-storm-flake-then-the-test-host-dies-on-windows 1 "real: Exit code: -1073741571" \
  "failed AsyncResponse.Tests.EFCoreDurableFlowStateStoreTests.EFCoreStore_ConcurrentSaveLoadDeleteStorm_WithScopedDbContext (41s 12ms)\n  Microsoft.Data.Sqlite.SqliteException : SQLite Error 5: 'database is locked'.\n$(run_end 1 "" -1073741571)"
# A runner that goes away takes the test host with it. The host's exit code then says nothing about the
# product, but a test that had failed before still does.
runner_lost="##[error]The runner has received a shutdown signal. This can happen when the runner service is stopped, or a manually started runner is canceled.\n"
expect runner-lost-with-the-test-host 0 "flake: The runner has received a shutdown signal" \
  "passed AsyncResponse.IntegrationTests.Ok (1ms)\nExit code: 143\n${runner_lost}"
expect runner-lost-after-a-test-had-failed 1 "real: System.NullReferenceException: boom in AsyncResponse.IntegrationTests.Foo.Bar" \
  "failed AsyncResponse.IntegrationTests.Foo.Bar (3s)\n  System.NullReferenceException: boom\nExit code: 143\n${runner_lost}"

code=0
"$classifier" "$work/does-not-exist.log" > "$work/missing.out" || code=$?
if [ "$code" != 3 ] || [ "$(cat "$work/missing.out")" != "unreadable" ]; then
  report "FAIL missing-log: expected exit 3 'unreadable', got exit $code '$(defused "$(cat "$work/missing.out")")'"
  failures=$((failures + 1))
else
  report "ok   missing-log"
fi

# What this script has printed is no evidence of anything, and neither is what a failing case prints.
for evidence in "error CS1002: ; expected" "Fixture' threw in InitializeAsync" "SUT app 'itest-app' did not start" "The runner has received a shutdown signal"; do
  (expect a-case-that-fails 9 "flake: $evidence" "$evidence\n" > /dev/null)
done
if [ "$(grep -c '^FAIL a-case-that-fails' "$own_output")" != 4 ]; then
  echo "FAIL own-output: the four cases meant to fail did not"
  failures=$((failures + 1))
fi
code=0
"$classifier" "$own_output" > "$work/own.out" || code=$?
if [ "$code" != 2 ]; then
  echo "FAIL own-output: this script printed something the classifier takes for evidence: $(defused "$(cat "$work/own.out")")"
  failures=$((failures + 1))
else
  echo "ok   own-output"
fi

if [ "$failures" -ne 0 ]; then
  echo "$failures classifier self-test(s) failed"
  exit 1
fi
echo "all classifier self-tests passed"
