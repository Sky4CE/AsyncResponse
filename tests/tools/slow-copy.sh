#!/usr/bin/env bash
# Makes a copy of this working tree in which threads are late, as they are on a busy machine. A unit test that moves
# the virtual clock before the code under test has got as far as the test believes fails there within minutes. On a
# fast machine it passes a thousand times, and then turns CI red.
#
# Usage: tests/tools/slow-copy.sh <new directory>
#
# The copy differs in this, each only as far as the environment of the test run asks for it:
#   SLOW_CLOCK_PERCENT   so many in a hundred reads of the virtual clock, and timers set on it, come late (default 0)
#   SLOW_CLOCK_MS        by this much (default 60), the first 200 of each clock: hundreds more would only use up a
#                        test's 30 seconds
#   SLOW_START_MS        whatever the library starts with Task.Run begins this much later (default 0)
# And the test harness, which waits half a second of real time for the code under test to come to rest, waits ten.
#
# Build it, then run the classes in question a few times rather than the whole suite once:
#   dotnet build tests/AsyncResponse.Tests/AsyncResponse.Tests.csproj -c Release -f net10.0
#   SLOW_CLOCK_PERCENT=30 dotnet run --project tests/AsyncResponse.Tests -c Release -f net10.0 --no-build -- --filter-class '*Subscriber*'
#
# What fails only in the copy waits for the wrong thing: let the test wait until the handler has begun, or until the
# timer it wants to reach is set (VirtualClockSteps), and not for the first sign of progress.
set -euo pipefail

if [ $# -ne 1 ] || [ -e "$1" ]; then
    echo "usage: $0 <new directory>" >&2
    exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
git clone --quiet "$root" "$1"
copy=$(cd "$1" && pwd)

# What is not committed yet as well: that is usually what is in question.
cd "$root"
{ git diff --name-only -z HEAD; git ls-files -z --others --exclude-standard; } | while IFS= read -r -d '' file; do
    if [ -e "$file" ]; then
        mkdir -p "$copy/$(dirname "$file")"
        cp -p "$file" "$copy/$file"
    else
        rm -f "$copy/$file"
    fi
done
cd "$copy"

# insert <file> <regular expression> <text>: puts the text behind what the expression finds, or says what has changed.
insert() {
    FIND=$2 TEXT=$3 perl -0pi -e '$found = s/($ENV{FIND})/$1$ENV{TEXT}/; END { $? = 1 unless $found }' "$1" || {
        echo "slow-copy.sh: '$2' is not in $1 any more. Adapt this script." >&2
        exit 1
    }
}

clock=src/AsyncResponse.Testing/VirtualTimeProvider.cs
insert "$clock" 'private long _sequence;\n' '
    private static readonly int LatePercent = int.TryParse(Environment.GetEnvironmentVariable("SLOW_CLOCK_PERCENT"), out var percent) ? percent : 0;
    private static readonly int LateMilliseconds = int.TryParse(Environment.GetEnvironmentVariable("SLOW_CLOCK_MS"), out var milliseconds) ? milliseconds : 60;

    private int _cameLate;

    // Not the thread that moves the clock: that one must not wait for itself.
    private void ComeLate()
    {
        if (LatePercent > 0 && !Monitor.IsEntered(_advanceGate) && !Monitor.IsEntered(_gate)
            && Random.Shared.Next(100) < LatePercent && Interlocked.Increment(ref _cameLate) <= 200)
            Thread.Sleep(LateMilliseconds);
    }
'
insert "$clock" 'DateTimeOffset GetUtcNow\(\)\s*\{\n' '        ComeLate();
'
insert "$clock" 'long GetTimestamp\(\)\s*\{\n' '        ComeLate();
'
insert "$clock" 'bool Change\(TimeSpan dueTime, TimeSpan period\)\s*\{\n' '            _owner.ComeLate();
'

insert src/AsyncResponse.Testing/AsyncResponseTestHarness.cs 'SettleGrace[^=\n]*= TimeSpan\.FromMilliseconds\(500' ' * 20'

cat > src/AsyncResponse.Core/LateStart.cs <<'EOF'
namespace AsyncResponse;

internal static class LateStart
{
    private static readonly int Milliseconds = int.TryParse(Environment.GetEnvironmentVariable("SLOW_START_MS"), out var milliseconds) ? milliseconds : 0;

    public static Task Run(Func<Task> work, CancellationToken token = default)
        => Milliseconds == 0 ? Task.Run(work, token) : Task.Run(async () => { await Task.Delay(Milliseconds).ConfigureAwait(false); await work().ConfigureAwait(false); }, token);

    public static Task<T> Run<T>(Func<Task<T>> work, CancellationToken token = default)
        => Milliseconds == 0 ? Task.Run(work, token) : Task.Run(async () => { await Task.Delay(Milliseconds).ConfigureAwait(false); return await work().ConfigureAwait(false); }, token);

    public static Task Run(Action work, CancellationToken token = default)
        => Milliseconds == 0 ? Task.Run(work, token) : Task.Run(async () => { await Task.Delay(Milliseconds).ConfigureAwait(false); work(); }, token);

    public static Task<T> Run<T>(Func<T> work, CancellationToken token = default)
        => Milliseconds == 0 ? Task.Run(work, token) : Task.Run(async () => { await Task.Delay(Milliseconds).ConfigureAwait(false); return work(); }, token);
}
EOF
grep -rlE '(^|[^[:alnum:]_.])Task\.Run\(' --include='*.cs' src/AsyncResponse.Core src/Channels src/Transports \
    | grep -v '/LateStart\.cs$' \
    | while IFS= read -r file; do
        perl -pi -e 's/(?<![\w.])Task\.Run\(/global::AsyncResponse.LateStart.Run(/g unless m{^\s*//}' "$file"
    done

echo "The slow copy is in $copy. Build and run it as the head of this script says."
