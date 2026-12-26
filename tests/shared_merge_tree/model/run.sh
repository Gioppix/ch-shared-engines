#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
    echo "Usage: $0 path/to/tla2tools.jar build-directory" >&2
    exit 2
fi

jar=$(realpath -e "$1")
mkdir -p "$2"
run=$(mktemp -d "$2/tlc.XXXXXXXX")
src=$(dirname "${BASH_SOURCE[0]}")
cp "$src"/{Environment.tla,FailureWindows.tla,FailureWindows.cfg} "$run/"
cd "$run"
echo "Logs in $PWD"

check()
{
    local fault=$1 expected_status=$2 expected_message=$3
    local status=0 log="test_$1.log"
    sed "s/${4:-Fault} = \"None\"/${4:-Fault} = \"$fault\"/" FailureWindows.cfg > "$fault.cfg"
    java -Xmx768m -XX:ActiveProcessorCount=2 -XX:+UseParallelGC -Djava.io.tmpdir="$PWD" \
        -jar "$jar" -workers 1 -noGenerateSpecTE -config "$fault.cfg" FailureWindows.tla > "$log" 2>&1 || status=$?

    if [[ $status != "$expected_status" ]] || ! grep -Fq "$expected_message" "$log"; then
        echo "Unexpected TLC result for $fault (exit $status), see $PWD/$log" >&2
        exit 1
    fi

    echo "$fault  $expected_message"
    grep '^[0-9]* states generated,' "$log"
}

check None 0 'Model checking completed. No error has been found.'
check ReconnectProbe 12 'Invariant NoCallbackWitness is violated' Probe
check RestartProbe 12 'Invariant NoCallbackWitness is violated' Probe
check CrashProbe 12 'Invariant NoCallbackWitness is violated' Probe
check RevokeAck 12 'Invariant AckWasPublished is violated'
check LostWorker 12 'Invariant CallbackRouting is violated'
check ExpiredCommit 12 'Invariant SessionWasLive is violated'
check Rollback 12 'Invariant ActiveHasBlob is violated'
check Unfenced 12 'Invariant ActiveHasBlob is violated'
check FastClock 12 'Invariant PinHasBlob is violated'
check StaleReader 12 'Invariant NoMissingRead is violated'
check OneSweep 13 'Temporal property EventuallyCollected was violated'
