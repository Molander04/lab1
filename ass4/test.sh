#!/usr/bin/env bash
# Run the Raft tests. Uses local Go if installed, otherwise podman or docker.
#
#   ./test.sh 2A            run the 2A tests once
#   ./test.sh 2A 10         run them 10 times
#   ./test.sh 2B 1 -race    run once with the race detector
#   ./test.sh .             run everything
#   ./test.sh TestBackup2B  run a single test
#
# Repeated runs go several at a time; set JOBS=1 to run them one by one (do that
# if a failure looks timing related). Full output is kept in .testlogs/.
set -euo pipefail
cd "$(dirname "$0")"

if ! command -v go >/dev/null; then
    image=docker.io/library/golang:1.26-bookworm
    if command -v podman >/dev/null; then
        run=(podman run --userns=keep-id)
    elif command -v docker >/dev/null; then
        run=(docker run --user "$(id -u):$(id -g)")
    else
        echo "Install Go, podman or docker first." >&2
        exit 1
    fi
    exec "${run[@]}" --rm --init --security-opt label=disable \
        -e HOME=/tmp -e GOCACHE=/tmp/go-build -e JOBS -v "$PWD:/lab" -w /lab "$image" ./test.sh "$@"
fi

pattern=${1:?usage: ./test.sh <2A|2B|2C|2D|.|TestName> [runs] [-race]}
runs=${2:-1}
race=${3:-}
jobs=${JOBS:-$(( $(nproc) / 4 ))}
if (( jobs < 1 )); then jobs=1; fi

mkdir -p .testlogs
logs=$(mktemp -d ".testlogs/$(date +%H%M%S)-XXXX")
bin=$PWD/$logs/raft.test
(cd 6.5840/src/raft && go test ${race:+"$race"} -c -o "$bin" .)

one() { # run number
    local log="$logs/run$1.log" status=PASS
    "$bin" -test.run "$pattern" -test.timeout 20m >"$log" 2>&1 || status=FAIL
    if ! grep -q '^PASS$' "$log" || grep -q 'no tests to run' "$log"; then status=FAIL; fi
    if [ "$runs" = 1 ]; then cat "$log"; fi
    echo "run $1: $status  (ass4/$log)"
    [ $status = PASS ]
}
export -f one
export logs bin pattern runs

seq "$runs" | xargs -P "$jobs" -I{} bash -c 'one {}' || { echo "FAILED"; exit 1; }
echo "ALL $runs RUN(S) PASSED"
