#!/bin/sh
set -eu

export HOME=/tmp GOCACHE=/tmp/go-cache GOPATH=/tmp/go GIT_TERMINAL_PROMPT=0
export GIT_ALLOW_PROTOCOL=http:https GIT_NO_REPLACE_OBJECTS=1
report() { printf '%s\n' "$1" > /dev/termination-log; }
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"

if ! git init -q --template= ||
   ! git -c http.followRedirects=false fetch -q --no-tags -- "$SLIPWAY_REPOSITORY" "refs/heads/$SLIPWAY_CANDIDATE_BRANCH" ||
   ! test "$(git rev-parse FETCH_HEAD)" = "$SLIPWAY_CANDIDATE_COMMIT" ||
   ! git merge-base --is-ancestor "$SLIPWAY_BASE_COMMIT" "$SLIPWAY_CANDIDATE_COMMIT" ||
   ! git checkout -q --detach "$SLIPWAY_CANDIDATE_COMMIT"; then
  report "could not check out the exact candidate on its recorded base"
  exit 2
fi

if test -L internal || test -L internal/consumer || ! test -d internal/consumer || ! test -f go.mod; then
  report "candidate is missing its Go module or internal/consumer package"
  exit 1
fi
# Run the verifier's copy of the tests with the candidate implementation.
find internal/consumer -maxdepth 1 -name '*_test.go' -delete
cp /verify/consumer_contract_test.go.txt internal/consumer/factory_contract_test.go
result=0
go test -json -count=1 -run '^TestFactory' ./internal/consumer > "$scratch/tests.json" || result=$?
cat "$scratch/tests.json"
verdict=0
/verify/check "$scratch/tests.json" || verdict=$?
if [ "$verdict" -eq 1 ]; then
  report "candidate failed a delivery contract test"
  exit 1
fi
if [ "$verdict" -ne 0 ] || [ "$result" -ne 0 ]; then
  report "verifier did not complete all delivery contract tests"
  exit 2
fi
