#!/bin/sh

# Copyright The kslip Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eu

export HOME=/tmp GOCACHE=/tmp/go-cache GOPATH=/tmp/go GIT_TERMINAL_PROMPT=0
export GIT_ALLOW_PROTOCOL=http:https GIT_NO_REPLACE_OBJECTS=1
report() { printf '%s\n' "$1" > /dev/termination-log; }
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"

if ! git init -q --template= ||
   ! git -c http.followRedirects=false fetch -q --no-tags -- "$KSLIP_REPOSITORY" "refs/heads/$KSLIP_CANDIDATE_BRANCH" ||
   ! test "$(git rev-parse FETCH_HEAD)" = "$KSLIP_CANDIDATE_COMMIT" ||
   ! git merge-base --is-ancestor "$KSLIP_BASE_COMMIT" "$KSLIP_CANDIDATE_COMMIT" ||
   ! git checkout -q --detach "$KSLIP_CANDIDATE_COMMIT"; then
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
