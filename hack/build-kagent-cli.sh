#!/usr/bin/env bash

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

# Builds the kagent CLI from the kagent module version in go.mod.
#
# The CLI installs the kagent and Agent Substrate charts of the versions it
# was built for, so building it from the module kslip compiles against
# installs the kagent release kslip is written for.
#
# Usage: build-kagent-cli.sh <output> <kagent chart version>

set -o errexit
set -o nounset
set -o pipefail

output=$1
version=$2
case "${output}" in
  /*) ;;
  *) output="$(pwd)/${output}" ;;
esac

cd "$(dirname "${BASH_SOURCE[0]}")/.." >/dev/null

module=github.com/kagent-dev/kagent/go
go mod download "${module}"
source=$(go list -m -f '{{.Dir}}' "${module}")

# Build inside the kagent module, so its own dependency versions apply,
# including the Agent Substrate release it replaces go.ate.dev/substrate with.
cd "${source}"
substrate=$(go list -m -f '{{.Replace.Version}}' go.ate.dev/substrate)
package=${module}/core/internal/version
CGO_ENABLED=0 go build \
  -ldflags "-X ${package}.Version=${version} -X ${package}.SubstrateVersion=${substrate#v}" \
  -o "${output}" ./core/cli/cmd/kagent

echo "Built the kagent CLI for kagent ${version} and Agent Substrate ${substrate#v}."
