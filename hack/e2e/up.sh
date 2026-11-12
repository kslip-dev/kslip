#!/usr/bin/env bash

# Copyright The Slipway Authors.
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

# Creates the end-to-end cluster and installs kagent, Agent Substrate,
# Temporal, the test Git server and Slipway. Running it again brings the
# cluster up to date.
#
# `make e2e-up` supplies the environment this script reads.

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.." >/dev/null

: "${KIND:?}" "${HELM:?}" "${KAGENT:?}" "${KIND_CLUSTER:?}" "${KIND_NODE_IMAGE:?}" "${KUBECONFIG:?}" "${IMG:?}"
container_tool=${CONTAINER_TOOL:-docker}

# The kagent installer runs helm and kubectl by name.
PATH="$(dirname "${HELM}"):${PATH}"
export PATH

echo "==> Cluster ${KIND_CLUSTER}"
if "${KIND}" get clusters 2>/dev/null | grep -qx "${KIND_CLUSTER}"; then
  "${KIND}" export kubeconfig --name "${KIND_CLUSTER}" --kubeconfig "${KUBECONFIG}"
else
  "${KIND}" create cluster --name "${KIND_CLUSTER}" --image "${KIND_NODE_IMAGE}" \
    --config test/e2e/kind-config.yaml --kubeconfig "${KUBECONFIG}" --wait 120s
fi

echo "==> kagent and Agent Substrate"
# The installer also creates the certificate authority, the object store
# credentials and the PostgreSQL database that kagent and Agent Substrate need.
# It requires a model provider key; the tests bring their own model.
installer_config=$(mktemp)
trap 'rm -f "${installer_config}"' EXIT
cat > "${installer_config}" <<EOF
install:
  kagent:
    valuesFiles: ["${PWD}/test/e2e/kagent-values.yaml"]
EOF
OPENAI_API_KEY=unused "${KAGENT}" --config "${installer_config}" install --namespace kagent
kubectl --namespace kagent rollout status deployment/kagent-controller --timeout=5m

echo "==> Temporal"
kubectl create namespace slipway-system --dry-run=client --output=yaml | kubectl apply -f -
kubectl --namespace slipway-system apply -f test/e2e/temporal.yaml
kubectl --namespace slipway-system rollout status deployment/temporal --timeout=3m

echo "==> Test Git server"
git_image=slipway-e2e-git:dev
"${container_tool}" build --tag "${git_image}" test/e2e/git
"${KIND}" load docker-image "${git_image}" --name "${KIND_CLUSTER}"
kubectl --namespace slipway-system apply -f test/e2e/git/deployment.yaml
kubectl --namespace slipway-system rollout restart deployment/slipway-e2e-git
kubectl --namespace slipway-system rollout status deployment/slipway-e2e-git --timeout=3m

echo "==> Slipway"
"${container_tool}" build --tag "${IMG}" .
"${KIND}" load docker-image "${IMG}" --name "${KIND_CLUSTER}"
"${HELM}" upgrade --install slipway charts/slipway \
  --namespace slipway-system --create-namespace \
  --set image.repository="${IMG%:*}" --set image.tag="${IMG##*:}" \
  --values test/e2e/slipway-values.yaml \
  --wait --timeout 5m
# The image keeps its tag across builds, so restart to run the one just loaded.
kubectl --namespace slipway-system rollout restart deployment/slipway-controller deployment/slipway-worker
for component in controller worker; do
  kubectl --namespace slipway-system rollout status "deployment/slipway-${component}" --timeout=5m
done

echo "==> Ready. Run 'make test-e2e'."
