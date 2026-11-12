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

# Prints the state of the end-to-end cluster: what a failed run needs to be
# understood from its log alone.

set -o nounset

section() {
  echo
  echo "==> $*"
}

# show runs a command and keeps going when it fails, so one missing resource
# does not hide the rest.
show() {
  "$@" 2>&1 || true
}

section "Nodes"
show kubectl get nodes --output wide

section "Pods"
show kubectl get pods --all-namespaces --output wide

section "Pods that are not running"
show kubectl get pods --all-namespaces --field-selector 'status.phase!=Running,status.phase!=Succeeded' --output wide
for namespace in kagent ate-system slipway-system podcertificate-controller-system; do
  for pod in $(kubectl get pods --namespace "${namespace}" \
    --field-selector 'status.phase!=Running,status.phase!=Succeeded' --output name 2>/dev/null); do
    section "Describe ${namespace}/${pod}"
    show kubectl describe --namespace "${namespace}" "${pod}"
  done
done

section "AgentClaims"
show kubectl get agentclaims --all-namespaces --output yaml

section "kagent Agents"
show kubectl get agents.api.kagent.dev --all-namespaces --output yaml

section "kagent Harnesses and ModelConfigs"
show kubectl get harnesses.api.kagent.dev,modelconfigs.api.kagent.dev --all-namespaces

section "Slipway controller log"
show kubectl logs --namespace slipway-system deployment/slipway-controller --tail=300

section "Slipway worker log"
show kubectl logs --namespace slipway-system deployment/slipway-worker --tail=300

section "Temporal log"
show kubectl logs --namespace slipway-system deployment/temporal --tail=300

section "Test Git server log"
show kubectl logs --namespace slipway-system deployment/slipway-e2e-git --tail=300

section "kagent controller log"
show kubectl logs --namespace kagent deployment/kagent-controller --tail=400

section "Events"
show kubectl get events --all-namespaces --sort-by=.lastTimestamp
