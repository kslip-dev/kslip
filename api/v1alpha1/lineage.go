/*
Copyright The kslip Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"strings"

	"k8s.io/apimachinery/pkg/types"
)

// MaxLeaseHolderLength is the maximum length of PathLease.spec.holder.
const MaxLeaseHolderLength = 253

// FormatLeaseHolder builds a readable, UID-unique PathLease holder identifier
// within MaxLeaseHolderLength.
func FormatLeaseHolder(kind, name string, uid types.UID, suffix string) string {
	tail := "/" + string(uid)
	if suffix != "" {
		tail += "/" + suffix
	}
	prefix := kind + "/"
	maxName := MaxLeaseHolderLength - len(prefix) - len(tail)
	if maxName <= 0 {
		h := prefix + strings.TrimPrefix(tail, "/")
		if len(h) > MaxLeaseHolderLength {
			return h[:MaxLeaseHolderLength]
		}
		return h
	}
	if len(name) > maxName {
		name = name[:maxName]
	}
	return prefix + name + tail
}

// LeaseHolderMatches reports whether holder equals expected, or equals
// legacyName when the lease UID is already matched.
func LeaseHolderMatches(holder, expected, legacyName string, uidMatched bool) bool {
	return holder == expected || (uidMatched && holder == legacyName)
}

// Standard lineage labels stamped on controller-created kslip resources.
const (
	// LabelOwnerKind holds the Kubernetes Kind of the controller resource that
	// created a child WorkflowRun, WorkflowBacklog, or PathLease.
	LabelOwnerKind = "kslip.dev/owner-kind"
	// LabelOwnerName holds the name of the owning resource when it is a valid
	// Kubernetes label value.
	LabelOwnerName = "kslip.dev/owner-name"
	// LabelBacklogName holds the owning WorkflowBacklog name on child WorkflowRuns.
	LabelBacklogName = "kslip.dev/backlog-name"
	// LabelScheduleName holds the owning WorkflowSchedule name on child WorkflowRuns.
	LabelScheduleName = "kslip.dev/schedule-name"
	// LabelDispatchName holds the owning WorkflowDispatch name on spawned
	// WorkflowBacklogs and their child WorkflowRuns.
	LabelDispatchName = "kslip.dev/dispatch-name"
)

// Standard ownership and dispatch annotations stamped on controller-created resources.
const (
	// AnnotationWorkflowRun holds the owning WorkflowRun name on controller-created PathLeases.
	AnnotationWorkflowRun = "kslip.dev/workflow-run"
	// AnnotationDispatchSourceRun holds the source WorkflowRun name on dispatched WorkflowBacklogs.
	AnnotationDispatchSourceRun = "kslip.dev/dispatch-source-run"
	// AnnotationDispatchSourceUID holds the source WorkflowRun UID on dispatched WorkflowBacklogs.
	AnnotationDispatchSourceUID = "kslip.dev/dispatch-source-uid"
	// AnnotationDispatchKey holds the deduplication key on dispatched WorkflowBacklogs.
	AnnotationDispatchKey = "kslip.dev/dispatch-key"
	// AnnotationRequestedAgentSet holds the requested specialist AgentSet name on dispatched WorkflowBacklogs.
	AnnotationRequestedAgentSet = "kslip.dev/requested-agentset"
	// AnnotationDispatchFallback is set to "true" when WorkflowDispatch routes an item via fallbackToDefaultAgentSet.
	AnnotationDispatchFallback = "kslip.dev/dispatch-fallback"
)
