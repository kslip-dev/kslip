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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// WorkflowDispatchConditionReady reports whether the dispatch rule is active and valid.
const WorkflowDispatchConditionReady = "Ready"

// WorkflowDispatchSource selects completed WorkflowRuns whose step output supplies
// items to fan out into independent WorkflowBacklogs.
// +kubebuilder:validation:XValidation:rule="has(self.scheduleName)||has(self.backlogName)||has(self.selector)",message="set a source"
// +kubebuilder:validation:XValidation:rule="!(has(self.scheduleName)&&(has(self.backlogName)||has(self.selector)))",message="one source"
// +kubebuilder:validation:XValidation:rule="!(has(self.backlogName)&&has(self.selector))",message="one source"
type WorkflowDispatchSource struct {
	// ScheduleName selects WorkflowRuns controlled by the named WorkflowSchedule in
	// the dispatch's namespace. Mutually exclusive with backlogName and selector.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ScheduleName string `json:"scheduleName,omitempty"`
	// BacklogName selects WorkflowRuns controlled by the named WorkflowBacklog in
	// the dispatch's namespace. Mutually exclusive with scheduleName and selector.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	BacklogName string `json:"backlogName,omitempty"`
	// Selector matches WorkflowRuns in the dispatch's namespace by label.
	// Mutually exclusive with scheduleName and backlogName.
	// +optional
	Selector *metav1.LabelSelector `json:"selector,omitempty"`
	// Step names the WorkflowRun step whose JSON output contains the items array.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Step string `json:"step"`
	// ItemsField names the top-level JSON array field in the step output.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	ItemsField string `json:"itemsField"`
}

// WorkflowDispatchSpec declares an event-driven fan-out rule that watches succeeded
// WorkflowRuns and spawns parallel WorkflowBacklogs routed to target AgentSets.
// +kubebuilder:validation:XValidation:rule="has(self.repository)==has(self.targetBranch)",message="set repository with targetBranch"
// +kubebuilder:validation:XValidation:rule="!(has(self.scope)&&has(self.repository))",message="set at most one of scope and repository"
// +kubebuilder:validation:XValidation:rule="!has(self.gitCredentialsSecretRef)||has(self.repository)",message="credentials need repo"
// +kubebuilder:validation:XValidation:rule="!has(self.readsField)||has(self.scope)||has(self.repository)",message="needs scope or repo"
// +kubebuilder:validation:XValidation:rule="!has(self.writesField)||has(self.scope)||has(self.repository)",message="needs scope or repo"
// +kubebuilder:validation:XValidation:rule="!has(self.modeField)||has(self.scope)||has(self.repository)",message="needs scope or repo"
type WorkflowDispatchSpec struct {
	// Source identifies the upstream WorkflowRuns and output array to fan out.
	Source WorkflowDispatchSource `json:"source"`
	// DefaultAgentSet names the AgentSet in the dispatch's namespace used when
	// agentSetField is unset or when fallbackToDefaultAgentSet applies.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	DefaultAgentSet string `json:"defaultAgentSet"`
	// AgentSetField names an optional string field on each item selecting a target
	// AgentSet in the same namespace.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	AgentSetField string `json:"agentSetField,omitempty"`
	// FallbackToDefaultAgentSet routes an item to defaultAgentSet when the AgentSet
	// named by agentSetField does not exist or has zero bound replicas. Defaults to true.
	// +optional
	FallbackToDefaultAgentSet *bool `json:"fallbackToDefaultAgentSet,omitempty"`
	// DedupeKeyField names an optional field on each item used to avoid spawning
	// duplicate active or paused WorkflowBacklogs for the same key.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	DedupeKeyField string `json:"dedupeKeyField,omitempty"`
	// ItemNameField names an optional string field on each item used to derive the
	// WorkflowBacklog item name.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	ItemNameField string `json:"itemNameField,omitempty"`
	// Recipe selects an immutable ConfigMap recipe instantiated by each spawned
	// WorkflowBacklog.
	Recipe WorkflowRecipeReference `json:"recipe"`
	// Inputs supplies static base recipe parameters merged with inputMappings.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	Inputs map[string]WorkflowRecipeInput `json:"inputs,omitempty"`
	// InputMappings maps recipe input parameter names to top-level JSON field names
	// read from each dispatched item object.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	InputMappings map[string]string `json:"inputMappings,omitempty"`
	// ReadsField names an optional field on each item supplying PathLease read
	// patterns (a JSON string array or single string) that override the recipe's reads.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	ReadsField string `json:"readsField,omitempty"`
	// WritesField names an optional field on each item supplying PathLease write
	// patterns (a JSON string array or single string) that override the recipe's writes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	WritesField string `json:"writesField,omitempty"`
	// ModeField names an optional string field on each item supplying the PathLease
	// mode (Ordered or Exclusive) that overrides the recipe's mode.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	ModeField string `json:"modeField,omitempty"`
	// Scope identifies an optional non-Git PathLease domain passed to spawned
	// WorkflowBacklogs. Mutually exclusive with repository.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`
	Scope string `json:"scope,omitempty"`
	// Repository is an optional HTTP or HTTPS Git remote passed to spawned
	// WorkflowBacklogs.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Repository string `json:"repository,omitempty"`
	// GitCredentialsSecretRef names a Secret in the dispatch's namespace holding
	// an HTTP Authorization header for Repository.
	// +optional
	GitCredentialsSecretRef *GitCredentialsReference `json:"gitCredentialsSecretRef,omitempty"`
	// TargetBranch names the Git branch passed to repository-backed backlogs.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	TargetBranch string `json:"targetBranch,omitempty"`
	// RepairAttempts sets the retry budget on each spawned WorkflowBacklogItem.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3
	RepairAttempts int32 `json:"repairAttempts,omitempty"`
	// TransientRetries sets the transient infrastructure retry budget on each
	// spawned WorkflowBacklogItem.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=5
	TransientRetries int32 `json:"transientRetries,omitempty"`
	// TransientBackoffSeconds sets the delay before starting a transient retry on
	// each spawned WorkflowBacklogItem.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	TransientBackoffSeconds *int32 `json:"transientBackoffSeconds,omitempty"`
	// BacklogTimeoutSeconds sets timeoutSeconds on each spawned WorkflowBacklog.
	// Defaults to 3600 seconds.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	BacklogTimeoutSeconds int32 `json:"backlogTimeoutSeconds,omitempty"`
	// MaxConcurrent limits simultaneously active owned WorkflowBacklogs.
	// Defaults to 4 (max 32).
	// +optional
	// +kubebuilder:default=4
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=32
	MaxConcurrent int32 `json:"maxConcurrent,omitempty"`
	// MaxItemsPerRun caps items fanned out from a single source WorkflowRun.
	// Defaults to 8 (max 16).
	// +optional
	// +kubebuilder:default=8
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16
	MaxItemsPerRun int32 `json:"maxItemsPerRun,omitempty"`
	// HistoryLimit retains this many terminal owned WorkflowBacklogs before pruning
	// older ones. Paused backlogs are excluded from pruning. Defaults to 20 (max 50).
	// +optional
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	HistoryLimit int32 `json:"historyLimit,omitempty"`
	// Suspend pauses dispatching new WorkflowBacklogs while preserving active runs.
	// +optional
	// +kubebuilder:default=false
	Suspend bool `json:"suspend,omitempty"`
}

// WorkflowDispatchSourceRun summarizes the latest processed upstream WorkflowRun.
type WorkflowDispatchSourceRun struct {
	RunName    string    `json:"runName"`
	RunUID     types.UID `json:"runUID,omitempty"`
	Dispatched int32     `json:"dispatched"`
	Skipped    int32     `json:"skipped"`
	// Truncated counts items omitted because the source run emitted more than maxItemsPerRun items.
	// +optional
	Truncated int32 `json:"truncated,omitempty"`
	// ProcessedAt records when the controller processed this source run.
	// +optional
	ProcessedAt *metav1.Time `json:"processedAt,omitempty"`
}

// WorkflowDispatchStatus reports active dispatches, paused backlogs, counters, and processed source UIDs.
type WorkflowDispatchStatus struct {
	// ObservedGeneration is the generation of the dispatch this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// ActiveBacklogs lists the names of active owned WorkflowBacklogs counting toward maxConcurrent.
	// +listType=atomic
	// +optional
	ActiveBacklogs []string `json:"activeBacklogs,omitempty"`
	// PausedBacklogs lists the names of paused owned WorkflowBacklogs awaiting operator action.
	// Paused backlogs retain their deduplication keys and are excluded from history pruning.
	// +listType=atomic
	// +optional
	PausedBacklogs []string `json:"pausedBacklogs,omitempty"`
	// DispatchedRuns counts the total source WorkflowRuns processed by this dispatch.
	// +optional
	DispatchedRuns int64 `json:"dispatchedRuns,omitempty"`
	// DispatchedItems counts the total WorkflowBacklogs created by this dispatch.
	// +optional
	DispatchedItems int64 `json:"dispatchedItems,omitempty"`
	// ProcessedRunUIDs retains a bounded list of recent processed source WorkflowRun UIDs.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=50
	// +optional
	ProcessedRunUIDs []types.UID `json:"processedRunUIDs,omitempty"`
	// ProcessedThrough records the completion timestamp of the oldest source
	// WorkflowRun evicted from ProcessedRunUIDs.
	// +optional
	ProcessedThrough *metav1.Time `json:"processedThrough,omitempty"`
	// ProcessedThroughUID breaks ties for source WorkflowRuns that finished at
	// ProcessedThrough.
	// +optional
	ProcessedThroughUID types.UID `json:"processedThroughUID,omitempty"`
	// LastSourceRun summarizes the latest processed upstream WorkflowRun.
	// +optional
	LastSourceRun *WorkflowDispatchSourceRun `json:"lastSourceRun,omitempty"`
	// Conditions report dispatch readiness.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// WorkflowDispatch watches succeeded WorkflowRuns and fans out items from a step's
// JSON output into parallel WorkflowBacklogs routed to target AgentSets.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:selectablefield:JSONPath=".spec.defaultAgentSet"
// +kubebuilder:selectablefield:JSONPath=".spec.repository"
// +kubebuilder:printcolumn:name="DefaultTeam",type=string,JSONPath=".spec.defaultAgentSet"
// +kubebuilder:printcolumn:name="Dispatched",type=integer,JSONPath=".status.dispatchedItems"
// +kubebuilder:printcolumn:name="Suspend",type=boolean,JSONPath=".spec.suspend"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type WorkflowDispatch struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              WorkflowDispatchSpec   `json:"spec"`
	Status            WorkflowDispatchStatus `json:"status,omitzero"`
}

// WorkflowDispatchList lists WorkflowDispatches.
// +kubebuilder:object:root=true
type WorkflowDispatchList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkflowDispatch `json:"items"`
}
