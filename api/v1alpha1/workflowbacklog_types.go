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

// WorkflowRecipeReference selects a recipe document in an immutable ConfigMap.
type WorkflowRecipeReference struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Key string `json:"key"`
}

// WorkflowRecipeInput is a bounded string supplied to the recipe.
// +kubebuilder:validation:MaxLength=1024
type WorkflowRecipeInput string

// WorkflowLeaseOverride overrides the recipe's PathLease settings for one backlog item.
type WorkflowLeaseOverride struct {
	// Mode overrides the PathLease coordination mode (Ordered or Exclusive).
	// +optional
	Mode PathLeaseMode `json:"mode,omitempty"`
	// Reads overrides the recipe's read path patterns when non-empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Reads []PathPattern `json:"reads,omitempty"`
	// Writes overrides the recipe's write path patterns when non-empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Writes []PathPattern `json:"writes,omitempty"`
}

// WorkflowBacklogItem instantiates one recipe in order.
type WorkflowBacklogItem struct {
	// Name identifies this item in backlog status.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	Name   string                  `json:"name"`
	Recipe WorkflowRecipeReference `json:"recipe"`
	// Inputs supplies the named recipe parameters.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	Inputs map[string]WorkflowRecipeInput `json:"inputs,omitempty"`
	// Lease overrides the recipe's path lease mode, reads, and writes for this item.
	// +optional
	Lease *WorkflowLeaseOverride `json:"lease,omitempty"`
	// RepairAttempts limits retries after a verifier or step gate rejects a run.
	// Runs that fail only because the target advanced (TargetAdvanced) are retried
	// separately, up to twice this number, without spending the repair budget.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3
	RepairAttempts int32 `json:"repairAttempts,omitempty"`
	// TransientRetries limits retries after transient infrastructure failures
	// without spending repairAttempts.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=5
	TransientRetries int32 `json:"transientRetries,omitempty"`
	// TransientBackoffSeconds sets the delay before starting a transient retry.
	// Defaults to 30 seconds when omitted.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	TransientBackoffSeconds *int32 `json:"transientBackoffSeconds,omitempty"`
}

// WorkflowBacklogSpec declares an ordered queue of recipe runs.
// +kubebuilder:validation:XValidation:rule="!oldSelf.cancel || self.cancel",message="cancellation cannot be withdrawn"
// +kubebuilder:validation:XValidation:rule="has(self.repository)==has(self.targetBranch)",message="set repository with targetBranch"
// +kubebuilder:validation:XValidation:rule="!(has(self.scope)&&has(self.repository))",message="set at most one of scope and repository"
// +kubebuilder:validation:XValidation:rule="!has(self.gitCredentialsSecretRef)||has(self.repository)",message="credentials need repo"
// +kubebuilder:validation:XValidation:rule="has(self.scope)||has(self.repository)||self.items.all(i,!has(i.lease))",message="bad lease"
// +kubebuilder:validation:XValidation:rule="has(self.scope)==has(oldSelf.scope)",message="scope is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.repository)==has(oldSelf.repository)",message="repository is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.targetBranch)==has(oldSelf.targetBranch)",message="targetBranch is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.gitCredentialsSecretRef)==has(oldSelf.gitCredentialsSecretRef)",message="immutable"
type WorkflowBacklogSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="agentSet is immutable"
	AgentSet string `json:"agentSet"`
	// Scope identifies an optional non-Git resource domain shared by the
	// backlog's recipes for hierarchical PathLease coordination.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="scope is immutable"
	Scope string `json:"scope,omitempty"`
	// Repository is an optional HTTP or HTTPS Git remote shared by repository-backed recipes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="repository is immutable"
	Repository string `json:"repository,omitempty"`
	// GitCredentialsSecretRef names a Secret in the backlog's namespace holding
	// an HTTP Authorization header for this repository.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="gitCredentialsSecretRef is immutable"
	GitCredentialsSecretRef *GitCredentialsReference `json:"gitCredentialsSecretRef,omitempty"`
	// TargetBranch names the Git branch targeted by repository-backed recipes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="targetBranch is immutable"
	TargetBranch string `json:"targetBranch,omitempty"`
	// Items executes in order.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="items are immutable"
	Items []WorkflowBacklogItem `json:"items"`
	// TimeoutSeconds bounds the whole backlog, including retries and waits.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="timeoutSeconds is immutable"
	TimeoutSeconds int32 `json:"timeoutSeconds"`
	// Cancel stops the active run and leaves confirmed progress in the record.
	// +optional
	// +kubebuilder:default=false
	Cancel bool `json:"cancel,omitempty"`
}

const (
	// WorkflowBacklogConditionReady is True once the WorkflowBacklog succeeds and False otherwise.
	WorkflowBacklogConditionReady = "Ready"

	BacklogRunning   = "Running"
	BacklogPaused    = "Paused"
	BacklogStopping  = "Stopping"
	BacklogSucceeded = "Succeeded"
	BacklogCanceled  = "Canceled"
	BacklogTimedOut  = "TimedOut"
)

// WorkflowBacklogRetryKind classifies which retry budget launched a retry attempt.
// +kubebuilder:validation:Enum=repair;target_advanced;transient
type WorkflowBacklogRetryKind string

const (
	// BacklogRetryRepair indicates a retry after VerificationRejected or GateRejected.
	BacklogRetryRepair WorkflowBacklogRetryKind = "repair"
	// BacklogRetryTargetAdvanced indicates a retry after TargetAdvanced.
	BacklogRetryTargetAdvanced WorkflowBacklogRetryKind = "target_advanced"
	// BacklogRetryTransient indicates a retry after a transient infrastructure failure.
	BacklogRetryTransient WorkflowBacklogRetryKind = "transient"
)

// WorkflowBacklogAttempt identifies one child WorkflowRun and its observed outcome.
type WorkflowBacklogAttempt struct {
	RunName string `json:"runName"`
	// +optional
	RunUID types.UID `json:"runUID,omitempty"`
	// RetryKind records the retry budget that launched this attempt, or empty for the first attempt.
	// +optional
	RetryKind WorkflowBacklogRetryKind `json:"retryKind,omitempty"`
	// +optional
	Phase WorkflowRunPhase `json:"phase,omitempty"`
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// +optional
	CandidateCommit string `json:"candidateCommit,omitempty"`
	// +optional
	LandedCommit string `json:"landedCommit,omitempty"`
	// StartedAt is when the backlog recorded this attempt.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// FinishedAt is when the attempt reached a terminal outcome.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
}

// WorkflowBacklogItemStatus records recipe provenance and attempts for an item.
type WorkflowBacklogItemStatus struct {
	Name string `json:"name"`
	// RecipeDigest identifies the recipe document selected for all attempts.
	RecipeDigest string `json:"recipeDigest"`
	// RepairAttemptsUsed counts retries launched against repairAttempts.
	// +optional
	RepairAttemptsUsed int32 `json:"repairAttemptsUsed,omitempty"`
	// TargetAdvancedRetriesUsed counts retries launched after TargetAdvanced.
	// +optional
	TargetAdvancedRetriesUsed int32 `json:"targetAdvancedRetriesUsed,omitempty"`
	// TransientRetriesUsed counts retries launched against transientRetries.
	// +optional
	TransientRetriesUsed int32 `json:"transientRetriesUsed,omitempty"`
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	Attempts []WorkflowBacklogAttempt `json:"attempts"`
}

// WorkflowBacklogStatus records progress and any confirmed Git checkpoint.
type WorkflowBacklogStatus struct {
	// ObservedGeneration is the generation of the backlog this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// StartedAt is when the backlog entered the Running phase.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// FinishedAt is when the backlog reached a terminal phase.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
	// NextRetryAt is the earliest time the backlog starts a scheduled transient retry.
	// +optional
	NextRetryAt *metav1.Time `json:"nextRetryAt,omitempty"`
	// +optional
	Deadline *metav1.Time `json:"deadline,omitempty"`
	// BaseCommit is the initial target SHA observed by the first attempt.
	// +optional
	BaseCommit string `json:"baseCommit,omitempty"`
	// LastPublishedCommit is the last confirmed landing by this backlog.
	// +optional
	LastPublishedCommit string `json:"lastPublishedCommit,omitempty"`
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Items []WorkflowBacklogItemStatus `json:"items,omitempty"`
	// Conditions report the readiness of the WorkflowBacklog. Ready is True once
	// the WorkflowBacklog succeeds and False otherwise.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// WorkflowBacklog runs a finite ordered list of recipes under one deadline.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:selectablefield:JSONPath=".spec.agentSet"
// +kubebuilder:selectablefield:JSONPath=".spec.repository"
// +kubebuilder:selectablefield:JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=".spec.targetBranch"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type WorkflowBacklog struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              WorkflowBacklogSpec   `json:"spec"`
	Status            WorkflowBacklogStatus `json:"status,omitzero"`
}

// WorkflowBacklogList lists WorkflowBacklogs.
// +kubebuilder:object:root=true
type WorkflowBacklogList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkflowBacklog `json:"items"`
}
