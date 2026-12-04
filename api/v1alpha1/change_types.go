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

// ChangePhase describes the progress of a Change.
// +kubebuilder:validation:Enum=Pending;Planning;Building;Stopping;Succeeded;Failed;Canceled
type ChangePhase string

const (
	ChangePending   ChangePhase = "Pending"
	ChangePlanning  ChangePhase = "Planning"
	ChangeBuilding  ChangePhase = "Building"
	ChangeStopping  ChangePhase = "Stopping"
	ChangeSucceeded ChangePhase = "Succeeded"
	ChangeFailed    ChangePhase = "Failed"
	ChangeCanceled  ChangePhase = "Canceled"
)

// Terminal reports whether the Change has finished.
func (p ChangePhase) Terminal() bool {
	return p == ChangeSucceeded || p == ChangeFailed || p == ChangeCanceled
}

// ChangeConditionReady is True once the Change succeeds and False otherwise.
const ChangeConditionReady = "Ready"

// GitCredentialsReference names a Secret in the resource's namespace that
// supplies an HTTP Authorization header for Git requests.
type GitCredentialsReference struct {
	// Name of the Secret.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name"`
	// Key selects the Secret data entry holding the complete HTTP
	// Authorization header. Defaults to authorization-header.
	// +kubebuilder:default=authorization-header
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Key string `json:"key,omitempty"`
}

// ChangeSpec identifies a repository, a team, and the work to do.
// +kubebuilder:validation:XValidation:rule="!oldSelf.cancel || self.cancel",message="cancel cannot be withdrawn"
// +kubebuilder:validation:XValidation:rule="has(self.gitCredentialsSecretRef)==has(oldSelf.gitCredentialsSecretRef)",message="immutable"
type ChangeSpec struct {
	// AgentSet is the name of the team in the Change's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="agentSet is immutable"
	AgentSet string `json:"agentSet"`

	// PlannerGroup names the AgentSet group that plans the work.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="plannerGroup is immutable"
	PlannerGroup string `json:"plannerGroup"`

	// BuilderGroup names the AgentSet group that builds the work.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="builderGroup is immutable"
	BuilderGroup string `json:"builderGroup"`

	// Repository is an HTTP or HTTPS Git remote without embedded credentials.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="repository is immutable"
	Repository string `json:"repository"`

	// GitCredentialsSecretRef names a Secret in the Change's namespace holding
	// an HTTP Authorization header for this repository. When set, the
	// controller uses only that Secret for Git requests instead of process-wide
	// Git configuration.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="gitCredentialsSecretRef is immutable"
	GitCredentialsSecretRef *GitCredentialsReference `json:"gitCredentialsSecretRef,omitempty"`

	// BaseBranch is the branch the controller advances.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="baseBranch is immutable"
	BaseBranch string `json:"baseBranch"`

	// Request describes the change to plan and build.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16384
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="request is immutable"
	Request string `json:"request"`

	// Timeout is a positive Go duration up to two hours. The default is 45m.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	// +kubebuilder:default=""
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="timeout is immutable"
	Timeout string `json:"timeout,omitempty"`

	// Cancel stops new work and starts cleanup while retaining the outcome.
	// +kubebuilder:default=false
	// +optional
	Cancel bool `json:"cancel,omitempty"`

	// KeepSeatWork lets the seat keep assignments when the Change stops.
	// +optional
	// +kubebuilder:default=false
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="keepSeatWork is immutable"
	KeepSeatWork bool `json:"keepSeatWork,omitempty"`
}

// ChangeTask describes a unit of work from the planner.
type ChangeTask struct {
	// Instructions tell the builder what to change.
	Instructions string `json:"instructions"`
	// Writes lists the paths the work changes.
	// +listType=atomic
	Writes []PathPattern `json:"writes"`
	// Reads lists the paths the work depends on without changing them.
	// +listType=atomic
	// +optional
	Reads []PathPattern `json:"reads,omitempty"`
}

// ChangeTaskPhase is the current step for a task.
// +kubebuilder:validation:Enum=Pending;WaitingForLease;Building;WaitingToMerge;Merging;Rebasing;Succeeded
type ChangeTaskPhase string

const (
	ChangeTaskPending         ChangeTaskPhase = "Pending"
	ChangeTaskWaitingForLease ChangeTaskPhase = "WaitingForLease"
	ChangeTaskBuilding        ChangeTaskPhase = "Building"
	ChangeTaskWaitingToMerge  ChangeTaskPhase = "WaitingToMerge"
	ChangeTaskMerging         ChangeTaskPhase = "Merging"
	ChangeTaskRebasing        ChangeTaskPhase = "Rebasing"
	ChangeTaskSucceeded       ChangeTaskPhase = "Succeeded"
)

// ChangeTaskStatus records task progress and confirmed Git outcomes.
type ChangeTaskStatus struct {
	// Plan contains the validated planner instructions and paths.
	Plan ChangeTask `json:"plan"`
	// Builder names the AgentClaim selected for the first build and used for
	// rebases. It is empty while the task waits for an available seat.
	Builder string `json:"builder"`
	// Branch names the task branch.
	Branch string `json:"branch"`
	// Lease names the PathLease for this task.
	Lease string `json:"lease"`
	// Phase reports the progress of this task.
	Phase ChangeTaskPhase `json:"phase"`
	// Rebases counts rebase assignments.
	// +optional
	Rebases int32 `json:"rebases,omitempty"`
	// RebaseBase is the base commit the builder rebases onto.
	// +optional
	RebaseBase string `json:"rebaseBase,omitempty"`
	// AssignmentUID identifies the builder's current assignment.
	// +optional
	AssignmentUID types.UID `json:"assignmentUID,omitempty"`
	// RetryAfter is when the controller can retry a Git operation.
	// +optional
	RetryAfter *metav1.Time `json:"retryAfter,omitempty"`
	// LeaseUID identifies the created PathLease.
	// +optional
	LeaseUID types.UID `json:"leaseUID,omitempty"`
	// LeaseReleased reports that the controller released the task lease.
	// +optional
	LeaseReleased bool `json:"leaseReleased,omitempty"`
	// MergeCommit records the exact task tip before a push can start.
	// +optional
	MergeCommit string `json:"mergeCommit,omitempty"`
	// MergeUntil bounds an attempt whose response was lost.
	// +optional
	MergeUntil *metav1.MicroTime `json:"mergeUntil,omitempty"`
	// Commit is the task commit confirmed on the base branch.
	// +optional
	Commit string `json:"commit,omitempty"`
	// OutsidePaths lists up to 64 changed paths outside the task lease's declared
	// writes when merging fails with OutsideLease.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	// +optional
	OutsidePaths []string `json:"outsidePaths,omitempty"`
}

// ChangeStatus records progress and confirmed outcomes of a Change.
type ChangeStatus struct {
	// ObservedGeneration is the generation of the Change this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase is the current step.
	// +optional
	Phase ChangePhase `json:"phase,omitempty"`
	// Deadline is when the controller stops starting work.
	// +optional
	Deadline *metav1.Time `json:"deadline,omitempty"`
	// Planner names the AgentClaim that plans the Change.
	// +optional
	Planner string `json:"planner,omitempty"`
	// PlannerAssignmentUID identifies the planner assignment.
	// +optional
	PlannerAssignmentUID types.UID `json:"plannerAssignmentUID,omitempty"`
	// BuilderSeats records the bound builders when planning starts. Its length
	// sets the batch size.
	// +listType=atomic
	// +optional
	BuilderSeats []string `json:"builderSeats,omitempty"`
	// Tasks lists progress and confirmed commits in plan order.
	// +listType=atomic
	// +optional
	Tasks []ChangeTaskStatus `json:"tasks,omitempty"`
	// Reason classifies the outcome or the reason for stopping.
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message explains the outcome.
	// +optional
	Message string `json:"message,omitempty"`
	// Conditions report the readiness of the Change. Ready is True once the
	// Change succeeds and False otherwise.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Change takes a repository change from a planner through builders to the base
// branch. It acquires a PathLease for each task and records the commits that land.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:selectablefield:JSONPath=".spec.agentSet"
// +kubebuilder:selectablefield:JSONPath=".spec.repository"
// +kubebuilder:selectablefield:JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Repository",type=string,JSONPath=".spec.repository"
// +kubebuilder:printcolumn:name="Base",type=string,JSONPath=".spec.baseBranch"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type Change struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ChangeSpec   `json:"spec"`
	Status ChangeStatus `json:"status,omitempty"`
}

// ChangeList lists Changes.
// +kubebuilder:object:root=true
type ChangeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Change `json:"items"`
}
