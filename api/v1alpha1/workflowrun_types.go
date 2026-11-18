/*
Copyright The Slipway Authors.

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
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// WorkflowFieldRef selects a top-level output field of a dependency.
type WorkflowFieldRef struct {
	// Step names a direct or transitive dependency.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Step string `json:"step"`
	// Field is the exact JSON object key.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Field string `json:"field"`
}

// WorkflowAgentStep dispatches an instruction to a seat in a group.
type WorkflowAgentStep struct {
	// Group names a group in the run's AgentSet.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Group string `json:"group"`
	// Instructions are delivered with the run identity and resolved inputs.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=8192
	Instructions string `json:"instructions"`
}

// WorkflowLandStep fast-forwards a target branch to a verified candidate.
type WorkflowLandStep struct {
	// Repository is an HTTP or HTTPS Git remote without embedded credentials.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Repository string `json:"repository"`
	// TargetBranch names the branch to advance.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	TargetBranch string `json:"targetBranch"`
	// CandidateBranch selects the result field that contains the candidate branch.
	CandidateBranch WorkflowFieldRef `json:"candidateBranch"`
	// Commit selects the result field that contains the exact candidate SHA.
	Commit WorkflowFieldRef `json:"commit"`
	// Reads lists the paths the work depends on.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Reads []PathPattern `json:"reads,omitempty"`
	// Writes lists the paths the work changes.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Writes []PathPattern `json:"writes,omitempty"`
	// ReadsFrom selects a result field containing the read patterns.
	// +optional
	ReadsFrom *WorkflowFieldRef `json:"readsFrom,omitempty"`
	// WritesFrom selects a result field containing the write patterns.
	// +optional
	WritesFrom *WorkflowFieldRef `json:"writesFrom,omitempty"`
}

// WorkflowStepOutput defines an output contract.
// +kubebuilder:validation:ExactlyOneOf=schema;schemaFrom
type WorkflowStepOutput struct {
	// Schema validates the result as an inline Draft-07 JSON Schema.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	Schema *apiextensionsv1.JSON `json:"schema,omitempty"`
	// SchemaFrom selects a Draft-07 JSON Schema in a ConfigMap in the run's namespace.
	// +optional
	SchemaFrom *WorkflowSchemaReference `json:"schemaFrom,omitempty"`
}

// WorkflowSchemaReference names a key in a ConfigMap's data.
type WorkflowSchemaReference struct {
	// Name names the ConfigMap.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// Key selects the JSON document.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Key string `json:"key"`
}

// WorkflowStep describes one node of a run.
type WorkflowStep struct {
	// Name identifies the step within the run.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// DependsOn lists steps that must succeed before this step starts.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=31
	DependsOn []string `json:"dependsOn,omitempty"`
	// InputsFrom maps input names to fields in dependency results.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	InputsFrom map[string]WorkflowFieldRef `json:"inputsFrom,omitempty"`
	// Agent dispatches a seat assignment.
	// +optional
	Agent *WorkflowAgentStep `json:"agent,omitempty"`
	// Land fast-forwards a Git branch.
	// +optional
	Land *WorkflowLandStep `json:"land,omitempty"`
	// Output validates the agent result.
	// +optional
	Output *WorkflowStepOutput `json:"output,omitempty"`
	// SuccessWhen is a boolean CEL expression evaluated over inputs and output.
	// +optional
	// +kubebuilder:validation:MaxLength=4096
	SuccessWhen string `json:"successWhen,omitempty"`
}

// WorkflowRunSpec declares the team, graph, and deadline.
// +kubebuilder:validation:XValidation:rule="!oldSelf.cancel || self.cancel",message="cancellation cannot be withdrawn"
type WorkflowRunSpec struct {
	// AgentSet names the team in the run's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="agentSet is immutable"
	AgentSet string `json:"agentSet"`
	// Steps are the nodes of the workflow.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="steps are immutable"
	Steps []WorkflowStep `json:"steps"`
	// Timeout is a positive Go duration up to two hours. The default is 45m.
	// +optional
	// +kubebuilder:default=""
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="timeout is immutable"
	Timeout string `json:"timeout,omitempty"`
	// Cancel stops new work and starts cleanup while retaining the outcome.
	// +optional
	// +kubebuilder:default=false
	Cancel bool `json:"cancel,omitempty"`
}

// WorkflowRunPhase records the lifecycle of a run.
// +kubebuilder:validation:Enum=Pending;Running;Stopping;Succeeded;Failed;Canceled
type WorkflowRunPhase string

const (
	WorkflowRunPending   WorkflowRunPhase = "Pending"
	WorkflowRunRunning   WorkflowRunPhase = "Running"
	WorkflowRunStopping  WorkflowRunPhase = "Stopping"
	WorkflowRunSucceeded WorkflowRunPhase = "Succeeded"
	WorkflowRunFailed    WorkflowRunPhase = "Failed"
	WorkflowRunCanceled  WorkflowRunPhase = "Canceled"
)

// Terminal reports whether the run has completed.
func (p WorkflowRunPhase) Terminal() bool {
	return p == WorkflowRunSucceeded || p == WorkflowRunFailed || p == WorkflowRunCanceled
}

// WorkflowStepPhase records the lifecycle of one node.
// +kubebuilder:validation:Enum=Pending;Dispatching;Running;Succeeded;Failed;Canceled
type WorkflowStepPhase string

const (
	WorkflowStepPending     WorkflowStepPhase = "Pending"
	WorkflowStepDispatching WorkflowStepPhase = "Dispatching"
	WorkflowStepRunning     WorkflowStepPhase = "Running"
	WorkflowStepSucceeded   WorkflowStepPhase = "Succeeded"
	WorkflowStepFailed      WorkflowStepPhase = "Failed"
	WorkflowStepCanceled    WorkflowStepPhase = "Canceled"
)

// WorkflowPushIntent records the commit and recovery window before a push starts.
type WorkflowPushIntent struct {
	// Target is the observed target SHA the push compares against.
	Target string `json:"target"`
	// Commit is the exact candidate SHA.
	Commit string `json:"commit"`
	// ReadAfter allows the remote to finish applying the update.
	ReadAfter metav1.MicroTime `json:"readAfter"`
}

// WorkflowStepStatus reports progress and durable results for a step.
type WorkflowStepStatus struct {
	// Name identifies the step.
	Name string `json:"name"`
	// Phase is the state of this step.
	Phase WorkflowStepPhase `json:"phase"`
	// Reason identifies the current state or outcome.
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message describes the state or outcome.
	// +optional
	Message string `json:"message,omitempty"`
	// ReadyAt is when the controller first observes that an agent step's dependencies are satisfied.
	// +optional
	ReadyAt *metav1.MicroTime `json:"readyAt,omitempty"`
	// ClaimName names the selected seat.
	// +optional
	ClaimName string `json:"claimName,omitempty"`
	// AssignmentName names the owned assignment.
	// +optional
	AssignmentName string `json:"assignmentName,omitempty"`
	// AssignmentUID identifies the assignment after creation.
	// +optional
	AssignmentUID types.UID `json:"assignmentUID,omitempty"`
	// AssignmentDeadlineSeconds is the saved assignment creation deadline.
	// +optional
	AssignmentDeadlineSeconds int32 `json:"assignmentDeadlineSeconds,omitempty"`
	// LeaseUID identifies the owned PathLease.
	// +optional
	LeaseUID types.UID `json:"leaseUID,omitempty"`
	// Push is the outstanding Git update intent.
	// +optional
	Push *WorkflowPushIntent `json:"push,omitempty"`
	// LandedCommit is the candidate SHA confirmed on the target branch.
	// +optional
	LandedCommit string `json:"landedCommit,omitempty"`
	// Output is the bounded JSON object returned by the step.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	Output *apiextensionsv1.JSON `json:"output,omitempty"`
	// Text is the bounded plain text returned by an agent.
	// +optional
	Text string `json:"text,omitempty"`
}

// WorkflowRunStatus records the deadline, step results, and cleanup progress.
type WorkflowRunStatus struct {
	// Phase is the state of the run.
	// +optional
	Phase WorkflowRunPhase `json:"phase,omitempty"`
	// Deadline is the cutoff for starting work.
	// +optional
	Deadline *metav1.Time `json:"deadline,omitempty"`
	// Steps holds results in workflow spec order.
	// +optional
	// +listType=atomic
	Steps []WorkflowStepStatus `json:"steps,omitempty"`
	// OutputSchemas stores the JSON documents resolved when the run starts, keyed by ConfigMap name and key.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	OutputSchemas map[string]string `json:"outputSchemas,omitempty"`
	// Reason identifies the current state or outcome.
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message describes the state or outcome.
	// +optional
	Message string `json:"message,omitempty"`
	// CleanupMessage describes outstanding stop or push confirmation.
	// +optional
	CleanupMessage string `json:"cleanupMessage,omitempty"`
}

// WorkflowRun sequences agent work and lease-aware Git landing.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=slipway
// +kubebuilder:printcolumn:name="Team",type=string,JSONPath=".spec.agentSet"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type WorkflowRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   WorkflowRunSpec   `json:"spec"`
	Status WorkflowRunStatus `json:"status,omitempty"`
}

// WorkflowRunList lists WorkflowRuns.
// +kubebuilder:object:root=true
type WorkflowRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WorkflowRun `json:"items"`
}
