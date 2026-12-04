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
	// +kubebuilder:validation:MaxLength=49152
	Instructions string `json:"instructions"`
}

// WorkflowScopeLease reserves hierarchical resource paths under an arbitrary
// scope before any step starts, without requiring a Git repository.
type WorkflowScopeLease struct {
	// Scope identifies the resource domain whose paths are coordinated, as
	// `<domain>/<name>` (for example, `prod-us-east/payments`).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`
	Scope string `json:"scope"`
	// Mode controls whether conflicting leases wait (Exclusive) or proceed in
	// queue order (Ordered). Defaults to Exclusive.
	// +optional
	Mode PathLeaseMode `json:"mode,omitempty"`
	// Reads lists paths the work depends on without changing them.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Reads []PathPattern `json:"reads,omitempty"`
	// Writes lists paths the work mutates or locks.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Writes []PathPattern `json:"writes"`
}

// WorkflowRepositoryLease reserves repository paths before dispatch.
type WorkflowRepositoryLease struct {
	// Repository is an HTTP or HTTPS Git remote without embedded credentials.
	// +kubebuilder:validation:MaxLength=1024
	Repository string `json:"repository"`
	// GitCredentialsSecretRef names a Secret in the run's namespace holding an
	// HTTP Authorization header for this repository.
	// +optional
	GitCredentialsSecretRef *GitCredentialsReference `json:"gitCredentialsSecretRef,omitempty"`
	// TargetBranch identifies the branch used as the base of the candidate.
	// +kubebuilder:validation:MaxLength=255
	TargetBranch string `json:"targetBranch"`
	// BaseCommit, when set, requires the target to start at this SHA.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	BaseCommit string `json:"baseCommit,omitempty"`
	// Mode controls whether earlier conflicting leases block work or only landing.
	// +optional
	Mode PathLeaseMode `json:"mode,omitempty"`
	// Reads lists paths the work depends on.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Reads []PathPattern `json:"reads,omitempty"`
	// Writes lists paths the work may change.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Writes []PathPattern `json:"writes"`
}

// WorkflowVerifyStep runs an independent operator-registered Job.
// When candidateBranch and commit are set, the Job verifies a Git candidate
// against the run's repositoryLease. When omitted, the Job verifies params and
// step.inputsFrom without requiring a repositoryLease.
// +kubebuilder:validation:XValidation:rule="has(self.candidateBranch)==has(self.commit)",message="set candidateBranch with commit"
type WorkflowVerifyStep struct {
	// Verifier names an image registered by the controller operator.
	// +kubebuilder:validation:MaxLength=63
	Verifier string `json:"verifier"`
	// CandidateBranch selects the branch reported by a dependency for Git verification.
	// +optional
	CandidateBranch *WorkflowFieldRef `json:"candidateBranch,omitempty"`
	// Commit selects the exact candidate SHA reported by a dependency for Git verification.
	// +optional
	Commit *WorkflowFieldRef `json:"commit,omitempty"`
	// Params supplies static string parameters to the verifier Job alongside step.inputsFrom.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	Params map[string]string `json:"params,omitempty"`
	// InfrastructureRetries is the number of Job retries for infrastructure errors.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3
	InfrastructureRetries int32 `json:"infrastructureRetries,omitempty"`
	// TimeoutSeconds bounds one Job attempt. Zero uses 600 seconds.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// WorkflowLandStep fast-forwards a target branch to a verified candidate.
type WorkflowLandStep struct {
	// Verification names a successful verify dependency for the candidate and base.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Verification string `json:"verification,omitempty"`
	// Repository is an HTTP or HTTPS Git remote without embedded credentials.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Repository string `json:"repository"`
	// GitCredentialsSecretRef names a Secret in the run's namespace holding an
	// HTTP Authorization header for this repository.
	// +optional
	GitCredentialsSecretRef *GitCredentialsReference `json:"gitCredentialsSecretRef,omitempty"`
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
	// AllowDisjointRebase replays the verified candidate onto the live target
	// branch when target commits since BaseCommit touch only paths outside the
	// run's declared reads and writes.
	// +optional
	AllowDisjointRebase bool `json:"allowDisjointRebase,omitempty"`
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
	// RecipePath records the groups and leaf name of the originating recipe step.
	// +optional
	// +kubebuilder:validation:MaxLength=255
	RecipePath string `json:"recipePath,omitempty"`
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
	// Verify runs an operator-configured Job.
	// +optional
	Verify *WorkflowVerifyStep `json:"verify,omitempty"`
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
// +kubebuilder:validation:XValidation:rule="!(has(self.repositoryLease)&&has(self.lease))",message="set at most one lease"
// +kubebuilder:validation:XValidation:rule="has(self.repositoryLease) == has(oldSelf.repositoryLease)",message="repositoryLease is fixed"
// +kubebuilder:validation:XValidation:rule="has(self.lease) == has(oldSelf.lease)",message="lease is fixed"
// +kubebuilder:validation:XValidation:rule="has(self.finishBy) == has(oldSelf.finishBy)",message="finishBy is fixed"
type WorkflowRunSpec struct {
	// Lease claims hierarchical paths under a non-Git scope before any step starts.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="lease is immutable"
	Lease *WorkflowScopeLease `json:"lease,omitempty"`
	// RepositoryLease claims paths before any step starts.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="repositoryLease is immutable"
	RepositoryLease *WorkflowRepositoryLease `json:"repositoryLease,omitempty"`
	// FinishBy sets an absolute upper bound on the run deadline.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="finishBy is immutable"
	FinishBy *metav1.Time `json:"finishBy,omitempty"`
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

// WorkflowRunConditionReady is True once the WorkflowRun succeeds and False otherwise.
const WorkflowRunConditionReady = "Ready"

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

// WorkflowVerification records the verifier image, optional Git candidate, and Job attempts.
type WorkflowVerification struct {
	// +optional
	BaseCommit string `json:"baseCommit,omitempty"`
	// +optional
	CandidateBranch string `json:"candidateBranch,omitempty"`
	// +optional
	CandidateCommit string `json:"candidateCommit,omitempty"`
	Image           string `json:"image"`
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=4
	Attempts []WorkflowVerificationAttempt `json:"attempts"`
}

// WorkflowVerificationAttempt names a Job and records its observed outcome.
type WorkflowVerificationAttempt struct {
	Job string `json:"job"`
	// +optional
	UID types.UID `json:"uid,omitempty"`
	// +optional
	Outcome string `json:"outcome,omitempty"`
	// Diagnostic is the verifier's bounded termination message on rejection.
	// +optional
	// +kubebuilder:validation:MaxLength=1027
	Diagnostic string `json:"diagnostic,omitempty"`
	// StartedAt is when the controller started this verifier Job attempt.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// FinishedAt is when the verifier Job attempt reached an outcome.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
}

// WorkflowStepStatus reports progress and durable results for a step.
type WorkflowStepStatus struct {
	// RecipePath identifies the procedural element in the recipe.
	// +optional
	// +kubebuilder:validation:MaxLength=255
	RecipePath string `json:"recipePath,omitempty"`
	// Verification records the verifier evidence for this step.
	// +optional
	Verification *WorkflowVerification `json:"verification,omitempty"`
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
	// StartedAt is when the step first left the Pending phase.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// FinishedAt is when the step reached a terminal phase.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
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
	// OutsidePaths lists up to 64 changed paths outside the lease's declared
	// writes when a landing step fails with OutsideLease.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	// +optional
	OutsidePaths []string `json:"outsidePaths,omitempty"`
	// ConflictingPaths lists up to 64 protected paths modified by target branch
	// commits since BaseCommit when disjoint rebase fails with TargetAdvanced.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	// +optional
	ConflictingPaths []string `json:"conflictingPaths,omitempty"`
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
	// ObservedGeneration is the generation of the WorkflowRun this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// LeaseUID identifies the run-wide scope PathLease after creation.
	// +optional
	LeaseUID types.UID `json:"leaseUID,omitempty"`
	// RepositoryLeaseUID identifies the run-wide lease after creation.
	// +optional
	RepositoryLeaseUID types.UID `json:"repositoryLeaseUID,omitempty"`
	// BaseCommit is the target tip observed under the run-wide lease.
	// +optional
	BaseCommit string `json:"baseCommit,omitempty"`
	// Phase is the state of the run.
	// +optional
	Phase WorkflowRunPhase `json:"phase,omitempty"`
	// StartedAt is when the run entered the Running phase.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// FinishedAt is when the run reached a terminal phase.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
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
	// Conditions report the readiness of the WorkflowRun. Ready is True once the
	// WorkflowRun succeeds and False otherwise.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// WorkflowRun sequences agent work and lease-aware Git landing.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:selectablefield:JSONPath=".spec.agentSet"
// +kubebuilder:selectablefield:JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Team",type=string,JSONPath=".spec.agentSet"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type WorkflowRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   WorkflowRunSpec   `json:"spec"`
	Status WorkflowRunStatus `json:"status,omitempty"`
}

// ScopeLeaseName is the deterministic name of the run-wide scope PathLease.
func (run *WorkflowRun) ScopeLeaseName() string {
	return "workflow-" + string(run.UID) + "-lease-scope"
}

// ScopeLeaseHolder is the spec.holder value of the run-wide scope PathLease.
func (run *WorkflowRun) ScopeLeaseHolder() string {
	return FormatLeaseHolder("WorkflowRun", run.Name, run.UID, "scope")
}

// RepositoryLeaseName is the deterministic name of the run-wide PathLease.
func (run *WorkflowRun) RepositoryLeaseName() string {
	return "workflow-" + string(run.UID) + "-lease-repository"
}

// RepositoryLeaseHolder is the spec.holder value of the run-wide repository PathLease.
func (run *WorkflowRun) RepositoryLeaseHolder() string {
	return FormatLeaseHolder("WorkflowRun", run.Name, run.UID, "repo")
}

// WorkflowRunList lists WorkflowRuns.
// +kubebuilder:object:root=true
type WorkflowRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WorkflowRun `json:"items"`
}
