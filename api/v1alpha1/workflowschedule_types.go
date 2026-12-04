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

// WorkflowScheduleMode controls how a WorkflowSchedule triggers runs.
// +kubebuilder:validation:Enum=Interval;Continuous
type WorkflowScheduleMode string

const (
	// WorkflowScheduleInterval starts a run every IntervalSeconds.
	WorkflowScheduleInterval WorkflowScheduleMode = "Interval"
	// WorkflowScheduleContinuous starts the next run automatically after the
	// previous run settles and the configured cooldown elapses.
	WorkflowScheduleContinuous WorkflowScheduleMode = "Continuous"
)

// WorkflowScheduleConcurrency controls behavior when a scheduled interval arrives
// while a prior run is still active.
// +kubebuilder:validation:Enum=Forbid;Replace
type WorkflowScheduleConcurrency string

const (
	// WorkflowScheduleForbid skips starting a new run while one is active.
	WorkflowScheduleForbid WorkflowScheduleConcurrency = "Forbid"
	// WorkflowScheduleReplace cancels the active run so the next cycle can start.
	WorkflowScheduleReplace WorkflowScheduleConcurrency = "Replace"
)

// WorkflowScheduleConditionReady reports whether the schedule is active and valid.
const WorkflowScheduleConditionReady = "Ready"

// WorkflowScheduleSpec declares a recurring or continuous WorkflowRun recipe loop.
// +kubebuilder:validation:XValidation:rule="has(self.repository)==has(self.targetBranch)",message="set repository with targetBranch"
// +kubebuilder:validation:XValidation:rule="!(has(self.scope)&&has(self.repository))",message="set at most one of scope and repository"
// +kubebuilder:validation:XValidation:rule="!has(self.gitCredentialsSecretRef)||has(self.repository)",message="credentials need repo"
// +kubebuilder:validation:XValidation:rule="self.mode=='Continuous'||has(self.intervalSeconds)",message="intervalSeconds required"
// +kubebuilder:validation:XValidation:rule="!has(self.carryForwardStep)||self.carryForwardOutput",message="needs carryForwardOutput"
type WorkflowScheduleSpec struct {
	// AgentSet names the team in the schedule's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="agentSet is immutable"
	AgentSet string `json:"agentSet"`
	// Recipe selects an immutable ConfigMap recipe document to instantiate per cycle.
	Recipe WorkflowRecipeReference `json:"recipe"`
	// Inputs supplies the named recipe parameters.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	Inputs map[string]WorkflowRecipeInput `json:"inputs,omitempty"`
	// Scope identifies an optional non-Git resource domain shared by runs for
	// hierarchical PathLease coordination. Mutually exclusive with repository.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`
	Scope string `json:"scope,omitempty"`
	// Repository is an optional HTTP or HTTPS Git remote shared by repository-backed recipes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Repository string `json:"repository,omitempty"`
	// GitCredentialsSecretRef names a Secret in the schedule's namespace holding
	// an HTTP Authorization header for Repository.
	// +optional
	GitCredentialsSecretRef *GitCredentialsReference `json:"gitCredentialsSecretRef,omitempty"`
	// TargetBranch names the Git branch advanced by repository-backed recipes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	TargetBranch string `json:"targetBranch,omitempty"`
	// Mode selects Interval or Continuous triggering. Defaults to Interval.
	// +optional
	// +kubebuilder:default=Interval
	Mode WorkflowScheduleMode `json:"mode,omitempty"`
	// IntervalSeconds sets the cadence for Interval mode (10 to 86400 seconds).
	// +optional
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=86400
	IntervalSeconds int32 `json:"intervalSeconds,omitempty"`
	// CooldownSeconds pauses after a succeeded run in Continuous mode before
	// starting the next cycle. Defaults to 10 seconds when unset.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	CooldownSeconds *int32 `json:"cooldownSeconds,omitempty"`
	// FailureBackoffSeconds pauses after a failed or canceled run before starting
	// the next cycle. Defaults to 60 seconds when unset.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	FailureBackoffSeconds *int32 `json:"failureBackoffSeconds,omitempty"`
	// ConcurrencyPolicy controls overlapping Interval runs. Defaults to Forbid.
	// +optional
	// +kubebuilder:default=Forbid
	ConcurrencyPolicy WorkflowScheduleConcurrency `json:"concurrencyPolicy,omitempty"`
	// Suspend pauses scheduling new runs without deleting the schedule or active run.
	// +optional
	// +kubebuilder:default=false
	Suspend bool `json:"suspend,omitempty"`
	// MaxCycles caps total started cycles. Zero runs indefinitely.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxCycles int64 `json:"maxCycles,omitempty"`
	// HistoryLimit retains this many finished WorkflowRuns before pruning older ones.
	// Defaults to 10 (max 50).
	// +optional
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	HistoryLimit int32 `json:"historyLimit,omitempty"`
	// CarryForwardOutput passes the previous cycle's bounded JSON output
	// and outcome into the next cycle's recipe context as priorCycle.
	// +optional
	// +kubebuilder:default=false
	CarryForwardOutput bool `json:"carryForwardOutput,omitempty"`
	// CarryForwardStep names the WorkflowRun step whose JSON output is carried
	// forward when carryForwardOutput is true. When unset, kslip selects the
	// last step in spec order that produced JSON output.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	CarryForwardStep string `json:"carryForwardStep,omitempty"`
	// TriggerNonce starts an immediate cycle when changed to a new non-empty
	// value, bypassing interval, cooldown, and failure backoff while honoring
	// suspend, maxCycles, and active-run concurrency.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	TriggerNonce string `json:"triggerNonce,omitempty"`
}

// WorkflowScheduleLastRun records the outcome of the latest settled cycle.
type WorkflowScheduleLastRun struct {
	Cycle   int64            `json:"cycle"`
	RunName string           `json:"runName"`
	RunUID  types.UID        `json:"runUID,omitempty"`
	Phase   WorkflowRunPhase `json:"phase,omitempty"`
	Reason  string           `json:"reason,omitempty"`
	Message string           `json:"message,omitempty"`
	// LandedCommit records any confirmed Git publication from the cycle.
	// +optional
	LandedCommit string `json:"landedCommit,omitempty"`
	// Output stores a bounded compact JSON copy of the selected step's output when CarryForwardOutput is enabled.
	// +optional
	Output string `json:"output,omitempty"`
	// OutputBytes records the compact JSON byte length of the selected step's output when CarryForwardOutput is enabled.
	// +optional
	OutputBytes int32 `json:"outputBytes,omitempty"`
	// OutputDropped reports that the selected step's compact JSON output exceeded the 4 KiB carry-forward limit and was omitted.
	// +optional
	OutputDropped bool `json:"outputDropped,omitempty"`
	// FinishedAt records when the controller observed the run settle.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
}

// WorkflowScheduleStatus records scheduling progress, the active run, and last outcome.
type WorkflowScheduleStatus struct {
	// ObservedGeneration is the generation of the schedule this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Cycles counts the total cycles started by this schedule.
	// +optional
	Cycles int64 `json:"cycles,omitempty"`
	// ActiveRun names the running child WorkflowRun.
	// +optional
	ActiveRun string `json:"activeRun,omitempty"`
	// ActiveRunUID records the UID of ActiveRun.
	// +optional
	ActiveRunUID types.UID `json:"activeRunUID,omitempty"`
	// LastScheduledTime is when the most recent cycle was created.
	// +optional
	LastScheduledTime *metav1.Time `json:"lastScheduledTime,omitempty"`
	// NextRunTime is the earliest time the next cycle will start.
	// +optional
	NextRunTime *metav1.Time `json:"nextRunTime,omitempty"`
	// LastPublishedCommit records the latest confirmed Git landing across cycles.
	// +optional
	LastPublishedCommit string `json:"lastPublishedCommit,omitempty"`
	// LastHandledTriggerNonce records the latest spec.triggerNonce value that
	// launched a cycle.
	// +optional
	LastHandledTriggerNonce string `json:"lastHandledTriggerNonce,omitempty"`
	// LastRun summarizes the latest completed cycle.
	// +optional
	LastRun *WorkflowScheduleLastRun `json:"lastRun,omitempty"`
	// Conditions report schedule readiness.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// WorkflowSchedule runs a WorkflowRun recipe on a recurring interval or in a
// continuous loop, enabling autonomous development, continuous testing, and
// recurring operational checks without an external scheduler.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:selectablefield:JSONPath=".spec.agentSet"
// +kubebuilder:selectablefield:JSONPath=".spec.repository"
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=".spec.mode"
// +kubebuilder:printcolumn:name="Cycles",type=integer,JSONPath=".status.cycles"
// +kubebuilder:printcolumn:name="Active",type=string,JSONPath=".status.activeRun"
// +kubebuilder:printcolumn:name="Suspend",type=boolean,JSONPath=".spec.suspend"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type WorkflowSchedule struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              WorkflowScheduleSpec   `json:"spec"`
	Status            WorkflowScheduleStatus `json:"status,omitzero"`
}

// WorkflowScheduleList lists WorkflowSchedules.
// +kubebuilder:object:root=true
type WorkflowScheduleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkflowSchedule `json:"items"`
}
