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

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// AssignmentFinalizer keeps a deleting Assignment until its task stops.
const AssignmentFinalizer = "slipway.dev/assignment"

// AssignmentConditionReady is True once the Assignment succeeds and False otherwise.
const AssignmentConditionReady = "Ready"

const (
	// ChangeNameAnnotation names the Change that submitted an Assignment.
	ChangeNameAnnotation = "slipway.dev/change-name"
	// ChangeUIDAnnotation identifies that Change across name reuse.
	ChangeUIDAnnotation = "slipway.dev/change-uid"
)

// AssignmentPhase describes the progress of work on a seat.
// +kubebuilder:validation:Enum=Pending;Sending;Running;InputRequired;AuthRequired;Stopping;Succeeded;Failed;Canceled
type AssignmentPhase string

const (
	AssignmentPending       AssignmentPhase = "Pending"
	AssignmentSending       AssignmentPhase = "Sending"
	AssignmentRunning       AssignmentPhase = "Running"
	AssignmentInputRequired AssignmentPhase = "InputRequired"
	AssignmentAuthRequired  AssignmentPhase = "AuthRequired"
	AssignmentStopping      AssignmentPhase = "Stopping"
	AssignmentSucceeded     AssignmentPhase = "Succeeded"
	AssignmentFailed        AssignmentPhase = "Failed"
	AssignmentCanceled      AssignmentPhase = "Canceled"
)

// Terminal reports whether the seat has finished the assignment.
func (p AssignmentPhase) Terminal() bool {
	return p == AssignmentSucceeded || p == AssignmentFailed || p == AssignmentCanceled
}

// AssignmentReply answers the task the assignment holds.
// +kubebuilder:validation:XValidation:rule="self.id != oldSelf.id || self.text == oldSelf.text",message="change the reply ID"
type AssignmentReply struct {
	// ID identifies this reply across retries. Use a fresh ID for each answer.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*$`
	// +required
	ID string `json:"id"`
	// Text is the answer sent to the waiting task.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16384
	// +required
	Text string `json:"text"`
}

// AssignmentSpec describes work that a seat takes from its queue.
type AssignmentSpec struct {
	// ClaimName names the AgentClaim in the Assignment's namespace.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="claimName is immutable"
	// +required
	ClaimName string `json:"claimName"`
	// Text is the instruction sent to the seat.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="text is immutable"
	// +required
	Text string `json:"text"`
	// Reply is the latest answer to the task when it waits for input.
	// +optional
	Reply *AssignmentReply `json:"reply,omitempty"`
	// Cancel requests that the seat stop the assignment and retain its status.
	// +kubebuilder:default=false
	// +kubebuilder:validation:XValidation:rule="self || !oldSelf",message="cancellation cannot be withdrawn"
	// +optional
	Cancel bool `json:"cancel,omitempty"`
	// CancelOnWait stops a task that asks for input or authorization.
	// +kubebuilder:default=false
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="cancelOnWait is immutable"
	// +optional
	CancelOnWait bool `json:"cancelOnWait,omitempty"`
	// DeadlineSeconds is the time from creation before the seat stops the
	// assignment, including time spent queued or waiting for a reply.
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="deadlineSeconds is immutable"
	// +optional
	DeadlineSeconds *int32 `json:"deadlineSeconds,omitempty"`
	// InputTimeoutSeconds limits how long an admitted Assignment waits for
	// input or authorization. Zero uses the overall deadline.
	// +kubebuilder:default=0
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=7200
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="inputTimeoutSeconds is immutable"
	// +optional
	InputTimeoutSeconds *int32 `json:"inputTimeoutSeconds,omitempty"`
}

// AssignmentStatus reports the result and the Session chosen for delivery.
type AssignmentStatus struct {
	// ObservedGeneration is the generation of the Assignment this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase is the state of the assignment on the seat.
	// +optional
	Phase AssignmentPhase `json:"phase,omitempty"`
	// ClaimUID is the identity of the AgentClaim that admitted the assignment.
	// +optional
	ClaimUID string `json:"claimUID,omitempty"`
	// SessionID is the binding selected when the seat admits the assignment.
	// +optional
	SessionID string `json:"sessionID,omitempty"`
	// TaskID is the kagent task that took the assignment.
	// +optional
	TaskID string `json:"taskID,omitempty"`
	// Text contains the task's artifact text in order and falls back to the
	// task status message when the artifacts contain no text. Its size is bounded.
	// +optional
	Text string `json:"text,omitempty"`
	// Data is the task's structured result as JSON text. It can also carry
	// a JSON response that exceeds the text preview limit.
	// +optional
	Data string `json:"data,omitempty"`
	// Reason is the machine-readable cause of the phase.
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message describes the phase for the requester.
	// +optional
	Message string `json:"message,omitempty"`
	// SendUntil is the deadline of a send the controller reserved before
	// calling kagent. It bounds recovery when the send response is lost.
	// +optional
	SendUntil *metav1.Time `json:"sendUntil,omitempty"`
	// SendingReply is the reply reserved for dispatch to the bound task.
	// +optional
	SendingReply *AssignmentReply `json:"sendingReply,omitempty"`
	// LastReplyID is the ID of the last reply the controller handled.
	// +optional
	LastReplyID string `json:"lastReplyID,omitempty"`
	// InputDeadline is the cutoff for the outstanding input or authorization.
	// +optional
	InputDeadline *metav1.Time `json:"inputDeadline,omitempty"`
	// FinishedAt starts the retention period for a terminal result.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
	// StopReason records why cleanup starts, even when a retry fails.
	// +optional
	StopReason string `json:"stopReason,omitempty"`
	// Conditions report the readiness of the assignment. Ready is True once the
	// assignment succeeds and False otherwise.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Assignment queues one task on an AgentClaim and records its outcome.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=slipway
// +kubebuilder:selectablefield:JSONPath=".spec.claimName"
// +kubebuilder:selectablefield:JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Seat",type="string",JSONPath=".spec.claimName"
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type Assignment struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +required
	Spec AssignmentSpec `json:"spec"`
	// +optional
	Status AssignmentStatus `json:"status,omitempty"`
}

// AssignmentList contains a list of Assignments.
// +kubebuilder:object:root=true
type AssignmentList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Assignment `json:"items"`
}
