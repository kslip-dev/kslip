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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AgentClaimFinalizer holds an AgentClaim until its Session is deleted.
const AgentClaimFinalizer = "slipway.dev/session"

// AgentReference names a kagent Agent in the namespace of the object that
// holds the reference.
type AgentReference struct {
	// Name of the Agent.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name"`
}

// RebindPolicy decides when an AgentClaim replaces its Session.
// +kubebuilder:validation:Enum=Always;OnLoss
type RebindPolicy string

const (
	// RebindAlways replaces the Session when it is lost and when the Agent
	// compiles a revision other than the one the Session pins.
	RebindAlways RebindPolicy = "Always"
	// RebindOnLoss replaces the Session only when it is lost. The claim stays
	// on the revision its Session pins.
	RebindOnLoss RebindPolicy = "OnLoss"
)

// ResetPolicy decides when an AgentClaim replaces its Session after an
// Assignment completes.
// +kubebuilder:validation:Enum=Never;OnFailure;AfterAssignment
type ResetPolicy string

const (
	// ResetNever keeps the Session across Assignments unless it is lost or
	// rebound for a revision change.
	ResetNever ResetPolicy = "Never"
	// ResetOnFailure replaces the Session after a failed or canceled Assignment
	// so subsequent work starts from a clean workspace.
	ResetOnFailure ResetPolicy = "OnFailure"
	// ResetAfterAssignment replaces the Session after every completed Assignment.
	ResetAfterAssignment ResetPolicy = "AfterAssignment"
)

// AgentClaimSpec describes the seat an AgentClaim holds.
type AgentClaimSpec struct {
	// AgentRef names the kagent Agent, in the claim's namespace, that fills
	// the seat. A claim cannot change it: a seat for another Agent is another
	// claim.
	// +required
	AgentRef AgentReference `json:"agentRef"`

	// RebindPolicy decides when the claim replaces its Session.
	//
	// Always replaces the Session when it is lost and when the Agent compiles
	// a revision other than the one the Session pins. A replacement for a
	// revision change waits until the Session has no active turn.
	//
	// OnLoss replaces the Session only when it is lost, and keeps the claim on
	// the revision its Session pins.
	// +kubebuilder:default=Always
	// +optional
	RebindPolicy RebindPolicy `json:"rebindPolicy,omitempty"`

	// ResetPolicy decides when the claim replaces its Session after an
	// Assignment completes.
	//
	// Never keeps the Session across Assignments unless it is lost or rebound.
	//
	// OnFailure replaces the Session after a failed or canceled Assignment.
	//
	// AfterAssignment replaces the Session after every completed Assignment.
	// +kubebuilder:default=Never
	// +optional
	ResetPolicy ResetPolicy `json:"resetPolicy,omitempty"`
}

// AgentClaimPhase summarizes whether an AgentClaim has a usable Session.
// +kubebuilder:validation:Enum=Pending;Bound
type AgentClaimPhase string

const (
	// AgentClaimPending means the claim has no usable Session.
	AgentClaimPending AgentClaimPhase = "Pending"
	// AgentClaimBound means the claim has a Session that accepts work.
	AgentClaimBound AgentClaimPhase = "Bound"
)

const (
	// AgentClaimConditionBound is True while the claim has a Session that
	// accepts work.
	AgentClaimConditionBound = "Bound"
	// AgentClaimConditionRevisionCurrent is True while the claim's Session
	// pins the Agent's latest successful revision.
	AgentClaimConditionRevisionCurrent = "RevisionCurrent"
)

// Reasons reported on AgentClaim conditions.
const (
	// ReasonSessionReady: the Session accepts work.
	ReasonSessionReady = "SessionReady"
	// ReasonAgentNotFound: the referenced Agent does not exist.
	ReasonAgentNotFound = "AgentNotFound"
	// ReasonAgentNotReady: the Agent has no successful revision to run.
	ReasonAgentNotReady = "AgentNotReady"
	// ReasonSessionCreating: kagent is creating the Session.
	ReasonSessionCreating = "SessionCreating"
	// ReasonSessionRecovering: the Session's runtime crashed and is being
	// restored to its last snapshot.
	ReasonSessionRecovering = "SessionRecovering"
	// ReasonSessionLost: the Session is gone or beyond recovery, and the
	// claim is replacing it.
	ReasonSessionLost = "SessionLost"
	// ReasonKagentUnavailable: a call to kagent failed and is retried.
	ReasonKagentUnavailable = "KagentUnavailable"
	// ReasonKagentAccessDenied: kagent rejected Slipway's credentials.
	ReasonKagentAccessDenied = "KagentAccessDenied"
	// ReasonRevisionCurrent: the Session pins the Agent's latest successful
	// revision.
	ReasonRevisionCurrent = "RevisionCurrent"
	// ReasonRevisionPinned: the Session pins another revision and the rebind
	// policy keeps it there.
	ReasonRevisionPinned = "RevisionPinned"
	// ReasonRebindWaitingForIdle: the Session pins another revision and is
	// replaced once its active turn ends.
	ReasonRebindWaitingForIdle = "RebindWaitingForIdle"
	// ReasonUnbound: the claim has no Session to compare.
	ReasonUnbound = "Unbound"
)

// BoundSession identifies the kagent Session bound to an AgentClaim.
type BoundSession struct {
	// ID of the Session. It is also the A2A context ID of the seat's
	// conversation.
	// +kubebuilder:validation:MinLength=1
	// +required
	ID string `json:"id"`

	// Revision is the Agent revision the Session pins.
	// +optional
	Revision string `json:"revision,omitempty"`

	// AgentUID is the UID the Agent had when the Session was requested. A
	// Session whose Agent has since been deleted and created again is
	// replaced.
	// +optional
	AgentUID string `json:"agentUID,omitempty"`
}

// SeatAssignment identifies the work that reserves a claim's Session.
type SeatAssignment struct {
	// Name is the Assignment in the claim's namespace.
	Name string `json:"name"`
	// UID distinguishes the Assignment from any replacement with the same name.
	UID string `json:"uid"`
	// SessionID is the binding the seat reserved for this work.
	SessionID string `json:"sessionID"`
}

// AgentClaimStatus reports the binding of an AgentClaim.
type AgentClaimStatus struct {
	// ObservedGeneration is the generation of the claim this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase is Pending while the claim has no usable Session and Bound while
	// it has one.
	// +optional
	Phase AgentClaimPhase `json:"phase,omitempty"`

	// Bindings counts the Sessions the claim has requested. The count and the
	// claim's UID form the request ID of each Session, which makes a repeated
	// request return the same Session.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Bindings int64 `json:"bindings,omitempty"`

	// Session is the Session kagent created for the latest request. It is
	// unset while that request is unconfirmed.
	// +optional
	Session *BoundSession `json:"session,omitempty"`

	// ActiveAssignment reserves one Session for admitted work through task
	// completion or cancellation. Queued work does not reserve a Session.
	// +optional
	ActiveAssignment *SeatAssignment `json:"activeAssignment,omitempty"`

	// Replacing is true while the controller is deleting an outdated Session.
	// The seat waits to admit work until replacement is resolved.
	// +optional
	Replacing bool `json:"replacing,omitempty"`

	// ResetSessionID identifies a bound Session queued for replacement after an
	// Assignment completed under the claim's resetPolicy. The seat waits to
	// admit new work until the Session is replaced.
	// +optional
	ResetSessionID string `json:"resetSessionID,omitempty"`

	// Conditions report the state of the binding. Bound is True while the
	// claim has a Session that accepts work. RevisionCurrent is True while
	// that Session pins the Agent's latest successful revision.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PendingReset reports whether the claim's current Session is waiting to be
// replaced before admitting new work.
func (s *AgentClaimStatus) PendingReset() bool {
	return s.ResetSessionID != "" && s.Session != nil && s.ResetSessionID == s.Session.ID
}

// AgentClaim is a durable seat for one kagent Agent. It binds to a kagent
// Session and stays bound as Sessions are replaced, so work addressed to the
// claim reaches the same seat for as long as the claim exists.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=slipway
// +kubebuilder:printcolumn:name="Agent",type="string",JSONPath=".spec.agentRef.name"
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Session",type="string",JSONPath=".status.session.id"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type AgentClaim struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="self.agentRef == oldSelf.agentRef",message="agentRef is immutable"
	// +required
	Spec AgentClaimSpec `json:"spec"`
	// +optional
	Status AgentClaimStatus `json:"status,omitempty"`
}

// AgentClaimList contains a list of AgentClaims.
// +kubebuilder:object:root=true
type AgentClaimList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentClaim `json:"items"`
}
