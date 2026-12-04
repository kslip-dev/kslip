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
)

// Labels an AgentSet puts on the AgentClaims it creates.
const (
	// LabelAgentSetName holds the name of the AgentSet a claim belongs to.
	LabelAgentSetName = "kslip.dev/agentset-name"
	// LabelClaimGroup holds the name of the claim's group in its AgentSet.
	LabelClaimGroup = "kslip.dev/claim-group"
	// LabelClaimIndex holds the claim's position in its group, counted from
	// zero.
	LabelClaimIndex = "kslip.dev/claim-index"
)

// ClaimTemplateMetadata is the metadata an AgentSet gives each AgentClaim of
// a group.
type ClaimTemplateMetadata struct {
	// Labels added to each claim. The labels kslip sets on a claim, which
	// name its set, group and index, take precedence over these.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`

	// Annotations added to each claim.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// AgentClaimTemplate describes the AgentClaims of a group.
type AgentClaimTemplate struct {
	// Metadata holds the labels and annotations of each claim.
	// +optional
	Metadata ClaimTemplateMetadata `json:"metadata,omitempty"`

	// Spec is the spec of each claim.
	// +required
	Spec AgentClaimSpec `json:"spec"`
}

// ClaimGroup is a named group of identical seats in an AgentSet.
type ClaimGroup struct {
	// Name of the group, unique in the set. Each claim of the group is named
	// after the set, the group and the claim's index: a set named checkout
	// with a group named builder has the claims checkout-builder-0,
	// checkout-builder-1 and so on.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Replicas is the number of claims in the group. Lowering it deletes the
	// claims with the highest indexes, and their Sessions with them.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// Template describes each claim of the group. A change to the Agent it
	// references replaces the group's claims, because a claim cannot move to
	// another Agent. Any other change is applied to the claims in place.
	// +required
	Template AgentClaimTemplate `json:"template"`
}

// AgentSetSpec describes the seats of an AgentSet.
type AgentSetSpec struct {
	// Claims lists the groups of seats in the set.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +required
	Claims []ClaimGroup `json:"claims"`
}

const (
	// AgentSetConditionReady is True while every claim the set declares
	// exists and is bound.
	AgentSetConditionReady = "Ready"
)

// Reasons reported on the AgentSet Ready condition.
const (
	// ReasonAllClaimsBound: every declared claim exists and is bound.
	ReasonAllClaimsBound = "AllClaimsBound"
	// ReasonClaimsPending: a declared claim is missing or unbound.
	ReasonClaimsPending = "ClaimsPending"
	// ReasonClaimNameTaken: an AgentClaim the set does not own has the name
	// of one of the set's claims.
	ReasonClaimNameTaken = "ClaimNameTaken"
)

// ClaimGroupStatus reports the claims of one group.
type ClaimGroupStatus struct {
	// Name of the group.
	// +required
	Name string `json:"name"`

	// Replicas is the number of claims the group declares.
	// +required
	Replicas int32 `json:"replicas"`

	// Bound is the number of those claims that are bound.
	// +required
	Bound int32 `json:"bound"`

	// Current is the number of bound claims in the group whose Session pins
	// the Agent's latest successful revision.
	// +optional
	Current int32 `json:"current,omitempty"`
}

// AgentSetStatus reports the claims of an AgentSet.
type AgentSetStatus struct {
	// ObservedGeneration is the generation of the set this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Replicas is the number of claims the set declares, across its groups.
	// +optional
	Replicas int32 `json:"replicas"`

	// BoundReplicas is the number of those claims that are bound.
	// +optional
	BoundReplicas int32 `json:"boundReplicas"`

	// CurrentReplicas is the number of bound claims across all groups whose
	// Session pins the Agent's latest successful revision.
	// +optional
	CurrentReplicas int32 `json:"currentReplicas,omitempty"`

	// Claims reports each group, in the order the spec lists them.
	// +listType=map
	// +listMapKey=name
	// +optional
	Claims []ClaimGroupStatus `json:"claims,omitempty"`

	// Conditions report the state of the set. Ready is True while every
	// claim the set declares exists and is bound.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AgentSet declares a team of seats: named groups of AgentClaims, each group
// a number of identical claims for one kagent Agent. The set creates the
// claims, keeps them as declared, and deletes them with itself.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:printcolumn:name="Claims",type="integer",JSONPath=".status.replicas"
// +kubebuilder:printcolumn:name="Bound",type="integer",JSONPath=".status.boundReplicas"
// +kubebuilder:printcolumn:name="Current",type="integer",JSONPath=".status.currentReplicas"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 63",message="an AgentSet name is at most 63 characters"
type AgentSet struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec AgentSetSpec `json:"spec"`
	// +optional
	Status AgentSetStatus `json:"status,omitempty"`
}

// AgentSetList contains a list of AgentSets.
// +kubebuilder:object:root=true
type AgentSetList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentSet `json:"items"`
}
