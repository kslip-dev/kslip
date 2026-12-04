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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PathLeaseMode decides how a PathLease treats leases that conflict with it.
// +kubebuilder:validation:Enum=Ordered;Exclusive
type PathLeaseMode string

const (
	// PathLeaseOrdered lets conflicting work proceed at the same time and
	// fixes the order in which it merges: the earlier lease first.
	PathLeaseOrdered PathLeaseMode = "Ordered"
	// PathLeaseExclusive keeps conflicting work from proceeding at the same
	// time: the later lease waits until the earlier one is gone.
	PathLeaseExclusive PathLeaseMode = "Exclusive"
)

// PathPattern describes a set of paths in a repository, relative to its root.
// Segments are separated by slashes. A segment that is exactly ** stands for
// any number of segments, including none. In any other segment, * stands for
// any run of characters within the segment.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=256
// +kubebuilder:validation:Pattern=`^([^/.][^/]*|\.[^/.][^/]*|\.\.[^/]+)(/([^/.][^/]*|\.[^/.][^/]*|\.\.[^/]+))*$`
type PathPattern string

// PathLeaseSpec describes the paths a piece of work touches.
// +kubebuilder:validation:XValidation:rule="self.repository == oldSelf.repository",message="repository is immutable"
// +kubebuilder:validation:XValidation:rule="self.writes == oldSelf.writes",message="writes is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.reads) == has(oldSelf.reads)",message="reads is immutable"
// +kubebuilder:validation:XValidation:rule="self.mode == oldSelf.mode",message="mode is immutable"
// +kubebuilder:validation:XValidation:rule="self.holder == oldSelf.holder",message="holder is immutable"
type PathLeaseSpec struct {
	// Repository identifies the repository the paths belong to, as a host,
	// optional port and path without a scheme: github.com/acme/checkout.
	// Leases are compared only with leases of the same namespace that name
	// the same repository, written the same way.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`
	// +required
	Repository string `json:"repository"`

	// Writes lists the paths the work changes.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +required
	Writes []PathPattern `json:"writes"`

	// Reads lists the paths the work depends on without changing them. A
	// change to one of them by another piece of work conflicts with this
	// lease.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="reads is immutable"
	// +listType=atomic
	// +optional
	Reads []PathPattern `json:"reads,omitempty"`

	// Mode decides how the lease treats the leases it conflicts with.
	//
	// Ordered lets conflicting work proceed at the same time and fixes the
	// order in which it merges: the earlier lease first.
	//
	// Exclusive keeps conflicting work from proceeding at the same time. When
	// either of two conflicting leases is Exclusive, the later one waits
	// until the earlier one is deleted or expires.
	// +kubebuilder:default=Ordered
	// +optional
	Mode PathLeaseMode `json:"mode,omitempty"`

	// Holder identifies the work that holds the lease, in whatever form its
	// owner uses.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Holder string `json:"holder"`

	// LeaseDurationSeconds is how long the lease lasts without being renewed.
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=1
	// +optional
	LeaseDurationSeconds int32 `json:"leaseDurationSeconds,omitempty"`

	// RenewTime is when the holder last renewed the lease. The lease expires
	// LeaseDurationSeconds after it, or after the lease's creation when it is
	// unset. The holder renews the lease by setting it to the present time.
	// +optional
	RenewTime *metav1.MicroTime `json:"renewTime,omitempty"`
}

// PathLeasePhase summarizes the state of a PathLease.
// +kubebuilder:validation:Enum=Pending;Held;Expired
type PathLeasePhase string

const (
	// PathLeasePending means the lease waits for earlier leases it conflicts
	// with.
	PathLeasePending PathLeasePhase = "Pending"
	// PathLeaseHeld means the lease is held and its work may proceed.
	PathLeaseHeld PathLeasePhase = "Held"
	// PathLeaseExpired means the lease was not renewed in time. An expired
	// lease is not compared with other leases, and renewing it does not
	// revive it.
	PathLeaseExpired PathLeasePhase = "Expired"
)

const (
	// PathLeaseConditionHeld is True while the lease is held and its work may
	// proceed.
	PathLeaseConditionHeld = "Held"
	// PathLeaseConditionMergeReady is True while the lease is held and no
	// earlier lease it conflicts with remains, so its work may merge.
	PathLeaseConditionMergeReady = "MergeReady"
)

// Reasons reported on PathLease conditions.
const (
	// ReasonLeaseHeld: no earlier lease keeps this one waiting.
	ReasonLeaseHeld = "Held"
	// ReasonWaitingForEarlierLeases: earlier conflicting leases keep this one
	// waiting.
	ReasonWaitingForEarlierLeases = "WaitingForEarlierLeases"
	// ReasonLeaseExpired: the lease was not renewed in time.
	ReasonLeaseExpired = "Expired"
	// ReasonNoEarlierConflicts: no earlier conflicting lease remains.
	ReasonNoEarlierConflicts = "NoEarlierConflicts"
	// ReasonEarlierLeasesMergeFirst: the work of earlier conflicting leases
	// merges first.
	ReasonEarlierLeasesMergeFirst = "EarlierLeasesMergeFirst"
	// ReasonLeaseNotHeld: the lease is not held.
	ReasonLeaseNotHeld = "NotHeld"
)

// PathLeaseConflictKind classifies how two PathLeases conflict.
// +kubebuilder:validation:Enum=WriteWrite;WriteRead;ReadWrite
type PathLeaseConflictKind string

const (
	// PathLeaseConflictWriteWrite means both leases write to a common path.
	PathLeaseConflictWriteWrite PathLeaseConflictKind = "WriteWrite"
	// PathLeaseConflictWriteRead means this lease writes to a path an earlier lease reads.
	PathLeaseConflictWriteRead PathLeaseConflictKind = "WriteRead"
	// PathLeaseConflictReadWrite means this lease reads a path an earlier lease writes.
	PathLeaseConflictReadWrite PathLeaseConflictKind = "ReadWrite"
)

// PathLeaseConflict explains why an earlier lease blocks or precedes this lease.
type PathLeaseConflict struct {
	// Lease names the earlier conflicting PathLease.
	Lease string `json:"lease"`
	// Kind classifies whether the intersection is WriteWrite, WriteRead, or ReadWrite.
	Kind PathLeaseConflictKind `json:"kind"`
	// Pattern is this lease's intersecting pattern.
	Pattern PathPattern `json:"pattern"`
	// ConflictingPattern is the earlier lease's intersecting pattern.
	ConflictingPattern PathPattern `json:"conflictingPattern"`
}

// PathLeaseStatus reports where a PathLease stands among the leases it
// conflicts with.
type PathLeaseStatus struct {
	// ObservedGeneration is the generation of the lease this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// QueuePosition is the lease's fixed place in its repository queue.
	// Smaller positions precede larger ones. An unset position means the
	// controller has not assigned one.
	// +kubebuilder:validation:Minimum=1
	// +optional
	QueuePosition int64 `json:"queuePosition,omitempty"`

	// Phase is Pending while the lease waits for earlier leases, Held while
	// its work may proceed, and Expired once it was not renewed in time.
	// +optional
	Phase PathLeasePhase `json:"phase,omitempty"`

	// WaitingFor names the earlier leases this lease waits for, in queue
	// order. The lease is Pending while there are any.
	// +listType=atomic
	// +optional
	WaitingFor []string `json:"waitingFor,omitempty"`

	// MergeAfter names the earlier leases whose work merges before this
	// lease's, in queue order.
	// +listType=atomic
	// +optional
	MergeAfter []string `json:"mergeAfter,omitempty"`

	// Conflicts records the first intersecting pattern pair for up to 16
	// earlier conflicting leases, in queue order.
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Conflicts []PathLeaseConflict `json:"conflicts,omitempty"`

	// Conditions report the state of the lease. Held is True while its work
	// may proceed. MergeReady is True while it is held and no earlier
	// conflicting lease remains.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PathLease claims paths of a repository for a piece of work: the paths it
// changes and the paths it depends on. kslip compares the leases of a
// repository, lets work on separate paths proceed freely, and orders or
// holds back work whose paths conflict.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=kslip
// +kubebuilder:selectablefield:JSONPath=".spec.repository"
// +kubebuilder:selectablefield:JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Repository",type="string",JSONPath=".spec.repository"
// +kubebuilder:printcolumn:name="Holder",type="string",JSONPath=".spec.holder"
// +kubebuilder:printcolumn:name="Mode",type="string",JSONPath=".spec.mode"
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Merge",type="string",JSONPath=".status.conditions[?(@.type=='MergeReady')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type PathLease struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec PathLeaseSpec `json:"spec"`
	// +optional
	Status PathLeaseStatus `json:"status,omitempty"`
}

// ExpiresAt returns the time the lease reaches its deadline without another renewal.
func (l *PathLease) ExpiresAt() time.Time {
	renewed := l.CreationTimestamp.Time
	if l.Spec.RenewTime != nil {
		renewed = l.Spec.RenewTime.Time
	}
	return renewed.Add(time.Duration(l.Spec.LeaseDurationSeconds) * time.Second)
}

// PathLeaseList contains a list of PathLeases.
// +kubebuilder:object:root=true
type PathLeaseList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PathLease `json:"items"`
}
