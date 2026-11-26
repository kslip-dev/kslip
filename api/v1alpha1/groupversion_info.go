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

// Package v1alpha1 contains the slipway.dev/v1alpha1 API.
// +kubebuilder:object:generate=true
// +groupName=slipway.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is the group and version of the types in this package.
	GroupVersion = schema.GroupVersion{Group: "slipway.dev", Version: "v1alpha1"}

	// SchemeBuilder registers the types in this package with a scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds the types in this package to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

// addKnownTypes registers every kind in this package.
func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion,
		&AgentClaim{},
		&AgentClaimList{},
		&AgentSet{},
		&AgentSetList{},
		&Assignment{},
		&AssignmentList{},
		&Change{},
		&ChangeList{},
		&PathLease{},
		&PathLeaseList{},
		&Verifier{},
		&VerifierList{},
		&WorkflowRun{},
		&WorkflowRunList{},
		&WorkflowBacklog{},
		&WorkflowBacklogList{},
		&WorkflowSchedule{},
		&WorkflowScheduleList{},
		&WorkflowDispatch{},
		&WorkflowDispatchList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}
