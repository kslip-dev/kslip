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

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// VerifierParam declares a named KSLIP_PARAM_<NAME> input accepted by a Verifier image.
type VerifierParam struct {
	// Name is the parameter key exposed as KSLIP_PARAM_<UPPER(NAME)>.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]{0,62}$`
	Name string `json:"name"`
	// Description explains how the verifier uses this parameter.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	Description string `json:"description,omitempty"`
	// Required rejects WorkflowRun verify steps that omit this parameter from
	// both verify.params and inputsFrom (unless Default is non-empty).
	// +optional
	Required bool `json:"required,omitempty"`
	// Default supplies a fallback parameter value when a step omits this key.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	Default string `json:"default,omitempty"`
}

// VerifierSpec declares a trusted, digest-pinned verification Job image.
type VerifierSpec struct {
	// Image is an OCI image reference pinned by a sha256 digest.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^[^@[:space:]]+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`
	// Description summarizes what this verifier checks.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	Description string `json:"description,omitempty"`
	// AllowedNamespaces restricts which namespaces may reference this Verifier.
	// Empty allows every namespace.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	AllowedNamespaces []string `json:"allowedNamespaces,omitempty"`
	// DefaultTimeoutSeconds overrides the 600s default Job timeout when a step
	// omits timeoutSeconds.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3600
	DefaultTimeoutSeconds int32 `json:"defaultTimeoutSeconds,omitempty"`
	// Params documents optional and required KSLIP_PARAM_<NAME> inputs accepted
	// by this verifier and supplies default values when a step omits them.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	Params []VerifierParam `json:"params,omitempty"`
}

// Verifier registers an operator-trusted verification Job image by digest.
// Because Verifiers are cluster-scoped, operators can add or update verifier
// images dynamically without restarting the controller or allowing namespace
// users to modify verifier images.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,categories=kslip
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=".spec.image"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type Verifier struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              VerifierSpec `json:"spec"`
}

// VerifierList lists Verifiers.
// +kubebuilder:object:root=true
type VerifierList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Verifier `json:"items"`
}
