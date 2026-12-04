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

package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	// agentSetFieldOwner is the field manager under which an AgentSet applies
	// its claims. The API server tracks the fields it sets, so a label the
	// template drops is removed from the claims as well.
	agentSetFieldOwner = client.FieldOwner("kslip-agentset")

	// nameTakenRetryInterval paces a set that waits for a claim it does not
	// own to give up a name.
	nameTakenRetryInterval = 30 * time.Second
)

// AgentSetReconciler keeps the AgentClaims of each AgentSet as the set
// declares them.
type AgentSetReconciler struct {
	client.Client
	// Recorder publishes events about sets.
	Recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=kslip.dev,resources=agentsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=kslip.dev,resources=agentsets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=agentsets/finalizers,verbs=update
// +kubebuilder:rbac:groups=kslip.dev,resources=agentclaims,verbs=create;delete

// Reconcile creates, updates and deletes the claims of one AgentSet, and
// reports how many of them are bound.
func (r *AgentSetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	set := &kslipv1alpha1.AgentSet{}
	if err := r.Get(ctx, req.NamespacedName, set); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !set.DeletionTimestamp.IsZero() {
		// The claims carry owner references, so Kubernetes deletes them with
		// the set.
		return ctrl.Result{}, nil
	}

	owned, err := r.ownedClaims(ctx, set)
	if err != nil {
		return ctrl.Result{}, err
	}

	status := kslipv1alpha1.AgentSetStatus{
		ObservedGeneration: set.Generation,
		Conditions:         slices.Clone(set.Status.Conditions),
	}
	declared := map[string]bool{}
	var taken []string
	for i := range set.Spec.Claims {
		group := &set.Spec.Claims[i]
		replicas := int32(1)
		if group.Replicas != nil {
			replicas = *group.Replicas
		}
		groupStatus := kslipv1alpha1.ClaimGroupStatus{Name: group.Name, Replicas: replicas}
		for index := range replicas {
			name := claimName(set, group, index)
			declared[name] = true
			outcome, err := r.ensureClaim(ctx, set, group, index, name)
			if err != nil {
				return ctrl.Result{}, err
			}
			switch outcome {
			case claimBoundCurrent:
				groupStatus.Bound++
				groupStatus.Current++
			case claimBound:
				groupStatus.Bound++
			case claimNameTaken:
				taken = append(taken, name)
			}
		}
		status.Claims = append(status.Claims, groupStatus)
		status.Replicas += groupStatus.Replicas
		status.BoundReplicas += groupStatus.Bound
		status.CurrentReplicas += groupStatus.Current
	}

	// Claims the set no longer declares: a group that was removed, or indexes
	// past a group's replicas.
	for name, claim := range owned {
		if declared[name] || !claim.DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.Delete(ctx, claim); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
		telemetry.RecordAgentSetClaimOp(ctx, "deleted")
		r.Recorder.Eventf(set, claim, corev1.EventTypeNormal, "ClaimDeleted", "DeleteClaim",
			"Deleted AgentClaim %s, which the set does not declare", name)
	}

	result := ctrl.Result{}
	switch {
	case len(taken) > 0:
		setCondition(&status.Conditions, set.Generation, kslipv1alpha1.AgentSetConditionReady, metav1.ConditionFalse,
			kslipv1alpha1.ReasonClaimNameTaken,
			fmt.Sprintf("AgentClaims the set does not own hold the names of its claims: %s", boundedNameList(taken)))
		result.RequeueAfter = nameTakenRetryInterval
	case status.BoundReplicas == status.Replicas:
		setCondition(&status.Conditions, set.Generation, kslipv1alpha1.AgentSetConditionReady, metav1.ConditionTrue,
			kslipv1alpha1.ReasonAllClaimsBound, fmt.Sprintf("All %d claims are bound", status.Replicas))
	default:
		setCondition(&status.Conditions, set.Generation, kslipv1alpha1.AgentSetConditionReady, metav1.ConditionFalse,
			kslipv1alpha1.ReasonClaimsPending, fmt.Sprintf("%d of %d claims are bound", status.BoundReplicas, status.Replicas))
	}

	if !equality.Semantic.DeepEqual(set.Status, status) {
		set.Status = status
		if err := r.Status().Update(ctx, set); err != nil {
			return ctrl.Result{}, err
		}
	}
	return result, nil
}

// ownedClaims returns the claims the set controls, by name.
func (r *AgentSetReconciler) ownedClaims(
	ctx context.Context, set *kslipv1alpha1.AgentSet,
) (map[string]*kslipv1alpha1.AgentClaim, error) {
	claims := &kslipv1alpha1.AgentClaimList{}
	err := r.List(ctx, claims, client.InNamespace(set.Namespace),
		client.MatchingLabels{kslipv1alpha1.LabelAgentSetName: set.Name})
	if err != nil {
		return nil, err
	}
	owned := map[string]*kslipv1alpha1.AgentClaim{}
	for i := range claims.Items {
		if metav1.IsControlledBy(&claims.Items[i], set) {
			owned[claims.Items[i].Name] = &claims.Items[i]
		}
	}
	return owned, nil
}

// claimOutcome is the state of one declared claim after it is ensured.
type claimOutcome int

const (
	// claimPending means the claim exists, or is on its way, and is unbound.
	claimPending claimOutcome = iota
	// claimBound means the claim exists and is bound, but its Session is not on
	// the latest Agent revision.
	claimBound
	// claimBoundCurrent means the claim exists, is bound, and pins the latest
	// successful Agent revision.
	claimBoundCurrent
	// claimNameTaken means a claim the set does not own holds the name.
	claimNameTaken
)

// ensureClaim brings one declared claim to what its group's template
// describes.
func (r *AgentSetReconciler) ensureClaim(
	ctx context.Context, set *kslipv1alpha1.AgentSet, group *kslipv1alpha1.ClaimGroup, index int32, name string,
) (claimOutcome, error) {
	current := &kslipv1alpha1.AgentClaim{}
	err := r.Get(ctx, types.NamespacedName{Namespace: set.Namespace, Name: name}, current)
	switch {
	case apierrors.IsNotFound(err):
		current = nil
	case err != nil:
		return claimPending, err
	case !metav1.IsControlledBy(current, set):
		telemetry.RecordAgentSetClaimOp(ctx, "name_taken")
		return claimNameTaken, nil
	case !current.DeletionTimestamp.IsZero():
		// The claim is created again once this one is gone.
		return claimPending, nil
	}

	if current != nil && current.Spec.AgentRef != group.Template.Spec.AgentRef {
		// A claim cannot move to another Agent. Deleting it deletes its
		// Session, and the claim created in its place binds to the new Agent.
		if err := r.Delete(ctx, current); client.IgnoreNotFound(err) != nil {
			return claimPending, err
		}
		telemetry.RecordAgentSetClaimOp(ctx, "replaced")
		r.Recorder.Eventf(set, current, corev1.EventTypeNormal, "ClaimReplaced", "ReplaceClaim",
			"Replacing AgentClaim %s: its group references Agent %q", name, group.Template.Spec.AgentRef.Name)
		return claimPending, nil
	}

	if current == nil {
		// Create a minimal claim first so a foreign claim that already exists
		// on the API server (but not yet in the cache) is never hijacked by
		// SSA ForceOwnership, then immediately SSA-apply template fields so
		// agentSetFieldOwner owns them for future in-place pruning.
		created := &kslipv1alpha1.AgentClaim{
			Namespace: set.Namespace,
			Name:      name,
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(set, kslipv1alpha1.GroupVersion.WithKind("AgentSet")),
			},
			Spec: kslipv1alpha1.AgentClaimSpec{
				AgentRef: group.Template.Spec.AgentRef,
			},
		}
		err := r.Create(ctx, created)
		if apierrors.IsAlreadyExists(err) {
			return claimPending, nil
		}
		if err != nil {
			return claimPending, fmt.Errorf("create AgentClaim %s: %w", name, err)
		}
		if err := r.Apply(ctx, desiredClaim(set, group, index, name, created.UID), agentSetFieldOwner, client.ForceOwnership); err != nil {
			return claimPending, fmt.Errorf("apply AgentClaim %s: %w", name, err)
		}
		telemetry.RecordAgentSetClaimOp(ctx, "created")
		r.Recorder.Eventf(set, nil, corev1.EventTypeNormal, "ClaimCreated", "CreateClaim", "Created AgentClaim %s", name)
		return claimPending, nil
	}
	if !claimMatchesDesired(current, set, group, index) {
		if err := r.Apply(ctx, desiredClaim(set, group, index, name, current.UID), agentSetFieldOwner, client.ForceOwnership); err != nil {
			return claimPending, fmt.Errorf("apply AgentClaim %s: %w", name, err)
		}
	}
	if current.Status.Phase == kslipv1alpha1.AgentClaimBound {
		if meta.IsStatusConditionTrue(current.Status.Conditions, kslipv1alpha1.AgentClaimConditionRevisionCurrent) {
			return claimBoundCurrent, nil
		}
		return claimBound, nil
	}
	return claimPending, nil
}

func claimMatchesDesired(
	current *kslipv1alpha1.AgentClaim, set *kslipv1alpha1.AgentSet, group *kslipv1alpha1.ClaimGroup, index int32,
) bool {
	if current.Spec.AgentRef != group.Template.Spec.AgentRef ||
		effectiveRebindPolicy(current.Spec.RebindPolicy) != effectiveRebindPolicy(group.Template.Spec.RebindPolicy) ||
		effectiveResetPolicy(current.Spec.ResetPolicy) != effectiveResetPolicy(group.Template.Spec.ResetPolicy) {
		return false
	}
	if !maps.Equal(current.Labels, desiredLabels(set, group, index)) {
		return false
	}
	return maps.Equal(current.Annotations, group.Template.Metadata.Annotations)
}

func effectiveRebindPolicy(policy kslipv1alpha1.RebindPolicy) kslipv1alpha1.RebindPolicy {
	if policy == "" {
		return kslipv1alpha1.RebindAlways
	}
	return policy
}

func effectiveResetPolicy(policy kslipv1alpha1.ResetPolicy) kslipv1alpha1.ResetPolicy {
	if policy == "" {
		return kslipv1alpha1.ResetNever
	}
	return policy
}

func desiredLabels(set *kslipv1alpha1.AgentSet, group *kslipv1alpha1.ClaimGroup, index int32) map[string]string {
	// The set's own labels win over the template's.
	labels := maps.Clone(group.Template.Metadata.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[kslipv1alpha1.LabelAgentSetName] = set.Name
	labels[kslipv1alpha1.LabelClaimGroup] = group.Name
	labels[kslipv1alpha1.LabelClaimIndex] = strconv.Itoa(int(index))
	return labels
}

// claimName names the claim at an index of a group.
func claimName(set *kslipv1alpha1.AgentSet, group *kslipv1alpha1.ClaimGroup, index int32) string {
	return fmt.Sprintf("%s-%s-%d", set.Name, group.Name, index)
}

// desiredClaim describes a claim exactly as the set declares it, holding
// only the fields the set manages.
func desiredClaim(
	set *kslipv1alpha1.AgentSet, group *kslipv1alpha1.ClaimGroup, index int32, name string, uid types.UID,
) runtime.ApplyConfiguration {
	claim := &unstructured.Unstructured{}
	claim.SetAPIVersion(kslipv1alpha1.GroupVersion.String())
	claim.SetKind("AgentClaim")
	claim.SetNamespace(set.Namespace)
	claim.SetName(name)
	if uid != "" {
		claim.SetUID(uid)
	}

	claim.SetLabels(desiredLabels(set, group, index))
	if len(group.Template.Metadata.Annotations) > 0 {
		claim.SetAnnotations(group.Template.Metadata.Annotations)
	}
	claim.SetOwnerReferences([]metav1.OwnerReference{
		*metav1.NewControllerRef(set, kslipv1alpha1.GroupVersion.WithKind("AgentSet")),
	})

	spec := map[string]any{
		"agentRef": map[string]any{"name": group.Template.Spec.AgentRef.Name},
	}
	if group.Template.Spec.RebindPolicy != "" {
		spec["rebindPolicy"] = string(group.Template.Spec.RebindPolicy)
	}
	if group.Template.Spec.ResetPolicy != "" {
		spec["resetPolicy"] = string(group.Template.Spec.ResetPolicy)
	}
	claim.Object["spec"] = spec
	return client.ApplyConfigurationFromUnstructured(claim)
}

const maxListedNames = 20

// boundedNameList joins object names while keeping condition messages well
// within the Kubernetes 32 KiB condition message limit.
func boundedNameList(names []string) string {
	if len(names) <= maxListedNames {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(names[:maxListedNames], ", "), len(names)-maxListedNames)
}

// setCondition sets one condition in a list.
func setCondition(
	conditions *[]metav1.Condition, generation int64, conditionType string, status metav1.ConditionStatus, reason, message string,
) {
	meta.SetStatusCondition(conditions, metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
	})
}

// SetupWithManager registers the reconciler with the manager.
func (r *AgentSetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Reconcile when an owned claim's spec, metadata, deletion state or bound
	// phase changes, ignoring assignment reservation churn on status.
	ownedClaimChanges := predicate.Funcs{
		UpdateFunc: func(update event.UpdateEvent) bool {
			before := update.ObjectOld.(*kslipv1alpha1.AgentClaim)
			after := update.ObjectNew.(*kslipv1alpha1.AgentClaim)
			return before.Generation != after.Generation ||
				before.Status.Phase != after.Status.Phase ||
				meta.IsStatusConditionTrue(before.Status.Conditions, kslipv1alpha1.AgentClaimConditionRevisionCurrent) !=
					meta.IsStatusConditionTrue(after.Status.Conditions, kslipv1alpha1.AgentClaimConditionRevisionCurrent) ||
				before.DeletionTimestamp.IsZero() != after.DeletionTimestamp.IsZero() ||
				!maps.Equal(before.Labels, after.Labels) ||
				!maps.Equal(before.Annotations, after.Annotations) ||
				!equality.Semantic.DeepEqual(before.OwnerReferences, after.OwnerReferences)
		},
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("agentset").
		// The set's own status writes say nothing the reconciler acts on.
		For(&kslipv1alpha1.AgentSet{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// A claim that binds, unbinds or is deleted changes what the set
		// reports and may need to be created again.
		Owns(&kslipv1alpha1.AgentClaim{}, builder.WithPredicates(ownedClaimChanges)).
		Complete(r)
}
