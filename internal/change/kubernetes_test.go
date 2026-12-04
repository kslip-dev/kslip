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

package change

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kslipv1alpha1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/controller"
)

func changeKubernetes(t *testing.T, objects ...client.Object) *Kubernetes {
	t.Helper()
	scheme := runtime.NewScheme()
	NewWithT(t).Expect(kslipv1alpha1.AddToScheme(scheme)).To(Succeed())
	// The fake client does not advance the generation on a spec update.
	return &Kubernetes{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&kslipv1alpha1.PathLease{}).
		WithIndex(&kslipv1alpha1.PathLease{}, "spec.repository", func(object client.Object) []string {
			return []string{object.(*kslipv1alpha1.PathLease).Spec.Repository}
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			List: listChangeAssignments,
			Update: func(ctx context.Context, c client.WithWatch, object client.Object, opts ...client.UpdateOption) error {
				object.SetGeneration(object.GetGeneration() + 1)
				return c.Update(ctx, object, opts...)
			},
		}).Build()}
}

// The fake client does not implement the Assignment queue's inequality selectors.
func listChangeAssignments(ctx context.Context, c client.WithWatch, out client.ObjectList, opts ...client.ListOption) error {
	queue, ok := out.(*kslipv1alpha1.AssignmentList)
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if !ok || options.FieldSelector == nil {
		return c.List(ctx, out, opts...)
	}
	if err := c.List(ctx, queue, client.InNamespace(options.Namespace)); err != nil {
		return err
	}
	queue.Items = slices.DeleteFunc(queue.Items, func(work kslipv1alpha1.Assignment) bool {
		return !options.FieldSelector.Matches(fields.Set{"spec.claimName": work.Spec.ClaimName, "status.phase": string(work.Status.Phase)})
	})
	return nil
}

func TestLandLeaseWaitsForConflictingChangeAndFencesHolder(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	const repository = "git.example.com/team/checkout"
	earlier := &kslipv1alpha1.PathLease{
		Namespace: "team", Name: "change-build", CreationTimestamp: metav1.NewTime(time.Now().Add(-5 * time.Second)),
		Spec: kslipv1alpha1.PathLeaseSpec{
			Repository: repository, Holder: "change-build", Writes: []kslipv1alpha1.PathPattern{"internal/cart.go"},
			Mode: kslipv1alpha1.PathLeaseOrdered, LeaseDurationSeconds: 300,
		},
	}
	kube := changeKubernetes(t, earlier)
	key := LeaseKey{Namespace: "team", Name: "workflow-land", Holder: "workflow-land"}
	req := LeaseRequest{Key: key, Repository: repository, Writes: []kslipv1alpha1.PathPattern{"internal/**"}}
	g.Expect(kube.AcquireLease(ctx, req)).To(Succeed())
	g.Expect(kube.AcquireLease(ctx, req)).To(Succeed())
	wrong := key
	wrong.Holder = "different-workflow"
	g.Expect(kube.ReleaseLease(ctx, wrong)).To(Succeed())
	_, err := kube.LeaseUID(ctx, wrong)
	g.Expect(err).To(MatchError(ErrLeaseUnavailable))

	reconciler := &controller.PathLeaseReconciler{Client: kube.Client, Recorder: events.NewFakeRecorder(10)}
	ledger := client.ObjectKey{Namespace: key.Namespace, Name: repository}
	request := ctrl.Request{NamespacedName: ledger}
	// The fake Create starts with a zero timestamp. Preserve the ordering the
	// API server records for the later lease.
	issued := &kslipv1alpha1.PathLease{}
	g.Expect(kube.Client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name}, issued)).To(Succeed())
	issued.CreationTimestamp = metav1.Now()
	g.Expect(kube.Client.Update(ctx, issued)).To(Succeed())
	_, err = reconciler.Reconcile(ctx, request)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(MatchError(ContainSubstring("waiting to merge")))
	g.Expect(kube.Client.Delete(ctx, earlier)).To(Succeed())
	_, err = reconciler.Reconcile(ctx, request)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(Succeed())
	g.Expect(kube.ReleaseLease(ctx, key)).To(Succeed())
	_, err = kube.LeaseUID(ctx, key)
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

func TestResolveSeatsPrefersIdlePlannerAndCountsBoundBuilders(t *testing.T) {
	g := NewWithT(t)
	group := func(name string, replicas int32) kslipv1alpha1.ClaimGroup {
		return kslipv1alpha1.ClaimGroup{
			Name: name, Replicas: &replicas, Template: kslipv1alpha1.AgentClaimTemplate{
				Spec: kslipv1alpha1.AgentClaimSpec{AgentRef: kslipv1alpha1.AgentReference{Name: name}},
			},
		}
	}
	set := &kslipv1alpha1.AgentSet{
		Namespace: "team", Name: "checkout", UID: "set-uid",
		Spec: kslipv1alpha1.AgentSetSpec{Claims: []kslipv1alpha1.ClaimGroup{group("planner", 2), group("builder", 12)}},
	}
	claim := func(name, role, index string) *kslipv1alpha1.AgentClaim {
		return &kslipv1alpha1.AgentClaim{
			Namespace: set.Namespace, Name: name,
			Labels: map[string]string{
				kslipv1alpha1.LabelAgentSetName: set.Name,
				kslipv1alpha1.LabelClaimGroup:   role,
				kslipv1alpha1.LabelClaimIndex:   index,
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, kslipv1alpha1.GroupVersion.WithKind("AgentSet"))},
			Spec:            kslipv1alpha1.AgentClaimSpec{AgentRef: kslipv1alpha1.AgentReference{Name: role}},
			Status:          kslipv1alpha1.AgentClaimStatus{Phase: kslipv1alpha1.AgentClaimBound, Session: &kslipv1alpha1.BoundSession{}},
		}
	}
	foreign := claim("builder-0", "builder", "0")
	foreign.OwnerReferences[0].UID = "other-set"
	stale := claim("builder-12", "builder", "12")
	queuedPlanner := claim("planner-0", "planner", "0")
	planner := claim("planner-1", "planner", "1")
	first, second := claim("builder-2", "builder", "2"), claim("builder-10", "builder", "10")
	first.Status.ActiveAssignment = &kslipv1alpha1.SeatAssignment{Name: "running-work"}
	queued := &kslipv1alpha1.Assignment{
		Namespace: set.Namespace, Name: "other-work",
		Spec: kslipv1alpha1.AssignmentSpec{ClaimName: queuedPlanner.Name},
	}
	kube := changeKubernetes(t, set, queuedPlanner, planner, first, second, foreign, stale, queued)

	resolved, err := kube.ResolveSeats(t.Context(), &kslipv1alpha1.Change{
		Namespace: set.Namespace,
		Spec:      kslipv1alpha1.ChangeSpec{AgentSet: set.Name, PlannerGroup: "planner", BuilderGroup: "builder"},
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(resolved.Planner).To(Equal(planner.Name))
	g.Expect(resolved.Builders).To(Equal([]string{first.Name, second.Name}))
}

func TestLeaseOperationsProtectOwnershipAndExpiry(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube := changeKubernetes(t)
	key := LeaseKey{Namespace: "team", Name: "task-01", Holder: "task-01"}
	req := LeaseRequest{Key: key, Repository: "git.example.com/team/checkout", Writes: []kslipv1alpha1.PathPattern{"internal/**"}}
	g.Expect(kube.AcquireLease(ctx, req)).To(Succeed())
	g.Expect(kube.AcquireLease(ctx, req)).To(Succeed())
	unowned := key
	unowned.Holder = "other-run"
	g.Expect(kube.VerifyMergeLease(ctx, unowned)).To(MatchError(ContainSubstring("different holder")))
	lease := &kslipv1alpha1.PathLease{}
	name := client.ObjectKey{Namespace: key.Namespace, Name: key.Name}
	g.Expect(kube.Client.Get(ctx, name, lease)).To(Succeed())
	g.Expect(lease.Spec.Repository).To(Equal(req.Repository))
	g.Expect(lease.Spec.Writes).To(Equal(req.Writes))
	g.Expect(lease.Spec.LeaseDurationSeconds).To(Equal(int32(300)))

	lease.Spec.RenewTime = new(metav1.NewMicroTime(time.Now().Add(-90 * time.Second)))
	g.Expect(kube.Client.Update(ctx, lease)).To(Succeed())
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(MatchError(ContainSubstring("waiting to merge")))
	status, err := kube.RenewLease(ctx, key)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(status).To(Equal(LeaseStatus{}))
	g.Expect(kube.Client.Get(ctx, name, lease)).To(Succeed())
	g.Expect(time.Until(lease.ExpiresAt())).To(BeNumerically(">", 4*time.Minute+55*time.Second))

	lease.Status.Phase = kslipv1alpha1.PathLeaseHeld
	lease.Status.ObservedGeneration = lease.Generation
	lease.Status.Conditions = []metav1.Condition{{Type: kslipv1alpha1.PathLeaseConditionMergeReady, Status: metav1.ConditionTrue}}
	g.Expect(kube.Client.Status().Update(ctx, lease)).To(Succeed())
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(Succeed())
	// A lease long enough for Git to exit may still expire during readback.
	lease.Spec.RenewTime = new(metav1.NewMicroTime(time.Now().Add(-5*time.Minute + 2*pushTimeout)))
	g.Expect(kube.Client.Update(ctx, lease)).To(Succeed())
	lease.Status.ObservedGeneration = lease.Generation
	g.Expect(kube.Client.Status().Update(ctx, lease)).To(Succeed())
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(MatchError(ContainSubstring("needs renewal before merging")))
	lease.Spec.RenewTime = new(metav1.NewMicroTime(time.Now().Add(-5 * time.Minute)))
	g.Expect(kube.Client.Update(ctx, lease)).To(Succeed())
	_, err = kube.RenewLease(ctx, key)
	g.Expect(err).To(MatchError(ContainSubstring("expired")))
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(MatchError(ContainSubstring("expired")))
}

func TestRenewLeasePreservesSchedulingStatusAndRequiresFreshMergeAuthorization(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	key := LeaseKey{Namespace: "team", Name: "task-01", Holder: "task-01"}
	lease := &kslipv1alpha1.PathLease{
		Namespace: key.Namespace, Name: key.Name, Generation: 2,
		Spec: kslipv1alpha1.PathLeaseSpec{
			Holder: key.Holder, LeaseDurationSeconds: 60,
			RenewTime: new(metav1.NewMicroTime(time.Now().Add(-40 * time.Second))),
		},
		Status: kslipv1alpha1.PathLeaseStatus{
			Phase: kslipv1alpha1.PathLeaseHeld, ObservedGeneration: 2,
			Conditions: []metav1.Condition{{Type: kslipv1alpha1.PathLeaseConditionMergeReady, Status: metav1.ConditionTrue}},
		},
	}
	kube := changeKubernetes(t, lease)

	status, err := kube.RenewLease(ctx, key)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(status).To(Equal(LeaseStatus{Held: true}))
	g.Expect(kube.Client.Get(ctx, client.ObjectKeyFromObject(lease), lease)).To(Succeed())
	g.Expect(lease.Spec.LeaseDurationSeconds).To(Equal(int32(300)))
	g.Expect(lease.Generation).To(Equal(int64(3)))
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(MatchError(ContainSubstring("waiting to merge")))
	lease.Status.ObservedGeneration = lease.Generation
	g.Expect(kube.Client.Status().Update(ctx, lease)).To(Succeed())
	g.Expect(kube.VerifyMergeLease(ctx, key)).To(Succeed())
	status, err = kube.RenewLease(ctx, key)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(status).To(Equal(LeaseStatus{Held: true, MergeReady: true}))
}

func TestFormatLeaseHolderLabelsAndLegacyHolderCompatibility(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()

	holder := FormatLeaseHolder("WorkflowRun", "checkout-rounding", "run-uid-1", "repo")
	g.Expect(holder).To(Equal("WorkflowRun/checkout-rounding/run-uid-1/repo"))

	longHolder := FormatLeaseHolder("WorkflowRun", strings.Repeat("a", 260), "run-uid-1", "repo")
	g.Expect(len(longHolder)).To(Equal(maxLeaseHolderLength))
	g.Expect(longHolder).To(HaveSuffix("/run-uid-1/repo"))

	labels := LeaseOwnerLabels("Change", "cart-fix")
	g.Expect(labels).To(Equal(map[string]string{
		kslipv1alpha1.LabelOwnerKind: "Change",
		kslipv1alpha1.LabelOwnerName: "cart-fix",
	}))
	longLabels := LeaseOwnerLabels("Change", strings.Repeat("b", 70))
	g.Expect(longLabels).To(Equal(map[string]string{
		kslipv1alpha1.LabelOwnerKind: "Change",
	}))

	// A pre-upgrade lease with name-only Holder is still recognized when UID matches.
	legacyLease := &kslipv1alpha1.PathLease{
		Namespace: "team", Name: "workflow-uid-lease-repository", UID: "lease-uid-legacy",
		Spec: kslipv1alpha1.PathLeaseSpec{
			Holder: "workflow-uid-lease-repository",
		},
	}
	kube := changeKubernetes(t, legacyLease)
	got, err := kube.ownedLease(ctx, LeaseKey{
		Namespace: "team",
		Name:      "workflow-uid-lease-repository",
		Holder:    "WorkflowRun/checkout/uid/repo",
		UID:       "lease-uid-legacy",
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(got.UID).To(Equal(legacyLease.UID))
}
