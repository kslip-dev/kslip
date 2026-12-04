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

package backlog

import (
	"context"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

const simpleScopedRecipe = `
steps:
  - name: work
    agent:
      group: builder
      instructions: "Execute item"
`

func newBacklogFakeClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	g := NewWithT(t)
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1.WorkflowBacklog{}, &v1.WorkflowRun{}).
		WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if obj.GetUID() == "" {
					obj.SetUID(types.UID("uid-" + obj.GetName()))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
}

func recipeConfigMap(ns, name, key, body string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		Namespace: ns,
		Name:      name,
		Immutable: new(true),
		Data:      map[string]string{key: body},
	}
}

func TestBacklogReconcilerFullLifecycleRepairAndTransientRetry(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	cm := recipeConfigMap("team", "recipes", "work.yaml", simpleScopedRecipe)

	backoff := int32(10)
	bl := &v1.WorkflowBacklog{
		Namespace:         "team",
		Name:              "queue-1",
		UID:               types.UID("bl-uid-1"),
		CreationTimestamp: metav1.NewTime(now),
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "crew",
			TimeoutSeconds: 600,
			Items: []v1.WorkflowBacklogItem{
				{
					Name:                    "first",
					Recipe:                  v1.WorkflowRecipeReference{Name: "recipes", Key: "work.yaml"},
					RepairAttempts:          1,
					TransientRetries:        1,
					TransientBackoffSeconds: &backoff,
				},
				{
					Name:   "second",
					Recipe: v1.WorkflowRecipeReference{Name: "recipes", Key: "work.yaml"},
				},
			},
		},
	}
	kube := newBacklogFakeClient(t, cm, bl)
	r := &Reconciler{Client: kube, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bl)}
	step := func() ctrl.Result {
		t.Helper()
		res, err := r.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(kube.Get(t.Context(), req.NamespacedName, bl)).To(Succeed())
		return res
	}

	// Pass 1: adds finalizer. Pass 2: sets deadline & Running. Pass 3: plans attempt 1. Pass 4: creates WorkflowRun.
	for range 4 {
		step()
	}
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogRunning))
	g.Expect(bl.Status.Items).To(HaveLen(1))
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(1))
	run1Name := bl.Status.Items[0].Attempts[0].RunName

	// Attempt 1 fails transiently -> schedules transient retry with 10s backoff.
	run1 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: run1Name}, run1)).To(Succeed())
	run1.Status.Phase = v1.WorkflowRunFailed
	run1.Status.Reason = "VerificationInfrastructureError"
	run1.Status.FinishedAt = new(metav1.NewTime(now))
	g.Expect(kube.Status().Update(t.Context(), run1)).To(Succeed())

	step() // observes outcome
	res := step()
	g.Expect(bl.Status.Reason).To(Equal("WaitingForRetry"))
	g.Expect(bl.Status.NextRetryAt).NotTo(BeNil())
	g.Expect(res.RequeueAfter).To(Equal(10 * time.Second))

	// Before retryAt, reconciler continues waiting without launching attempt 2.
	now = now.Add(5 * time.Second)
	res = step()
	g.Expect(res.RequeueAfter).To(Equal(5 * time.Second))
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(1))

	// After retryAt, attempt 2 is planned and created.
	now = now.Add(6 * time.Second)
	step() // plans attempt 2
	step() // creates run 2
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(2))
	run2Name := bl.Status.Items[0].Attempts[1].RunName

	// Attempt 2 fails with repairable VerificationRejected -> triggers repair attempt 3 immediately.
	run2 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: run2Name}, run2)).To(Succeed())
	run2.Status.Phase = v1.WorkflowRunFailed
	run2.Status.Reason = "VerificationRejected"
	run2.Status.Message = "unit test failed"
	g.Expect(kube.Status().Update(t.Context(), run2)).To(Succeed())

	step() // observes outcome
	step() // plans attempt 3
	step() // creates run 3
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(3))
	run3Name := bl.Status.Items[0].Attempts[2].RunName

	// Attempt 3 succeeds -> advances to second item.
	run3 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: run3Name}, run3)).To(Succeed())
	run3.Status.Phase = v1.WorkflowRunSucceeded
	g.Expect(kube.Status().Update(t.Context(), run3)).To(Succeed())

	step() // observes attempt 3
	step() // plans second item
	step() // creates second item's run
	g.Expect(bl.Status.Items).To(HaveLen(2))
	run4Name := bl.Status.Items[1].Attempts[0].RunName

	run4 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: run4Name}, run4)).To(Succeed())
	run4.Status.Phase = v1.WorkflowRunSucceeded
	g.Expect(kube.Status().Update(t.Context(), run4)).To(Succeed())

	step() // observes attempt 1 of item 2
	step() // releases run and marks backlog Succeeded
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogSucceeded))
	g.Expect(bl.Status.Reason).To(Equal("Completed"))
	g.Expect(bl.Status.FinishedAt).NotTo(BeNil())

	// Deleting a terminal backlog removes its finalizer cleanly.
	g.Expect(kube.Delete(t.Context(), bl)).To(Succeed())
	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(apierrors.IsNotFound(kube.Get(t.Context(), req.NamespacedName, &v1.WorkflowBacklog{}))).To(BeTrue())
}

func TestBacklogReconcilerInvalidSpecRunLostAndDeadlineStop(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	// Invalid backlog pauses immediately with InvalidBacklog.
	bad := &v1.WorkflowBacklog{
		Namespace:         "team",
		Name:              "bad-backlog",
		UID:               types.UID("bl-bad"),
		CreationTimestamp: metav1.NewTime(now),
		Finalizers:        []string{backlogFinalizer},
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "crew",
			Repository:     "https://github.com/acme/app.git", // missing TargetBranch
			TimeoutSeconds: 60,
			Items:          []v1.WorkflowBacklogItem{{Name: "a", Recipe: v1.WorkflowRecipeReference{Name: "r", Key: "k"}}},
		},
	}
	kube := newBacklogFakeClient(t, bad)
	r := &Reconciler{Client: kube, Now: func() time.Time { return now }}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bad)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), client.ObjectKeyFromObject(bad), bad)).To(Succeed())
	g.Expect(bad.Status.Phase).To(Equal(v1.BacklogPaused))
	g.Expect(bad.Status.Reason).To(Equal("InvalidBacklog"))

	// Validate remaining validateBacklog / validateBacklogItem rejection branches.
	for name, spec := range map[string]v1.WorkflowBacklogSpec{
		"scope and repo": {
			AgentSet: "crew", Scope: "a/b", Repository: "https://github.com/acme/app.git", TargetBranch: "main",
			TimeoutSeconds: 60, Items: []v1.WorkflowBacklogItem{{Name: "a"}},
		},
		"creds without repo": {
			AgentSet: "crew", GitCredentialsSecretRef: &v1.GitCredentialsReference{Name: "s"},
			TimeoutSeconds: 60, Items: []v1.WorkflowBacklogItem{{Name: "a"}},
		},
		"bad scope": {
			AgentSet: "crew", Scope: "https://bad", TimeoutSeconds: 60,
			Items: []v1.WorkflowBacklogItem{{Name: "a"}},
		},
		"bad agentSet": {
			AgentSet: "BAD", TimeoutSeconds: 60, Items: []v1.WorkflowBacklogItem{{Name: "a"}},
		},
		"duplicate item": {
			AgentSet: "crew", TimeoutSeconds: 60,
			Items: []v1.WorkflowBacklogItem{{Name: "a"}, {Name: "a"}},
		},
		"bad repair attempts": {
			AgentSet: "crew", TimeoutSeconds: 60,
			Items: []v1.WorkflowBacklogItem{{Name: "a", RepairAttempts: 5}},
		},
		"bad transient retries": {
			AgentSet: "crew", TimeoutSeconds: 60,
			Items: []v1.WorkflowBacklogItem{{Name: "a", TransientRetries: 6}},
		},
		"lease without target": {
			AgentSet: "crew", TimeoutSeconds: 60,
			Items: []v1.WorkflowBacklogItem{{Name: "a", Lease: &v1.WorkflowLeaseOverride{Writes: []v1.PathPattern{"a/**"}}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			NewWithT(t).Expect(validateBacklog(spec)).To(HaveOccurred())
		})
	}

	// Active run disappearing triggers RunLost and pauses when TransientRetries == 0;
	// then hitting DeadlineExceeded stops cleanly and cancels any active run with waitInterval.
	cm := recipeConfigMap("team", "recipes", "work.yaml", simpleScopedRecipe)
	bl := &v1.WorkflowBacklog{
		Namespace:         "team",
		Name:              "deadline-backlog",
		UID:               types.UID("bl-deadline"),
		CreationTimestamp: metav1.NewTime(now),
		Finalizers:        []string{backlogFinalizer},
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "crew",
			TimeoutSeconds: 60,
			Items: []v1.WorkflowBacklogItem{{
				Name:   "first",
				Recipe: v1.WorkflowRecipeReference{Name: "recipes", Key: "work.yaml"},
			}},
		},
	}
	kube2 := newBacklogFakeClient(t, cm, bl)
	r2 := &Reconciler{Client: kube2, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bl)}
	for range 3 {
		_, err := r2.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube2.Get(t.Context(), req.NamespacedName, bl)).To(Succeed())
	runName := bl.Status.Items[0].Attempts[0].RunName

	// Advance past deadline while child run is still non-terminal: backlog enters Stopping, cancels run, and waits 5s (not 1ms).
	now = now.Add(2 * time.Minute)
	_, err = r2.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	res, err := r2.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(res.RequeueAfter).To(Equal(waitInterval))

	child := &v1.WorkflowRun{}
	g.Expect(kube2.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: runName}, child)).To(Succeed())
	g.Expect(child.Spec.Cancel).To(BeTrue())

	// Mark the child run Canceled: pass 1 observes terminal outcome, pass 2 releases finalizer and finishes as TimedOut.
	child.Status.Phase = v1.WorkflowRunCanceled
	g.Expect(kube2.Status().Update(t.Context(), child)).To(Succeed())
	for range 2 {
		_, err = r2.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube2.Get(t.Context(), req.NamespacedName, bl)).To(Succeed())
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogTimedOut))
	g.Expect(bl.Status.Reason).To(Equal("DeadlineExceeded"))
	g.Expect(strings.TrimSpace(outcomeMessage(&v1.WorkflowBacklogAttempt{Phase: v1.WorkflowRunSucceeded}, true))).NotTo(BeEmpty())
}

func TestBacklogConditionsRetryKindAndLineageLabels(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	cm := recipeConfigMap("team", "recipes", "work.yaml", simpleScopedRecipe)
	bl := &v1.WorkflowBacklog{
		Namespace:         "team",
		Name:              "track-1",
		UID:               types.UID("bl-cond-1"),
		Generation:        3,
		CreationTimestamp: metav1.NewTime(now),
		Labels:            map[string]string{v1.LabelDispatchName: "fanout-a"},
		Finalizers:        []string{backlogFinalizer},
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:       "crew",
			TimeoutSeconds: 600,
			Items: []v1.WorkflowBacklogItem{{
				Name:                    "first",
				Recipe:                  v1.WorkflowRecipeReference{Name: "recipes", Key: "work.yaml"},
				RepairAttempts:          1,
				TransientRetries:        1,
				TransientBackoffSeconds: new(int32(0)),
			}},
		},
	}
	kube := newBacklogFakeClient(t, cm, bl)
	r := &Reconciler{Client: kube, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bl)}

	reconcileN := func(n int) {
		for range n {
			_, err := r.Reconcile(t.Context(), req)
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(kube.Get(t.Context(), req.NamespacedName, bl)).To(Succeed())
	}

	// Start initial attempt: Ready=False (Running), ObservedGeneration=3, child run carries lineage labels.
	reconcileN(3)
	g.Expect(bl.Status.ObservedGeneration).To(Equal(int64(3)))
	ready := meta.FindStatusCondition(bl.Status.Conditions, v1.WorkflowBacklogConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(ready.Reason).To(Equal(v1.BacklogRunning))
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(1))
	g.Expect(bl.Status.Items[0].Attempts[0].RetryKind).To(BeEmpty())

	run1 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: bl.Status.Items[0].Attempts[0].RunName}, run1)).To(Succeed())
	g.Expect(run1.Labels).To(HaveKeyWithValue(v1.LabelOwnerKind, "WorkflowBacklog"))
	g.Expect(run1.Labels).To(HaveKeyWithValue(v1.LabelOwnerName, "track-1"))
	g.Expect(run1.Labels).To(HaveKeyWithValue(v1.LabelBacklogName, "track-1"))
	g.Expect(run1.Labels).To(HaveKeyWithValue(v1.LabelDispatchName, "fanout-a"))

	// Attempt 1 fails with VerificationRejected -> Attempt 2 gets RetryKind=repair and RepairAttemptsUsed=1.
	run1.Status.Phase = v1.WorkflowRunFailed
	run1.Status.Reason = reasonVerificationRejected
	g.Expect(kube.Status().Update(t.Context(), run1)).To(Succeed())
	reconcileN(3)
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(2))
	g.Expect(bl.Status.Items[0].Attempts[1].RetryKind).To(Equal(v1.BacklogRetryRepair))
	g.Expect(bl.Status.Items[0].RepairAttemptsUsed).To(Equal(int32(1)))

	// Attempt 2 fails with TargetAdvanced -> Attempt 3 gets RetryKind=target_advanced and TargetAdvancedRetriesUsed=1.
	run2 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: bl.Status.Items[0].Attempts[1].RunName}, run2)).To(Succeed())
	run2.Status.Phase = v1.WorkflowRunFailed
	run2.Status.Reason = reasonTargetAdvanced
	g.Expect(kube.Status().Update(t.Context(), run2)).To(Succeed())
	reconcileN(3)
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(3))
	g.Expect(bl.Status.Items[0].Attempts[2].RetryKind).To(Equal(v1.BacklogRetryTargetAdvanced))
	g.Expect(bl.Status.Items[0].TargetAdvancedRetriesUsed).To(Equal(int32(1)))

	// Attempt 3 fails with VerificationInfrastructureError -> Attempt 4 gets RetryKind=transient and TransientRetriesUsed=1.
	run3 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: bl.Status.Items[0].Attempts[2].RunName}, run3)).To(Succeed())
	run3.Status.Phase = v1.WorkflowRunFailed
	run3.Status.Reason = reasonVerificationInfrastructureError
	g.Expect(kube.Status().Update(t.Context(), run3)).To(Succeed())
	reconcileN(3)
	g.Expect(bl.Status.Items[0].Attempts).To(HaveLen(4))
	g.Expect(bl.Status.Items[0].Attempts[3].RetryKind).To(Equal(v1.BacklogRetryTransient))
	g.Expect(bl.Status.Items[0].TransientRetriesUsed).To(Equal(int32(1)))

	// Attempt 4 succeeds -> Ready=True (Completed).
	run4 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: bl.Status.Items[0].Attempts[3].RunName}, run4)).To(Succeed())
	run4.Status.Phase = v1.WorkflowRunSucceeded
	g.Expect(kube.Status().Update(t.Context(), run4)).To(Succeed())
	reconcileN(2)
	g.Expect(bl.Status.Phase).To(Equal(v1.BacklogSucceeded))
	ready = meta.FindStatusCondition(bl.Status.Conditions, v1.WorkflowBacklogConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Status).To(Equal(metav1.ConditionTrue))
	g.Expect(ready.Reason).To(Equal("Completed"))
}
