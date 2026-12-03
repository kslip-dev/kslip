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

package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	NewWithT(t).Expect(v1.AddToScheme(scheme)).To(Succeed())
	return scheme
}

func makeSourceRun(ns, name string, uid types.UID, finishedAt time.Time, items []map[string]any) *v1.WorkflowRun {
	raw, _ := json.Marshal(map[string]any{"items": items})
	return &v1.WorkflowRun{
		Namespace:         ns,
		Name:              name,
		UID:               uid,
		CreationTimestamp: metav1.NewTime(finishedAt.Add(-time.Second)),
		Labels:            map[string]string{"plan": "yes"},
		Status: v1.WorkflowRunStatus{
			Phase:      v1.WorkflowRunSucceeded,
			FinishedAt: new(metav1.NewTime(finishedAt)),
			Steps: []v1.WorkflowStepStatus{{
				Name:   "plan",
				Phase:  v1.WorkflowStepSucceeded,
				Output: &apiextensionsv1.JSON{Raw: raw},
			}},
		},
	}
}

func baseDispatch(ns, name string, uid types.UID) *v1.WorkflowDispatch {
	return &v1.WorkflowDispatch{
		Namespace: ns,
		Name:      name,
		UID:       uid,
		Spec: v1.WorkflowDispatchSpec{
			Source: v1.WorkflowDispatchSource{
				Selector:   &metav1.LabelSelector{MatchLabels: map[string]string{"plan": "yes"}},
				Step:       "plan",
				ItemsField: "items",
			},
			DefaultAgentSet: "default-team",
			Recipe:          v1.WorkflowRecipeReference{Name: "recipes", Key: "work.yaml"},
			InputMappings:   map[string]string{"task": "title"},
			ItemNameField:   "id",
		},
	}
}

func TestDispatchPartialCapacityDoesNotLivelockWithHistoryPruning(t *testing.T) {
	g := NewWithT(t)
	scheme := newTestScheme(t)
	now := time.Unix(1_700_000_000, 0)

	disp := baseDispatch("team", "fanout", "disp-uid-1")
	disp.Spec.MaxConcurrent = 1
	disp.Spec.HistoryLimit = 1

	run := makeSourceRun("team", "plan-1", "run-uid-1", now, []map[string]any{
		{"id": "item-a", "title": "A"},
		{"id": "item-b", "title": "B"},
		{"id": "item-c", "title": "C"},
	})
	as := &v1.AgentSet{
		Namespace: "team", Name: "default-team",
		Status: v1.AgentSetStatus{BoundReplicas: 1},
	}

	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1.WorkflowDispatch{}, &v1.WorkflowBacklog{}, &v1.WorkflowRun{}, &v1.AgentSet{}).
		WithObjects(disp, run, as).Build()

	r := &Reconciler{
		Client:   kube,
		Recorder: events.NewFakeRecorder(32),
		Now:      func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disp)}

	// Drain all 3 items across 3 passes, finishing each backlog before the next pass.
	for pass := range 3 {
		_, err := r.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(HaveOccurred())

		var got v1.WorkflowDispatch
		g.Expect(kube.Get(t.Context(), req.NamespacedName, &got)).To(Succeed())
		g.Expect(got.Status.ActiveBacklogs).To(HaveLen(1), "pass %d", pass)

		bl := &v1.WorkflowBacklog{}
		g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: got.Status.ActiveBacklogs[0]}, bl)).To(Succeed())
		bl.Status.Phase = v1.BacklogSucceeded
		g.Expect(kube.Status().Update(t.Context(), bl)).To(Succeed())
	}

	// Fourth pass sees all 3 items already exist, marks the run processed, and prunes history cleanly.
	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())

	var got v1.WorkflowDispatch
	g.Expect(kube.Get(t.Context(), req.NamespacedName, &got)).To(Succeed())
	g.Expect(got.Status.DispatchedRuns).To(Equal(int64(1)))
	g.Expect(got.Status.DispatchedItems).To(Equal(int64(3)))
	g.Expect(got.Status.ProcessedRunUIDs).To(ContainElement(run.UID))
}

func TestDispatchProcessedRunUIDsRolloverDoesNotRedispatch(t *testing.T) {
	g := NewWithT(t)
	scheme := newTestScheme(t)
	base := time.Unix(1_700_000_000, 0)

	disp := baseDispatch("team", "rollover", "disp-uid-2")
	disp.Spec.MaxConcurrent = 10
	disp.Spec.HistoryLimit = 2

	as := &v1.AgentSet{
		Namespace: "team", Name: "default-team",
		Status: v1.AgentSetStatus{BoundReplicas: 1},
	}
	const totalRuns = 55
	objs := make([]client.Object, 0, 2+totalRuns)
	objs = append(objs, disp, as)
	for i := range totalRuns {
		uid := types.UID(fmt.Sprintf("%08x-1111-2222-3333-444444444444", i+1))
		objs = append(objs, makeSourceRun("team", fmt.Sprintf("plan-%03d", i), uid, base.Add(time.Duration(i)*time.Second), []map[string]any{
			{"id": fmt.Sprintf("item-%03d", i), "title": fmt.Sprintf("Work %d", i)},
		}))
	}

	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1.WorkflowDispatch{}, &v1.WorkflowBacklog{}, &v1.WorkflowRun{}, &v1.AgentSet{}).
		WithObjects(objs...).Build()

	r := &Reconciler{
		Client:   kube,
		Recorder: events.NewFakeRecorder(256),
		Now:      func() time.Time { return base.Add(time.Hour) },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disp)}

	for range 12 {
		_, err := r.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(HaveOccurred())
		var bls v1.WorkflowBacklogList
		g.Expect(kube.List(t.Context(), &bls, client.InNamespace("team"))).To(Succeed())
		for i := range bls.Items {
			if bls.Items[i].Status.Phase == "" {
				bls.Items[i].Status.Phase = v1.BacklogSucceeded
				g.Expect(kube.Status().Update(t.Context(), &bls.Items[i])).To(Succeed())
			}
		}
	}

	var got v1.WorkflowDispatch
	g.Expect(kube.Get(t.Context(), req.NamespacedName, &got)).To(Succeed())
	g.Expect(got.Status.DispatchedRuns).To(Equal(int64(totalRuns)))
	g.Expect(got.Status.DispatchedItems).To(Equal(int64(totalRuns)))
	g.Expect(got.Status.ProcessedRunUIDs).To(HaveLen(maxProcessedRunUIDs))
	g.Expect(got.Status.ProcessedThrough).NotTo(BeNil())

	// Subsequent reconciles must not re-dispatch evicted runs.
	for range 3 {
		_, err := r.Reconcile(t.Context(), req)
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube.Get(t.Context(), req.NamespacedName, &got)).To(Succeed())
	g.Expect(got.Status.DispatchedRuns).To(Equal(int64(totalRuns)))
	g.Expect(got.Status.DispatchedItems).To(Equal(int64(totalRuns)))
}

func TestSelectAgentSetAndMatchesSourceAndInvalidBacklog(t *testing.T) {
	g := NewWithT(t)

	// Invalid DNS-1123 name must respect fallbackToDefaultAgentSet: false.
	noFallback := false
	spec := v1.WorkflowDispatchSpec{
		DefaultAgentSet:           "default-team",
		AgentSetField:             "team",
		FallbackToDefaultAgentSet: &noFallback,
	}
	as, ok := selectAgentSet(spec, map[string]any{"team": "Invalid_Team"}, map[string]int32{"default-team": 1})
	g.Expect(ok).To(BeFalse())
	g.Expect(as).To(BeEmpty())

	// With fallback enabled (default), invalid name falls back to default.
	spec.FallbackToDefaultAgentSet = nil
	as, ok = selectAgentSet(spec, map[string]any{"team": "Invalid_Team"}, map[string]int32{"default-team": 1})
	g.Expect(ok).To(BeTrue())
	g.Expect(as).To(Equal("default-team"))

	// matchesSource must check kslip.dev API group on WorkflowSchedule controller ownerRef.
	foreignOwner := &v1.WorkflowRun{
		Namespace: "team", Name: "run-foreign",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "other.example.com/v1",
			Kind:       "WorkflowSchedule",
			Name:       "nightly",
			Controller: new(true),
		}},
	}
	g.Expect(matchesSource(v1.WorkflowDispatchSource{ScheduleName: "nightly"}, foreignOwner)).To(BeFalse())

	kslipOwner := foreignOwner.DeepCopy()
	kslipOwner.OwnerReferences[0].APIVersion = v1.GroupVersion.String()
	g.Expect(matchesSource(v1.WorkflowDispatchSource{ScheduleName: "nightly"}, kslipOwner)).To(BeTrue())

	// Forbidden error on WorkflowBacklog Create sets Ready=False instead of returning a transient error.
	scheme := newTestScheme(t)
	disp := baseDispatch("team", "forbidden", "disp-uid-3")
	run := makeSourceRun("team", "plan-1", "run-uid-3", time.Unix(1_700_000_000, 0), []map[string]any{{"id": "a", "title": "A"}})
	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1.WorkflowDispatch{}).
		WithObjects(disp, run).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, isBL := obj.(*v1.WorkflowBacklog); isBL {
					gr := schema.GroupResource{Group: "kslip.dev", Resource: "workflowbacklogs"}
					return apierrors.NewForbidden(gr, obj.GetName(), fmt.Errorf("quota exceeded"))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()

	r := &Reconciler{Client: kube, Recorder: events.NewFakeRecorder(8)}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disp)})
	g.Expect(err).NotTo(HaveOccurred())

	var got v1.WorkflowDispatch
	g.Expect(kube.Get(t.Context(), client.ObjectKeyFromObject(disp), &got)).To(Succeed())
	cond := meta.FindStatusCondition(got.Status.Conditions, v1.WorkflowDispatchConditionReady)
	g.Expect(cond).NotTo(BeNil())
	g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(Equal("InvalidBacklog"))

	// dispatchesForRun maps matching succeeded runs using cached client.
	reqs := r.dispatchesForRun(t.Context(), run)
	g.Expect(reqs).To(HaveLen(1))
	g.Expect(reqs[0].Name).To(Equal(disp.Name))
}
