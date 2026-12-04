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

package app

import (
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/dispatch"
)

func TestWorkflowDispatchFanOutRoutingDedupeCapacityAndPruning(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())

	ns := &corev1.Namespace{}
	ns.GenerateName = "dispatch-fanout-"
	createWorkflowTestObject(t, g, kube, ns)

	// Provision a specialist AgentSet with bound seats; a second requested team is absent to exercise fallback.
	storageTeam := &v1.AgentSet{
		Spec: v1.AgentSetSpec{
			Claims: []v1.ClaimGroup{{
				Name:     "builder",
				Replicas: new(int32(2)),
				Template: v1.AgentClaimTemplate{Spec: v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "storage-builder"}}},
			}},
		},
	}
	storageTeam.Namespace, storageTeam.Name = ns.Name, "org-storage"
	createWorkflowTestObject(t, g, kube, storageTeam)
	storageTeam.Status.BoundReplicas = 2
	g.Expect(kube.Status().Update(ctx, storageTeam)).To(Succeed())

	sched := &v1.WorkflowSchedule{
		Spec: v1.WorkflowScheduleSpec{
			AgentSet: "org-leadership",
			Recipe:   v1.WorkflowRecipeReference{Name: "leadership-v1", Key: "recipe.yaml"},
			Mode:     v1.WorkflowScheduleContinuous,
		},
	}
	sched.Namespace, sched.Name = ns.Name, "leadership-loop"
	createWorkflowTestObject(t, g, kube, sched)

	disp := &v1.WorkflowDispatch{
		Spec: v1.WorkflowDispatchSpec{
			Source: v1.WorkflowDispatchSource{
				ScheduleName: sched.Name,
				Step:         "architect",
				ItemsField:   "workItems",
			},
			DefaultAgentSet: "org-core",
			AgentSetField:   "targetAgentSet",
			DedupeKeyField:  "issue",
			ItemNameField:   "name",
			Recipe:          v1.WorkflowRecipeReference{Name: "feature-recipe-v1", Key: "recipe.yaml"},
			Inputs:          map[string]v1.WorkflowRecipeInput{"product": "demo"},
			InputMappings:   map[string]string{"title": "title", "issue": "issue", "writes": "writes"},
			Scope:           "org/delivery",
			RepairAttempts:  2,
			MaxConcurrent:   2,
			HistoryLimit:    1,
		},
	}
	disp.Namespace, disp.Name = ns.Name, "leadership-fanout"
	createWorkflowTestObject(t, g, kube, disp)

	now := time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC)
	reconcile := func() {
		r := &dispatch.Reconciler{
			Client:    kube,
			APIReader: kube,
			Recorder:  events.NewFakeRecorder(32),
			Now:       func() time.Time { return now },
		}
		_, recErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disp)})
		g.Expect(recErr).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(disp), disp)).To(Succeed())
	}

	// Upstream run 1 emits three workItems; MaxConcurrent=2 spawns the first two and reports AtCapacity.
	run1 := &v1.WorkflowRun{
		Namespace: ns.Name,
		Name:      "leadership-cycle-1",
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(sched, v1.GroupVersion.WithKind("WorkflowSchedule")),
		},
		Spec: v1.WorkflowRunSpec{
			AgentSet: "org-leadership",
			Steps:    []v1.WorkflowStep{{Name: "architect", Agent: &v1.WorkflowAgentStep{Group: "architect", Instructions: "Plan."}}},
		},
	}
	createWorkflowTestObject(t, g, kube, run1)
	run1.Status = v1.WorkflowRunStatus{
		Phase: v1.WorkflowRunSucceeded,
		Steps: []v1.WorkflowStepStatus{{
			Name:  "architect",
			Phase: v1.WorkflowStepSucceeded,
			Output: &apiextensionsv1.JSON{Raw: []byte(`{
				"workItems": [
					{"name":"checkpoints","issue":1,"targetAgentSet":"org-storage","title":"Disk checkpoints","writes":["internal/checkpoint/**"]},
					{"name":"query-limits","issue":2,"targetAgentSet":"org-query","title":"Query work limits","writes":["internal/store/**"]},
					{"name":"verify-tool","issue":3,"targetAgentSet":"org-core","title":"Durability verifier","writes":["tools/verify/**"]}
				]
			}`)},
		}},
	}
	g.Expect(kube.Status().Update(ctx, run1)).To(Succeed())

	reconcile()
	g.Expect(disp.Status.ActiveBacklogs).To(HaveLen(2))
	g.Expect(disp.Status.DispatchedItems).To(Equal(int64(2)))
	g.Expect(disp.Status.ProcessedRunUIDs).To(BeEmpty())
	ready := meta.FindStatusCondition(disp.Status.Conditions, v1.WorkflowDispatchConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Reason).To(Equal("AtCapacity"))

	var blList v1.WorkflowBacklogList
	g.Expect(kube.List(ctx, &blList, client.InNamespace(ns.Name))).To(Succeed())
	g.Expect(blList.Items).To(HaveLen(2))
	byItem := map[string]v1.WorkflowBacklog{}
	for _, bl := range blList.Items {
		byItem[bl.Spec.Items[0].Name] = bl
	}
	g.Expect(byItem["checkpoints"].Spec.AgentSet).To(Equal("org-storage"))
	g.Expect(byItem["checkpoints"].Annotations["kslip.dev/requested-agentset"]).To(Equal("org-storage"))
	g.Expect(byItem["checkpoints"].Annotations["kslip.dev/dispatch-fallback"]).To(BeEmpty())
	g.Expect(byItem["checkpoints"].Spec.Items[0].Inputs["writes"]).To(Equal(v1.WorkflowRecipeInput("internal/checkpoint/**")))
	g.Expect(byItem["checkpoints"].Spec.Items[0].Inputs["product"]).To(Equal(v1.WorkflowRecipeInput("demo")))
	g.Expect(byItem["query-limits"].Spec.AgentSet).To(Equal("org-core"))
	g.Expect(byItem["query-limits"].Annotations["kslip.dev/requested-agentset"]).To(Equal("org-query"))
	g.Expect(byItem["query-limits"].Annotations["kslip.dev/dispatch-fallback"]).To(Equal("true"))

	// Finish query-limits -> frees a concurrency slot so item 3 (verify-tool) dispatches and run1 marks processed.
	ql := byItem["query-limits"]
	ql.Status.Phase = v1.BacklogSucceeded
	g.Expect(kube.Status().Update(ctx, &ql)).To(Succeed())

	reconcile()
	g.Expect(disp.Status.ActiveBacklogs).To(HaveLen(2))
	g.Expect(disp.Status.DispatchedItems).To(Equal(int64(3)))
	g.Expect(disp.Status.ProcessedRunUIDs).To(ContainElement(run1.UID))
	g.Expect(disp.Status.LastSourceRun).NotTo(BeNil())
	g.Expect(disp.Status.LastSourceRun.RunName).To(Equal(run1.Name))

	// Upstream run 2 repeats active issue 1 (must be skipped by dedupeKeyField) and adds issue 4.
	cp := byItem["checkpoints"]
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(&cp), &cp)).To(Succeed())
	g.Expect(kube.List(ctx, &blList, client.InNamespace(ns.Name))).To(Succeed())
	for i := range blList.Items {
		if blList.Items[i].Spec.Items[0].Name == "verify-tool" {
			blList.Items[i].Status.Phase = v1.BacklogSucceeded
			g.Expect(kube.Status().Update(ctx, &blList.Items[i])).To(Succeed())
		}
	}

	run2 := &v1.WorkflowRun{
		Namespace: ns.Name,
		Name:      "leadership-cycle-2",
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(sched, v1.GroupVersion.WithKind("WorkflowSchedule")),
		},
		Spec: v1.WorkflowRunSpec{
			AgentSet: "org-leadership",
			Steps:    []v1.WorkflowStep{{Name: "architect", Agent: &v1.WorkflowAgentStep{Group: "architect", Instructions: "Plan."}}},
		},
	}
	createWorkflowTestObject(t, g, kube, run2)
	run2.Status = v1.WorkflowRunStatus{
		Phase: v1.WorkflowRunSucceeded,
		Steps: []v1.WorkflowStepStatus{{
			Name:  "architect",
			Phase: v1.WorkflowStepSucceeded,
			Output: &apiextensionsv1.JSON{Raw: []byte(`{
				"workItems": [
					{"name":"checkpoints-dup","issue":1,"targetAgentSet":"org-storage","title":"Duplicate","writes":["internal/checkpoint/**"]},
					{"name":"polish-errors","issue":4,"targetAgentSet":"org-core","title":"Polish errors","writes":["internal/httpapi/**"]}
				]
			}`)},
		}},
	}
	g.Expect(kube.Status().Update(ctx, run2)).To(Succeed())

	reconcile()
	g.Expect(disp.Status.DispatchedItems).To(Equal(int64(4)))
	g.Expect(disp.Status.LastSourceRun.RunName).To(Equal(run2.Name))
	g.Expect(disp.Status.LastSourceRun.Dispatched).To(Equal(int32(1)))
	g.Expect(disp.Status.LastSourceRun.Skipped).To(Equal(int32(1)))

	// HistoryLimit=1 pruned the older finished backlog, leaving 2 active + 1 finished = 3 total.
	g.Expect(kube.List(ctx, &blList, client.InNamespace(ns.Name))).To(Succeed())
	g.Expect(blList.Items).To(HaveLen(3))
}

func TestWorkflowDispatchSelectorSuspendAndCELValidation(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())

	ns := &corev1.Namespace{}
	ns.GenerateName = "dispatch-selector-"
	createWorkflowTestObject(t, g, kube, ns)

	// CEL rejects setting neither or both of scheduleName and selector.
	invalidNeither := &v1.WorkflowDispatch{
		Spec: v1.WorkflowDispatchSpec{
			Source:          v1.WorkflowDispatchSource{Step: "plan", ItemsField: "items"},
			DefaultAgentSet: "core",
			Recipe:          v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
		},
	}
	invalidNeither.Namespace, invalidNeither.Name = ns.Name, "invalid-neither"
	g.Expect(kube.Create(ctx, invalidNeither)).NotTo(Succeed())

	invalidBothTargets := &v1.WorkflowDispatch{
		Spec: v1.WorkflowDispatchSpec{
			Source:          v1.WorkflowDispatchSource{ScheduleName: "loop", Step: "plan", ItemsField: "items"},
			DefaultAgentSet: "core",
			Recipe:          v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
			Scope:           "org/app",
			Repository:      "https://git.example.com/team/app.git",
			TargetBranch:    "main",
		},
	}
	invalidBothTargets.Namespace, invalidBothTargets.Name = ns.Name, "invalid-both-targets"
	g.Expect(kube.Create(ctx, invalidBothTargets)).NotTo(Succeed())

	disp := &v1.WorkflowDispatch{
		Spec: v1.WorkflowDispatchSpec{
			Source: v1.WorkflowDispatchSource{
				Selector:   &metav1.LabelSelector{MatchLabels: map[string]string{"role": "planner"}},
				Step:       "plan",
				ItemsField: "tasks",
			},
			DefaultAgentSet:           "core",
			AgentSetField:             "team",
			FallbackToDefaultAgentSet: new(false),
			Recipe:                    v1.WorkflowRecipeReference{Name: "task-v1", Key: "recipe.yaml"},
			Suspend:                   true,
		},
	}
	disp.Namespace, disp.Name = ns.Name, "selector-dispatch"
	createWorkflowTestObject(t, g, kube, disp)

	run := &v1.WorkflowRun{
		Namespace: ns.Name,
		Name:      "manual-plan-1",
		Labels:    map[string]string{"role": "planner"},
		Spec: v1.WorkflowRunSpec{
			AgentSet: "core",
			Steps:    []v1.WorkflowStep{{Name: "plan", Agent: &v1.WorkflowAgentStep{Group: "planner", Instructions: "Plan."}}},
		},
	}
	createWorkflowTestObject(t, g, kube, run)
	run.Status = v1.WorkflowRunStatus{
		Phase: v1.WorkflowRunSucceeded,
		Steps: []v1.WorkflowStepStatus{{
			Name:   "plan",
			Phase:  v1.WorkflowStepSucceeded,
			Output: &apiextensionsv1.JSON{Raw: []byte(`{"tasks":[{"team":"missing-team"}]}`)},
		}},
	}
	g.Expect(kube.Status().Update(ctx, run)).To(Succeed())

	reconcile := func() {
		r := &dispatch.Reconciler{Client: kube, APIReader: kube}
		_, recErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disp)})
		g.Expect(recErr).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(disp), disp)).To(Succeed())
	}

	// Suspended dispatch skips processing.
	reconcile()
	g.Expect(disp.Status.DispatchedRuns).To(Equal(int64(0)))
	ready := meta.FindStatusCondition(disp.Status.Conditions, v1.WorkflowDispatchConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Reason).To(Equal("Suspended"))

	// Unsuspend with fallbackToDefaultAgentSet=false skips item targeting unavailable team.
	disp.Spec.Suspend = false
	g.Expect(kube.Update(ctx, disp)).To(Succeed())
	reconcile()
	g.Expect(disp.Status.DispatchedRuns).To(Equal(int64(1)))
	g.Expect(disp.Status.DispatchedItems).To(Equal(int64(0)))
	g.Expect(disp.Status.LastSourceRun.Skipped).To(Equal(int32(1)))
}

func TestWorkflowDispatchDynamicLeaseFieldsAndTransientRetries(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())

	ns := &corev1.Namespace{}
	ns.GenerateName = "dispatch-lease-"
	createWorkflowTestObject(t, g, kube, ns)

	// CEL rejects lease fields when neither scope nor repository is set.
	invalidLeaseFields := &v1.WorkflowDispatch{
		Spec: v1.WorkflowDispatchSpec{
			Source:          v1.WorkflowDispatchSource{ScheduleName: "loop", Step: "plan", ItemsField: "items"},
			DefaultAgentSet: "core",
			Recipe:          v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
			WritesField:     "writes",
		},
	}
	invalidLeaseFields.Namespace, invalidLeaseFields.Name = ns.Name, "invalid-lease-fields"
	g.Expect(kube.Create(ctx, invalidLeaseFields)).NotTo(Succeed())

	backoff := int32(45)
	disp := &v1.WorkflowDispatch{
		Spec: v1.WorkflowDispatchSpec{
			Source: v1.WorkflowDispatchSource{
				Selector:   &metav1.LabelSelector{MatchLabels: map[string]string{"kind": "planner"}},
				Step:       "plan",
				ItemsField: "workItems",
			},
			DefaultAgentSet:         "core",
			ItemNameField:           "name",
			ReadsField:              "reads",
			WritesField:             "writes",
			ModeField:               "mode",
			Recipe:                  v1.WorkflowRecipeReference{Name: "deliver-v1", Key: "recipe.yaml"},
			Repository:              "https://git.example.com/team/app.git",
			TargetBranch:            "main",
			RepairAttempts:          2,
			TransientRetries:        3,
			TransientBackoffSeconds: &backoff,
		},
	}
	disp.Namespace, disp.Name = ns.Name, "dynamic-lease-dispatch"
	createWorkflowTestObject(t, g, kube, disp)

	run := &v1.WorkflowRun{
		Namespace: ns.Name,
		Name:      "plan-run-1",
		Labels:    map[string]string{"kind": "planner"},
		Spec: v1.WorkflowRunSpec{
			AgentSet: "core",
			Steps:    []v1.WorkflowStep{{Name: "plan", Agent: &v1.WorkflowAgentStep{Group: "planner", Instructions: "Plan."}}},
		},
	}
	createWorkflowTestObject(t, g, kube, run)
	run.Status = v1.WorkflowRunStatus{
		Phase: v1.WorkflowRunSucceeded,
		Steps: []v1.WorkflowStepStatus{{
			Name:  "plan",
			Phase: v1.WorkflowStepSucceeded,
			Output: &apiextensionsv1.JSON{Raw: []byte(`{
				"workItems": [
					{"name":"multi-path","mode":"Exclusive","reads":["api/v1/**"],"writes":["pkg/auth/**","pkg/tokens/**"]},
					{"name":"bad-mode","mode":"InvalidMode","writes":["pkg/a/**"]},
					{"name":"default-lease"}
				]
			}`)},
		}},
	}
	g.Expect(kube.Status().Update(ctx, run)).To(Succeed())

	r := &dispatch.Reconciler{Client: kube, APIReader: kube, Recorder: events.NewFakeRecorder(16)}
	_, recErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disp)})
	g.Expect(recErr).NotTo(HaveOccurred())
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(disp), disp)).To(Succeed())
	g.Expect(disp.Status.DispatchedItems).To(Equal(int64(2)))
	g.Expect(disp.Status.LastSourceRun.Dispatched).To(Equal(int32(2)))
	g.Expect(disp.Status.LastSourceRun.Skipped).To(Equal(int32(1)))

	var blList v1.WorkflowBacklogList
	g.Expect(kube.List(ctx, &blList, client.InNamespace(ns.Name))).To(Succeed())
	byItem := map[string]v1.WorkflowBacklog{}
	for _, bl := range blList.Items {
		byItem[bl.Spec.Items[0].Name] = bl
	}
	multi := byItem["multi-path"].Spec.Items[0]
	g.Expect(multi.Lease).NotTo(BeNil())
	g.Expect(multi.Lease.Mode).To(Equal(v1.PathLeaseExclusive))
	g.Expect(multi.Lease.Reads).To(Equal([]v1.PathPattern{"api/v1/**"}))
	g.Expect(multi.Lease.Writes).To(Equal([]v1.PathPattern{"pkg/auth/**", "pkg/tokens/**"}))
	g.Expect(multi.TransientRetries).To(Equal(int32(3)))
	g.Expect(multi.TransientBackoffSeconds).NotTo(BeNil())
	g.Expect(*multi.TransientBackoffSeconds).To(Equal(int32(45)))

	def := byItem["default-lease"].Spec.Items[0]
	g.Expect(def.Lease).To(BeNil())
}
