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
	"github.com/kslip-dev/kslip/internal/schedule"
)

func TestWorkflowScheduleContinuousLoopCarryForwardPruningAndSuspend(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())

	ns := &corev1.Namespace{}
	ns.GenerateName = "schedule-continuous-"
	createWorkflowTestObject(t, g, kube, ns)

	immutable := true
	recipeMap := &corev1.ConfigMap{
		Immutable: &immutable,
		Data: map[string]string{
			"recipe.yaml": `
inputs: [service]
timeout: 15m
mode: Exclusive
writes: ["eval/${service}/**"]
steps:
  - name: evaluate
    agent:
      group: qa
      instructions: Run continuous black-box evaluation.
    output:
      schema:
        type: object
        properties:
          findings: {type: integer}
        required: [findings]
`,
		},
	}
	recipeMap.Namespace, recipeMap.Name = ns.Name, "qa-loop-v1"
	createWorkflowTestObject(t, g, kube, recipeMap)

	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	cooldown := int32(15)
	backoff := int32(60)
	sched := &v1.WorkflowSchedule{
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:              "bog",
			Recipe:                v1.WorkflowRecipeReference{Name: recipeMap.Name, Key: "recipe.yaml"},
			Inputs:                map[string]v1.WorkflowRecipeInput{"service": "bog"},
			Scope:                 "staging/bog",
			Mode:                  v1.WorkflowScheduleContinuous,
			CooldownSeconds:       &cooldown,
			FailureBackoffSeconds: &backoff,
			MaxCycles:             3,
			HistoryLimit:          1,
			CarryForwardOutput:    true,
		},
	}
	sched.Namespace, sched.Name = ns.Name, "bog-continuous-qa"
	createWorkflowTestObject(t, g, kube, sched)

	reconcile := func() ctrl.Result {
		r := &schedule.Reconciler{
			Client:    kube,
			APIReader: kube,
			Recorder:  events.NewFakeRecorder(16),
			Now:       func() time.Time { return now },
		}
		res, recErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)})
		g.Expect(recErr).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(sched), sched)).To(Succeed())
		return res
	}

	// Cycle 1 launches immediately with scope lease.
	reconcile()
	g.Expect(sched.Status.Cycles).To(Equal(int64(1)))
	g.Expect(sched.Status.ActiveRun).NotTo(BeEmpty())
	run1 := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: sched.Status.ActiveRun}, run1)).To(Succeed())
	g.Expect(run1.Spec.Lease).NotTo(BeNil())
	g.Expect(run1.Spec.Lease.Scope).To(Equal("staging/bog"))
	g.Expect(run1.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(`"cycle":1`))

	// Complete cycle 1 with structured output; verify cooldown delays cycle 2.
	run1.Status = v1.WorkflowRunStatus{
		Phase:  v1.WorkflowRunSucceeded,
		Reason: "Completed",
		Steps: []v1.WorkflowStepStatus{{
			Name:   "evaluate",
			Phase:  v1.WorkflowStepSucceeded,
			Output: &apiextensionsv1.JSON{Raw: []byte(`{"findings":2}`)},
		}},
	}
	g.Expect(kube.Status().Update(ctx, run1)).To(Succeed())

	res := reconcile()
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())
	g.Expect(sched.Status.LastRun).NotTo(BeNil())
	g.Expect(sched.Status.LastRun.Output).To(Equal(`{"findings":2}`))
	g.Expect(res.RequeueAfter).To(Equal(15 * time.Second))

	// Advance past cooldown -> cycle 2 starts and carries cycle 1 output forward.
	now = now.Add(16 * time.Second)
	reconcile()
	g.Expect(sched.Status.Cycles).To(Equal(int64(2)))
	run2 := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: sched.Status.ActiveRun}, run2)).To(Succeed())
	g.Expect(run2.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(`"priorCycle"`))
	g.Expect(run2.Spec.Steps[0].Agent.Instructions).To(ContainSubstring(`"findings":2`))

	// Fail cycle 2 -> FailureBackoffSeconds (60s) applies, and HistoryLimit=1 prunes cycle 1.
	run2.Status = v1.WorkflowRunStatus{Phase: v1.WorkflowRunFailed, Reason: "GateRejected", Message: "regression detected"}
	g.Expect(kube.Status().Update(ctx, run2)).To(Succeed())
	res = reconcile()
	g.Expect(res.RequeueAfter).To(Equal(60 * time.Second))
	runs := &v1.WorkflowRunList{}
	g.Expect(kube.List(ctx, runs, client.InNamespace(ns.Name))).To(Succeed())
	g.Expect(runs.Items).To(HaveLen(1))
	g.Expect(runs.Items[0].Name).To(Equal(run2.Name))

	// Suspend prevents launching cycle 3 even after backoff elapses.
	sched.Spec.Suspend = true
	g.Expect(kube.Update(ctx, sched)).To(Succeed())
	now = now.Add(65 * time.Second)
	reconcile()
	g.Expect(sched.Status.Cycles).To(Equal(int64(2)))
	ready := meta.FindStatusCondition(sched.Status.Conditions, v1.WorkflowScheduleConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(ready.Reason).To(Equal("Suspended"))

	// Unsuspend -> launches cycle 3; once it finishes, MaxCycles=3 completes schedule.
	sched.Spec.Suspend = false
	g.Expect(kube.Update(ctx, sched)).To(Succeed())
	reconcile()
	g.Expect(sched.Status.Cycles).To(Equal(int64(3)))
	run3 := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: sched.Status.ActiveRun}, run3)).To(Succeed())
	run3.Status = v1.WorkflowRunStatus{Phase: v1.WorkflowRunSucceeded, Reason: "Completed"}
	g.Expect(kube.Status().Update(ctx, run3)).To(Succeed())
	reconcile()
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())
	ready = meta.FindStatusCondition(sched.Status.Conditions, v1.WorkflowScheduleConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Reason).To(Equal("Completed"))
}

func TestWorkflowScheduleIntervalReplaceAndCELValidation(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.NewWithWatch(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())

	ns := &corev1.Namespace{}
	ns.GenerateName = "schedule-interval-"
	createWorkflowTestObject(t, g, kube, ns)

	// CEL rejects Interval mode without intervalSeconds and rejects both scope + repository.
	invalidNoInterval := &v1.WorkflowSchedule{
		Spec: v1.WorkflowScheduleSpec{
			AgentSet: "sre",
			Recipe:   v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
			Mode:     v1.WorkflowScheduleInterval,
		},
	}
	invalidNoInterval.Namespace, invalidNoInterval.Name = ns.Name, "missing-interval"
	g.Expect(kube.Create(ctx, invalidNoInterval)).NotTo(Succeed())

	invalidBoth := &v1.WorkflowSchedule{
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:     "sre",
			Recipe:       v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
			Mode:         v1.WorkflowScheduleContinuous,
			Scope:        "prod/payments",
			Repository:   "https://git.example.com/team/app.git",
			TargetBranch: "main",
		},
	}
	invalidBoth.Namespace, invalidBoth.Name = ns.Name, "both-scope-repo"
	g.Expect(kube.Create(ctx, invalidBoth)).NotTo(Succeed())

	invalidCarryStep := &v1.WorkflowSchedule{
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:         "sre",
			Recipe:           v1.WorkflowRecipeReference{Name: "r", Key: "recipe.yaml"},
			Mode:             v1.WorkflowScheduleContinuous,
			CarryForwardStep: "summarize",
		},
	}
	invalidCarryStep.Namespace, invalidCarryStep.Name = ns.Name, "carry-step-without-flag"
	g.Expect(kube.Create(ctx, invalidCarryStep)).NotTo(Succeed())

	immutable := true
	recipeMap := &corev1.ConfigMap{
		Immutable: &immutable,
		Data: map[string]string{
			"recipe.yaml": `
timeout: 10m
steps:
  - name: check
    agent: {group: observer, instructions: Check SLO.}
`,
		},
	}
	recipeMap.Namespace, recipeMap.Name = ns.Name, "slo-interval-v1"
	createWorkflowTestObject(t, g, kube, recipeMap)

	now := time.Date(2026, 11, 24, 14, 0, 0, 0, time.UTC)
	sched := &v1.WorkflowSchedule{
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:          "sre",
			Recipe:            v1.WorkflowRecipeReference{Name: recipeMap.Name, Key: "recipe.yaml"},
			Mode:              v1.WorkflowScheduleInterval,
			IntervalSeconds:   60,
			ConcurrencyPolicy: v1.WorkflowScheduleReplace,
		},
	}
	sched.Namespace, sched.Name = ns.Name, "slo-every-minute"
	createWorkflowTestObject(t, g, kube, sched)

	reconcile := func() {
		r := &schedule.Reconciler{
			Client: kube, APIReader: kube, Now: func() time.Time { return now },
		}
		_, recErr := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)})
		g.Expect(recErr).NotTo(HaveOccurred())
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(sched), sched)).To(Succeed())
	}

	reconcile()
	g.Expect(sched.Status.Cycles).To(Equal(int64(1)))
	run1 := &v1.WorkflowRun{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: sched.Status.ActiveRun}, run1)).To(Succeed())
	g.Expect(run1.Spec.Cancel).To(BeFalse())

	// Next interval arrives while run1 is still running -> ConcurrencyPolicy=Replace cancels run1.
	now = now.Add(65 * time.Second)
	reconcile()
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(run1), run1)).To(Succeed())
	g.Expect(run1.Spec.Cancel).To(BeTrue())
}
