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

package schedule

import (
	"fmt"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

const repoRecipeYAML = `
mode: Ordered
writes:
  - docs/**
steps:
  - name: work
    agent:
      group: builder
      instructions: "Update docs"
  - name: check
    dependsOn: [work]
    verify:
      verifier: unit
      commit:
        step: work
        field: commit
  - name: land
    dependsOn: [check]
    land:
      verification: check
      candidateBranch:
        step: work
        field: branch
      commit:
        step: work
        field: commit
`

const scopedRecipeYAML = `
steps:
  - name: check
    agent:
      group: builder
      instructions: "Check health"
`

func newScheduleClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	g := NewWithT(t)
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1.WorkflowSchedule{}, &v1.WorkflowRun{}).
		WithObjects(objs...).Build()
}

func TestScheduleRepoTargetAdvancedResetsLastPublishedCommit(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	commitA := strings.Repeat("a", 40)

	cm := &corev1.ConfigMap{
		Namespace: "team", Name: "recipes",
		Immutable: new(true),
		Data:      map[string]string{"repo.yaml": repoRecipeYAML},
	}
	sched := &v1.WorkflowSchedule{
		Namespace: "team", Name: "repo-loop", UID: types.UID("sched-1"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:              "crew",
			Repository:            "https://github.com/acme/app.git",
			TargetBranch:          "main",
			Mode:                  v1.WorkflowScheduleInterval,
			IntervalSeconds:       30,
			FailureBackoffSeconds: new(int32(0)),
			Recipe:                v1.WorkflowRecipeReference{Name: "recipes", Key: "repo.yaml"},
		},
	}
	kube := newScheduleClient(t, cm, sched)
	r := &Reconciler{
		Client:   kube,
		Recorder: events.NewFakeRecorder(16),
		Now:      func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)}

	// Cycle 1 launches and lands commit A.
	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(Equal("sched-sched-1-1"))

	run1 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: sched.Status.ActiveRun}, run1)).To(Succeed())
	g.Expect(run1.Spec.RepositoryLease.BaseCommit).To(BeEmpty())
	run1.Status.Phase = v1.WorkflowRunSucceeded
	run1.Status.Steps = []v1.WorkflowStepStatus{{Name: "land", Phase: v1.WorkflowStepSucceeded, LandedCommit: commitA}}
	g.Expect(kube.Status().Update(t.Context(), run1)).To(Succeed())

	// Advance time past interval: pass 1 settles Cycle 1, pass 2 launches Cycle 2 pinned to commitA.
	now = now.Add(35 * time.Second)
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.LastPublishedCommit).To(Equal(commitA))
	g.Expect(sched.Status.ActiveRun).To(Equal("sched-sched-1-2"))

	run2 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: sched.Status.ActiveRun}, run2)).To(Succeed())
	g.Expect(run2.Spec.RepositoryLease.BaseCommit).To(Equal(commitA))

	// External push moves main -> Cycle 2 fails TargetAdvanced.
	run2.Status.Phase = v1.WorkflowRunFailed
	run2.Status.Reason = reasonTargetAdvanced
	g.Expect(kube.Status().Update(t.Context(), run2)).To(Succeed())

	// Advance past interval: pass 1 settles Cycle 2 (clearing LastPublishedCommit), pass 2 launches Cycle 3 with empty BaseCommit.
	now = now.Add(35 * time.Second)
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.LastPublishedCommit).To(BeEmpty())
	g.Expect(sched.Status.ActiveRun).To(Equal("sched-sched-1-3"))

	run3 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: sched.Status.ActiveRun}, run3)).To(Succeed())
	g.Expect(run3.Spec.RepositoryLease.BaseCommit).To(BeEmpty())
}

func TestScheduleReplaceLaunchesImmediatelyAndRespectsSuspendAndMaxCycles(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	cm := &corev1.ConfigMap{
		Namespace: "team", Name: "recipes",
		Immutable: new(true),
		Data:      map[string]string{"check.yaml": scopedRecipeYAML},
	}
	sched := &v1.WorkflowSchedule{
		Namespace: "team", Name: "interval-replace", UID: types.UID("sched-2"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:              "crew",
			Mode:                  v1.WorkflowScheduleInterval,
			IntervalSeconds:       30,
			ConcurrencyPolicy:     v1.WorkflowScheduleReplace,
			FailureBackoffSeconds: new(int32(60)),
			Recipe:                v1.WorkflowRecipeReference{Name: "recipes", Key: "check.yaml"},
		},
	}
	kube := newScheduleClient(t, cm, sched)
	r := &Reconciler{
		Client:   kube,
		Recorder: events.NewFakeRecorder(16),
		Now:      func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)}

	// Cycle 1 starts at t=0.
	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(Equal("sched-sched-2-1"))

	// At t=30s, Cycle 1 overruns -> Replace cancels run1 with scheduleReplacedAnnotation.
	now = now.Add(30 * time.Second)
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	run1 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: "sched-sched-2-1"}, run1)).To(Succeed())
	g.Expect(run1.Spec.Cancel).To(BeTrue())
	g.Expect(run1.Annotations[scheduleReplacedAnnotation]).To(Equal("true"))

	// run1 settles as Canceled at t=32s. Cycle 2 must launch immediately without 60s failure backoff.
	run1.Status.Phase = v1.WorkflowRunCanceled
	run1.Status.Reason = "Canceled"
	g.Expect(kube.Status().Update(t.Context(), run1)).To(Succeed())

	now = now.Add(2 * time.Second)
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.LastRun.Reason).To(Equal(reasonReplaced))
	g.Expect(sched.Status.ActiveRun).To(Equal("sched-sched-2-2"))

	// Suspend must NOT cancel the active run even after interval elapses.
	sched.Spec.Suspend = true
	g.Expect(kube.Update(t.Context(), sched)).To(Succeed())
	now = now.Add(40 * time.Second)
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	run2 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: "sched-sched-2-2"}, run2)).To(Succeed())
	g.Expect(run2.Spec.Cancel).To(BeFalse())

	// Unsuspend with MaxCycles == 2 (already at cycle 2): must NOT cancel active run either.
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	sched.Spec.Suspend = false
	sched.Spec.MaxCycles = 2
	g.Expect(kube.Update(t.Context(), sched)).To(Succeed())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: "sched-sched-2-2"}, run2)).To(Succeed())
	g.Expect(run2.Spec.Cancel).To(BeFalse())
}

func TestScheduleRunLostAndForeignAlreadyExists(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	cm := &corev1.ConfigMap{
		Namespace: "team", Name: "recipes",
		Immutable: new(true),
		Data:      map[string]string{"check.yaml": scopedRecipeYAML},
	}
	sched := &v1.WorkflowSchedule{
		Namespace: "team", Name: "foreign-test", UID: types.UID("sched-3"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:        "crew",
			Mode:            v1.WorkflowScheduleInterval,
			IntervalSeconds: 30,
			Recipe:          v1.WorkflowRecipeReference{Name: "recipes", Key: "check.yaml"},
		},
	}
	// Pre-create an unowned WorkflowRun colliding with Cycle 1's deterministic name.
	foreign := &v1.WorkflowRun{
		Namespace: "team", Name: "sched-sched-3-1",
	}
	kube := newScheduleClient(t, cm, sched, foreign)
	r := &Reconciler{
		Client:   kube,
		Recorder: events.NewFakeRecorder(8),
		Now:      func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)}

	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())
	cond := meta.FindStatusCondition(sched.Status.Conditions, v1.WorkflowScheduleConditionReady)
	g.Expect(cond).NotTo(BeNil())
	g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(cond.Reason).To(Equal("InvalidWorkflowRun"))
	g.Expect(cond.Message).To(ContainSubstring(fmt.Sprintf("%s already exists", foreign.Name)))
}

func TestScheduleValidationRunLostForbidAndContinuousMode(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	// validateSchedule error branches.
	for name, spec := range map[string]v1.WorkflowScheduleSpec{
		"bad agentSet":        {AgentSet: "BAD", Mode: v1.WorkflowScheduleContinuous},
		"repo without branch": {AgentSet: "crew", Repository: "https://github.com/acme/app.git", Mode: v1.WorkflowScheduleContinuous},
		"scope and repo": {
			AgentSet: "crew", Scope: "a/b", Repository: "https://github.com/acme/app.git",
			TargetBranch: "main", Mode: v1.WorkflowScheduleContinuous,
		},
		"creds without repo": {
			AgentSet: "crew", GitCredentialsSecretRef: &v1.GitCredentialsReference{Name: "s"},
			Mode: v1.WorkflowScheduleContinuous,
		},
		"bad scope":             {AgentSet: "crew", Scope: "https://bad", Mode: v1.WorkflowScheduleContinuous},
		"interval without secs": {AgentSet: "crew", Mode: v1.WorkflowScheduleInterval, IntervalSeconds: 0},
		"bad mode":              {AgentSet: "crew", Mode: "Cron"},
		"bad concurrency":       {AgentSet: "crew", Mode: v1.WorkflowScheduleInterval, IntervalSeconds: 30, ConcurrencyPolicy: "Allow"},
		"carryForwardStep without carryForwardOutput": {
			AgentSet: "crew", Mode: v1.WorkflowScheduleContinuous, CarryForwardStep: "plan",
		},
		"carryForwardStep too long": {
			AgentSet: "crew", Mode: v1.WorkflowScheduleContinuous, CarryForwardOutput: true,
			CarryForwardStep: strings.Repeat("a", 64),
		},
	} {
		t.Run(name, func(t *testing.T) {
			NewWithT(t).Expect(validateSchedule(spec)).To(HaveOccurred())
		})
	}

	// ActiveRun disappearing triggers RunLost and applies failure backoff.
	cm := &corev1.ConfigMap{
		Namespace: "team", Name: "recipes", Immutable: new(true),
		Data: map[string]string{"check.yaml": scopedRecipeYAML},
	}
	sched := &v1.WorkflowSchedule{
		Namespace: "team", Name: "lost-run", UID: types.UID("sched-4"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:              "crew",
			Mode:                  v1.WorkflowScheduleContinuous,
			CooldownSeconds:       new(int32(5)),
			FailureBackoffSeconds: new(int32(60)),
			CarryForwardOutput:    true,
			Recipe:                v1.WorkflowRecipeReference{Name: "recipes", Key: "check.yaml"},
		},
		Status: v1.WorkflowScheduleStatus{
			Cycles:    1,
			ActiveRun: "sched-sched-4-1",
		},
	}
	kube := newScheduleClient(t, cm, sched)
	r := &Reconciler{Client: kube, Recorder: events.NewFakeRecorder(8), Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)}

	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())
	g.Expect(sched.Status.LastRun).NotTo(BeNil())
	g.Expect(sched.Status.LastRun.Reason).To(Equal("RunLost"))

	// Continuous mode uses failure backoff (60s) after RunLost.
	next := nextRunTime(sched, now)
	g.Expect(next).To(Equal(now.Add(60 * time.Second)))

	// selectCarryForwardOutput omits payloads larger than maxCarryForwardBytes and reports dropped=true.
	oversizedRaw := []byte(`{"big":"` + strings.Repeat("a", maxCarryForwardBytes) + `"}`)
	oversized := &v1.WorkflowRun{
		Status: v1.WorkflowRunStatus{
			Steps: []v1.WorkflowStepStatus{{
				Name:   "step",
				Phase:  v1.WorkflowStepSucceeded,
				Output: &apiextensionsv1.JSON{Raw: oversizedRaw},
			}},
		},
	}
	out, selStep, outBytes, dropped := selectCarryForwardOutput(oversized, "")
	g.Expect(out).To(BeEmpty())
	g.Expect(selStep).To(Equal("step"))
	g.Expect(outBytes).To(Equal(int32(len(oversizedRaw))))
	g.Expect(dropped).To(BeTrue())
}

func TestScheduleCarryForwardStepAndDroppedEvent(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	cm := &corev1.ConfigMap{
		Namespace: "team", Name: "recipes", Immutable: new(true),
		Data: map[string]string{"check.yaml": scopedRecipeYAML},
	}

	// 1. Named carryForwardStep picks the selected step even when a later step also emits JSON.
	sched := &v1.WorkflowSchedule{
		Namespace: "team", Name: "named-carry", UID: types.UID("sched-cf-1"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:           "crew",
			Mode:               v1.WorkflowScheduleContinuous,
			CooldownSeconds:    new(int32(30)),
			CarryForwardOutput: true,
			CarryForwardStep:   "summarize",
			Recipe:             v1.WorkflowRecipeReference{Name: "recipes", Key: "check.yaml"},
		},
		Status: v1.WorkflowScheduleStatus{
			Cycles:    1,
			ActiveRun: "sched-sched-cf-1-1",
		},
	}
	run := &v1.WorkflowRun{
		Namespace: "team", Name: "sched-sched-cf-1-1", UID: types.UID("run-cf-1"),
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(sched, v1.GroupVersion.WithKind("WorkflowSchedule")),
		},
		Status: v1.WorkflowRunStatus{
			Phase: v1.WorkflowRunSucceeded,
			Steps: []v1.WorkflowStepStatus{
				{Name: "summarize", Phase: v1.WorkflowStepSucceeded, Output: &apiextensionsv1.JSON{Raw: []byte(`{"brief": "v1"}`)}},
				{Name: "audit", Phase: v1.WorkflowStepSucceeded, Output: &apiextensionsv1.JSON{Raw: []byte(`{"ok": true}`)}},
			},
		},
	}
	kube := newScheduleClient(t, cm, sched, run)
	recorder := events.NewFakeRecorder(16)
	r := &Reconciler{Client: kube, Recorder: recorder, Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)}

	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.LastRun).NotTo(BeNil())
	g.Expect(sched.Status.LastRun.Output).To(Equal(`{"brief":"v1"}`))
	g.Expect(sched.Status.LastRun.OutputBytes).To(Equal(int32(len(`{"brief":"v1"}`))))
	g.Expect(sched.Status.LastRun.OutputDropped).To(BeFalse())

	// 2. Oversized output sets outputDropped=true, records byte count, and emits CarryForwardDropped.
	oversized := []byte(`{"brief":"` + strings.Repeat("x", maxCarryForwardBytes) + `"}`)
	sched2 := &v1.WorkflowSchedule{
		Namespace: "team", Name: "drop-carry", UID: types.UID("sched-cf-2"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:           "crew",
			Mode:               v1.WorkflowScheduleContinuous,
			CooldownSeconds:    new(int32(30)),
			CarryForwardOutput: true,
			CarryForwardStep:   "summarize",
			Recipe:             v1.WorkflowRecipeReference{Name: "recipes", Key: "check.yaml"},
		},
		Status: v1.WorkflowScheduleStatus{
			Cycles:    1,
			ActiveRun: "sched-sched-cf-2-1",
		},
	}
	run2 := &v1.WorkflowRun{
		Namespace: "team", Name: "sched-sched-cf-2-1", UID: types.UID("run-cf-2"),
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(sched2, v1.GroupVersion.WithKind("WorkflowSchedule")),
		},
		Status: v1.WorkflowRunStatus{
			Phase: v1.WorkflowRunSucceeded,
			Steps: []v1.WorkflowStepStatus{
				{Name: "summarize", Phase: v1.WorkflowStepSucceeded, Output: &apiextensionsv1.JSON{Raw: oversized}},
			},
		},
	}
	kube2 := newScheduleClient(t, cm, sched2, run2)
	rec2 := events.NewFakeRecorder(16)
	r2 := &Reconciler{Client: kube2, Recorder: rec2, Now: func() time.Time { return now }}
	req2 := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched2)}

	_, err = r2.Reconcile(t.Context(), req2)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube2.Get(t.Context(), req2.NamespacedName, sched2)).To(Succeed())
	g.Expect(sched2.Status.LastRun).NotTo(BeNil())
	g.Expect(sched2.Status.LastRun.Output).To(BeEmpty())
	g.Expect(sched2.Status.LastRun.OutputBytes).To(Equal(int32(len(oversized))))
	g.Expect(sched2.Status.LastRun.OutputDropped).To(BeTrue())

	close(rec2.Events)
	var sawDropped bool
	for ev := range rec2.Events {
		if strings.Contains(ev, "CarryForwardDropped") {
			sawDropped = true
		}
	}
	g.Expect(sawDropped).To(BeTrue())

	// 3. Missing carryForwardStep emits CarryForwardStepMissing without failing the cycle.
	sched3 := sched2.DeepCopy()
	sched3.Name = "missing-step"
	sched3.UID = types.UID("sched-cf-3")
	sched3.Spec.CarryForwardStep = "nonexistent"
	sched3.Status = v1.WorkflowScheduleStatus{Cycles: 1, ActiveRun: "sched-sched-cf-3-1"}
	run3 := &v1.WorkflowRun{
		Namespace: "team", Name: "sched-sched-cf-3-1", UID: types.UID("run-cf-3"),
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(sched3, v1.GroupVersion.WithKind("WorkflowSchedule")),
		},
		Status: v1.WorkflowRunStatus{
			Phase: v1.WorkflowRunSucceeded,
			Steps: []v1.WorkflowStepStatus{
				{Name: "summarize", Phase: v1.WorkflowStepSucceeded, Output: &apiextensionsv1.JSON{Raw: []byte(`{"ok":true}`)}},
			},
		},
	}
	kube3 := newScheduleClient(t, cm, sched3, run3)
	rec3 := events.NewFakeRecorder(16)
	r3 := &Reconciler{Client: kube3, Recorder: rec3, Now: func() time.Time { return now }}
	_, err = r3.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched3)})
	g.Expect(err).NotTo(HaveOccurred())
	close(rec3.Events)
	var sawMissing bool
	for ev := range rec3.Events {
		if strings.Contains(ev, "CarryForwardStepMissing") {
			sawMissing = true
		}
	}
	g.Expect(sawMissing).To(BeTrue())
}

func TestScheduleTriggerNonceLaunchesImmediateCycleAndStampsLabels(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)

	cm := &corev1.ConfigMap{
		Namespace: "team", Name: "recipes", Immutable: new(true),
		Data: map[string]string{"check.yaml": scopedRecipeYAML},
	}
	sched := &v1.WorkflowSchedule{
		Namespace: "team", Name: "plan-loop", UID: types.UID("sched-nonce"),
		Spec: v1.WorkflowScheduleSpec{
			AgentSet:        "crew",
			Mode:            v1.WorkflowScheduleContinuous,
			CooldownSeconds: new(int32(900)),
			Recipe:          v1.WorkflowRecipeReference{Name: "recipes", Key: "check.yaml"},
		},
		Status: v1.WorkflowScheduleStatus{
			Cycles: 1,
			LastRun: &v1.WorkflowScheduleLastRun{
				Cycle:      1,
				RunName:    "sched-sched-nonce-1",
				Phase:      v1.WorkflowRunSucceeded,
				FinishedAt: new(metav1.NewTime(now)),
			},
		},
	}
	kube := newScheduleClient(t, cm, sched)
	r := &Reconciler{Client: kube, Recorder: events.NewFakeRecorder(16), Now: func() time.Time { return now }}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sched)}

	// Without TriggerNonce, schedule stays waiting for the 900s cooldown.
	_, err := r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())

	// Setting TriggerNonce while suspended does NOT launch a cycle.
	sched.Spec.Suspend = true
	sched.Spec.TriggerNonce = "run-now-1"
	g.Expect(kube.Update(t.Context(), sched)).To(Succeed())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())

	// Unsuspending launches immediately, persists LastHandledTriggerNonce, and stamps lineage labels.
	sched.Spec.Suspend = false
	g.Expect(kube.Update(t.Context(), sched)).To(Succeed())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.Cycles).To(Equal(int64(2)))
	g.Expect(sched.Status.ActiveRun).To(Equal("sched-sched-nonce-2"))
	g.Expect(sched.Status.LastHandledTriggerNonce).To(Equal("run-now-1"))

	run2 := &v1.WorkflowRun{}
	g.Expect(kube.Get(t.Context(), client.ObjectKey{Namespace: "team", Name: "sched-sched-nonce-2"}, run2)).To(Succeed())
	g.Expect(run2.Labels).To(HaveKeyWithValue(v1.LabelOwnerKind, "WorkflowSchedule"))
	g.Expect(run2.Labels).To(HaveKeyWithValue(v1.LabelOwnerName, sched.Name))
	g.Expect(run2.Labels).To(HaveKeyWithValue(v1.LabelScheduleName, sched.Name))

	// Completing run2 with the same TriggerNonce returns to waiting for cooldown (does not re-fire).
	run2.Status.Phase = v1.WorkflowRunSucceeded
	g.Expect(kube.Status().Update(t.Context(), run2)).To(Succeed())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	_, err = r.Reconcile(t.Context(), req)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(kube.Get(t.Context(), req.NamespacedName, sched)).To(Succeed())
	g.Expect(sched.Status.ActiveRun).To(BeEmpty())
	g.Expect(sched.Status.Cycles).To(Equal(int64(2)))
}
