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

	// finalStepOutput omits payloads larger than maxCarryForwardBytes.
	oversized := &v1.WorkflowRun{
		Status: v1.WorkflowRunStatus{
			Steps: []v1.WorkflowStepStatus{{
				Name:   "step",
				Phase:  v1.WorkflowStepSucceeded,
				Output: &apiextensionsv1.JSON{Raw: []byte(`{"big":"` + strings.Repeat("a", maxCarryForwardBytes) + `"}`)},
			}},
		},
	}
	g.Expect(finalStepOutput(oversized)).To(BeEmpty())
}
