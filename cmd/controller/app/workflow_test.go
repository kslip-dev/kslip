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

package app

import (
	"context"
	"testing"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/workflow"
)

func TestWorkflowSchedulesIdleSeatsAndPreservesIntents(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	set := createWorkflowTeam(t, g, kube)
	queued := &v1.Assignment{Spec: v1.AssignmentSpec{ClaimName: set.Name + "-0", Text: "Existing work"}}
	queued.Namespace, queued.GenerateName = "default", "workflow-queue-"
	createWorkflowTestObject(t, g, kube, queued)

	run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{
		workflowAgentStep("first"), workflowAgentStep("second"), workflowAgentStep("third"),
	}}}
	run.Namespace, run.GenerateName = "default", "workflow-run-"
	createWorkflowTestObject(t, g, kube, run)
	advanceWorkflow(t, g, kube, run, 3)
	g.Expect(run.Status.Steps[0].ClaimName).To(Equal(set.Name + "-1"))
	g.Expect(run.Status.Steps[1].ClaimName).To(Equal(set.Name + "-2"))
	g.Expect(run.Status.Steps[2].Reason).To(Equal("WaitingForSeat"))
	g.Expect(run.Status.Steps[0].Phase).To(Equal(v1.WorkflowStepDispatching))

	advanceWorkflow(t, g, kube, run, 1)
	first := readWorkflowAssignment(t, g, kube, run, 0)
	second := readWorkflowAssignment(t, g, kube, run, 1)
	g.Expect(first.Spec.ClaimName).To(Equal(set.Name + "-1"))
	g.Expect(second.Spec.ClaimName).To(Equal(set.Name + "-2"))
	g.Expect(first.Spec.CancelOnWait).To(BeTrue())
	g.Expect(first.Spec.Text).To(ContainSubstring(string(run.UID)))

	// Simulate an interrupted reconciliation after creating the first child
	// but before saving its UID. A fresh reconciler adopts the same work.
	run.Status.Steps[0].AssignmentUID = ""
	run.Status.Steps[0].Phase = v1.WorkflowStepDispatching
	g.Expect(kube.Status().Update(ctx, run)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.Steps[0].AssignmentUID).To(Equal(first.UID))
	g.Expect(run.Status.Steps[2].Phase).To(Equal(v1.WorkflowStepPending))

	queued.Status.Phase = v1.AssignmentSucceeded
	g.Expect(kube.Status().Update(ctx, queued)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 2)
	third := readWorkflowAssignment(t, g, kube, run, 2)
	g.Expect(third.Spec.ClaimName).To(Equal(set.Name + "-0"))
}

func TestWorkflowCancellationPreservesCompletedResultAndWaitsForSeat(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	set := createWorkflowTeam(t, g, kube)
	after := workflowAgentStep("after")
	after.DependsOn = []string{"first"}
	after.InputsFrom = map[string]v1.WorkflowFieldRef{"revision": {Step: "first", Field: "commit"}}
	run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{
		workflowAgentStep("first"), after,
	}}}
	run.Namespace, run.GenerateName = "default", "workflow-run-"
	createWorkflowTestObject(t, g, kube, run)
	advanceWorkflow(t, g, kube, run, 4)
	first := readWorkflowAssignment(t, g, kube, run, 0)
	first.Status = v1.AssignmentStatus{Phase: v1.AssignmentSucceeded, Data: `{"commit":"candidate"}`}
	g.Expect(kube.Status().Update(ctx, first)).To(Succeed())

	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.Steps[0].Phase).To(Equal(v1.WorkflowStepSucceeded))
	g.Expect(run.Status.Steps[1].Phase).To(Equal(v1.WorkflowStepPending))
	advanceWorkflow(t, g, kube, run, 2)
	active := readWorkflowAssignment(t, g, kube, run, 1)
	g.Expect(active.Spec.Text).To(ContainSubstring(`"inputs":{"revision":"candidate"}`))
	active.Status.Phase = v1.AssignmentRunning
	g.Expect(kube.Status().Update(ctx, active)).To(Succeed())

	run.Spec.Cancel = true
	g.Expect(kube.Update(ctx, run)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 2)
	active = readWorkflowAssignment(t, g, kube, run, 1)
	g.Expect(active.Spec.Cancel).To(BeTrue())
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunStopping))
	active.Status = v1.AssignmentStatus{Phase: v1.AssignmentStopping, Reason: "StopUnconfirmed", Message: "worker is unavailable"}
	g.Expect(kube.Status().Update(ctx, active)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.CleanupMessage).To(ContainSubstring("worker is unavailable"))

	active.Status.Phase = v1.AssignmentCanceled
	g.Expect(kube.Status().Update(ctx, active)).To(Succeed())
	advanceWorkflow(t, g, kube, run, 1)
	g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunCanceled))
	g.Expect(run.Status.Steps[0].Output.Raw).To(MatchJSON(`{"commit":"candidate"}`))
	g.Expect(run.Status.Steps[1].Phase).To(Equal(v1.WorkflowStepCanceled))
}

func TestWorkflowReportsAssignmentFailure(t *testing.T) {
	const detail = "Provider returned HTTP 400 Bad Request"
	for _, diagnostic := range []string{detail, ""} {
		name := "with diagnostic"
		want := "Failed: " + diagnostic
		if diagnostic == "" {
			name, want = "without diagnostic", "Failed"
		}
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
			g.Expect(err).NotTo(HaveOccurred())
			set := createWorkflowTeam(t, g, kube)
			run := &v1.WorkflowRun{Spec: v1.WorkflowRunSpec{AgentSet: set.Name, Steps: []v1.WorkflowStep{
				workflowAgentStep("build"),
			}}}
			run.Namespace, run.GenerateName = set.Namespace, "workflow-run-"
			createWorkflowTestObject(t, g, kube, run)
			advanceWorkflow(t, g, kube, run, 4)
			work := readWorkflowAssignment(t, g, kube, run, 0)
			work.Status = v1.AssignmentStatus{Phase: v1.AssignmentFailed, Reason: "Failed", Message: diagnostic}
			g.Expect(kube.Status().Update(t.Context(), work)).To(Succeed())

			advanceWorkflow(t, g, kube, run, 2)
			g.Expect(run.Status.Phase).To(Equal(v1.WorkflowRunFailed))
			g.Expect(run.Status.Reason).To(Equal("AssignmentFailed"))
			g.Expect(run.Status.Steps[0].Message).To(Equal(want))
			g.Expect(run.Status.Message).To(Equal("step build: " + want))
		})
	}
}

func workflowAgentStep(name string) v1.WorkflowStep {
	return v1.WorkflowStep{Name: name, Agent: &v1.WorkflowAgentStep{Group: "worker", Instructions: "Run " + name}}
}

func createWorkflowTeam(t *testing.T, g Gomega, kube client.Client) *v1.AgentSet {
	t.Helper()
	group := v1.ClaimGroup{Name: "worker", Replicas: new(int32(3))}
	group.Template.Spec.AgentRef.Name = "workflow-agent"
	set := &v1.AgentSet{Spec: v1.AgentSetSpec{Claims: []v1.ClaimGroup{group}}}
	set.Namespace, set.GenerateName = "default", "workflow-team-"
	createWorkflowTestObject(t, g, kube, set)
	for _, index := range []string{"0", "1", "2"} {
		claim := &v1.AgentClaim{Spec: group.Template.Spec}
		claim.Namespace, claim.Name = set.Namespace, set.Name+"-"+index
		claim.Labels = map[string]string{
			v1.LabelAgentSetName: set.Name, v1.LabelClaimGroup: group.Name, v1.LabelClaimIndex: index,
		}
		claim.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(set, v1.GroupVersion.WithKind("AgentSet"))}
		createWorkflowTestObject(t, g, kube, claim)
		claim.Status = v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: "session-" + index}}
		g.Expect(kube.Status().Update(t.Context(), claim)).To(Succeed())
	}
	return set
}

func createWorkflowTestObject(t *testing.T, g Gomega, kube client.Client, object client.Object) {
	t.Helper()
	g.Expect(kube.Create(t.Context(), object)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), object) })
}

func advanceWorkflow(t *testing.T, g Gomega, kube client.Client, run *v1.WorkflowRun, count int) {
	t.Helper()
	key := client.ObjectKeyFromObject(run)
	for range count {
		r := &workflow.Reconciler{Client: kube}
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		g.Expect(err).NotTo(HaveOccurred())
	}
	g.Expect(kube.Get(t.Context(), key, run)).To(Succeed())
}

func readWorkflowAssignment(t *testing.T, g Gomega, kube client.Client, run *v1.WorkflowRun, index int) *v1.Assignment {
	t.Helper()
	work := &v1.Assignment{}
	key := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.Steps[index].AssignmentName}
	g.Expect(kube.Get(t.Context(), key, work)).To(Succeed())
	return work
}
