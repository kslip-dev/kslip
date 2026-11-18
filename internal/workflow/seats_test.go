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

package workflow

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/seat"
)

func TestSeatWakeupsMatchWaitingSetAndGroup(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	const namespace = "team"
	waiters := []*v1.WorkflowRun{
		waitingRun(namespace, "waiting", "pool", "builders", waitingForSeat),
		waitingRun(namespace, "missing-set", "pool", "qa", waitingForAgentSet),
		waitingRun(namespace, "wrong-set", "other", "builders", waitingForSeat),
		waitingRun(namespace, "running", "pool", "builders", ""),
		waitingRun("other", "other-namespace", "pool", "builders", waitingForSeat),
	}
	claim := &v1.AgentClaim{
		Namespace: namespace, Name: "seat",
		Labels: map[string]string{v1.LabelAgentSetName: "pool", v1.LabelClaimGroup: "builders"},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: v1.GroupVersion.String(), Kind: "AgentSet", Name: "pool", UID: "pool-uid", Controller: new(true),
		}},
		Status: v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: "session"}},
	}
	queued := &v1.Assignment{
		Namespace: namespace, Name: "queued", Spec: v1.AssignmentSpec{ClaimName: claim.Name},
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&v1.WorkflowRun{}, seatWaitIndex, waitingSeatKeys).
		WithIndex(&v1.Assignment{}, seat.AssignmentQueueIndex, seat.AssignmentQueueKey).
		WithStatusSubresource(&v1.Assignment{}).WithObjects(claim, queued)
	for _, run := range waiters {
		kube.WithObjects(run)
	}
	r := &Reconciler{Client: kube.Build()}
	if requests := r.enqueueAvailableSeat(t.Context(), claim); len(requests) != 0 {
		t.Fatalf("an existing queue blocks wakeups, got %v", requests)
	}
	terminal := queued.DeepCopy()
	terminal.Status.Phase = v1.AssignmentSucceeded
	if !assignmentReleasePredicate().Update(event.UpdateEvent{ObjectOld: queued, ObjectNew: terminal}) {
		t.Fatal("terminal transition must wake waiting runs")
	}
	if err := r.Status().Update(t.Context(), terminal); err != nil {
		t.Fatal(err)
	}
	requests := r.enqueueAssignmentRelease(t.Context(), terminal)
	if len(requests) != 1 || requests[0].NamespacedName != client.ObjectKeyFromObject(waiters[0]) {
		t.Fatalf("waiters = %v, want team/waiting", requests)
	}
	busy := claim.DeepCopy()
	busy.Status.ActiveAssignment = &v1.SeatAssignment{Name: queued.Name}
	watch := seatAvailablePredicate()
	if !watch.Update(event.UpdateEvent{ObjectOld: busy, ObjectNew: claim}) {
		t.Fatal("releasing a reservation must wake waiting runs")
	}
	if watch.Update(event.UpdateEvent{ObjectOld: claim, ObjectNew: claim.DeepCopy()}) {
		t.Fatal("unrelated status churn must leave the run asleep")
	}
	set := &v1.AgentSet{}
	set.Namespace, set.Name = namespace, "pool"
	setRequests := r.enqueueAgentSetWaiters(t.Context(), set)
	names := make([]string, 0, len(setRequests))
	for _, request := range setRequests {
		names = append(names, request.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"missing-set", "waiting"}) {
		t.Fatalf("set waiters = %v, want [missing-set waiting]", names)
	}
}

func waitingRun(namespace, name, set, group, reason string) *v1.WorkflowRun {
	run := &v1.WorkflowRun{
		Spec: v1.WorkflowRunSpec{AgentSet: set, Steps: []v1.WorkflowStep{
			{Name: "build", Agent: &v1.WorkflowAgentStep{Group: group}},
		}},
		Status: v1.WorkflowRunStatus{Phase: v1.WorkflowRunRunning, Steps: []v1.WorkflowStepStatus{
			{Name: "build", Phase: v1.WorkflowStepPending, Reason: reason},
		}},
	}
	run.Namespace, run.Name = namespace, name
	return run
}
