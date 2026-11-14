//go:build e2e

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

package e2e

import (
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
)

func TestCancelChange(t *testing.T) {
	g := newGomega(t)
	git := newChangeRepository(t, g)
	set := newChangeSet(t, g, git.origin)
	script := &changeScript{
		request: "Add both test files to " + git.url,
		url:     git.url,
		first:   make(chan struct{}),
		release: make(chan struct{}),
	}
	served.mu.Lock()
	served.change = script
	served.mu.Unlock()
	t.Cleanup(func() {
		served.mu.Lock()
		served.change = nil
		served.mu.Unlock()
		script.finishFirst()
	})

	work := &slipwayv1alpha1.Change{
		Namespace: set.Namespace, GenerateName: "slipway-e2e-cancel-",
		Spec: slipwayv1alpha1.ChangeSpec{
			AgentSet: set.Name, PlannerGroup: "planner", BuilderGroup: "builder",
			Repository: git.url, BaseBranch: changeBase, Request: script.request, Timeout: "12m",
		},
	}
	createChangeObject(t, g, work)
	workKey := client.ObjectKeyFromObject(work)

	t.Log("The first builder pushes its branch and keeps working.")
	g.Eventually(script.first).WithTimeout(5*time.Minute).Should(BeClosed(), "%s", served.log())
	firstAssignment := &slipwayv1alpha1.Assignment{}
	assignmentKey := client.ObjectKey{Namespace: work.Namespace, Name: "change-" + string(work.UID) + "-01-00"}
	var leases []string
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, workKey, work)).To(Succeed())
		g.Expect(work.Status.Phase).To(Equal(slipwayv1alpha1.ChangeBuilding), "%+v", work.Status)
		g.Expect(work.Status.Tasks).To(HaveLen(2))
		g.Expect(kube.Get(ctx, assignmentKey, firstAssignment)).To(Succeed())
		g.Expect(firstAssignment.Status.Phase).To(Equal(slipwayv1alpha1.AssignmentRunning), "%+v", firstAssignment.Status)
		g.Expect(firstAssignment.Status.TaskID).NotTo(BeEmpty())
		leases = []string{work.Status.Tasks[0].Lease, work.Status.Tasks[1].Lease}
		for _, name := range leases {
			lease := &slipwayv1alpha1.PathLease{}
			g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: work.Namespace, Name: name}, lease)).To(Succeed())
			g.Expect(lease.Status.Phase).To(Equal(slipwayv1alpha1.PathLeaseHeld))
		}
	}).Should(Succeed())
	g.Expect(changeTaskState(g, firstAssignment.Status)).To(BeElementOf(a2a.TaskStateSubmitted, a2a.TaskStateWorking))
	g.Expect(git.tip(g, changeBase)).To(Equal(git.seed))

	t.Log("The Change stops its active kagent task and releases both leases.")
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, workKey, work)).To(Succeed())
		work.Spec.Cancel = true
		g.Expect(kube.Update(ctx, work)).To(Succeed())
	}).Should(Succeed())
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, workKey, work)).To(Succeed())
		g.Expect(work.Status.Phase).To(Equal(slipwayv1alpha1.ChangeCanceled), "%+v, model: %s", work.Status, served.log())
	}).Should(Succeed())
	g.Expect(kube.Get(ctx, assignmentKey, firstAssignment)).To(Succeed())
	g.Expect(firstAssignment.Status.Phase).To(Equal(slipwayv1alpha1.AssignmentCanceled), "%+v", firstAssignment.Status)
	g.Expect(changeTaskState(g, firstAssignment.Status)).To(Equal(a2a.TaskStateCanceled))
	for _, name := range leases {
		err := kube.Get(ctx, client.ObjectKey{Namespace: work.Namespace, Name: name}, &slipwayv1alpha1.PathLease{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "lease %q: %v", name, err)
	}
	g.Expect(git.tip(g, changeBase)).To(Equal(git.seed))
	g.Expect(work.Status.Tasks).To(HaveLen(2))
	for _, task := range work.Status.Tasks {
		g.Expect(task.Commit).To(BeEmpty())
	}
}

func changeTaskState(g Gomega, assignment slipwayv1alpha1.AssignmentStatus) a2a.TaskState {
	request, cancel := call()
	defer cancel()
	session, err := gateway.A2A.ForSession(request, assignment.SessionID)
	g.Expect(err).NotTo(HaveOccurred())
	task, err := session.GetTask(request, &a2a.GetTaskRequest{ID: a2a.TaskID(assignment.TaskID)})
	g.Expect(err).NotTo(HaveOccurred())
	return task.Status.State
}
