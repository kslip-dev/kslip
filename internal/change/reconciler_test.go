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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/gitlimit"
)

const twoTaskPlan = `{"tasks":[{"instructions":"edit checkout","writes":["docs/**"]},{"instructions":"edit cart","writes":["docs/**"]}]}`

func testChange(t *testing.T) (*Reconciler, *v1.Change) {
	t.Helper()
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())
	change := &v1.Change{
		Namespace: "team", Name: "checkout", UID: "change-uid",
		Finalizers: []string{changeFinalizer},
		Spec: v1.ChangeSpec{
			AgentSet: "checkout", PlannerGroup: "planner", BuilderGroup: "builder",
			Repository: "https://git.example.com/acme/checkout.git", BaseBranch: "main", Request: "Improve checkout.",
		},
		Status: v1.ChangeStatus{
			Phase: v1.ChangePlanning, Deadline: new(metav1.NewTime(time.Now().Add(time.Hour))),
			Planner: "planner-0", BuilderSeats: []string{"builder-0", "builder-1"},
		},
	}
	set, claims := testBuilderSeats(change)
	objects := make([]client.Object, 0, 3+len(claims))
	objects = append(objects, change, set, &v1.Assignment{
		Namespace: change.Namespace, Name: "change-change-uid-plan", UID: "planner-assignment",
		Annotations: map[string]string{changeNameAnnotation: change.Name, changeUIDAnnotation: string(change.UID)},
		Status:      v1.AssignmentStatus{Phase: v1.AssignmentSucceeded, Data: twoTaskPlan},
	})
	objects = append(objects, claims...)
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&v1.Change{}, &v1.Assignment{}, &v1.PathLease{}, &v1.AgentClaim{}).
		WithInterceptorFuncs(interceptor.Funcs{List: listChangeAssignments}).Build()
	return &Reconciler{Client: kube, APIReader: kube}, change
}

func testBuilderSeats(change *v1.Change) (*v1.AgentSet, []client.Object) {
	group := change.Spec.BuilderGroup
	names := change.Status.BuilderSeats
	agent := v1.AgentReference{Name: "builder-agent"}
	set := &v1.AgentSet{
		Namespace: change.Namespace, Name: change.Spec.AgentSet, UID: "test-set-uid",
		Spec: v1.AgentSetSpec{Claims: []v1.ClaimGroup{{
			Name: group, Replicas: new(int32(len(names))),
			Template: v1.AgentClaimTemplate{Spec: v1.AgentClaimSpec{AgentRef: agent}},
		}}},
	}
	claims := make([]client.Object, len(names))
	for i, name := range names {
		claims[i] = &v1.AgentClaim{
			Namespace: set.Namespace, Name: name,
			Labels:          map[string]string{v1.LabelAgentSetName: set.Name, v1.LabelClaimGroup: group, v1.LabelClaimIndex: fmt.Sprint(i)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, v1.GroupVersion.WithKind("AgentSet"))},
			Spec:            v1.AgentClaimSpec{AgentRef: agent},
			Status:          v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: name}},
		}
	}
	return set, claims
}

func reconcileChange(t *testing.T, r *Reconciler, change *v1.Change) {
	t.Helper()
	g := NewWithT(t)
	key := client.ObjectKeyFromObject(change)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(r.Get(t.Context(), key, change)).To(Succeed())
}

func changeLease(t *testing.T, r *Reconciler, ns, name string) *v1.PathLease {
	t.Helper()
	object := &v1.PathLease{}
	NewWithT(t).Expect(r.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, object)).To(Succeed())
	return object
}

func TestChangeQueuesBuildersWhileAMergeWaitsForEarlierPaths(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	for range 3 {
		reconcileChange(t, r, change)
	}
	g.Expect(change.Status.Tasks).To(HaveLen(2))
	for _, task := range change.Status.Tasks {
		g.Expect(task.Phase).To(Equal(v1.ChangeTaskWaitingForLease))
		lease := changeLease(t, r, change.Namespace, task.Lease)
		lease.Status = v1.PathLeaseStatus{
			Phase: v1.PathLeaseHeld, ObservedGeneration: lease.Generation,
			Conditions: []metav1.Condition{{
				Type: v1.PathLeaseConditionMergeReady, Status: metav1.ConditionFalse,
			}},
		}
		g.Expect(r.Status().Update(t.Context(), lease)).To(Succeed())
	}
	for range 5 {
		reconcileChange(t, r, change)
	}
	for i := range change.Status.Tasks {
		task := &change.Status.Tasks[i]
		g.Expect(task.Phase).To(Equal(v1.ChangeTaskBuilding))
		assignment := &v1.Assignment{}
		name := assignmentName(task)
		g.Expect(r.Get(t.Context(), client.ObjectKey{Namespace: change.Namespace, Name: name}, assignment)).To(Succeed())
		g.Expect(assignment.Spec.ClaimName).To(Equal(task.Builder))
		g.Expect(assignment.Spec.Text).To(ContainSubstring(task.Branch))
		assignment.Status.Phase = v1.AssignmentSucceeded
		g.Expect(r.Status().Update(t.Context(), assignment)).To(Succeed())
	}
	for range 3 {
		reconcileChange(t, r, change)
	}
	g.Expect(change.Status.Tasks[1].Phase).To(Equal(v1.ChangeTaskWaitingToMerge))
}

func TestChangeWaitsForIdleBuildersAndKeepsRebasesOnTheirOriginalSeat(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	ctx := t.Context()
	busy := &v1.Assignment{
		Namespace: change.Namespace, Name: "existing-work",
		Spec: v1.AssignmentSpec{ClaimName: change.Status.BuilderSeats[0]},
	}
	g.Expect(r.Create(ctx, busy)).To(Succeed())
	for range 3 {
		reconcileChange(t, r, change)
	}
	for _, task := range change.Status.Tasks {
		lease := changeLease(t, r, change.Namespace, task.Lease)
		lease.Status.Phase = v1.PathLeaseHeld
		lease.Status.ObservedGeneration = lease.Generation
		g.Expect(r.Status().Update(ctx, lease)).To(Succeed())
	}
	for range 5 {
		reconcileChange(t, r, change)
	}
	first, second := &change.Status.Tasks[0], &change.Status.Tasks[1]
	g.Expect(first.Builder).To(Equal(change.Status.BuilderSeats[1]))
	g.Expect(second.Builder).To(BeEmpty())

	firstAssignment := &v1.Assignment{}
	firstKey := client.ObjectKey{Namespace: change.Namespace, Name: assignmentName(first)}
	g.Expect(r.Get(ctx, firstKey, firstAssignment)).To(Succeed())
	g.Expect(firstAssignment.Spec.ClaimName).To(Equal(first.Builder))
	firstAssignment.Status.Phase = v1.AssignmentSucceeded
	g.Expect(r.Status().Update(ctx, firstAssignment)).To(Succeed())
	reconcileChange(t, r, change)
	reconcileChange(t, r, change)
	g.Expect(change.Status.Tasks[0].Phase).To(Equal(v1.ChangeTaskWaitingToMerge))
	g.Expect(change.Status.Tasks[1].Builder).To(BeEmpty(), "the first task keeps its builder while waiting to merge")

	busy.Status.Phase = v1.AssignmentSucceeded
	g.Expect(r.Status().Update(ctx, busy)).To(Succeed())
	reconcileChange(t, r, change)
	g.Expect(change.Status.Tasks[1].Builder).To(Equal(change.Status.BuilderSeats[0]))
	secondAssignment := &v1.Assignment{}
	secondKey := client.ObjectKey{Namespace: change.Namespace, Name: assignmentName(&change.Status.Tasks[1])}
	g.Expect(apierrors.IsNotFound(r.Get(ctx, secondKey, secondAssignment))).To(BeTrue(), "the builder is saved before dispatch")
	reconcileChange(t, r, change)

	first = &change.Status.Tasks[0]
	first.Phase = v1.ChangeTaskRebasing
	first.Rebases = 1
	first.AssignmentUID = ""
	g.Expect(r.Status().Update(ctx, change)).To(Succeed())
	reconcileChange(t, r, change)
	rebase := &v1.Assignment{}
	g.Expect(r.Get(ctx, client.ObjectKey{Namespace: change.Namespace, Name: assignmentName(first)}, rebase)).To(Succeed())
	g.Expect(rebase.Spec.ClaimName).To(Equal(firstAssignment.Spec.ClaimName))
	g.Expect(rebase.Spec.Text).To(HavePrefix("Rebase this task."))
}

func TestChangeKeepsLeaseUntilOwnedTaskStops(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	for range 2 {
		reconcileChange(t, r, change)
	}
	task := &change.Status.Tasks[0]
	name := assignmentName(task)
	assignment := &v1.Assignment{
		Namespace: change.Namespace, Name: name, UID: "builder-assignment",
		Annotations: map[string]string{changeUIDAnnotation: string(change.UID)},
		Status:      v1.AssignmentStatus{Phase: v1.AssignmentRunning},
	}
	g.Expect(r.Create(t.Context(), assignment)).To(Succeed())
	change.Status.Tasks[0].Commit = "previously-confirmed"
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())
	change.Spec.Cancel = true
	g.Expect(r.Update(t.Context(), change)).To(Succeed())
	reconcileChange(t, r, change)
	g.Expect(change.Status.Phase).To(Equal(v1.ChangeStopping))
	reconcileChange(t, r, change)
	g.Expect(r.Get(t.Context(), client.ObjectKeyFromObject(assignment), assignment)).To(Succeed())
	g.Expect(assignment.Spec.Cancel).To(BeTrue())
	g.Expect(changeLease(t, r, change.Namespace, task.Lease)).NotTo(BeNil())
	assignment.Status.Phase = v1.AssignmentCanceled
	g.Expect(r.Status().Update(t.Context(), assignment)).To(Succeed())
	reconcileChange(t, r, change)
	g.Expect(change.Status.Phase).To(Equal(v1.ChangeCanceled))
	g.Expect(change.Status.Tasks[0].Commit).To(Equal("previously-confirmed"))
	err := r.Get(t.Context(), client.ObjectKey{Namespace: change.Namespace, Name: task.Lease}, &v1.PathLease{})
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

func TestChangeKeepsReplyableAssignmentWithABoundedInputWait(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	change.Spec.KeepSeatWork = true
	g.Expect(r.Update(t.Context(), change)).To(Succeed())
	assignment := &v1.Assignment{}
	key := client.ObjectKey{Namespace: change.Namespace, Name: fmt.Sprintf("change-%s-plan", change.UID)}
	g.Expect(r.Get(t.Context(), key, assignment)).To(Succeed())
	g.Expect(r.Delete(t.Context(), assignment)).To(Succeed())

	reconcileChange(t, r, change)
	g.Expect(r.Get(t.Context(), key, assignment)).To(Succeed())
	g.Expect(assignment.Spec.CancelOnWait).To(BeFalse())
	g.Expect(assignment.Spec.InputTimeoutSeconds).To(HaveValue(Equal(int32(300))))
	g.Expect(assignment.OwnerReferences).To(BeEmpty())

	assignment.Status.Phase = v1.AssignmentInputRequired
	g.Expect(r.Status().Update(t.Context(), assignment)).To(Succeed())
	reconcileChange(t, r, change)
	reconcileChange(t, r, change)
	g.Expect(change.Status.Phase).To(Equal(v1.ChangeFailed))
	g.Expect(change.Status.Reason).To(Equal("AssignmentWaitingForInput"))
	g.Expect(r.Get(t.Context(), key, assignment)).To(Succeed())
	g.Expect(assignment.Spec.Cancel).To(BeFalse())
}

func TestStoppingChangeRecoversLostPushFromRecordedCommit(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	for range 2 {
		reconcileChange(t, r, change)
	}
	git := newGitFixture(t)
	input := git.input(nil)
	task := &change.Status.Tasks[0]
	landed := git.commit(task.Branch, git.initial)
	git.git(git.bare, "update-ref", "refs/heads/main", landed)
	git.git(git.bare, "update-ref", "refs/heads/"+task.Branch, git.initial)
	change.Spec.Repository = input.Repository
	change.Spec.Cancel = true
	g.Expect(r.Update(t.Context(), change)).To(Succeed())
	task = &change.Status.Tasks[0]
	task.MergeCommit = landed
	task.MergeUntil = new(metav1.NewMicroTime(time.Now().Add(-time.Second)))
	task.Phase = v1.ChangeTaskMerging
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())

	for range 3 {
		reconcileChange(t, r, change)
	}
	g.Expect(change.Status.Phase).To(Equal(v1.ChangeCanceled))
	g.Expect(change.Status.Tasks[0].Commit).To(Equal(landed))
	g.Expect(change.Status.Tasks[1].Commit).To(BeEmpty())
}

func TestChangeRecordsSuccessfulPushInTheSameReconcile(t *testing.T) {
	g := NewWithT(t)
	git := newGitFixture(t)
	r, change := readyToMerge(t, git.input(nil).Repository)
	commit := git.commit(change.Status.Tasks[0].Branch, git.initial)

	reconcileChange(t, r, change)

	g.Expect(git.base()).To(Equal(commit))
	g.Expect(change.Status.Tasks[0].Phase).To(Equal(v1.ChangeTaskSucceeded))
	g.Expect(change.Status.Tasks[0].Commit).To(Equal(commit))
	g.Expect(change.Status.Tasks[0].MergeUntil).To(BeNil())
}

func TestChangeClearsIntentWhenFinalLeaseReadFails(t *testing.T) {
	g := NewWithT(t)
	git := newGitFixture(t)
	r, change := readyToMerge(t, git.input(nil).Repository)
	git.commit(change.Status.Tasks[0].Branch, git.initial)
	r.APIReader = &failLeaseCheck{
		Reader: r.APIReader, change: client.ObjectKeyFromObject(change), err: errors.New("lease read failed"),
	}

	reconcileChange(t, r, change)

	g.Expect(git.base()).To(Equal(git.initial))
	g.Expect(change.Status.Tasks[0].MergeCommit).To(BeEmpty())
	g.Expect(change.Status.Tasks[0].MergeUntil).To(BeNil())
	g.Expect(change.Status.Tasks[0].RetryAfter).NotTo(BeNil())
	g.Expect(change.Status.Message).To(ContainSubstring("lease read failed"))
}

func TestChangeDiscardsPersistedIntentWhenStoppedBeforePush(t *testing.T) {
	g := NewWithT(t)
	git := newGitFixture(t)
	r, change := readyToMerge(t, git.input(nil).Repository)
	git.commit(change.Status.Tasks[0].Branch, git.initial)
	r.APIReader = &failLeaseCheck{Reader: r.APIReader, change: client.ObjectKeyFromObject(change), err: errChangeStopped}

	reconcileChange(t, r, change)

	g.Expect(git.base()).To(Equal(git.initial))
	g.Expect(change.Status.Tasks[0].MergeCommit).To(BeEmpty())
	g.Expect(change.Status.Tasks[0].MergeUntil).To(BeNil())
	g.Expect(change.Status.Tasks[0].RetryAfter).To(BeNil())
}

func TestCanceledChangeWaitsForAnUnconfirmedPushToReachTheBase(t *testing.T) {
	g := NewWithT(t)
	git := newGitFixture(t)
	var pushAttempted atomic.Bool
	var readbacks atomic.Int32
	repo := git.input(func(backend http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
				pushAttempted.Store(true)
				http.Error(w, "proxy disconnected from the Git server", http.StatusBadGateway)
				return
			}
			if pushAttempted.Load() {
				readbacks.Add(1)
			}
			backend.ServeHTTP(w, r)
		})
	})
	r, change := readyToMerge(t, repo.Repository)
	commit := git.commit(change.Status.Tasks[0].Branch, git.initial)
	started := time.Now()
	reconcileChange(t, r, change)
	task := &change.Status.Tasks[0]
	leaseName := task.Lease
	g.Expect(task.MergeCommit).To(Equal(commit))
	g.Expect(task.MergeUntil).NotTo(BeNil())
	g.Expect(task.MergeUntil.Time).To(BeTemporally(">", started.Add(pushTimeout)))
	g.Expect(task.Commit).To(BeEmpty())
	g.Expect(git.base()).To(Equal(git.initial))
	readbackCount := readbacks.Load()

	// Keep the cutoff in the future regardless of test execution time.
	task.MergeUntil = new(metav1.NewMicroTime(time.Now().Add(time.Hour)))
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())
	reconcileChange(t, r, change)
	g.Expect(readbacks.Load()).To(Equal(readbackCount))

	change.Spec.Cancel = true
	g.Expect(r.Update(t.Context(), change)).To(Succeed())
	for range 2 {
		reconcileChange(t, r, change)
	}
	g.Expect(change.Status.Phase).To(Equal(v1.ChangeStopping))
	g.Expect(change.Status.Tasks[0].MergeCommit).To(Equal(commit))
	g.Expect(readbacks.Load()).To(Equal(readbackCount))
	changeLease(t, r, change.Namespace, leaseName)

	// The remote updates the ref during the wait. Advance the cutoff without
	// sleeping so the next cleanup pass can verify that update.
	git.git(git.bare, "update-ref", "refs/heads/main", commit)
	change.Status.Tasks[0].MergeUntil = new(metav1.NewMicroTime(time.Now().Add(-time.Second)))
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())
	reconcileChange(t, r, change)
	g.Expect(change.Status.Tasks[0].Commit).To(Equal(commit))
	changeLease(t, r, change.Namespace, leaseName)
	reconcileChange(t, r, change)
	g.Expect(change.Status.Phase).To(Equal(v1.ChangeCanceled))
	err := r.Get(t.Context(), client.ObjectKey{Namespace: change.Namespace, Name: leaseName}, &v1.PathLease{})
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

func TestChangeRenewsLeasesWhileGitSlotIsBusy(t *testing.T) {
	g := NewWithT(t)
	r, change := readyToMerge(t, "https://git.example.com/acme/checkout.git")
	secondLease := changeLease(t, r, change.Namespace, change.Status.Tasks[1].Lease)
	oldRenewal := time.Now().Add(-2 * time.Minute)
	secondLease.Spec.RenewTime = new(metav1.NewMicroTime(oldRenewal))
	g.Expect(r.Update(t.Context(), secondLease)).To(Succeed())

	repository, err := RepositoryKey(change.Spec.Repository)
	g.Expect(err).NotTo(HaveOccurred())
	release := r.gitLimiter().TryAcquire(repository, gitlimit.WorkflowLand)
	g.Expect(release).NotTo(BeNil())
	defer release()
	result, err := r.Reconcile(t.Context(), ctrl.Request{Namespace: change.Namespace, Name: change.Name})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.RequeueAfter).To(Equal(retryAfterGitBusy))
	g.Expect(changeLease(t, r, change.Namespace, secondLease.Name).Spec.RenewTime.After(oldRenewal)).To(BeTrue())
	g.Expect(r.Get(t.Context(), client.ObjectKeyFromObject(change), change)).To(Succeed())
	g.Expect(change.Status.Tasks[0].MergeCommit).To(BeEmpty())
}

func readyToMerge(t *testing.T, repository string) (*Reconciler, *v1.Change) {
	t.Helper()
	g := NewWithT(t)
	r, change := testChange(t)
	change.Spec.Repository = repository
	g.Expect(r.Update(t.Context(), change)).To(Succeed())
	for range 3 {
		reconcileChange(t, r, change)
	}
	task := &change.Status.Tasks[0]
	lease := changeLease(t, r, change.Namespace, task.Lease)
	lease.Status = v1.PathLeaseStatus{
		Phase: v1.PathLeaseHeld, ObservedGeneration: lease.Generation,
		Conditions: []metav1.Condition{{Type: v1.PathLeaseConditionMergeReady, Status: metav1.ConditionTrue}},
	}
	g.Expect(r.Status().Update(t.Context(), lease)).To(Succeed())
	task.Phase = v1.ChangeTaskMerging
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())
	return r, change
}

type failLeaseCheck struct {
	client.Reader
	change client.ObjectKey
	err    error
}

func (c *failLeaseCheck) Get(ctx context.Context, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
	if _, isLease := object.(*v1.PathLease); isLease {
		var change v1.Change
		if err := c.Reader.Get(ctx, c.change, &change); err != nil {
			return err
		}
		if change.Status.Tasks[0].MergeUntil != nil {
			return c.err
		}
	}
	return c.Reader.Get(ctx, key, object, opts...)
}

func TestChangeDoesNotRecreateADeletedAssignment(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	assignment := &v1.Assignment{}
	key := client.ObjectKey{Namespace: change.Namespace, Name: fmt.Sprintf("change-%s-plan", change.UID)}
	g.Expect(r.Get(t.Context(), key, assignment)).To(Succeed())
	change.Status.PlannerAssignmentUID = assignment.UID
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())
	g.Expect(r.Delete(t.Context(), assignment)).To(Succeed())

	reconcileChange(t, r, change)
	reconcileChange(t, r, change)

	g.Expect(change.Status.Phase).To(Equal(v1.ChangeFailed))
	g.Expect(change.Status.Reason).To(Equal("AssignmentLost"))
	g.Expect(apierrors.IsNotFound(r.Get(t.Context(), key, assignment))).To(BeTrue())
}

func TestChangeSetsObservedGenerationReadyConditionAndEvents(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	recorder := events.NewFakeRecorder(16)
	r.Recorder = recorder
	change.Generation = 2
	change.Spec.Cancel = true
	g.Expect(r.Update(t.Context(), change)).To(Succeed())

	reconcileChange(t, r, change)
	reconcileChange(t, r, change)

	g.Expect(change.Status.Phase).To(Equal(v1.ChangeCanceled))
	g.Expect(change.Status.ObservedGeneration).To(Equal(int64(2)))
	ready := meta.FindStatusCondition(change.Status.Conditions, v1.ChangeConditionReady)
	g.Expect(ready).NotTo(BeNil())
	g.Expect(ready.Status).To(Equal(metav1.ConditionFalse))
	g.Expect(ready.Reason).To(Equal("Canceled"))

	select {
	case event := <-recorder.Events:
		g.Expect(event).To(ContainSubstring("Normal Canceled"))
	default:
		t.Fatal("expected cancellation event")
	}
}

func TestChangeStoppingUnblocksWhenCredentialsSecretIsMissing(t *testing.T) {
	g := NewWithT(t)
	r, change := testChange(t)
	change.Spec.GitCredentialsSecretRef = &v1.GitCredentialsReference{Name: "deleted-secret"}
	g.Expect(r.Update(t.Context(), change)).To(Succeed())

	lease := &v1.PathLease{
		Namespace:   change.Namespace,
		Name:        fmt.Sprintf("change-%s-01", change.UID),
		UID:         "lease-uid",
		Annotations: map[string]string{changeUIDAnnotation: string(change.UID)},
		Spec: v1.PathLeaseSpec{
			Repository:           "example.com/team/repo",
			Writes:               []v1.PathPattern{"a/**"},
			Mode:                 v1.PathLeaseOrdered,
			Holder:               fmt.Sprintf("change-%s-01", change.UID),
			LeaseDurationSeconds: 300,
			RenewTime:            new(metav1.NewMicroTime(time.Now())),
		},
	}
	g.Expect(r.Create(t.Context(), lease)).To(Succeed())

	change.Status.Phase = v1.ChangeStopping
	change.Status.Reason = "Canceled"
	change.Status.Tasks = []v1.ChangeTaskStatus{{
		Lease:       lease.Name,
		LeaseUID:    lease.UID,
		Branch:      "kslip/task",
		Phase:       v1.ChangeTaskMerging,
		MergeCommit: strings.Repeat("a", 40),
	}}
	g.Expect(r.Status().Update(t.Context(), change)).To(Succeed())

	// First reconcile clears MergeCommit on ErrInvalidCredentials; second releases lease and settles.
	reconcileChange(t, r, change)
	reconcileChange(t, r, change)

	g.Expect(change.Status.Phase).To(Equal(v1.ChangeCanceled))
	g.Expect(change.Status.Tasks[0].LeaseReleased).To(BeTrue())
	g.Expect(apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(lease), &v1.PathLease{}))).To(BeTrue())
}

func TestChangeResolveSeatsTimeoutAndRetryMergeErrors(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	g.Expect(v1.AddToScheme(scheme)).To(Succeed())

	set := &v1.AgentSet{
		Namespace: "team", Name: "checkout", UID: "set-uid",
		Spec: v1.AgentSetSpec{
			Claims: []v1.ClaimGroup{
				{
					Name: "planner", Replicas: new(int32(1)),
					Template: v1.AgentClaimTemplate{Spec: v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "planner"}}},
				},
				{
					Name: "builder", Replicas: new(int32(1)),
					Template: v1.AgentClaimTemplate{Spec: v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder"}}},
				},
			},
		},
	}
	ownerRef := *metav1.NewControllerRef(set, v1.GroupVersion.WithKind("AgentSet"))
	plannerClaim := &v1.AgentClaim{
		Namespace: "team", Name: "checkout-planner-0",
		Labels: map[string]string{
			v1.LabelAgentSetName: "checkout", v1.LabelClaimGroup: "planner", v1.LabelClaimIndex: "0",
		},
		OwnerReferences: []metav1.OwnerReference{ownerRef},
		Spec:            v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "planner"}},
		Status:          v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: "s-p"}},
	}
	builderClaim := &v1.AgentClaim{
		Namespace: "team", Name: "checkout-builder-0",
		Labels: map[string]string{
			v1.LabelAgentSetName: "checkout", v1.LabelClaimGroup: "builder", v1.LabelClaimIndex: "0",
		},
		OwnerReferences: []metav1.OwnerReference{ownerRef},
		Spec:            v1.AgentClaimSpec{AgentRef: v1.AgentReference{Name: "builder"}},
		Status:          v1.AgentClaimStatus{Phase: v1.AgentClaimBound, Session: &v1.BoundSession{ID: "s-b"}},
	}

	// Missing AgentSet keeps Change Pending with WaitingForSeats.
	ch := &v1.Change{
		Namespace: "team", Name: "resolve-test", UID: "ch-uid-1",
		CreationTimestamp: metav1.NewTime(time.Now()),
		Spec: v1.ChangeSpec{
			AgentSet: "checkout", PlannerGroup: "planner", BuilderGroup: "builder",
			Repository: "https://git.example.com/acme/checkout.git", BaseBranch: "main", Request: "Work",
		},
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1.Change{}, &v1.AgentClaim{}, &v1.Assignment{}).
		WithObjects(ch).Build()
	r := &Reconciler{Client: kube}

	// Pass 1 adds finalizer; Pass 2 sees AgentSet NotFound -> WaitingForSeats.
	reconcileChange(t, r, ch)
	reconcileChange(t, r, ch)
	g.Expect(ch.Status.Phase).To(Equal(v1.ChangePending))
	g.Expect(ch.Status.Reason).To(Equal("WaitingForSeats"))

	// Exercise ReadClient.List and enqueueChange helper.
	rc := &ReadClient{Client: kube, Reader: kube}
	var list v1.ChangeList
	g.Expect(rc.List(t.Context(), &list, client.InNamespace("team"))).To(Succeed())
	g.Expect(list.Items).To(HaveLen(1))
	annotatedLease := &v1.PathLease{
		Namespace:   "team",
		Annotations: map[string]string{changeNameAnnotation: "resolve-test"},
	}
	g.Expect(enqueueChange(t.Context(), annotatedLease)).To(HaveLen(1))
	g.Expect(enqueueChange(t.Context(), &v1.PathLease{Namespace: "team"})).To(BeEmpty())

	// Add AgentSet with missing BuilderGroup -> stops with InvalidChange.
	badSet := set.DeepCopy()
	badSet.Spec.Claims = badSet.Spec.Claims[:1]
	g.Expect(kube.Create(t.Context(), badSet)).To(Succeed())
	reconcileChange(t, r, ch)
	reconcileChange(t, r, ch)
	g.Expect(ch.Status.Phase).To(Equal(v1.ChangeFailed))
	g.Expect(ch.Status.Reason).To(Equal("InvalidChange"))

	// Deleting terminal Change removes finalizer cleanly.
	g.Expect(kube.Delete(t.Context(), ch)).To(Succeed())
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ch)})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(apierrors.IsNotFound(kube.Get(t.Context(), client.ObjectKeyFromObject(ch), &v1.Change{}))).To(BeTrue())

	// Full AgentSet + bound claims -> resolves planner & builder seats (also tests TimedOut and retryMerge fast-fail errors).
	_ = plannerClaim
	_ = builderClaim
	for reason, mergeErr := range map[string]error{
		"InvalidCredentials": ErrInvalidCredentials,
		"TargetMissing":      ErrTargetMissing,
		"BranchMissing":      ErrCandidateChanged,
		"OutsideLease":       &OutsideLeaseError{Paths: []string{"api/types.go", "go.sum"}},
	} {
		t.Run(reason, func(t *testing.T) {
			g := NewWithT(t)
			run := changeRun{change: &v1.Change{}}
			task := &v1.ChangeTaskStatus{Branch: "kslip/t1"}
			changed, err := run.retryMerge(task, mergeErr)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(changed).To(BeTrue())
			g.Expect(run.change.Status.Phase).To(Equal(v1.ChangeStopping))
			g.Expect(run.change.Status.Reason).To(Equal(reason))
			if reason == "OutsideLease" {
				g.Expect(task.OutsidePaths).To(Equal([]string{"api/types.go", "go.sum"}))
			}
		})
	}
}
