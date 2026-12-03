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

// Package change coordinates planning, building and merging repository work.
package change

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/gitlimit"
	"github.com/kslip-dev/kslip/internal/seat"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	changeFinalizer      = "kslip.dev/change"
	changeNameAnnotation = v1.ChangeNameAnnotation
	changeUIDAnnotation  = v1.ChangeUIDAnnotation
	renewInterval        = time.Minute
	waitInterval         = 15 * time.Second
	mergeLimit           = 2 * time.Minute
	retryAfterGitBusy    = 5 * time.Second
	externalRebases      = 3
	keptWorkInputTimeout = 5 * 60
)

// Reconciler advances Changes by observing seats and leases and merging ready
// task branches.
type Reconciler struct {
	client.Client
	// APIReader reads the latest state before beginning external operations.
	APIReader  client.Reader
	QueueCache client.Reader
	Recorder   events.EventRecorder
	// GitLimiter bounds Git work across both orchestration controllers.
	GitLimiter *gitlimit.Limiter
	gitSlots   gitlimit.Limiter
}

func (r *Reconciler) gitLimiter() *gitlimit.Limiter {
	if r.GitLimiter != nil {
		return r.GitLimiter
	}
	return &r.gitSlots
}

type changeRun struct {
	*Reconciler
	change     *v1.Change
	stored     *v1.ChangeStatus
	kube       Kubernetes
	repository string
	now        time.Time
}

// +kubebuilder:rbac:groups=kslip.dev,resources=changes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=changes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=changes/finalizers,verbs=update
// +kubebuilder:rbac:groups=kslip.dev,resources=assignments,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=pathleases,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get

// Reconcile advances one Change. Each external operation can be rediscovered
// from an intent written before the operation starts.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	change := &v1.Change{}
	if err := r.reader().Get(ctx, req.NamespacedName, change); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if change.Status.Phase.Terminal() {
		if change.DeletionTimestamp != nil && controllerutil.RemoveFinalizer(change, changeFinalizer) {
			return ctrl.Result{}, r.Update(ctx, change)
		}
		return ctrl.Result{}, nil
	}
	if !controllerutil.ContainsFinalizer(change, changeFinalizer) {
		if change.DeletionTimestamp != nil {
			return ctrl.Result{}, nil
		}
		controllerutil.AddFinalizer(change, changeFinalizer)
		return ctrl.Result{}, r.Update(ctx, change)
	}

	run := changeRun{
		Reconciler: r, change: change, stored: change.Status.DeepCopy(), now: time.Now(),
		kube: Kubernetes{Client: &ReadClient{Client: r.Client, Reader: r.reader()}, QueueCache: r.QueueCache},
	}
	result, err := run.advance(ctx)
	syncChangeCondition(change)
	if !equality.Semantic.DeepEqual(run.stored, &change.Status) {
		updateErr := r.Status().Update(ctx, change)
		if updateErr == nil {
			r.recordChangeTransition(ctx, change, run.stored.Phase)
		}
		err = errors.Join(err, updateErr)
	}
	return result, err
}

func syncChangeCondition(change *v1.Change) {
	change.Status.ObservedGeneration = change.Generation
	condStatus := metav1.ConditionFalse
	if change.Status.Phase == v1.ChangeSucceeded {
		condStatus = metav1.ConditionTrue
	}
	reason := change.Status.Reason
	if reason == "" {
		reason = string(change.Status.Phase)
	}
	if reason == "" {
		reason = string(v1.ChangePending)
	}
	meta.SetStatusCondition(&change.Status.Conditions, metav1.Condition{
		Type:               v1.ChangeConditionReady,
		Status:             condStatus,
		Reason:             reason,
		Message:            change.Status.Message,
		ObservedGeneration: change.Generation,
	})
}

func (r *Reconciler) recordChangeTransition(ctx context.Context, change *v1.Change, previous v1.ChangePhase) {
	if previous == change.Status.Phase {
		return
	}
	if change.Status.Phase.Terminal() {
		dur := time.Duration(-1)
		if !change.CreationTimestamp.IsZero() {
			dur = max(0, time.Since(change.CreationTimestamp.Time))
		}
		telemetry.RecordChangeCompleted(ctx, string(change.Status.Phase), change.Status.Reason, dur)
	}
	if r.Recorder == nil {
		return
	}
	reason := change.Status.Reason
	if reason == "" {
		reason = string(change.Status.Phase)
	}
	detail := change.Status.Message
	if detail == "" {
		detail = fmt.Sprintf("Change entered phase %s", change.Status.Phase)
	}
	switch change.Status.Phase {
	case v1.ChangePlanning, v1.ChangeBuilding:
		r.Recorder.Eventf(change, nil, corev1.EventTypeNormal, reason, "Advance", "%s", detail)
	case v1.ChangeSucceeded:
		r.Recorder.Eventf(change, nil, corev1.EventTypeNormal, reason, "Complete", "%s", detail)
	case v1.ChangeFailed:
		r.Recorder.Eventf(change, nil, corev1.EventTypeWarning, reason, "Fail", "%s", detail)
	case v1.ChangeCanceled:
		r.Recorder.Eventf(change, nil, corev1.EventTypeNormal, reason, "Cancel", "%s", detail)
	}
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// SetupWithManager watches the objects that move the Change forward.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.Change{}).
		Watches(&v1.Assignment{}, handler.EnqueueRequestsFromMapFunc(enqueueChange)).
		Watches(&v1.PathLease{}, handler.EnqueueRequestsFromMapFunc(enqueueChange)).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: 4,
			RateLimiter:             workqueue.NewTypedItemExponentialFailureRateLimiter[ctrl.Request](time.Second, time.Minute),
		}).
		Complete(r)
}

func enqueueChange(_ context.Context, object client.Object) []ctrl.Request {
	name := object.GetAnnotations()[changeNameAnnotation]
	if name == "" {
		return nil
	}
	return []ctrl.Request{{Namespace: object.GetNamespace(), Name: name}}
}

func (run changeRun) annotations() map[string]string {
	return map[string]string{
		changeNameAnnotation: run.change.Name,
		changeUIDAnnotation:  string(run.change.UID),
	}
}

func (run changeRun) advance(ctx context.Context) (ctrl.Result, error) {
	change := run.change
	if change.Status.Phase == v1.ChangeStopping {
		return run.cleanUp(ctx)
	}
	if change.Status.Phase == v1.ChangeBuilding && allTasksMerged(change.Status.Tasks) {
		return run.build(ctx)
	}
	if change.DeletionTimestamp != nil || change.Spec.Cancel {
		return run.stop("Canceled", "the Change was canceled"), nil
	}
	repository, timeout, err := validateSpec(change.Spec)
	if err != nil {
		return run.stop("InvalidChange", err.Error()), nil
	}
	run.repository = repository
	if change.Status.Deadline == nil {
		start := change.CreationTimestamp.Time
		if start.IsZero() {
			start = run.now
		}
		change.Status.Deadline = new(metav1.NewTime(start.Add(timeout)))
	}
	if !run.now.Before(change.Status.Deadline.Time) {
		return run.stop("TimedOut", fmt.Sprintf("the Change exceeded its %s time limit", timeout)), nil
	}

	switch change.Status.Phase {
	case "", v1.ChangePending:
		return run.resolve(ctx)
	case v1.ChangePlanning:
		return run.plan(ctx)
	case v1.ChangeBuilding:
		return run.build(ctx)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown Change phase %q", change.Status.Phase)
	}
}

func (run changeRun) stop(reason, message string) ctrl.Result {
	run.change.Status.Phase = v1.ChangeStopping
	run.change.Status.Reason = reason
	run.change.Status.Message = message
	return ctrl.Result{RequeueAfter: time.Millisecond}
}

func (run changeRun) resolve(ctx context.Context) (ctrl.Result, error) {
	change := run.change
	seats, err := run.kube.ResolveSeats(ctx, change)
	switch {
	case apierrors.IsNotFound(err), errors.Is(err, errNoAvailableSeats):
		change.Status.Phase = v1.ChangePending
		change.Status.Reason = "WaitingForSeats"
		change.Status.Message = err.Error()
		return run.wait(waitInterval), nil
	case errors.Is(err, seat.ErrGroupMissing):
		return run.stop("InvalidChange", err.Error()), nil
	case err != nil:
		return ctrl.Result{}, err
	}
	change.Status.Phase = v1.ChangePlanning
	change.Status.Planner = seats.Planner
	change.Status.BuilderSeats = seats.Builders[:min(maxTasks, len(seats.Builders))]
	change.Status.Reason = ""
	change.Status.Message = ""
	return run.wait(waitInterval), nil
}

// ReadClient writes through the manager client and reads directly from the API.
type ReadClient struct {
	client.Client
	Reader client.Reader
}

func (c *ReadClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.Reader.Get(ctx, key, obj, opts...)
}

func (c *ReadClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.Reader.List(ctx, list, opts...)
}

func (run changeRun) plan(ctx context.Context) (ctrl.Result, error) {
	change := run.change
	spec := change.Spec
	prompt := fmt.Sprintf("Plan this change. Return a structured plan of tasks with instructions, writes and reads.\n"+
		"Repository: %s\nBase branch: %s\nRequest:\n%s", spec.Repository, spec.BaseBranch, spec.Request)
	assignment, err := run.ensureAssignment(ctx, run.planName(), change.Status.Planner, prompt, &change.Status.PlannerAssignmentUID)
	if errors.Is(err, errChangeStopped) {
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil
	}
	if errors.Is(err, errAssignmentLost) {
		return run.stop("AssignmentLost", err.Error()), nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if reason, message := assignmentFailure(assignment); reason != "" {
		return run.stop(reason, "plan the Change: "+message), nil
	}
	if assignment.Status.Phase != v1.AssignmentSucceeded {
		return run.wait(waitInterval), nil
	}
	tasks, err := readPlan(assignment.Status)
	if err != nil {
		return run.stop("InvalidPlan", err.Error()), nil
	}
	change.Status.Tasks = make([]v1.ChangeTaskStatus, len(tasks))
	for i, task := range tasks {
		suffix := fmt.Sprintf("%s-%02d", change.UID, i+1)
		change.Status.Tasks[i] = v1.ChangeTaskStatus{
			Plan: task, Branch: "kslip/" + suffix,
			Lease: "change-" + suffix, Phase: v1.ChangeTaskPending,
		}
	}
	change.Status.Phase = v1.ChangeBuilding
	return ctrl.Result{RequeueAfter: time.Millisecond}, nil
}

func (run changeRun) planName() string {
	return fmt.Sprintf("change-%s-plan", run.change.UID)
}

func assignmentName(task *v1.ChangeTaskStatus) string {
	return fmt.Sprintf("%s-%02d", task.Lease, task.Rebases)
}

func (run changeRun) findAssignment(ctx context.Context, name string) (*v1.Assignment, error) {
	object := &v1.Assignment{}
	err := run.reader().Get(ctx, client.ObjectKey{Namespace: run.change.Namespace, Name: name}, object)
	if err != nil {
		return nil, err
	}
	if object.GetAnnotations()[changeUIDAnnotation] != string(run.change.UID) {
		return nil, fmt.Errorf("assignment %s/%s belongs to another Change", object.Namespace, object.Name)
	}
	return object, nil
}

func (run changeRun) ensureAssignment(ctx context.Context, name, builder, prompt string, uid *types.UID) (*v1.Assignment, error) {
	assignment, err := run.findAssignment(ctx, name)
	if err == nil {
		if *uid != "" && assignment.UID != *uid {
			return nil, fmt.Errorf("%w: Assignment %s was replaced", errAssignmentLost, name)
		}
		*uid = assignment.UID
		return assignment, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	if *uid != "" {
		return nil, fmt.Errorf("%w: Assignment %s was deleted", errAssignmentLost, name)
	}
	if err := run.checkActive(ctx); err != nil {
		return nil, err
	}
	assignment = &v1.Assignment{
		Namespace: run.change.Namespace, Name: name, Annotations: run.annotations(),
		Spec: v1.AssignmentSpec{
			ClaimName: builder, Text: prompt, CancelOnWait: !run.change.Spec.KeepSeatWork,
			DeadlineSeconds: new(int32(maxTimeout / time.Second)),
		},
	}
	if !run.change.Spec.KeepSeatWork {
		assignment.OwnerReferences = []metav1.OwnerReference{
			*metav1.NewControllerRef(run.change, v1.GroupVersion.WithKind("Change")),
		}
	} else {
		assignment.Spec.InputTimeoutSeconds = new(int32(keptWorkInputTimeout))
	}
	if err := run.Create(ctx, assignment); err != nil {
		return nil, err
	}
	*uid = assignment.UID
	return assignment, nil
}

func assignmentFailure(assignment *v1.Assignment) (string, string) {
	switch assignment.Status.Phase {
	case v1.AssignmentFailed, v1.AssignmentCanceled:
		message := assignment.Status.Message
		if message == "" {
			message = fmt.Sprintf("Assignment %s ended in phase %s", assignment.Name, assignment.Status.Phase)
		}
		return "AssignmentFailed", message
	case v1.AssignmentInputRequired, v1.AssignmentAuthRequired:
		return "AssignmentWaitingForInput", fmt.Sprintf("Assignment %s needs input", assignment.Name)
	default:
		return "", ""
	}
}

func (run changeRun) wait(duration time.Duration) ctrl.Result {
	deadline := run.change.Status.Deadline
	if deadline != nil {
		duration = min(duration, max(time.Until(deadline.Time), time.Millisecond))
	}
	return ctrl.Result{RequeueAfter: duration}
}
