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

// Package dispatch watches succeeded WorkflowRuns and fans out structured step
// output arrays into parallel WorkflowBacklogs routed to target AgentSets.
package dispatch

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	defaultMaxConcurrent  = 4
	defaultMaxItemsPerRun = 8
	defaultHistoryLimit   = 20
	defaultBacklogTimeout = 3600
	maxProcessedRunUIDs   = 50
	maxRecipeInputBytes   = 1024

	dispatchSourceRunAnnotation         = v1.AnnotationDispatchSourceRun
	dispatchSourceUIDAnnotation         = v1.AnnotationDispatchSourceUID
	dispatchKeyAnnotation               = v1.AnnotationDispatchKey
	dispatchRequestedAgentSetAnnotation = v1.AnnotationRequestedAgentSet
	dispatchFallbackAnnotation          = v1.AnnotationDispatchFallback
	maxRequestedAgentSetAnnotationBytes = 253
)

var (
	scopeKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`)
	invalidDNSChars = regexp.MustCompile(`[^a-z0-9-]+`)
)

// Reconciler drives event-driven WorkflowBacklog fan-out for WorkflowDispatches.
type Reconciler struct {
	client.Client
	APIReader client.Reader
	Recorder  events.EventRecorder
	Now       func() time.Time
}

// +kubebuilder:rbac:groups=kslip.dev,resources=workflowdispatches,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowdispatches/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowdispatches/finalizers,verbs=update
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowbacklogs,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=kslip.dev,resources=workflowruns,verbs=get;list;watch
// +kubebuilder:rbac:groups=kslip.dev,resources=agentsets,verbs=get;list;watch

// SetupWithManager watches WorkflowDispatches, their owned WorkflowBacklogs, and
// source WorkflowRuns in the same namespace.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	succeededRun := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			run, ok := e.Object.(*v1.WorkflowRun)
			return ok && run.Status.Phase == v1.WorkflowRunSucceeded
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			newRun, ok := e.ObjectNew.(*v1.WorkflowRun)
			if !ok || newRun.Status.Phase != v1.WorkflowRunSucceeded {
				return false
			}
			oldRun, ok := e.ObjectOld.(*v1.WorkflowRun)
			return !ok || oldRun.Status.Phase != v1.WorkflowRunSucceeded
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.WorkflowDispatch{}).
		Owns(&v1.WorkflowBacklog{}).
		Watches(&v1.WorkflowRun{}, handler.EnqueueRequestsFromMapFunc(r.dispatchesForRun), builder.WithPredicates(succeededRun)).
		Complete(r)
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reconciler) dispatchesForRun(ctx context.Context, obj client.Object) []reconcile.Request {
	run, ok := obj.(*v1.WorkflowRun)
	if !ok || run.Status.Phase != v1.WorkflowRunSucceeded {
		return nil
	}
	var list v1.WorkflowDispatchList
	if err := r.List(ctx, &list, client.InNamespace(run.Namespace)); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		d := &list.Items[i]
		if matchesSource(d, run) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(d)})
		}
	}
	return reqs
}

// Reconcile tracks owned backlogs, prunes finished history, and dispatches items
// from newly succeeded source WorkflowRuns.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	disp := &v1.WorkflowDispatch{}
	if err := r.reader().Get(ctx, req.NamespacedName, disp); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !disp.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	stored := disp.Status.DeepCopy()
	disp.Status.ObservedGeneration = disp.Generation
	err := r.advance(ctx, disp)
	if !equality.Semantic.DeepEqual(stored, &disp.Status) {
		err = errors.Join(err, r.Status().Update(ctx, disp))
	}
	return ctrl.Result{}, err
}

func (r *Reconciler) advance(ctx context.Context, disp *v1.WorkflowDispatch) error {
	if err := validateDispatch(disp.Spec); err != nil {
		setReady(disp, metav1.ConditionFalse, "InvalidDispatch", err.Error())
		return nil
	}

	owned, err := r.inspectOwnedBacklogs(ctx, disp)
	if err != nil {
		return err
	}
	disp.Status.ActiveBacklogs = owned.active
	disp.Status.PausedBacklogs = owned.paused

	pendingRuns, runsByUID, err := r.pendingSourceRuns(ctx, disp)
	if err != nil {
		return err
	}
	pendingUIDs := make(map[string]bool, len(pendingRuns))
	for i := range pendingRuns {
		pendingUIDs[string(pendingRuns[i].UID)] = true
	}
	if err := r.pruneHistory(ctx, disp, owned.finished, pendingUIDs); err != nil {
		return err
	}

	if disp.Spec.Suspend {
		setReady(disp, metav1.ConditionFalse, "Suspended", "dispatch is suspended")
		return nil
	}

	maxConc := effectiveMaxConcurrent(disp.Spec)
	if len(owned.active) >= maxConc {
		setReady(disp, metav1.ConditionTrue, "AtCapacity",
			fmt.Sprintf("%d/%d concurrent backlogs active", len(owned.active), maxConc))
		return nil
	}

	if len(pendingRuns) == 0 {
		setReady(disp, metav1.ConditionTrue, "Watching",
			fmt.Sprintf("%d/%d concurrent backlogs active", len(owned.active), maxConc))
		return nil
	}

	agentSets, err := r.boundAgentSets(ctx, disp.Namespace)
	if err != nil {
		return err
	}

	for i := range pendingRuns {
		if len(owned.active) >= maxConc {
			setReady(disp, metav1.ConditionTrue, "AtCapacity",
				fmt.Sprintf("%d/%d concurrent backlogs active", len(owned.active), maxConc))
			return nil
		}
		run := &pendingRuns[i]
		dispatched, skipped, truncated, hitCap, procErr := r.dispatchSourceRun(
			ctx, disp, run, owned.activeKeys, agentSets, maxConc-len(owned.active),
		)
		if procErr != nil {
			if apierrors.IsInvalid(procErr) || apierrors.IsForbidden(procErr) {
				if refreshed, listErr := r.inspectOwnedBacklogs(ctx, disp); listErr == nil {
					disp.Status.ActiveBacklogs = refreshed.active
					disp.Status.PausedBacklogs = refreshed.paused
				}
				setReady(disp, metav1.ConditionFalse, "InvalidBacklog", procErr.Error())
				return nil
			}
			return procErr
		}
		if hitCap {
			refreshed, listErr := r.inspectOwnedBacklogs(ctx, disp)
			if listErr != nil {
				return listErr
			}
			disp.Status.ActiveBacklogs = refreshed.active
			disp.Status.PausedBacklogs = refreshed.paused
			setReady(disp, metav1.ConditionTrue, "AtCapacity",
				fmt.Sprintf("dispatched %d item(s) from %s; waiting for capacity", dispatched, run.Name))
			return nil
		}
		recordProcessedRun(disp, run, runsByUID, dispatched, skipped, truncated, r.now())
		telemetry.RecordWorkflowDispatchRun(ctx, "processed")
		if r.Recorder != nil {
			r.Recorder.Eventf(disp, nil, corev1.EventTypeNormal, "SourceProcessed", "Dispatch",
				"Processed source WorkflowRun %s (dispatched=%d, skipped=%d)", run.Name, dispatched, skipped)
		}
		owned, err = r.inspectOwnedBacklogs(ctx, disp)
		if err != nil {
			return err
		}
		disp.Status.ActiveBacklogs = owned.active
		disp.Status.PausedBacklogs = owned.paused
	}

	setReady(disp, metav1.ConditionTrue, "Watching",
		fmt.Sprintf("%d/%d concurrent backlogs active", len(disp.Status.ActiveBacklogs), maxConc))
	return nil
}

type ownedBacklogs struct {
	active     []string
	paused     []string
	activeKeys map[string]bool
	finished   []v1.WorkflowBacklog
}

func (r *Reconciler) inspectOwnedBacklogs(
	ctx context.Context, disp *v1.WorkflowDispatch,
) (ownedBacklogs, error) {
	var list v1.WorkflowBacklogList
	if err := r.reader().List(ctx, &list, client.InNamespace(disp.Namespace)); err != nil {
		return ownedBacklogs{}, err
	}
	res := ownedBacklogs{activeKeys: make(map[string]bool)}
	for _, bl := range list.Items {
		if !metav1.IsControlledBy(&bl, disp) || bl.DeletionTimestamp != nil {
			continue
		}
		switch {
		case isBacklogActive(bl.Status.Phase):
			res.active = append(res.active, bl.Name)
			if key := bl.Annotations[dispatchKeyAnnotation]; key != "" {
				res.activeKeys[key] = true
			}
		case bl.Status.Phase == v1.BacklogPaused:
			res.paused = append(res.paused, bl.Name)
			if key := bl.Annotations[dispatchKeyAnnotation]; key != "" {
				res.activeKeys[key] = true
			}
		default:
			res.finished = append(res.finished, bl)
		}
	}
	slices.Sort(res.active)
	slices.Sort(res.paused)
	return res, nil
}

func isBacklogActive(phase string) bool {
	return phase == "" || phase == v1.BacklogRunning || phase == v1.BacklogStopping
}

func (r *Reconciler) pruneHistory(
	ctx context.Context, disp *v1.WorkflowDispatch, finished []v1.WorkflowBacklog, pendingUIDs map[string]bool,
) error {
	limit := int(disp.Spec.HistoryLimit)
	if limit <= 0 {
		limit = defaultHistoryLimit
	}
	// Keep finished backlogs for source runs still being drained across passes
	// so partial-capacity dispatch never forgets an already-dispatched item.
	prunable := make([]v1.WorkflowBacklog, 0, len(finished))
	for _, bl := range finished {
		if srcUID := bl.Annotations[dispatchSourceUIDAnnotation]; srcUID != "" && pendingUIDs[srcUID] {
			continue
		}
		prunable = append(prunable, bl)
	}
	if len(prunable) <= limit {
		return nil
	}
	slices.SortFunc(prunable, func(a, b v1.WorkflowBacklog) int {
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	for i := range len(prunable) - limit {
		if err := client.IgnoreNotFound(r.Delete(ctx, &prunable[i])); err != nil {
			return err
		}
	}
	return nil
}

func effectiveFinishedAt(run *v1.WorkflowRun) time.Time {
	if run.Status.FinishedAt != nil && !run.Status.FinishedAt.IsZero() {
		return run.Status.FinishedAt.Time
	}
	return run.CreationTimestamp.Time
}

func atOrBeforeCursor(run *v1.WorkflowRun, through *metav1.Time, throughUID types.UID) bool {
	if through == nil {
		return false
	}
	fin := effectiveFinishedAt(run)
	if fin.Before(through.Time) {
		return true
	}
	if fin.Equal(through.Time) && throughUID != "" && run.UID <= throughUID {
		return true
	}
	return false
}

func (r *Reconciler) pendingSourceRuns(
	ctx context.Context, disp *v1.WorkflowDispatch,
) ([]v1.WorkflowRun, map[types.UID]v1.WorkflowRun, error) {
	var list v1.WorkflowRunList
	if err := r.reader().List(ctx, &list, client.InNamespace(disp.Namespace)); err != nil {
		return nil, nil, err
	}
	runsByUID := make(map[types.UID]v1.WorkflowRun, len(list.Items))
	var pending []v1.WorkflowRun
	for _, run := range list.Items {
		if run.Status.Phase != v1.WorkflowRunSucceeded || run.DeletionTimestamp != nil {
			continue
		}
		runsByUID[run.UID] = run
		if slices.Contains(disp.Status.ProcessedRunUIDs, run.UID) {
			continue
		}
		if atOrBeforeCursor(&run, disp.Status.ProcessedThrough, disp.Status.ProcessedThroughUID) {
			continue
		}
		if matchesSource(disp, &run) {
			pending = append(pending, run)
		}
	}
	slices.SortFunc(pending, func(a, b v1.WorkflowRun) int {
		if c := effectiveFinishedAt(&a).Compare(effectiveFinishedAt(&b)); c != 0 {
			return c
		}
		if c := cmp.Compare(a.UID, b.UID); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return pending, runsByUID, nil
}

func (r *Reconciler) boundAgentSets(ctx context.Context, namespace string) (map[string]int32, error) {
	var list v1.AgentSetList
	if err := r.reader().List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	bound := make(map[string]int32, len(list.Items))
	for _, as := range list.Items {
		bound[as.Name] = as.Status.BoundReplicas
	}
	return bound, nil
}

func (r *Reconciler) dispatchSourceRun(
	ctx context.Context, disp *v1.WorkflowDispatch, run *v1.WorkflowRun,
	activeKeys map[string]bool, boundSets map[string]int32, slots int,
) (int32, int32, int32, bool, error) {
	items, err := extractItems(run, disp.Spec.Source.Step, disp.Spec.Source.ItemsField)
	if err != nil {
		telemetry.RecordWorkflowDispatchRun(ctx, "empty_or_invalid")
		if r.Recorder != nil {
			r.Recorder.Eventf(disp, nil, corev1.EventTypeWarning, "ItemSkipped", "Extract",
				"Source WorkflowRun %s produced no usable items: %v", run.Name, err)
		}
		return 0, 0, 0, false, nil
	}
	maxItems := int(disp.Spec.MaxItemsPerRun)
	if maxItems <= 0 {
		maxItems = defaultMaxItemsPerRun
	}
	totalItems := len(items)
	var truncated int32
	if totalItems > maxItems {
		truncated = int32(totalItems - maxItems)
		items = items[:maxItems]
	}

	var alreadyDispatched, dispatched, skipped int32
	for idx, item := range items {
		blName := deterministicBacklogName(disp.UID, run.UID, idx)
		existing := &v1.WorkflowBacklog{}
		if getErr := r.reader().Get(ctx, client.ObjectKey{Namespace: disp.Namespace, Name: blName}, existing); getErr == nil {
			alreadyDispatched++
			continue
		} else if !apierrors.IsNotFound(getErr) {
			return alreadyDispatched + dispatched, skipped, 0, false, getErr
		}

		if slots <= 0 {
			return dispatched, skipped, 0, true, nil
		}

		dedupeKey := ""
		if disp.Spec.DedupeKeyField != "" {
			dedupeKey = scalarString(item[disp.Spec.DedupeKeyField])
			if dedupeKey != "" && activeKeys[dedupeKey] {
				skipped++
				telemetry.RecordWorkflowDispatchItem(ctx, "skipped", "duplicate_key")
				r.emitSkipped(disp, run.Name, idx, "duplicate active or paused key "+dedupeKey)
				continue
			}
		}

		sel := selectAgentSet(disp.Spec, item, boundSets)
		if !sel.ok {
			skipped++
			telemetry.RecordWorkflowDispatchItem(ctx, "skipped", "agentset_unavailable")
			r.emitSkipped(disp, run.Name, idx, "target AgentSet unavailable and fallback disabled")
			continue
		}

		leaseOverride, err := extractLeaseOverride(disp.Spec, item)
		if err != nil {
			skipped++
			telemetry.RecordWorkflowDispatchItem(ctx, "skipped", "invalid_lease")
			r.emitSkipped(disp, run.Name, idx, err.Error())
			continue
		}

		bl := buildBacklog(disp, run, blName, idx, item, sel, dedupeKey, leaseOverride)
		if err := r.Create(ctx, bl); err != nil {
			if apierrors.IsAlreadyExists(err) {
				alreadyDispatched++
				continue
			}
			return alreadyDispatched + dispatched, skipped, 0, false, err
		}
		slots--
		dispatched++
		disp.Status.DispatchedItems++
		telemetry.RecordWorkflowDispatchItem(ctx, "dispatched", "")
		if dedupeKey != "" {
			activeKeys[dedupeKey] = true
		}
		r.recordBacklogDispatched(disp, bl.Name, run.Name, sel, boundSets[sel.target])
	}
	if truncated > 0 {
		skipped += truncated
		for range truncated {
			telemetry.RecordWorkflowDispatchItem(ctx, "skipped", "max_items_exceeded")
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(disp, nil, corev1.EventTypeWarning, "ItemsTruncated", "Truncate",
				"Source WorkflowRun %s produced %d items; truncated %d beyond maxItemsPerRun=%d",
				run.Name, totalItems, truncated, maxItems)
		}
	}
	return alreadyDispatched + dispatched, skipped, truncated, false, nil
}

func (r *Reconciler) recordBacklogDispatched(
	disp *v1.WorkflowDispatch, backlogName, runName string, sel agentSetSelection, boundReplicas int32,
) {
	if r.Recorder == nil {
		return
	}
	if sel.fallback {
		r.Recorder.Eventf(disp, nil, corev1.EventTypeNormal, "BacklogDispatched", "Dispatch",
			"Dispatched WorkflowBacklog %s to fallback AgentSet %s (requested %s) from %s",
			backlogName, sel.target, sel.requested, runName)
	} else {
		r.Recorder.Eventf(disp, nil, corev1.EventTypeNormal, "BacklogDispatched", "Dispatch",
			"Dispatched WorkflowBacklog %s to AgentSet %s from %s", backlogName, sel.target, runName)
	}
	if boundReplicas == 0 {
		r.Recorder.Eventf(disp, nil, corev1.EventTypeWarning, "AgentSetUnbound", "Dispatch",
			"Dispatched WorkflowBacklog %s to AgentSet %s with zero bound replicas", backlogName, sel.target)
	}
}

func (r *Reconciler) emitSkipped(disp *v1.WorkflowDispatch, runName string, idx int, reason string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(disp, nil, corev1.EventTypeNormal, "ItemSkipped", "Skip",
			"Skipped item %d from %s: %s", idx, runName, reason)
	}
}

func buildBacklog(
	disp *v1.WorkflowDispatch, run *v1.WorkflowRun, blName string, idx int,
	item map[string]any, sel agentSetSelection, dedupeKey string, lease *v1.WorkflowLeaseOverride,
) *v1.WorkflowBacklog {
	inputs := make(map[string]v1.WorkflowRecipeInput, len(disp.Spec.Inputs)+len(disp.Spec.InputMappings))
	maps.Copy(inputs, disp.Spec.Inputs)
	for param, field := range disp.Spec.InputMappings {
		if raw, exists := item[field]; exists {
			inputs[param] = v1.WorkflowRecipeInput(boundedInputValue(raw))
		}
	}

	rawItemName := ""
	if disp.Spec.ItemNameField != "" {
		rawItemName = scalarString(item[disp.Spec.ItemNameField])
	}
	if rawItemName == "" {
		rawItemName = dedupeKey
	}
	itemName := sanitizeItemName(rawItemName, fmt.Sprintf("item-%d", idx+1))

	timeout := disp.Spec.BacklogTimeoutSeconds
	if timeout <= 0 {
		timeout = defaultBacklogTimeout
	}
	annotations := map[string]string{
		dispatchSourceRunAnnotation: run.Name,
		dispatchSourceUIDAnnotation: string(run.UID),
	}
	if dedupeKey != "" {
		annotations[dispatchKeyAnnotation] = dedupeKey
	}
	if sel.requested != "" {
		annotations[dispatchRequestedAgentSetAnnotation] = boundedAnnotation(sel.requested, maxRequestedAgentSetAnnotationBytes)
	}
	if sel.fallback {
		annotations[dispatchFallbackAnnotation] = "true"
	}

	var backoff *int32
	if disp.Spec.TransientBackoffSeconds != nil {
		backoff = new(*disp.Spec.TransientBackoffSeconds)
	}

	blLabels := map[string]string{
		v1.LabelOwnerKind: "WorkflowDispatch",
	}
	if len(validation.IsValidLabelValue(disp.Name)) == 0 {
		blLabels[v1.LabelOwnerName] = disp.Name
		blLabels[v1.LabelDispatchName] = disp.Name
	}

	return &v1.WorkflowBacklog{
		Namespace:   disp.Namespace,
		Name:        blName,
		Labels:      blLabels,
		Annotations: annotations,
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(disp, v1.GroupVersion.WithKind("WorkflowDispatch")),
		},
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:                sel.target,
			Scope:                   disp.Spec.Scope,
			Repository:              disp.Spec.Repository,
			GitCredentialsSecretRef: disp.Spec.GitCredentialsSecretRef.DeepCopy(),
			TargetBranch:            disp.Spec.TargetBranch,
			TimeoutSeconds:          timeout,
			Items: []v1.WorkflowBacklogItem{{
				Name:                    itemName,
				Recipe:                  disp.Spec.Recipe,
				Inputs:                  inputs,
				Lease:                   lease,
				RepairAttempts:          disp.Spec.RepairAttempts,
				TransientRetries:        disp.Spec.TransientRetries,
				TransientBackoffSeconds: backoff,
			}},
		},
	}
}

func extractLeaseOverride(spec v1.WorkflowDispatchSpec, item map[string]any) (*v1.WorkflowLeaseOverride, error) {
	if spec.ReadsField == "" && spec.WritesField == "" && spec.ModeField == "" {
		return nil, nil
	}
	var override v1.WorkflowLeaseOverride
	var hasAny bool
	if spec.ModeField != "" {
		if raw, exists := item[spec.ModeField]; exists && raw != nil {
			mode := v1.PathLeaseMode(strings.TrimSpace(scalarString(raw)))
			if mode != "" {
				if mode != v1.PathLeaseOrdered && mode != v1.PathLeaseExclusive {
					return nil, fmt.Errorf("invalid lease mode %q in field %q", mode, spec.ModeField)
				}
				override.Mode = mode
				hasAny = true
			}
		}
	}
	if spec.ReadsField != "" {
		reads, err := parsePathPatterns(item, spec.ReadsField)
		if err != nil {
			return nil, err
		}
		if len(reads) > 0 {
			override.Reads = reads
			hasAny = true
		}
	}
	if spec.WritesField != "" {
		writes, err := parsePathPatterns(item, spec.WritesField)
		if err != nil {
			return nil, err
		}
		if len(writes) > 0 {
			override.Writes = writes
			hasAny = true
		}
	}
	if !hasAny {
		return nil, nil
	}
	writes := override.Writes
	if len(writes) == 0 {
		writes = []v1.PathPattern{"**"}
	}
	if err := change.ValidateLeasePaths(override.Reads, writes); err != nil {
		return nil, fmt.Errorf("invalid lease paths: %w", err)
	}
	return &override, nil
}

func parsePathPatterns(item map[string]any, field string) ([]v1.PathPattern, error) {
	raw, exists := item[field]
	if !exists || raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return nil, nil
		}
		return []v1.PathPattern{v1.PathPattern(trimmed)}, nil
	case []any:
		if len(v) == 0 {
			return nil, nil
		}
		if len(v) > 64 {
			return nil, fmt.Errorf("field %q exceeds 64 path patterns", field)
		}
		patterns := make([]v1.PathPattern, 0, len(v))
		for i, elem := range v {
			str, ok := elem.(string)
			if !ok || strings.TrimSpace(str) == "" {
				return nil, fmt.Errorf("field %q element %d must be a nonempty string", field, i)
			}
			patterns = append(patterns, v1.PathPattern(strings.TrimSpace(str)))
		}
		return patterns, nil
	default:
		return nil, fmt.Errorf("field %q must be a string or string array", field)
	}
}

type agentSetSelection struct {
	target    string
	requested string
	fallback  bool
	ok        bool
}

func selectAgentSet(spec v1.WorkflowDispatchSpec, item map[string]any, boundSets map[string]int32) agentSetSelection {
	if spec.AgentSetField != "" {
		requested := strings.TrimSpace(scalarString(item[spec.AgentSetField]))
		if requested != "" {
			if len(validation.IsDNS1123Subdomain(requested)) == 0 && boundSets[requested] > 0 {
				return agentSetSelection{target: requested, requested: requested, ok: true}
			}
			if requested == spec.DefaultAgentSet {
				return agentSetSelection{target: spec.DefaultAgentSet, requested: requested, ok: true}
			}
			if spec.FallbackToDefaultAgentSet != nil && !*spec.FallbackToDefaultAgentSet {
				return agentSetSelection{requested: requested}
			}
			return agentSetSelection{
				target:    spec.DefaultAgentSet,
				requested: requested,
				fallback:  true,
				ok:        true,
			}
		}
	}
	return agentSetSelection{target: spec.DefaultAgentSet, ok: true}
}

func boundedAnnotation(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return strings.ToValidUTF8(s[:maxBytes], "")
}

func matchesSource(disp *v1.WorkflowDispatch, run *v1.WorkflowRun) bool {
	if disp.Name != "" && run.Labels[v1.LabelDispatchName] == disp.Name {
		return false
	}
	src := disp.Spec.Source
	if src.ScheduleName != "" {
		return ownedByKslipController(run, "WorkflowSchedule", src.ScheduleName)
	}
	if src.BacklogName != "" {
		return ownedByKslipController(run, "WorkflowBacklog", src.BacklogName)
	}
	if src.Selector != nil {
		sel, err := metav1.LabelSelectorAsSelector(src.Selector)
		if err != nil {
			return false
		}
		return sel.Matches(labels.Set(run.Labels))
	}
	return false
}

func ownedByKslipController(run *v1.WorkflowRun, kind, name string) bool {
	for _, ref := range run.OwnerReferences {
		if ref.Controller != nil && *ref.Controller &&
			(ref.APIVersion == v1.GroupVersion.String() || strings.HasPrefix(ref.APIVersion, v1.GroupVersion.Group+"/")) &&
			ref.Kind == kind && ref.Name == name {
			return true
		}
	}
	return false
}

func extractItems(run *v1.WorkflowRun, stepName, itemsField string) ([]map[string]any, error) {
	for _, st := range run.Status.Steps {
		if st.Name != stepName || st.Output == nil || len(st.Output.Raw) == 0 {
			continue
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(st.Output.Raw, &obj); err != nil {
			return nil, fmt.Errorf("decode step %q output: %w", stepName, err)
		}
		rawItems, ok := obj[itemsField]
		if !ok {
			return nil, fmt.Errorf("step %q output missing field %q", stepName, itemsField)
		}
		var items []map[string]any
		if err := json.Unmarshal(rawItems, &items); err != nil {
			return nil, fmt.Errorf("decode %q as object array: %w", itemsField, err)
		}
		return items, nil
	}
	return nil, fmt.Errorf("step %q has no JSON output", stepName)
}

func recordProcessedRun(
	disp *v1.WorkflowDispatch, run *v1.WorkflowRun, runsByUID map[types.UID]v1.WorkflowRun,
	dispatched, skipped, truncated int32, now time.Time,
) {
	disp.Status.DispatchedRuns++
	disp.Status.LastSourceRun = &v1.WorkflowDispatchSourceRun{
		RunName:     run.Name,
		RunUID:      run.UID,
		Dispatched:  dispatched,
		Skipped:     skipped,
		Truncated:   truncated,
		ProcessedAt: new(metav1.NewTime(now)),
	}
	disp.Status.ProcessedRunUIDs = append(disp.Status.ProcessedRunUIDs, run.UID)
	if len(disp.Status.ProcessedRunUIDs) > maxProcessedRunUIDs {
		evictCount := len(disp.Status.ProcessedRunUIDs) - maxProcessedRunUIDs
		for _, evictedUID := range disp.Status.ProcessedRunUIDs[:evictCount] {
			if evicted, ok := runsByUID[evictedUID]; ok {
				fin := effectiveFinishedAt(&evicted)
				if disp.Status.ProcessedThrough == nil || fin.After(disp.Status.ProcessedThrough.Time) ||
					(fin.Equal(disp.Status.ProcessedThrough.Time) && evicted.UID > disp.Status.ProcessedThroughUID) {
					disp.Status.ProcessedThrough = new(metav1.NewTime(fin))
					disp.Status.ProcessedThroughUID = evicted.UID
				}
			}
		}
		disp.Status.ProcessedRunUIDs = disp.Status.ProcessedRunUIDs[evictCount:]
	}
}

func deterministicBacklogName(dispUID, runUID types.UID, idx int) string {
	d := shortUID(string(dispUID))
	r := shortUID(string(runUID))
	return fmt.Sprintf("dispatch-%s-%s-%d", d, r, idx+1)
}

func shortUID(uid string) string {
	clean := strings.ReplaceAll(strings.ToLower(uid), "-", "")
	if len(clean) > 8 {
		return clean[:8]
	}
	if clean == "" {
		return "00000000"
	}
	return clean
}

func sanitizeItemName(raw, fallback string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = invalidDNSChars.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 63 {
		s = strings.TrimRight(s[:63], "-")
	}
	if s == "" {
		return fallback
	}
	return s
}

func scalarString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		raw, err := json.Marshal(x)
		if err != nil {
			return ""
		}
		return string(raw)
	}
}

func boundedInputValue(v any) string {
	var s string
	switch x := v.(type) {
	case []any:
		parts := make([]string, 0, len(x))
		allScalar := true
		for _, elem := range x {
			switch elem.(type) {
			case string, float64, bool:
				parts = append(parts, scalarString(elem))
			default:
				allScalar = false
			}
		}
		if allScalar {
			s = strings.Join(parts, ",")
		} else {
			s = scalarString(x)
		}
	default:
		s = scalarString(v)
	}
	if len(s) > maxRecipeInputBytes {
		return strings.ToValidUTF8(s[:maxRecipeInputBytes], "")
	}
	return s
}

func effectiveMaxConcurrent(spec v1.WorkflowDispatchSpec) int {
	if spec.MaxConcurrent <= 0 {
		return defaultMaxConcurrent
	}
	return int(spec.MaxConcurrent)
}

func validateDispatch(spec v1.WorkflowDispatchSpec) error {
	sources := 0
	if spec.Source.ScheduleName != "" {
		sources++
	}
	if spec.Source.BacklogName != "" {
		sources++
		if bad := validation.IsDNS1123Subdomain(spec.Source.BacklogName); len(bad) != 0 {
			return fmt.Errorf("source.backlogName: %s", strings.Join(bad, ", "))
		}
	}
	if spec.Source.Selector != nil {
		sources++
		if _, err := metav1.LabelSelectorAsSelector(spec.Source.Selector); err != nil {
			return fmt.Errorf("source.selector: %w", err)
		}
	}
	if sources != 1 {
		return errors.New("source must set exactly one of scheduleName, backlogName, and selector")
	}
	if bad := validation.IsDNS1123Subdomain(spec.DefaultAgentSet); len(bad) != 0 {
		return fmt.Errorf("defaultAgentSet: %s", strings.Join(bad, ", "))
	}
	if err := validateDispatchTarget(spec); err != nil {
		return err
	}
	if strings.TrimSpace(spec.Recipe.Name) == "" || strings.TrimSpace(spec.Recipe.Key) == "" {
		return errors.New("recipe.name and recipe.key are required")
	}
	if spec.RepairAttempts < 0 || spec.RepairAttempts > 3 {
		return errors.New("repairAttempts must be between 0 and 3")
	}
	if spec.BacklogTimeoutSeconds < 0 || spec.BacklogTimeoutSeconds > 86400 {
		return errors.New("backlogTimeoutSeconds must be between 0 and 86400")
	}
	if spec.TransientRetries < 0 || spec.TransientRetries > 5 {
		return errors.New("transientRetries must be between 0 and 5")
	}
	if spec.TransientBackoffSeconds != nil && (*spec.TransientBackoffSeconds < 0 || *spec.TransientBackoffSeconds > 600) {
		return errors.New("transientBackoffSeconds must be between 0 and 600")
	}
	if len(spec.Inputs)+len(spec.InputMappings) > 16 {
		return errors.New("combined inputs and inputMappings must not exceed 16 entries")
	}
	return nil
}

func validateDispatchTarget(spec v1.WorkflowDispatchSpec) error {
	hasRepo := spec.Repository != ""
	hasBranch := spec.TargetBranch != ""
	hasScope := spec.Scope != ""
	if hasRepo != hasBranch {
		return errors.New("repository and targetBranch must be set together")
	}
	if hasScope && hasRepo {
		return errors.New("set at most one of scope and repository")
	}
	if spec.GitCredentialsSecretRef != nil {
		if !hasRepo {
			return errors.New("gitCredentialsSecretRef requires repository")
		}
		if err := change.ValidateGitCredentialsRef(spec.GitCredentialsSecretRef); err != nil {
			return err
		}
	}
	if (spec.ReadsField != "" || spec.WritesField != "" || spec.ModeField != "") && !hasScope && !hasRepo {
		return errors.New("readsField, writesField, and modeField require scope or repository")
	}
	if hasScope && (len(spec.Scope) > 253 || !scopeKeyPattern.MatchString(spec.Scope)) {
		return errors.New("scope must be a domain/path key without a scheme")
	}
	if hasRepo {
		if _, err := change.RepositoryKey(spec.Repository); err != nil {
			return err
		}
		if err := change.ValidateBranch(spec.TargetBranch); err != nil {
			return err
		}
	}
	return nil
}

func setReady(disp *v1.WorkflowDispatch, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&disp.Status.Conditions, metav1.Condition{
		Type:               v1.WorkflowDispatchConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: disp.Generation,
	})
}
