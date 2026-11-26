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

package backlog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/change"
)

var errForeignRun = errors.New("WorkflowRun has a different owner or identity")

func (s backlogState) readRun(ctx context.Context, attempt *v1.WorkflowBacklogAttempt) (*v1.WorkflowRun, error) {
	run := &v1.WorkflowRun{}
	key := client.ObjectKey{Namespace: s.backlog.Namespace, Name: attempt.RunName}
	if err := s.reader().Get(ctx, key, run); err != nil {
		return nil, err
	}
	if !metav1.IsControlledBy(run, s.backlog) || attempt.RunUID != "" && run.UID != attempt.RunUID {
		return nil, errForeignRun
	}
	return run, nil
}

func (s backlogState) createRun(
	ctx context.Context, current *v1.WorkflowBacklogItemStatus, attempt *v1.WorkflowBacklogAttempt,
) (ctrl.Result, error) {
	b := s.backlog
	item := b.Spec.Items[len(b.Status.Items)-1]
	document, digest, err := s.loadRecipe(ctx, item)
	switch {
	case errors.Is(err, errInvalidRecipe):
		return s.pause("InvalidRecipe", err), nil
	case err != nil:
		return ctrl.Result{}, err
	case digest != current.RecipeDigest:
		return s.pause("RecipeChanged", errors.New("the selected recipe's content changed")), nil
	}
	var prior []v1.WorkflowBacklogAttempt
	if len(current.Attempts) > 1 {
		prior = current.Attempts[:len(current.Attempts)-1]
	}
	spec, err := renderRecipe(document, b, item, prior)
	if err != nil {
		return s.pause("InvalidRecipe", err), nil
	}
	if err := s.checkActive(ctx); err != nil {
		if errors.Is(err, errStopping) {
			return soon(), nil
		}
		return ctrl.Result{}, err
	}
	run := &v1.WorkflowRun{
		Name: attempt.RunName, Namespace: b.Namespace, Finalizers: []string{runFinalizer},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(b, v1.GroupVersion.WithKind("WorkflowBacklog"))},
		Annotations:     map[string]string{recipeDigestAnnotation: digest, recipeNameAnnotation: item.Recipe.Name + "/" + item.Recipe.Key},
		Spec:            spec,
	}
	err = s.Create(ctx, run)
	switch {
	case apierrors.IsAlreadyExists(err):
		return soon(), nil
	case apierrors.IsInvalid(err), apierrors.IsForbidden(err):
		return s.pause("InvalidWorkflowRun", fmt.Errorf("create WorkflowRun: %w", err)), nil
	case err != nil:
		return ctrl.Result{}, err
	default:
		attempt.RunUID = run.UID
		return soon(), nil
	}
}

func (s backlogState) checkActive(ctx context.Context) error {
	live := &v1.WorkflowBacklog{}
	if err := s.reader().Get(ctx, client.ObjectKeyFromObject(s.backlog), live); err != nil {
		return err
	}
	if live.UID != s.backlog.UID || live.Spec.Cancel || !live.DeletionTimestamp.IsZero() ||
		live.Status.Phase != v1.BacklogRunning || !time.Now().Before(live.Status.Deadline.Time) {
		return errStopping
	}
	return nil
}

func (s backlogState) recordOutcome(run *v1.WorkflowRun, attempt *v1.WorkflowBacklogAttempt) {
	for _, step := range run.Status.Steps {
		if step.Verification != nil {
			attempt.CandidateCommit = step.Verification.CandidateCommit
		}
		if step.LandedCommit != "" {
			attempt.LandedCommit = step.LandedCommit
			s.backlog.Status.LastPublishedCommit = step.LandedCommit
		}
	}
	if attempt.CandidateCommit == "" {
		attempt.CandidateCommit = candidateCommitFromSteps(run)
	}
	if s.backlog.Status.BaseCommit == "" || (s.backlog.Status.LastPublishedCommit == "" && run.Status.BaseCommit != "") {
		s.backlog.Status.BaseCommit = run.Status.BaseCommit
	}
}

func candidateCommitFromSteps(run *v1.WorkflowRun) string {
	for _, spec := range run.Spec.Steps {
		if spec.Land == nil {
			continue
		}
		ref := spec.Land.Commit
		for _, step := range run.Status.Steps {
			if step.Name != ref.Step || step.Output == nil || len(step.Output.Raw) == 0 {
				continue
			}
			var fields map[string]any
			if err := json.Unmarshal(step.Output.Raw, &fields); err != nil {
				return ""
			}
			if sha, ok := fields[ref.Field].(string); ok && change.ValidCommit(sha) {
				return sha
			}
		}
	}
	return ""
}

func (s backlogState) releaseRun(ctx context.Context, attempt *v1.WorkflowBacklogAttempt) error {
	run, err := s.readRun(ctx, attempt)
	switch {
	case apierrors.IsNotFound(err), errors.Is(err, errForeignRun):
		return nil
	case err != nil:
		return err
	case controllerutil.RemoveFinalizer(run, runFinalizer):
		return s.Update(ctx, run)
	default:
		return nil
	}
}
