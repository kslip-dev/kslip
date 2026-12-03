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

package backlog

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
)

const (
	recipeDigestAnnotation       = "kslip.dev/recipe-digest"
	recipeNameAnnotation         = "kslip.dev/recipe"
	maxRenderedInstructionsBytes = 48 << 10
	maxPriorAttemptsInContext    = 8
	priorAttemptDiagLimit        = 512
	recipeInputsPrefix           = "\n\nRecipe inputs (JSON):\n"
)

var (
	errInvalidRecipe = errors.New("invalid workflow recipe")
	pathParameter    = regexp.MustCompile(`\$\{([a-zA-Z][a-zA-Z0-9_]*)\}`)
	inputName        = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,62}$`)
	scopeKeyPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)+$`)
)

type recipe struct {
	Inputs  []string          `json:"inputs,omitempty"`
	Timeout string            `json:"timeout,omitempty"`
	Mode    v1.PathLeaseMode  `json:"mode,omitempty"`
	Reads   []v1.PathPattern  `json:"reads,omitempty"`
	Writes  []v1.PathPattern  `json:"writes,omitempty"`
	Steps   []v1.WorkflowStep `json:"steps"`
}

func (s backlogState) loadRecipe(ctx context.Context, item v1.WorkflowBacklogItem) (recipe, string, error) {
	var document recipe
	var config corev1.ConfigMap
	key := client.ObjectKey{Namespace: s.backlog.Namespace, Name: item.Recipe.Name}
	err := s.reader().Get(ctx, key, &config)
	switch {
	case apierrors.IsNotFound(err):
		return document, "", fmt.Errorf("%w: ConfigMap %q does not exist", errInvalidRecipe, key.Name)
	case err != nil:
		return document, "", err
	case config.Immutable == nil || !*config.Immutable:
		return document, "", fmt.Errorf("%w: ConfigMap %q must be immutable", errInvalidRecipe, key.Name)
	}
	raw := config.Data[item.Recipe.Key]
	if len(raw) == 0 || len(raw) > 128<<10 {
		return document, "", fmt.Errorf("%w: recipe document must contain between 1 byte and 128 KiB", errInvalidRecipe)
	}
	if err := yaml.UnmarshalStrict([]byte(raw), &document); err != nil {
		return document, "", fmt.Errorf("%w: decode ConfigMap %s key %q: %w", errInvalidRecipe, key.Name, item.Recipe.Key, err)
	}
	digest, err := s.recipeDigest(ctx, raw, document.Steps)
	if err != nil {
		return document, "", err
	}
	return document, digest, nil
}

const maxRecipeSchemaBytes = 64 << 10

func (s backlogState) recipeDigest(ctx context.Context, raw string, steps []v1.WorkflowStep) (string, error) {
	refs := make(map[string]v1.WorkflowSchemaReference)
	for _, step := range steps {
		if step.Output == nil || step.Output.SchemaFrom == nil {
			continue
		}
		ref := *step.Output.SchemaFrom
		if ref.Name == "" || ref.Key == "" {
			return "", fmt.Errorf("%w: step %q: output.schemaFrom requires name and key", errInvalidRecipe, step.Name)
		}
		refs[ref.Name+"/"+ref.Key] = ref
	}
	hash := sha256.New()
	_, _ = hash.Write([]byte(raw))
	if len(refs) == 0 {
		return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
	}
	names := make([]string, 0, len(refs))
	for k := range refs {
		names = append(names, k)
	}
	slices.Sort(names)
	configs := make(map[string]*corev1.ConfigMap)
	for _, full := range names {
		ref := refs[full]
		cm := configs[ref.Name]
		if cm == nil {
			cm = &corev1.ConfigMap{}
			key := client.ObjectKey{Namespace: s.backlog.Namespace, Name: ref.Name}
			err := s.reader().Get(ctx, key, cm)
			switch {
			case apierrors.IsNotFound(err):
				return "", fmt.Errorf("%w: schemaFrom ConfigMap %q does not exist", errInvalidRecipe, ref.Name)
			case err != nil:
				return "", err
			case cm.Immutable == nil || !*cm.Immutable:
				return "", fmt.Errorf("%w: schemaFrom ConfigMap %q must be immutable", errInvalidRecipe, ref.Name)
			}
			configs[ref.Name] = cm
		}
		doc, ok := cm.Data[ref.Key]
		if !ok || len(doc) == 0 || len(doc) > maxRecipeSchemaBytes {
			return "", fmt.Errorf("%w: schemaFrom ConfigMap %q key %q must contain between 1 byte and 64 KiB",
				errInvalidRecipe, ref.Name, ref.Key)
		}
		if !json.Valid([]byte(doc)) {
			return "", fmt.Errorf("%w: schemaFrom ConfigMap %q key %q must be valid JSON", errInvalidRecipe, ref.Name, ref.Key)
		}
		_, _ = fmt.Fprintf(hash, "\x00%s\x00%s", full, doc)
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

// ErrInvalidRecipe signals that a recipe ConfigMap or referenced schema is malformed.
var ErrInvalidRecipe = errInvalidRecipe

// ScheduleCycleContext provides optional cycle metadata and carry-forward output
// from the previous run when rendering a recipe for a WorkflowSchedule.
type ScheduleCycleContext struct {
	Cycle       int64
	LastPhase   string
	LastReason  string
	LastMessage string
	PriorOutput json.RawMessage
}

type priorCycleContext struct {
	Cycle   int64           `json:"cycle"`
	Phase   string          `json:"phase,omitempty"`
	Reason  string          `json:"reason,omitempty"`
	Message string          `json:"message,omitempty"`
	Output  json.RawMessage `json:"output,omitempty"`
}

type instructionContext struct {
	Cycle           int64                             `json:"cycle,omitempty"`
	Scope           string                            `json:"scope,omitempty"`
	Repository      string                            `json:"repository,omitempty"`
	TargetBranch    string                            `json:"targetBranch,omitempty"`
	Inputs          map[string]v1.WorkflowRecipeInput `json:"inputs,omitempty"`
	PriorCandidate  string                            `json:"priorCandidate,omitempty"`
	PriorDiagnostic string                            `json:"priorDiagnostic,omitempty"`
	PriorAttempts   []priorAttemptContext             `json:"priorAttempts,omitempty"`
	PriorCycle      *priorCycleContext                `json:"priorCycle,omitempty"`
}

// LoadAndRenderScheduleRecipe loads an immutable recipe ConfigMap (and any
// immutable schemaFrom ConfigMaps) and renders a WorkflowRunSpec for a schedule cycle.
func LoadAndRenderScheduleRecipe(
	ctx context.Context, reader client.Reader, schedule *v1.WorkflowSchedule, cycleCtx ScheduleCycleContext,
) (v1.WorkflowRunSpec, string, error) {
	lastPublished := schedule.Status.LastPublishedCommit
	if schedule.Status.LastRun != nil && schedule.Status.LastRun.Reason == reasonTargetAdvanced {
		lastPublished = ""
	}
	synthetic := &v1.WorkflowBacklog{
		Spec: v1.WorkflowBacklogSpec{
			AgentSet:                schedule.Spec.AgentSet,
			Scope:                   schedule.Spec.Scope,
			Repository:              schedule.Spec.Repository,
			GitCredentialsSecretRef: schedule.Spec.GitCredentialsSecretRef.DeepCopy(),
			TargetBranch:            schedule.Spec.TargetBranch,
		},
		Status: v1.WorkflowBacklogStatus{
			LastPublishedCommit: lastPublished,
		},
	}
	synthetic.Namespace = schedule.Namespace
	state := backlogState{Reconciler: &Reconciler{APIReader: reader}, backlog: synthetic}
	item := v1.WorkflowBacklogItem{
		Name:   "cycle",
		Recipe: schedule.Spec.Recipe,
		Inputs: schedule.Spec.Inputs,
	}
	doc, digest, err := state.loadRecipe(ctx, item)
	if err != nil {
		return v1.WorkflowRunSpec{}, "", err
	}
	spec, err := renderRecipeWithCycle(doc, synthetic, item, nil, &cycleCtx)
	if err != nil {
		return v1.WorkflowRunSpec{}, "", err
	}
	return spec, digest, nil
}

func renderRecipe(
	r recipe, backlog *v1.WorkflowBacklog, item v1.WorkflowBacklogItem, prior []v1.WorkflowBacklogAttempt,
) (v1.WorkflowRunSpec, error) {
	return renderRecipeWithCycle(r, backlog, item, prior, nil)
}

func renderRecipeWithCycle(
	r recipe, backlog *v1.WorkflowBacklog, item v1.WorkflowBacklogItem,
	prior []v1.WorkflowBacklogAttempt, cycleCtx *ScheduleCycleContext,
) (v1.WorkflowRunSpec, error) {
	if err := checkInputs(r.Inputs, item.Inputs); err != nil {
		return v1.WorkflowRunSpec{}, err
	}
	spec := v1.WorkflowRunSpec{
		AgentSet: backlog.Spec.AgentSet, Timeout: r.Timeout, FinishBy: backlog.Status.Deadline.DeepCopy(),
		Steps: make([]v1.WorkflowStep, len(r.Steps)),
	}
	mode, reads, writes, err := resolveLeaseFields(r, item)
	if err != nil {
		return v1.WorkflowRunSpec{}, err
	}
	hasLeaseFields := mode != "" || len(reads) > 0 || len(writes) > 0
	switch {
	case backlog.Spec.Repository != "":
		if err := validateLeaseSettings(mode, reads, writes); err != nil {
			return v1.WorkflowRunSpec{}, err
		}
		base := backlog.Status.LastPublishedCommit
		if base == "" {
			base = backlog.Status.BaseCommit
		}
		if slices.ContainsFunc(prior, func(a v1.WorkflowBacklogAttempt) bool { return a.Reason == reasonTargetAdvanced }) {
			base = ""
		}
		spec.RepositoryLease = &v1.WorkflowRepositoryLease{
			Repository: backlog.Spec.Repository, GitCredentialsSecretRef: backlog.Spec.GitCredentialsSecretRef.DeepCopy(),
			TargetBranch: backlog.Spec.TargetBranch, BaseCommit: base, Reads: reads, Writes: writes, Mode: mode,
		}
	case backlog.Spec.Scope != "" && hasLeaseFields:
		if len(writes) == 0 {
			return v1.WorkflowRunSpec{}, fmt.Errorf("%w: scoped lease recipes require at least one write path", errInvalidRecipe)
		}
		if err := validateLeaseSettings(mode, reads, writes); err != nil {
			return v1.WorkflowRunSpec{}, err
		}
		spec.Lease = &v1.WorkflowScopeLease{
			Scope: backlog.Spec.Scope, Mode: mode, Reads: reads, Writes: writes,
		}
	case hasLeaseFields:
		return v1.WorkflowRunSpec{}, fmt.Errorf("%w: lease fields require a backlog repository or scope", errInvalidRecipe)
	}
	if err := renderSteps(r, backlog.Spec.Scope, item, prior, cycleCtx, &spec); err != nil {
		return v1.WorkflowRunSpec{}, err
	}
	return spec, nil
}

func resolveLeaseFields(r recipe, item v1.WorkflowBacklogItem) (v1.PathLeaseMode, []v1.PathPattern, []v1.PathPattern, error) {
	mode := r.Mode
	reads, err := renderPaths(r.Reads, item.Inputs)
	if err != nil {
		return "", nil, nil, err
	}
	writes, err := renderPaths(r.Writes, item.Inputs)
	if err != nil {
		return "", nil, nil, err
	}
	if item.Lease != nil {
		if item.Lease.Mode != "" {
			mode = item.Lease.Mode
		}
		if len(item.Lease.Reads) > 0 {
			reads = slices.Clone(item.Lease.Reads)
		}
		if len(item.Lease.Writes) > 0 {
			writes = slices.Clone(item.Lease.Writes)
		}
	}
	return mode, reads, writes, nil
}

func validateLeaseSettings(mode v1.PathLeaseMode, reads, writes []v1.PathPattern) error {
	if mode != "" && mode != v1.PathLeaseOrdered && mode != v1.PathLeaseExclusive {
		return fmt.Errorf("%w: lease mode must be Ordered or Exclusive", errInvalidRecipe)
	}
	if err := change.ValidateLeasePaths(reads, writes); err != nil {
		return fmt.Errorf("%w: %w", errInvalidRecipe, err)
	}
	return nil
}

func checkInputs(names []string, values map[string]v1.WorkflowRecipeInput) error {
	if len(names) != len(values) || len(names) > 16 {
		return fmt.Errorf("%w: supply exactly the declared inputs (up to 16)", errInvalidRecipe)
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		value, found := values[name]
		if !inputName.MatchString(name) || seen[name] || !found || len(value) > 1024 {
			return fmt.Errorf("%w: invalid, missing or repeated input %q", errInvalidRecipe, name)
		}
		seen[name] = true
	}
	return nil
}

func renderPaths(patterns []v1.PathPattern, inputs map[string]v1.WorkflowRecipeInput) ([]v1.PathPattern, error) {
	paths := make([]v1.PathPattern, 0, len(patterns))
	for _, pattern := range patterns {
		rendered, err := substituteInputs(string(pattern), inputs)
		if err != nil {
			return nil, err
		}
		paths = append(paths, v1.PathPattern(rendered))
	}
	return paths, nil
}

func substituteInputs(template string, inputs map[string]v1.WorkflowRecipeInput) (string, error) {
	var missing string
	rendered := pathParameter.ReplaceAllStringFunc(template, func(token string) string {
		name := token[2 : len(token)-1]
		value, exists := inputs[name]
		if !exists {
			missing = name
		}
		return string(value)
	})
	if missing != "" || strings.Contains(rendered, "${") {
		return "", fmt.Errorf("%w: unresolved parameter in %q", errInvalidRecipe, template)
	}
	return rendered, nil
}

type priorAttemptContext struct {
	Attempt         int    `json:"attempt"`
	CandidateCommit string `json:"candidateCommit,omitempty"`
	Diagnostic      string `json:"diagnostic,omitempty"`
}

func renderSteps(
	r recipe, scope string, item v1.WorkflowBacklogItem,
	prior []v1.WorkflowBacklogAttempt, cycleCtx *ScheduleCycleContext, spec *v1.WorkflowRunSpec,
) error {
	if len(r.Steps) == 0 || len(r.Steps) > 32 {
		return fmt.Errorf("%w: recipe must contain one to 32 steps", errInvalidRecipe)
	}
	envelope := buildInstructionContext(scope, spec.RepositoryLease, item.Inputs, prior, cycleCtx)
	maxBaseLen := 0
	for _, step := range r.Steps {
		if step.Agent != nil && len(step.Agent.Instructions) > maxBaseLen {
			maxBaseLen = len(step.Agent.Instructions)
		}
	}
	payload, err := marshalBoundedContext(envelope, maxRenderedInstructionsBytes-maxBaseLen-len(recipeInputsPrefix))
	if err != nil {
		return err
	}
	for i := range r.Steps {
		r.Steps[i].DeepCopyInto(&spec.Steps[i])
		step := &spec.Steps[i]
		if err := renderStep(step, spec.RepositoryLease, item.Inputs, payload); err != nil {
			return fmt.Errorf("step %q: %w", step.Name, err)
		}
	}
	if spec.RepositoryLease != nil {
		return checkRecipeLanding(spec.Steps)
	}
	return nil
}

func buildInstructionContext(
	scope string, lease *v1.WorkflowRepositoryLease, inputs map[string]v1.WorkflowRecipeInput,
	prior []v1.WorkflowBacklogAttempt, cycleCtx *ScheduleCycleContext,
) instructionContext {
	envelope := instructionContext{Scope: scope, Inputs: inputs}
	if lease != nil {
		envelope.Repository = lease.Repository
		envelope.TargetBranch = lease.TargetBranch
	}
	if cycleCtx != nil {
		envelope.Cycle = cycleCtx.Cycle
		if cycleCtx.Cycle > 1 && (cycleCtx.LastPhase != "" || len(cycleCtx.PriorOutput) > 0) {
			envelope.PriorCycle = &priorCycleContext{
				Cycle:   cycleCtx.Cycle - 1,
				Phase:   cycleCtx.LastPhase,
				Reason:  cycleCtx.LastReason,
				Message: cycleCtx.LastMessage,
				Output:  cycleCtx.PriorOutput,
			}
		}
	}
	if len(prior) > 0 {
		latest := prior[len(prior)-1]
		envelope.PriorDiagnostic = latest.Message
		for _, prev := range slices.Backward(prior) {
			if prev.CandidateCommit != "" {
				envelope.PriorCandidate = prev.CandidateCommit
				break
			}
		}
		start := max(0, len(prior)-maxPriorAttemptsInContext)
		window := prior[start:]
		envelope.PriorAttempts = make([]priorAttemptContext, len(window))
		for i, prev := range window {
			diag := prev.Message
			if i < len(window)-1 && len(diag) > priorAttemptDiagLimit {
				diag = truncateUTF8(diag, priorAttemptDiagLimit)
			}
			envelope.PriorAttempts[i] = priorAttemptContext{
				Attempt:         start + i + 1,
				CandidateCommit: prev.CandidateCommit,
				Diagnostic:      diag,
			}
		}
	}
	return envelope
}

func marshalBoundedContext(envelope instructionContext, budget int) ([]byte, error) {
	payload, err := json.Marshal(envelope)
	if err != nil || budget <= 0 || len(payload) <= budget {
		return payload, err
	}
	if envelope.PriorCycle != nil && len(envelope.PriorCycle.Output) > 0 {
		envelope.PriorCycle.Output = nil
		if payload, err = json.Marshal(envelope); err != nil || len(payload) <= budget {
			return payload, err
		}
	}
	if envelope.PriorCycle != nil && len(envelope.PriorCycle.Message) > 256 {
		envelope.PriorCycle.Message = truncateUTF8(envelope.PriorCycle.Message, 256)
		if payload, err = json.Marshal(envelope); err != nil || len(payload) <= budget {
			return payload, err
		}
	}
	for len(envelope.PriorAttempts) > 1 {
		envelope.PriorAttempts = envelope.PriorAttempts[1:]
		if payload, err = json.Marshal(envelope); err != nil || len(payload) <= budget {
			return payload, err
		}
	}
	if len(envelope.PriorAttempts) > 0 {
		envelope.PriorAttempts = nil
		if payload, err = json.Marshal(envelope); err != nil || len(payload) <= budget {
			return payload, err
		}
	}
	if envelope.PriorDiagnostic != "" {
		envelope.PriorDiagnostic = fitDiagnostic(envelope, budget)
		if payload, err = json.Marshal(envelope); err != nil || len(payload) <= budget {
			return payload, err
		}
	}
	if envelope.PriorCycle != nil {
		envelope.PriorCycle = nil
		return json.Marshal(envelope)
	}
	return payload, nil
}

func fitDiagnostic(envelope instructionContext, budget int) string {
	full := envelope.PriorDiagnostic
	envelope.PriorDiagnostic = ""
	base, err := json.Marshal(envelope)
	if err != nil || len(base) >= budget {
		return ""
	}
	low, high := 0, len(full)
	for low < high {
		mid := low + (high-low+1)/2
		candidate := envelope
		candidate.PriorDiagnostic = truncateUTF8(full, mid)
		encoded, err := json.Marshal(candidate)
		if err == nil && len(encoded) <= budget {
			low = mid
		} else {
			high = mid - 1
		}
	}
	if low == 0 {
		return ""
	}
	return truncateUTF8(full, low)
}

func truncateUTF8(text string, maxBytes int) string {
	if len(text) <= maxBytes {
		return text
	}
	return strings.ToValidUTF8(text[:maxBytes], "") + "…"
}

func renderStep(
	step *v1.WorkflowStep, lease *v1.WorkflowRepositoryLease, inputs map[string]v1.WorkflowRecipeInput, payload []byte,
) error {
	if step.RecipePath == "" {
		step.RecipePath = step.Name
	}
	parts := strings.Split(step.RecipePath, "/")
	if len(parts) > 4 || len(step.RecipePath) > 255 || parts[len(parts)-1] != step.Name {
		return fmt.Errorf("%w: recipePath must have one to four components ending in the step name", errInvalidRecipe)
	}
	for _, part := range parts {
		if len(validation.IsDNS1123Label(part)) != 0 {
			return fmt.Errorf("%w: each recipePath component must be a DNS label", errInvalidRecipe)
		}
	}
	if step.Output != nil && step.Output.Schema != nil && step.Output.SchemaFrom != nil {
		return fmt.Errorf("%w: output requires at most one of schema and schemaFrom", errInvalidRecipe)
	}
	if lease == nil {
		if step.Land != nil {
			return fmt.Errorf("%w: land steps require a backlog repository", errInvalidRecipe)
		}
		if step.Verify != nil && (step.Verify.CandidateBranch != nil || step.Verify.Commit != nil) {
			return fmt.Errorf("%w: candidate verification requires a backlog repository", errInvalidRecipe)
		}
		if step.Agent == nil && step.Verify == nil {
			return fmt.Errorf("%w: non-repository recipes support agent and verify steps only", errInvalidRecipe)
		}
	}
	if step.Verify != nil && len(step.Verify.Params) > 0 {
		rendered := make(map[string]string, len(step.Verify.Params))
		for k, v := range step.Verify.Params {
			val, err := substituteInputs(v, inputs)
			if err != nil {
				return err
			}
			rendered[k] = val
		}
		step.Verify.Params = rendered
	}
	if step.Agent != nil {
		step.Agent.Instructions += recipeInputsPrefix + string(payload)
		if len(step.Agent.Instructions) > maxRenderedInstructionsBytes {
			return fmt.Errorf("%w: rendered instructions exceed %d bytes", errInvalidRecipe, maxRenderedInstructionsBytes)
		}
	}
	if step.Land != nil {
		if step.Land.Repository != "" || step.Land.TargetBranch != "" {
			return fmt.Errorf("%w: the backlog supplies the repository and target branch", errInvalidRecipe)
		}
		step.Land.Repository, step.Land.TargetBranch = lease.Repository, lease.TargetBranch
	}
	return nil
}

func hasLandStep(steps []v1.WorkflowStep) bool {
	return slices.ContainsFunc(steps, func(step v1.WorkflowStep) bool { return step.Land != nil })
}

func checkRecipeLanding(steps []v1.WorkflowStep) error {
	if !hasLandStep(steps) {
		return nil
	}
	last := steps[len(steps)-1]
	if last.Land == nil || last.Land.Verification == "" ||
		slices.ContainsFunc(steps[:len(steps)-1], func(step v1.WorkflowStep) bool { return step.Land != nil }) {
		return fmt.Errorf("%w: landing recipe must end with exactly one verified landing", errInvalidRecipe)
	}
	// All preceding work must finish before publication. The WorkflowRun
	// controller also validates the ordinary dependency graph.
	seen := map[string]bool{last.Name: true}
	var addDependencies func([]string)
	addDependencies = func(dependencies []string) {
		for _, name := range dependencies {
			if seen[name] {
				continue
			}
			seen[name] = true
			if i := slices.IndexFunc(steps, func(step v1.WorkflowStep) bool { return step.Name == name }); i >= 0 {
				addDependencies(steps[i].DependsOn)
			}
		}
	}
	addDependencies(last.DependsOn)
	for _, step := range steps {
		if !seen[step.Name] {
			return fmt.Errorf("%w: landing must depend on step %q", errInvalidRecipe, step.Name)
		}
	}
	return nil
}
