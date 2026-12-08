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

package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
)

const (
	verificationPassed                    = "Passed"
	verificationRejected                  = "Rejected"
	verificationInfrastructureError       = "InfrastructureError"
	verifierContainer                     = "verify"
	maxVerifyParams                       = 32
	maxVerifyParamValueBytes              = 1024
	maxVerifyInputBytes                   = 16 << 10
	verifierLogTailLines            int64 = 120
	verifierLogReadLimit            int64 = 256 << 10
	verifierLogReportWindow               = 16 << 10
	verifierLogTailWindow                 = 8 << 10
	verifierLogDiagnosticBytes            = 900
	verifierLogFetchTimeout               = 5 * time.Second
	verifierQuotaGracePeriod              = 30 * time.Second
	maxVerifyJSONCandidates               = 256
	eventReasonFailedCreate               = "FailedCreate"
)

var (
	immutableImage    = regexp.MustCompile(`^[^@[:space:]]+@sha256:[a-f0-9]{64}$`)
	verifyParamName   = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,62}$`)
	ansiEscapePattern = regexp.MustCompile("\x1b\\[[0-9;?]*[ -/]*[@-~]")
	authHeaderPattern = regexp.MustCompile(`(?i)\b(authorization:\s*(?:bearer|basic)\s+)\S+`)
)

// PodLogReader returns a bounded log tail from one container of a Pod.
type PodLogReader interface {
	ReadPodLogs(ctx context.Context, namespace, pod, container string, tailLines, limitBytes int64) ([]byte, error)
}

type kubePodLogReader struct {
	pods corev1client.PodsGetter
}

func newKubePodLogReader(cfg *rest.Config) (PodLogReader, error) {
	if cfg == nil {
		return nil, nil
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return kubePodLogReader{pods: clientset.CoreV1()}, nil
}

func (r kubePodLogReader) ReadPodLogs(
	ctx context.Context, namespace, pod, container string, tailLines, limitBytes int64,
) ([]byte, error) {
	opts := &corev1.PodLogOptions{Container: container}
	if tailLines > 0 {
		opts.TailLines = new(tailLines)
	}
	if limitBytes > 0 {
		opts.LimitBytes = new(limitBytes)
	}
	stream, err := r.pods.Pods(namespace).GetLogs(pod, opts).Stream(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stream.Close() }()
	if limitBytes > 0 {
		return io.ReadAll(io.LimitReader(stream, limitBytes))
	}
	return io.ReadAll(stream)
}

// ValidateVerifiers checks the controller operator's registry of trusted verifier images.
func ValidateVerifiers(images map[string]string) error {
	for name, image := range images {
		if problems := validation.IsDNS1123Label(name); len(problems) != 0 {
			return fmt.Errorf("verifier name: %s", strings.Join(problems, ", "))
		}
		if !immutableImage.MatchString(image) {
			return fmt.Errorf("verifier %q must use an image pinned by a sha256 digest", name)
		}
	}
	return nil
}

func validateVerifySpec(
	step *v1.WorkflowVerifyStep, inputsFrom map[string]v1.WorkflowFieldRef, lease *v1.WorkflowRepositoryLease,
) error {
	hasBranch := step.CandidateBranch != nil
	hasCommit := step.Commit != nil
	if hasBranch != hasCommit {
		return errors.New("candidateBranch and commit must be set together")
	}
	if hasBranch && lease == nil {
		return errors.New("candidate verification requires a repositoryLease")
	}
	if len(validation.IsDNS1123Label(step.Verifier)) != 0 {
		return errors.New("verifier must be a DNS label")
	}
	if step.InfrastructureRetries < 0 || step.InfrastructureRetries > 3 {
		return errors.New("infrastructureRetries must be between zero and three")
	}
	if step.TimeoutSeconds < 0 || step.TimeoutSeconds > 3600 {
		return errors.New("verification timeoutSeconds must be between zero and 3600")
	}
	if len(step.Params) > maxVerifyParams {
		return fmt.Errorf("verify params cannot exceed %d entries", maxVerifyParams)
	}
	seenParamEnv := make(map[string]string, len(step.Params))
	for name, value := range step.Params {
		if !verifyParamName.MatchString(name) {
			return fmt.Errorf("verify param name %q must start with a letter and use letters, digits, or underscores", name)
		}
		if len(value) > maxVerifyParamValueBytes {
			return fmt.Errorf("verify param %q exceeds %d bytes", name, maxVerifyParamValueBytes)
		}
		upper := strings.ToUpper(name)
		if prev, dup := seenParamEnv[upper]; dup {
			return fmt.Errorf("verify params %q and %q collide as environment variable KSLIP_PARAM_%s", prev, name, upper)
		}
		seenParamEnv[upper] = name
		if _, dup := inputsFrom[name]; dup {
			return fmt.Errorf("verify input %q cannot appear in both params and inputsFrom", name)
		}
	}
	seenInputEnv := make(map[string]string, len(inputsFrom))
	for alias := range inputsFrom {
		if alias == "" || len(alias) > 128 {
			return errors.New("input names must contain between 1 and 128 bytes")
		}
		upper := strings.ToUpper(alias)
		if prev, dup := seenInputEnv[upper]; dup {
			return fmt.Errorf("verify inputsFrom %q and %q collide as environment variable KSLIP_INPUT_%s", prev, alias, upper)
		}
		seenInputEnv[upper] = alias
	}
	return nil
}

// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=list
// +kubebuilder:rbac:groups=kslip.dev,resources=verifiers,verbs=get;list;watch

func (s runState) advanceVerification(ctx context.Context, stepSpec v1.WorkflowStep, step *v1.WorkflowStepStatus) (bool, error) {
	spec := stepSpec.Verify
	if step.Verification == nil {
		return s.prepareVerification(ctx, stepSpec, step)
	}
	evidence := step.Verification
	attempt := &evidence.Attempts[len(evidence.Attempts)-1]
	job := &batchv1.Job{}
	key := client.ObjectKey{Namespace: s.run.Namespace, Name: attempt.Job}
	err := s.reader().Get(ctx, key, job)
	switch {
	case apierrors.IsNotFound(err) && attempt.UID == "":
		return s.startVerification(ctx, stepSpec, step, key, attempt)
	case apierrors.IsNotFound(err):
		return s.finishVerification(spec, step, verificationInfrastructureError)
	case err != nil:
		return false, err
	case !metav1.IsControlledBy(job, s.run) || attempt.UID != "" && job.UID != attempt.UID:
		return s.fail(step, "VerificationLost", errors.New("verifier Job identity changed")), nil
	}
	attempt.UID = job.UID
	switch {
	case jobCondition(job, batchv1.JobComplete):
		attempt.Diagnostic = ""
		step.Message = ""
		return s.finishVerification(spec, step, verificationPassed)
	case jobCondition(job, batchv1.JobFailed):
		outcome, diagnostic, err := s.failedVerification(ctx, job)
		if err != nil {
			return false, err
		}
		attempt.Diagnostic = message(diagnostic)
		return s.finishVerification(spec, step, outcome)
	default:
		return s.inspectPendingVerifierJob(ctx, step, job, attempt)
	}
}

type resolvedVerifier struct {
	image          string
	defaultTimeout int32
	params         []v1.VerifierParam
}

func (s runState) resolveVerifier(ctx context.Context, name string) (resolvedVerifier, error) {
	var cr v1.Verifier
	err := s.reader().Get(ctx, client.ObjectKey{Name: name}, &cr)
	switch {
	case err == nil:
		if len(cr.Spec.AllowedNamespaces) > 0 && !slices.Contains(cr.Spec.AllowedNamespaces, s.run.Namespace) {
			return resolvedVerifier{}, fmt.Errorf("%w: verifier %q is not allowed in namespace %q", errVerifierUnavailable, name, s.run.Namespace)
		}
		if !immutableImage.MatchString(cr.Spec.Image) {
			return resolvedVerifier{}, fmt.Errorf("%w: verifier %q image must be pinned by a sha256 digest", errVerifierUnavailable, name)
		}
		return resolvedVerifier{
			image:          cr.Spec.Image,
			defaultTimeout: cr.Spec.DefaultTimeoutSeconds,
			params:         cr.Spec.Params,
		}, nil
	case apierrors.IsNotFound(err), meta.IsNoMatchError(err):
		if image, ok := s.Verifiers[name]; ok {
			return resolvedVerifier{image: image}, nil
		}
		return resolvedVerifier{}, fmt.Errorf("%w: verifier %q is not registered", errVerifierUnavailable, name)
	default:
		return resolvedVerifier{}, err
	}
}

var errVerifierUnavailable = errors.New("verifier unavailable")

func (s runState) prepareVerification(ctx context.Context, stepSpec v1.WorkflowStep, step *v1.WorkflowStepStatus) (bool, error) {
	spec := stepSpec.Verify
	ver, err := s.resolveVerifier(ctx, spec.Verifier)
	if err != nil {
		if errors.Is(err, errVerifierUnavailable) {
			return s.fail(step, "VerifierUnavailable", err), nil
		}
		return false, err
	}
	evidence := &v1.WorkflowVerification{Image: ver.image}
	if spec.CandidateBranch != nil {
		branch, err := resolveString(*spec.CandidateBranch, s.stored.Steps)
		if err != nil || change.ValidateBranch(branch) != nil || branch == s.run.Spec.RepositoryLease.TargetBranch {
			return s.fail(step, "InvalidInputs", errors.New("verifier requires a valid candidate branch distinct from the target")), nil
		}
		commit, err := resolveString(*spec.Commit, s.stored.Steps)
		if err != nil || !change.ValidCommit(commit) {
			return s.fail(step, "InvalidInputs", errors.New("verifier requires a full candidate SHA")), nil
		}
		evidence.BaseCommit = s.run.Status.BaseCommit
		evidence.CandidateBranch = branch
		evidence.CandidateCommit = commit
	}
	if _, _, _, err := resolveVerifyInputs(stepSpec, s.stored.Steps, ver.params); err != nil {
		return s.fail(step, "InvalidInputs", err), nil
	}
	step.Verification = evidence
	s.planVerificationAttempt(step)
	return true, nil
}

func resolveVerifyInputs(
	stepSpec v1.WorkflowStep, statuses []v1.WorkflowStepStatus, declared []v1.VerifierParam,
) (map[string]string, map[string]any, []byte, error) {
	resolved, err := resolveInputs(stepSpec, statuses)
	if err != nil {
		return nil, nil, nil, err
	}
	effectiveParams := make(map[string]string, len(stepSpec.Verify.Params)+len(declared))
	for _, p := range declared {
		if p.Default == "" {
			continue
		}
		if _, fromInputs := resolved[p.Name]; fromInputs {
			continue
		}
		effectiveParams[p.Name] = p.Default
	}
	maps.Copy(effectiveParams, stepSpec.Verify.Params)

	merged := make(map[string]any, len(effectiveParams)+len(resolved))
	for k, v := range effectiveParams {
		merged[k] = v
	}
	maps.Copy(merged, resolved)

	for _, p := range declared {
		if !p.Required {
			continue
		}
		if _, ok := merged[p.Name]; !ok {
			return nil, nil, nil, fmt.Errorf("verifier %q requires param %q", stepSpec.Verify.Verifier, p.Name)
		}
	}
	if len(merged) == 0 {
		return effectiveParams, nil, nil, nil
	}
	encoded, err := json.Marshal(merged)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(encoded) > maxVerifyInputBytes {
		return nil, nil, nil, fmt.Errorf("verifier inputs exceed %d bytes", maxVerifyInputBytes)
	}
	return effectiveParams, merged, encoded, nil
}

func (s runState) planVerificationAttempt(step *v1.WorkflowStepStatus) {
	evidence := step.Verification
	ordinal := len(evidence.Attempts) + 1
	// Job names must fit the DNS label used for the Job's Pod selector.
	key := s.childKey("verify", fmt.Sprintf("%d-%d", s.stepIndex(step.Name), ordinal))
	evidence.Attempts = append(evidence.Attempts, v1.WorkflowVerificationAttempt{
		Job:       key.Name,
		StartedAt: new(metav1.NewTime(time.Now())),
	})
	step.Phase = v1.WorkflowStepRunning
	step.Reason = "Verifying"
	step.Message = ""
}

func (s runState) stepIndex(name string) int {
	return slices.IndexFunc(s.run.Spec.Steps, func(step v1.WorkflowStep) bool { return step.Name == name })
}

func (s runState) startVerification(
	ctx context.Context, stepSpec v1.WorkflowStep, step *v1.WorkflowStepStatus,
	key client.ObjectKey, attempt *v1.WorkflowVerificationAttempt,
) (bool, error) {
	if err := s.checkActive(ctx); err != nil {
		return false, err
	}
	deadline := time.Until(s.run.Status.Deadline.Time)
	if deadline < time.Second {
		return false, errRunStopping
	}
	ver, verErr := s.resolveVerifier(ctx, stepSpec.Verify.Verifier)
	timeout := stepSpec.Verify.TimeoutSeconds
	if timeout == 0 {
		if verErr == nil && ver.defaultTimeout > 0 {
			timeout = ver.defaultTimeout
		} else {
			timeout = 600
		}
	}
	params, inputs, encodedInputs, err := resolveVerifyInputs(stepSpec, s.stored.Steps, ver.params)
	if err != nil {
		return s.fail(step, "InvalidInputs", err), nil
	}
	job := s.verifierJob(stepSpec, step.Verification, key, min(int64(deadline/time.Second), int64(timeout)), params, inputs, encodedInputs)
	err = s.Create(ctx, job)
	switch {
	case apierrors.IsAlreadyExists(err):
		return true, nil
	case apierrors.IsInvalid(err), apierrors.IsForbidden(err):
		detail := "the API server refused the verifier Job"
		if reason := sanitizeInline(err.Error()); reason != "" {
			detail += ": " + reason
		}
		return s.fail(step, "VerifierUnavailable", errors.New(detail)), nil
	case err != nil:
		return false, err
	default:
		attempt.UID = job.UID
		return true, nil
	}
}

func escapeJobEnv(value string) string {
	return strings.ReplaceAll(value, "$", "$$")
}

func scalarEnvValue(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case json.Number:
		return v.String(), true
	default:
		return "", false
	}
}

func (s runState) verifierJob(
	stepSpec v1.WorkflowStep, evidence *v1.WorkflowVerification, key client.ObjectKey,
	seconds int64, params map[string]string, inputs map[string]any, encodedInputs []byte,
) *batchv1.Job {
	env := []corev1.EnvVar{
		{Name: "KSLIP_RUN_NAME", Value: escapeJobEnv(s.run.Name)},
		{Name: "KSLIP_RUN_UID", Value: string(s.run.UID)},
		{Name: "KSLIP_STEP_NAME", Value: escapeJobEnv(stepSpec.Name)},
	}
	if evidence.CandidateCommit != "" {
		lease := s.run.Spec.RepositoryLease
		env = append(env,
			corev1.EnvVar{Name: "KSLIP_REPOSITORY", Value: escapeJobEnv(lease.Repository)},
			corev1.EnvVar{Name: "KSLIP_TARGET_BRANCH", Value: escapeJobEnv(lease.TargetBranch)},
			corev1.EnvVar{Name: "KSLIP_BASE_COMMIT", Value: evidence.BaseCommit},
			corev1.EnvVar{Name: "KSLIP_CANDIDATE_BRANCH", Value: escapeJobEnv(evidence.CandidateBranch)},
			corev1.EnvVar{Name: "KSLIP_CANDIDATE_COMMIT", Value: evidence.CandidateCommit},
		)
	}
	if len(encodedInputs) > 0 {
		env = append(env, corev1.EnvVar{Name: "KSLIP_INPUTS", Value: escapeJobEnv(string(encodedInputs))})
	}
	if len(params) > 0 {
		keys := slices.Sorted(maps.Keys(params))
		for _, k := range keys {
			env = append(env, corev1.EnvVar{
				Name:  "KSLIP_PARAM_" + strings.ToUpper(k),
				Value: escapeJobEnv(params[k]),
			})
		}
	}
	if len(stepSpec.InputsFrom) > 0 {
		keys := slices.Sorted(maps.Keys(stepSpec.InputsFrom))
		for _, k := range keys {
			if !verifyParamName.MatchString(k) {
				continue
			}
			if str, ok := scalarEnvValue(inputs[k]); ok {
				env = append(env, corev1.EnvVar{
					Name:  "KSLIP_INPUT_" + strings.ToUpper(k),
					Value: escapeJobEnv(str),
				})
			}
		}
	}
	container := corev1.Container{
		Name: verifierContainer, Image: evidence.Image,
		Env: env,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
			Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		},
	}
	ttl := s.VerifierPods.jobTTLSeconds()
	job := &batchv1.Job{
		Namespace: key.Namespace, Name: key.Name, OwnerReferences: []metav1.OwnerReference{s.owner()},
		Spec: batchv1.JobSpec{
			BackoffLimit: new(int32(0)), ActiveDeadlineSeconds: &seconds,
			TTLSecondsAfterFinished: new(ttl),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: new(false),
				SecurityContext: &corev1.PodSecurityContext{
					RunAsNonRoot: new(true), RunAsUser: new(int64(65532)), RunAsGroup: new(int64(65532)),
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
				},
				Containers: []corev1.Container{container},
			}},
		},
	}
	s.VerifierPods.configure(&job.Spec.Template, evidence.CandidateCommit != "")
	return job
}

func jobCondition(job *batchv1.Job, condition batchv1.JobConditionType) bool {
	_, ok := findJobCondition(job, condition)
	return ok
}

func findJobCondition(job *batchv1.Job, condition batchv1.JobConditionType) (batchv1.JobCondition, bool) {
	for _, actual := range job.Status.Conditions {
		if actual.Type == condition && actual.Status == corev1.ConditionTrue {
			return actual, true
		}
	}
	return batchv1.JobCondition{}, false
}

func jobHasFailedReason(job *batchv1.Job, reason string) bool {
	cond, ok := findJobCondition(job, batchv1.JobFailed)
	return ok && cond.Reason == reason
}

func formatJobConditionDiagnostic(cond batchv1.JobCondition) string {
	reason := sanitizeInline(cond.Reason)
	detail := sanitizeInline(cond.Message)
	switch {
	case reason != "" && detail != "":
		return reason + ": " + detail
	case detail != "":
		return detail
	default:
		return reason
	}
}

func jobFailedConditionDiagnostic(job *batchv1.Job) string {
	cond, ok := findJobCondition(job, batchv1.JobFailed)
	if !ok {
		return ""
	}
	return formatJobConditionDiagnostic(cond)
}

type failedCreateKind int

const (
	failedCreateTransient failedCreateKind = iota
	failedCreateQuota
	failedCreatePermanent
)

func classifyFailedCreate(evMsg string) failedCreateKind {
	lower := strings.ToLower(evMsg)
	switch {
	case strings.Contains(lower, "exceeded quota"):
		return failedCreateQuota
	case strings.Contains(lower, "is forbidden:"),
		strings.Contains(lower, "violates podsecurity"),
		strings.Contains(lower, "runtimeclass"),
		strings.Contains(lower, "admission webhook"),
		strings.Contains(lower, "is invalid:"):
		return failedCreatePermanent
	default:
		return failedCreateTransient
	}
}

func attemptStartTime(attempt *v1.WorkflowVerificationAttempt, job *batchv1.Job) time.Time {
	if attempt.StartedAt != nil && !attempt.StartedAt.IsZero() {
		return attempt.StartedAt.Time
	}
	return job.CreationTimestamp.Time
}

func eventTimestamp(ev *corev1.Event) time.Time {
	switch {
	case !ev.EventTime.IsZero():
		return ev.EventTime.Time
	case !ev.LastTimestamp.IsZero():
		return ev.LastTimestamp.Time
	case !ev.FirstTimestamp.IsZero():
		return ev.FirstTimestamp.Time
	default:
		return ev.CreationTimestamp.Time
	}
}

func (s runState) jobFailedCreateEvent(ctx context.Context, job *batchv1.Job) (string, bool) {
	list := &corev1.EventList{}
	err := s.reader().List(ctx, list,
		client.InNamespace(job.Namespace),
		client.MatchingFields{
			"involvedObject.kind": "Job",
			"involvedObject.name": job.Name,
		},
	)
	if err != nil {
		return "", false
	}
	var best *corev1.Event
	var bestTime time.Time
	for i := range list.Items {
		ev := &list.Items[i]
		if ev.Reason != eventReasonFailedCreate || ev.InvolvedObject.Kind != "Job" || ev.InvolvedObject.Name != job.Name {
			continue
		}
		if ev.InvolvedObject.UID != "" && job.UID != "" && ev.InvolvedObject.UID != job.UID {
			continue
		}
		if strings.TrimSpace(ev.Message) == "" {
			continue
		}
		ts := eventTimestamp(ev)
		if best == nil || ts.After(bestTime) ||
			(ts.Equal(bestTime) && (ev.Count > best.Count || (ev.Count == best.Count && ev.Name > best.Name))) {
			best = ev
			bestTime = ts
		}
	}
	if best == nil {
		return "", false
	}
	return best.Message, true
}

func (s runState) inspectPendingVerifierJob(
	ctx context.Context, step *v1.WorkflowStepStatus, job *batchv1.Job, attempt *v1.WorkflowVerificationAttempt,
) (bool, error) {
	if cond, ok := findJobCondition(job, batchv1.JobSuspended); ok {
		detail := formatJobConditionDiagnostic(cond)
		if detail == "" {
			detail = fmt.Sprintf("verifier Job %s is suspended", job.Name)
		}
		waitingMsg := message(detail)
		changed := step.Message != waitingMsg || attempt.Diagnostic != waitingMsg
		attempt.Diagnostic = waitingMsg
		step.Message = waitingMsg
		return changed, nil
	}
	if job.Status.Active > 0 || job.Status.Succeeded > 0 || job.Status.Failed > 0 {
		if step.Message != "" || attempt.Diagnostic != "" {
			step.Message = ""
			attempt.Diagnostic = ""
			return true, nil
		}
		return false, nil
	}
	evMsg, ok := s.jobFailedCreateEvent(ctx, job)
	if !ok {
		return false, nil
	}
	diag := message(eventReasonFailedCreate + ": " + sanitizeInline(evMsg))
	kind := classifyFailedCreate(evMsg)
	started := attemptStartTime(attempt, job)
	if kind == failedCreatePermanent ||
		(kind == failedCreateQuota && !started.IsZero() && time.Since(started) >= verifierQuotaGracePeriod) {
		return s.failFastVerifierJob(ctx, step, job, attempt, diag), nil
	}
	waitingMsg := message("waiting for verifier Pod: " + diag)
	changed := attempt.Diagnostic != diag || step.Message != waitingMsg
	attempt.Diagnostic = diag
	step.Message = waitingMsg
	return changed, nil
}

func (s runState) failFastVerifierJob(
	ctx context.Context, step *v1.WorkflowStepStatus, job *batchv1.Job,
	attempt *v1.WorkflowVerificationAttempt, diag string,
) bool {
	attempt.Diagnostic = diag
	attempt.Outcome = verificationInfrastructureError
	attempt.FinishedAt = new(metav1.NewTime(time.Now()))
	// Best-effort immediate deletion; stopVerification confirms cleanup before the run settles.
	_ = s.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground), client.Preconditions{UID: &job.UID})
	detail := fmt.Sprintf("verifier Job %s failed to create a Pod: %s", attempt.Job, diag)
	return s.fail(step, "VerificationInfrastructureError", errors.New(detail))
}

func (s runState) failedVerification(ctx context.Context, job *batchv1.Job) (string, string, error) {
	pods := &corev1.PodList{}
	err := s.reader().List(ctx, pods, client.InNamespace(job.Namespace),
		client.MatchingLabels{batchv1.ControllerUidLabel: string(job.UID)})
	if err != nil {
		return "", "", err
	}
	controlled := make([]corev1.Pod, 0, len(pods.Items))
	for _, pod := range pods.Items {
		if metav1.IsControlledBy(&pod, job) {
			controlled = append(controlled, pod)
		}
	}
	slices.SortFunc(controlled, func(a, b corev1.Pod) int {
		if c := b.CreationTimestamp.Compare(a.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(b.Name, a.Name)
	})
	deadlineExceeded := jobHasFailedReason(job, batchv1.JobReasonDeadlineExceeded)
	if outcome, diag, found := s.diagnoseTerminatedVerifierPods(ctx, controlled, deadlineExceeded); found {
		return outcome, diag, nil
	}
	for i := range controlled {
		if diag := podWaitingOrScheduleDiagnostic(&controlled[i]); diag != "" {
			return verificationInfrastructureError, prependDeadlineIfNeeded(deadlineExceeded, diag), nil
		}
	}
	if deadlineExceeded {
		for i := range controlled {
			pod := &controlled[i]
			if diag := s.readVerifierContainerLogs(ctx, pod.Namespace, pod.Name, verifierContainer); diag != "" {
				return verificationInfrastructureError, prependDeadlineIfNeeded(true, diag), nil
			}
		}
	}
	if evMsg, ok := s.jobFailedCreateEvent(ctx, job); ok {
		return verificationInfrastructureError, eventReasonFailedCreate + ": " + sanitizeInline(evMsg), nil
	}
	return verificationInfrastructureError, jobFailedConditionDiagnostic(job), nil
}

func (s runState) diagnoseTerminatedVerifierPods(
	ctx context.Context, pods []corev1.Pod, deadlineExceeded bool,
) (string, string, bool) {
	for i := range pods {
		pod := &pods[i]
		for _, container := range pod.Status.ContainerStatuses {
			ended := container.State.Terminated
			if container.Name != verifierContainer || ended == nil {
				continue
			}
			diag := sanitizeInline(ended.Message)
			if diag == "" {
				diag = s.readVerifierContainerLogs(ctx, pod.Namespace, pod.Name, verifierContainer)
			}
			if !deadlineExceeded && ended.ExitCode == 1 {
				return verificationRejected, diag, true
			}
			if diag == "" {
				diag = formatTerminatedContainer("verifier container", verifierContainer, ended)
			}
			return verificationInfrastructureError, prependDeadlineIfNeeded(deadlineExceeded, diag), true
		}
	}
	for i := range pods {
		pod := &pods[i]
		for _, initStatus := range pod.Status.InitContainerStatuses {
			ended := initStatus.State.Terminated
			if ended == nil || ended.ExitCode == 0 {
				continue
			}
			diag := sanitizeInline(ended.Message)
			if diag == "" {
				diag = s.readVerifierContainerLogs(ctx, pod.Namespace, pod.Name, initStatus.Name)
			}
			if diag == "" {
				diag = formatTerminatedContainer("init container", initStatus.Name, ended)
			}
			return verificationInfrastructureError, prependDeadlineIfNeeded(deadlineExceeded, diag), true
		}
	}
	return "", "", false
}

func formatTerminatedContainer(kind, name string, ended *corev1.ContainerStateTerminated) string {
	reason := sanitizeInline(ended.Reason)
	if reason != "" {
		return fmt.Sprintf("%s %q exited with code %d (%s)", kind, name, ended.ExitCode, reason)
	}
	return fmt.Sprintf("%s %q exited with code %d", kind, name, ended.ExitCode)
}

func prependDeadlineIfNeeded(deadlineExceeded bool, diag string) string {
	if !deadlineExceeded {
		return diag
	}
	if diag == "" {
		return batchv1.JobReasonDeadlineExceeded
	}
	if strings.HasPrefix(diag, batchv1.JobReasonDeadlineExceeded) {
		return diag
	}
	return batchv1.JobReasonDeadlineExceeded + ": " + diag
}

func podWaitingOrScheduleDiagnostic(pod *corev1.Pod) string {
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for _, cs := range statuses {
			waiting := cs.State.Waiting
			if waiting == nil || waiting.Reason == "" ||
				waiting.Reason == "ContainerCreating" || waiting.Reason == "PodInitializing" {
				continue
			}
			detail := sanitizeInline(waiting.Message)
			if detail != "" {
				return fmt.Sprintf("%s: %s", waiting.Reason, detail)
			}
			return waiting.Reason
		}
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse {
			reason := sanitizeInline(cond.Reason)
			detail := sanitizeInline(cond.Message)
			switch {
			case reason != "" && detail != "":
				return reason + ": " + detail
			case detail != "":
				return detail
			case reason != "":
				return reason
			}
		}
	}
	reason := sanitizeInline(pod.Status.Reason)
	detail := sanitizeInline(pod.Status.Message)
	switch {
	case reason != "" && detail != "":
		return reason + ": " + detail
	case detail != "":
		return detail
	default:
		return reason
	}
}

func (s runState) readVerifierContainerLogs(ctx context.Context, namespace, podName, container string) string {
	if s.PodLogs == nil || podName == "" || container == "" {
		return ""
	}
	logCtx, cancel := context.WithTimeout(ctx, verifierLogFetchTimeout)
	defer cancel()
	raw, err := s.PodLogs.ReadPodLogs(logCtx, namespace, podName, container, verifierLogTailLines, verifierLogReadLimit)
	if err != nil || len(raw) == 0 {
		return ""
	}
	return formatVerifierLogDiagnostic(raw)
}

type verifyReportPayload struct {
	OK       *bool             `json:"ok"`
	Profile  string            `json:"profile"`
	Mode     string            `json:"mode"`
	Checks   []string          `json:"checks"`
	Failures []json.RawMessage `json:"failures"`
	Summary  string            `json:"summary"`
	Message  string            `json:"message"`
	Error    string            `json:"error"`
}

func formatVerifierLogDiagnostic(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	window := tailUTF8(strings.ToValidUTF8(string(raw), ""), verifierLogReportWindow)
	cleaned := sanitizeMultiline(window)
	if diag, ok := extractVerifyReportDiagnostic(cleaned); ok {
		return diag
	}
	return formatRawLogTail(cleaned)
}

func extractVerifyReportDiagnostic(text string) (string, bool) {
	opens := make([]int, 0, 16)
	for i := range len(text) {
		if text[i] == '{' {
			opens = append(opens, i)
		}
	}
	checked := 0
	for i := len(opens) - 1; i >= 0 && checked < maxVerifyJSONCandidates; i-- {
		checked++
		var report verifyReportPayload
		dec := json.NewDecoder(strings.NewReader(text[opens[i]:]))
		if err := dec.Decode(&report); err != nil {
			continue
		}
		if diag, ok := formatVerifyReport(report); ok {
			return diag, true
		}
	}
	return "", false
}

func formatVerifyReport(report verifyReportPayload) (string, bool) {
	if report.OK != nil && *report.OK {
		return "", false
	}
	failures := make([]string, 0, len(report.Failures))
	for _, raw := range report.Failures {
		if item := parseVerifyFailureItem(raw); item != "" {
			failures = append(failures, item)
		}
	}
	if len(failures) == 0 && (report.OK == nil || *report.OK) {
		return "", false
	}
	profile := sanitizeInline(report.Profile)
	mode := sanitizeInline(report.Mode)
	var prefix string
	switch {
	case profile != "" && mode != "":
		prefix = fmt.Sprintf("profile=%s (%s)", profile, mode)
	case profile != "":
		prefix = "profile=" + profile
	case mode != "":
		prefix = "mode=" + mode
	}
	body := strings.Join(failures, "; ")
	if body == "" {
		body = sanitizeInline(firstNonEmpty(report.Summary, report.Message, report.Error))
	}
	if body == "" {
		body = "verification failed"
	}
	if prefix != "" {
		return prefix + ": " + body, true
	}
	return body, true
}

func parseVerifyFailureItem(raw json.RawMessage) string {
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return sanitizeInline(text)
	}
	var obj struct {
		Check   string `json:"check"`
		Name    string `json:"name"`
		Message string `json:"message"`
		Error   string `json:"error"`
		Reason  string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil {
		label := sanitizeInline(firstNonEmpty(obj.Check, obj.Name))
		detail := sanitizeInline(firstNonEmpty(obj.Message, obj.Error, obj.Reason))
		switch {
		case label != "" && detail != "":
			return label + ": " + detail
		case detail != "":
			return detail
		case label != "":
			return label
		}
	}
	return sanitizeInline(string(raw))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func formatRawLogTail(cleaned string) string {
	tail := tailUTF8(cleaned, verifierLogTailWindow)
	lines := strings.Split(tail, "\n")
	nonEmpty := make([]string, 0, len(lines))
	for _, line := range lines {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			nonEmpty = append(nonEmpty, trimmed)
		}
	}
	if len(nonEmpty) == 0 {
		return ""
	}
	joined := strings.Join(nonEmpty, " | ")
	if len(joined) > verifierLogDiagnosticBytes {
		return "…" + tailUTF8(joined, verifierLogDiagnosticBytes-len("…"))
	}
	return joined
}

func sanitizeMultiline(s string) string {
	s = strings.ToValidUTF8(s, "")
	s = ansiEscapePattern.ReplaceAllString(s, "")
	s = authHeaderPattern.ReplaceAllString(s, "${1}[REDACTED]")
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r == '\n':
			b.WriteByte('\n')
		case r == '\t':
			b.WriteByte(' ')
		case r < 0x20 || r == 0x7f:
			continue
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func sanitizeInline(s string) string {
	if s == "" {
		return ""
	}
	cleaned := sanitizeMultiline(s)
	return strings.Join(strings.Fields(cleaned), " ")
}

func tailUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return ""
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

func (s runState) finishVerification(spec *v1.WorkflowVerifyStep, step *v1.WorkflowStepStatus, outcome string) (bool, error) {
	attempts := step.Verification.Attempts
	last := &attempts[len(attempts)-1]
	last.Outcome = outcome
	last.FinishedAt = new(metav1.NewTime(time.Now()))
	switch outcome {
	case verificationPassed:
		step.Phase = v1.WorkflowStepSucceeded
		step.Reason = "Verified"
		return true, nil
	case verificationRejected:
		attempt := attempts[len(attempts)-1]
		detail := fmt.Sprintf("verifier Job %s rejected the inputs", attempt.Job)
		if step.Verification.CandidateCommit != "" {
			detail = fmt.Sprintf("verifier Job %s rejected the candidate", attempt.Job)
		}
		if attempt.Diagnostic != "" {
			detail += ": " + attempt.Diagnostic
		}
		return s.fail(step, "VerificationRejected", errors.New(detail)), nil
	default:
		if len(attempts) <= int(spec.InfrastructureRetries) {
			s.planVerificationAttempt(step)
			return true, nil
		}
		detail := "verifier Job did not produce a verdict"
		if last.Diagnostic != "" {
			detail += ": " + last.Diagnostic
		}
		return s.fail(step, "VerificationInfrastructureError", errors.New(detail)), nil
	}
}

func (s runState) verified(name string, inputs *landInputs) bool {
	i := s.stepIndex(name)
	if i < 0 || s.stored.Steps[i].Phase != v1.WorkflowStepSucceeded {
		return false
	}
	evidence := s.stored.Steps[i].Verification
	return evidence != nil &&
		evidence.BaseCommit == s.run.Status.BaseCommit &&
		evidence.CandidateBranch == inputs.candidateBranch && evidence.CandidateCommit == inputs.commit &&
		len(evidence.Attempts) > 0 && evidence.Attempts[len(evidence.Attempts)-1].Outcome == verificationPassed
}

func (s runState) stopVerification(ctx context.Context, step *v1.WorkflowStepStatus) (bool, error) {
	if step.Verification == nil || len(step.Verification.Attempts) == 0 {
		return false, nil
	}
	attempts := step.Verification.Attempts
	var waiting bool
	for i := range attempts {
		attempt := &attempts[i]
		if attempt.Outcome != "" && attempt.Outcome != verificationInfrastructureError {
			continue
		}
		key := client.ObjectKey{Namespace: s.run.Namespace, Name: attempt.Job}
		job := &batchv1.Job{}
		err := s.reader().Get(ctx, key, job)
		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return false, err
		case !metav1.IsControlledBy(job, s.run) || attempt.UID != "" && job.UID != attempt.UID:
			continue
		case jobCondition(job, batchv1.JobComplete) || jobCondition(job, batchv1.JobFailed):
			continue
		default:
			if step.Phase != v1.WorkflowStepFailed {
				step.Message = "waiting for verifier Job to stop"
			}
			err := s.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground), client.Preconditions{UID: &job.UID})
			if client.IgnoreNotFound(err) != nil {
				return false, err
			}
			waiting = true
		}
	}
	return waiting, nil
}
