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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	kubejson "sigs.k8s.io/json"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/change"
)

const (
	defaultTimeout = 45 * time.Minute
	maxTimeout     = 2 * time.Hour
	maxSteps       = 32
	maxSpecBytes   = 256 << 10
	maxResultBytes = 16 << 10
	maxGateLength  = 4096
	maxGateCost    = 100_000
	inputsFieldKey = "inputs"
)

var errGateRejected = errors.New("successWhen returned false")

type runSpec struct {
	timeout   time.Duration
	steps     map[string]int
	contracts map[string]stepContract
}

type stepContract struct {
	needsObject bool
	schema      *jsonschema.Schema
	gate        cel.Program
}

func validateSpec(spec v1.WorkflowRunSpec, snapshots map[string]string) (*runSpec, error) {
	encoded, err := json.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("encode workflow specification: %w", err)
	}
	var resolved []byte
	if len(snapshots) != 0 {
		resolved, err = json.Marshal(snapshots)
		if err != nil {
			return nil, fmt.Errorf("encode resolved schemas: %w", err)
		}
	}
	if len(encoded)+len(resolved) > maxSpecBytes {
		return nil, fmt.Errorf("workflow specification and resolved schemas exceed %d bytes", maxSpecBytes)
	}
	if problems := validation.IsDNS1123Subdomain(spec.AgentSet); len(problems) != 0 {
		return nil, fmt.Errorf("agentSet: %s", strings.Join(problems, ", "))
	}
	timeout, err := parseTimeout(spec.Timeout)
	if err != nil {
		return nil, err
	}
	if len(spec.Steps) == 0 || len(spec.Steps) > maxSteps {
		return nil, fmt.Errorf("workflow needs between 1 and %d steps", maxSteps)
	}
	if spec.RepositoryLease != nil && spec.Lease != nil {
		return nil, errors.New("set at most one of repositoryLease and lease")
	}
	if err := validateRepositoryLease(spec.RepositoryLease); err != nil {
		return nil, err
	}
	if err := validateScopeLease(spec.Lease); err != nil {
		return nil, err
	}
	graph := &runSpec{timeout: timeout, steps: make(map[string]int, len(spec.Steps)), contracts: make(map[string]stepContract)}
	for index, step := range spec.Steps {
		if problems := validation.IsDNS1123Label(step.Name); len(problems) != 0 {
			return nil, fmt.Errorf("step name %q: %s", step.Name, strings.Join(problems, ", "))
		}
		if _, exists := graph.steps[step.Name]; exists {
			return nil, fmt.Errorf("duplicate step %q", step.Name)
		}
		graph.steps[step.Name] = index
	}
	if err := graph.validateSteps(spec.Steps, snapshots, spec.RepositoryLease); err != nil {
		return nil, err
	}
	return graph, nil
}

func parseTimeout(value string) (time.Duration, error) {
	if value == "" {
		return defaultTimeout, nil
	}
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 || timeout > maxTimeout {
		return 0, fmt.Errorf("timeout must be a positive Go duration of at most %s", maxTimeout)
	}
	return timeout, nil
}

func (graph *runSpec) validateSteps(
	steps []v1.WorkflowStep, snapshots map[string]string, lease *v1.WorkflowRepositoryLease,
) error {
	ancestors := make(map[string]map[string]struct{}, len(steps))
	for _, step := range steps {
		if err := graph.collectAncestors(steps, step.Name, ancestors); err != nil {
			return err
		}
		contract, err := validateStep(step, snapshots, lease)
		if err != nil {
			return fmt.Errorf("step %q: %w", step.Name, err)
		}
		graph.contracts[step.Name] = contract
	}
	for _, step := range steps {
		if land := step.Land; land != nil && land.Verification != "" {
			if _, ok := ancestors[step.Name][land.Verification]; !ok {
				return fmt.Errorf("step %q: verification must name a verify dependency", step.Name)
			}
			verifyStep := steps[graph.steps[land.Verification]].Verify
			if verifyStep == nil || verifyStep.CandidateBranch == nil || verifyStep.Commit == nil {
				return fmt.Errorf("step %q: verification must name a candidate verify dependency", step.Name)
			}
		}
		for _, reference := range fieldReferences(step) {
			if _, ok := ancestors[step.Name][reference.Step]; !ok {
				return fmt.Errorf("step %q references %q outside its dependencies", step.Name, reference.Step)
			}
			if reference.Field == "" || len(reference.Field) > 128 {
				return fmt.Errorf("step %q has an invalid output field for %q", step.Name, reference.Step)
			}
			if steps[graph.steps[reference.Step]].Agent == nil {
				return fmt.Errorf("step %q references output from non-agent step %q", step.Name, reference.Step)
			}
			contract := graph.contracts[reference.Step]
			contract.needsObject = true
			graph.contracts[reference.Step] = contract
		}
	}
	return nil
}

func (graph *runSpec) collectAncestors(steps []v1.WorkflowStep, name string, ancestors map[string]map[string]struct{}) error {
	known, visited := ancestors[name]
	if visited {
		if known == nil {
			return fmt.Errorf("dependency cycle reaches step %q", name)
		}
		return nil
	}
	index, found := graph.steps[name]
	if !found {
		return fmt.Errorf("unknown dependency %q", name)
	}
	ancestors[name] = nil
	dependencies := make(map[string]struct{})
	direct := make(map[string]struct{})
	for _, dependency := range steps[index].DependsOn {
		if _, duplicate := direct[dependency]; duplicate {
			return fmt.Errorf("step %q has duplicate dependency %q", name, dependency)
		}
		direct[dependency] = struct{}{}
		if err := graph.collectAncestors(steps, dependency, ancestors); err != nil {
			return fmt.Errorf("step %q: %w", name, err)
		}
		dependencies[dependency] = struct{}{}
		for ancestor := range ancestors[dependency] {
			dependencies[ancestor] = struct{}{}
		}
	}
	ancestors[name] = dependencies
	return nil
}

func fieldReferences(step v1.WorkflowStep) []v1.WorkflowFieldRef {
	refs := make([]v1.WorkflowFieldRef, 0, len(step.InputsFrom)+4)
	for _, ref := range step.InputsFrom {
		refs = append(refs, ref)
	}
	if step.Verify != nil {
		if step.Verify.CandidateBranch != nil {
			refs = append(refs, *step.Verify.CandidateBranch)
		}
		if step.Verify.Commit != nil {
			refs = append(refs, *step.Verify.Commit)
		}
	}
	if land := step.Land; land != nil {
		refs = append(refs, land.CandidateBranch, land.Commit)
		for _, ref := range []*v1.WorkflowFieldRef{land.ReadsFrom, land.WritesFrom} {
			if ref != nil {
				refs = append(refs, *ref)
			}
		}
	}
	return refs
}

func validateStep(step v1.WorkflowStep, snapshots map[string]string, lease *v1.WorkflowRepositoryLease) (stepContract, error) {
	kinds := 0
	for _, present := range []bool{step.Agent != nil, step.Land != nil, step.Verify != nil} {
		if present {
			kinds++
		}
	}
	if kinds != 1 {
		return stepContract{}, errors.New("exactly one of agent, verify or land is required")
	}
	if step.Agent == nil {
		if step.Output != nil || step.SuccessWhen != "" {
			return stepContract{}, errors.New("output and successWhen apply to agent steps")
		}
		if step.Verify != nil {
			return stepContract{}, validateVerifySpec(step.Verify, step.InputsFrom, lease)
		}
		if len(step.InputsFrom) != 0 {
			return stepContract{}, errors.New("inputsFrom applies to agent and verify steps")
		}
		land, err := landingWithLease(step.Land, lease)
		if err != nil {
			return stepContract{}, err
		}
		return stepContract{}, validateLandSpec(land)
	}
	if problems := validation.IsDNS1123Label(step.Agent.Group); len(problems) != 0 {
		return stepContract{}, fmt.Errorf("group: %s", strings.Join(problems, ", "))
	}
	if strings.TrimSpace(step.Agent.Instructions) == "" {
		return stepContract{}, errors.New("agent instructions are empty")
	}
	for alias := range step.InputsFrom {
		if alias == "" || len(alias) > 128 {
			return stepContract{}, errors.New("input names must contain between 1 and 128 bytes")
		}
	}
	return compileContract(step.Output, step.SuccessWhen, snapshots)
}

func compileContract(output *v1.WorkflowStepOutput, successWhen string, snapshots map[string]string) (stepContract, error) {
	var contract stepContract
	if output != nil {
		schema, err := compileOutputSchema(output, snapshots)
		if err != nil {
			return stepContract{}, err
		}
		contract.schema = schema
	}
	if successWhen != "" {
		gate, err := compileGate(successWhen)
		if err != nil {
			return stepContract{}, fmt.Errorf("successWhen: %w", err)
		}
		contract.gate = gate
	}
	contract.needsObject = contract.schema != nil || contract.gate != nil
	return contract, nil
}

func compileOutputSchema(output *v1.WorkflowStepOutput, snapshots map[string]string) (*jsonschema.Schema, error) {
	switch {
	case output.Schema != nil && output.SchemaFrom == nil:
		schema, err := compileSchema(output.Schema.Raw)
		if err != nil {
			return nil, fmt.Errorf("output.schema: %w", err)
		}
		return schema, nil
	case output.SchemaFrom != nil && output.Schema == nil:
		name, err := schemaReferenceKey(output.SchemaFrom)
		if err != nil {
			return nil, err
		}
		raw, ok := snapshots[name]
		if !ok {
			return nil, fmt.Errorf("output.schemaFrom %q has no resolved schema", name)
		}
		schema, err := compileSchema([]byte(raw))
		if err != nil {
			return nil, fmt.Errorf("output.schemaFrom %q: %w", name, err)
		}
		return schema, nil
	default:
		return nil, errors.New("output requires exactly one of schema and schemaFrom")
	}
}

func compileSchema(raw []byte) (*jsonschema.Schema, error) {
	_, err := decodeObject(raw)
	if err != nil {
		return nil, err
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft7)
	compiler.UseLoader(offlineSchemaLoader{})
	const resource = "urn:kslip:workflow-output"
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, err
	}
	schema, err := compiler.Compile(resource)
	if err != nil {
		return nil, err
	}
	if schema.DraftVersion != 7 {
		return nil, errors.New("schema must use JSON Schema Draft-07")
	}
	return schema, nil
}

type offlineSchemaLoader struct{}

func (offlineSchemaLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("external schema resource %q is unavailable", url)
}

func compileGate(expression string) (cel.Program, error) {
	object := cel.MapType(cel.StringType, cel.DynType)
	env, err := cel.NewEnv(
		cel.Variable("inputs", object), cel.Variable("output", object),
		cel.CrossTypeNumericComparisons(true),
		cel.ParserExpressionSizeLimit(maxGateLength),
	)
	if err != nil {
		return nil, err
	}
	ast, issues := env.Compile(expression)
	if issues.Err() != nil {
		return nil, issues.Err()
	}
	if resultType := ast.OutputType(); !resultType.IsExactType(cel.BoolType) && !resultType.IsExactType(cel.DynType) {
		return nil, errors.New("expression must evaluate to a boolean")
	}
	return env.Program(ast, cel.CostLimit(maxGateCost))
}

func (contract stepContract) evaluate(inputs map[string]any, result *apiextensionsv1.JSON) error {
	if contract.schema == nil && contract.gate == nil {
		return nil
	}
	if result == nil {
		return errors.New("agent result must be a JSON object")
	}
	if contract.schema != nil {
		// Keep the exact JSON number representation for schema comparisons.
		output, err := jsonschema.UnmarshalJSON(bytes.NewReader(result.Raw))
		if err != nil {
			return err
		}
		if err := contract.schema.Validate(output); err != nil {
			return fmt.Errorf("output does not match its schema: %w", err)
		}
	}
	if contract.gate == nil {
		return nil
	}
	output, err := decodeObject(result.Raw)
	if err != nil {
		return err
	}
	value, _, err := contract.gate.Eval(map[string]any{inputsFieldKey: inputs, "output": output})
	if err != nil {
		return fmt.Errorf("evaluate successWhen: %w", err)
	}
	switch value {
	case types.True:
		return nil
	case types.False:
		return errGateRejected
	default:
		return errors.New("successWhen did not return a boolean")
	}
}

func readAgentResult(status v1.AssignmentStatus, contract stepContract) (*apiextensionsv1.JSON, string, error) {
	raw := status.Data
	if raw == "" {
		raw = status.Text
	}
	requiresObject := status.Data != "" || contract.needsObject
	trimmed := strings.TrimSpace(raw)
	if requiresObject && trimmed == "" {
		return nil, "", errors.New("agent returned no result for a step that requires a JSON object")
	}
	if requiresObject || strings.HasPrefix(trimmed, "{") {
		if _, err := decodeObject([]byte(raw)); err == nil {
			encoded, err := boundedResult(json.RawMessage(raw))
			if err != nil {
				return nil, "", err
			}
			return &apiextensionsv1.JSON{Raw: encoded}, "", nil
		} else if requiresObject {
			return nil, "", err
		}
	}
	return nil, resultTextPreview(status.Text), nil
}

func resultTextPreview(text string) string {
	text = strings.ToValidUTF8(text, "�")
	if _, err := boundedResult(text); err == nil {
		return text
	}
	// JSON escaping can grow the preview. Search rune boundaries so the
	// stored prefix fits the encoded budget without splitting a character.
	runes := []rune(text)
	low, high := 0, len(runes)
	for low < high {
		mid := low + (high-low)/2
		if _, err := boundedResult(string(runes[:mid+1])); err == nil {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return string(runes[:low])
}

func boundedResult(value any) ([]byte, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(encoded) > maxResultBytes {
		return nil, fmt.Errorf("agent result exceeds %d bytes", maxResultBytes)
	}
	return encoded, nil
}

func decodeObject(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("JSON object contains invalid UTF-8")
	}
	var object map[string]any
	strictErrors, err := kubejson.UnmarshalStrict(raw, &object, kubejson.DisallowDuplicateFields)
	if err = errors.Join(err, errors.Join(strictErrors...)); err != nil {
		return nil, fmt.Errorf("expected a complete JSON object: %w", err)
	}
	if object == nil {
		return nil, errors.New("expected a JSON object")
	}
	return object, nil
}

func resolveInputs(step v1.WorkflowStep, statuses []v1.WorkflowStepStatus) (map[string]any, error) {
	inputs := make(map[string]any, len(step.InputsFrom))
	for name, reference := range step.InputsFrom {
		value, err := resolveField(reference, statuses)
		if err != nil {
			return nil, fmt.Errorf("input %q: %w", name, err)
		}
		inputs[name] = value
	}
	return inputs, nil
}

func resolveField(reference v1.WorkflowFieldRef, statuses []v1.WorkflowStepStatus) (any, error) {
	index := slices.IndexFunc(statuses, func(status v1.WorkflowStepStatus) bool { return status.Name == reference.Step })
	if index < 0 || statuses[index].Phase != v1.WorkflowStepSucceeded || statuses[index].Output == nil {
		return nil, fmt.Errorf("step %q has no successful JSON output", reference.Step)
	}
	output, err := decodeObject(statuses[index].Output.Raw)
	if err != nil {
		return nil, fmt.Errorf("step %q output: %w", reference.Step, err)
	}
	value, found := output[reference.Field]
	if !found {
		return nil, fmt.Errorf("step %q output has no field %q", reference.Step, reference.Field)
	}
	return value, nil
}

type landInputs struct {
	repositoryKey   string
	candidateBranch string
	commit          string
	reads           []v1.PathPattern
	writes          []v1.PathPattern
}

func validateLandSpec(land *v1.WorkflowLandStep) error {
	if _, err := change.RepositoryKey(land.Repository); err != nil {
		return err
	}
	if err := change.ValidateBranch(land.TargetBranch); err != nil {
		return fmt.Errorf("targetBranch: %w", err)
	}
	if err := change.ValidateGitCredentialsRef(land.GitCredentialsSecretRef); err != nil {
		return err
	}
	if land.Reads != nil && land.ReadsFrom != nil {
		return errors.New("specify at most one of reads and readsFrom")
	}
	if land.Writes != nil && land.WritesFrom != nil {
		return errors.New("specify exactly one of writes or writesFrom")
	}
	if land.WritesFrom != nil {
		// Validate static reads now. The resolved writes are validated at dispatch.
		return change.ValidateLeasePaths(land.Reads, []v1.PathPattern{"**"})
	}
	return change.ValidateLeasePaths(land.Reads, land.Writes)
}

func resolveLand(step v1.WorkflowStep, statuses []v1.WorkflowStepStatus) (*landInputs, error) {
	land := step.Land
	candidateBranch, err := resolveString(land.CandidateBranch, statuses)
	if err != nil {
		return nil, fmt.Errorf("candidateBranch: %w", err)
	}
	if err := change.ValidateBranch(candidateBranch); err != nil {
		return nil, fmt.Errorf("candidateBranch: %w", err)
	}
	if candidateBranch == land.TargetBranch {
		return nil, errors.New("candidateBranch must differ from targetBranch")
	}
	commit, err := resolveString(land.Commit, statuses)
	if err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	if !change.ValidCommit(commit) {
		return nil, errors.New("commit must be a full Git commit SHA")
	}
	reads, err := resolvePaths(land.Reads, land.ReadsFrom, statuses)
	if err != nil {
		return nil, fmt.Errorf("reads: %w", err)
	}
	writes, err := resolvePaths(land.Writes, land.WritesFrom, statuses)
	if err != nil {
		return nil, fmt.Errorf("writes: %w", err)
	}
	if err := change.ValidateLeasePaths(reads, writes); err != nil {
		return nil, err
	}
	key, err := change.RepositoryKey(land.Repository)
	if err != nil {
		return nil, err
	}
	return &landInputs{repositoryKey: key, candidateBranch: candidateBranch, commit: commit, reads: reads, writes: writes}, nil
}

func resolveString(reference v1.WorkflowFieldRef, statuses []v1.WorkflowStepStatus) (string, error) {
	value, err := resolveField(reference, statuses)
	if err != nil {
		return "", err
	}
	result, ok := value.(string)
	if !ok || result == "" {
		return "", fmt.Errorf("step %q field %q must be a nonempty string", reference.Step, reference.Field)
	}
	return result, nil
}

func resolvePaths(patterns []v1.PathPattern, reference *v1.WorkflowFieldRef, statuses []v1.WorkflowStepStatus) ([]v1.PathPattern, error) {
	if reference == nil {
		return patterns, nil
	}
	value, err := resolveField(*reference, statuses)
	if err != nil {
		return nil, err
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("step %q field %q must be an array of path patterns", reference.Step, reference.Field)
	}
	result := make([]v1.PathPattern, len(items))
	for i, item := range items {
		pattern, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("step %q field %q path at index %d must be a string", reference.Step, reference.Field, i)
		}
		result[i] = v1.PathPattern(pattern)
	}
	return result, nil
}
