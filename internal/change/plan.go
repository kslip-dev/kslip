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

package change

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/pathset"
)

const (
	maxTasks        = 32
	maxPlanBytes    = 256 << 10
	maxInstructions = 16 << 10
	maxPaths        = 64
	maxPathLength   = 256
	defaultTimeout  = 45 * time.Minute
	maxTimeout      = 2 * time.Hour
)

func validateSpec(spec v1.ChangeSpec) (string, time.Duration, error) {
	for _, name := range []struct {
		value string
		field string
		check func(string) []string
	}{
		{spec.AgentSet, "agentSet", validation.IsDNS1123Subdomain},
		{spec.PlannerGroup, "plannerGroup", validation.IsDNS1123Label},
		{spec.BuilderGroup, "builderGroup", validation.IsDNS1123Label},
	} {
		if problems := name.check(name.value); len(problems) > 0 {
			return "", 0, fmt.Errorf("%s: %s", name.field, strings.Join(problems, ", "))
		}
	}
	if strings.TrimSpace(spec.Request) == "" {
		return "", 0, errors.New("request is empty")
	}
	if err := ValidateBranch(spec.BaseBranch); err != nil {
		return "", 0, fmt.Errorf("base branch: %w", err)
	}
	repository, err := RepositoryKey(spec.Repository)
	if err != nil {
		return "", 0, err
	}
	if err := ValidateGitCredentialsRef(spec.GitCredentialsSecretRef); err != nil {
		return "", 0, err
	}
	if spec.Timeout == "" {
		return repository, defaultTimeout, nil
	}
	duration, err := time.ParseDuration(spec.Timeout)
	if err != nil || duration <= 0 || duration > maxTimeout {
		return "", 0, fmt.Errorf("timeout must be a positive Go duration of at most %s", maxTimeout)
	}
	return repository, duration, nil
}

func readPlan(outcome v1.AssignmentStatus) ([]v1.ChangeTask, error) {
	data := outcome.Data
	if data == "" {
		data = outcome.Text
	}
	if len(data) > maxPlanBytes {
		return nil, fmt.Errorf("plan is longer than %d bytes", maxPlanBytes)
	}
	var plan struct {
		Tasks []v1.ChangeTask `json:"tasks"`
	}
	decoder := json.NewDecoder(strings.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return nil, fmt.Errorf("read the planner's task plan: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("the planner's response contains data after the task plan")
	}
	if len(plan.Tasks) == 0 || len(plan.Tasks) > maxTasks {
		return nil, fmt.Errorf("the plan must contain between 1 and %d tasks", maxTasks)
	}
	for index, task := range plan.Tasks {
		if err := validateTask(task); err != nil {
			return nil, fmt.Errorf("invalid plan task %d: %w", index+1, err)
		}
	}
	normalized, err := json.Marshal(plan.Tasks)
	if err != nil {
		return nil, err
	}
	if len(normalized) > maxPlanBytes {
		return nil, fmt.Errorf("normalized plan is longer than %d bytes", maxPlanBytes)
	}
	return plan.Tasks, nil
}

func validateTask(task v1.ChangeTask) error {
	if strings.TrimSpace(task.Instructions) == "" || len(task.Instructions) > maxInstructions {
		return fmt.Errorf("instructions must contain between 1 and %d bytes", maxInstructions)
	}
	return ValidateLeasePaths(task.Reads, task.Writes)
}

// ValidateLeasePaths checks the path declarations before creating a PathLease.
func ValidateLeasePaths(reads, writes []v1.PathPattern) error {
	if len(writes) == 0 || len(writes) > maxPaths || len(reads) > maxPaths {
		return fmt.Errorf("a lease needs 1 to %d write paths and up to %d read paths", maxPaths, maxPaths)
	}
	for _, group := range [][]v1.PathPattern{writes, reads} {
		for _, pattern := range group {
			if len(pattern) > maxPathLength {
				return fmt.Errorf("path pattern is longer than %d bytes", maxPathLength)
			}
			if _, err := pathset.Parse(string(pattern)); err != nil {
				return err
			}
		}
	}
	return nil
}

func pathList(patterns []v1.PathPattern) string {
	values := make([]string, len(patterns))
	for i, pattern := range patterns {
		values[i] = string(pattern)
	}
	return strings.Join(values, ", ")
}
