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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

const maxReferencedSchemaBytes = 64 << 10

var (
	errInvalidSchemaReference   = errors.New("invalid output.schemaFrom")
	errSchemaResolutionTimedOut = errors.New("schema resolution timed out")
)

func (s runState) outputSchemas(ctx context.Context) (map[string]string, error) {
	if s.run.Status.Deadline != nil {
		return s.run.Status.OutputSchemas, nil
	}
	timeout, err := parseTimeout(s.run.Spec.Timeout)
	if err != nil {
		// Spec validation reports this error before dispatch.
		return nil, nil
	}
	deadline := s.run.CreationTimestamp.Add(timeout)
	if s.run.Spec.FinishBy != nil && s.run.Spec.FinishBy.Time.Before(deadline) {
		deadline = s.run.Spec.FinishBy.Time
	}
	if !time.Now().Before(deadline) {
		return nil, errSchemaResolutionTimedOut
	}
	return s.resolveOutputSchemas(ctx)
}

// resolveOutputSchemas snapshots each referenced document once before the first dispatch.
func (s runState) resolveOutputSchemas(ctx context.Context) (map[string]string, error) {
	snapshots := make(map[string]string)
	sources := make(map[string]*corev1.ConfigMap)
	for _, step := range s.run.Spec.Steps {
		output := step.Output
		if output == nil || output.SchemaFrom == nil {
			continue
		}
		name, err := schemaReferenceKey(output.SchemaFrom)
		if err != nil {
			return nil, fmt.Errorf("step %q: %w", step.Name, err)
		}
		if _, found := snapshots[name]; found {
			continue
		}
		schema, err := s.readOutputSchema(ctx, sources, output.SchemaFrom)
		if err != nil {
			return nil, fmt.Errorf("step %q: %w", step.Name, err)
		}
		snapshots[name] = schema
	}
	return snapshots, nil
}

func schemaReferenceKey(ref *v1.WorkflowSchemaReference) (string, error) {
	if problems := validation.IsDNS1123Subdomain(ref.Name); len(problems) != 0 {
		return "", fmt.Errorf("%w: invalid ConfigMap name: %s", errInvalidSchemaReference, strings.Join(problems, ", "))
	}
	if problems := validation.IsConfigMapKey(ref.Key); len(problems) != 0 {
		return "", fmt.Errorf("%w: invalid ConfigMap key: %s", errInvalidSchemaReference, strings.Join(problems, ", "))
	}
	return ref.Name + "/" + ref.Key, nil
}

func (s runState) readOutputSchema(
	ctx context.Context, sources map[string]*corev1.ConfigMap, ref *v1.WorkflowSchemaReference,
) (string, error) {
	source := sources[ref.Name]
	if source == nil {
		source = &corev1.ConfigMap{}
		key := client.ObjectKey{Namespace: s.run.Namespace, Name: ref.Name}
		if err := s.reader().Get(ctx, key, source); err != nil {
			if apierrors.IsNotFound(err) {
				return "", fmt.Errorf("%w: ConfigMap %q is missing", errInvalidSchemaReference, ref.Name)
			}
			return "", fmt.Errorf("read schema ConfigMap %q: %w", ref.Name, err)
		}
		sources[ref.Name] = source
	}
	value, found := source.Data[ref.Key]
	if !found {
		return "", fmt.Errorf("%w: ConfigMap %q has no data key %q", errInvalidSchemaReference, ref.Name, ref.Key)
	}
	if len(value) > maxReferencedSchemaBytes {
		return "", fmt.Errorf("%w: ConfigMap %q key %q exceeds %d bytes",
			errInvalidSchemaReference, ref.Name, ref.Key, maxReferencedSchemaBytes)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, []byte(value)); err != nil {
		return "", fmt.Errorf("%w: ConfigMap %q key %q: %w", errInvalidSchemaReference, ref.Name, ref.Key, err)
	}
	return compact.String(), nil
}
