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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/pathset"
)

// ErrOutsideLease reports an update outside the lease's declared writes.
var ErrOutsideLease = errors.New("changed path is outside the lease writes")

func (repo gitRepository) checkChangedPaths(ctx context.Context, base, candidate string, writes []v1.PathPattern) error {
	patterns := make([]pathset.Pattern, 0, len(writes))
	for _, write := range writes {
		pattern, err := pathset.Parse(string(write))
		if err != nil {
			return err
		}
		patterns = append(patterns, pattern)
	}

	// Disable rename detection so both sides of a rename need write coverage.
	cmd := repo.command(ctx, "diff-tree", "-r", "-z", "--no-renames", "--ignore-submodules=none",
		"--name-only", "--no-commit-id", base, candidate, "--")
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	pathErr := matchChangedPaths(pipe, patterns)
	if pathErr != nil {
		pathErr = errors.Join(pathErr, pipe.Close())
	}
	if err := cmd.Wait(); err != nil && pathErr == nil {
		pathErr = fmt.Errorf("list changed paths: %w", err)
	}
	return pathErr
}

func matchChangedPaths(output io.Reader, writes []pathset.Pattern) error {
	paths := bufio.NewReader(output)
	for {
		raw, err := paths.ReadString(0)
		if errors.Is(err, io.EOF) && raw == "" {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read changed path: %w", err)
		}
		path := raw[:len(raw)-1]
		if !slices.ContainsFunc(writes, func(pattern pathset.Pattern) bool { return pattern.Matches(path) }) {
			return fmt.Errorf("%w: %q", ErrOutsideLease, path)
		}
	}
}

// checkDisjointPaths reports whether every path changed between oldBase and
// newBase lies strictly outside protected (reads union writes).
func (repo gitRepository) checkDisjointPaths(
	ctx context.Context, oldBase, newBase string, protected []v1.PathPattern,
) (bool, error) {
	patterns := make([]pathset.Pattern, 0, len(protected))
	for _, raw := range protected {
		pattern, err := pathset.Parse(string(raw))
		if err != nil {
			return false, err
		}
		patterns = append(patterns, pattern)
	}

	cmd := repo.command(ctx, "diff-tree", "-r", "-z", "--no-renames", "--ignore-submodules=none",
		"--name-only", "--no-commit-id", oldBase, newBase, "--")
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return false, err
	}
	if err := cmd.Start(); err != nil {
		return false, err
	}
	disjoint, pathErr := matchDisjointPaths(pipe, patterns)
	if pathErr != nil || !disjoint {
		pathErr = errors.Join(pathErr, pipe.Close())
	}
	if err := cmd.Wait(); err != nil && pathErr == nil && disjoint {
		pathErr = fmt.Errorf("list target drift paths: %w", err)
	}
	return disjoint, pathErr
}

func matchDisjointPaths(output io.Reader, protected []pathset.Pattern) (bool, error) {
	paths := bufio.NewReader(output)
	for {
		raw, err := paths.ReadString(0)
		if errors.Is(err, io.EOF) && raw == "" {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("read target drift path: %w", err)
		}
		path := raw[:len(raw)-1]
		if slices.ContainsFunc(protected, func(pattern pathset.Pattern) bool { return pattern.Matches(path) }) {
			return false, nil
		}
	}
}
