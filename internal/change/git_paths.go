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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
	"github.com/kslip-dev/kslip/internal/pathset"
)

const (
	// maxReportedPaths bounds structured path diagnostics on API status objects.
	maxReportedPaths = 64
	maxMessagePaths  = 5
)

// ErrOutsideLease reports an update outside the lease's declared writes.
var ErrOutsideLease = errors.New("changed path is outside the lease writes")

// OutsideLeaseError reports one or more changed paths outside the lease's
// declared writes, bounded to maxReportedPaths entries.
type OutsideLeaseError struct {
	Paths     []string
	Truncated bool
}

// Error formats a concise summary of unleased changed paths.
func (e *OutsideLeaseError) Error() string {
	if len(e.Paths) == 0 {
		return ErrOutsideLease.Error()
	}
	if len(e.Paths) == 1 && !e.Truncated {
		return fmt.Sprintf("%s: %q", ErrOutsideLease.Error(), e.Paths[0])
	}
	count := fmt.Sprintf("%d", len(e.Paths))
	if e.Truncated {
		count = fmt.Sprintf("%d+", len(e.Paths))
	}
	return fmt.Sprintf("%s (%s): %s", ErrOutsideLease.Error(), count, FormatPathSample(e.Paths, e.Truncated))
}

// Unwrap matches ErrOutsideLease via errors.Is.
func (e *OutsideLeaseError) Unwrap() error { return ErrOutsideLease }

// FormatPathSample formats up to maxMessagePaths quoted paths with a remainder note.
func FormatPathSample(paths []string, truncated bool) string {
	limit := min(len(paths), maxMessagePaths)
	quoted := make([]string, limit)
	for i := range limit {
		quoted[i] = fmt.Sprintf("%q", paths[i])
	}
	joined := strings.Join(quoted, ", ")
	if len(paths) > limit {
		if truncated {
			return fmt.Sprintf("%s (and %d+ more)", joined, len(paths)-limit)
		}
		return fmt.Sprintf("%s (and %d more)", joined, len(paths)-limit)
	}
	if truncated {
		return joined + " (truncated)"
	}
	return joined
}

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
	var outside []string
	var truncated bool
	for {
		raw, err := paths.ReadString(0)
		if errors.Is(err, io.EOF) && raw == "" {
			break
		}
		if err != nil {
			return fmt.Errorf("read changed path: %w", err)
		}
		path := raw[:len(raw)-1]
		if !slices.ContainsFunc(writes, func(pattern pathset.Pattern) bool { return pattern.Matches(path) }) {
			if len(outside) >= maxReportedPaths {
				truncated = true
				break
			}
			outside = append(outside, path)
		}
	}
	if len(outside) > 0 {
		return &OutsideLeaseError{Paths: outside, Truncated: truncated}
	}
	return nil
}

// checkDisjointPaths collects up to maxReportedPaths paths changed between
// oldBase and newBase that intersect protected (reads union writes).
// An empty slice means the target changes are strictly disjoint.
func (repo gitRepository) checkDisjointPaths(
	ctx context.Context, oldBase, newBase string, protected []v1.PathPattern,
) ([]string, bool, error) {
	patterns := make([]pathset.Pattern, 0, len(protected))
	for _, raw := range protected {
		pattern, err := pathset.Parse(string(raw))
		if err != nil {
			return nil, false, err
		}
		patterns = append(patterns, pattern)
	}

	cmd := repo.command(ctx, "diff-tree", "-r", "-z", "--no-renames", "--ignore-submodules=none",
		"--name-only", "--no-commit-id", oldBase, newBase, "--")
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, false, err
	}
	if err := cmd.Start(); err != nil {
		return nil, false, err
	}
	conflicts, truncated, pathErr := matchDisjointPaths(pipe, patterns)
	if pathErr != nil || truncated {
		pathErr = errors.Join(pathErr, pipe.Close())
	}
	if err := cmd.Wait(); err != nil && pathErr == nil && !truncated {
		pathErr = fmt.Errorf("list target drift paths: %w", err)
	}
	return conflicts, truncated, pathErr
}

func matchDisjointPaths(output io.Reader, protected []pathset.Pattern) ([]string, bool, error) {
	paths := bufio.NewReader(output)
	var conflicts []string
	var truncated bool
	for {
		raw, err := paths.ReadString(0)
		if errors.Is(err, io.EOF) && raw == "" {
			break
		}
		if err != nil {
			return nil, false, fmt.Errorf("read target drift path: %w", err)
		}
		path := raw[:len(raw)-1]
		if slices.ContainsFunc(protected, func(pattern pathset.Pattern) bool { return pattern.Matches(path) }) {
			if len(conflicts) >= maxReportedPaths {
				truncated = true
				break
			}
			conflicts = append(conflicts, path)
		}
	}
	return conflicts, truncated, nil
}
