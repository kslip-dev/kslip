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

// Package pathset reasons about sets of repository paths described by
// patterns.
//
// A pattern is a path of segments separated by slashes, relative to the root
// of a repository. A segment that is exactly ** stands for any number of
// segments, including none. In any other segment, * stands for any run of
// characters within the segment, including none, and every other character
// stands for itself.
//
//	internal/cart/**      everything under internal/cart, and internal/cart
//	api/*.proto           the .proto files directly in api
//	**/go.mod             every go.mod, at any depth
//
// A pattern describes paths whether or not they exist, so two patterns can
// be compared before any file is written.
package pathset

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// multi is the segment that stands for any number of segments.
const multi = "**"

// Pattern is a parsed path pattern.
type Pattern struct {
	segments []string
}

// Parse reads a pattern. A pattern has at least one segment, and no segment
// is empty, ".", "..", or contains a NUL byte.
func Parse(pattern string) (Pattern, error) {
	if pattern == "" {
		return Pattern{}, errors.New("pattern is empty")
	}
	if strings.ContainsRune(pattern, '\x00') {
		return Pattern{}, fmt.Errorf("pattern %q contains a NUL byte", pattern)
	}
	segments := strings.Split(pattern, "/")
	for _, segment := range segments {
		switch segment {
		case "":
			return Pattern{}, fmt.Errorf("pattern %q has an empty segment", pattern)
		case ".", "..":
			return Pattern{}, fmt.Errorf("pattern %q contains relative segment %q", pattern, segment)
		}
	}
	return Pattern{segments: segments}, nil
}

// String returns the pattern as it was written.
func (p Pattern) String() string {
	return strings.Join(p.segments, "/")
}

// Matches reports whether the pattern describes the path. A path is a
// sequence of non-empty segments separated by slashes.
func (p Pattern) Matches(path string) bool {
	if path == "" {
		return false
	}
	segments := strings.Split(path, "/")
	if slices.Contains(segments, "") {
		return false
	}
	return matchSegments(p.segments, segments)
}

func matchSegments(pattern, path []string) bool {
	patternIndex, pathIndex := 0, 0
	afterWildcard, wildcardEnd := -1, 0
	for pathIndex < len(path) {
		switch {
		case patternIndex < len(pattern) && pattern[patternIndex] == multi:
			patternIndex++
			afterWildcard, wildcardEnd = patternIndex, pathIndex
		case patternIndex < len(pattern) && matchGlob(pattern[patternIndex], path[pathIndex]):
			patternIndex++
			pathIndex++
		case afterWildcard >= 0:
			// Extend only the most recent **. Matching the preceding
			// pattern earlier leaves this wildcard more room to consume.
			wildcardEnd++
			patternIndex, pathIndex = afterWildcard, wildcardEnd
		default:
			return false
		}
	}
	for _, segment := range pattern[patternIndex:] {
		if segment != multi {
			return false
		}
	}
	return true
}

// matchGlob reports whether a segment glob describes a segment.
func matchGlob(glob, segment string) bool {
	prefix, rest, hasWildcard := strings.Cut(glob, "*")
	if !hasWildcard {
		return glob == segment
	}
	segment, ok := strings.CutPrefix(segment, prefix)
	if !ok {
		return false
	}
	middle, suffix, multipleWildcards := strings.CutLast(rest, "*")
	if !multipleWildcards {
		return strings.HasSuffix(segment, rest)
	}
	segment, ok = strings.CutSuffix(segment, suffix)
	if !ok {
		return false
	}
	// Take the first occurrence of each literal after the previous one.
	// A later occurrence would leave less space for the remaining literals.
	for literal := range strings.SplitSeq(middle, "*") {
		_, tail, found := strings.Cut(segment, literal)
		if !found {
			return false
		}
		segment = tail
	}
	return true
}

// Intersects reports whether some path is described by both patterns.
func Intersects(a, b Pattern) bool {
	if len(a.segments) == 0 || len(b.segments) == 0 {
		return false
	}
	search := intersection{a: a.segments, b: b.segments, seen: map[[2]int]bool{}}
	return search.from(0, 0)
}

// FirstIntersection returns the first pair of patterns from as and bs that
// describe a common path.
func FirstIntersection(as, bs []Pattern) (Pattern, Pattern, bool) {
	for _, a := range as {
		for _, b := range bs {
			if Intersects(a, b) {
				return a, b, true
			}
		}
	}
	return Pattern{}, Pattern{}, false
}

// AnyIntersect reports whether some path is described by a pattern of each
// list.
func AnyIntersect(as, bs []Pattern) bool {
	_, _, ok := FirstIntersection(as, bs)
	return ok
}

// intersection searches for a path both patterns describe. It walks the two
// patterns together: from(i, j) asks whether what is left of a from segment
// i and what is left of b from segment j describe a common remainder.
type intersection struct {
	a, b []string
	// seen holds the positions already found to lead nowhere.
	seen map[[2]int]bool
}

func (s *intersection) from(i, j int) bool {
	if i == len(s.a) && j == len(s.b) {
		return true
	}
	position := [2]int{i, j}
	if s.seen[position] {
		return false
	}
	s.seen[position] = true

	aMulti := i < len(s.a) && s.a[i] == multi
	bMulti := j < len(s.b) && s.b[j] == multi

	// A ** may stand for no segment at all.
	if aMulti && s.from(i+1, j) {
		return true
	}
	if bMulti && s.from(i, j+1) {
		return true
	}
	if i == len(s.a) || j == len(s.b) {
		return false
	}

	// Both patterns describe one more segment of the common path. A ** may
	// describe it and stay; anything else describes it and moves on.
	if !aMulti && !bMulti && !globsIntersect(s.a[i], s.b[j]) {
		return false
	}
	switch {
	case aMulti && bMulti:
		// Leaving either ** is covered above, and both staying changes nothing.
		return false
	case aMulti:
		return s.from(i, j+1)
	case bMulti:
		return s.from(i+1, j)
	default:
		return s.from(i+1, j+1)
	}
}

// globsIntersect reports whether some segment is described by both segment
// globs.
func globsIntersect(a, b string) bool {
	seen := map[[2]int]bool{}
	var from func(i, j int) bool
	from = func(i, j int) bool {
		if i == len(a) && j == len(b) {
			return true
		}
		position := [2]int{i, j}
		if seen[position] {
			return false
		}
		seen[position] = true

		aStar := i < len(a) && a[i] == '*'
		bStar := j < len(b) && b[j] == '*'
		// A * may stand for no character at all.
		if aStar && from(i+1, j) {
			return true
		}
		if bStar && from(i, j+1) {
			return true
		}
		if i == len(a) || j == len(b) {
			return false
		}
		// Both globs describe one more character of the common segment.
		switch {
		case aStar && bStar:
			return false
		case aStar:
			return from(i, j+1)
		case bStar:
			return from(i+1, j)
		default:
			return a[i] == b[j] && from(i+1, j+1)
		}
	}
	return from(0, 0)
}
