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

package pathset

import (
	"strings"
	"testing"
)

func mustParse(t testing.TB, pattern string) Pattern {
	t.Helper()
	parsed, err := Parse(pattern)
	if err != nil {
		t.Fatalf("parse %q: %v", pattern, err)
	}
	return parsed
}

func TestParse(t *testing.T) {
	for _, pattern := range []string{"a", "a/b", "**", "internal/cart/**", "api/*.proto", ".github/workflows/ci.yaml"} {
		parsed, err := Parse(pattern)
		if err != nil {
			t.Errorf("Parse(%q) failed: %v", pattern, err)
			continue
		}
		if parsed.String() != pattern {
			t.Errorf("Parse(%q).String() = %q", pattern, parsed.String())
		}
	}
	for _, pattern := range []string{"", "/", "/a", "a/", "a//b", ".", "..", "./a", "a/./b", "a/../b", "a/..", "a\x00b"} {
		if _, err := Parse(pattern); err == nil {
			t.Errorf("Parse(%q) succeeded, want an error", pattern)
		}
	}
	if Intersects(Pattern{}, Pattern{}) {
		t.Error("Intersects(Pattern{}, Pattern{}) = true, want false")
	}
	if Intersects(Pattern{}, mustParse(t, "**")) {
		t.Error("Intersects(Pattern{}, **) = true, want false")
	}
}

func TestMatches(t *testing.T) {
	cases := []struct {
		pattern string
		path    string
		want    bool
	}{
		{"internal/cart/cart.go", "internal/cart/cart.go", true},
		{"internal/cart/cart.go", "internal/cart/cart_test.go", false},
		{"internal/cart/**", "internal/cart/cart.go", true},
		{"internal/cart/**", "internal/cart/items/item.go", true},
		{"internal/cart/**", "internal/cart", true},
		{"internal/cart/**", "internal/cartoon/x.go", false},
		{"internal/cart/**", "internal", false},
		{"api/*.proto", "api/cart.proto", true},
		{"api/*.proto", "api/.proto", true},
		{"api/*.proto", "api/v1/cart.proto", false},
		{"api/*.proto", "api/cart.go", false},
		{"**/go.mod", "go.mod", true},
		{"**/go.mod", "tools/lint/go.mod", true},
		{"**/go.mod", "go.sum", false},
		{"src/**/test/*", "src/test/a", true},
		{"src/**/test/*", "src/x/y/test/a", true},
		{"src/**/test/*", "src/x/test", false},
		{"**", "anything/at/all", true},
		{"*", "one", true},
		{"*", "one/two", false},
		{"a*c", "abc", true},
		{"a*c", "ac", true},
		{"a*c", "abd", false},
		{"a***c", "abbc", true},
		{"a*a", "a", false},
		{"a/**/b/**/c", "a/b/b/c", true},
		{"a/**/**", "a", true},
		{"***", "one/two", false},
		{"a?[*]\\.go", "a?[x]\\.go", true},
		{"a?[*]\\.go", "ab[x]\\.go", false},
		{"a*\xff", "ab\xff", true},
		{"a*\xff", "ab\xfe", false},
		{"a", "", false},
		{"a", "a/", false},
		{"**", "/a", false},
	}
	for _, tc := range cases {
		if got := mustParse(t, tc.pattern).Matches(tc.path); got != tc.want {
			t.Errorf("%q matches %q = %t, want %t", tc.pattern, tc.path, got, tc.want)
		}
	}
}

func TestMatchesWithManyWildcards(t *testing.T) {
	cases := []struct {
		name    string
		pattern string
		path    string
	}{
		{"inside a segment", strings.Repeat("*a", 40) + "*b*c", strings.Repeat("a", 79) + "c"},
		{"across segments", strings.Repeat("**/a/", 40) + "**/b/**/c", strings.Repeat("a/", 79) + "c"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pattern := mustParse(t, tc.pattern)
			if pattern.Matches(tc.path) {
				t.Errorf("%q unexpectedly matched %q", tc.pattern, tc.path)
			}
		})
	}
}

func BenchmarkMatches(b *testing.B) {
	cases := []struct {
		name    string
		pattern string
		path    string
		want    bool
	}{
		{"literal", "internal/cart/cart.go", "internal/cart/cart.go", true},
		{"segment wildcard mismatch", strings.Repeat("*a", 12) + "*b*c", strings.Repeat("a", 23) + "c", false},
		{"path wildcard mismatch", strings.Repeat("**/a/", 12) + "**/b/**/c", strings.Repeat("a/", 23) + "c", false},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			pattern := mustParse(b, tc.pattern)
			b.ReportAllocs()
			for b.Loop() {
				if pattern.Matches(tc.path) != tc.want {
					b.Fatal("unexpected match result")
				}
			}
		})
	}
}

func TestIntersects(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"internal/cart/**", "internal/cart/cart.go", true},
		{"internal/cart/**", "internal/cart", true},
		{"internal/cart/**", "internal/cartoon/**", false},
		{"internal/cart/**", "internal/**/cart.go", true},
		{"internal/cart/**", "api/**", false},
		{"api/*.proto", "api/cart.proto", true},
		{"api/*.proto", "api/v1/*.proto", false},
		{"api/*.proto", "api/cart.*", true},
		{"api/*.proto", "api/*.go", false},
		{"**/go.mod", "go.mod", true},
		{"**/go.mod", "tools/**", true},
		{"**/*.go", "docs/**", true},
		{"**/*.go", "docs/*.md", false},
		{"a/*/c", "a/b/**", true},
		{"a/*/c", "a/b", false},
		{"*.md", "docs/*.md", false},
		{"src/**/test/*", "src/test/a", true},
		{"src/**/test/*", "src/**/main/*", false},
		{"src/**/test/*", "**/test/**", true},
		{"a*b", "ab*", true},
		{"a*", "b*", false},
		{"a*", "*a", true},
		{"**", "x/y/z", true},
		{"**", "**", true},
		{"a/**/b", "a/b", true},
		{"a/**/b", "a/c", false},
		{"a/b", "a/b/c", false},
	}
	for _, tc := range cases {
		a, b := mustParse(t, tc.a), mustParse(t, tc.b)
		if got := Intersects(a, b); got != tc.want {
			t.Errorf("Intersects(%q, %q) = %t, want %t", tc.a, tc.b, got, tc.want)
		}
		if got := Intersects(b, a); got != tc.want {
			t.Errorf("Intersects(%q, %q) = %t, want %t", tc.b, tc.a, got, tc.want)
		}
	}
}

func TestAnyIntersect(t *testing.T) {
	writes := []Pattern{mustParse(t, "internal/cart/**"), mustParse(t, "api/cart.proto")}
	if AnyIntersect(writes, []Pattern{mustParse(t, "docs/**"), mustParse(t, "internal/pricing/**")}) {
		t.Error("disjoint lists intersect")
	}
	if !AnyIntersect(writes, []Pattern{mustParse(t, "docs/**"), mustParse(t, "api/*.proto")}) {
		t.Error("lists sharing api/cart.proto do not intersect")
	}
	if AnyIntersect(writes, nil) || AnyIntersect(nil, writes) {
		t.Error("an empty list intersects")
	}
}

// sequences returns every sequence of one to limit elements of the
// vocabulary.
func sequences(vocabulary []string, limit int) [][]string {
	all := make([][]string, 0, len(vocabulary)*limit)
	current := [][]string{{}}
	for range limit {
		next := make([][]string, 0, len(current)*len(vocabulary))
		for _, prefix := range current {
			for _, element := range vocabulary {
				sequence := append(append([]string{}, prefix...), element)
				next = append(next, sequence)
			}
		}
		all = append(all, next...)
		current = next
	}
	return all
}

// TestIntersectsAgreesWithMatches checks Intersects against its definition,
// for every pair of patterns of up to three segments over a small vocabulary:
// two patterns intersect exactly when some path matches both. A common path,
// when one exists, has at most one segment for each segment of either
// pattern, so paths of up to six segments are enough to find it.
func TestIntersectsAgreesWithMatches(t *testing.T) {
	shapes := sequences([]string{"a", "b", "*", "**"}, 3)
	patterns := make([]Pattern, 0, len(shapes))
	for _, segments := range shapes {
		patterns = append(patterns, Pattern{segments: segments})
	}
	routes := sequences([]string{"a", "b"}, 6)
	paths := make([]string, 0, len(routes))
	for _, segments := range routes {
		paths = append(paths, strings.Join(segments, "/"))
	}

	// matched[i] lists the paths pattern i matches.
	matched := make([]map[string]bool, len(patterns))
	for i, pattern := range patterns {
		matched[i] = map[string]bool{}
		for _, path := range paths {
			if pattern.Matches(path) {
				matched[i][path] = true
			}
		}
	}
	for i, a := range patterns {
		for j, b := range patterns {
			want := false
			for path := range matched[i] {
				if matched[j][path] {
					want = true
					break
				}
			}
			if got := Intersects(a, b); got != want {
				t.Fatalf("Intersects(%q, %q) = %t, but a common path exists = %t", a, b, got, want)
			}
		}
	}
}

// TestGlobsIntersectAgreesWithMatching checks globsIntersect against its
// definition, for every pair of globs of up to four characters over a small
// alphabet: two globs intersect exactly when some segment matches both. A
// common segment, when one exists, has at most one character for each
// character of either glob, so segments of up to eight characters are enough
// to find it.
func TestGlobsIntersectAgreesWithMatching(t *testing.T) {
	shapes := sequences([]string{"a", "b", "*"}, 4)
	globs := make([]string, 0, len(shapes))
	for _, characters := range shapes {
		globs = append(globs, strings.Join(characters, ""))
	}
	names := sequences([]string{"a", "b"}, 8)
	segments := make([]string, 0, len(names))
	for _, characters := range names {
		segments = append(segments, strings.Join(characters, ""))
	}

	matched := make([]map[string]bool, len(globs))
	for i, glob := range globs {
		matched[i] = map[string]bool{}
		for _, segment := range segments {
			if matchGlob(glob, segment) {
				matched[i][segment] = true
			}
		}
	}
	for i, a := range globs {
		for j, b := range globs {
			want := false
			for segment := range matched[i] {
				if matched[j][segment] {
					want = true
					break
				}
			}
			if got := globsIntersect(a, b); got != want {
				t.Fatalf("globsIntersect(%q, %q) = %t, but a common segment exists = %t", a, b, got, want)
			}
		}
	}
}
