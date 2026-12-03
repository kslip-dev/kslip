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

import "testing"

func FuzzParseAndIntersects(f *testing.F) {
	seeds := [][3]string{
		{"internal/cart/**", "internal/cart/total.go", "internal/cart/total.go"},
		{"api/*.proto", "api/cart.proto", "api/cart.proto"},
		{"**/go.mod", "sub/dir/go.mod", "sub/dir/go.mod"},
		{"*a*b*", "a*c*", "abcb"},
		{"**", "**/**", "a/b/c"},
		{"a/**/b", "a/b", "a/b"},
		{"a/*/c", "a/b/*", "a/b/c"},
		{"", "a/b", "a/b"},
		{"/leading/slash", "trailing/", "a//b"},
	}
	for _, s := range seeds {
		f.Add(s[0], s[1], s[2])
	}

	f.Fuzz(func(t *testing.T, rawA, rawB, candidate string) {
		if len(rawA) > 128 || len(rawB) > 128 || len(candidate) > 128 {
			return
		}
		a, errA := Parse(rawA)
		if errA == nil {
			roundTrip, err := Parse(a.String())
			if err != nil {
				t.Fatalf("Parse(%q) succeeded but reparsing %q failed: %v", rawA, a.String(), err)
			}
			if roundTrip.String() != a.String() {
				t.Fatalf("round-trip mismatch: %q != %q", roundTrip.String(), a.String())
			}
			if !Intersects(a, a) {
				t.Fatalf("pattern %q does not intersect itself", a.String())
			}
		}

		b, errB := Parse(rawB)
		if errA != nil || errB != nil {
			return
		}

		ab := Intersects(a, b)
		ba := Intersects(b, a)
		if ab != ba {
			t.Fatalf("Intersects(%q, %q) = %v, but Intersects(%q, %q) = %v",
				a.String(), b.String(), ab, b.String(), a.String(), ba)
		}

		if a.Matches(candidate) && b.Matches(candidate) && !ab {
			t.Fatalf("candidate %q matched both %q and %q, but Intersects returned false",
				candidate, a.String(), b.String())
		}
	})
}
