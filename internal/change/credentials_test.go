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
	"net/http"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestResolveGitCredentials(t *testing.T) {
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(Succeed())

	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Secret{
			Namespace: "team-a", Name: "git-auth",
			Data: map[string][]byte{
				DefaultGitCredentialsKey: []byte("Authorization: Bearer top-secret-token\n"),
				"custom-key":             []byte("Authorization: Basic dXNlcjpwYXNz"),
				"multiline":              []byte("Authorization: Bearer a\nX-Injected: b"),
				"no-colon":               []byte("not-a-header"),
				"nul-byte":               []byte("Authorization: Bearer a\x00b"),
			},
		},
	).Build()

	header, err := ResolveGitCredentials(t.Context(), kube, "team-a", nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(header).To(BeEmpty())

	header, err = ResolveGitCredentials(t.Context(), kube, "team-a", &v1.GitCredentialsReference{Name: "git-auth"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(header).To(Equal("Authorization: Bearer top-secret-token"))

	header, err = ResolveGitCredentials(t.Context(), kube, "team-a", &v1.GitCredentialsReference{Name: "git-auth", Key: "custom-key"})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(header).To(Equal("Authorization: Basic dXNlcjpwYXNz"))

	for name, ref := range map[string]*v1.GitCredentialsReference{
		"missing secret":    {Name: "missing"},
		"other namespace":   {Name: "git-auth"},
		"missing key":       {Name: "git-auth", Key: "absent"},
		"multiline header":  {Name: "git-auth", Key: "multiline"},
		"missing separator": {Name: "git-auth", Key: "no-colon"},
		"nul byte":          {Name: "git-auth", Key: "nul-byte"},
		"invalid ref name":  {Name: "BAD_NAME"},
		"invalid ref key":   {Name: "git-auth", Key: "bad/key"},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			ns := "team-a"
			if name == "other namespace" {
				ns = "team-b"
			}
			_, err := ResolveGitCredentials(t.Context(), kube, ns, ref)
			g.Expect(err).To(MatchError(ErrInvalidCredentials))
			g.Expect(err.Error()).NotTo(ContainSubstring("top-secret-token"))
			g.Expect(err.Error()).NotTo(ContainSubstring("X-Injected"))
		})
	}
}

func TestGitOperationsUsePerResourceAuthHeaderAndIsolateProcessEnv(t *testing.T) {
	g := NewWithT(t)
	f := newGitFixture(t)
	head := f.commit("task", f.initial)

	const wantAuth = "Bearer namespace-token"
	requireAuth := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != wantAuth {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	in := f.input(requireAuth)

	// Set a process-wide Git credential for another header and verify the
	// per-resource AuthHeader overrides it cleanly.
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "http."+in.Repository+".extraHeader")
	t.Setenv("GIT_CONFIG_VALUE_0", "Authorization: Bearer wrong-global-token")
	t.Setenv("GIT_ASKPASS", "/nonexistent/askpass")
	t.Setenv("GIT_CONFIG", "/nonexistent/config")

	env := gitEnvironment(in.Repository, "Authorization: "+wantAuth)
	g.Expect(env).To(ContainElements("GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"))
	g.Expect(env).NotTo(ContainElement(HavePrefix("GIT_ASKPASS=")))
	g.Expect(env).NotTo(ContainElement(HavePrefix("GIT_CONFIG=")))

	_, err := ReadBranchTip(t.Context(), in.Repository, "main")
	g.Expect(err).To(HaveOccurred())

	tip, err := ReadBranchTipWithAuth(t.Context(), in.Repository, "main", "Authorization: "+wantAuth)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(tip).To(Equal(f.initial))

	in.AuthHeader = "Authorization: " + wantAuth
	merger := GitMerger{CheckLease: acceptLease}
	result, err := merger.Merge(t.Context(), in)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Commit).To(Equal(head))
	g.Expect(f.base()).To(Equal(head))
}
