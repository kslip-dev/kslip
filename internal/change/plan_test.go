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
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestValidateSpec(t *testing.T) {
	valid := v1.ChangeSpec{
		AgentSet:     "team",
		PlannerGroup: "planner",
		BuilderGroup: "builder",
		Repository:   "https://github.com/acme/shop.git",
		BaseBranch:   "main",
		Request:      "Add feature",
	}

	g := NewWithT(t)
	repo, dur, err := validateSpec(valid)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(repo).To(Equal("github.com/acme/shop"))
	g.Expect(dur).To(Equal(defaultTimeout))

	withTimeout := valid
	withTimeout.Timeout = "30m"
	_, dur, err = validateSpec(withTimeout)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(dur).To(Equal(30 * time.Minute))

	for name, mutate := range map[string]func(*v1.ChangeSpec){
		"invalid agentSet":     func(s *v1.ChangeSpec) { s.AgentSet = "BAD_NAME" },
		"invalid plannerGroup": func(s *v1.ChangeSpec) { s.PlannerGroup = "BAD.GROUP" },
		"invalid builderGroup": func(s *v1.ChangeSpec) { s.BuilderGroup = "" },
		"empty request":        func(s *v1.ChangeSpec) { s.Request = "   " },
		"invalid baseBranch":   func(s *v1.ChangeSpec) { s.BaseBranch = "-bad" },
		"invalid repository":   func(s *v1.ChangeSpec) { s.Repository = "ssh://git@github.com/acme/shop" },
		"invalid cred ref":     func(s *v1.ChangeSpec) { s.GitCredentialsSecretRef = &v1.GitCredentialsReference{Name: "BAD"} },
		"invalid timeout":      func(s *v1.ChangeSpec) { s.Timeout = "not-a-duration" },
		"negative timeout":     func(s *v1.ChangeSpec) { s.Timeout = "-5m" },
		"excessive timeout":    func(s *v1.ChangeSpec) { s.Timeout = "3h" },
	} {
		t.Run(name, func(t *testing.T) {
			spec := valid
			mutate(&spec)
			_, _, err := validateSpec(spec)
			NewWithT(t).Expect(err).To(HaveOccurred())
		})
	}
}

func TestReadPlanAndValidateLeasePaths(t *testing.T) {
	g := NewWithT(t)

	tasks, err := readPlan(v1.AssignmentStatus{
		Text: `{"tasks":[{"instructions":"Update checkout","writes":["internal/checkout/**"],"reads":["go.mod"]}]}`,
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(tasks).To(HaveLen(1))
	g.Expect(tasks[0].Writes).To(Equal([]v1.PathPattern{"internal/checkout/**"}))

	for name, status := range map[string]v1.AssignmentStatus{
		"oversized":          {Data: strings.Repeat("a", maxPlanBytes+1)},
		"unknown field":      {Data: `{"tasks":[],"extra":true}`},
		"trailing data":      {Data: `{"tasks":[{"instructions":"x","writes":["a"]}]}{}`},
		"empty tasks":        {Data: `{"tasks":[]}`},
		"empty instructions": {Data: `{"tasks":[{"instructions":" ","writes":["a"]}]}`},
		"empty writes":       {Data: `{"tasks":[{"instructions":"x","writes":[]}]}`},
		"relative dot path":  {Data: `{"tasks":[{"instructions":"x","writes":["./go.mod"]}]}`},
		"parent dotdot path": {Data: `{"tasks":[{"instructions":"x","writes":["a/../b"]}]}`},
		"path too long":      {Data: `{"tasks":[{"instructions":"x","writes":["` + strings.Repeat("a", maxPathLength+1) + `"]}]}`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readPlan(status)
			NewWithT(t).Expect(err).To(HaveOccurred())
		})
	}

	g.Expect(ValidateLeasePaths([]v1.PathPattern{"go.mod"}, []v1.PathPattern{"pkg/**"})).To(Succeed())
	g.Expect(ValidateLeasePaths([]v1.PathPattern{"./go.mod"}, []v1.PathPattern{"pkg/**"})).To(HaveOccurred())
	g.Expect(ValidateLeasePaths(nil, nil)).To(HaveOccurred())
}
