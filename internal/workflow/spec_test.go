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
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestValidateWorkflowGraph(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*v1.WorkflowRunSpec)
		want   string
	}{
		{"duplicate step", func(spec *v1.WorkflowRunSpec) { spec.Steps[1].Name = "backend" }, "duplicate step"},
		{"unknown dependency", func(spec *v1.WorkflowRunSpec) { spec.Steps[1].DependsOn = []string{"missing"} }, "unknown dependency"},
		{"duplicate dependency", func(spec *v1.WorkflowRunSpec) { spec.Steps[1].DependsOn = []string{"backend", "backend"} },
			"duplicate dependency"},
		{"cycle", func(spec *v1.WorkflowRunSpec) { spec.Steps[0].DependsOn = []string{"qa"} }, "dependency cycle"},
		{"binding outside graph", func(spec *v1.WorkflowRunSpec) { spec.Steps[2].DependsOn = nil }, "outside its dependencies"},
		{"empty field", func(spec *v1.WorkflowRunSpec) { spec.Steps[2].InputsFrom["commit"] = fieldReference("frontend", "") },
			"invalid output field"},
		{"invalid gate", func(spec *v1.WorkflowRunSpec) { spec.Steps[2].SuccessWhen = "true +" }, "successWhen"},
		{"nonboolean gate", func(spec *v1.WorkflowRunSpec) { spec.Steps[2].SuccessWhen = "23" }, "evaluate to a boolean"},
		{"excessive timeout", func(spec *v1.WorkflowRunSpec) { spec.Timeout = "2h1s" }, "timeout"},
		{"two operations", func(spec *v1.WorkflowRunSpec) { spec.Steps[0].Land = &v1.WorkflowLandStep{} }, "exactly one"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := validWorkflowGraph()
			tc.change(&spec)
			if _, err := validateSpec(spec, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validateSpec() error = %v, want %q", err, tc.want)
			}
		})
	}

	graph, err := validateSpec(validWorkflowGraph(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if graph.timeout != 45*time.Minute || !graph.contracts["backend"].needsObject || !graph.contracts["frontend"].needsObject {
		t.Fatalf("graph omitted timeout or producer contracts: %+v", graph)
	}
}

func validWorkflowGraph() v1.WorkflowRunSpec {
	return v1.WorkflowRunSpec{AgentSet: "checkout", Steps: []v1.WorkflowStep{
		{Name: "backend", Agent: &v1.WorkflowAgentStep{Group: "backend", Instructions: "Implement"}},
		{Name: "frontend", DependsOn: []string{"backend"}, Agent: &v1.WorkflowAgentStep{Group: "frontend", Instructions: "Build UI"}},
		{
			Name: "qa", DependsOn: []string{"frontend"}, Agent: &v1.WorkflowAgentStep{Group: "qa", Instructions: "Test the commit"},
			InputsFrom: map[string]v1.WorkflowFieldRef{
				"commit": fieldReference("frontend", "commit"),
				"branch": fieldReference("backend", "branch"),
			},
			SuccessWhen: "output.passed == true && output.testedCommit == inputs.commit",
		},
	}}
}

func TestOutputContract(t *testing.T) {
	const schema = `{
		"$schema":"http://json-schema.org/draft-07/schema#",
		"type":"object",
		"properties":{"passed":{"type":"boolean"},"testedCommit":{"$ref":"#/definitions/sha"}},
		"required":["passed","testedCommit"],
		"definitions":{"sha":{"type":"string","minLength":2}}
	}`
	contract, err := compileContract(&v1.WorkflowStepOutput{Schema: jsonValue(schema)},
		"output.passed == true && output.testedCommit == inputs.commit", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, result, want string
	}{
		{"exact sha", `{"passed":true,"testedCommit":"ab"}`, ""},
		{"different sha", `{"passed":true,"testedCommit":"bc"}`, "successWhen returned false"},
		{"qa failure", `{"passed":false,"testedCommit":"ab"}`, "successWhen returned false"},
		{"invalid sha", `{"passed":true,"testedCommit":"a"}`, "does not match its schema"},
		{"missing sha", `{"passed":true}`, "does not match its schema"},
		{"wrong type", `{"passed":"true","testedCommit":"ab"}`, "does not match its schema"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, _, err := readAgentResult(v1.AssignmentStatus{Data: tc.result}, contract)
			if err != nil {
				t.Fatal(err)
			}
			err = contract.evaluate(map[string]any{"commit": "ab"}, value)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("evaluate() error = %v, want %q", err, tc.want)
			}
			if strings.Contains(tc.want, "false") && !errors.Is(err, errGateRejected) {
				t.Fatalf("false condition error = %v, want errGateRejected", err)
			}
		})
	}
}

func TestSchemaDoesNotLoadExternalReferences(t *testing.T) {
	raw := []byte(`{"$ref":"https://example.invalid/external.json"}`)
	if _, err := compileSchema(raw); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("compileSchema() error = %v, want external resource unavailable", err)
	}
	raw = []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema"}`)
	if _, err := compileSchema(raw); err == nil || !strings.Contains(err.Error(), "Draft-07") {
		t.Fatalf("compileSchema() error = %v, want unsupported schema version", err)
	}
}

func TestSuccessWhenEnforcesCostLimit(t *testing.T) {
	gate, err := compileGate("output.list.all(x, output.list.all(y, x == y))")
	if err != nil {
		t.Fatal(err)
	}
	items := slices.Repeat([]int{1}, 512)
	encoded, err := json.Marshal(map[string]any{"list": items})
	if err != nil {
		t.Fatal(err)
	}
	contract := stepContract{gate: gate}
	if err := contract.evaluate(nil, &apiextensionsv1.JSON{Raw: encoded}); err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Fatalf("evaluate() error = %v, want cost limit", err)
	}
}

func TestSuccessWhenCrossTypeNumericComparisons(t *testing.T) {
	for _, tc := range []struct {
		name       string
		expression string
		output     string
		wantErr    error
	}{
		{"float output vs int literal pass", "output.coverage >= 80", `{"coverage":85.5}`, nil},
		{"float output vs int literal fail", "output.coverage >= 80", `{"coverage":79.5}`, errGateRejected},
		{"int output vs float literal pass", "output.score >= 80.0", `{"score":85}`, nil},
		{"int output vs float literal equal", "output.score == 80.0", `{"score":80}`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate, err := compileGate(tc.expression)
			if err != nil {
				t.Fatal(err)
			}
			err = (stepContract{gate: gate}).evaluate(nil, jsonValue(tc.output))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("evaluate() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestReadAgentResult(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   v1.AssignmentStatus
		contract stepContract
		json     string
		text     string
		want     string
	}{
		{name: "structured takes precedence", status: v1.AssignmentStatus{Data: `{"value":"data"}`, Text: `{"value":"text"}`},
			json: `{"value":"data"}`},
		{name: "whole JSON fallback", status: v1.AssignmentStatus{Text: "\n {\"value\":1} \t"}, contract: stepContract{needsObject: true},
			json: `{"value":1}`},
		{name: "uncontracted plain text", status: v1.AssignmentStatus{Text: "Work complete"}, text: "Work complete"},
		{name: "uncontracted empty text"},
		{name: "uncontracted incomplete JSON", status: v1.AssignmentStatus{Text: "{example"}, text: "{example"},
		{name: "uncontracted whole JSON", status: v1.AssignmentStatus{Text: `{"value":1}`}, json: `{"value":1}`},
		{name: "required result is empty", status: v1.AssignmentStatus{Text: " \n"}, contract: stepContract{needsObject: true},
			want: "agent returned no result"},
		{name: "text with code fence", status: v1.AssignmentStatus{Text: "```json\n{}\n```"}, contract: stepContract{needsObject: true},
			json: `{}`},
		{name: "trailing text", status: v1.AssignmentStatus{Data: `{} explanation`}, want: "complete JSON object"},
		{name: "structured data does not strip fences", status: v1.AssignmentStatus{Data: "```json\n{}\n```"}, want: "complete JSON object"},
		{name: "uncontracted prose with embedded JSON stays plain text",
			status: v1.AssignmentStatus{Text: `Updated config {"port":8080} in README.`},
			text:   `Updated config {"port":8080} in README.`},
		{name: "duplicates", status: v1.AssignmentStatus{Data: `{"x":false,"x":true}`}, want: "duplicate field"},
		{name: "non-object", status: v1.AssignmentStatus{Data: `null`}, want: "expected a JSON object"},
		{name: "escaped structured output too large", status: v1.AssignmentStatus{Data: `{"value":"` + strings.Repeat("&", 3000) + `"}`},
			want: "agent result exceeds"},
		{name: "consumed text JSON too large", status: v1.AssignmentStatus{Text: `{"value":"` + strings.Repeat("x", maxResultBytes) + `"}`},
			contract: stepContract{needsObject: true},
			want:     "agent result exceeds"},
		{name: "escaped plain text is shortened", status: v1.AssignmentStatus{Text: strings.Repeat("&", 3000)},
			text: strings.Repeat("&", (maxResultBytes-2)/6)},
		{name: "preview retains a whole rune", status: v1.AssignmentStatus{Text: strings.Repeat("x", maxResultBytes-3) + "界"},
			text: strings.Repeat("x", maxResultBytes-3)},
		{name: "encoded text exactly at limit", status: v1.AssignmentStatus{Text: strings.Repeat("\n", (maxResultBytes-2)/2)},
			text: strings.Repeat("\n", (maxResultBytes-2)/2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, text, err := readAgentResult(tc.status, tc.contract)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("readAgentResult() error = %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var raw string
			if result != nil {
				raw = string(result.Raw)
			}
			if raw != tc.json || text != tc.text {
				t.Fatalf("readAgentResult() = (%q, %q), want (%q, %q)", raw, text, tc.json, tc.text)
			}
		})
	}
}

func TestReadAgentResultJSONExtraction(t *testing.T) {
	contract := stepContract{needsObject: true}
	for _, tc := range []struct {
		name string
		text string
		want string
		err  string
	}{
		{
			name: "raw JSON fast path with whitespace",
			text: "\n  {\"candidateBranch\":\"feat/x\",\"commit\":\"abc\"} \n",
			want: `{"candidateBranch":"feat/x","commit":"abc"}`,
		},
		{
			name: "prose preamble before raw JSON",
			text: "I have pushed branch feat/val12-schema and verified all tests.\n\n" +
				`{"candidateBranch":"feat/val12-schema","commit":"156f8c24"}`,
			want: `{"candidateBranch":"feat/val12-schema","commit":"156f8c24"}`,
		},
		{
			name: "prose before and after raw JSON",
			text: "Work complete:\n{\"passed\":true,\"score\":95}\nLet me know if you need anything else.",
			want: `{"passed":true,"score":95}`,
		},
		{
			name: "fenced json with prose before and after",
			text: "I implemented the schema.\n\n```json\n" +
				"{\n  \"candidateBranch\": \"feat/val12-schema\",\n  \"commit\": \"156f8c24\"\n}\n" +
				"```\n\nAll checks passed.",
			want: `{"candidateBranch":"feat/val12-schema","commit":"156f8c24"}`,
		},
		{
			name: "uppercase JSON fence with CRLF",
			text: "Done:\r\n```JSON\r\n{\"passed\":true}\r\n```\r\n",
			want: `{"passed":true}`,
		},
		{
			name: "unlabeled code fence",
			text: "Result:\n```\n{\"passed\":true}\n```",
			want: `{"passed":true}`,
		},
		{
			name: "tilde json fence",
			text: "Result:\n~~~json\n{\"passed\":true}\n~~~",
			want: `{"passed":true}`,
		},
		{
			name: "four-backtick fence containing triple backticks inside string",
			text: "````json\n{\"summary\":\"ran ```sh\\ngo test\\n```\",\"passed\":true}\n````",
			want: `{"summary":"ran ` + "```" + `sh\ngo test\n` + "```" + `","passed":true}`,
		},
		{
			name: "indented json fence in list",
			text: "- Output:\n  ```json\n  {\"ok\":true}\n  ```",
			want: `{"ok":true}`,
		},
		{
			name: "explicit json fence followed by unlabeled test log fence",
			text: "```json\n{\"candidateBranch\":\"feat/x\",\"commit\":\"abc\"}\n```\n\nTest log:\n```\nPASS\nok ./...\n```",
			want: `{"candidateBranch":"feat/x","commit":"abc"}`,
		},
		{
			name: "explicit json fence followed by trailing inline json mention",
			text: "```json\n{\"candidateBranch\":\"feat/x\",\"commit\":\"abc\"}\n```\n\nPreserved legacy `{\"error\":\"not found\"}` response.",
			want: `{"candidateBranch":"feat/x","commit":"abc"}`,
		},
		{
			name: "multiple json fences picks final fence",
			text: "Updated config:\n```json\n{\"port\":8080}\n```\nFinal result:\n```json\n{\"candidateBranch\":\"feat/x\",\"commit\":\"abc\"}\n```",
			want: `{"candidateBranch":"feat/x","commit":"abc"}`,
		},
		{
			name: "non-json code fence followed by raw JSON",
			text: "Updated code:\n```go\nfunc f() { _ = map[string]int{\"x\": 1} }\n```\n{\"candidateBranch\":\"feat/x\",\"commit\":\"abc\"}",
			want: `{"candidateBranch":"feat/x","commit":"abc"}`,
		},
		{
			name: "nested braces escaped quotes and backslashes in strings",
			text: `Done: {"msg":"braces } { and \"quoted }\" and trail \\","nested":{"k":"v}"}}`,
			want: `{"msg":"braces } { and \"quoted }\" and trail \\","nested":{"k":"v}"}}`,
		},
		{
			name: "prose with unmatched quote and stray brace before JSON",
			text: "Fixed escaping of \" and stray { in parser.go.\n{\"passed\":true}",
			want: `{"passed":true}`,
		},
		{
			name: "multiple raw JSON snippets picks final payload",
			text: "Initial check returned {\"passed\":false,\"score\":20}.\nAfter fixing the bug:\n{\"passed\":true,\"score\":95}",
			want: `{"passed":true,"score":95}`,
		},
		{
			name: "inline triple backtick mention does not break extraction",
			text: "Avoided ```json``` wrapping:\n{\"passed\":true}",
			want: `{"passed":true}`,
		},
		{
			name: "plain prose without any JSON",
			text: "I pushed the branch and all tests passed.",
			err:  "complete JSON object",
		},
		{
			name: "only non-json code fence with map literal",
			text: "```go\nvar m = map[string]int{\"x\": 1}\n```",
			err:  "complete JSON object",
		},
		{
			name: "truncated JSON object",
			text: "Here is the output:\n{\"branch\":\"feat/x\",\"commit\":\"abc",
			err:  "complete JSON object",
		},
		{
			name: "truncated outer JSON does not extract nested object",
			text: "Here is the output:\n{\"branch\":\"feat/x\",\"meta\":{\"ok\":true},\"commit\":\"abc",
			err:  "complete JSON object",
		},
		{
			name: "truncated outer JSON followed by prose does not extract nested object",
			text: "Here is the output:\n{\"branch\":\"feat/x\",\"meta\":{\"ok\":true}\nHope this helps!",
			err:  "complete JSON object",
		},
		{
			name: "malformed outer JSON does not extract nested object",
			text: "Here is the output:\n{\"branch\":broken,\"meta\":{\"ok\":true}}",
			err:  "complete JSON object",
		},
		{
			name: "trailing comma inside JSON",
			text: "Result:\n{\"passed\":true,}",
			err:  "complete JSON object",
		},
		{
			name: "trailing garbage inside json fence",
			text: "```json\n{\"passed\":true} extra\n```",
			err:  "complete JSON object",
		},
		{
			name: "trailing garbage inside unlabeled fence",
			text: "```\n{\"passed\":true} extra\n```",
			err:  "complete JSON object",
		},
		{
			name: "duplicate keys in prose-wrapped JSON",
			text: "Done:\n{\"x\":false,\"x\":true}",
			err:  "duplicate field",
		},
		{
			name: "duplicate keys in fenced JSON",
			text: "```json\n{\"x\":false,\"x\":true}\n```",
			err:  "duplicate field",
		},
		{
			name: "fenced JSON array rejected",
			text: "```json\n[1,2,3]\n```",
			err:  "complete JSON object",
		},
		{
			name: "fenced JSON null rejected",
			text: "```json\nnull\n```",
			err:  "expected a JSON object",
		},
		{
			name: "empty json fence rejected",
			text: "```json\n```",
			err:  "complete JSON object",
		},
		{
			name: "earlier valid JSON followed by malformed final JSON rejected",
			text: "First check: {\"ok\":true}.\nFinal output:\n{\"passed\":broken}",
			err:  "complete JSON object",
		},
		{
			name: "earlier valid JSON followed by truncated final JSON rejected",
			text: "First check: {\"ok\":true}.\nFinal output:\n{\"passed\":true",
			err:  "complete JSON object",
		},
		{
			name: "invalid UTF-8 rejected",
			text: "Done:\xff{\"ok\":true}",
			err:  "invalid UTF-8",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, plain, err := readAgentResult(v1.AssignmentStatus{Text: tc.text}, contract)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("readAgentResult() error = %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatalf("readAgentResult() unexpected error: %v", err)
			}
			if plain != "" {
				t.Fatalf("readAgentResult() text = %q, want empty", plain)
			}
			if result == nil || string(result.Raw) != tc.want {
				t.Fatalf("readAgentResult() = %v, want %q", result, tc.want)
			}
		})
	}
}

func TestOutputContractWithExtractedTextJSON(t *testing.T) {
	const schema = `{
		"$schema":"http://json-schema.org/draft-07/schema#",
		"type":"object",
		"properties":{"passed":{"type":"boolean"},"testedCommit":{"type":"string","minLength":2}},
		"required":["passed","testedCommit"],
		"additionalProperties":false
	}`
	contract, err := compileContract(&v1.WorkflowStepOutput{Schema: jsonValue(schema)},
		"output.passed == true && output.testedCommit == inputs.commit", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		text      string
		wantRead  string
		wantEval  string
		wantGate  bool
		wantSaved string
	}{
		{
			name:      "prose preamble passes schema and gate",
			text:      "I pushed the fix and ran all tests.\n\n{\"passed\":true,\"testedCommit\":\"ab\"}",
			wantSaved: `{"passed":true,"testedCommit":"ab"}`,
		},
		{
			name:      "fenced JSON passes schema and gate",
			text:      "All checks passed:\n```json\n{\"passed\": true, \"testedCommit\": \"ab\"}\n```",
			wantSaved: `{"passed":true,"testedCommit":"ab"}`,
		},
		{
			name:      "fenced JSON missing required field rejected by schema",
			text:      "Done:\n```json\n{\"passed\":true}\n```",
			wantEval:  "does not match its schema",
			wantSaved: `{"passed":true}`,
		},
		{
			name:      "prose JSON with additional property rejected by schema",
			text:      "Done: {\"passed\":true,\"testedCommit\":\"ab\",\"extra\":1}",
			wantEval:  "does not match its schema",
			wantSaved: `{"passed":true,"testedCommit":"ab","extra":1}`,
		},
		{
			name:      "fenced JSON failing gate rejected with errGateRejected",
			text:      "```json\n{\"passed\":false,\"testedCommit\":\"ab\"}\n```",
			wantEval:  "successWhen returned false",
			wantGate:  true,
			wantSaved: `{"passed":false,"testedCommit":"ab"}`,
		},
		{
			name:     "truncated fenced JSON rejected before schema evaluation",
			text:     "```json\n{\"passed\":true,\"testedCommit\":\"ab\n```",
			wantRead: "complete JSON object",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, _, err := readAgentResult(v1.AssignmentStatus{Text: tc.text}, contract)
			if tc.wantRead != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantRead) {
					t.Fatalf("readAgentResult() error = %v, want %q", err, tc.wantRead)
				}
				return
			}
			if err != nil {
				t.Fatalf("readAgentResult() unexpected error: %v", err)
			}
			if value == nil || string(value.Raw) != tc.wantSaved {
				t.Fatalf("readAgentResult() = %v, want %q", value, tc.wantSaved)
			}
			err = contract.evaluate(map[string]any{"commit": "ab"}, value)
			if tc.wantEval == "" && err != nil || tc.wantEval != "" && (err == nil || !strings.Contains(err.Error(), tc.wantEval)) {
				t.Fatalf("evaluate() error = %v, want %q", err, tc.wantEval)
			}
			if tc.wantGate && !errors.Is(err, errGateRejected) {
				t.Fatalf("evaluate() error = %v, want errGateRejected", err)
			}
		})
	}
}

func TestResolvePlannerPathsAndLandingSelectors(t *testing.T) {
	commit := strings.Repeat("a", 40)
	statuses := []v1.WorkflowStepStatus{
		{Name: "plan", Phase: v1.WorkflowStepSucceeded, Output: jsonValue(`{"directoryReads":["docs/**"],"directoryWrites":["lib/**"]}`)},
		{Name: "frontend", Phase: v1.WorkflowStepSucceeded, Output: jsonValue(`{"pushedTo":"kslip/unique"}`)},
		{Name: "qa", Phase: v1.WorkflowStepSucceeded, Output: jsonValue(`{"testedCommit":"` + commit + `"}`)},
	}
	step := v1.WorkflowStep{Name: "publish", Land: &v1.WorkflowLandStep{
		Repository: "https://github.com/acme/checkout.git", TargetBranch: "main",
		CandidateBranch: fieldReference("frontend", "pushedTo"), Commit: fieldReference("qa", "testedCommit"),
		ReadsFrom: new(fieldReference("plan", "directoryReads")), WritesFrom: new(fieldReference("plan", "directoryWrites")),
	}}
	got, err := resolveLand(step, statuses)
	if err != nil {
		t.Fatal(err)
	}
	if got.repositoryKey != "github.com/acme/checkout" || got.candidateBranch != "kslip/unique" || got.commit != commit ||
		!slices.Equal(got.reads, []v1.PathPattern{"docs/**"}) || !slices.Equal(got.writes, []v1.PathPattern{"lib/**"}) {
		t.Fatalf("resolved landing = %+v", got)
	}
	statuses[0].Output = jsonValue(`{"directoryReads":[],"directoryWrites":[false]}`)
	if _, err := resolveLand(step, statuses); err == nil || !strings.Contains(err.Error(), "must be a string") {
		t.Fatalf("resolveLand() error = %v, want path type mismatch", err)
	}
	statuses[0].Output = jsonValue(`{"directoryReads":[],"directoryWrites":[]}`)
	if _, err := resolveLand(step, statuses); err == nil || !strings.Contains(err.Error(), "write paths") {
		t.Fatalf("resolveLand() error = %v, want nonempty write paths", err)
	}
}

func TestValidateGenericVerifyStep(t *testing.T) {
	base := func() v1.WorkflowRunSpec {
		return v1.WorkflowRunSpec{
			AgentSet: "sre",
			Steps: []v1.WorkflowStep{
				{Name: "collect", Agent: &v1.WorkflowAgentStep{Group: "observer", Instructions: "Collect"}},
				{
					Name:       "probe",
					DependsOn:  []string{"collect"},
					InputsFrom: map[string]v1.WorkflowFieldRef{"endpoint": fieldReference("collect", "endpoint")},
					Verify: &v1.WorkflowVerifyStep{
						Verifier: "slo-probe",
						Params:   map[string]string{"service": "checkout"},
					},
				},
			},
		}
	}

	graph, err := validateSpec(base(), nil)
	if err != nil {
		t.Fatalf("valid non-git verify rejected: %v", err)
	}
	if !graph.contracts["collect"].needsObject {
		t.Fatalf("collect should require JSON object output for verify inputsFrom")
	}

	for _, tc := range []struct {
		name   string
		mutate func(*v1.WorkflowRunSpec)
		want   string
	}{
		{
			"branch without commit",
			func(s *v1.WorkflowRunSpec) { s.Steps[1].Verify.CandidateBranch = new(fieldReference("collect", "b")) },
			"set together",
		},
		{
			"candidate verify without repositoryLease",
			func(s *v1.WorkflowRunSpec) {
				s.Steps[1].Verify.CandidateBranch = new(fieldReference("collect", "b"))
				s.Steps[1].Verify.Commit = new(fieldReference("collect", "c"))
			},
			"repositoryLease",
		},
		{
			"duplicate key in params and inputsFrom",
			func(s *v1.WorkflowRunSpec) { s.Steps[1].Verify.Params["endpoint"] = "https://dup" },
			"both params and inputsFrom",
		},
		{
			"invalid param key",
			func(s *v1.WorkflowRunSpec) { s.Steps[1].Verify.Params["bad-key"] = "x" },
			"verify param name",
		},
		{
			"land referencing non-candidate verify",
			func(s *v1.WorkflowRunSpec) {
				s.RepositoryLease = &v1.WorkflowRepositoryLease{
					Repository: "https://github.com/acme/app.git", TargetBranch: "main", Writes: []v1.PathPattern{"**"},
				}
				s.Steps = append(s.Steps, v1.WorkflowStep{
					Name:      "land",
					DependsOn: []string{"probe"},
					Land: &v1.WorkflowLandStep{
						Verification:    "probe",
						Repository:      "https://github.com/acme/app.git",
						TargetBranch:    "main",
						CandidateBranch: fieldReference("collect", "b"),
						Commit:          fieldReference("collect", "c"),
					},
				})
			},
			"candidate verify dependency",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := base()
			tc.mutate(&spec)
			if _, err := validateSpec(spec, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validateSpec() error = %v, want %q", err, tc.want)
			}
		})
	}
}

func fieldReference(step, field string) v1.WorkflowFieldRef {
	return v1.WorkflowFieldRef{Step: step, Field: field}
}

func jsonValue(raw string) *apiextensionsv1.JSON {
	return &apiextensionsv1.JSON{Raw: []byte(raw)}
}
