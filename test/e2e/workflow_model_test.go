//go:build e2e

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

package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
)

type workflowScript struct {
	repository string
	seed       string
	result     string
}

type workflowContext struct {
	Run struct {
		UID string `json:"uid"`
	} `json:"run"`
	Inputs struct {
		Documents []struct {
			SourceURI string `json:"sourceURI"`
			Excerpt   string `json:"excerpt"`
		} `json:"documents"`
		CandidateBranch string `json:"candidateBranch"`
		Revision        string `json:"revision"`
		CandidateCommit string `json:"candidateCommit"`
	} `json:"inputs"`
}

var workflowToolCommit = regexp.MustCompile(gitSuccess + ` ([0-9a-f]{40})`)

func (s *workflowScript) serve(m *model, w http.ResponseWriter, request chatRequest, prompt string) bool {
	role, rest, found := strings.Cut(strings.TrimPrefix(prompt, "workflow-e2e "), " ")
	if !found || !strings.HasPrefix(prompt, "workflow-e2e ") || !strings.HasPrefix(rest, s.repository) {
		return false
	}
	_, contextJSON, _ := strings.Cut(rest, "\n\nWorkflow context (JSON):\n")
	var inputs workflowContext
	if err := json.Unmarshal([]byte(contextJSON), &inputs); err != nil || inputs.Run.UID == "" {
		m.scriptError(w, fmt.Sprintf("invalid workflow context: %s (%v)", contextJSON, err))
		return true
	}
	if role == "retriever" {
		m.record("retriever returns rounding context")
		reply := fmt.Sprintf(`{"documents":[{"sourceURI":%q,"excerpt":%q}]}`, workflowURI, workflowExcerpt)
		writeCompletion(w, request.Stream, map[string]any{"content": reply}, "stop")
		return true
	}
	s.git(m, w, request, role, inputs)
	return true
}

func (s *workflowScript) git(m *model, w http.ResponseWriter, request chatRequest, role string, inputs workflowContext) {
	branch := "slipway/" + inputs.Run.UID
	id := "call_slipway_" + role + "_" + strings.ReplaceAll(inputs.Run.UID, "-", "")
	for _, message := range request.Messages {
		if message.Role != "tool" || message.ToolCallID != id {
			continue
		}
		commit := workflowToolCommit.FindStringSubmatch(string(message.Content))
		if commit == nil {
			m.scriptError(w, fmt.Sprintf("%s failed: %s", role, message.Content))
			return
		}
		if role == "qa" && commit[1] != inputs.Inputs.CandidateCommit {
			m.scriptError(w, fmt.Sprintf("QA ran on %s instead of %s", commit[1], inputs.Inputs.CandidateCommit))
			return
		}
		m.record(fmt.Sprintf("%s completed work at %s", role, commit[1]))
		reply := s.resultAt(role, branch, commit[1])
		writeCompletion(w, request.Stream, map[string]any{"content": reply}, "stop")
		return
	}

	command, err := s.gitCommand(role, branch, inputs)
	if err != nil {
		m.scriptError(w, err.Error())
		return
	}
	m.record("workflow " + role + " uses " + branch)
	writeBashCall(w, request.Stream, id, command)
}

func (s *workflowScript) resultAt(role, branch, commit string) string {
	if role != "qa" {
		return fmt.Sprintf(`{"candidateBranch":%q,"commit":%q}`, branch, commit)
	}
	if s.result == "wrong-sha" {
		commit = s.seed
	}
	return fmt.Sprintf(`{"passed":%t,"testedCommit":%q}`, s.result != "false", commit)
}

func (s *workflowScript) gitCommand(role, branch string, context workflowContext) (string, error) {
	directory := shellWord("flow-" + context.Run.UID)
	inputs := context.Inputs
	if role == "backend" {
		docs := inputs.Documents
		if len(docs) != 1 || docs[0].SourceURI != workflowURI || docs[0].Excerpt != workflowExcerpt {
			return "", fmt.Errorf("backend received unexpected retrieved documents: %+v", docs)
		}
		return workflowCheckout(s.repository, directory, changeBase) +
			"\ngit switch -c " + shellWord(branch) + "\nmkdir -p docs\n" +
			workflowCommit("docs/back.txt", docs[0].Excerpt, branch), nil
	}
	if inputs.CandidateBranch != branch {
		return "", fmt.Errorf("%s received candidate branch %q, expected %q", role, inputs.CandidateBranch, branch)
	}
	checkout := workflowCheckout(s.repository, directory, branch)
	switch role {
	case "frontend":
		return checkout + "\ntest \"$(git rev-parse HEAD)\" = " + shellWord(inputs.Revision) + "\n" +
			workflowCommit("docs/front.txt", "Checkout displays the rounded total.", branch), nil
	case "qa":
		return checkout + "\ngit checkout --detach " + shellWord(inputs.CandidateCommit) +
			"\ngrep -Fx -- " + shellWord(workflowExcerpt) + " docs/back.txt" +
			"\ngrep -Fx -- 'Checkout displays the rounded total.' docs/front.txt" + workflowPrintCommit, nil
	default:
		return "", fmt.Errorf("unexpected workflow prompt for %q", role)
	}
}

func workflowCheckout(repository, directory, branch string) string {
	return fmt.Sprintf(`set -eu
rm -rf -- %s
git clone --branch %s %s %s
cd %s
git config user.name "Slipway Test"
git config user.email slipway@example.com`, directory, shellWord(branch), shellWord(repository), directory, directory)
}

const workflowPrintCommit = "\necho " + gitSuccess + " \"$(git rev-parse HEAD)\""

func workflowCommit(path, content, branch string) string {
	return fmt.Sprintf(`printf '%%s\n' %s > %s
git add -- %s
git commit -m %s
git push origin %s`, shellWord(content), shellWord(path), shellWord(path),
		shellWord("Update "+path), shellWord("HEAD:refs/heads/"+branch)) + workflowPrintCommit
}
