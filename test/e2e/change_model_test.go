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
	"strings"
)

const gitSuccess = "slipway-git-ok"

func (s *changeScript) serve(m *model, w http.ResponseWriter, r *http.Request, request chatRequest, prompt string) bool {
	if !strings.Contains(prompt, s.url) {
		return false
	}
	switch {
	case strings.HasPrefix(prompt, "Plan this change"):
		if !strings.Contains(prompt, s.request) || !strings.Contains(string(request.ResponseFormat), "json_schema") {
			m.scriptError(w, "the planner did not request the installed JSON schema")
			return true
		}
		plan := fmt.Sprintf(`{"tasks":[{"instructions":%q,"writes":["docs/**"],"reads":[]},`+
			`{"instructions":%q,"writes":["docs/**"],"reads":[]}]}`, changeFirstTask, changeSecondTask)
		m.record("planner returns two overlapping tasks")
		writeCompletion(w, request.Stream, map[string]any{"content": plan}, "stop")
	case strings.HasPrefix(prompt, "Build this task"), strings.HasPrefix(prompt, "Rebase this task"):
		s.build(m, w, r, request, prompt)
	default:
		m.scriptError(w, fmt.Sprintf("unexpected change prompt %q", prompt))
	}
	return true
}

// build sends one bash tool call per assignment and waits for the result.
// The rebase can restore a checkout from the pushed work in a new Session.
func (s *changeScript) build(m *model, w http.ResponseWriter, r *http.Request, request chatRequest, prompt string) {
	branch := promptField(prompt, "Task branch")
	if !strings.HasPrefix(branch, "slipway/") || promptField(prompt, "Base branch") != changeBase {
		m.scriptError(w, fmt.Sprintf("unexpected branch in %q", prompt))
		return
	}
	isRebase := strings.HasPrefix(prompt, "Rebase this task")
	isFirst := strings.HasSuffix(branch, "-01")
	if !isRebase {
		want := changeSecondTask
		if isFirst {
			want = changeFirstTask
		}
		if !strings.HasSuffix(prompt, "Instructions:\n"+want) {
			m.scriptError(w, fmt.Sprintf("unexpected instructions for %s", branch))
			return
		}
	}
	directory := shellWord("build-" + strings.TrimPrefix(branch, "slipway/"))
	operation := "build"
	command := buildCommand(s.url, directory, branch, isFirst)
	if isRebase {
		operation = "rebase"
		command = rebaseCommand(s.url, directory, branch, promptField(prompt, "Base commit"))
	}
	id := "call_slipway_" + operation
	for _, message := range request.Messages {
		if message.Role != "tool" || message.ToolCallID != id {
			continue
		}
		if !strings.Contains(string(message.Content), gitSuccess) {
			m.scriptError(w, fmt.Sprintf("%s %s failed: %s", operation, branch, message.Content))
			return
		}
		if isFirst && !isRebase {
			s.arriveOnce.Do(func() { close(s.first) })
			select {
			case <-s.release:
			case <-r.Context().Done():
				return
			}
		}
		m.record(operation + " completed for " + branch)
		writeCompletion(w, request.Stream, map[string]any{"content": "Pushed " + branch}, "stop")
		return
	}

	m.record(operation + " " + branch)
	writeBashCall(w, request.Stream, id, command)
}

func promptField(prompt, key string) string {
	for line := range strings.SplitSeq(prompt, "\n") {
		if value, ok := strings.CutPrefix(line, key+": "); ok {
			return value
		}
	}
	return ""
}

func buildCommand(repository, directory, branch string, first bool) string {
	path, text, message := "docs/second.md", "Second change", changeSecondTask
	if first {
		path, text, message = "docs/first.md", "First change", changeFirstTask
	}
	return fmt.Sprintf(`set -eu
git clone --branch %s %s %s
cd %s
git config user.name "Slipway Test"
git config user.email slipway@example.com
git switch -c %s
mkdir -p docs
echo %s > %s
git add -- %s
git commit -m %s
git push origin %s
echo %s`, shellWord(changeBase), shellWord(repository), directory, directory, shellWord(branch),
		shellWord(text), path, path, shellWord(message), shellWord("HEAD:refs/heads/"+branch), gitSuccess)
}

func rebaseCommand(repository, directory, branch, baseCommit string) string {
	return fmt.Sprintf(`set -eu
if [ ! -d %s/.git ]; then git clone --branch %s %s %s; fi
cd %s
git config user.name "Slipway Test"
git config user.email slipway@example.com
git fetch origin %s
git rebase %s
git push --force-with-lease origin %s
echo %s`, directory, shellWord(branch), shellWord(repository), directory, directory,
		shellWord(changeBase), shellWord(baseCommit), shellWord("HEAD:refs/heads/"+branch), gitSuccess)
}

// shellWord quotes one argument to the bash command executed in the test seat.
func shellWord(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

func writeBashCall(w http.ResponseWriter, stream bool, id, command string) {
	arguments, _ := json.Marshal(map[string]string{"command": command})
	call := map[string]any{
		"id": id, "type": "function",
		"function": map[string]string{"name": "bash", "arguments": string(arguments)},
	}
	if stream {
		call["index"] = 0
	}
	writeCompletion(w, stream, map[string]any{"tool_calls": []any{call}}, "tool_calls")
}

func (m *model) scriptError(w http.ResponseWriter, message string) {
	m.record(message)
	http.Error(w, message, http.StatusBadRequest)
}
