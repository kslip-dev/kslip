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
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
)

// answers maps a question to what the model replies when the question is the
// latest user message of a conversation.
var answers = map[string]string{
	"What is 2+2?":         "The answer is 4.",
	"What is 3+3?":         "The answer is 6.",
	firstDispatchQuestion:  "The answer is 8.",
	secondDispatchQuestion: "The answer is 10.",
}

const modelName = "gpt-4.1-mini"

// model is a deterministic stand-in for an OpenAI-compatible model. It serves
// the chat completions endpoint, streaming or not, as the caller asks.
type model struct {
	listener net.Listener
	server   *http.Server

	mu       sync.Mutex
	requests []string
	paused   *pausedAnswer
	change   *changeScript
	workflow *workflowScript
}

type pausedAnswer struct {
	question string
	arrive   func()
	release  <-chan struct{}
}

// pauseAnswer holds a reply until the test releases it, allowing the test to
// send more work while the task that asked the question is still running.
func (m *model) pauseAnswer(question string) (<-chan struct{}, func()) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	m.mu.Lock()
	m.paused = &pausedAnswer{question: question, arrive: sync.OnceFunc(func() { close(arrived) }), release: release}
	m.mu.Unlock()
	return arrived, sync.OnceFunc(func() {
		m.mu.Lock()
		m.paused = nil
		m.mu.Unlock()
		close(release)
	})
}

// startModel serves the model on every interface, on a port of its own.
func startModel() (*model, error) {
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		return nil, err
	}
	m := &model{listener: listener}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", m.complete)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		m.record(r.Method + " " + r.URL.Path + ": no such endpoint")
		http.NotFound(w, r)
	})
	m.server = &http.Server{Handler: mux}
	go func() { _ = m.server.Serve(listener) }()
	return m, nil
}

func (m *model) stop() {
	_ = m.server.Close()
}

func (m *model) port() int {
	return m.listener.Addr().(*net.TCPAddr).Port
}

// log returns what the model was asked, for a failing test to print.
func (m *model) log() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.requests) == 0 {
		return "the model received no requests"
	}
	return "the model received:\n  " + strings.Join(m.requests, "\n  ")
}

func (m *model) record(entry string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, entry)
}

// chatRequest is the part of a chat completions request the model reads.
type chatRequest struct {
	Stream         bool            `json:"stream"`
	ResponseFormat json.RawMessage `json:"response_format"`
	Messages       []struct {
		Role       string          `json:"role"`
		Content    json.RawMessage `json:"content"`
		ToolCallID string          `json:"tool_call_id"`
	} `json:"messages"`
}

// latestUserText returns the text of the last user message, whose content is
// a string or a list of typed parts.
func (r chatRequest) latestUserText() string {
	for _, message := range slices.Backward(r.Messages) {
		if message.Role != "user" {
			continue
		}
		var plain string
		if json.Unmarshal(message.Content, &plain) == nil {
			return plain
		}
		var parts []struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(message.Content, &parts) == nil {
			var text []string
			for _, part := range parts {
				text = append(text, part.Text)
			}
			return strings.Join(text, "\n")
		}
		return string(message.Content)
	}
	return ""
}

func (m *model) complete(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var request chatRequest
	if err := json.Unmarshal(body, &request); err != nil {
		m.record("unreadable request: " + err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	question := request.latestUserText()
	m.mu.Lock()
	change := m.change
	workflow := m.workflow
	m.mu.Unlock()
	if change != nil && change.serve(m, w, r, request, question) {
		return
	}
	if workflow != nil && workflow.serve(m, w, request, question) {
		return
	}
	answer := ""
	for known, reply := range answers {
		if strings.Contains(question, known) {
			answer = reply
		}
	}
	if answer == "" {
		m.record(fmt.Sprintf("unknown question %q", question))
		http.Error(w, fmt.Sprintf("no answer for %q", question), http.StatusNotFound)
		return
	}
	m.record(fmt.Sprintf("%q (stream=%t) -> %q", question, request.Stream, answer))

	m.mu.Lock()
	paused := m.paused
	m.mu.Unlock()
	if paused != nil && strings.Contains(question, paused.question) {
		paused.arrive()
		select {
		case <-paused.release:
		case <-r.Context().Done():
			return
		}
	}

	writeCompletion(w, request.Stream, map[string]any{"content": answer}, "stop")
}

func writeCompletion(w http.ResponseWriter, stream bool, payload map[string]any, reason string) {
	if !stream {
		w.Header().Set("Content-Type", "application/json")
		payload["role"] = "assistant"
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "chatcmpl-slipway-e2e", "object": "chat.completion", "created": 1, "model": modelName,
			"choices": []any{map[string]any{
				"index": 0, "finish_reason": reason, "message": payload,
			}},
			"usage": map[string]any{"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
		})
		return
	}

	// A stream is a role chunk, a message delta, a finish chunk and a
	// terminator, each a server-sent event.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	flusher, _ := w.(http.Flusher)
	chunk := func(delta map[string]any, finish any) {
		data, _ := json.Marshal(map[string]any{
			"id": "chatcmpl-slipway-e2e", "object": "chat.completion.chunk", "created": 1, "model": modelName,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
		if flusher != nil {
			flusher.Flush()
		}
	}
	chunk(map[string]any{"role": "assistant", "content": ""}, nil)
	chunk(payload, nil)
	chunk(map[string]any{}, reason)
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}
