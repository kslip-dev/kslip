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

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fakeGitHubState struct {
	prState       string
	draft         bool
	headSHA       string
	reviews       []map[string]any
	reviewPages   [][]map[string]any
	checkRuns     []map[string]any
	checkRunPages [][]map[string]any
	statusState   string
	statusCount   int
	injectFailure int
	externalLink  string
}

func startFakeGitHub(t *testing.T, state *fakeGitHubState) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if state.injectFailure != 0 {
			http.Error(w, "upstream unavailable", state.injectFailure)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		page := 1
		if raw := r.URL.Query().Get("page"); raw == "2" {
			page = 2
		}
		switch r.URL.Path {
		case "/repos/acme/checkout/pulls/42":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": state.prState,
				"draft": state.draft,
				"head":  map[string]any{"sha": state.headSHA},
			})
		case "/repos/acme/checkout/pulls/42/reviews":
			if len(state.reviewPages) > 0 {
				if page < len(state.reviewPages) {
					next := srv.URL + r.URL.Path + "?per_page=100&page=2"
					if state.externalLink != "" {
						next = state.externalLink
					}
					w.Header().Set("Link", `<`+next+`>; rel="next"`)
				}
				_ = json.NewEncoder(w).Encode(state.reviewPages[page-1])
				return
			}
			_ = json.NewEncoder(w).Encode(state.reviews)
		case "/repos/acme/checkout/commits/" + state.headSHA + "/check-runs":
			if len(state.checkRunPages) > 0 {
				if page < len(state.checkRunPages) {
					w.Header().Set("Link", `<`+srv.URL+r.URL.Path+`?per_page=100&page=2>; rel="next"`)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"check_runs": state.checkRunPages[page-1]})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"check_runs": state.checkRuns})
		case "/repos/acme/checkout/commits/" + state.headSHA + "/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":       state.statusState,
				"total_count": state.statusCount,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestPRGateVerifierOutcomes(t *testing.T) {
	headSHA := strings.Repeat("a", 40)
	olderSHA := strings.Repeat("b", 40)

	cases := []struct {
		name     string
		state    fakeGitHubState
		wantCode int
		wantDiag string
	}{
		{
			name: "human approved with passing checks passes",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "CHANGES_REQUESTED", "commit_id": olderSHA, "user": map[string]any{"login": "alice", "type": "User"}},
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				checkRuns:   []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
				statusState: "success",
				statusCount: 1,
			},
			wantCode: exitPassed,
		},
		{
			name: "unapproved PR rejects",
			state: fakeGitHubState{
				prState:   "open",
				headSHA:   headSHA,
				reviews:   []map[string]any{},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitRejected,
			wantDiag: "0 human approval(s)",
		},
		{
			name: "bot and excluded author approvals do not count",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "kslip-bot", "type": "User"}},
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "ci-app[bot]", "type": "Bot"}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitRejected,
			wantDiag: "0 human approval(s)",
		},
		{
			name: "active changes requested blocks even when another reviewer approved",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
					{"state": "CHANGES_REQUESTED", "commit_id": headSHA, "user": map[string]any{"login": "bob", "type": "User"}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitRejected,
			wantDiag: "active changes requested by bob",
		},
		{
			name: "approval on stale commit does not satisfy current headSha",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": olderSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitRejected,
			wantDiag: "0 human approval(s)",
		},
		{
			name: "draft PR rejects",
			state: fakeGitHubState{
				prState: "open",
				draft:   true,
				headSHA: headSHA,
			},
			wantCode: exitRejected,
			wantDiag: "still a draft",
		},
		{
			name: "failing check run rejects",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				checkRuns: []map[string]any{{"name": "unit-tests", "status": "completed", "conclusion": "failure"}},
			},
			wantCode: exitRejected,
			wantDiag: `check run "unit-tests" concluded with "failure"`,
		},
		{
			name: "upstream 503 returns infrastructure error",
			state: fakeGitHubState{
				injectFailure: http.StatusServiceUnavailable,
			},
			wantCode: exitInfra,
		},
		{
			name: "dismissed later review does not erase earlier active changes requested",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
					{"state": "CHANGES_REQUESTED", "commit_id": headSHA, "user": map[string]any{"login": "bob", "type": "User"}},
					{"state": "DISMISSED", "commit_id": headSHA, "user": map[string]any{"login": "bob", "type": "User"}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitRejected,
			wantDiag: "active changes requested by bob",
		},
		{
			name: "dismissed later review does not revoke earlier active approval",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
					{"state": "DISMISSED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitPassed,
		},
		{
			name: "paginated reviews catch changes requested on page 2",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviewPages: [][]map[string]any{
					{{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}}},
					{{"state": "CHANGES_REQUESTED", "commit_id": headSHA, "user": map[string]any{"login": "bob", "type": "User"}}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "completed", "conclusion": "success"}},
			},
			wantCode: exitRejected,
			wantDiag: "active changes requested by bob",
		},
		{
			name: "paginated check runs catch failure on page 2",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				checkRunPages: [][]map[string]any{
					{{"name": "lint", "status": "completed", "conclusion": "success"}},
					{{"name": "e2e", "status": "completed", "conclusion": "failure"}},
				},
			},
			wantCode: exitRejected,
			wantDiag: `check run "e2e" concluded with "failure"`,
		},
		{
			name: "cross-origin pagination link returns infrastructure error",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviewPages: [][]map[string]any{
					{{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}}},
					{},
				},
				externalLink: "https://evil.example.com/reviews?page=2",
			},
			wantCode: exitInfra,
		},
		{
			name: "in-progress check run rejects",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				checkRuns: []map[string]any{{"name": "ci", "status": "in_progress", "conclusion": ""}},
			},
			wantCode: exitRejected,
			wantDiag: `check run "ci" is "in_progress"`,
		},
		{
			name: "failing combined commit status rejects",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
				statusState: "failure",
				statusCount: 1,
			},
			wantCode: exitRejected,
			wantDiag: `combined commit status is "failure"`,
		},
		{
			name: "no check runs or commit statuses rejects",
			state: fakeGitHubState{
				prState: "open",
				headSHA: headSHA,
				reviews: []map[string]any{
					{"state": "APPROVED", "commit_id": headSHA, "user": map[string]any{"login": "alice", "type": "User"}},
				},
			},
			wantCode: exitRejected,
			wantDiag: "no passing check runs or commit statuses",
		},
		{
			name: "not found returns rejected",
			state: fakeGitHubState{
				injectFailure: http.StatusNotFound,
			},
			wantCode: exitRejected,
			wantDiag: "github resource not found",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startFakeGitHub(t, &tc.state)
			termLog := filepath.Join(t.TempDir(), "termination-log")
			env := map[string]string{
				"KSLIP_PARAM_API_BASE":       srv.URL,
				"KSLIP_PARAM_REPOSITORY":     "acme/checkout",
				"KSLIP_PARAM_PR_NUMBER":      "42",
				"KSLIP_PARAM_HEAD_SHA":       headSHA,
				"KSLIP_PARAM_MIN_APPROVALS":  "1",
				"KSLIP_PARAM_REQUIRE_CHECKS": "true",
				"KSLIP_PARAM_EXCLUDE_AUTHOR": "kslip-bot",
				"TERMINATION_LOG_PATH":       termLog,
			}
			got := run(context.Background(), func(k string) string { return env[k] }, srv.Client())
			if got != tc.wantCode {
				t.Fatalf("run() = %d, want %d", got, tc.wantCode)
			}
			if tc.wantDiag != "" {
				raw, err := os.ReadFile(termLog)
				if err != nil {
					t.Fatalf("read termination log: %v", err)
				}
				if !strings.Contains(string(raw), tc.wantDiag) {
					t.Fatalf("termination log = %q, want substring %q", string(raw), tc.wantDiag)
				}
			}
		})
	}
}
