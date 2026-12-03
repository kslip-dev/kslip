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

// Command pr-gate verifies that a GitHub pull request is open, pinned to an
// expected head commit, approved by non-bot human reviewers without active
// change requests, and passing commit checks. It follows the kslip Verifier
// Job exit contract: 0 = passed, 1 = rejected (with /dev/termination-log
// diagnostic), 2 = infrastructure or configuration error.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	exitPassed    = 0
	exitRejected  = 1
	exitInfra     = 2
	maxBodyBytes  = 2 << 20
	maxPages      = 50
	requestWindow = 30 * time.Second
)

type config struct {
	apiBase         string
	owner           string
	repo            string
	prNumber        int
	headSHA         string
	minApprovals    int
	requireChecks   bool
	excludedAuthors map[string]bool
	terminationLog  string
}

type verdictError struct {
	code int
	msg  string
}

func (e verdictError) Error() string { return e.msg }

func rejectf(format string, args ...any) error {
	return verdictError{code: exitRejected, msg: fmt.Sprintf(format, args...)}
}

func infraf(format string, args ...any) error {
	return verdictError{code: exitInfra, msg: fmt.Sprintf(format, args...)}
}

type pullRequest struct {
	State string `json:"state"`
	Draft bool   `json:"draft"`
	Head  struct {
		SHA string `json:"sha"`
	} `json:"head"`
}

type pullReview struct {
	State    string `json:"state"`
	CommitID string `json:"commit_id"`
	User     struct {
		Login string `json:"login"`
		Type  string `json:"type"`
	} `json:"user"`
}

type checkRunsResponse struct {
	CheckRuns []struct {
		Name       string `json:"name"`
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	} `json:"check_runs"`
}

type commitStatusResponse struct {
	State      string `json:"state"`
	TotalCount int    `json:"total_count"`
}

func main() {
	code := run(context.Background(), os.Getenv, &http.Client{Timeout: requestWindow})
	os.Exit(code)
}

func run(ctx context.Context, getenv func(string) string, httpClient *http.Client) int {
	cfg, err := loadConfig(getenv)
	if err != nil {
		return reportResult(cfg.terminationLog, err)
	}
	err = verifyPullRequest(ctx, cfg, httpClient)
	return reportResult(cfg.terminationLog, err)
}

func reportResult(termPath string, err error) int {
	if err == nil {
		return exitPassed
	}
	code := exitInfra
	if verdict, ok := errors.AsType[verdictError](err); ok {
		code = verdict.code
	}
	msg := strings.TrimSpace(err.Error())
	_, _ = fmt.Fprintln(os.Stderr, msg)
	if code == exitRejected && termPath != "" {
		_ = os.WriteFile(termPath, []byte(msg+"\n"), 0o600)
	}
	return code
}

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		apiBase:         strings.TrimRight(strings.TrimSpace(getenv("KSLIP_PARAM_API_BASE")), "/"),
		minApprovals:    1,
		requireChecks:   true,
		excludedAuthors: map[string]bool{},
		terminationLog:  strings.TrimSpace(getenv("TERMINATION_LOG_PATH")),
	}
	if cfg.terminationLog == "" {
		cfg.terminationLog = "/dev/termination-log"
	}
	if cfg.apiBase == "" {
		cfg.apiBase = "https://api.github.com"
	}
	parsed, err := url.Parse(cfg.apiBase)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return cfg, infraf("invalid KSLIP_PARAM_API_BASE %q", cfg.apiBase)
	}

	repo := strings.TrimSpace(getenv("KSLIP_PARAM_REPOSITORY"))
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return cfg, infraf("KSLIP_PARAM_REPOSITORY must be owner/repo, got %q", repo)
	}
	cfg.owner, cfg.repo = owner, name

	prRaw := strings.TrimSpace(getenv("KSLIP_PARAM_PR_NUMBER"))
	prNum, err := strconv.Atoi(prRaw)
	if err != nil || prNum <= 0 {
		return cfg, infraf("KSLIP_PARAM_PR_NUMBER must be a positive integer, got %q", prRaw)
	}
	cfg.prNumber = prNum

	cfg.headSHA = strings.TrimSpace(getenv("KSLIP_PARAM_HEAD_SHA"))
	if cfg.headSHA == "" {
		cfg.headSHA = strings.TrimSpace(getenv("KSLIP_INPUT_HEADSHA"))
	}
	if !isHexSHA(cfg.headSHA) {
		return cfg, rejectf("expected a full lowercase hex commit SHA, got %q", cfg.headSHA)
	}

	if raw := strings.TrimSpace(getenv("KSLIP_PARAM_MIN_APPROVALS")); raw != "" {
		n, convErr := strconv.Atoi(raw)
		if convErr != nil || n < 1 {
			return cfg, infraf("KSLIP_PARAM_MIN_APPROVALS must be >= 1, got %q", raw)
		}
		cfg.minApprovals = n
	}
	if raw := strings.TrimSpace(getenv("KSLIP_PARAM_REQUIRE_CHECKS")); raw != "" {
		b, convErr := strconv.ParseBool(raw)
		if convErr != nil {
			return cfg, infraf("KSLIP_PARAM_REQUIRE_CHECKS must be boolean, got %q", raw)
		}
		cfg.requireChecks = b
	}
	for login := range strings.SplitSeq(getenv("KSLIP_PARAM_EXCLUDE_AUTHOR"), ",") {
		if trimmed := strings.ToLower(strings.TrimSpace(login)); trimmed != "" {
			cfg.excludedAuthors[trimmed] = true
		}
	}
	return cfg, nil
}

func isHexSHA(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func verifyPullRequest(ctx context.Context, cfg config, httpClient *http.Client) error {
	var pr pullRequest
	prPath := fmt.Sprintf("/repos/%s/%s/pulls/%d", url.PathEscape(cfg.owner), url.PathEscape(cfg.repo), cfg.prNumber)
	if _, err := fetchJSON(ctx, httpClient, cfg.apiBase+prPath, &pr); err != nil {
		return err
	}
	if pr.State != "open" {
		return rejectf("pull request #%d is %q, expected open", cfg.prNumber, pr.State)
	}
	if pr.Draft {
		return rejectf("pull request #%d is still a draft", cfg.prNumber)
	}
	if pr.Head.SHA != cfg.headSHA {
		return rejectf("pull request #%d head is %s, expected %s", cfg.prNumber, pr.Head.SHA, cfg.headSHA)
	}

	reviews, err := fetchAllReviews(ctx, cfg, httpClient, cfg.apiBase+prPath+"/reviews?per_page=100")
	if err != nil {
		return err
	}
	if err := evaluateReviews(cfg, reviews); err != nil {
		return err
	}
	if !cfg.requireChecks {
		return nil
	}
	return verifyCommitChecks(ctx, cfg, httpClient)
}

func fetchAllReviews(ctx context.Context, cfg config, httpClient *http.Client, endpoint string) ([]pullReview, error) {
	var all []pullReview
	next := endpoint
	for page := 0; next != ""; page++ {
		if page >= maxPages {
			return nil, infraf("exceeded %d review pages", maxPages)
		}
		var batch []pullReview
		var err error
		next, err = fetchJSON(ctx, httpClient, next, &batch)
		if err != nil {
			return nil, err
		}
		all = append(all, batch...)
		if next != "" && !sameOrigin(cfg.apiBase, next) {
			return nil, infraf("refusing pagination link outside API origin: %s", next)
		}
	}
	return all, nil
}

func evaluateReviews(cfg config, reviews []pullReview) error {
	type decision struct {
		state    string
		commitID string
	}
	latest := make(map[string]decision)
	for _, r := range reviews {
		login := strings.ToLower(strings.TrimSpace(r.User.Login))
		if login == "" || cfg.excludedAuthors[login] || strings.EqualFold(r.User.Type, "Bot") || strings.HasSuffix(login, "[bot]") {
			continue
		}
		switch strings.ToUpper(r.State) {
		case "APPROVED", "CHANGES_REQUESTED":
			latest[login] = decision{state: strings.ToUpper(r.State), commitID: r.CommitID}
		}
	}

	var changeRequesters []string
	approvals := 0
	for login, d := range latest {
		if d.state == "CHANGES_REQUESTED" {
			changeRequesters = append(changeRequesters, login)
			continue
		}
		if d.state == "APPROVED" && d.commitID == cfg.headSHA {
			approvals++
		}
	}
	if len(changeRequesters) > 0 {
		slices.Sort(changeRequesters)
		return rejectf("pull request #%d has active changes requested by %s", cfg.prNumber, strings.Join(changeRequesters, ", "))
	}
	if approvals < cfg.minApprovals {
		return rejectf("pull request #%d has %d human approval(s) on %s, need %d",
			cfg.prNumber, approvals, cfg.headSHA[:min(12, len(cfg.headSHA))], cfg.minApprovals)
	}
	return nil
}

func verifyCommitChecks(ctx context.Context, cfg config, httpClient *http.Client) error {
	base := fmt.Sprintf("%s/repos/%s/%s/commits/%s",
		cfg.apiBase, url.PathEscape(cfg.owner), url.PathEscape(cfg.repo), url.PathEscape(cfg.headSHA))

	totalCheckRuns := 0
	next := base + "/check-runs?per_page=100"
	for page := 0; next != ""; page++ {
		if page >= maxPages {
			return infraf("exceeded %d check-run pages", maxPages)
		}
		var runs checkRunsResponse
		var err error
		next, err = fetchJSON(ctx, httpClient, next, &runs)
		if err != nil {
			return err
		}
		totalCheckRuns += len(runs.CheckRuns)
		for _, cr := range runs.CheckRuns {
			if cr.Status != "completed" {
				return rejectf("check run %q is %q, not completed", cr.Name, cr.Status)
			}
			switch cr.Conclusion {
			case "success", "neutral", "skipped":
			default:
				return rejectf("check run %q concluded with %q", cr.Name, cr.Conclusion)
			}
		}
		if next != "" && !sameOrigin(cfg.apiBase, next) {
			return infraf("refusing pagination link outside API origin: %s", next)
		}
	}

	var status commitStatusResponse
	if _, err := fetchJSON(ctx, httpClient, base+"/status", &status); err != nil {
		return err
	}
	if status.TotalCount > 0 && status.State != "success" {
		return rejectf("combined commit status is %q, expected success", status.State)
	}
	if totalCheckRuns == 0 && status.TotalCount == 0 {
		return rejectf("no passing check runs or commit statuses recorded for %s", cfg.headSHA[:min(12, len(cfg.headSHA))])
	}
	return nil
}

func fetchJSON(ctx context.Context, httpClient *http.Client, endpoint string, dst any) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", infraf("build request %s: %v", endpoint, err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "kslip-pr-gate-verifier")
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", infraf("request %s: %v", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return "", infraf("read %s: %v", endpoint, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return "", rejectf("github resource not found: %s", endpoint)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", infraf("github API %s returned HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return "", infraf("decode %s: %v", endpoint, err)
	}
	return nextLinkURL(resp.Header.Values("Link")), nil
}

func nextLinkURL(headers []string) string {
	for _, header := range headers {
		for part := range strings.SplitSeq(header, ",") {
			part = strings.TrimSpace(part)
			link, rest, ok := strings.Cut(part, ";")
			if !ok {
				continue
			}
			link = strings.TrimSpace(link)
			if !strings.HasPrefix(link, "<") || !strings.HasSuffix(link, ">") {
				continue
			}
			for param := range strings.SplitSeq(rest, ";") {
				if strings.TrimSpace(param) == `rel="next"` {
					return link[1 : len(link)-1]
				}
			}
		}
	}
	return ""
}

func sameOrigin(baseRaw, candidateRaw string) bool {
	base, err1 := url.Parse(baseRaw)
	cand, err2 := url.Parse(candidateRaw)
	if err1 != nil || err2 != nil {
		return false
	}
	return strings.EqualFold(base.Scheme, cand.Scheme) && strings.EqualFold(base.Host, cand.Host)
}
