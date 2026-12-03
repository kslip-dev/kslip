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

package seat

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	// noticeLimit bounds the body of a notice.
	noticeLimit = 1 << 20
	// clockSkew is how far kagent's clock and the controller's may differ.
	clockSkew = 30 * time.Second
	// keyRefreshInterval is the shortest time between two fetches of kagent's
	// signing keys.
	keyRefreshInterval = time.Minute
)

// Receiver takes kagent's notices that a task settled, and wakes the reconciler
// for the seat the task belongs to.
//
// A notice is a hint. The reconciler reads the task from kagent under kslip's
// own identity before it acts, so a forged notice costs one read and changes
// nothing.
type Receiver struct {
	// Notices queues seat reconciliations and coalesces pending seat wake-ups.
	Notices *NoticeQueue
	// Verifier checks that a notice was signed by kagent. Nil accepts every
	// notice.
	Verifier *Verifier
	// BaseURL is the URL at which kagent reaches the controller, as a scheme and
	// authority. A signed notice names the full URL it was sent to.
	BaseURL string
}

// notice is the part of an A2A status update the receiver reads.
type notice struct {
	StatusUpdate struct {
		TaskID string `json:"taskId"`
	} `json:"statusUpdate"`
}

// ServeHTTP handles a notice sent to /a2a/callbacks/<namespace>/<claim>.
func (r *Receiver) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		http.Error(w, "notices are sent with POST", http.StatusMethodNotAllowed)
		return
	}
	seat, ok := seatOf(request.URL)
	if !ok {
		http.NotFound(w, request)
		return
	}
	var token string
	if r.Verifier != nil {
		var found bool
		token, found = strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
		if !found || token == "" {
			http.Error(w, "the notice is not signed", http.StatusUnauthorized)
			return
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, request.Body, noticeLimit))
	if err != nil {
		http.Error(w, "the notice could not be read", http.StatusBadRequest)
		return
	}
	var received notice
	if err := json.Unmarshal(body, &received); err != nil || received.StatusUpdate.TaskID == "" {
		http.Error(w, "the notice names no task", http.StatusBadRequest)
		return
	}

	if r.Verifier != nil {
		audience := strings.TrimSuffix(r.BaseURL, "/") + request.URL.EscapedPath()
		if err := r.Verifier.Verify(request.Context(), token, audience, received.StatusUpdate.TaskID); err != nil {
			http.Error(w, "the notice is not signed by kagent: "+err.Error(), http.StatusUnauthorized)
			return
		}
	}

	if r.Notices != nil {
		notifications.WithLabelValues(r.Notices.offer(seat)).Inc()
	}
	w.WriteHeader(http.StatusNoContent)
}

// seatOf reads the seat a notice is for from the path it was sent to.
func seatOf(target *url.URL) (types.NamespacedName, bool) {
	rest, found := strings.CutPrefix(target.EscapedPath(), callbackPath)
	if !found {
		return types.NamespacedName{}, false
	}
	namespace, claim, found := strings.Cut(rest, "/")
	if !found || len(validation.IsDNS1123Label(namespace)) != 0 || len(validation.IsDNS1123Subdomain(claim)) != 0 {
		return types.NamespacedName{}, false
	}
	return types.NamespacedName{Namespace: namespace, Name: claim}, true
}

// Verifier checks the token kagent signs each notice with: a JWT signed with
// an Ed25519 key that kagent publishes as a JSON Web Key Set.
type Verifier struct {
	// KeysURL is where kagent publishes its signing keys.
	KeysURL string
	// Issuer is the issuer the token names. Empty accepts any.
	Issuer string
	// Client fetches the keys. Nil selects http.DefaultClient.
	Client *http.Client
	// Now returns the present time. Nil selects time.Now.
	Now func() time.Time

	mu          sync.RWMutex
	fetchOnce   sync.Once
	fetchSem    chan struct{}
	keys        map[string]ed25519.PublicKey
	fetched     time.Time
	lastFailure time.Time
}

// claims is the part of a notice token the Verifier checks.
type claims struct {
	Issuer    string   `json:"iss"`
	Audience  audience `json:"aud"`
	Expires   int64    `json:"exp"`
	NotBefore int64    `json:"nbf"`
	IssuedAt  int64    `json:"iat"`
	TaskID    string   `json:"taskId"`
}

// audience is a JWT audience, which is written as one string or as a list.
type audience []string

func (a *audience) UnmarshalJSON(data []byte) error {
	var one string
	if json.Unmarshal(data, &one) == nil {
		*a = audience{one}
		return nil
	}
	var many []string
	if err := json.Unmarshal(data, &many); err != nil {
		return err
	}
	*a = many
	return nil
}

// Verify checks that a token was signed by kagent for a notice about the
// given task, sent to the given URL.
func (v *Verifier) Verify(ctx context.Context, token, sentTo, taskID string) error {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return errors.New("the token is not a signed JWT")
	}
	var header struct {
		Algorithm string `json:"alg"`
		KeyID     string `json:"kid"`
	}
	if err := decodeSegment(parts[0], &header); err != nil {
		return fmt.Errorf("token header: %w", err)
	}
	if header.Algorithm != "EdDSA" {
		return fmt.Errorf("the token is signed with %q, not EdDSA", header.Algorithm)
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return fmt.Errorf("token signature: %w", err)
	}
	key, err := v.key(ctx, header.KeyID)
	if err != nil {
		return err
	}
	if !ed25519.Verify(key, []byte(parts[0]+"."+parts[1]), signature) {
		return errors.New("the token's signature does not match")
	}

	var claimed claims
	if err := decodeSegment(parts[1], &claimed); err != nil {
		return fmt.Errorf("token claims: %w", err)
	}
	now := time.Now()
	if v.Now != nil {
		now = v.Now()
	}
	switch {
	case claimed.Expires == 0 || !now.Before(time.Unix(claimed.Expires, 0).Add(clockSkew)):
		return errors.New("the token has expired")
	case now.Before(time.Unix(claimed.NotBefore, 0).Add(-clockSkew)), now.Before(time.Unix(claimed.IssuedAt, 0).Add(-clockSkew)):
		return errors.New("the token is not valid at this time")
	case v.Issuer != "" && claimed.Issuer != v.Issuer:
		return fmt.Errorf("the token was issued by %q", claimed.Issuer)
	case !slices.Contains(claimed.Audience, sentTo):
		return errors.New("the token is for another URL")
	case claimed.TaskID != taskID:
		return errors.New("the token is for another task")
	}
	return nil
}

func decodeSegment(segment string, into any) error {
	decoded, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		return err
	}
	return json.Unmarshal(decoded, into)
}

// key returns the signing key with the given ID. Keys are fetched when an
// unknown ID turns up, which is how a rotated key is picked up, and never
// more often than keyRefreshInterval. Cache hits do not block on refreshes.
func (v *Verifier) key(ctx context.Context, id string) (ed25519.PublicKey, error) {
	v.mu.RLock()
	key, known := v.keys[id]
	v.mu.RUnlock()
	if known {
		return key, nil
	}

	v.fetchOnce.Do(func() {
		v.fetchSem = make(chan struct{}, 1)
	})
	select {
	case v.fetchSem <- struct{}{}:
		defer func() { <-v.fetchSem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	now := time.Now()
	if v.Now != nil {
		now = v.Now()
	}
	v.mu.RLock()
	key, known = v.keys[id]
	recentlyFetched := !v.fetched.IsZero() && now.Sub(v.fetched) < keyRefreshInterval
	recentlyFailed := !v.lastFailure.IsZero() && now.Sub(v.lastFailure) < keyRefreshInterval
	v.mu.RUnlock()
	if known {
		return key, nil
	}
	if recentlyFetched {
		return nil, fmt.Errorf("the token is signed with key %q, which kagent does not publish", id)
	}
	if recentlyFailed {
		return nil, errors.New("kagent signing keys are temporarily unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keys, err := v.fetch(ctx)
	if err != nil {
		v.mu.Lock()
		v.lastFailure = now
		v.mu.Unlock()
		return nil, fmt.Errorf("fetch kagent's signing keys: %w", err)
	}
	v.mu.Lock()
	v.keys, v.fetched, v.lastFailure = keys, now, time.Time{}
	key, known = v.keys[id]
	v.mu.Unlock()
	if known {
		return key, nil
	}
	return nil, fmt.Errorf("the token is signed with key %q, which kagent does not publish", id)
}

// fetch reads the Ed25519 keys of the JSON Web Key Set at KeysURL.
func (v *Verifier) fetch(ctx context.Context) (map[string]ed25519.PublicKey, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, v.KeysURL, nil)
	if err != nil {
		return nil, err
	}
	client := v.Client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s answered %s", v.KeysURL, response.Status)
	}
	var set struct {
		Keys []struct {
			Type  string `json:"kty"`
			Curve string `json:"crv"`
			ID    string `json:"kid"`
			X     string `json:"x"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, noticeLimit)).Decode(&set); err != nil {
		return nil, err
	}
	keys := map[string]ed25519.PublicKey{}
	for _, published := range set.Keys {
		if published.Type != "OKP" || published.Curve != "Ed25519" {
			continue
		}
		key, err := base64.RawURLEncoding.DecodeString(published.X)
		if err != nil || len(key) != ed25519.PublicKeySize {
			continue
		}
		keys[published.ID] = ed25519.PublicKey(key)
	}
	return keys, nil
}
