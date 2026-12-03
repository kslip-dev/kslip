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
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

const (
	controllerURL = "http://kslip-controller.kslip-system.svc.cluster.local:8080"
	noticeURL     = controllerURL + "/a2a/callbacks/team-a/checkout-builder-0"
)

// notify sends a notice to a Receiver and returns the status it answers with.
func notify(receiver *Receiver, method, path, body, token string) int {
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response := httptest.NewRecorder()
	receiver.ServeHTTP(response, request)
	return response.Code
}

const settled = `{"statusUpdate":{"taskId":"task-1","contextId":"session-1","status":{"state":"TASK_STATE_COMPLETED"}}}`

func TestReceiverWakesTheSeatsReconciler(t *testing.T) {
	g := NewWithT(t)
	notices := NewNoticeQueue()
	receiver := &Receiver{Notices: notices}

	g.Expect(notify(receiver, http.MethodPost, "/a2a/callbacks/team-a/checkout-builder-0", settled, "")).
		To(Equal(http.StatusNoContent))
	var queued event.GenericEvent
	g.Expect(notices.events).To(Receive(&queued))
	g.Expect(queued.Object.GetNamespace()).To(Equal("team-a"))
	g.Expect(queued.Object.GetName()).To(Equal("checkout-builder-0"))
}

func TestReceiverRejectsWhatIsNotANotice(t *testing.T) {
	cases := map[string]struct {
		method, path, body string
		want               int
	}{
		"another method":          {http.MethodGet, "/a2a/callbacks/team-a/seat", settled, http.StatusMethodNotAllowed},
		"another path":            {http.MethodPost, "/elsewhere/team-a/seat", settled, http.StatusNotFound},
		"no claim":                {http.MethodPost, "/a2a/callbacks/team-a", settled, http.StatusNotFound},
		"empty claim":             {http.MethodPost, "/a2a/callbacks/team-a/", settled, http.StatusNotFound},
		"too many segments":       {http.MethodPost, "/a2a/callbacks/team-a/seat/extra", settled, http.StatusNotFound},
		"a body that is not JSON": {http.MethodPost, "/a2a/callbacks/team-a/seat", "settled", http.StatusBadRequest},
		"no task":                 {http.MethodPost, "/a2a/callbacks/team-a/seat", `{"statusUpdate":{}}`, http.StatusBadRequest},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			notices := NewNoticeQueue()
			receiver := &Receiver{Notices: notices}
			g.Expect(notify(receiver, tc.method, tc.path, tc.body, "")).To(Equal(tc.want))
			g.Expect(notices.events).To(HaveLen(0))
		})
	}
}

func TestReceiverCoalescesPendingNoticesAndBoundsDistinctSeats(t *testing.T) {
	g := NewWithT(t)
	key := types.NamespacedName{Namespace: "team-a", Name: "checkout-builder-0"}
	path := "/a2a/callbacks/team-a/checkout-builder-0"
	otherPath := "/a2a/callbacks/team-a/other"
	notices := NewNoticeQueue()
	notices.events = make(chan event.GenericEvent, 1)
	receiver := &Receiver{Notices: notices}
	enqueued := notifications.WithLabelValues(noticeEnqueued)
	coalesced := notifications.WithLabelValues(noticeCoalesced)
	dropped := notifications.WithLabelValues(noticeDropped)
	startEnqueued, startCoalesced, startDropped := testutil.ToFloat64(enqueued), testutil.ToFloat64(coalesced), testutil.ToFloat64(dropped)

	g.Expect(notify(receiver, http.MethodPost, path, settled, "")).To(Equal(http.StatusNoContent))
	g.Expect(notices.events).To(Receive())
	// Receipt remains pending after it enters the work queue.
	g.Expect(notify(receiver, http.MethodPost, path, settled, "")).To(Equal(http.StatusNoContent))
	g.Expect(notify(receiver, http.MethodPost, otherPath, settled, "")).To(Equal(http.StatusNoContent))
	g.Expect(notices.events).To(HaveLen(0))
	g.Expect(testutil.ToFloat64(enqueued)).To(Equal(startEnqueued + 1))
	g.Expect(testutil.ToFloat64(coalesced)).To(Equal(startCoalesced + 1))
	g.Expect(testutil.ToFloat64(dropped)).To(Equal(startDropped + 1))

	g.Expect(notices.take(key)).To(BeTrue())
	g.Expect(notices.take(key)).To(BeFalse())
	g.Expect(notify(receiver, http.MethodPost, path, settled, "")).To(Equal(http.StatusNoContent))
	g.Expect(notices.events).To(Receive())
	g.Expect(testutil.ToFloat64(enqueued)).To(Equal(startEnqueued + 2))
}

// signer plays kagent's part: it publishes a signing key and signs notices.
type signer struct {
	key    ed25519.PrivateKey
	keyID  string
	keys   *httptest.Server
	served int
}

func newSigner(t *testing.T) *signer {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s := &signer{key: private, keyID: "key-1"}
	s.keys = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.served++
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{
			map[string]any{"kty": "RSA", "kid": "other", "n": "ignored"},
			map[string]any{"kty": "OKP", "crv": "Ed25519", "kid": s.keyID, "x": base64.RawURLEncoding.EncodeToString(public)},
		}})
	}))
	t.Cleanup(s.keys.Close)
	return s
}

// token signs a notice token with the given header and claims.
func (s *signer) token(header, claims map[string]any) string {
	encode := func(value map[string]any) string {
		encoded, _ := json.Marshal(value)
		return base64.RawURLEncoding.EncodeToString(encoded)
	}
	signed := encode(header) + "." + encode(claims)
	return signed + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(s.key, []byte(signed)))
}

// valid returns the claims of a token kagent would sign for the test notice.
func valid(now time.Time) map[string]any {
	return map[string]any{
		"iss":    "https://kagent.example.com",
		"aud":    noticeURL,
		"iat":    now.Unix(),
		"nbf":    now.Unix(),
		"exp":    now.Add(5 * time.Minute).Unix(),
		"taskId": "task-1",
		"jti":    "notice-1",
	}
}

func TestVerifier(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	eddsa := map[string]any{"alg": "EdDSA", "kid": "key-1", "typ": "JWT"}
	with := func(change func(claims map[string]any)) map[string]any {
		claims := valid(now)
		change(claims)
		return claims
	}

	cases := map[string]struct {
		header map[string]any
		claims map[string]any
		reject string
	}{
		"a token kagent signed": {eddsa, valid(now), ""},
		"an audience list": {eddsa, with(func(c map[string]any) {
			c["aud"] = []string{"https://elsewhere.example.com", noticeURL}
		}), ""},
		"within the allowed clock skew": {eddsa, with(func(c map[string]any) {
			c["exp"] = now.Add(-10 * time.Second).Unix()
		}), ""},
		"expired": {eddsa, with(func(c map[string]any) {
			c["exp"] = now.Add(-time.Minute).Unix()
		}), "expired"},
		"no expiry": {eddsa, with(func(c map[string]any) { delete(c, "exp") }), "expired"},
		"not valid yet": {eddsa, with(func(c map[string]any) {
			c["nbf"] = now.Add(time.Hour).Unix()
		}), "not valid at this time"},
		"another issuer": {eddsa, with(func(c map[string]any) {
			c["iss"] = "https://impostor.example.com"
		}), "issued by"},
		"another URL": {eddsa, with(func(c map[string]any) {
			c["aud"] = controllerURL + "/a2a/callbacks/team-a/other-seat"
		}), "another URL"},
		"another task":       {eddsa, with(func(c map[string]any) { c["taskId"] = "task-2" }), "another task"},
		"another algorithm":  {map[string]any{"alg": "none", "kid": "key-1"}, valid(now), "not EdDSA"},
		"an unpublished key": {map[string]any{"alg": "EdDSA", "kid": "key-9"}, valid(now), "does not publish"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			kagent := newSigner(t)
			verifier := &Verifier{KeysURL: kagent.keys.URL, Issuer: "https://kagent.example.com", Now: func() time.Time { return now }}
			err := verifier.Verify(context.Background(), kagent.token(tc.header, tc.claims), noticeURL, "task-1")
			if tc.reject == "" {
				g.Expect(err).NotTo(HaveOccurred())
				return
			}
			g.Expect(err).To(MatchError(ContainSubstring(tc.reject)))
		})
	}
}

func TestVerifierRejectsATamperedToken(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	kagent := newSigner(t)
	verifier := &Verifier{KeysURL: kagent.keys.URL, Now: func() time.Time { return now }}
	token := kagent.token(map[string]any{"alg": "EdDSA", "kid": "key-1"}, valid(now))

	parts := strings.Split(token, ".")
	forgedClaims, _ := json.Marshal(map[string]any{
		"aud": noticeURL, "exp": now.Add(time.Hour).Unix(), "taskId": "task-1",
	})
	forged := parts[0] + "." + base64.RawURLEncoding.EncodeToString(forgedClaims) + "." + parts[2]
	g.Expect(verifier.Verify(context.Background(), forged, noticeURL, "task-1")).
		To(MatchError(ContainSubstring("signature does not match")))

	g.Expect(verifier.Verify(context.Background(), "not-a-token", noticeURL, "task-1")).
		To(MatchError(ContainSubstring("not a signed JWT")))
	g.Expect(verifier.Verify(context.Background(), token, noticeURL, "task-1")).To(Succeed(),
		"the issuer is not checked when none is configured")
}

func TestVerifierFetchesKeysWhenAnUnknownOneAppears(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	kagent := newSigner(t)
	verifier := &Verifier{KeysURL: kagent.keys.URL, Now: func() time.Time { return now }}
	check := func() error {
		token := kagent.token(map[string]any{"alg": "EdDSA", "kid": kagent.keyID}, valid(now))
		return verifier.Verify(context.Background(), token, noticeURL, "task-1")
	}

	g.Expect(check()).To(Succeed())
	g.Expect(check()).To(Succeed())
	g.Expect(kagent.served).To(Equal(1), "known keys are not fetched again")

	// kagent rotates its key. The new key is picked up, but no sooner than a
	// minute after the last fetch.
	kagent.keyID = "key-2"
	g.Expect(check()).To(MatchError(ContainSubstring("does not publish")))
	g.Expect(kagent.served).To(Equal(1))
	now = now.Add(2 * time.Minute)
	g.Expect(check()).To(Succeed())
	g.Expect(kagent.served).To(Equal(2))
}

func TestVerifierCacheHitDoesNotBlockOnKeyRefresh(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	g.Expect(err).NotTo(HaveOccurred())

	started := make(chan struct{})
	release := make(chan struct{})
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		if calls == 2 {
			close(started)
			<-release
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "OKP", "crv": "Ed25519", "kid": "key-1",
				"x": base64.RawURLEncoding.EncodeToString(public),
			}},
		})
	}))
	t.Cleanup(func() {
		close(release)
		server.Close()
	})

	verifier := &Verifier{KeysURL: server.URL, Now: func() time.Time { return now }}
	sign := func(kid string) string {
		h, _ := json.Marshal(map[string]any{"alg": "EdDSA", "kid": kid})
		p, _ := json.Marshal(valid(now))
		body := base64.RawURLEncoding.EncodeToString(h) + "." + base64.RawURLEncoding.EncodeToString(p)
		return body + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte(body)))
	}

	g.Expect(verifier.Verify(context.Background(), sign("key-1"), noticeURL, "task-1")).To(Succeed())
	now = now.Add(2 * time.Minute)

	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- verifier.Verify(context.Background(), sign("unknown-kid"), noticeURL, "task-1")
	}()
	<-started

	// A token signed by the cached key must succeed immediately while the
	// refresh for the unknown key is blocked on network I/O.
	hitDone := make(chan error, 1)
	go func() {
		hitDone <- verifier.Verify(context.Background(), sign("key-1"), noticeURL, "task-1")
	}()
	select {
	case err := <-hitDone:
		g.Expect(err).NotTo(HaveOccurred())
	case <-time.After(2 * time.Second):
		t.Fatal("cached key verification blocked on in-flight JWKS refresh")
	}
	release <- struct{}{}
	g.Expect(<-refreshDone).To(MatchError(ContainSubstring("does not publish")))
}

func TestReceiverChecksSignedNotices(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	kagent := newSigner(t)
	notices := NewNoticeQueue()
	receiver := &Receiver{
		Notices:  notices,
		BaseURL:  controllerURL + "/",
		Verifier: &Verifier{KeysURL: kagent.keys.URL, Now: func() time.Time { return now }},
	}
	path := "/a2a/callbacks/team-a/checkout-builder-0"
	token := kagent.token(map[string]any{"alg": "EdDSA", "kid": "key-1"}, valid(now))

	g.Expect(notify(receiver, http.MethodPost, path, settled, "")).To(Equal(http.StatusUnauthorized), "no token")
	g.Expect(notify(receiver, http.MethodPost, "/a2a/callbacks/team-a/other-seat", settled, token)).
		To(Equal(http.StatusUnauthorized), "a token for another seat's URL")
	other := `{"statusUpdate":{"taskId":"task-2"}}`
	g.Expect(notify(receiver, http.MethodPost, path, other, token)).To(Equal(http.StatusUnauthorized), "a token for another task")
	g.Expect(notices.events).To(HaveLen(0))

	g.Expect(notify(receiver, http.MethodPost, path, settled, token)).To(Equal(http.StatusNoContent))
	var queued event.GenericEvent
	g.Expect(notices.events).To(Receive(&queued))
	g.Expect(queued.Object.GetNamespace()).To(Equal("team-a"))
	g.Expect(queued.Object.GetName()).To(Equal("checkout-builder-0"))
}

func TestReceiverRejectsMissingBearerBeforeBodyAndCoolsDownFailedJWKS(t *testing.T) {
	g := NewWithT(t)
	now := time.Unix(1_700_000_000, 0)
	var fetches atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(failing.Close)

	verifier := &Verifier{KeysURL: failing.URL, Now: func() time.Time { return now }}
	receiver := &Receiver{
		Notices:  NewNoticeQueue(),
		BaseURL:  controllerURL,
		Verifier: verifier,
	}
	path := "/a2a/callbacks/team-a/checkout-builder-0"

	// Missing Bearer header must return 401 even when body is invalid JSON.
	g.Expect(notify(receiver, http.MethodPost, path, "{not-json", "")).To(Equal(http.StatusUnauthorized))

	// Failed JWKS fetch cools down for keyRefreshInterval instead of hammering upstream.
	kagent := newSigner(t)
	tok := kagent.token(map[string]any{"alg": "EdDSA", "kid": "missing-key"}, valid(now))
	g.Expect(verifier.Verify(t.Context(), tok, controllerURL+path, "task-1")).To(HaveOccurred())
	g.Expect(verifier.Verify(t.Context(), tok, controllerURL+path, "task-1")).To(MatchError(ContainSubstring("temporarily unavailable")))
	g.Expect(fetches.Load()).To(Equal(int32(1)))

	// After cooldown elapses, another fetch attempt is made.
	now = now.Add(keyRefreshInterval)
	g.Expect(verifier.Verify(t.Context(), tok, controllerURL+path, "task-1")).To(HaveOccurred())
	g.Expect(fetches.Load()).To(Equal(int32(2)))

	// Canceled context must not block waiting on an in-flight JWKS refresh.
	blocked := make(chan struct{})
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(blocked)
		<-release
		http.Error(w, "slow", http.StatusServiceUnavailable)
	}))
	t.Cleanup(slow.Close)

	slowVerifier := &Verifier{KeysURL: slow.URL, Now: func() time.Time { return now }}
	inFlightDone := make(chan error, 1)
	go func() {
		inFlightDone <- slowVerifier.Verify(context.Background(), tok, controllerURL+path, "task-1")
	}()
	<-blocked

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	err := slowVerifier.Verify(canceledCtx, tok, controllerURL+path, "task-1")
	g.Expect(err).To(MatchError(context.Canceled))
	close(release)
	g.Expect(<-inFlightDone).To(HaveOccurred())

	// Nil Notices queue is tolerated without panicking.
	nilReceiver := &Receiver{BaseURL: controllerURL}
	g.Expect(notify(nilReceiver, http.MethodPost, path, settled, "")).To(Equal(http.StatusNoContent))
}
