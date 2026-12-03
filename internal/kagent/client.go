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

package kagent

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	kagentclient "github.com/kagent-dev/kagent/go/api/client"
	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kslip-dev/kslip/internal/telemetry"
)

const (
	// crashedReason is the failure reason kagent reports once Substrate
	// confirms a runtime crash that Revert can recover.
	crashedReason = "RuntimeCrashed"

	// DefaultTimeout bounds a call to kagent. Lifecycle calls run inline in
	// kagent and can take as long as starting or deleting a runtime.
	DefaultTimeout = 30 * time.Second
)

// Config locates the kagent control plane and identifies kslip to it.
type Config struct {
	// APIURL is the kagent API endpoint: a scheme and authority, such as
	// http://kagent-controller.kagent.svc.cluster.local:8083. An https
	// endpoint is verified against the system roots.
	APIURL string
	// TokenFile holds the bearer token sent with every call. kagent verifies
	// a Kubernetes ServiceAccount token issued for the kagent-invocation
	// audience. The file is read on every call, so a rotated token takes
	// effect at once. Empty sends no token.
	TokenFile string
	// UserID is sent as the caller's identity to a kagent installation that
	// runs without authentication. Empty sends none.
	UserID string
	// Timeout bounds each call. Zero selects DefaultTimeout.
	Timeout time.Duration
}

// AddFlags registers the flags that locate kagent and identify kslip to
// it, using the current field values as defaults.
func (c *Config) AddFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.APIURL, "kagent-api-url", c.APIURL,
		"The kagent API endpoint, as a scheme and authority: http://kagent-controller.kagent.svc.cluster.local:8083. Required.")
	fs.StringVar(&c.TokenFile, "kagent-token-file", c.TokenFile,
		"File holding the bearer token sent to kagent: a ServiceAccount token issued for the kagent-invocation audience.")
	fs.StringVar(&c.UserID, "kagent-user-id", c.UserID,
		"Identity sent to a kagent installation that runs without authentication.")
}

// Client performs Session operations against a kagent control plane.
type Client struct {
	api      *kagentclient.APIClientSet
	sessions apiv1.SessionServiceClient
	timeout  time.Duration
}

var _ Sessions = (*Client)(nil)

// NewClient connects to the kagent control plane described by cfg. The
// connection is established on first use.
func NewClient(cfg Config) (*Client, error) {
	if cfg.APIURL == "" {
		return nil, errors.New("kagent API URL is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	api, err := kagentclient.NewAPI(cfg.APIURL, kagentclient.WithGRPCDialOptions(
		grpc.WithPerRPCCredentials(identity{tokenFile: cfg.TokenFile, userID: cfg.UserID}),
	))
	if err != nil {
		return nil, fmt.Errorf("create kagent client: %w", err)
	}
	connection, err := api.Conn()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("connect to kagent: %w", err), api.Close())
	}
	return &Client{api: api, sessions: apiv1.NewSessionServiceClient(connection), timeout: timeout}, nil
}

// Close releases the connection to kagent.
func (c *Client) Close() error {
	return c.api.Close()
}

// Create implements Sessions.
func (c *Client) Create(ctx context.Context, agent types.NamespacedName, requestID, name string) (*Session, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, err := c.sessions.CreateSession(ctx, &apiv1.CreateSessionRequest{
		Agent:     &apiv1.ResourceReference{Namespace: agent.Namespace, Name: agent.Name},
		RequestId: requestID,
		Name:      name,
	})
	if err != nil {
		classified := classify("create session", err)
		telemetry.RecordKagentSessionRequest(ctx, "create", sessionErrorType(classified, err), time.Since(start))
		return nil, classified
	}
	telemetry.RecordKagentSessionRequest(ctx, "create", "", time.Since(start))
	return fromAPI(response.GetSession()), nil
}

// Get implements Sessions.
func (c *Client) Get(ctx context.Context, id string) (*Session, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, err := c.sessions.GetSession(ctx, &apiv1.GetSessionRequest{SessionId: id})
	if err != nil {
		classified := classify("get session", err)
		telemetry.RecordKagentSessionRequest(ctx, "get", sessionErrorType(classified, err), time.Since(start))
		return nil, classified
	}
	telemetry.RecordKagentSessionRequest(ctx, "get", "", time.Since(start))
	return fromAPI(response.GetSession()), nil
}

// Delete implements Sessions.
func (c *Client) Delete(ctx context.Context, id string, force bool) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.sessions.DeleteSession(ctx, &apiv1.DeleteSessionRequest{SessionId: id, Force: force})
	if err != nil {
		classified := classify("delete session", err)
		telemetry.RecordKagentSessionRequest(ctx, "delete", sessionErrorType(classified, err), time.Since(start))
		return classified
	}
	telemetry.RecordKagentSessionRequest(ctx, "delete", "", time.Since(start))
	return nil
}

// Revert implements Sessions.
func (c *Client) Revert(ctx context.Context, id string) (*Session, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	response, err := c.sessions.RevertSession(ctx, &apiv1.RevertSessionRequest{SessionId: id})
	if err != nil {
		classified := classify("revert session", err)
		telemetry.RecordKagentSessionRequest(ctx, "revert", sessionErrorType(classified, err), time.Since(start))
		return nil, classified
	}
	telemetry.RecordKagentSessionRequest(ctx, "revert", "", time.Since(start))
	return fromAPI(response.GetSession()), nil
}

func sessionErrorType(classified, raw error) string {
	switch {
	case errors.Is(classified, ErrNotFound):
		return "not_found"
	case errors.Is(classified, ErrBusy):
		return "busy"
	case errors.Is(classified, ErrPrecondition):
		return "precondition"
	case errors.Is(classified, ErrRequestConflict):
		return "conflict"
	case errors.Is(classified, ErrDenied):
		return "denied"
	default:
		return status.Code(raw).String()
	}
}

// fromAPI reduces a kagent Session to what kslip acts on.
func fromAPI(session *apiv1.Session) *Session {
	result := &Session{
		ID:            session.GetId(),
		Revision:      session.GetPreparedRevision(),
		FailureReason: session.GetFailure().GetReason(),
	}
	switch session.GetState() {
	case apiv1.RuntimeState_RUNTIME_STATE_READY, apiv1.RuntimeState_RUNTIME_STATE_SUSPENDED:
		result.State = SessionReady
	case apiv1.RuntimeState_RUNTIME_STATE_CREATING:
		result.State = SessionCreating
	case apiv1.RuntimeState_RUNTIME_STATE_DELETING, apiv1.RuntimeState_RUNTIME_STATE_DELETED:
		result.State = SessionDeleted
	case apiv1.RuntimeState_RUNTIME_STATE_FAILED:
		// A failed creation is finished by repeating the create request, and a
		// confirmed crash by a revert. Any other failure is final.
		switch {
		case session.GetOperation() == apiv1.RuntimeOperation_RUNTIME_OPERATION_CREATE:
			result.State = SessionCreating
		case result.FailureReason == crashedReason ||
			session.GetOperation() == apiv1.RuntimeOperation_RUNTIME_OPERATION_REVERT:
			result.State = SessionCrashed
		default:
			result.State = SessionFailed
		}
	default:
		result.State = SessionFailed
	}
	return result
}

// classify turns a gRPC status into the outcome callers act on. Statuses that
// call for an unchanged retry keep their original error.
func classify(operation string, err error) error {
	var outcome error
	switch status.Code(err) {
	case codes.NotFound:
		outcome = ErrNotFound
	case codes.Aborted:
		outcome = ErrBusy
	case codes.FailedPrecondition:
		outcome = ErrPrecondition
	case codes.AlreadyExists:
		outcome = ErrRequestConflict
	case codes.PermissionDenied, codes.Unauthenticated:
		outcome = ErrDenied
	default:
		return fmt.Errorf("%s: %w", operation, err)
	}
	return fmt.Errorf("%s: %w: %s", operation, outcome, status.Convert(err).Message())
}

// identity attaches kslip's identity to every call.
type identity struct {
	tokenFile string
	userID    string
}

var _ credentials.PerRPCCredentials = identity{}

func (i identity) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	headers := map[string]string{}
	if i.userID != "" {
		headers["x-user-id"] = i.userID
	}
	if i.tokenFile != "" {
		token, err := os.ReadFile(i.tokenFile)
		if err != nil {
			return nil, fmt.Errorf("read kagent token: %w", err)
		}
		headers["authorization"] = "Bearer " + strings.TrimSpace(string(token))
	}
	return headers, nil
}

// RequireTransportSecurity reports false because kagent serves plaintext gRPC
// inside the cluster, where the network or a service mesh protects the
// connection. An https API URL still encrypts it.
func (i identity) RequireTransportSecurity() bool {
	return false
}
