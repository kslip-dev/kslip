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

package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	. "github.com/onsi/gomega"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/change"
	"github.com/tflynn3/slipway/internal/kagent"
	fakekagent "github.com/tflynn3/slipway/internal/kagent/fake"
	"github.com/tflynn3/slipway/internal/seat"
	"github.com/tflynn3/slipway/internal/testenv"
)

var (
	// cfg reaches the test control plane.
	cfg *rest.Config
	// temporalAddress is the address of the Temporal development server.
	temporalAddress string
)

func TestMain(m *testing.M) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	os.Exit(run(m))
}

func run(m *testing.M) int {
	var stopCluster, stopTemporal func() error
	var err error
	cfg, stopCluster, err = testenv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 1
	}
	defer func() {
		if err := stopCluster(); err != nil {
			fmt.Fprintf(os.Stderr, "stop test control plane: %v\n", err)
		}
	}()
	temporalAddress, stopTemporal, err = testenv.StartTemporal(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		return 1
	}
	defer func() {
		if err := stopTemporal(); err != nil {
			fmt.Fprintf(os.Stderr, "stop Temporal development server: %v\n", err)
		}
	}()
	return m.Run()
}

// freeAddress returns a loopback address no listener holds.
func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve address: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release address: %v", err)
	}
	return address
}

// connect points the worker at the Temporal development server, the way a
// deployment does: through Temporal's environment configuration.
func connect(t *testing.T) {
	t.Helper()
	t.Setenv("TEMPORAL_ADDRESS", temporalAddress)
	t.Setenv("TEMPORAL_NAMESPACE", "default")
	// No configuration file of the developer's applies.
	t.Setenv("TEMPORAL_CONFIG_FILE", filepath.Join(t.TempDir(), "temporal.toml"))
}

// testOptions returns the default options, adjusted so several workers can
// run in one process and none reaches a kagent control plane.
func testOptions(t *testing.T) Options {
	t.Helper()
	opts := NewOptions()
	opts.CallbackBindAddress = freeAddress(t)
	opts.HealthProbeBindAddress = "0"
	opts.Kagent.APIURL = "http://127.0.0.1:1"
	return opts
}

// start runs a worker built from opts until the test ends.
func start(t *testing.T, opts Options) {
	t.Helper()
	worker, err := New(cfg, opts)
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan error, 1)
	go func() { exited <- worker.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-exited:
			if err != nil {
				t.Errorf("worker stopped with: %v", err)
			}
		case <-time.After(time.Minute):
			t.Errorf("worker did not stop")
		}
	})
}

// bench is a cluster with one bound seat, a worker that serves it, and a
// Temporal client to send it work with.
type bench struct {
	t *testing.T
	// kagent holds the seat's Session and its tasks.
	kagent *fakekagent.Server
	// temporal starts workflows on the worker's task queue.
	temporal temporalclient.Client
	seat     seat.Seat
	session  string
}

// newBench starts kagent and a worker, and binds a seat named after the test.
func newBench(t *testing.T) *bench {
	t.Helper()
	ctx := context.Background()
	connect(t)

	server, err := fakekagent.Start()
	if err != nil {
		t.Fatalf("start kagent API: %v", err)
	}
	t.Cleanup(server.Stop)
	agent := types.NamespacedName{Namespace: "default", Name: "builder"}
	server.SetAgent(agent, "agent-uid", "rev-1")
	sessions, err := kagent.NewClient(kagent.Config{APIURL: server.URL()})
	if err != nil {
		t.Fatalf("create kagent client: %v", err)
	}
	t.Cleanup(func() { _ = sessions.Close() })
	name := strings.ToLower(strings.ReplaceAll(t.Name(), "_", "-"))
	session, err := sessions.Create(ctx, agent, "request-"+name, "default/"+name)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	if err != nil {
		t.Fatalf("create Kubernetes client: %v", err)
	}
	claim := &slipwayv1alpha1.AgentClaim{
		Namespace: "default",
		Name:      name,
		Spec:      slipwayv1alpha1.AgentClaimSpec{AgentRef: slipwayv1alpha1.AgentReference{Name: agent.Name}},
	}
	if err := kube.Create(ctx, claim); err != nil {
		t.Fatalf("create claim: %v", err)
	}
	claim.Status = slipwayv1alpha1.AgentClaimStatus{
		Phase:    slipwayv1alpha1.AgentClaimBound,
		Bindings: 1,
		Session:  &slipwayv1alpha1.BoundSession{ID: session.ID, Revision: "rev-1", AgentUID: "agent-uid"},
	}
	if err := kube.Status().Update(ctx, claim); err != nil {
		t.Fatalf("bind claim: %v", err)
	}

	opts := testOptions(t)
	opts.Kagent.APIURL = server.URL()
	opts.CallbackURL = "http://" + opts.CallbackBindAddress
	start(t, opts)

	workflowClient, err := temporalclient.Dial(temporalclient.Options{HostPort: temporalAddress})
	if err != nil {
		t.Fatalf("connect to Temporal: %v", err)
	}
	t.Cleanup(workflowClient.Close)

	return &bench{
		t:        t,
		kagent:   server,
		temporal: workflowClient,
		seat:     seat.Seat{Namespace: "default", Claim: name},
		session:  session.ID,
	}
}

// assign starts a workflow that sends work to the seat.
func (b *bench) assign(input seat.AssignInput) temporalclient.WorkflowRun {
	b.t.Helper()
	input.Seat = b.seat
	started, err := b.temporal.ExecuteWorkflow(context.Background(),
		temporalclient.StartWorkflowOptions{TaskQueue: seat.TaskQueue}, seat.AssignWorkflowName, input)
	if err != nil {
		b.t.Fatalf("start workflow: %v", err)
	}
	return started
}

// outcome waits for the outcome of a workflow that sent work to the seat.
// The wait is far shorter than the interval at which a seat's inbox reads a
// task of its own accord, so an outcome that arrives was brought by kagent's
// notice.
func (b *bench) outcome(started temporalclient.WorkflowRun) seat.Outcome {
	b.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var outcome seat.Outcome
	if err := started.Get(ctx, &outcome); err != nil {
		b.t.Fatalf("workflow %s: %v", started.GetID(), err)
	}
	return outcome
}

// tasks returns the texts the seat was sent, by task, oldest first.
func (b *bench) tasks() [][]string {
	tasks := b.kagent.Tasks(b.session)
	texts := make([][]string, 0, len(tasks))
	for _, task := range tasks {
		sent := make([]string, 0, len(task.History))
		for _, message := range task.History {
			sent = append(sent, message.Parts[0].Text())
		}
		texts = append(texts, sent)
	}
	return texts
}

// settle ends the latest task of the seat the way an agent does.
func (b *bench) settle(state a2a.TaskState, said string) {
	b.t.Helper()
	tasks := b.kagent.Tasks(b.session)
	if len(tasks) == 0 {
		b.t.Fatalf("the seat has no task to settle")
	}
	b.kagent.Settle(string(tasks[len(tasks)-1].ID), state, said)
}

func TestWorkerSendsWorkToASeatOneAssignmentAtATime(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)

	first := b.assign(seat.AssignInput{Text: "Add a total to the cart."})
	g.Eventually(b.tasks).WithTimeout(30 * time.Second).Should(Equal([][]string{{"Add a total to the cart."}}))
	second := b.assign(seat.AssignInput{Text: "Show the total at checkout."})
	g.Consistently(b.tasks).WithTimeout(3*time.Second).Should(HaveLen(1), "the seat takes one assignment at a time")

	b.settle(a2a.TaskStateCompleted, "The cart shows a total.")
	done := b.outcome(first)
	g.Expect(done.State).To(Equal(kagent.TaskCompleted))
	g.Expect(done.Text).To(Equal("The cart shows a total."))
	g.Expect(done.SessionID).To(Equal(b.session))
	g.Expect(done.Failure).To(BeEmpty())

	g.Eventually(b.tasks).WithTimeout(30 * time.Second).Should(Equal([][]string{
		{"Add a total to the cart."},
		{"Show the total at checkout."},
	}))
	b.settle(a2a.TaskStateCompleted, "Checkout shows the total.")
	done = b.outcome(second)
	g.Expect(done.State).To(Equal(kagent.TaskCompleted))
	g.Expect(done.Text).To(Equal("Checkout shows the total."))
}

func TestWorkerKeepsASeatForTheAnswerItsTaskWaitsFor(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)

	first := b.assign(seat.AssignInput{Text: "Rename the package."})
	g.Eventually(b.tasks).WithTimeout(30 * time.Second).Should(HaveLen(1))
	other := b.assign(seat.AssignInput{Text: "Add a total to the cart."})
	b.settle(a2a.TaskStateInputRequired, "Rename it to what?")
	asked := b.outcome(first)
	g.Expect(asked.State).To(Equal(kagent.TaskInputRequired))
	g.Expect(asked.Text).To(Equal("Rename it to what?"))
	g.Consistently(b.tasks).WithTimeout(3*time.Second).Should(HaveLen(1), "the seat waits for the answer")

	answer := b.assign(seat.AssignInput{Text: "To cart.", TaskID: asked.TaskID})
	g.Eventually(b.tasks).WithTimeout(30 * time.Second).Should(Equal([][]string{{"Rename the package.", "To cart."}}))
	b.settle(a2a.TaskStateCompleted, "The package is named cart.")
	answered := b.outcome(answer)
	g.Expect(answered.State).To(Equal(kagent.TaskCompleted))
	g.Expect(answered.TaskID).To(Equal(asked.TaskID))

	g.Eventually(b.tasks).WithTimeout(30 * time.Second).Should(HaveLen(2))
	b.settle(a2a.TaskStateCompleted, "The cart shows a total.")
	g.Expect(b.outcome(other).Text).To(Equal("The cart shows a total."))
}

func TestWorkerReportsWorkForASeatThatDoesNotExist(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	b.seat.Claim = "no-such-claim"

	failed := b.outcome(b.assign(seat.AssignInput{Text: "Do the work."}))
	g.Expect(failed.Failure).To(Equal("the work did not reach the seat: AgentClaim default/no-such-claim does not exist"))
	g.Expect(failed.State).To(BeEmpty())
}

func TestWorkerReportsChangeDeadlineAndCancellationDetails(t *testing.T) {
	g := NewWithT(t)
	b := newBench(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	kube, err := client.New(cfg, client.Options{Scheme: NewScheme()})
	g.Expect(err).NotTo(HaveOccurred())
	claim := &slipwayv1alpha1.AgentClaim{}
	g.Expect(kube.Get(ctx, client.ObjectKey{Namespace: b.seat.Namespace, Name: b.seat.Claim}, claim)).To(Succeed())
	// Both groups refer to the same seat because neither Change gets past planning.
	set := &slipwayv1alpha1.AgentSet{
		Namespace: claim.Namespace, Name: claim.Name,
		Spec: slipwayv1alpha1.AgentSetSpec{Claims: []slipwayv1alpha1.ClaimGroup{{
			Name: "work", Template: slipwayv1alpha1.AgentClaimTemplate{Spec: claim.Spec},
		}}},
	}
	g.Expect(kube.Create(ctx, set)).To(Succeed())
	t.Cleanup(func() {
		if err := kube.Delete(context.Background(), claim); err != nil {
			t.Errorf("delete change test AgentClaim: %v", err)
		}
		if err := kube.Delete(context.Background(), set); err != nil {
			t.Errorf("delete change test AgentSet: %v", err)
		}
	})
	claim.Labels = map[string]string{
		slipwayv1alpha1.LabelAgentSetName: set.Name,
		slipwayv1alpha1.LabelClaimGroup:   "work",
		slipwayv1alpha1.LabelClaimIndex:   "0",
	}
	claim.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(set, slipwayv1alpha1.GroupVersion.WithKind("AgentSet"))}
	g.Expect(kube.Update(ctx, claim)).To(Succeed())

	input := change.Input{
		Namespace: set.Namespace, AgentSet: set.Name, PlannerGroup: "work", BuilderGroup: "work",
		Repository: "https://git.example.com/team/checkout.git", BaseBranch: "main", Request: "Improve checkout.",
		Timeout: "5s",
	}
	options := temporalclient.StartWorkflowOptions{TaskQueue: seat.TaskQueue}
	started, err := b.temporal.ExecuteWorkflow(ctx, options, change.WorkflowName, input)
	g.Expect(err).NotTo(HaveOccurred())
	err = started.Get(ctx, nil)
	failure, ok := errors.AsType[*temporal.ApplicationError](err)
	g.Expect(ok).To(BeTrue(), "workflow error: %v", err)
	g.Expect(failure.Type()).To(Equal("ChangeTimedOut"))
	var result change.Result
	g.Expect(failure.Details(&result)).To(Succeed())
	g.Expect(result.Tasks).To(BeEmpty())
	tasks := b.kagent.Tasks(b.session)
	g.Expect(tasks).To(HaveLen(1))
	g.Expect(tasks[0].Status.State).To(Equal(a2a.TaskStateCanceled))

	input.Timeout = ""
	input.Request = "Check cancellation."
	started, err = b.temporal.ExecuteWorkflow(ctx, options, change.WorkflowName, input)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(func() string {
		tasks := b.tasks()
		if len(tasks) == 0 {
			return ""
		}
		return strings.Join(tasks[len(tasks)-1], "\n")
	}).WithContext(ctx).Should(ContainSubstring(input.Request))
	g.Expect(b.temporal.CancelWorkflow(ctx, started.GetID(), started.GetRunID())).To(Succeed())
	err = started.Get(ctx, nil)
	canceled, ok := errors.AsType[*temporal.CanceledError](err)
	g.Expect(ok).To(BeTrue(), "workflow error: %v", err)
	var reason string
	g.Expect(canceled.Details(&result, &reason)).To(Succeed())
	g.Expect(result.Tasks).To(BeEmpty())
	tasks = b.kagent.Tasks(b.session)
	g.Expect(tasks).To(HaveLen(2))
	g.Expect(tasks[1].Status.State).To(Equal(a2a.TaskStateCanceled))
}

func TestWorkerServesProbes(t *testing.T) {
	g := NewWithT(t)
	connect(t)
	opts := testOptions(t)
	opts.HealthProbeBindAddress = freeAddress(t)
	start(t, opts)

	for _, path := range []string{"/healthz", "/readyz"} {
		g.Eventually(func(g Gomega) {
			response, err := http.Get("http://" + opts.HealthProbeBindAddress + path)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(response.Body.Close()).To(Succeed())
			g.Expect(response.StatusCode).To(Equal(http.StatusOK))
		}).WithTimeout(30 * time.Second).WithPolling(100 * time.Millisecond).Should(Succeed())
	}
}

func TestWorkerChecksNoticesAgainstKagentsKeys(t *testing.T) {
	g := NewWithT(t)
	connect(t)
	keys := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"keys":[]}`))
	}))
	defer keys.Close()
	notice := `{"statusUpdate":{"taskId":"task-1"}}`
	post := func(address string) int {
		response, err := http.Post("http://"+address+"/a2a/callbacks/default/a-seat", "application/json", strings.NewReader(notice))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(response.Body.Close()).To(Succeed())
		return response.StatusCode
	}

	unsigned := testOptions(t)
	start(t, unsigned)
	g.Expect(post(unsigned.CallbackBindAddress)).To(Equal(http.StatusNoContent),
		"without keys to check against, a notice is taken as it is")

	signed := testOptions(t)
	signed.CallbackURL = "http://" + signed.CallbackBindAddress
	signed.CallbackKeysURL = keys.URL
	start(t, signed)
	g.Expect(post(signed.CallbackBindAddress)).To(Equal(http.StatusUnauthorized))
}

func TestWorkerRejectsSettingsItCannotRunWith(t *testing.T) {
	cases := map[string]struct {
		adjust func(*Options)
		want   string
	}{
		"no kagent endpoint": {
			adjust: func(o *Options) { o.Kagent.APIURL = "" },
			want:   "kagent API URL is required",
		},
		"a callback URL that is no URL": {
			adjust: func(o *Options) { o.CallbackURL = "slipway-worker:8080" },
			want:   `callback URL "slipway-worker:8080" is not an http or https URL`,
		},
		"a callback URL with a path": {
			adjust: func(o *Options) { o.CallbackURL = "http://slipway-worker:8080/notices" },
			want:   "carries a path",
		},
		"a JWKS URL that is no URL": {
			adjust: func(o *Options) { o.CallbackKeysURL = "/.well-known/jwks.json" },
			want:   "is not an http or https URL",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			connect(t)
			opts := testOptions(t)
			tc.adjust(&opts)
			_, err := New(cfg, opts)
			g.Expect(err).To(MatchError(ContainSubstring(tc.want)))
		})
	}
}

func TestWorkerRequiresATemporalServer(t *testing.T) {
	g := NewWithT(t)
	connect(t)
	t.Setenv("TEMPORAL_ADDRESS", freeAddress(t))

	_, err := New(cfg, testOptions(t))
	g.Expect(err).To(MatchError(ContainSubstring("connect to Temporal (TEMPORAL_ADDRESS names the server)")))
}

func TestOptionsFlags(t *testing.T) {
	g := NewWithT(t)

	defaults := NewOptions()
	fs := flag.NewFlagSet("defaults", flag.ContinueOnError)
	defaults.AddFlags(fs)
	g.Expect(fs.Parse(nil)).To(Succeed())
	g.Expect(defaults).To(Equal(Options{
		CallbackBindAddress:    ":8080",
		HealthProbeBindAddress: ":8081",
	}))

	parsed := NewOptions()
	fs = flag.NewFlagSet("parsed", flag.ContinueOnError)
	parsed.AddFlags(fs)
	g.Expect(fs.Parse([]string{
		"--kagent-api-url=http://kagent-controller.kagent.svc.cluster.local:8083",
		"--kagent-token-file=/var/run/secrets/slipway.dev/kagent/token",
		"--kagent-user-id=slipway@example.com",
		"--callback-bind-address=:9443",
		"--callback-url=http://slipway-worker.slipway-system.svc.cluster.local:8080",
		"--callback-jwks-url=http://kagent-controller.kagent.svc.cluster.local:8083/.well-known/jwks.json",
		"--callback-issuer=http://kagent.example.com",
		"--health-probe-bind-address=:9000",
	})).To(Succeed())
	g.Expect(parsed).To(Equal(Options{
		Kagent: kagent.Config{
			APIURL:    "http://kagent-controller.kagent.svc.cluster.local:8083",
			TokenFile: "/var/run/secrets/slipway.dev/kagent/token",
			UserID:    "slipway@example.com",
		},
		CallbackBindAddress:    ":9443",
		CallbackURL:            "http://slipway-worker.slipway-system.svc.cluster.local:8080",
		CallbackKeysURL:        "http://kagent-controller.kagent.svc.cluster.local:8083/.well-known/jwks.json",
		CallbackIssuer:         "http://kagent.example.com",
		HealthProbeBindAddress: ":9000",
	}))
}
