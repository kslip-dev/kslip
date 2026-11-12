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

// Package e2e runs Slipway against a kagent control plane on Agent Substrate.
// The cluster in the current kubeconfig holds both, as `make e2e-up` leaves it.
package e2e

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	kagentclient "github.com/kagent-dev/kagent/go/api/client"
	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	kagentv1alpha3 "github.com/kagent-dev/kagent/go/api/v1alpha3"
	. "github.com/onsi/gomega"
	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
)

const (
	// kagentNamespace holds the kagent release, its default Harnesses and the
	// model credentials, and so the Agents and claims of these tests.
	kagentNamespace = "kagent"
	// slipwayNamespace and slipwayAccount name the identity Slipway presents
	// to kagent. The tests send work to seats under the same identity.
	slipwayNamespace = "slipway-system"
	slipwayAccount   = "slipway"
	// kagentAudience is the audience kagent verifies ServiceAccount tokens for.
	kagentAudience = "kagent-invocation"
	// harness is the kagent Harness the chart installs for its own runtime.
	harness = "kagent-default"

	// hostAddressEnv overrides the address at which the cluster reaches the
	// machine running the tests, where the model is served.
	hostAddressEnv     = "SLIPWAY_E2E_HOST_ADDRESS"
	defaultHostAddress = "172.17.0.1"

	callTimeout = time.Minute
)

var (
	ctx = context.Background()

	kube     client.Client
	sessions apiv1.SessionServiceClient
	system   apiv1.SystemServiceClient
	gateway  *kagentclient.GatewayClientSet

	// served is the model Agents call, and modelURL its address in the
	// cluster.
	served   *model
	modelURL string
)

// bearer presents one token on every call.
type bearer string

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

func (b bearer) RequireTransportSecurity() bool { return false }

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	fail := func(step string, err error) int {
		fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
		return 1
	}

	cfg, err := ctrl.GetConfig()
	if err != nil {
		return fail("load kubeconfig", err)
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, slipwayv1alpha1.AddToScheme, kagentv1alpha3.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			return fail("build scheme", err)
		}
	}
	if kube, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		return fail("create client", err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return fail("create clientset", err)
	}

	address, stopForward, err := forwardPort(kagentNamespace, "service/kagent-controller", 8083)
	if err != nil {
		return fail("reach the kagent API", err)
	}
	defer stopForward()
	apiURL := "http://" + address

	// Only the identity that created a Session can send it work, so the tests
	// act as Slipway's ServiceAccount.
	expiration := int64(3600)
	token, err := clientset.CoreV1().ServiceAccounts(slipwayNamespace).CreateToken(ctx, slipwayAccount,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{kagentAudience},
			ExpirationSeconds: &expiration,
		}}, metav1.CreateOptions{})
	if err != nil {
		return fail("issue a token for Slipway's ServiceAccount", err)
	}
	identity := kagentclient.WithGRPCDialOptions(grpc.WithPerRPCCredentials(bearer(token.Status.Token)))

	api, err := kagentclient.NewAPI(apiURL, identity)
	if err != nil {
		return fail("create kagent API client", err)
	}
	defer func() { _ = api.Close() }()
	connection, err := api.Conn()
	if err != nil {
		return fail("connect to the kagent API", err)
	}
	sessions = apiv1.NewSessionServiceClient(connection)
	system = apiv1.NewSystemServiceClient(connection)
	if gateway, err = kagentclient.NewGateway(apiURL, identity); err != nil {
		return fail("create kagent gateway client", err)
	}
	defer func() { _ = gateway.Close() }()

	stopModel, err := serveModel()
	if err != nil {
		return fail("serve the model", err)
	}
	defer stopModel()

	return m.Run()
}

// forwardPort forwards a local port to a cluster resource and returns the local address.
func forwardPort(namespace, resource string, targetPort int) (string, func(), error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		return "", nil, err
	}

	forward := exec.Command("kubectl", "--namespace", namespace, "port-forward",
		resource, fmt.Sprintf("%d:%d", port, targetPort))
	forward.Stderr = os.Stderr
	if err := forward.Start(); err != nil {
		return "", nil, fmt.Errorf("start kubectl port-forward: %w", err)
	}
	stop := func() {
		_ = forward.Process.Kill()
		_ = forward.Wait()
	}

	address := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(30 * time.Second)
	for {
		connection, err := net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			_ = connection.Close()
			return address, stop, nil
		}
		if time.Now().After(deadline) {
			stop()
			return "", nil, fmt.Errorf("port-forward to %s/%s did not open: %w", namespace, resource, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// serveModel serves a deterministic model from this process and gives it a
// DNS name in the cluster. Agent runtimes reach only the hosts their model
// configuration names, and only by name.
func serveModel() (func(), error) {
	host := os.Getenv(hostAddressEnv)
	if host == "" {
		host = defaultHostAddress
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil, fmt.Errorf("%s must be an IP address, got %q", hostAddressEnv, host)
	}
	addressType := discoveryv1.AddressTypeIPv4
	if ip.To4() == nil {
		addressType = discoveryv1.AddressTypeIPv6
	}

	var err error
	if served, err = startModel(); err != nil {
		return nil, err
	}
	port := int32(served.port())

	// A Service without a selector, backed by an EndpointSlice that names
	// this machine.
	service := &corev1.Service{}
	service.Namespace, service.GenerateName = kagentNamespace, "slipway-e2e-model-"
	service.Spec.Ports = []corev1.ServicePort{{Name: "http", Port: port, TargetPort: intstr.FromInt32(port)}}
	if err := kube.Create(ctx, service); err != nil {
		served.stop()
		return nil, err
	}
	stop := func() {
		_ = kube.Delete(context.Background(), service)
		served.stop()
	}

	portName, protocol := "http", corev1.ProtocolTCP
	slice := &discoveryv1.EndpointSlice{}
	slice.Namespace, slice.Name = service.Namespace, service.Name
	slice.Labels = map[string]string{discoveryv1.LabelServiceName: service.Name}
	slice.AddressType = addressType
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{host}}}
	slice.Ports = []discoveryv1.EndpointPort{{Name: &portName, Port: &port, Protocol: &protocol}}
	if err := kube.Create(ctx, slice); err != nil {
		stop()
		return nil, err
	}

	modelURL = fmt.Sprintf("http://%s.%s.svc.cluster.local:%d/v1", service.Name, service.Namespace, port)
	return func() {
		_ = kube.Delete(context.Background(), slice)
		stop()
	}, nil
}

// newGomega returns assertions paced for a cluster that pulls images and
// starts runtimes.
func newGomega(t *testing.T) Gomega {
	g := NewWithT(t)
	g.SetDefaultEventuallyTimeout(3 * time.Minute)
	g.SetDefaultEventuallyPollingInterval(2 * time.Second)
	g.SetDefaultConsistentlyDuration(45 * time.Second)
	g.SetDefaultConsistentlyPollingInterval(5 * time.Second)
	return g
}

// call bounds one request to kagent.
func call() (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, callTimeout)
}

// ask sends a question to a Session and returns the completed task.
func ask(g Gomega, sessionID, question string) *a2a.Task {
	seat, err := gateway.A2A.ForSession(ctx, sessionID)
	g.Expect(err).NotTo(HaveOccurred())

	callCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	result, err := seat.SendMessage(callCtx, &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(question)),
	})
	g.Expect(err).NotTo(HaveOccurred(), "send %q to Session %s", question, sessionID)
	task, isTask := result.(*a2a.Task)
	g.Expect(isTask).To(BeTrue(), "kagent answers a message with a task, got %T", result)

	g.Eventually(func(g Gomega) {
		readCtx, cancel := call()
		defer cancel()
		task, err = seat.GetTask(readCtx, &a2a.GetTaskRequest{ID: task.ID})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(task.Status.State).To(Equal(a2a.TaskStateCompleted), "the agent said %q; %s", text(task), served.log())
	}).Should(Succeed())
	return task
}

// text gathers everything the agent said in a task.
func text(task *a2a.Task) string {
	var said []string
	add := func(parts a2a.ContentParts) {
		for _, part := range parts {
			if value := part.Text(); value != "" {
				said = append(said, value)
			}
		}
	}
	for _, artifact := range task.Artifacts {
		add(artifact.Parts)
	}
	if task.Status.Message != nil {
		add(task.Status.Message.Parts)
	}
	for _, message := range task.History {
		if message.Role == a2a.MessageRoleAgent {
			add(message.Parts)
		}
	}
	return strings.Join(said, "\n")
}

// actorState returns the state of the Substrate Actor that runs a Session.
func actorState(g Gomega, sessionID string) ateapi.ActorState {
	callCtx, cancel := call()
	defer cancel()
	response, err := system.ListSubstrateActors(callCtx, &apiv1.ListSubstrateActorsRequest{Atespace: kagentNamespace})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(response.GetAteApiError()).To(BeEmpty())
	name := "session-" + strings.ToLower(sessionID)
	for _, actor := range response.GetActors() {
		if actor.GetMetadata().GetName() == name {
			return actor.GetStatus().GetState()
		}
	}
	g.Expect(response.GetActors()).To(ContainElement(HaveField("Metadata.Name", name)), "no Actor runs Session %s", sessionID)
	return ateapi.ActorState_ACTOR_STATE_UNSPECIFIED
}

// sessionExists reports whether kagent holds a Session.
func sessionExists(g Gomega, sessionID string) bool {
	callCtx, cancel := call()
	defer cancel()
	_, err := sessions.GetSession(callCtx, &apiv1.GetSessionRequest{SessionId: sessionID})
	if status.Code(err) == codes.NotFound {
		return false
	}
	g.Expect(err).NotTo(HaveOccurred())
	return true
}

// newAgent creates an Agent that answers from the test's model. It returns
// the Agent and a function that waits for the Agent to compile a revision
// other than the given one; kagent pulls the runtime image and snapshots it
// before the first.
func newAgent(t *testing.T, g Gomega, configure ...func(*kagentv1alpha3.Agent)) (*kagentv1alpha3.Agent, func(other string) string) {
	t.Helper()
	model := &kagentv1alpha3.ModelConfig{}
	model.Namespace, model.GenerateName = kagentNamespace, "slipway-e2e-"
	model.Spec = kagentv1alpha3.ModelConfigSpec{
		Provider:        kagentv1alpha3.ModelProviderOpenAI,
		Model:           modelName,
		APIKeySecret:    "kagent-openai",
		APIKeySecretKey: "OPENAI_API_KEY",
		OpenAI:          &kagentv1alpha3.OpenAIConfig{BaseURL: modelURL},
	}
	g.Expect(kube.Create(ctx, model)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), model) })

	agent := &kagentv1alpha3.Agent{}
	agent.Namespace, agent.GenerateName = kagentNamespace, "slipway-e2e-"
	agent.Spec.Template.Inline = &kagentv1alpha3.AgentTemplateSpec{
		ModelConfig:  &kagentv1alpha3.ObjectReference{Name: model.Name},
		Description:  "A seat for the Slipway end-to-end tests",
		SystemPrompt: "Reply briefly.",
	}
	agent.Spec.HarnessRef = corev1.LocalObjectReference{Name: harness}
	for _, option := range configure {
		option(agent)
	}
	g.Expect(kube.Create(ctx, agent)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), agent) })

	revision := func(other string) string {
		var latest string
		g.Eventually(func(g Gomega) {
			g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(agent), agent)).To(Succeed())
			latest = agent.Status.LatestSuccessfulRevision
			g.Expect(latest).NotTo(BeEmpty(), "conditions: %+v", agent.Status.Conditions)
			g.Expect(latest).NotTo(Equal(other), "conditions: %+v", agent.Status.Conditions)
		}).WithTimeout(15 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
		return latest
	}
	return agent, revision
}

func newClaim(t *testing.T, g Gomega, agent *kagentv1alpha3.Agent) *slipwayv1alpha1.AgentClaim {
	t.Helper()
	claim := &slipwayv1alpha1.AgentClaim{}
	claim.Namespace, claim.Name = kagentNamespace, agent.Name
	claim.Spec.AgentRef.Name = agent.Name
	g.Expect(kube.Create(ctx, claim)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), claim) })
	return claim
}

func TestSeat(t *testing.T) {
	g := newGomega(t)
	agent, revision := newAgent(t, g)
	firstRevision := revision("")
	claim := newClaim(t, g, agent)

	// bound waits for the claim to hold a Session other than the given one.
	bound := func(other string) *slipwayv1alpha1.AgentClaim {
		g.Eventually(func(g Gomega) {
			g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(claim), claim)).To(Succeed())
			g.Expect(claim.Status.Phase).To(Equal(slipwayv1alpha1.AgentClaimBound), "conditions: %+v", claim.Status.Conditions)
			g.Expect(claim.Status.Session).NotTo(BeNil())
			g.Expect(claim.Status.Session.ID).NotTo(Equal(other))
		}).Should(Succeed())
		return claim
	}

	t.Log("A claim binds to a Session at the Agent's revision.")
	first := bound("").Status.Session.ID
	g.Expect(claim.Status.Session.Revision).To(Equal(firstRevision))
	g.Expect(claim.Status.Bindings).To(BeEquivalentTo(1))
	g.Expect(sessionExists(g, first)).To(BeTrue())

	t.Log("The seat answers work sent under Slipway's identity.")
	answer := ask(g, first, "What is 2+2?")
	g.Expect(text(answer)).To(ContainSubstring("The answer is 4."))
	g.Expect(answer.ContextID).To(Equal(first), "the Session ID is the A2A context ID")

	t.Log("kagent suspends the idle runtime, and the next message resumes the same Session.")
	g.Eventually(func(g Gomega) {
		g.Expect(actorState(g, first)).To(Equal(ateapi.ActorState_ACTOR_STATE_SUSPENDED))
	}).WithTimeout(5 * time.Minute).Should(Succeed())
	answer = ask(g, first, "What is 3+3?")
	g.Expect(text(answer)).To(ContainSubstring("The answer is 6."))
	g.Expect(answer.ContextID).To(Equal(first))

	seat, err := gateway.A2A.ForSession(ctx, first)
	g.Expect(err).NotTo(HaveOccurred())
	listCtx, cancel := call()
	tasks, err := seat.ListTasks(listCtx, &a2a.ListTasksRequest{ContextID: first})
	cancel()
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(tasks.Tasks).To(HaveLen(2), "both questions belong to the seat's one conversation")
	g.Expect(bound("").Status.Session.ID).To(Equal(first), "the claim kept its Session through the suspension")

	t.Log("Editing the Agent moves the seat to the revision kagent compiles.")
	g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(agent), agent)).To(Succeed())
	agent.Spec.Template.Inline.SystemPrompt = "Reply in one short sentence."
	g.Expect(kube.Update(ctx, agent)).To(Succeed())
	secondRevision := revision(firstRevision)

	bound(first)
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(claim), claim)).To(Succeed())
		g.Expect(claim.Status.Session).NotTo(BeNil())
		g.Expect(claim.Status.Session.Revision).To(Equal(secondRevision))
	}).Should(Succeed())
	second := claim.Status.Session.ID
	g.Expect(sessionExists(g, first)).To(BeFalse(), "the replaced Session is deleted")

	// A claim that compared revisions wrongly would replace its Session on
	// every pass.
	g.Consistently(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(claim), claim)).To(Succeed())
		g.Expect(claim.Status.Phase).To(Equal(slipwayv1alpha1.AgentClaimBound))
		g.Expect(claim.Status.Session.ID).To(Equal(second))
		g.Expect(claim.Status.Bindings).To(BeEquivalentTo(2))
	}).Should(Succeed())

	t.Log("Deleting the claim deletes its Session.")
	g.Expect(kube.Delete(ctx, claim)).To(Succeed())
	g.Eventually(func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, client.ObjectKeyFromObject(claim), &slipwayv1alpha1.AgentClaim{}))
	}).Should(BeTrue())
	g.Expect(sessionExists(g, second)).To(BeFalse())
}

func TestSet(t *testing.T) {
	g := newGomega(t)
	agent, revision := newAgent(t, g)
	revision("")

	replicas := int32(2)
	builders := slipwayv1alpha1.ClaimGroup{Name: "builder", Replicas: &replicas}
	builders.Template.Spec.AgentRef.Name = agent.Name
	set := &slipwayv1alpha1.AgentSet{}
	set.Namespace, set.Name = kagentNamespace, agent.Name
	set.Spec.Claims = []slipwayv1alpha1.ClaimGroup{builders}
	g.Expect(kube.Create(ctx, set)).To(Succeed())
	t.Cleanup(func() { _ = kube.Delete(context.Background(), set) })

	// claims returns the set's claims, by name.
	claims := func(g Gomega) map[string]slipwayv1alpha1.AgentClaim {
		list := &slipwayv1alpha1.AgentClaimList{}
		g.Expect(kube.List(ctx, list, client.InNamespace(kagentNamespace),
			client.MatchingLabels{slipwayv1alpha1.LabelAgentSetName: set.Name})).To(Succeed())
		found := map[string]slipwayv1alpha1.AgentClaim{}
		for _, claim := range list.Items {
			found[claim.Name] = claim
		}
		return found
	}
	// ready waits until the set has the given number of claims, all bound,
	// and returns them.
	ready := func(count int) map[string]slipwayv1alpha1.AgentClaim {
		var found map[string]slipwayv1alpha1.AgentClaim
		g.Eventually(func(g Gomega) {
			g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(set), set)).To(Succeed())
			g.Expect(set.Status.ObservedGeneration).To(Equal(set.Generation))
			g.Expect(set.Status.Replicas).To(BeEquivalentTo(count))
			g.Expect(set.Status.BoundReplicas).To(BeEquivalentTo(count), "conditions: %+v", set.Status.Conditions)
			g.Expect(meta.IsStatusConditionTrue(set.Status.Conditions, slipwayv1alpha1.AgentSetConditionReady)).To(BeTrue())
			found = claims(g)
			g.Expect(found).To(HaveLen(count))
		}).Should(Succeed())
		return found
	}
	zero, one := set.Name+"-builder-0", set.Name+"-builder-1"

	t.Log("A set creates its claims, and each binds to a Session of its own.")
	both := ready(2)
	g.Expect(both).To(HaveKey(zero))
	g.Expect(both).To(HaveKey(one))
	kept, dropped := both[zero].Status.Session.ID, both[one].Status.Session.ID
	g.Expect(kept).NotTo(Equal(dropped))
	g.Expect(sessionExists(g, kept)).To(BeTrue())
	g.Expect(sessionExists(g, dropped)).To(BeTrue())

	t.Log("Lowering replicas deletes the claim with the highest index, and its Session.")
	g.Eventually(func(g Gomega) {
		g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(set), set)).To(Succeed())
		*set.Spec.Claims[0].Replicas = 1
		g.Expect(kube.Update(ctx, set)).To(Succeed())
	}).Should(Succeed())
	remaining := ready(1)
	g.Expect(remaining).To(HaveKey(zero))
	g.Expect(remaining[zero].Status.Session.ID).To(Equal(kept), "the remaining seat keeps its Session")
	g.Eventually(func(g Gomega) {
		g.Expect(sessionExists(g, dropped)).To(BeFalse())
	}).Should(Succeed())

	t.Log("Deleting the set deletes its claims and their Sessions.")
	g.Expect(kube.Delete(ctx, set)).To(Succeed())
	g.Eventually(func(g Gomega) {
		g.Expect(claims(g)).To(BeEmpty())
	}).Should(Succeed())
	g.Expect(sessionExists(g, kept)).To(BeFalse())
}

func TestLeases(t *testing.T) {
	g := newGomega(t)
	// A repository of the test's own keeps leases left in the cluster by
	// other runs out of the comparison.
	prefix := "slipway-e2e-" + utilrand.String(5)
	lease := func(suffix string, mode slipwayv1alpha1.PathLeaseMode, duration int32, write slipwayv1alpha1.PathPattern,
	) *slipwayv1alpha1.PathLease {
		created := &slipwayv1alpha1.PathLease{}
		created.Namespace, created.Name = kagentNamespace, prefix+"-"+suffix
		created.Spec.Repository = "github.com/example/" + prefix
		created.Spec.Mode = mode
		created.Spec.LeaseDurationSeconds = duration
		created.Spec.Writes = []slipwayv1alpha1.PathPattern{write}
		created.Spec.Holder = t.Name()
		g.Expect(kube.Create(ctx, created)).To(Succeed())
		t.Cleanup(func() { _ = kube.Delete(context.Background(), created) })
		return created
	}
	// stands waits until a lease has the given phase and readiness to merge.
	stands := func(lease *slipwayv1alpha1.PathLease, phase slipwayv1alpha1.PathLeasePhase, mergeReady bool) {
		g.Eventually(func(g Gomega) {
			g.Expect(kube.Get(ctx, client.ObjectKeyFromObject(lease), lease)).To(Succeed())
			g.Expect(lease.Status.Phase).To(Equal(phase), "conditions: %+v", lease.Status.Conditions)
			g.Expect(meta.IsStatusConditionTrue(lease.Status.Conditions, slipwayv1alpha1.PathLeaseConditionMergeReady)).
				To(Equal(mergeReady))
		}).Should(Succeed())
	}

	t.Log("An exclusive lease holds later work on its paths back.")
	first := lease("a", slipwayv1alpha1.PathLeaseExclusive, 0, "internal/cart/**")
	second := lease("b", slipwayv1alpha1.PathLeaseOrdered, 0, "internal/cart/cart.go")
	stands(first, slipwayv1alpha1.PathLeaseHeld, true)
	stands(second, slipwayv1alpha1.PathLeasePending, false)
	g.Expect(second.Status.WaitingFor).To(Equal([]string{first.Name}))

	t.Log("Deleting a lease releases the work behind it.")
	g.Expect(kube.Delete(ctx, first)).To(Succeed())
	stands(second, slipwayv1alpha1.PathLeaseHeld, true)

	t.Log("Ordered leases proceed together and merge in order.")
	third := lease("c", slipwayv1alpha1.PathLeaseOrdered, 0, "internal/**/cart.go")
	stands(third, slipwayv1alpha1.PathLeaseHeld, false)
	g.Expect(third.Status.MergeAfter).To(Equal([]string{second.Name}))
	g.Expect(kube.Delete(ctx, second)).To(Succeed())
	stands(third, slipwayv1alpha1.PathLeaseHeld, true)

	t.Log("An expired exclusive lease releases waiting work without being deleted.")
	expiring := lease("d", slipwayv1alpha1.PathLeaseExclusive, 10, "docs/**")
	waiting := lease("e", slipwayv1alpha1.PathLeaseOrdered, 0, "docs/install.md")
	stands(expiring, slipwayv1alpha1.PathLeaseHeld, true)
	stands(waiting, slipwayv1alpha1.PathLeasePending, false)
	stands(expiring, slipwayv1alpha1.PathLeaseExpired, false)
	stands(waiting, slipwayv1alpha1.PathLeaseHeld, true)
}
