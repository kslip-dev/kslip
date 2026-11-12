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

package seat

import (
	"context"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kube "sigs.k8s.io/controller-runtime/pkg/client"
	fakekube "sigs.k8s.io/controller-runtime/pkg/client/fake"

	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/kagent"
	fakekagent "github.com/tflynn3/slipway/internal/kagent/fake"
)

// builder is the seat the tests send work to.
var builder = Seat{Namespace: "team-a", Claim: "checkout-builder-0"}

// bench is a cluster holding one seat: the seat's AgentClaim, and the kagent
// API that holds its Session.
type bench struct {
	t *testing.T
	// kagent holds the seat's Session and its tasks.
	kagent *fakekagent.Server
	// claims holds the seat's AgentClaim.
	claims kube.Client
	// session is the Session bound to the seat.
	session string
	// activities reach both, as the worker's do.
	activities *Activities
}

// newBench returns a bench whose seat is bound.
func newBench(t *testing.T) *bench {
	t.Helper()
	ctx := context.Background()

	server, err := fakekagent.Start()
	if err != nil {
		t.Fatalf("start kagent API: %v", err)
	}
	t.Cleanup(server.Stop)
	agent := types.NamespacedName{Namespace: builder.Namespace, Name: "builder"}
	server.SetAgent(agent, "agent-uid", "rev-1")

	cfg := kagent.Config{APIURL: server.URL()}
	sessions, err := kagent.NewClient(cfg)
	if err != nil {
		t.Fatalf("create kagent client: %v", err)
	}
	t.Cleanup(func() { _ = sessions.Close() })
	session, err := sessions.Create(ctx, agent, "request-1", builder.Namespace+"/"+builder.Claim)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}
	gateway, err := kagent.NewGateway(cfg)
	if err != nil {
		t.Fatalf("create kagent gateway: %v", err)
	}
	t.Cleanup(func() { _ = gateway.Close() })

	scheme := runtime.NewScheme()
	if err := slipwayv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("build scheme: %v", err)
	}
	claim := &slipwayv1alpha1.AgentClaim{
		Namespace: builder.Namespace,
		Name:      builder.Claim,
		Spec:      slipwayv1alpha1.AgentClaimSpec{AgentRef: slipwayv1alpha1.AgentReference{Name: agent.Name}},
		Status: slipwayv1alpha1.AgentClaimStatus{
			Phase:    slipwayv1alpha1.AgentClaimBound,
			Bindings: 1,
			Session:  &slipwayv1alpha1.BoundSession{ID: session.ID, Revision: "rev-1", AgentUID: "agent-uid"},
		},
	}
	claims := fakekube.NewClientBuilder().WithScheme(scheme).WithObjects(claim).Build()

	return &bench{
		t:          t,
		kagent:     server,
		claims:     claims,
		session:    session.ID,
		activities: &Activities{Claims: claims, Tasks: gateway},
	}
}

// claim reads the seat's AgentClaim.
func (b *bench) claim() *slipwayv1alpha1.AgentClaim {
	b.t.Helper()
	claim := &slipwayv1alpha1.AgentClaim{}
	key := types.NamespacedName{Namespace: builder.Namespace, Name: builder.Claim}
	if err := b.claims.Get(context.Background(), key, claim); err != nil {
		b.t.Fatalf("read claim: %v", err)
	}
	return claim
}

// unbind leaves the seat without a Session, as while its claim is rebinding.
func (b *bench) unbind() {
	b.t.Helper()
	claim := b.claim()
	claim.Status.Phase = slipwayv1alpha1.AgentClaimPending
	claim.Status.Session = nil
	if err := b.claims.Update(context.Background(), claim); err != nil {
		b.t.Fatalf("unbind claim: %v", err)
	}
}

// bind binds the seat to its Session.
func (b *bench) bind() {
	b.t.Helper()
	claim := b.claim()
	claim.Status.Phase = slipwayv1alpha1.AgentClaimBound
	claim.Status.Session = &slipwayv1alpha1.BoundSession{ID: b.session}
	if err := b.claims.Update(context.Background(), claim); err != nil {
		b.t.Fatalf("bind claim: %v", err)
	}
}

// remove deletes the seat's AgentClaim.
func (b *bench) remove() {
	b.t.Helper()
	if err := b.claims.Delete(context.Background(), b.claim()); err != nil {
		b.t.Fatalf("delete claim: %v", err)
	}
}

// tasks returns the tasks of the seat's Session, oldest first.
func (b *bench) tasks() []*a2a.Task {
	return b.kagent.Tasks(b.session)
}

// settle ends the latest task of the seat's Session the way an agent does.
func (b *bench) settle(state a2a.TaskState, said string) {
	b.t.Helper()
	tasks := b.tasks()
	if len(tasks) == 0 {
		b.t.Fatalf("the seat has no task to settle")
	}
	b.kagent.Settle(string(tasks[len(tasks)-1].ID), state, said)
}

// reads counts the times a task of the seat was read.
func (b *bench) reads() int {
	count := 0
	for _, call := range b.kagent.Calls() {
		if call.Method == "GetTask" {
			count++
		}
	}
	return count
}
