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

package change

import (
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/tflynn3/slipway/internal/seat"
)

// Register adds the Change workflow and activities to a worker.
func Register(registry seat.Registry, kube *Kubernetes) {
	git := &GitActivities{CheckLease: kube.VerifyMergeLease}
	registry.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	registry.RegisterActivityWithOptions(kube.ResolveSeats, activity.RegisterOptions{Name: ResolveSeatsActivity})
	registry.RegisterActivityWithOptions(kube.AcquireLease, activity.RegisterOptions{Name: AcquireLeaseActivity})
	registry.RegisterActivityWithOptions(kube.RenewLease, activity.RegisterOptions{Name: RenewLeaseActivity})
	registry.RegisterActivityWithOptions(kube.ReleaseLease, activity.RegisterOptions{Name: ReleaseLeaseActivity})
	registry.RegisterActivityWithOptions(git.Merge, activity.RegisterOptions{Name: MergeActivity})
}
