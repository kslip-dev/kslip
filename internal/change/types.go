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

// Package change coordinates planning, building, and merging work on a repository.
package change

import (
	slipwayv1alpha1 "github.com/tflynn3/slipway/api/v1alpha1"
	"github.com/tflynn3/slipway/internal/seat"
)

const (
	// WorkflowName is the Temporal workflow type for a change.
	WorkflowName = "Change"

	ResolveSeatsActivity = "ChangeResolveSeats"
	AcquireLeaseActivity = "ChangeAcquireLease"
	RenewLeaseActivity   = "ChangeRenewLease"
	ReleaseLeaseActivity = "ChangeReleaseLease"
	MergeActivity        = "ChangeMerge"
)

// Input identifies the seats, repository and request for a Change workflow.
type Input struct {
	Namespace    string `json:"namespace"`
	AgentSet     string `json:"agentSet"`
	PlannerGroup string `json:"plannerGroup"`
	BuilderGroup string `json:"builderGroup"`
	Repository   string `json:"repository"`
	BaseBranch   string `json:"baseBranch"`
	Request      string `json:"request"`
	// Timeout is a Go duration string for planning, building and merging.
	// An empty value uses 45 minutes. The maximum is two hours.
	Timeout string `json:"timeout,omitempty"`
	// KeepSeatWork leaves assignments with their seats when the Change
	// stops waiting for them.
	KeepSeatWork bool `json:"keepSeatWork,omitempty"`
}

// Plan is the structured response from a planner.
type Plan struct {
	Tasks []Task `json:"tasks"`
}

// Task is one assignment for a builder, with the paths its work touches.
type Task struct {
	Instructions string                        `json:"instructions"`
	Writes       []slipwayv1alpha1.PathPattern `json:"writes"`
	Reads        []slipwayv1alpha1.PathPattern `json:"reads,omitempty"`
}

// Seats identifies the planner and builders resolved from an AgentSet.
type Seats struct {
	Planner  seat.Seat
	Builders []seat.Seat
}

// LeaseKey identifies the PathLease owned by a task.
type LeaseKey struct {
	Namespace string
	Name      string
	Holder    string
}

// LeaseRequest describes the paths one task leases in a repository.
type LeaseRequest struct {
	Key        LeaseKey
	Repository string
	Task       Task
}

// LeaseStatus describes the lease for scheduling. The merge independently
// checks the lease before updating the base branch.
type LeaseStatus struct {
	Held       bool
	MergeReady bool
}

// Result lists the branches and commits of the completed tasks in plan order.
type Result struct {
	Tasks []TaskResult `json:"tasks"`
}

// TaskResult identifies a task's branch and the commit it merged.
type TaskResult struct {
	Branch string `json:"branch"`
	Commit string `json:"commit"`
}
