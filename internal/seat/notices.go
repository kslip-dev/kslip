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
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/tflynn3/slipway/api/v1alpha1"
)

// NoticeQueue holds one pending wake-up per seat until the controller reconciles it.
type NoticeQueue struct {
	mu      sync.Mutex
	pending map[types.NamespacedName]struct{}
	events  chan event.GenericEvent
}

// NewNoticeQueue creates the queue shared by the receiver and reconciler.
func NewNoticeQueue() *NoticeQueue {
	return &NoticeQueue{
		pending: make(map[types.NamespacedName]struct{}),
		events:  make(chan event.GenericEvent, 256),
	}
}

func (n *NoticeQueue) offer(key types.NamespacedName) string {
	if n == nil {
		return noticeDropped
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, exists := n.pending[key]; exists {
		return noticeCoalesced
	}
	if len(n.pending) == cap(n.events) {
		return noticeDropped
	}
	select {
	case n.events <- event.GenericEvent{Object: &v1.AgentClaim{Namespace: key.Namespace, Name: key.Name}}:
		n.pending[key] = struct{}{}
		return noticeEnqueued
	default:
		return noticeDropped
	}
}

func (n *NoticeQueue) take(key types.NamespacedName) bool {
	if n == nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	_, exists := n.pending[key]
	delete(n.pending, key)
	return exists
}
