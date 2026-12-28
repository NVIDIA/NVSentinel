// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package breaker

import (
	"context"
	"errors"
	"sync"
)

// fakeClient is an in-memory K8sClientOperations and TripStore. The tests of the breaker
// roles and of the breaker of the node groups use it: they change the node counts between
// two checks, and they make a write of the ConfigMap fail.
type fakeClient struct {
	mu sync.Mutex

	total    int
	cordoned int

	deleted map[string]bool // the nodes that NodeExists reports as not in the cluster

	data         map[string]string // the keys of the circuit breaker ConfigMap
	stateWrites  int
	failNextRead bool
	// afterStaleClear runs after each removal of a stale trippedBy. A test uses it to
	// change the ConfigMap as a different pod does at that time.
	afterStaleClear func(data map[string]string)
	// tripWrites counts the writes of status and trippedBy in one update.
	tripWrites int
	// failTripWrites is the number of such writes that fail next.
	failTripWrites int
}

func newFakeClient(total, cordoned int) *fakeClient {
	return &fakeClient{total: total, cordoned: cordoned, data: map[string]string{}}
}

func (f *fakeClient) GetTotalNodes(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.total, nil
}

func (f *fakeClient) GetCordonedNodes(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.cordoned, nil
}

func (f *fakeClient) NodeExists(_ context.Context, name string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return !f.deleted[name], nil
}

func (f *fakeClient) EnsureCircuitBreakerConfigMap(_ context.Context, _, _ string, initial State) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, ok := f.data["status"]; !ok {
		f.data["status"] = string(initial)
		f.data["cursor"] = string(CursorModeResume)
	}

	return nil
}

func (f *fakeClient) ReadCircuitBreakerState(context.Context, string, string) (State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.failNextRead {
		f.failNextRead = false
		return "", errors.New("read failed")
	}

	state := State(f.data["status"])

	return state, nil
}

func (f *fakeClient) WriteCircuitBreakerState(_ context.Context, _, _ string, state State) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.data["status"] = string(state)
	f.stateWrites++

	return nil
}

func (f *fakeClient) ReadCursorMode(context.Context, string, string) (CursorMode, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return CursorMode(f.data["cursor"]), nil
}

func (f *fakeClient) WriteCursorMode(_ context.Context, _, _ string, mode CursorMode) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.data["cursor"] = string(mode)

	return nil
}

// WriteCircuitBreakerTrip sets status and trippedBy in one update, as one ConfigMap write
// does.
func (f *fakeClient) WriteCircuitBreakerTrip(_ context.Context, _, _, trippedBy string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.failTripWrites > 0 {
		f.failTripWrites--
		return errors.New("write failed")
	}

	f.data["status"] = string(StateTripped)

	if trippedBy == "" {
		delete(f.data, "trippedBy")
	} else {
		f.data["trippedBy"] = trippedBy
	}

	f.tripWrites++

	return nil
}

func (f *fakeClient) ReadCircuitBreakerTrippedBy(context.Context, string, string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.data["trippedBy"], nil
}

// ClearStaleCircuitBreakerTrippedBy removes trippedBy only when status is not TRIPPED, as
// the one update of the ConfigMap does.
func (f *fakeClient) ClearStaleCircuitBreakerTrippedBy(context.Context, string, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.data["status"] != string(StateTripped) {
		delete(f.data, "trippedBy")
	}

	if f.afterStaleClear != nil {
		f.afterStaleClear(f.data)
	}

	return nil
}

func (f *fakeClient) key(name string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	value, ok := f.data[name]

	return value, ok
}

func (f *fakeClient) setCounts(total, cordoned int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.total, f.cordoned = total, cordoned
}
