// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package nodeuid

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptedGetter answers each call with the next scripted result and repeats
// the last one when the script runs out.
type scriptedGetter struct {
	mu      sync.Mutex
	results []getResult
	calls   int
}

type getResult struct {
	uid string
	err error
}

func (s *scriptedGetter) get(_ context.Context, _ string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r := s.results[min(s.calls, len(s.results)-1)]
	s.calls++

	return r.uid, r.err
}

func (s *scriptedGetter) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.calls
}

func runWatcher(t *testing.T, w *Watcher) context.CancelFunc {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		assert.NoError(t, w.Run(ctx))
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	return cancel
}

func TestWatcher_UnknownUntilFirstLookupSucceeds(t *testing.T) {
	g := &scriptedGetter{results: []getResult{
		{err: errors.New("forbidden")},
		{err: errors.New("forbidden")},
		{uid: "uid-1"},
	}}
	w := NewWatcher("node1", g.get, time.Hour)
	w.retryDelay = time.Millisecond

	assert.Empty(t, w.NodeUID(), "no lookup has succeeded yet")

	runWatcher(t, w)

	require.Eventually(t, func() bool { return w.NodeUID() == "uid-1" }, time.Second, time.Millisecond)
	assert.Equal(t, 3, g.callCount(), "failed lookups are retried, a known UID waits for the refresh interval")
}

func TestWatcher_RefreshPicksUpRecreatedNode(t *testing.T) {
	g := &scriptedGetter{results: []getResult{
		{uid: "uid-1"},
		{err: errors.New("nodes \"node1\" not found")},
		{uid: "uid-2"},
	}}
	w := NewWatcher("node1", g.get, 5*time.Millisecond)

	runWatcher(t, w)

	require.Eventually(t, func() bool { return g.callCount() >= 2 }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return w.NodeUID() == "uid-2" }, time.Second, time.Millisecond)
}

func TestWatcher_FailedRefreshKeepsLastUID(t *testing.T) {
	g := &scriptedGetter{results: []getResult{
		{uid: "uid-1"},
		{err: errors.New("timeout")},
	}}
	w := NewWatcher("node1", g.get, 5*time.Millisecond)

	runWatcher(t, w)

	require.Eventually(t, func() bool { return g.callCount() >= 3 }, time.Second, time.Millisecond)
	assert.Equal(t, "uid-1", w.NodeUID())
}

func TestWatcher_EmptyUIDIsAFailedLookup(t *testing.T) {
	g := &scriptedGetter{results: []getResult{{uid: ""}, {uid: "uid-1"}}}
	w := NewWatcher("node1", g.get, time.Hour)
	w.retryDelay = time.Millisecond

	runWatcher(t, w)

	require.Eventually(t, func() bool { return w.NodeUID() == "uid-1" }, time.Second, time.Millisecond)
}

func TestWatcher_RunReturnsOnCancel(t *testing.T) {
	g := &scriptedGetter{results: []getResult{{err: errors.New("forbidden")}}}
	w := NewWatcher("node1", g.get, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.NoError(t, w.Run(ctx))
	assert.Empty(t, w.NodeUID())
}
