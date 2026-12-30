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

package nodeloop

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
)

const (
	testService = "fault-quarantine"
	nodeA       = "node-a"
	nodeB       = "node-b"

	// testBase and testMaxBackoff are the backoff limits of a test loop.
	testBase       = time.Millisecond
	testMaxBackoff = 10 * time.Millisecond

	eventuallyTimeout = 5 * time.Second
	neverTimeout      = 200 * time.Millisecond
	pollInterval      = time.Millisecond
)

var errPass = errors.New("the pass failed")

// testLoop returns a loop with millisecond backoffs and a registry of its own, so that no two loops share gauges.
func testLoop(reconcile Reconcile) *Loop {
	return newLoop(testService, prometheus.NewRegistry(), reconcile, nil, testBase, testMaxBackoff, clock.RealClock{})
}

// start runs l until the test ends. Then it checks that Run returns with no error. Run gets a nil channel, which
// sends nothing, so only Add queues nodes.
func start(t *testing.T, l *Loop) {
	t.Helper()

	ctx := t.Context()
	done := make(chan error, 1)

	go func() { done <- l.Run(ctx, nil) }()

	t.Cleanup(func() {
		require.Eventually(t, func() bool { return len(done) > 0 }, eventuallyTimeout, pollInterval,
			"Run did not return after ctx ended")
		require.NoError(t, <-done)
	})
}

// isClosed returns a condition that is true after ch closes.
func isClosed(ch <-chan struct{}) func() bool {
	return func() bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
}

// result is what one pass of a script returns.
type result struct {
	requeueAfter time.Duration
	err          error
}

// script is the Reconcile of a test loop. Each pass of a node returns the next result of that node, or (0, nil)
// when no result is left. Each pass also records the failure count of the node at the start of the pass.
type script struct {
	loop    *Loop
	mu      sync.Mutex
	results map[string][]result
	counts  map[string][]int
}

func newScript(results map[string][]result) *script {
	return &script{results: results, counts: map[string][]int{}}
}

func (s *script) reconcile(_ context.Context, node string) (time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.counts[node] = append(s.counts[node], s.loop.queue.NumRequeues(node))

	if len(s.results[node]) == 0 {
		return 0, nil
	}

	next := s.results[node][0]
	s.results[node] = s.results[node][1:]

	return next.requeueAfter, next.err
}

// failureCounts returns the failure count of node at the start of each of its passes, so its length is the
// number of passes.
func (s *script) failureCounts(node string) []int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.counts[node])
}

func TestLoop_NodeAddedThreeTimesBeforeRun_RunsOnePass(t *testing.T) {
	t.Parallel()

	s := newScript(nil)
	s.loop = testLoop(s.reconcile)

	for range 3 {
		s.loop.Add(nodeA)
	}

	start(t, s.loop)

	require.Eventually(t, func() bool { return len(s.failureCounts(nodeA)) == 1 }, eventuallyTimeout, pollInterval)
	require.Never(t, func() bool { return len(s.failureCounts(nodeA)) > 1 }, neverTimeout, pollInterval)
}

func TestLoop_AddDuringPass_RunsExactlyOneMorePass(t *testing.T) {
	t.Parallel()

	started, release := make(chan struct{}), make(chan struct{})

	var passes, running atomic.Int32

	var overlapped atomic.Bool

	l := testLoop(func(ctx context.Context, _ string) (time.Duration, error) {
		if running.Add(1) > 1 {
			overlapped.Store(true)
		}

		defer running.Add(-1)

		if passes.Add(1) == 1 {
			close(started)

			select {
			case <-release:
			case <-ctx.Done():
			}
		}

		return 0, nil
	})
	l.Add(nodeA)
	start(t, l)

	require.Eventually(t, isClosed(started), eventuallyTimeout, pollInterval)
	l.Add(nodeA)
	l.Add(nodeA)
	close(release)

	require.Eventually(t, func() bool { return passes.Load() == 2 }, eventuallyTimeout, pollInterval)
	require.Never(t, func() bool { return passes.Load() > 2 }, neverTimeout, pollInterval)
	require.False(t, overlapped.Load(), "two passes of one node ran at the same time")
}

func TestLoop_PassFailsTwice_RetriesThenForgets(t *testing.T) {
	t.Parallel()

	s := newScript(map[string][]result{nodeA: {{err: errPass}, {err: errPass}}})
	s.loop = testLoop(s.reconcile)
	s.loop.Add(nodeA)
	start(t, s.loop)

	require.Eventually(t, func() bool { return len(s.failureCounts(nodeA)) == 3 }, eventuallyTimeout, pollInterval)
	require.Equal(t, []int{0, 1, 2}, s.failureCounts(nodeA), "each retry must back off longer")
	require.Eventually(t, func() bool { return s.loop.queue.NumRequeues(nodeA) == 0 }, eventuallyTimeout, pollInterval)
	require.Never(t, func() bool { return len(s.failureCounts(nodeA)) > 3 }, neverTimeout, pollInterval)
}

func TestLoop_RequeueAfter_RunsAgainWithoutBackoff(t *testing.T) {
	t.Parallel()

	// The first pass fails, so that a requeue that keeps the failure count shows in the next pass.
	s := newScript(map[string][]result{nodeA: {{err: errPass}, {requeueAfter: testBase}, {requeueAfter: testBase}}})
	s.loop = testLoop(s.reconcile)
	s.loop.Add(nodeA)
	start(t, s.loop)

	require.Eventually(t, func() bool { return len(s.failureCounts(nodeA)) == 4 }, eventuallyTimeout, pollInterval)
	require.Equal(t, []int{0, 1, 0, 0}, s.failureCounts(nodeA))
	require.Never(t, func() bool { return len(s.failureCounts(nodeA)) > 4 }, neverTimeout, pollInterval)
}

// requeueReport is the queue of a test loop. It reports each requeue that a pass asks for, after the queue has it.
type requeueReport struct {
	workqueue.TypedRateLimitingInterface[string]

	requeued chan time.Duration
}

func (q requeueReport) AddAfter(node string, delay time.Duration) {
	q.TypedRateLimitingInterface.AddAfter(node, delay)
	q.requeued <- delay
}

// A retry that waits keeps its time when a later pass of the node asks for a longer requeue. The node runs at the
// earliest time, which is safe, because each pass reads the current state. A fake clock times the delays, so no
// delay ends before the test moves the clock.
func TestLoop_RetryWaits_LaterRequeueDoesNotDelayIt(t *testing.T) {
	t.Parallel()

	// The first pass fails. The second pass asks for a requeue after a minute.
	s := newScript(map[string][]result{nodeA: {{err: errPass}, {requeueAfter: time.Minute}}})
	addDuringFirstPass := func(ctx context.Context, node string) (time.Duration, error) {
		if len(s.failureCounts(node)) == 0 {
			s.loop.Add(node) // the second pass then runs at once, while the retry of the first pass waits
		}

		return s.reconcile(ctx, node)
	}
	fake := testingclock.NewFakeClock(time.Now())
	s.loop = newLoop(testService, prometheus.NewRegistry(), addDuringFirstPass, nil, time.Second, time.Minute, fake)
	queue := requeueReport{TypedRateLimitingInterface: s.loop.queue, requeued: make(chan time.Duration, 1)}
	s.loop.queue = queue
	s.loop.Add(nodeA)
	start(t, s.loop)

	// The queue has the requeue of the second pass while the retry of the first pass waits.
	require.Eventually(t, func() bool { return len(queue.requeued) == 1 }, eventuallyTimeout, pollInterval)
	require.Equal(t, time.Minute, <-queue.requeued)

	// Move the clock a second at a time, but stay well below the requeue delay. The retry comes due on the way, also
	// when the queue arms its timer after a step, and the requeue of the second pass does not.
	begin := fake.Now()
	require.Eventually(t, func() bool {
		if len(s.failureCounts(nodeA)) == 3 {
			return true
		}

		if fake.Since(begin) < 30*time.Second {
			fake.Step(time.Second)
		}

		return false
	}, eventuallyTimeout, 10*time.Millisecond, "the retry waited for the later requeue")
}

func TestRun_ContextEnds_ReturnsAfterTheRunningPass(t *testing.T) {
	t.Parallel()

	started, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce) // frees the worker when the test fails before the release

	passes := make(chan string, 2)
	l := testLoop(func(_ context.Context, node string) (time.Duration, error) {
		passes <- node

		if node == nodeA {
			close(started)
			<-release // ignores ctx, so Run must wait for the pass
		}

		return 0, nil
	})
	l.Add(nodeA)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- l.Run(ctx, nil) }()

	require.Eventually(t, isClosed(started), eventuallyTimeout, pollInterval)
	l.Add(nodeB) // waits in the queue when ctx ends
	cancel()

	require.Never(t, func() bool { return len(done) > 0 }, neverTimeout, pollInterval, "Run returned during a pass")
	releaseOnce()
	require.Eventually(t, func() bool { return len(done) > 0 }, eventuallyTimeout, pollInterval)
	require.NoError(t, <-done)

	close(passes)

	var got []string
	for node := range passes {
		got = append(got, node)
	}

	require.Equal(t, []string{nodeA}, got, "a node in the queue got a pass after ctx ended")
}

func TestRun_WatchCloses_ReturnsErrorOnlyWithLiveContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		ended   bool
		wantErr string
	}{
		{name: "LiveContext", wantErr: fmt.Sprintf("%s: the node watch stopped", testService)},
		{name: "EndedContext", ended: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The select of Run takes a random ready case. Repeat, so that an ended ctx also meets the closed
			// channel first. No pass runs, so the loop of New, with its long backoff, serves.
			for range 64 {
				ctx, cancel := context.WithCancel(t.Context())
				if tt.ended {
					cancel()
				}

				nodes := make(chan string)
				close(nodes)

				l := New(testService, prometheus.NewRegistry(), func(context.Context, string) (time.Duration, error) {
					return 0, nil
				})
				err := l.Run(ctx, nodes)

				cancel()

				if tt.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.EqualError(t, err, tt.wantErr)
				}
			}
		})
	}
}

// When the watch stops while ctx is live, Run cancels the running pass and returns the error. A node in the queue
// then gets no pass, because no change reaches the consumer after that. The watch sends the first node, so the test
// also checks that Run queues each name that the watch sends.
func TestRun_WatchCloses_CancelsTheRunningPass(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	passes := make(chan string, 2)
	l := testLoop(func(ctx context.Context, node string) (time.Duration, error) {
		passes <- node

		if node == nodeA {
			close(started)
			<-ctx.Done() // waits until Run cancels the pass
		}

		return 0, nil
	})

	nodes := make(chan string)
	done := make(chan error, 1)

	go func() { done <- l.Run(t.Context(), nodes) }()

	nodes <- nodeA

	require.Eventually(t, isClosed(started), eventuallyTimeout, pollInterval)
	l.Add(nodeB) // waits in the queue when the watch stops
	close(nodes)

	require.Eventually(t, func() bool { return len(done) > 0 }, eventuallyTimeout, pollInterval,
		"Run did not cancel the running pass")
	require.EqualError(t, <-done, fmt.Sprintf("%s: the node watch stopped", testService))

	close(passes)

	var got []string
	for node := range passes {
		got = append(got, node)
	}

	require.Equal(t, []string{nodeA}, got, "a node in the queue got a pass after the watch stopped")
}

// The test does not run in parallel, because it replaces the default registry. Fault-quarantine passes a nil
// registerer, which means the default registry.
func TestMetrics_QueueLengthAndOldestWait_CountOnlyReadyNodes(t *testing.T) {
	reg := prometheus.NewRegistry()
	defaultRegisterer := prometheus.DefaultRegisterer
	prometheus.DefaultRegisterer = reg

	t.Cleanup(func() { prometheus.DefaultRegisterer = defaultRegisterer })

	fake := testingclock.NewFakeClock(time.Now())
	advance := fake.Step

	// A pass of node A fails, and a pass of node B asks for a requeue. Both then wait an hour, so neither is ready
	// again during the test.
	s := newScript(map[string][]result{nodeA: {{err: errPass}}, nodeB: {{requeueAfter: time.Hour}}})
	s.loop = newLoop(testService, nil, s.reconcile, nil, time.Hour, time.Hour, fake)

	require.Equal(t, wantGauges(0, 0), queueGauges(t, reg), "empty queue")

	s.loop.Add(nodeA)
	advance(3 * time.Second)
	s.loop.Add(nodeB)
	s.loop.Add(nodeA) // keeps its place and its wait
	advance(2 * time.Second)
	require.Equal(t, wantGauges(2, 5), queueGauges(t, reg), "two ready nodes")

	start(t, s.loop)

	// A worker takes the nodes in order, so both are out of the queue when the pass of node B starts.
	require.Eventually(t, func() bool { return len(s.failureCounts(nodeB)) == 1 }, eventuallyTimeout, pollInterval)
	require.Equal(t, wantGauges(0, 0), queueGauges(t, reg), "a node that waits for a retry or a requeue delay counts")
}

// queueGauges returns the value of each gauge series of reg, by its name and labels.
func queueGauges(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)

	values := map[string]float64{}

	for _, family := range families {
		for _, sample := range family.GetMetric() {
			series := family.GetName()
			for _, label := range sample.GetLabel() {
				series += fmt.Sprintf("{%s=%q}", label.GetName(), label.GetValue())
			}

			values[series] = sample.GetGauge().GetValue()
		}
	}

	return values
}

// wantGauges returns the two gauge series of a test loop with the queue length and the oldest wait.
func wantGauges(length, wait float64) map[string]float64 {
	return map[string]float64{
		`nvsentinel_node_queue_length{service="fault-quarantine"}`:              length,
		`nvsentinel_node_queue_oldest_wait_seconds{service="fault-quarantine"}`: wait,
	}
}

// A node of the second lane runs only when no node of the first lane waits. node-drainer puts a node whose drain runs
// in the second lane (ADR-067, "The queue"). Each lane keeps the order of arrival. The gauges count the nodes of both
// lanes, and the oldest wait can be in the second lane. A fake clock times the waits. The queue puts a node in its lane
// when Add queues it, so the nodes that Add queues before Run wait in their lanes.
func TestLoop_SecondLane_WaitsBehindTheFirstLane(t *testing.T) {
	t.Parallel()

	const (
		drain1 = "drain-1" // second lane
		drain2 = "drain-2" // second lane
		fresh  = "fresh"   // first lane, queued last
	)

	passes := make(chan string, 3)
	reg := prometheus.NewRegistry()
	fake := testingclock.NewFakeClock(time.Now())
	l := newLoop(testService, reg, func(_ context.Context, node string) (time.Duration, error) {
		passes <- node

		return 0, nil
	}, func(node string) bool { return node != drain1 && node != drain2 }, testBase, testMaxBackoff, fake)

	l.Add(drain1)
	fake.Step(3 * time.Second)
	l.Add(drain2)
	fake.Step(2 * time.Second)
	l.Add(fresh)
	fake.Step(time.Second)
	require.Equal(t, wantGauges(3, 6), queueGauges(t, reg), "the gauges count both lanes")

	start(t, l)
	require.Eventually(t, func() bool { return len(passes) == 3 }, eventuallyTimeout, pollInterval)
	require.Equal(t, []string{fresh, drain1, drain2}, []string{<-passes, <-passes, <-passes},
		"the first lane runs first, and each lane keeps its order")
}
