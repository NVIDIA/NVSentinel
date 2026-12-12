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

// Package nodeloop runs the reconcile loop of a NodeStore consumer (ADR-067). A queue holds each node name once,
// and one worker runs one pass for each node in the queue.
package nodeloop

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
)

// The backoff after a failed pass starts at baseDelay and doubles up to maxDelay, as in the cancel queue of
// fault-quarantine.
const (
	baseDelay = time.Second
	maxDelay  = time.Minute
)

// Reconcile runs one pass for a node. An error queues the node again with a backoff. A positive requeueAfter with
// no error queues the node again after that delay, with no backoff. A pass with no error resets the backoff of the
// node. A retry or a requeue that already waits keeps its earlier time, so the node runs at the earliest of them.
// That is safe, because each pass reads the current state.
type Reconcile func(ctx context.Context, node string) (requeueAfter time.Duration, err error)

// Loop is the queue and the worker of one consumer.
//
// Known limit: one worker runs all passes. A slow pass delays the passes of all other nodes. A cancel of
// fault-quarantine also waits behind the passes of other nodes. Database mode records each cancel on a worker of its
// own. If nvsentinel_node_queue_oldest_wait_seconds shows that nodes wait, add workers. Fault-quarantine then needs
// one lock around its circuit breaker check and its Node update.
type Loop struct {
	service   string
	reconcile Reconcile
	queue     workqueue.TypedRateLimitingInterface[string]
}

// New returns a loop and registers its two gauges on reg, with the label service. A nil reg means the default
// registry. The package registers nothing by itself, so only a process that calls New exports the gauges. A second
// call with the same service and registry panics.
func New(service string, reg prometheus.Registerer, reconcile Reconcile) *Loop {
	return newLoop(service, reg, reconcile, nil, baseDelay, maxDelay, clock.RealClock{})
}

// NewPriority returns a loop as New does, with two lanes and the backoff limits of the consumer. A node for which first
// returns false waits until no node for which first returns true waits. node-drainer puts a node whose drain runs in
// the second lane, as its priority queue does with a database (ADR-067, "The queue"). The queue calls first with its
// lock held, so first must be fast and must not call the loop.
func NewPriority(service string, reg prometheus.Registerer, reconcile Reconcile, first func(node string) bool,
	base, maxBackoff time.Duration) *Loop {
	return newLoop(service, reg, reconcile, first, base, maxBackoff, clock.RealClock{})
}

// newLoop is NewPriority with the clock as an argument, so that tests can set it. A nil first puts every node in the
// first lane. The clock times the delays of the queue and the wait gauge.
func newLoop(
	service string, reg prometheus.Registerer, reconcile Reconcile, first func(string) bool,
	base, maxBackoff time.Duration, clk clock.WithTicker,
) *Loop {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}

	// The queue has no name, so neither client-go nor controller-runtime exports metrics for it.
	ready := &readyQueue{first: first, now: clk.Now}
	queue := workqueue.NewTypedRateLimitingQueueWithConfig(
		workqueue.NewTypedItemExponentialFailureRateLimiter[string](base, maxBackoff),
		workqueue.TypedRateLimitingQueueConfig[string]{
			DelayingQueue: workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[string]{
				Queue: workqueue.NewTypedWithConfig(workqueue.TypedQueueConfig[string]{Queue: ready}),
				Clock: clk,
			}),
		},
	)

	// The gauges read the queue at each scrape, so a worker that hangs shows as a growing wait.
	factory := promauto.With(reg)
	labels := prometheus.Labels{"service": service}

	factory.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "nvsentinel_node_queue_length",
		Help: "Number of nodes that wait in the queue for a pass. " +
			"A node that waits for a retry or a requeue delay does not count.",
		ConstLabels: labels,
	}, func() float64 { return float64(ready.Len()) })
	factory.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "nvsentinel_node_queue_oldest_wait_seconds",
		Help: "Seconds that the node that waits longest in the queue has waited for its pass. " +
			"0 when no node waits.",
		ConstLabels: labels,
	}, ready.oldestWait)

	return &Loop{service: service, reconcile: reconcile, queue: queue}
}

// Add queues the node. The queue holds each node once. If Add queues a node during its pass, the node gets one more
// pass after that pass. A node that Add queues before Run waits until Run starts.
func (l *Loop) Add(node string) {
	l.queue.Add(node)
}

// Run adds each node name from nodes to the queue. It runs the passes until ctx ends. Then it stops the queue and
// returns after the running pass. If nodes closes while ctx is live, Run cancels the running pass and returns an
// error, because no change reaches the consumer after that. The nodes in the queue then get no pass. Call Run once.
func (l *Loop) Run(ctx context.Context, nodes <-chan string) error {
	var worker sync.WaitGroup
	defer worker.Wait()
	defer l.queue.ShutDown() // runs second, so that the worker leaves Get

	passCtx, cancel := context.WithCancel(ctx)
	defer cancel() // runs first, so that the running pass ends and the worker starts no other pass

	worker.Go(func() {
		for l.processNext(passCtx) {
		}
	})

	for {
		select {
		case <-ctx.Done():
			return nil
		case node, ok := <-nodes:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}

				return fmt.Errorf("%s: the node watch stopped", l.service)
			}

			l.queue.Add(node)
		}
	}
}

// processNext runs one pass for the next node in the queue. It returns false when the queue stops or ctx ends.
func (l *Loop) processNext(ctx context.Context) bool {
	node, shutdown := l.queue.Get()
	if shutdown {
		return false
	}

	defer l.queue.Done(node)

	// After a shutdown, Get returns the nodes that are still in the queue.
	if ctx.Err() != nil {
		l.queue.Forget(node)

		return false
	}

	requeueAfter, err := l.reconcile(ctx, node)

	switch {
	case err != nil:
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "Failed to reconcile the node, will retry", "service", l.service, "node", node,
				"attempt", l.queue.NumRequeues(node)+1, "error", err)
		}

		l.queue.AddRateLimited(node)
	case requeueAfter > 0:
		l.queue.Forget(node)
		l.queue.AddAfter(node, requeueAfter)
	default:
		l.queue.Forget(node)
	}

	return true
}

// readyQueue is the storage under the workqueue. It holds the nodes that wait for a pass in two lanes. Each lane keeps
// the order of arrival and the time at which each node became ready. A node of the second lane waits until the first
// lane is empty. The workqueue calls it with its own lock held, and mu protects it from the gauges.
type readyQueue struct {
	mu    sync.Mutex
	lanes [2][]readyNode    // lanes[i][0] waits longest in lane i
	first func(string) bool // nil puts every node in the first lane
	now   func() time.Time
}

type readyNode struct {
	name  string
	since time.Time
}

// Touch keeps the place and the wait of a node that Add queues again while the node waits.
func (q *readyQueue) Touch(string) {}

// Push adds a node that became ready: a new node, a node whose delay ended, or a node that Add queued during its pass.
func (q *readyQueue) Push(name string) {
	lane := 0
	if q.first != nil && !q.first(name) {
		lane = 1
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.lanes[lane] = append(q.lanes[lane], readyNode{name: name, since: q.now()})
}

// Pop removes and returns the node that waits longest in the first lane, or in the second lane when the first lane
// is empty.
func (q *readyQueue) Pop() string {
	q.mu.Lock()
	defer q.mu.Unlock()

	lane := &q.lanes[0]
	if len(*lane) == 0 {
		lane = &q.lanes[1]
	}

	name := (*lane)[0].name
	*lane = (*lane)[1:]

	return name
}

// Len returns the number of nodes that wait in both lanes.
func (q *readyQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return len(q.lanes[0]) + len(q.lanes[1])
}

// oldestWait returns the seconds that the node that waits longest in either lane has waited, or 0 when no node waits.
func (q *readyQueue) oldestWait() float64 {
	q.mu.Lock()
	defer q.mu.Unlock()

	var oldest *readyNode

	for _, lane := range q.lanes {
		if len(lane) > 0 && (oldest == nil || lane[0].since.Before(oldest.since)) {
			oldest = &lane[0]
		}
	}

	if oldest == nil {
		return 0
	}

	return q.now().Sub(oldest.since).Seconds()
}
