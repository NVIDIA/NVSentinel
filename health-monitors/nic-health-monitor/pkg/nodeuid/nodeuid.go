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

// Package nodeuid tracks the UID of the Kubernetes Node object the monitor
// runs on. The state checks compare it with the UID each outstanding fault
// was reported under: a Node deleted and re-registered while the host keeps
// running has a new UID and none of the conditions the old Node held.
//
// The UID is read with a metadata-only GET of the monitor's own Node, outside
// the polling loops. The lookup is retried until it succeeds and then
// repeated at a fixed interval, because a Node re-registered within the pod
// garbage collector's quarantine keeps its pods: the monitor can outlive the
// Node object it started on.
package nodeuid

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
)

const (
	// DefaultRefreshInterval is how often a known UID is read again.
	DefaultRefreshInterval = 5 * time.Minute

	// initialRetryDelay is the first retry delay while the UID is unknown.
	// It doubles up to the refresh interval.
	initialRetryDelay = 5 * time.Second

	// lookupTimeout bounds a single GET.
	lookupTimeout = 10 * time.Second
)

// Getter returns the UID of the named Node.
type Getter func(ctx context.Context, nodeName string) (string, error)

// NewInClusterGetter builds a Getter that reads the Node's metadata with the
// pod's service account. It needs get on nodes.
func NewInClusterGetter() (Getter, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("in-cluster config: %w", err)
	}

	client, err := metadata.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("metadata client: %w", err)
	}

	nodes := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "nodes"})

	return func(ctx context.Context, nodeName string) (string, error) {
		obj, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return "", err
		}

		return string(obj.GetUID()), nil
	}, nil
}

// Watcher keeps the current Node UID. It implements checks.NodeUIDSource.
type Watcher struct {
	nodeName   string
	get        Getter
	refresh    time.Duration
	retryDelay time.Duration

	mu  sync.RWMutex
	uid string
}

// NewWatcher returns a Watcher for nodeName. A non-positive refresh uses
// DefaultRefreshInterval.
func NewWatcher(nodeName string, get Getter, refresh time.Duration) *Watcher {
	if refresh <= 0 {
		refresh = DefaultRefreshInterval
	}

	return &Watcher{
		nodeName:   nodeName,
		get:        get,
		refresh:    refresh,
		retryDelay: min(initialRetryDelay, refresh),
	}
}

// NodeUID returns the last UID read, or "" if no lookup has succeeded yet.
func (w *Watcher) NodeUID() string {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.uid
}

// Run reads the UID until ctx is cancelled. While no lookup has succeeded it
// retries with a delay that doubles up to the refresh interval; after that it
// reads the UID once per refresh interval. A failed read keeps the last UID.
func (w *Watcher) Run(ctx context.Context) error {
	delay := w.retryDelay

	for {
		next := w.refresh

		if !w.lookup(ctx) && w.NodeUID() == "" {
			next = delay
			delay = min(2*delay, w.refresh)
		}

		timer := time.NewTimer(next)

		select {
		case <-ctx.Done():
			timer.Stop()

			return nil
		case <-timer.C:
		}
	}
}

// lookup performs one GET and reports whether it succeeded.
func (w *Watcher) lookup(ctx context.Context) bool {
	lookupCtx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()

	uid, err := w.get(lookupCtx, w.nodeName)
	if err == nil && uid == "" {
		err = fmt.Errorf("node %s has an empty UID", w.nodeName)
	}

	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("Could not read the Node UID; outstanding faults are not re-reported until it is known",
				"node", w.nodeName, "error", err)
		}

		return false
	}

	w.mu.Lock()
	previous := w.uid
	w.uid = uid
	w.mu.Unlock()

	switch {
	case previous == "":
		slog.Info("Node UID resolved", "node", w.nodeName, "uid", uid)
	case previous != uid:
		slog.Warn("Node UID changed: the Node object was recreated",
			"node", w.nodeName, "previous_uid", previous, "uid", uid)
	}

	return true
}
