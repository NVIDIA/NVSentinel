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

// Package fleetlimit bounds the number of nodes on which an escalation ladder runs past its first tier (ADR-083).
//
// The fault-quarantine circuit breaker counts only the nodes that it cordons, and a ladder moves to its next tier on a
// node that is already cordoned. So the limiter counts, across the cluster, the nodes with a fault past its first tier.
package fleetlimit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
)

// reservationTTL bounds how long a node that the limiter admitted counts before the cache shows its state. The state
// is written right after the admission. A reservation outlives it only when the write or the CR creation failed.
const reservationTTL = 2 * time.Minute

// ErrNotSynced means that the limiter has not read the nodes yet, so it cannot count them.
var ErrNotSynced = errors.New("the fleet limit has not read the nodes yet")

// Counts reports whether a node with the state counts against the limit.
type Counts func(state *annotation.RemediationStateAnnotation) bool

// Limiter admits a node to a tier past the first while fewer than its limit of nodes have one.
type Limiter struct {
	client metadata.Interface
	limit  int
	counts Counts
	now    func() time.Time

	mu sync.Mutex
	// counted holds the nodes that count, as the cache shows them.
	counted map[string]bool
	// reserved holds, with the time of the admission, the nodes that the limiter admitted and the cache does not
	// show as counted yet.
	reserved map[string]time.Time
	synced   func() bool
}

// New returns a limiter of limit nodes. counts reports whether the state of a node counts.
func New(client metadata.Interface, limit int, counts Counts) *Limiter {
	return &Limiter{
		client:   client,
		limit:    limit,
		counts:   counts,
		now:      time.Now,
		counted:  map[string]bool{},
		reserved: map[string]time.Time{},
		synced:   func() bool { return false },
	}
}

// Admit reports whether the node can run a tier past the first. A node that already counts is admitted. Another node
// is admitted while fewer than the limit of nodes count, and it then counts until the cache shows its state.
func (l *Limiter) Admit(nodeName string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.synced() {
		return false, ErrNotSynced
	}

	now := l.now()
	for name, at := range l.reserved {
		if now.Sub(at) > reservationTTL {
			delete(l.reserved, name)
		}
	}

	if l.counted[nodeName] {
		return true, nil
	}

	if _, ok := l.reserved[nodeName]; ok {
		return true, nil
	}

	if len(l.counted)+len(l.reserved) >= l.limit {
		return false, nil
	}

	l.reserved[nodeName] = now

	return true, nil
}

// HasSynced reports whether the limiter has read the nodes.
func (l *Limiter) HasSynced() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.synced()
}

// Run watches the nodes until ctx ends. Only a node with the NVSentinel state label can have a fault on a ladder, so
// the informer lists only those nodes, and it keeps only their name and remediation state.
func (l *Limiter) Run(ctx context.Context) error {
	requirement, err := labels.NewRequirement(statemanager.NVSentinelStateLabelKey, selection.Exists, nil)
	if err != nil {
		return fmt.Errorf("build the node selector of the fleet limit: %w", err)
	}

	selector := labels.NewSelector().Add(*requirement).String()

	factory := metadatainformer.NewFilteredSharedInformerFactory(l.client, 0, metav1.NamespaceAll,
		func(options *metav1.ListOptions) {
			options.LabelSelector = selector
		})
	informer := factory.ForResource(corev1.SchemeGroupVersion.WithResource("nodes")).Informer()

	if err := informer.SetTransform(stateTransform); err != nil {
		return fmt.Errorf("set the node transform of the fleet limit: %w", err)
	}

	registration, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    l.update,
		UpdateFunc: func(_, obj any) { l.update(obj) },
		DeleteFunc: l.remove,
	})
	if err != nil {
		return fmt.Errorf("add the node handler of the fleet limit: %w", err)
	}

	l.mu.Lock()
	l.synced = registration.HasSynced
	l.mu.Unlock()

	factory.Start(ctx.Done())
	<-ctx.Done()
	factory.Shutdown()

	return nil
}

// stateTransform keeps only the name, the resource version and the remediation state annotation of a node. A delete
// tombstone is not node metadata, so it passes through unchanged.
func stateTransform(obj any) (any, error) {
	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok {
		return obj, nil
	}

	kept := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            node.Name,
		ResourceVersion: node.ResourceVersion,
	}}

	if value, ok := node.Annotations[annotation.AnnotationKey]; ok {
		kept.Annotations = map[string]string{annotation.AnnotationKey: value}
	}

	return kept, nil
}

func (l *Limiter) update(obj any) {
	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok || node.Name == "" {
		return
	}

	counts := l.nodeCounts(node)

	l.mu.Lock()
	defer l.mu.Unlock()

	if counts {
		l.counted[node.Name] = true
		delete(l.reserved, node.Name)

		return
	}

	delete(l.counted, node.Name)
}

func (l *Limiter) remove(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}

	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok || node.Name == "" {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	delete(l.counted, node.Name)
	delete(l.reserved, node.Name)
}

// nodeCounts reports whether the remediation state of the node counts. A state that cannot be read counts, so that
// the limit does not grow on a state it cannot see.
func (l *Limiter) nodeCounts(node *metav1.PartialObjectMetadata) bool {
	value, ok := node.Annotations[annotation.AnnotationKey]
	if !ok {
		return false
	}

	var state annotation.RemediationStateAnnotation
	if err := json.Unmarshal([]byte(value), &state); err != nil {
		slog.Warn("Counting a node whose remediation state cannot be read against the fleet limit",
			"node", node.Name, "error", err)

		return true
	}

	return l.counts(&state)
}
