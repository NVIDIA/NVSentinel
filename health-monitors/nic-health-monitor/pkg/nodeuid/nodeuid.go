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
// The UID comes from a metadata-only watch of the monitor's own Node, so a
// recreated Node is seen as soon as the API server announces it. A fault
// reported after the new Node registered but before its UID reaches the
// monitor is recorded under the old UID and would be reported a second time;
// the watch keeps that window to the watch latency. A periodic read would
// leave it open for the whole read interval, and the monitor can outlive the
// Node object it started on, because a Node re-registered within the pod
// garbage collector's quarantine keeps its pods.
package nodeuid

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

// nodesResource is the core v1 Node resource.
var nodesResource = schema.GroupVersionResource{Version: "v1", Resource: "nodes"}

// NewInClusterClient builds the metadata client the Watcher reads the Node
// with, using the pod's service account. The watch needs list and watch on
// nodes.
func NewInClusterClient() (metadata.Interface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("in-cluster config: %w", err)
	}

	client, err := metadata.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("metadata client: %w", err)
	}

	return client, nil
}

// Watcher keeps the current Node UID. It implements checks.NodeUIDSource.
type Watcher struct {
	nodeName string
	client   metadata.Interface

	mu  sync.RWMutex
	uid string
}

// NewWatcher returns a Watcher for nodeName.
func NewWatcher(nodeName string, client metadata.Interface) *Watcher {
	return &Watcher{nodeName: nodeName, client: client}
}

// NodeUID returns the UID of the Node object last seen, or "" if none has
// been seen yet.
func (w *Watcher) NodeUID() string {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.uid
}

// Run watches the Node until ctx is cancelled. The informer lists and
// watches only this Node and retries on its own after a failure. Until the
// first list succeeds the UID stays unknown. A deleted Node keeps its UID
// until the new one registers: the faults it held are gone with it, and the
// new Node's UID is what makes them due again.
func (w *Watcher) Run(ctx context.Context) error {
	factory := metadatainformer.NewFilteredSharedInformerFactory(w.client, 0, metav1.NamespaceAll,
		func(options *metav1.ListOptions) {
			options.FieldSelector = fields.OneTermEqualSelector("metadata.name", w.nodeName).String()
		})
	informer := factory.ForResource(nodesResource).Informer()

	if err := informer.SetTransform(nodeUIDTransform); err != nil {
		return fmt.Errorf("set node UID transform: %w", err)
	}

	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.observe,
		UpdateFunc: func(_, obj any) { w.observe(obj) },
		DeleteFunc: w.observeDelete,
	}); err != nil {
		return fmt.Errorf("add node UID handler: %w", err)
	}

	factory.Start(ctx.Done())
	<-ctx.Done()
	factory.Shutdown()

	return nil
}

// nodeUIDTransform keeps only the name, UID and resource version of the Node
// in the cache: the labels, annotations and managed fields are most of its
// metadata, and the watcher reads none of them. A delete tombstone passes
// through unchanged.
func nodeUIDTransform(obj any) (any, error) {
	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok {
		return obj, nil
	}

	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            node.Name,
		UID:             node.UID,
		ResourceVersion: node.ResourceVersion,
	}}, nil
}

// observe records the UID of an added or updated Node.
func (w *Watcher) observe(obj any) {
	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok || node.Name != w.nodeName || node.UID == "" {
		return
	}

	uid := string(node.UID)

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
}

// observeDelete logs a deleted Node and keeps its UID.
func (w *Watcher) observeDelete(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}

	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok || node.Name != w.nodeName {
		return
	}

	slog.Warn("Node object deleted; keeping its UID until a new Node object registers",
		"node", w.nodeName, "uid", node.UID)
}
