// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package informer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
)

const (
	quarantineAnnotationIndexName = "quarantineAnnotation"

	// GPUNodeLabel is the default label key used to identify GPU nodes.
	GPUNodeLabel = "nvidia.com/gpu.present"

	// GPUNodeLabelValue is the default label value that marks a node as GPU-capable.
	GPUNodeLabelValue = "true"
)

// NodeInformer watches all nodes and provides counts.
type NodeInformer struct {
	clientset         kubernetes.Interface
	informer          cache.SharedIndexInformer
	lister            corelisters.NodeLister
	informerSynced    cache.InformerSynced
	gpuNodeLabelKey   string
	gpuNodeLabelValue string

	// gpuNodes counts cached nodes carrying gpuNodeLabelKey=gpuNodeLabelValue. It is kept
	// current by its own event handler so the circuit breaker reads its denominator in
	// O(1) instead of listing the node cache on every event.
	gpuNodes atomic.Int64

	// onQuarantinedNodeDeleted is called when a quarantined node with annotations is deleted
	onQuarantinedNodeDeleted func(nodeName string)

	// onLastGPUNodeDeleted is called when a delete leaves no GPU nodes
	onLastGPUNodeDeleted func()

	// onManualUncordon is called with the Node of the informer event when a node is manually uncordoned while having
	// FQ annotations
	onManualUncordon func(node *v1.Node) error

	// onManualUntaint is called with the Node of the informer event when a node is manually untainted while having FQ
	// annotations
	onManualUntaint func(node *v1.Node) error
}

// Lister returns the informer's node lister.
func (ni *NodeInformer) Lister() corelisters.NodeLister {
	return ni.lister
}

// GetInformer returns the underlying SharedIndexInformer.
func (ni *NodeInformer) GetInformer() cache.SharedIndexInformer {
	return ni.informer
}

// NewNodeInformer creates a new NodeInformer that watches all nodes.
// gpuNodeLabelKey and gpuNodeLabelValue identify which nodes are GPU nodes for the
// purpose of the circuit breaker denominator in GetNodeCounts(); they do not filter
// the informer itself, so FQ can still look up and recover any node regardless of
// whether its GPU label is currently present.
//
// retained names the label and annotation keys the cache keeps. Its zero value
// keeps every key, so a caller that has not derived a set holds whole objects
// rather than pruning one away.
func NewNodeInformer(clientset kubernetes.Interface,
	resyncPeriod time.Duration, gpuNodeLabelKey, gpuNodeLabelValue string,
	retained nodecache.Keys) (*NodeInformer, error) {
	ni := &NodeInformer{
		clientset:         clientset,
		gpuNodeLabelKey:   gpuNodeLabelKey,
		gpuNodeLabelValue: gpuNodeLabelValue,
	}

	informerFactory := informers.NewSharedInformerFactory(clientset, resyncPeriod)

	nodeInformerObj := informerFactory.Core().V1().Nodes()
	ni.informer = nodeInformerObj.Informer()
	ni.lister = nodeInformerObj.Lister()

	if err := ni.informer.SetTransform(retained.Transform()); err != nil {
		return nil, fmt.Errorf("failed to set node cache transform: %w", err)
	}

	err := ni.informer.AddIndexers(cache.Indexers{
		quarantineAnnotationIndexName: quarantineAnnotationIndexFunc,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to add quarantine annotation indexer: %w", err)
	}

	_, err = ni.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    ni.handleAddNode,
		UpdateFunc: ni.handleUpdateNodeWrapper,
		DeleteFunc: ni.handleDeleteNode,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to add event handler: %w", err)
	}

	gpuCounter, err := ni.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    ni.countAddedNode,
		UpdateFunc: ni.countUpdatedNode,
		DeleteFunc: ni.countDeletedNode,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to add GPU node counter: %w", err)
	}

	// The store syncs before handlers have processed the initial list, so the GPU count
	// is complete only once the counter's own registration has synced too.
	ni.informerSynced = func() bool {
		return ni.informer.HasSynced() && gpuCounter.HasSynced()
	}

	slog.Info("NodeInformer created, watching all nodes",
		"gpuNodeLabelKey", gpuNodeLabelKey, "gpuNodeLabelValue", gpuNodeLabelValue)

	return ni, nil
}

// Run starts the informer and waits for cache sync.
func (ni *NodeInformer) Run(stopCh <-chan struct{}) error {
	slog.Info("Starting NodeInformer")

	go ni.informer.Run(stopCh)

	slog.Info("Waiting for NodeInformer cache to sync...")

	if ok := cache.WaitForCacheSync(stopCh, ni.informerSynced); !ok {
		return fmt.Errorf("failed to wait for caches to sync")
	}

	slog.Info("NodeInformer cache synced")

	return nil
}

// HasSynced checks if the informer's cache has been synchronized.
func (ni *NodeInformer) HasSynced() bool {
	return ni.informerSynced()
}

// WaitForSync waits for the informer cache to sync with context cancellation support.
func (ni *NodeInformer) WaitForSync(ctx context.Context) bool {
	slog.InfoContext(ctx, "Waiting for NodeInformer cache to sync...")

	if ok := cache.WaitForCacheSync(ctx.Done(), ni.informerSynced); !ok {
		slog.WarnContext(ctx, "NodeInformer cache sync failed or context cancelled")
		return false
	}

	slog.InfoContext(ctx, "NodeInformer cache synced")

	return true
}

// quarantineAnnotationIndexFunc is the indexer function for quarantined nodes. A node
// counts only while it is actually cordoned: a real quarantine sets the cordon and the
// annotation together. Dry run writes the annotation without the cordon, and on a node
// someone else already cordoned only the marker tells the two apart.
func quarantineAnnotationIndexFunc(obj any) ([]string, error) {
	node, ok := obj.(*v1.Node)
	if !ok {
		return nil, fmt.Errorf("expected node object, got %T", obj)
	}

	_, cordonAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]
	_, dryRun := node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey]

	if cordonAnnotation && node.Spec.Unschedulable && !dryRun {
		return []string{"quarantined"}, nil
	}

	return []string{}, nil
}

// GetNodeCounts returns the count of GPU nodes and the set of quarantined nodes.
// Only nodes where gpuNodeLabelKey=gpuNodeLabelValue are counted in the total so that
// the circuit breaker denominator reflects the GPU population, not every node in the
// cluster. The informer itself watches all nodes so that FQ can still look up and
// recover a quarantined node even if its GPU label is temporarily absent.
//
// The circuit breaker calls this on every event, so neither value scans the cache: the
// GPU total comes from a counter its own event handler maintains, and the quarantined
// set from an index.
func (ni *NodeInformer) GetNodeCounts() (totalNodes int, quarantinedNodesMap map[string]bool, err error) {
	if !ni.HasSynced() {
		return 0, nil, fmt.Errorf("node informer cache not synced yet")
	}

	total := int(ni.gpuNodes.Load())

	quarantinedObjs, err := ni.informer.GetIndexer().ByIndex(quarantineAnnotationIndexName, "quarantined")
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get quarantined nodes from index: %w", err)
	}

	quarantinedMap := make(map[string]bool, len(quarantinedObjs))

	for _, obj := range quarantinedObjs {
		if node, ok := obj.(*v1.Node); ok {
			quarantinedMap[node.Name] = true
		}
	}

	return total, quarantinedMap, nil
}

// GetNode retrieves a node from the informer's cache.
func (ni *NodeInformer) GetNode(name string) (*v1.Node, error) {
	return ni.lister.Get(name)
}

// GetNodeDirect retrieves current node metadata and spec from the API server.
//
// Status is stripped, as it is on the cached view, so a rule sees the same
// shape either way. The label and annotation maps are not pruned here, so what
// this returns is a superset of what the cache holds. That is deliberate on the
// recovery path this serves, where the cache may be stale, and it cannot change
// a rule's answer: the retained set is derived from the rules, so the two views
// agree on every key a rule reads.
func (ni *NodeInformer) GetNodeDirect(ctx context.Context, name string) (*v1.Node, error) {
	node, err := ni.clientset.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	node = node.DeepCopy()
	node.Status = v1.NodeStatus{}

	return node, nil
}

// GetLiveNode returns the node from the informer's cache for a live health event.
//
// If the cache does not have the node, GetLiveNode asks the API server whether the node exists. A
// node that the API server does not have either is a permanent event error, as it is during
// recovery. If the API server has the node, the cache is behind, and the error stays a transient
// one so that the health event is tried again.
func (ni *NodeInformer) GetLiveNode(ctx context.Context, name string) (*v1.Node, error) {
	node, err := ni.lister.Get(name)
	if err == nil {
		return node, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, err
	}

	if _, directErr := ni.GetNodeDirect(ctx, name); apierrors.IsNotFound(directErr) {
		return nil, coldstart.PermanentError(err)
	}

	return nil, err
}

// GetRuleNode returns the node a Node rule is evaluated against.
//
// Live processing reads the informer cache, and a node that neither the cache nor
// the API server has is a permanent event error. Recovery bypasses the cache so
// rules see current node state, reading one API server snapshot per node, and a
// node deleted before replay is a permanent event error.
func (ni *NodeInformer) GetRuleNode(ctx context.Context, name string) (*v1.Node, error) {
	var (
		node *v1.Node
		err  error
	)

	isRecoveryRead := coldstart.IsRecoveryContext(ctx)
	if isRecoveryRead {
		node, err = coldstart.GetRecoveryNode(ctx, name, func() (*v1.Node, error) {
			return ni.GetNodeDirect(ctx, name)
		})
	} else {
		node, err = ni.GetLiveNode(ctx, name)
	}

	if err != nil {
		wrappedErr := fmt.Errorf("failed to get node %s: %w", name, err)
		if isRecoveryRead && apierrors.IsNotFound(err) {
			return nil, coldstart.PermanentError(wrappedErr)
		}

		return nil, wrappedErr
	}

	return node, nil
}

// ListNodes lists all nodes from the informer's cache.
func (ni *NodeInformer) ListNodes() ([]*v1.Node, error) {
	return ni.lister.List(labels.Everything())
}

// handleAddNode logs when a node is added and checks for stale state.
// This is important during informer restart/resync when we get ADD events
// for all existing nodes. If a node was manually uncordoned/untainted while
// FQ was down, we need to detect and handle it.
func (ni *NodeInformer) handleAddNode(obj any) {
	node, ok := obj.(*v1.Node)
	if !ok {
		slog.Error("Add event received unexpected type",
			"expected", "*v1.Node",
			"actualType", fmt.Sprintf("%T", obj))

		return
	}

	slog.Debug("Node added", "node", node.Name)

	// Check for stale state: node has FQ annotations but state doesn't match
	// This can happen if FQ crashed and node was manually uncordoned/untainted
	ni.checkStaleStateOnAdd(node)
}

// checkStaleStateOnAdd checks if a node added during initial sync has stale FQ state.
// This handles the case where FQ crashed, node was manually uncordoned/untainted,
// and FQ restarted (getting ADD events instead of UPDATE events).
func (ni *NodeInformer) checkStaleStateOnAdd(node *v1.Node) {
	// A dry-run quarantine is handed over whatever the node's cordon state: the handler
	// keeps it in dry run and discards it otherwise. Dry run is a startup flag, so every
	// switch reaches this through a restart.
	if _, dryRun := node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey]; dryRun {
		if err := ni.onManualUncordon(node); err != nil {
			slog.Error("Failed to handle dry-run quarantine on node add", "node", node.Name, "error", err)
		}

		return
	}

	// Check for stale uncordon state: node has FQ cordon annotation but is not cordoned
	if ni.checkStaleUncordonState(node) {
		return
	}

	// Check for stale untaint state: node has FQ taint annotation but expected taints are missing
	ni.checkStaleUntaintState(node)
}

// ManualChange is how a node differs from the quarantine recorded in its annotations.
type ManualChange struct {
	// DryRun is set when the quarantine has the dry-run marker. Nothing was applied to the node.
	DryRun bool
	// Uncordoned is set when the node has the cordon annotation but isn't cordoned.
	Uncordoned bool
	// Untainted is set when a taint from the taints annotation is missing on the node.
	Untainted bool
}

// DetectManualChange runs the stale-state checks of a node add on the given node.
func (ni *NodeInformer) DetectManualChange(node *v1.Node) ManualChange {
	_, dryRun := node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey]

	return ManualChange{
		DryRun:     dryRun,
		Uncordoned: hasStaleUncordonState(node),
		Untainted:  ni.hasStaleUntaintState(node),
	}
}

// hasStaleUncordonState reports whether the node has the FQ cordon annotation but is not cordoned.
func hasStaleUncordonState(node *v1.Node) bool {
	_, hasCordonAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]

	return hasCordonAnnotation && !node.Spec.Unschedulable
}

// checkStaleUncordonState checks if node has stale uncordon state and handles it.
// Returns true if stale uncordon was detected (and handled), false otherwise.
func (ni *NodeInformer) checkStaleUncordonState(node *v1.Node) bool {
	if !hasStaleUncordonState(node) {
		return false
	}

	slog.Info("Detected stale uncordon state on node add (node has FQ annotation but is not cordoned)",
		"node", node.Name)

	if err := ni.onManualUncordon(node); err != nil {
		slog.Error("Failed to handle stale uncordon state on node add", "node", node.Name, "error", err)
	} else {
		slog.Debug("Successfully handled stale uncordon state on node add", "node", node.Name)
	}

	return true
}

// hasStaleUntaintState reports whether the node has the FQ taint annotation but one of the
// taints it lists is missing.
func (ni *NodeInformer) hasStaleUntaintState(node *v1.Node) bool {
	taintsAnnotation, hasTaintsAnnotation := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]
	if !hasTaintsAnnotation || taintsAnnotation == "" {
		return false
	}

	// Parse expected taints from annotation
	var expectedTaints []config.Taint
	if err := json.Unmarshal([]byte(taintsAnnotation), &expectedTaints); err != nil {
		slog.Debug("Failed to unmarshal taints annotation during stale state check on add",
			"node", node.Name, "error", err)

		return false
	}

	// Check if any expected taints are missing from the node
	return ni.hasMissingTaints(node, expectedTaints)
}

// checkStaleUntaintState checks if node has stale untaint state and handles it.
func (ni *NodeInformer) checkStaleUntaintState(node *v1.Node) {
	if !ni.hasStaleUntaintState(node) {
		return
	}

	slog.Info("Detected stale untaint state on node add (node has FQ taint annotation but taints are missing)",
		"node", node.Name)

	if err := ni.onManualUntaint(node); err != nil {
		slog.Error("Failed to handle stale untaint state on node add", "node", node.Name, "error", err)
	} else {
		slog.Debug("Successfully handled stale untaint state on node add", "node", node.Name)
	}
}

// hasMissingTaints checks if any expected taints are missing from the node.
func (ni *NodeInformer) hasMissingTaints(node *v1.Node, expectedTaints []config.Taint) bool {
	for _, expectedTaint := range expectedTaints {
		if !hasTaint(node, expectedTaint) {
			slog.Debug("FQ taint is missing from node (stale state detected on add)",
				"node", node.Name,
				"missingTaint", fmt.Sprintf("%s=%s:%s", expectedTaint.Key, expectedTaint.Value, expectedTaint.Effect))

			return true
		}
	}

	return false
}

// handleUpdateNodeWrapper is a wrapper for handleUpdateNode that converts interface{} to *v1.Node.
func (ni *NodeInformer) handleUpdateNodeWrapper(oldObj, newObj any) {
	oldNode, okOld := oldObj.(*v1.Node)
	newNode, okNew := newObj.(*v1.Node)

	if !okOld || !okNew {
		slog.Error("Update event: expected Node objects",
			"oldType", fmt.Sprintf("%T", oldObj), "newType", fmt.Sprintf("%T", newObj))

		return
	}

	ni.handleUpdateNode(oldNode, newNode)
}

// detectAndHandleManualUncordon checks if a node was manually uncordoned and handles it
func (ni *NodeInformer) detectAndHandleManualUncordon(oldNode, newNode *v1.Node) bool {
	// Check if node transitioned from unschedulable to schedulable
	if !oldNode.Spec.Unschedulable || newNode.Spec.Unschedulable {
		return false
	}

	slog.Debug("Node transitioned from cordoned to uncordoned", "node", newNode.Name)

	// Check if node has FQ quarantine annotations
	_, hasCordonAnnotation := newNode.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]
	if !hasCordonAnnotation {
		slog.Debug("Node was uncordoned but has no FQ quarantine annotation", "node", newNode.Name)

		return false
	}

	slog.Info("Detected manual uncordon of FQ-quarantined node", "node", newNode.Name)

	if ni.onManualUncordon != nil {
		slog.Debug("Invoking manual uncordon callback", "node", newNode.Name)

		if err := ni.onManualUncordon(newNode); err != nil {
			slog.Error("Manual uncordon callback failed", "node", newNode.Name, "error", err)
		} else {
			slog.Debug("Manual uncordon callback completed successfully", "node", newNode.Name)
		}
	} else {
		slog.Warn("Manual uncordon callback is NOT REGISTERED - manual uncordon will NOT be handled!", "node", newNode.Name)
	}

	return true
}

// detectAndHandleManualUntaint checks if a node was manually untainted and handles it
func (ni *NodeInformer) detectAndHandleManualUntaint(oldNode, newNode *v1.Node) bool {
	// Check if node has FQ taint annotation
	taintsAnnotation, hasTaintsAnnotation := newNode.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]
	if !hasTaintsAnnotation || taintsAnnotation == "" {
		return false
	}

	slog.Debug("Node has FQ taints annotation", "node", newNode.Name)

	// Parse expected taints from annotation
	var expectedTaints []config.Taint
	if err := json.Unmarshal([]byte(taintsAnnotation), &expectedTaints); err != nil {
		slog.Error("Failed to unmarshal taints annotation during manual untaint detection",
			"node", newNode.Name, "error", err)

		return false
	}

	// Check if any expected FQ taint was REMOVED in this update
	// Must have been present in oldNode and now missing in newNode
	taintWasRemoved := false

	for _, expectedTaint := range expectedTaints {
		wasPresentBefore := hasTaint(oldNode, expectedTaint)
		isPresentNow := hasTaint(newNode, expectedTaint)

		if wasPresentBefore && !isPresentNow {
			taintWasRemoved = true

			slog.Debug("FQ taint was removed from node",
				"node", newNode.Name,
				"removedTaint", fmt.Sprintf("%s=%s:%s", expectedTaint.Key, expectedTaint.Value, expectedTaint.Effect))

			break
		}
	}

	// If no taint was actually removed in this update, don't trigger
	if !taintWasRemoved {
		return false
	}

	slog.Info("Detected manual untaint of FQ-quarantined node", "node", newNode.Name)

	if err := ni.onManualUntaint(newNode); err != nil {
		slog.Error("Manual untaint callback failed", "node", newNode.Name, "error", err)
	}

	return true
}

// handleUpdateNode detects and handles manual uncordon and manual untaint of quarantined nodes.
func (ni *NodeInformer) handleUpdateNode(oldNode, newNode *v1.Node) {
	// Check manual uncordon first - if it triggers, it does full cleanup including taints
	ni.detectAndHandleManualUncordon(oldNode, newNode)
	ni.detectAndHandleManualUntaint(oldNode, newNode)
}

// SetOnQuarantinedNodeDeletedCallback sets the callback function for when a quarantined node is deleted
func (ni *NodeInformer) SetOnQuarantinedNodeDeletedCallback(callback func(nodeName string)) {
	ni.onQuarantinedNodeDeleted = callback
}

// SetOnLastGPUNodeDeletedCallback sets the callback function for when a delete leaves no GPU
// nodes. It runs in the handler that keeps the GPU node count, so it sees deletes and adds in
// the order they happened.
func (ni *NodeInformer) SetOnLastGPUNodeDeletedCallback(callback func()) {
	ni.onLastGPUNodeDeleted = callback
}

// SetOnManualUncordonCallback sets the callback function for when a node is manually uncordoned
func (ni *NodeInformer) SetOnManualUncordonCallback(callback func(node *v1.Node) error) {
	ni.onManualUncordon = callback
}

// SetOnManualUntaintCallback sets the callback function for when a node is manually untainted
func (ni *NodeInformer) SetOnManualUntaintCallback(callback func(node *v1.Node) error) {
	ni.onManualUntaint = callback
}

// handleDeleteNode handles node deletion events.
func (ni *NodeInformer) handleDeleteNode(obj any) {
	node, ok := obj.(*v1.Node)
	if !ok {
		tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			slog.Error("Delete event received unexpected type",
				"expected", "*v1.Node or DeletedFinalStateUnknown",
				"actualType", fmt.Sprintf("%T", obj))

			return
		}

		node, ok = tombstone.Obj.(*v1.Node)
		if !ok {
			slog.Error("Delete event tombstone contained unexpected type",
				"expected", "*v1.Node",
				"actualType", fmt.Sprintf("%T", tombstone.Obj))

			return
		}
	}

	slog.Info("Node deleted", "node", node.Name)

	_, hadQuarantineAnnotation := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]

	// If the node was quarantined and had the annotation, call the callback so that
	// currentQuarantinedNodes metric is decremented
	if hadQuarantineAnnotation && ni.onQuarantinedNodeDeleted != nil {
		ni.onQuarantinedNodeDeleted(node.Name)
	}
}

// isGPUNode reports whether a node counts toward the circuit breaker's denominator. The
// label must be present, as the label selector this replaces required: an empty
// configured value must not match nodes that lack the label.
func (ni *NodeInformer) isGPUNode(node *v1.Node) bool {
	value, ok := node.Labels[ni.gpuNodeLabelKey]

	return ok && value == ni.gpuNodeLabelValue
}

// countAddedNode counts a node entering the cache, including every node of the initial list.
func (ni *NodeInformer) countAddedNode(obj any) {
	if node, ok := obj.(*v1.Node); ok && ni.isGPUNode(node) {
		ni.gpuNodes.Add(1)
	}
}

// countUpdatedNode adjusts the count when a node gains or loses the GPU label.
func (ni *NodeInformer) countUpdatedNode(oldObj, newObj any) {
	oldNode, okOld := oldObj.(*v1.Node)
	newNode, okNew := newObj.(*v1.Node)

	if !okOld || !okNew {
		return
	}

	wasGPU, isGPU := ni.isGPUNode(oldNode), ni.isGPUNode(newNode)

	switch {
	case !wasGPU && isGPU:
		ni.gpuNodes.Add(1)
	case wasGPU && !isGPU:
		ni.gpuNodes.Add(-1)
	}
}

// countDeletedNode uncounts a node leaving the cache. A tombstone carries the node's last
// known state, which is the state that was counted.
func (ni *NodeInformer) countDeletedNode(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}

	node, ok := obj.(*v1.Node)
	if !ok || !ni.isGPUNode(node) {
		return
	}

	if ni.gpuNodes.Add(-1) == 0 && ni.onLastGPUNodeDeleted != nil {
		ni.onLastGPUNodeDeleted()
	}
}

// hasTaint checks if a node has a specific taint
func hasTaint(node *v1.Node, expectedTaint config.Taint) bool {
	for _, taint := range node.Spec.Taints {
		if taint.Key == expectedTaint.Key &&
			string(taint.Effect) == expectedTaint.Effect {
			return true
		}
	}

	return false
}
