// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package informer

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sort"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
)

var customBackoff = wait.Backoff{
	Steps:    10,
	Duration: 10 * time.Millisecond,
	Factor:   1.5,
	Jitter:   0.1,
}

type FaultQuarantineClient struct {
	Clientset                kubernetes.Interface
	DynamicClient            dynamic.Interface
	DryRunMode               bool
	NodeInformer             *NodeInformer
	cordonedReasonLabelKey   string
	uncordonedReasonLabelKey string
	nodeLocks                sync.Map // map[string]*semaphore.Weighted, one permit per node
	nodePatcher              kubeclient.NodePatcher
	// restConfig is the configuration of the clients, after the rate limits and the audit wrapper.
	restConfig *rest.Config
}

// RESTConfig returns the Kubernetes client configuration of the module: its kubeconfig, rate limits and audit wrapper.
// The kubernetes datastore provider builds its NodeHealth client from it (ADR-067). Do not change the returned value.
func (c *FaultQuarantineClient) RESTConfig() *rest.Config {
	return c.restConfig
}

// NewFaultQuarantineClient constructs a FaultQuarantineClient using the
// configured client-go rate limits.
func NewFaultQuarantineClient(kubeconfig string, dryRun bool,
	resyncPeriod time.Duration, managedNodeLabelKey, managedNodeLabelValue string,
	rateLimits kubeclient.RateLimitConfig, retained nodecache.Keys) (*FaultQuarantineClient, error) {
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("error creating Kubernetes config: %w", err)
	}

	return newFaultQuarantineClient(
		config, dryRun, resyncPeriod, managedNodeLabelKey, managedNodeLabelValue, rateLimits, retained,
	)
}

func newFaultQuarantineClient(config *rest.Config, dryRun bool,
	resyncPeriod time.Duration, managedNodeLabelKey, managedNodeLabelValue string,
	rateLimits kubeclient.RateLimitConfig, retained nodecache.Keys) (*FaultQuarantineClient, error) {
	if err := rateLimits.Apply(config); err != nil {
		return nil, fmt.Errorf("invalid Kubernetes client rate limits: %w", err)
	}

	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return auditlogger.NewAuditingRoundTripper(rt)
	})

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("error creating clientset: %w", err)
	}

	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("error creating dynamic client: %w", err)
	}

	nodeInformer, err := NewNodeInformer(clientset, resyncPeriod, managedNodeLabelKey, managedNodeLabelValue, retained)
	if err != nil {
		return nil, fmt.Errorf("error creating node informer: %w", err)
	}

	client := &FaultQuarantineClient{
		Clientset:     clientset,
		DynamicClient: dynamicClient,
		DryRunMode:    dryRun,
		NodeInformer:  nodeInformer,
		restConfig:    config,
	}

	return client, nil
}

func (c *FaultQuarantineClient) CreateValidationRequestResource(ctx context.Context, gvr schema.GroupVersionResource,
	obj *unstructured.Unstructured) error {
	if c.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping ValidationRequest creation", "name", obj.GetName())
		return nil
	}

	_, err := c.DynamicClient.Resource(gvr).Create(ctx, obj, metav1.CreateOptions{})
	if err != nil && !errors.IsAlreadyExists(err) {
		return fmt.Errorf("failed to create ValidationRequest %s: %w", obj.GetName(), err)
	}

	return nil
}

func (c *FaultQuarantineClient) EnsureCircuitBreakerConfigMap(ctx context.Context,
	name, namespace string, initialStatus breaker.State) error {
	slog.InfoContext(ctx, "Ensuring circuit breaker config map",
		"name", name, "namespace", namespace, "initialStatus", initialStatus)

	cmClient := c.Clientset.CoreV1().ConfigMaps(namespace)

	_, err := cmClient.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		slog.InfoContext(ctx, "Circuit breaker config map already exists", "name", name, "namespace", namespace)
		return nil
	}

	if !errors.IsNotFound(err) {
		slog.ErrorContext(ctx, "Error getting circuit breaker config map", "name", name, "namespace", namespace, "error", err)
		return fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	cm := &v1.ConfigMap{
		Name: name, Namespace: namespace,
		Data: map[string]string{
			"status": string(initialStatus),
			"cursor": string(breaker.CursorModeResume),
		},
	}

	_, err = cmClient.Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		slog.ErrorContext(ctx, "Error creating circuit breaker config map",
			"name", name, "namespace", namespace, "error", err)

		return fmt.Errorf("failed to create config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

func (c *FaultQuarantineClient) GetTotalNodes(ctx context.Context) (int, error) {
	totalNodes, _, err := c.NodeInformer.GetNodeCounts()
	if err != nil {
		return 0, fmt.Errorf("failed to get node counts from informer: %w", err)
	}

	slog.DebugContext(ctx, "Got total nodes from NodeInformer cache", "totalNodes", totalNodes)

	return totalNodes, nil
}

// GetCordonedNodes returns how many nodes NVSentinel currently holds quarantined, read from
// the same informer index GetTotalNodes already consults. Nodes cordoned by anything else are
// not counted, so an unrelated drain or a GPU operator upgrade does not consume the budget.
func (c *FaultQuarantineClient) GetCordonedNodes(ctx context.Context) (int, error) {
	_, quarantinedNodes, err := c.NodeInformer.GetNodeCounts()
	if err != nil {
		return 0, fmt.Errorf("failed to get node counts from informer: %w", err)
	}

	slog.DebugContext(ctx, "Got cordoned nodes from NodeInformer cache", "cordonedNodes", len(quarantinedNodes))

	return len(quarantinedNodes), nil
}

// NodeExists reports whether the node is in the NodeInformer cache.
func (c *FaultQuarantineClient) NodeExists(ctx context.Context, name string) (bool, error) {
	_, err := c.NodeInformer.GetNode(name)
	if errors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to get node %s from informer: %w", name, err)
	}

	return true, nil
}

func (c *FaultQuarantineClient) SetLabelKeys(cordonedReasonKey, uncordonedReasonKey string) {
	c.cordonedReasonLabelKey = cordonedReasonKey
	c.uncordonedReasonLabelKey = uncordonedReasonKey
}

// ErrNodeReplaced is the error of UpdateNode for a Node that has another UID than the one of WithNodeUID: someone
// deleted the Node and created it again with the same name.
var ErrNodeReplaced = stderrors.New("the node was created again with the same name")

type nodeUIDKey struct{}

// WithNodeUID returns ctx for the updates of the Node with uid. UpdateNode then checks the UID of the Node that it
// changes on each attempt, also on a retry after a conflict, and returns ErrNodeReplaced for another UID.
func WithNodeUID(ctx context.Context, uid types.UID) context.Context {
	return context.WithValue(ctx, nodeUIDKey{}, uid)
}

// VersionEachPatch puts the resourceVersion in each Node patch of UpdateNode, also in a patch that changes only
// labels or annotations (kubeclient.NodePatcher.Versioned). Call it before the first update.
func (c *FaultQuarantineClient) VersionEachPatch() {
	c.nodePatcher.Versioned = true
}

func (c *FaultQuarantineClient) UpdateNode(ctx context.Context, nodeName string, updateFn func(*v1.Node) error) error {
	value, _ := c.nodeLocks.LoadOrStore(nodeName, semaphore.NewWeighted(1))
	lock := value.(*semaphore.Weighted)

	if err := lock.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("wait to update node %q: %w", nodeName, err)
	}
	defer lock.Release(1)

	cached, mutate := c.cachedNodeForPatch(nodeName), updateFn
	if uid, ok := ctx.Value(nodeUIDKey{}).(types.UID); ok {
		if cached != nil && cached.UID != uid {
			cached = nil // the cache can still hold an earlier Node, so the patcher reads the Node from the API server
		}

		mutate = func(node *v1.Node) error {
			if node.UID != uid {
				return fmt.Errorf("node %s has the UID %s, not %s: %w", nodeName, node.UID, uid, ErrNodeReplaced)
			}

			return updateFn(node)
		}
	}

	changed, err := c.nodePatcher.Patch(
		ctx,
		c.Clientset.CoreV1().Nodes(),
		nodeName,
		cached,
		mutate,
	)
	if err != nil {
		return err
	}

	if changed {
		slog.Debug("Patched node", "node", nodeName)
	}

	return nil
}

// GetNode returns the informer node for quarantine decisions. While the patcher cannot confirm
// that the cache has caught up, it reads the live node and strips its status as the informer does.
func (c *FaultQuarantineClient) GetNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	value, found := c.nodeLocks.Load(nodeName)
	if !found {
		// UpdateNode installs the lock before its first write to this node.
		return c.NodeInformer.GetNode(nodeName)
	}

	// Another caller with a newer cache snapshot could acknowledge the pending
	// version between this cache read and Current. Serialize both with UpdateNode.
	lock := value.(*semaphore.Weighted)
	if err := lock.Acquire(ctx, 1); err != nil {
		return nil, fmt.Errorf("wait to read node %q: %w", nodeName, err)
	}
	defer lock.Release(1)

	cached, err := c.NodeInformer.GetNode(nodeName)
	if err != nil {
		return nil, err
	}

	node, err := c.nodePatcher.Current(ctx, c.Clientset.CoreV1().Nodes(), nodeName, cached)
	if err != nil {
		return nil, err
	}

	if node != cached {
		node.Status = v1.NodeStatus{}
	}

	return node, nil
}

func (c *FaultQuarantineClient) cachedNodeForPatch(nodeName string) *v1.Node {
	if c.NodeInformer == nil || !c.NodeInformer.HasSynced() {
		return nil
	}

	node, err := c.NodeInformer.GetNode(nodeName)
	if err != nil {
		return nil
	}

	return node.DeepCopy()
}

func (c *FaultQuarantineClient) ReadCircuitBreakerState(
	ctx context.Context, name, namespace string,
) (breaker.State, error) {
	slog.InfoContext(ctx, "Reading circuit breaker state from config map",
		"name", name, "namespace", namespace)

	cm, err := c.Clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return "", nil
	}

	return breaker.State(cm.Data["status"]), nil
}

func (c *FaultQuarantineClient) WriteCircuitBreakerState(
	ctx context.Context, name, namespace string, state breaker.State,
) error {
	cmClient := c.Clientset.CoreV1().ConfigMaps(namespace)

	return retry.OnError(customBackoff, errors.IsConflict, func() error {
		cm, err := cmClient.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			slog.Error("Error getting circuit breaker config map", "name", name, "namespace", namespace, "error", err)
			return err
		}

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}

		cm.Data["status"] = string(state)

		_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		if err != nil {
			slog.Error("Error updating circuit breaker config map", "name", name, "namespace", namespace, "error", err)
		}

		return err
	})
}

// circuitBreakerTrippedByKey is the key of the circuit breaker ConfigMap that names the
// breaker and the bound of a trip, for example "lpu/maxNodes" (ADR-073).
const circuitBreakerTrippedByKey = "trippedBy"

// WriteCircuitBreakerTrip sets status to TRIPPED and records which breaker tripped, and
// which bound. It writes the two keys in one update of the ConfigMap, so a write that
// fails cannot leave a trip with no cause. An empty trippedBy removes the key.
func (c *FaultQuarantineClient) WriteCircuitBreakerTrip(
	ctx context.Context, name, namespace, trippedBy string,
) error {
	return c.updateCircuitBreakerConfigMap(ctx, name, namespace, func(data map[string]string) bool {
		data["status"] = string(breaker.StateTripped)

		if trippedBy == "" {
			delete(data, circuitBreakerTrippedByKey)
		} else {
			data[circuitBreakerTrippedByKey] = trippedBy
		}

		return true
	})
}

// ReadCircuitBreakerTrippedBy returns the trippedBy key. It returns an empty string when
// the ConfigMap does not have the key.
func (c *FaultQuarantineClient) ReadCircuitBreakerTrippedBy(
	ctx context.Context, name, namespace string,
) (string, error) {
	cm, err := c.Clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	return cm.Data[circuitBreakerTrippedByKey], nil
}

// ClearStaleCircuitBreakerTrippedBy removes the trippedBy key when status is not TRIPPED.
// It reads status and removes the key in one update of the ConfigMap, so it cannot remove
// the cause of a trip that a different pod records at the same time.
func (c *FaultQuarantineClient) ClearStaleCircuitBreakerTrippedBy(ctx context.Context, name, namespace string) error {
	return c.updateCircuitBreakerConfigMap(ctx, name, namespace, func(data map[string]string) bool {
		if data["status"] == string(breaker.StateTripped) {
			return false
		}

		delete(data, circuitBreakerTrippedByKey)

		return true
	})
}

// updateCircuitBreakerConfigMap applies change to the data of the circuit breaker
// ConfigMap, and it tries again on a conflict. change returns false when there is nothing
// to write. WriteCircuitBreakerState does not use it, so that the write of the state does
// not change.
func (c *FaultQuarantineClient) updateCircuitBreakerConfigMap(
	ctx context.Context, name, namespace string, change func(data map[string]string) bool,
) error {
	cmClient := c.Clientset.CoreV1().ConfigMaps(namespace)

	return retry.OnError(customBackoff, errors.IsConflict, func() error {
		cm, err := cmClient.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			slog.ErrorContext(ctx, "Error getting circuit breaker config map",
				"name", name, "namespace", namespace, "error", err)

			return err
		}

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}

		if !change(cm.Data) {
			return nil
		}

		_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		if err != nil {
			slog.ErrorContext(ctx, "Error updating circuit breaker config map",
				"name", name, "namespace", namespace, "error", err)
		}

		return err
	})
}

func (c *FaultQuarantineClient) ReadCursorMode(
	ctx context.Context, name, namespace string,
) (breaker.CursorMode, error) {
	cm, err := c.Clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return breaker.CursorModeResume, fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return breaker.CursorModeResume, nil
	}

	cursor := cm.Data["cursor"]
	if cursor == "" {
		return breaker.CursorModeResume, nil
	}

	return breaker.CursorMode(cursor), nil
}

func (c *FaultQuarantineClient) WriteCursorMode(
	ctx context.Context, name, namespace string, mode breaker.CursorMode,
) error {
	cmClient := c.Clientset.CoreV1().ConfigMaps(namespace)

	return retry.OnError(customBackoff, errors.IsConflict, func() error {
		cm, err := cmClient.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			slog.Error("Error getting circuit breaker config map", "name", name, "namespace", namespace, "error", err)
			return err
		}

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}

		cm.Data["cursor"] = string(mode)

		_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		if err != nil {
			slog.Error("Error updating circuit breaker config map cursor", "name", name, "namespace", namespace, "error", err)
		}

		return err
	})
}

func (c *FaultQuarantineClient) QuarantineNodeAndSetAnnotations(
	ctx context.Context,
	nodename string,
	taints []config.Taint,
	isCordon bool,
	annotations map[string]string,
	labels map[string]string,
) (bool, error) {
	alreadyQuarantined := false

	updateFn := func(node *v1.Node) error {
		var err error

		alreadyQuarantined, err = c.QuarantineNode(ctx, node, taints, isCordon, annotations, labels)

		return err
	}

	err := c.UpdateNode(ctx, nodename, updateFn)

	return alreadyQuarantined, err
}

// QuarantineNode applies the taints, the cordon, the annotations and the labels of a quarantine to node, which an
// UpdateNode mutator holds. It reports whether node already had a quarantine before the change.
func (c *FaultQuarantineClient) QuarantineNode(
	ctx context.Context,
	node *v1.Node,
	taints []config.Taint,
	isCordon bool,
	annotations map[string]string,
	labels map[string]string,
) (bool, error) {
	alreadyQuarantined := hasNonEmptyQuarantineHealthEvent(node)

	// A live quarantine is real, so a dry-run marker left on the node (for example
	// after a rollback to a version that does not know it) must not survive it.
	if !c.DryRunMode {
		delete(node.Annotations, common.QuarantineHealthEventDryRunAnnotationKey)
	}

	if len(taints) > 0 {
		if err := c.applyTaints(ctx, node, taints, node.Name); err != nil {
			return alreadyQuarantined, fmt.Errorf("failed to apply taints to node %s: %w", node.Name, err)
		}
	}

	if isCordon {
		c.handleCordon(ctx, node, node.Name)
	}

	if len(annotations) > 0 {
		if err := c.applyAnnotations(ctx, node, annotations, node.Name); err != nil {
			return alreadyQuarantined, err
		}
	}

	if len(labels) > 0 {
		labelsToApply, err := labelsWithSessionWinners(node, labels)
		if err != nil {
			return alreadyQuarantined, fmt.Errorf("failed to get merged applied labels on node %s: %w", node.Name, err)
		}

		c.applyLabels(ctx, node, labelsToApply, node.Name)
	}

	return alreadyQuarantined, nil
}

func labelsWithSessionWinners(node *v1.Node, labels map[string]string) (map[string]string, error) {
	labelsToApply := make(map[string]string, len(labels))
	maps.Copy(labelsToApply, labels)

	appliedLabelsJSON := node.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]
	if annotationutil.IsEmptyValue(appliedLabelsJSON) {
		return labelsToApply, nil
	}

	appliedLabels, err := parseAppliedLabelsAnnotation(appliedLabelsJSON)
	if err != nil {
		return nil, err
	}

	for _, label := range appliedLabels {
		labelsToApply[label.Key] = label.Value
	}

	return labelsToApply, nil
}

type taintIdentity struct {
	key    string
	effect string
}

func (c *FaultQuarantineClient) applyTaints(
	ctx context.Context, node *v1.Node, taints []config.Taint, nodename string,
) error {
	if c.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping taint application", "node", nodename)
		return nil
	}

	existingTaints := make(map[taintIdentity]int, len(node.Spec.Taints))

	uniqueTaints := node.Spec.Taints[:0]
	for _, taint := range node.Spec.Taints {
		identity := taintIdentity{key: taint.Key, effect: string(taint.Effect)}
		if _, exists := existingTaints[identity]; exists {
			continue
		}

		existingTaints[identity] = len(uniqueTaints)
		uniqueTaints = append(uniqueTaints, taint)
	}

	node.Spec.Taints = uniqueTaints

	for _, taintConfig := range taints {
		identity := taintIdentity{key: taintConfig.Key, effect: taintConfig.Effect}
		if index, exists := existingTaints[identity]; exists {
			if node.Spec.Taints[index].Value != taintConfig.Value {
				slog.InfoContext(ctx, "Updating node taint", "node", nodename, "taintConfig", taintConfig)
				node.Spec.Taints[index].Value = taintConfig.Value
			}

			continue
		}

		slog.InfoContext(ctx, "Tainting node", "node", nodename, "taintConfig", taintConfig)

		existingTaints[identity] = len(node.Spec.Taints)
		node.Spec.Taints = append(node.Spec.Taints, v1.Taint{
			Key:    taintConfig.Key,
			Value:  taintConfig.Value,
			Effect: v1.TaintEffect(taintConfig.Effect),
		})
	}

	return nil
}

func (c *FaultQuarantineClient) handleCordon(ctx context.Context, node *v1.Node, nodename string) {
	_, exist := node.Annotations[common.QuarantineHealthEventAnnotationKey]

	if node.Spec.Unschedulable {
		if exist {
			slog.InfoContext(ctx, "Node already cordoned by FQM; preserving cordon while applying updates", "node", nodename)
			return
		}

		slog.InfoContext(ctx, "Node is cordoned manually; applying FQM taints/annotations", "node", nodename)
	} else {
		if c.DryRunMode {
			slog.InfoContext(ctx, "Would cordon node (dry run)", "node", nodename)
			return
		}

		slog.InfoContext(ctx, "Cordoning node", "node", nodename)

		node.Spec.Unschedulable = true
	}
}

var annotationMergers = map[string]func(existingValue, incomingValue string) (string, error){
	common.QuarantineHealthEventAnnotationKey:              mergeQuarantineHealthEventAnnotation,
	common.QuarantineHealthEventAppliedTaintsAnnotationKey: mergeAppliedTaintsAnnotation,
	common.QuarantineHealthEventAppliedLabelsAnnotationKey: mergeAppliedLabelsAnnotation,
	common.QuarantineValidationHealthEventAnnotationKey:    mergeQuarantineValidationHealthEventAnnotation,
}

func (c *FaultQuarantineClient) applyAnnotations(
	ctx context.Context, node *v1.Node, annotations map[string]string, nodename string,
) error {
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}

	slog.InfoContext(ctx, "Setting annotations on node", "node", nodename, "annotations", annotations)

	for annotationKey, annotationValue := range annotations {
		if merge, ok := annotationMergers[annotationKey]; ok {
			mergedValue, err := merge(node.Annotations[annotationKey], annotationValue)
			if err != nil {
				return fmt.Errorf("failed to merge annotation %q on node %s: %w", annotationKey, nodename, err)
			}

			annotationValue = mergedValue
		}

		node.Annotations[annotationKey] = annotationValue
	}

	return nil
}

func hasNonEmptyQuarantineHealthEvent(node *v1.Node) bool {
	if node.Annotations == nil {
		return false
	}

	return !annotationutil.IsEmptyValue(node.Annotations[common.QuarantineHealthEventAnnotationKey])
}

func mergeQuarantineHealthEventAnnotation(existingValue, incomingValue string) (string, error) {
	return mergeAnnotation(
		existingValue,
		incomingValue,
		"quarantine health event",
		ParseHealthEventsAnnotation,
		mergeHealthEventsAnnotations,
	)
}

func mergeAppliedTaintsAnnotation(existingValue, incomingValue string) (string, error) {
	return mergeAnnotation(
		existingValue,
		incomingValue,
		"applied taints",
		parseAppliedTaintsAnnotation,
		mergeAppliedTaints,
	)
}

func mergeAppliedLabelsAnnotation(existingValue, incomingValue string) (string, error) {
	return mergeAnnotation(
		existingValue,
		incomingValue,
		"applied labels",
		parseAppliedLabelsAnnotation,
		mergeAppliedLabels,
	)
}

func mergeQuarantineValidationHealthEventAnnotation(existingValue, incomingValue string) (string, error) {
	return mergeAnnotation(
		existingValue,
		incomingValue,
		"quarantine validation health event",
		parseQuarantineValidationHealthEventAnnotation,
		mergeQuarantineValidationHealthEvents,
	)
}

func parseQuarantineValidationHealthEventAnnotation(value string) ([]common.HealthEventWithTests, error) {
	var events []common.HealthEventWithTests
	if err := json.Unmarshal([]byte(value), &events); err != nil {
		return nil, err
	}

	return events, nil
}

func mergeQuarantineValidationHealthEvents(existing,
	incoming []common.HealthEventWithTests) []common.HealthEventWithTests {
	return append(existing, incoming...)
}

func mergeAnnotation[T any](
	existingValue string,
	incomingValue string,
	annotationName string,
	parse func(string) (T, error),
	merge func(T, T) T,
) (string, error) {
	if annotationutil.IsEmptyValue(existingValue) {
		return incomingValue, nil
	}

	if annotationutil.IsEmptyValue(incomingValue) {
		return existingValue, nil
	}

	existing, err := parse(existingValue)
	if err != nil {
		return "", fmt.Errorf("failed to parse existing %s annotation: %w", annotationName, err)
	}

	incoming, err := parse(incomingValue)
	if err != nil {
		return "", fmt.Errorf("failed to parse incoming %s annotation: %w", annotationName, err)
	}

	annotationBytes, err := json.Marshal(merge(existing, incoming))
	if err != nil {
		return "", fmt.Errorf("failed to marshal merged %s annotation: %w", annotationName, err)
	}

	return string(annotationBytes), nil
}

func mergeHealthEventsAnnotations(
	existing *healthEventsAnnotation.HealthEventsAnnotationMap,
	incoming *healthEventsAnnotation.HealthEventsAnnotationMap,
) *healthEventsAnnotation.HealthEventsAnnotationMap {
	for _, event := range incoming.Events {
		existing.AddOrUpdateEvent(event)
	}

	return existing
}

func parseAppliedTaintsAnnotation(value string) ([]config.Taint, error) {
	var taints []config.Taint
	if err := json.Unmarshal([]byte(value), &taints); err != nil {
		return nil, err
	}

	return taints, nil
}

func mergeAppliedTaints(existingTaints, incomingTaints []config.Taint) []config.Taint {
	mergedByKey := make(map[taintIdentity]config.Taint, len(existingTaints)+len(incomingTaints))
	for _, taints := range [][]config.Taint{existingTaints, incomingTaints} {
		for _, taint := range taints {
			key := taintIdentity{key: taint.Key, effect: taint.Effect}
			if existing, ok := mergedByKey[key]; ok {
				taint.PreExisting = existing.PreExisting || taint.PreExisting
			}

			mergedByKey[key] = taint
		}
	}

	mergedTaints := make([]config.Taint, 0, len(mergedByKey))
	for _, taint := range mergedByKey {
		mergedTaints = append(mergedTaints, taint)
	}

	return mergedTaints
}

func parseAppliedLabelsAnnotation(value string) ([]config.AppliedLabel, error) {
	var labels []config.AppliedLabel
	if err := json.Unmarshal([]byte(value), &labels); err != nil {
		return nil, err
	}

	return labels, nil
}

func mergeAppliedLabels(existingLabels, incomingLabels []config.AppliedLabel) []config.AppliedLabel {
	mergedByKey := make(map[string]config.AppliedLabel, len(existingLabels)+len(incomingLabels))
	for _, label := range existingLabels {
		mergedByKey[label.Key] = label
	}

	for _, incoming := range incomingLabels {
		existing, ok := mergedByKey[incoming.Key]
		if ok && (existing.Priority > incoming.Priority ||
			(existing.Priority == incoming.Priority && existing.Order > incoming.Order)) {
			continue
		}

		mergedByKey[incoming.Key] = incoming
	}

	keys := make([]string, 0, len(mergedByKey))
	for key := range mergedByKey {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	mergedLabels := make([]config.AppliedLabel, 0, len(keys))
	for _, key := range keys {
		mergedLabels = append(mergedLabels, mergedByKey[key])
	}

	return mergedLabels
}

// ParseHealthEventsAnnotation parses the value of the quarantineHealthEvent annotation. It also accepts the old
// format, which holds one event object in place of an array.
func ParseHealthEventsAnnotation(value string) (*healthEventsAnnotation.HealthEventsAnnotationMap, error) {
	healthEventsMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	if err := json.Unmarshal([]byte(value), healthEventsMap); err == nil {
		return healthEventsMap, nil
	}

	var singleEvent protos.HealthEvent
	if err := json.Unmarshal([]byte(value), &singleEvent); err != nil {
		return nil, err
	}

	healthEventsMap.AddOrUpdateEvent(&singleEvent)

	return healthEventsMap, nil
}

func (c *FaultQuarantineClient) applyLabels(
	ctx context.Context, node *v1.Node, labels map[string]string, nodename string,
) {
	if c.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping label application", "node", nodename, "labels", labels)
		return
	}

	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	slog.InfoContext(ctx, "Adding labels on node", "node", nodename)

	maps.Copy(node.Labels, labels)
}

func (c *FaultQuarantineClient) UnQuarantineNodeAndRemoveAnnotations(
	ctx context.Context,
	nodename string,
	taints []config.Taint,
	shouldUncordon bool,
	annotationKeys []string,
	labelsToRemove []string,
	labels map[string]string,
	beforeCleanup ...func(*v1.Node) error,
) error {
	updateFn := func(node *v1.Node) error {
		for _, fn := range beforeCleanup {
			if fn != nil {
				if err := fn(node); err != nil {
					return err
				}
			}
		}

		if len(taints) > 0 {
			c.removeTaints(ctx, node, taints, nodename)
		}

		if shouldUncordon {
			c.handleUncordon(ctx, node, labels, nodename)
		}

		if len(annotationKeys) > 0 {
			// Dry-run quarantine writes annotations for observability, so cleanup must
			// remove them as well while the spec and label guards prevent real actions.
			for _, annotationKey := range annotationKeys {
				slog.InfoContext(ctx, "Removing annotation key from node", "key", annotationKey, "node", nodename)
				delete(node.Annotations, annotationKey)
			}
		}

		c.removeLabels(ctx, node, labelsToRemove, nodename)

		return nil
	}

	return c.UpdateNode(ctx, nodename, updateFn)
}

func (c *FaultQuarantineClient) removeLabels(
	ctx context.Context, node *v1.Node, labelKeys []string, nodename string,
) {
	if len(labelKeys) == 0 {
		return
	}

	if c.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping label removal", "node", nodename, "labels", labelKeys)
		return
	}

	for _, labelKey := range labelKeys {
		slog.InfoContext(ctx, "Removing label key from node", "key", labelKey, "node", nodename)
		delete(node.Labels, labelKey)
	}
}

func (c *FaultQuarantineClient) removeTaints(
	ctx context.Context, node *v1.Node, taints []config.Taint, nodename string,
) {
	if c.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping taint removal", "node", nodename)
		return
	}

	taintsAlreadyPresentOnNodeMap := map[config.Taint]bool{}
	for _, taint := range node.Spec.Taints {
		taintsAlreadyPresentOnNodeMap[config.Taint{Key: taint.Key, Value: taint.Value, Effect: string(taint.Effect)}] = true
	}

	taintsToActuallyRemove := []config.Taint{}

	for _, taintConfig := range taints {
		key := config.Taint{
			Key:    taintConfig.Key,
			Value:  taintConfig.Value,
			Effect: taintConfig.Effect,
		}

		found := taintsAlreadyPresentOnNodeMap[key]
		if !found {
			slog.InfoContext(ctx, "Node already does not have the taint", "node", nodename, "taint", taintConfig)
		} else {
			taintsToActuallyRemove = append(taintsToActuallyRemove, taintConfig)
		}
	}

	if len(taintsToActuallyRemove) == 0 {
		return
	}

	slog.InfoContext(ctx, "Untainting node", "node", nodename, "taints", taintsToActuallyRemove)

	c.removeNodeTaints(ctx, node, taintsToActuallyRemove)
}

func (c *FaultQuarantineClient) handleUncordon(
	ctx context.Context, node *v1.Node, labels map[string]string, nodename string,
) {
	if c.DryRunMode {
		slog.InfoContext(ctx, "Would uncordon node (dry run)", "node", nodename)
	} else {
		slog.InfoContext(ctx, "Uncordoning node", "node", nodename)

		node.Spec.Unschedulable = false
	}

	if len(labels) > 0 {
		c.applyLabels(ctx, node, labels, nodename)

		uncordonReason := node.Labels[c.cordonedReasonLabelKey]

		if uncordonReason != "" {
			if len(uncordonReason) > 55 {
				uncordonReason = uncordonReason[:55]
			}

			node.Labels[c.uncordonedReasonLabelKey] = uncordonReason + "-removed"
		}
	}
}

// ConditionalLabelRemoval removes Keys from a Node only while that Node still
// has GuardKey set to GuardValue. It is evaluated inside the update callback so
// the ownership check is re-run against the freshly fetched Node on every
// conflict retry, rather than being decided once from a possibly stale cache.
// This prevents a concurrent owner change from causing a retry to strip another
// controller's labels.
type ConditionalLabelRemoval struct {
	Keys       []string
	GuardKey   string
	GuardValue string
}

// HandleManualUncordonCleanup atomically removes FQ annotations/taints/labels and adds manual uncordon annotation
// This is used when a node is manually uncordoned while having FQ quarantine state
func (c *FaultQuarantineClient) HandleManualUncordonCleanup(
	ctx context.Context,
	nodename string,
	annotationsToRemove []string,
	annotationsToAdd map[string]string,
	labelsToRemove []string,
	conditionalLabels *ConditionalLabelRemoval,
) error {
	updateFn := func(node *v1.Node) error {
		if err := c.updateNodeAnnotationsForManualUncordon(node, annotationsToRemove, annotationsToAdd); err != nil {
			return err
		}

		c.removeLabels(ctx, node, labelsToRemove, nodename)

		// Re-check ownership against the live Node before removing the cordon
		// bookkeeping labels. Evaluated here (not by the caller) so it holds on
		// every conflict-retried invocation with a fresh Node.
		if conditionalLabels != nil && len(conditionalLabels.Keys) > 0 &&
			node.Labels[conditionalLabels.GuardKey] == conditionalLabels.GuardValue {
			c.removeLabels(ctx, node, conditionalLabels.Keys, nodename)
		}

		return nil
	}

	return c.UpdateNode(ctx, nodename, updateFn)
}

// HandleManualUntaintCleanup atomically removes FQ annotations/taints/labels and adds manual untaint annotation
// This is used when a node is manually untainted while having FQ quarantine state
func (c *FaultQuarantineClient) HandleManualUntaintCleanup(
	ctx context.Context,
	nodename string,
	annotationsToRemove []string,
	annotationsToAdd map[string]string,
	labelsToRemove []string,
) error {
	updateFn := func(node *v1.Node) error {
		if err := c.updateNodeAnnotationsForManualUncordon(node, annotationsToRemove, annotationsToAdd); err != nil {
			return err
		}

		c.removeLabels(ctx, node, labelsToRemove, nodename)

		return nil
	}

	return c.UpdateNode(ctx, nodename, updateFn)
}

func (c *FaultQuarantineClient) removeNodeTaints(ctx context.Context, node *v1.Node, taintsToRemove []config.Taint) {
	if c.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping node taint removal")
		return
	}

	taintsToRemoveMap := make(map[config.Taint]bool, len(taintsToRemove))
	for _, taint := range taintsToRemove {
		taintsToRemoveMap[taint] = true
	}

	newTaints := make([]v1.Taint, 0, len(node.Spec.Taints))

	for _, taint := range node.Spec.Taints {
		if !taintsToRemoveMap[config.Taint{Key: taint.Key, Value: taint.Value, Effect: string(taint.Effect)}] {
			newTaints = append(newTaints, taint)
		}
	}

	node.Spec.Taints = newTaints
}

func (c *FaultQuarantineClient) updateNodeAnnotationsForManualUncordon(
	node *v1.Node,
	annotationsToRemove []string,
	annotationsToAdd map[string]string,
) error {
	if !c.DryRunMode && slices.Contains(annotationsToRemove, common.QuarantineHealthEventAnnotationKey) {
		if err := cancelUnconfirmedHandoffs(node); err != nil {
			return err
		}
	}

	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}

	for _, key := range annotationsToRemove {
		delete(node.Annotations, key)
	}

	maps.Copy(node.Annotations, annotationsToAdd)

	return nil
}

// Only unconfirmed entries belong to the quarantine being cancelled.
// Confirmed requests and validation-session belong to lifecycle-manager.
func cancelUnconfirmedHandoffs(node *v1.Node) error {
	raw := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	if raw == "" || node.Annotations[annotationutil.HandoffKey] == "" {
		return nil
	}

	h, err := annotationutil.ReadHandoffs(node.Annotations[annotationutil.HandoffKey])
	if err != nil {
		return err
	}

	snapshot := annotationutil.Snapshot(raw)
	h.Entries = slices.DeleteFunc(h.Entries, func(e annotationutil.Handoff) bool {
		return e.NodeUID == node.UID && (e.State == annotationutil.Suspended ||
			e.State == annotationutil.Creating && e.Snapshot == snapshot)
	})

	return h.Store(node.Annotations)
}
