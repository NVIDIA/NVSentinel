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

package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"time"

	"cel.dev/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/config"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/metrics"
)

const (
	newNodeValidationReason = "ValidationRequestCreated"

	// newNodeBatchRetryDelay is the time after a failed flush before the controller flushes that batch again. It
	// applies only if groupByLabel is set.
	newNodeBatchRetryDelay = 5 * time.Second
	// newNodeBatchMinRequeue is the shortest requeue for a pending batch if groupByLabel is set.
	newNodeBatchMinRequeue = 100 * time.Millisecond
)

type NodeValidationReconciler struct {
	client.Client
	APIReader        client.Reader
	Scheme           *runtime.Scheme
	Config           *config.Config
	CriteriaPrograms map[string]cel.Program
	// ResourceSliceWatch is derived from the newNodeValidation criteria: whether they read resourceSlices and which
	// drivers.
	ResourceSliceWatch resourceSliceWatch

	// batches holds the pending batch of each group of eligible nodes.
	batches map[batchKey]*pendingBatch
}

// batchKey identifies the group of a pending batch. If newNodeValidation.groupByLabel is unset, every node has the
// zero key, so all eligible nodes share one batch. If it is set, a node with the label has labeled set to true and
// value set to the label value. A node without the label has the zero key, so it never shares a batch with a node
// that has the label.
type batchKey struct {
	labeled bool
	value   string
}

// pendingBatch holds the nodes of one group and the time at which the controller flushes them.
type pendingBatch struct {
	// nodes maps the name of each member to the UID of the Node that joined, so that a Node recreated under the same
	// name is not mistaken for the member.
	nodes   map[string]types.UID
	endTime time.Time
	// retryAt is the earliest time for the next flush after a failed flush. It is set only if groupByLabel is set.
	retryAt time.Time
}

// frozen reports whether a flush of the batch failed. The members of a frozen batch do not change until it flushes,
// so a retry targets the same nodes as the failed attempt.
func (b *pendingBatch) frozen() bool {
	return !b.retryAt.IsZero()
}

// wakeTime returns the earliest time at which the batch can be flushed.
func (b *pendingBatch) wakeTime() time.Time {
	if b.retryAt.After(b.endTime) {
		return b.retryAt
	}

	return b.endTime
}

/*
A NodeValidationReconciler is only registered if spec.newNodeValidation is set in the active ValidationConfiguration.
As a result, in order to enable this controller, the lifecycle-manager component must enable the ValidationRequest
controller and ensure spec.newNodeValidation is set (there is not a separate toggle in the Helm chart for only this
controller).

Note that MaxConcurrentReconciles is set to 1 which prevents us from needing to implement locking for the shared
batches state within this controller.
*/
func NewNodeValidationReconciler(cl client.Client, apiReader client.Reader, scheme *runtime.Scheme,
	cfg *config.Config) (*NodeValidationReconciler, error) {
	programs, watch, err := buildReadinessPrograms(cfg.Validation.Spec.NewNodeValidation.Criteria)
	if err != nil {
		return nil, fmt.Errorf("build newNodeValidation criteria programs: %w", err)
	}

	return &NodeValidationReconciler{
		Client:             cl,
		APIReader:          apiReader,
		Scheme:             scheme,
		Config:             cfg,
		CriteriaPrograms:   programs,
		ResourceSliceWatch: watch,
	}, nil
}

// resourceSliceToNode maps a node-local ResourceSlice event to a reconcile request for its node.
func resourceSliceToNode(_ context.Context, obj client.Object) []reconcile.Request {
	nodeName := resourceSliceNodeName(obj)
	if len(nodeName) == 0 {
		return nil
	}

	return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: nodeName}}}
}

func (r *NodeValidationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	controllerManager := ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}).
		Named("nodevalidation")

	if r.ResourceSliceWatch.Enabled {
		controllerManager = controllerManager.Watches(&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(resourceSliceToNode),
			builder.WithPredicates(resourceSliceDriverPredicate(r.ResourceSliceWatch.Drivers)))
	}

	return controllerManager.Complete(r)
}

/*
This controller batches all nodes which satisfy spec.newNodeValidation.criteria within the configured batchPeriodSeconds
into a single ValidationRequest which targets the given nodes using spec.newNodeValidation.newNodeTests. To ensure
that each node is only included in a single batch, this controller will set the spec.newNodeValidation.condition after
successfully creating a ValidationRequest for the batch to ensure that an already-validated new node which may still
satisfy the spec.newNodeValidation.criteria is not included in a duplicate batch. As a result, a node needs to both
satisfy spec.newNodeValidation.criteria and not have the spec.newNodeValidation.condition set in order to be eligible
to join an active batch.

If spec.newNodeValidation.groupByLabel is set, the controller keeps a separate batch for each value of that node label,
and each batch has its own batchPeriodSeconds window and its own ValidationRequest. Nodes without the label share one
batch, which never contains a node that has the label. The label is expected to be stable, such as a topology label: a
node stays in the batch that it joined, even if its label value changes. Everything below applies to each batch
independently, with these differences in grouped mode:
- Every reconcile of a node in a pending batch requeues that node for the deadline of its own batch. A watch event
can replace the delayed requeue of a node, so each member carries the wakeup, not only the first node.
- A failed flush of one batch is logged and does not stop the reconcile of the current node, so a failing group does
not block the enrollment of other groups. The failed batch is retried after newNodeBatchRetryDelay. Until it flushes,
its members do not change: an eligible node of that group waits for the flush and then joins the next batch, and a
member that becomes ineligible or is deleted is dropped by the eligibility check of the flush.
- A batch member is the Node with the UID that joined. If a Node is recreated under the same name, the old member is
dropped, and the new Node joins the batch of its own group.

Batch management:
- The controller tracks the nodes and the end time of each batch as in-memory state and does not persist any pending
batch state within the K8s API. If the controller restarts, it will be able to exactly reconstruct the batches on
start-up (with new end times).
- The batch period starts as soon as the first eligible node joins a group.
- A node which satisfies the newNodeValidation.criteria and does not have the newNodeValidation.condition set will join
the pending batch.
- A node which no longer satisfies the newNodeValidation.criteria will be removed from an active batch (a node
would also be removed from the batch if it had the newNodeValidation.condition set but no external actor should be
modifying this property). Additionally, any deleted node will also be removed from an active batch.
- When the batch flush time is met, we do 1 final check for readiness criteria and will remove any nodes from the batch
prior to creating the ValidationRequest. This allows a final check on newNodeValidation.criteria which may not be
evaluated from node events (for example, a node may violate the creationTimestamp criteria if it is in a batch for too
long which does not correspond to any change to the node object which would trigger an event). This also protects
against a situation where we update the newNodeValidation.condition for a node and it is immediately added to the next
batch (from a stale cache read that did not detect our latest write). As long as our batch period is longer than the
cache delay, we will drop the node from the batch during this check.
- At batch trigger time, it's possible all eligible nodes have become ineligible. We will skip creating a
ValidationRequest if no nodes exist within the batch.

Triggering reconciling:
- Edge-based triggers: the controller is primarily triggered by writes to node objects which ensures eligible nodes
join the batch and ensures ineligible nodes are removed from the batch.
- Level-based triggers: when a new batch is started by the first node joining, we will re-queue that node to trigger
a reconcile exactly at the batch flush time to ensure that we have an opportunity to create a ValidationRequest for
all nodes in the batch.

Handling failures: it's possible that either we fail to create a ValidationRequest for a batch or we fail to set the
newNodeValidation.condition for one or more nodes within that batch. We need to retry both of these requests while
ensuring that a duplicated ValidationRequest is not created.
- To ensure that we do not create duplicated ValidationRequests for the same batch, we will use a consistent
ValidationRequest name per batch period. Specifically, we will use the batch end time within the ValidationRequest name
and only clear the batch after its processing has completed. No two pending batches share an end time, so two groups
never share a ValidationRequest name. If a create VR request fails client-side but succeeds
server-side, and we retry, we will gracefully handle the AlreadyExists error and proceed to node status updates.
- When we retry processing a batch, it is possible that some nodes which were originally eligible are now ineligible.
If the ValidationRequest does not currently exist, we will proceed with targeting the nodes currently in the batch.
If the ValidationRequest does already exist, we will inherit the nodes that were included in the ValidationRequest
and override our in-memory state. At this point, we will update the newNodeValidation.condition for all nodes
which were included in the ValidationRequest, except a Node whose UID differs from the batch member's UID. If any of
these requests fail, we will re-execute the steps above.
- If no node in the batch is eligible on a retry, we still look up the ValidationRequest by its name. If it exists, we
finish updating the newNodeValidation.condition of its nodes, so that they cannot join another batch.
*/
func (r *NodeValidationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !r.grouped() {
		if err := r.flushExpiredBatches(ctx); err != nil {
			return ctrl.Result{}, err
		}

		return r.reconcileNode(ctx, req)
	}

	if err := r.flushExpiredBatches(ctx); err != nil {
		slog.ErrorContext(ctx, "Failed to flush new-node-validation batch, retrying later", "error", err,
			"retryDelay", newNodeBatchRetryDelay)
	}

	result, err := r.reconcileNode(ctx, req)
	if err != nil {
		return ctrl.Result{}, err
	}

	if key, ok := r.pendingBatchOf(req.Name); ok {
		result.RequeueAfter = r.untilBatchWake(key)
	}

	return result, nil
}

func (r *NodeValidationReconciler) reconcileNode(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if apierrors.IsNotFound(err) {
			r.removeNodeFromPendingBatch(ctx, req.Name, true)
			return ctrl.Result{}, nil
		}

		return ctrl.Result{}, fmt.Errorf("get node %q: %w", req.Name, err)
	}

	eligible, err := r.isNodeEligibleForBatch(ctx, &node)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !eligible {
		r.removeNodeFromPendingBatch(ctx, node.Name, false)
		return ctrl.Result{}, nil
	}

	requeueDurationForBatch := r.addNodeToPendingBatch(ctx, &node, r.batchKeyForNode(&node))

	return ctrl.Result{RequeueAfter: requeueDurationForBatch}, nil
}

// flushExpiredBatches creates a ValidationRequest for each batch whose period has ended. A failure in one batch does
// not stop the flush of the other batches. A batch that fails stays pending. If groupByLabel is unset, it is retried on
// the next reconcile. If groupByLabel is set, it is retried after newNodeBatchRetryDelay.
func (r *NodeValidationReconciler) flushExpiredBatches(ctx context.Context) error {
	now := time.Now()

	keys := slices.Collect(maps.Keys(r.batches))
	sort.Slice(keys, func(i, j int) bool {
		return r.batches[keys[i]].endTime.Before(r.batches[keys[j]].endTime)
	})

	var errs []error

	for _, key := range keys {
		batch := r.batches[key]
		if !now.After(batch.endTime) || now.Before(batch.retryAt) {
			continue
		}

		if err := r.createValidationRequestForNewNodes(ctx, key); err != nil {
			if r.grouped() {
				// Start the delay when the failed flush returns. A slow flush must not leave retryAt in the past.
				batch.retryAt = time.Now().Add(newNodeBatchRetryDelay)
			}

			errs = append(errs, fmt.Errorf("flush new node validation batch: %w", err))
		}
	}

	return errors.Join(errs...)
}

// untilBatchWake returns the time until the batch of the given group can be flushed, and at least
// newNodeBatchMinRequeue.
func (r *NodeValidationReconciler) untilBatchWake(key batchKey) time.Duration {
	return max(time.Until(r.batches[key].wakeTime()), newNodeBatchMinRequeue)
}

func (r *NodeValidationReconciler) createValidationRequestForNewNodes(ctx context.Context, key batchKey) error {
	batch := r.batches[key]
	candidateNames := slices.Collect(maps.Keys(batch.nodes))

	eligibleNames, err := r.getEligibleNodesInBatch(ctx, batch.nodes)
	if err != nil {
		metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure).Inc()
		return err
	}

	validationRequestName, targetedNodes, err := r.createValidationRequest(ctx, batch.endTime, eligibleNames)
	if err != nil {
		metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure).Inc()
		return err
	}

	if len(validationRequestName) != 0 {
		slog.InfoContext(ctx, "Created ValidationRequest for new nodes", "validationRequest", validationRequestName,
			"nodes", targetedNodes, r.groupAttr(key))

		for _, name := range targetedNodes {
			if err := r.setNewNodeValidationCondition(ctx, name, batch.nodes[name],
				validationRequestName); err != nil {
				metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusFailure).Inc()
				return fmt.Errorf("mark node %q validated for %q: %w", name, validationRequestName, err)
			}
		}

		metrics.NewNodeValidationBatchesTotal.WithLabelValues(metrics.StatusSuccess).Inc()
		metrics.NewNodeValidationBatchSize.Observe(float64(len(targetedNodes)))
	} else {
		slog.InfoContext(ctx, "New-node-validation batch flushed with no eligible nodes, skipping ValidationRequest",
			"candidates", candidateNames, r.groupAttr(key))
	}

	delete(r.batches, key)

	return nil
}

// addNodeToPendingBatch adds the node to the batch of its group and starts that batch if it does not exist. A node that
// is already in a pending batch stays in that batch. A member with the name of the node but another UID is dropped
// first. If a batch that the call would change is frozen, the node waits for it to flush. It returns the time until
// the batch ends if this call started the batch, the time until the frozen batch can be flushed if the node waits, and
// zero otherwise.
func (r *NodeValidationReconciler) addNodeToPendingBatch(ctx context.Context, node *corev1.Node,
	key batchKey) time.Duration {
	nodeName := node.Name

	if oldKey, ok := r.pendingBatchOf(nodeName); ok {
		oldBatch := r.batches[oldKey]
		if oldBatch.nodes[nodeName] == node.UID {
			return 0
		}

		if oldBatch.frozen() {
			return r.untilBatchWake(oldKey)
		}

		slog.InfoContext(ctx, "Node was recreated, dropping the old Node from its new-node-validation batch",
			"node", nodeName, r.groupAttr(oldKey))
		r.removeNodeFromBatch(ctx, oldKey, nodeName, true)
	}

	if batch, ok := r.batches[key]; ok {
		if batch.frozen() {
			return r.untilBatchWake(key)
		}

		batch.nodes[nodeName] = node.UID

		slog.InfoContext(ctx, "Node added to new-node-validation batch", "node", nodeName,
			"batchSize", len(batch.nodes), r.groupAttr(key))

		return 0
	}

	if r.batches == nil {
		r.batches = make(map[batchKey]*pendingBatch)
	}

	batch := &pendingBatch{nodes: map[string]types.UID{nodeName: node.UID}, endTime: r.newBatchEndTime()}
	r.batches[key] = batch

	slog.InfoContext(ctx, "Started new-node-validation batch", "node", nodeName, "batchEndTime", batch.endTime,
		r.groupAttr(key))

	return time.Until(batch.endTime)
}

// newBatchEndTime returns the end time for a new batch. The ValidationRequest name contains the end time, so the end
// time must differ from the end time of every other pending batch.
func (r *NodeValidationReconciler) newBatchEndTime() time.Time {
	batchPeriod := time.Duration(r.Config.Validation.Spec.NewNodeValidation.BatchPeriodSeconds) * time.Second
	endTime := time.Now().Add(batchPeriod)

	for r.batchEndTimeInUse(endTime) {
		endTime = endTime.Add(time.Nanosecond)
	}

	return endTime
}

func (r *NodeValidationReconciler) batchEndTimeInUse(endTime time.Time) bool {
	for _, batch := range r.batches {
		if batch.endTime.UnixNano() == endTime.UnixNano() {
			return true
		}
	}

	return false
}

// pendingBatchOf returns the key of the pending batch that contains the node.
func (r *NodeValidationReconciler) pendingBatchOf(nodeName string) (batchKey, bool) {
	for key, batch := range r.batches {
		if _, ok := batch.nodes[nodeName]; ok {
			return key, true
		}
	}

	return batchKey{}, false
}

// removeNodeFromPendingBatch removes the node from any pending batch that is not frozen.
func (r *NodeValidationReconciler) removeNodeFromPendingBatch(ctx context.Context, nodeName string, isDeleted bool) {
	for key, batch := range r.batches {
		if !batch.frozen() {
			r.removeNodeFromBatch(ctx, key, nodeName, isDeleted)
		}
	}
}

// removeNodeFromBatch removes the node from the batch of the given group. A batch without nodes is dropped, so the
// next eligible node of that group starts a new batch period.
func (r *NodeValidationReconciler) removeNodeFromBatch(ctx context.Context, key batchKey, nodeName string,
	isDeleted bool) {
	batch, ok := r.batches[key]
	if !ok {
		return
	}

	if _, ok := batch.nodes[nodeName]; !ok {
		return
	}

	delete(batch.nodes, nodeName)

	if len(batch.nodes) == 0 {
		delete(r.batches, key)
	}

	slog.InfoContext(ctx, "Node removed from new-node-validation batch", "node", nodeName, "deleted", isDeleted,
		r.groupAttr(key))
}

func (r *NodeValidationReconciler) grouped() bool {
	return len(r.Config.Validation.Spec.NewNodeValidation.GroupByLabel) != 0
}

// batchKeyForNode returns the group of the node. See batchKey.
func (r *NodeValidationReconciler) batchKeyForNode(node *corev1.Node) batchKey {
	label := r.Config.Validation.Spec.NewNodeValidation.GroupByLabel
	if len(label) == 0 {
		return batchKey{}
	}

	value, ok := node.Labels[label]
	if !ok {
		return batchKey{}
	}

	return batchKey{labeled: true, value: value}
}

// groupAttr returns the log attribute for the group. If groupByLabel is unset, it returns an empty attribute, which
// slog handlers do not output.
func (r *NodeValidationReconciler) groupAttr(key batchKey) slog.Attr {
	label := r.Config.Validation.Spec.NewNodeValidation.GroupByLabel
	if len(label) == 0 {
		return slog.Attr{}
	}

	if !key.labeled {
		return slog.String("group", label+" (missing)")
	}

	return slog.String("group", label+"="+key.value)
}

func (r *NodeValidationReconciler) isNodeEligibleForBatch(ctx context.Context, node *corev1.Node) (bool, error) {
	cfg := r.Config.Validation.Spec.NewNodeValidation

	if isNodeConditionTrue(node, cfg.Condition) {
		return false, nil
	}

	failedCriterion, err := evaluateCriteria(ctx, r.Client, node, cfg.Criteria, r.CriteriaPrograms,
		r.ResourceSliceWatch.Enabled)
	if err != nil {
		return false, fmt.Errorf("evaluate newNodeValidation criteria for node %q: %w", node.Name, err)
	}

	return len(failedCriterion) == 0, nil
}

// getEligibleNodesInBatch returns the sorted names of the members that are still eligible. A member whose Node was
// recreated with another UID is not eligible.
func (r *NodeValidationReconciler) getEligibleNodesInBatch(ctx context.Context,
	members map[string]types.UID) ([]string, error) {
	sorted := slices.Sorted(maps.Keys(members))

	var eligible []string

	for _, name := range sorted {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}

			return nil, fmt.Errorf("get node %q: %w", name, err)
		}

		if node.UID != members[name] {
			continue
		}

		isEligible, err := r.isNodeEligibleForBatch(ctx, &node)
		if err != nil {
			return nil, err
		}

		if isEligible {
			eligible = append(eligible, name)
		}
	}

	return eligible, nil
}

func (r *NodeValidationReconciler) createValidationRequest(ctx context.Context, batchEndTime time.Time,
	eligibleNames []string) (string, []string, error) {
	name := fmt.Sprintf("validation-%d", batchEndTime.UnixNano())

	if len(eligibleNames) == 0 {
		// A failed flush can create the ValidationRequest and then fail to mark its nodes. Finish that request even if
		// its nodes are no longer eligible, so that they do not join another batch and get a second request.
		targets, err := r.getValidationRequestTargets(ctx, name)
		if apierrors.IsNotFound(err) {
			return "", nil, nil
		}

		if err != nil {
			return "", nil, fmt.Errorf("get existing ValidationRequest %q: %w", name, err)
		}

		return name, targets, nil
	}

	nodes := make([]v1alpha1.NodeSpec, len(eligibleNames))
	for i, name := range eligibleNames {
		nodes[i] = v1alpha1.NodeSpec{Name: name}
	}

	validationRequest := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by":     "nvsentinel",
				"nvsentinel.nvidia.com/created-by": "lifecycle-manager",
			},
		},
		Spec: v1alpha1.ValidationRequestSpec{
			Nodes: nodes,
			Tests: r.Config.Validation.Spec.NewNodeValidation.NewNodeTests,
		},
	}

	if err := r.Create(ctx, validationRequest); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", nil, fmt.Errorf("create ValidationRequest for new nodes %v: %w", eligibleNames, err)
		}

		targets, err := r.getValidationRequestTargets(ctx, name)
		if err != nil {
			return "", nil, fmt.Errorf("get existing ValidationRequest %q for new nodes %v: %w", name,
				eligibleNames, err)
		}

		return name, targets, nil
	}

	return validationRequest.Name, eligibleNames, nil
}

// getValidationRequestTargets returns the node names of the ValidationRequest. It reads from the API server, because
// the request may have been created moments ago.
func (r *NodeValidationReconciler) getValidationRequestTargets(ctx context.Context, name string) ([]string, error) {
	existing := &v1alpha1.ValidationRequest{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, existing); err != nil {
		return nil, err
	}

	names := make([]string, len(existing.Spec.Nodes))
	for i, n := range existing.Spec.Nodes {
		names[i] = n.Name
	}

	return names, nil
}

// setNewNodeValidationCondition marks the node as validated. It skips a Node whose UID is not the UID of the batch
// member, because that Node was recreated after it joined the batch.
func (r *NodeValidationReconciler) setNewNodeValidationCondition(ctx context.Context, nodeName string,
	memberUID types.UID, validationRequestName string) error {
	conditionType := r.Config.Validation.Spec.NewNodeValidation.Condition
	message := fmt.Sprintf("New node validation requested via ValidationRequest %q", validationRequestName)

	return kubeclient.RetryNodePatch(func() error {
		var node corev1.Node
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			return client.IgnoreNotFound(err)
		}

		if node.UID != memberUID {
			slog.InfoContext(ctx, "Node was recreated, not marking it validated", "node", nodeName,
				"validationRequest", validationRequestName)

			return nil
		}

		original := node.DeepCopy()

		if !setNodeCondition(&node, conditionType, message) {
			return nil
		}

		return r.Status().Patch(ctx, &node, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{}))
	})
}

func isNodeConditionTrue(node *corev1.Node, conditionType corev1.NodeConditionType) bool {
	for _, c := range node.Status.Conditions {
		if c.Type == conditionType && c.Status == corev1.ConditionTrue {
			return true
		}
	}

	return false
}

func setNodeCondition(node *corev1.Node, conditionType corev1.NodeConditionType, message string) bool {
	now := metav1.Now()

	for i := range node.Status.Conditions {
		c := &node.Status.Conditions[i]
		if c.Type == conditionType {
			changed := c.Status != corev1.ConditionTrue

			if changed {
				c.LastTransitionTime = now
			}

			c.Status = corev1.ConditionTrue
			c.Reason = newNodeValidationReason
			c.Message = message
			c.LastHeartbeatTime = now

			return changed
		}
	}

	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
		Type:               conditionType,
		Status:             corev1.ConditionTrue,
		Reason:             newNodeValidationReason,
		Message:            message,
		LastHeartbeatTime:  now,
		LastTransitionTime: now,
	})

	return true
}
