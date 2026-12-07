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

package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"

	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// A manual uncordon, a manual untaint or switching dry run off ends a node's quarantine. FQ then
// writes Cancelled to the datastore first and cleans the node only after that. While the write
// keeps failing the annotations stay on the node, so the queue here can retry it and the
// stale-state check finds the node again after a restart.
//
// A new fault on such a node finishes the cancel first (endSessionBeforeEvent). If the write is
// still failing by then and the fault quarantines the node, the node is cleaned anyway so the
// fault can quarantine it, and the earlier events keep their status.
const (
	// cancelAttemptTimeout is the budget for one attempt by the worker, store retries included.
	// It's long enough to cover a MongoDB primary election.
	cancelAttemptTimeout = 30 * time.Second
	cancelRetryBaseDelay = time.Second
	cancelRetryMaxDelay  = time.Minute

	// eventCancelTimeout is how long an incoming event waits for the cancel. It's short because
	// the events of every other node wait behind it.
	eventCancelTimeout = 10 * time.Second

	// cleanedNodePollInterval is how often the event path checks the informer cache for the
	// cleaned node.
	cleanedNodePollInterval = 10 * time.Millisecond
)

func newCancelQueue() workqueue.TypedRateLimitingInterface[string] {
	return workqueue.NewTypedRateLimitingQueue(
		workqueue.NewTypedItemExponentialFailureRateLimiter[string](cancelRetryBaseDelay, cancelRetryMaxDelay))
}

// pendingSessionEnd is the state kept for a node while it waits in the queue.
type pendingSessionEnd struct {
	// seen is what the informer reported. If the operator cordons the node again before the
	// cancel is written, the node looks quarantined and this is the only record that it ended.
	seen informer.ManualChange
	// cancelled is the quarantine annotation whose events are already Cancelled, so a retry
	// after a failed node cleanup doesn't cancel them again.
	cancelled string
	// added is the number of the last add for the node. A pass of Kubernetes mode removes the entry only while
	// added is the number that the pass read.
	added uint64
	// seenOn is the quarantine annotation of the Node on which the informer saw seen. Only Kubernetes mode sets it,
	// and then seen counts only on a Node of the same session (seenOnNode). So a late callback of a cancelled session
	// does not end a later session.
	seenOn *string
}

// seenOnNode returns seen, or nothing when the informer saw it on another session than that of node. seenOn is of the
// same session when it equals the annotation of node or shares an event ID with it. It is also of the same session when
// it holds an entry of the object of v above the report-again request of v and above releasedUpTo, the Latest of the
// last release of the node (pendingCancellations.recordRelease). A cancel raises the request over each entry of its
// session, and each entry of a released session is at or below the Latest of its release. A session starts from faults
// above the request, and a fault written after a release is above its Latest. So a join that replaces every entry keeps
// the session, and a late callback of a session that ended does not count. Database mode passes no v.
//
// Known limit: an annotation with no entry of the object of v has no seq to compare, as after a switch from database
// mode. A session can also start from a fault that was open at the last release, when a rule matches it later. A late
// uncordon on such an annotation or session, from before a join that replaces each entry, does not end the session.
func (p pendingSessionEnd) seenOnNode(
	node *corev1.Node, v *datastore.NodeView, releasedUpTo datastore.OrderKey,
) informer.ManualChange {
	if p.seenOn == nil || sameSession(*p.seenOn, node.Annotations[common.QuarantineHealthEventAnnotationKey]) ||
		aboveEndedSessions(*p.seenOn, v, releasedUpTo) {
		return p.seen
	}

	return informer.ManualChange{}
}

// seenOnOtherSession reports whether the entry saw a change on an annotation that shares no event ID with that of
// node. It compares only the event IDs, because the cached Node can lag the session of seenOn.
func (p pendingSessionEnd) seenOnOtherSession(node *corev1.Node) bool {
	return p.seen != (informer.ManualChange{}) && p.seenOnNode(node, nil, 0) == (informer.ManualChange{})
}

// aboveEndedSessions reports whether annotation holds an entry of the object of v above the report-again request of v
// and above releasedUpTo.
func aboveEndedSessions(annotation string, v *datastore.NodeView, releasedUpTo datastore.OrderKey) bool {
	if v == nil {
		return false
	}

	held, err := informer.ParseHealthEventsAnnotation(annotation)
	if err != nil {
		return false
	}

	upTo := releasedUpTo
	if v.Quarantine != nil {
		upTo = max(upTo, v.Quarantine.ReportAgainUpTo)
	}

	return newestOwnSeq(held, v) > upTo
}

// sameSession reports whether two quarantine annotations are equal or hold an event with the same ID. A join that adds
// a key or the release of some keys keeps an ID. A later session holds only faults above the report-again request of
// the cancel, so it shares no ID with the annotation of the cancelled session.
func sameSession(a, b string) bool {
	if a == b {
		return true
	}

	ids := quarantineEventIDs(b)

	return slices.ContainsFunc(quarantineEventIDs(a), func(id string) bool { return slices.Contains(ids, id) })
}

// pendingCancellations tracks the nodes whose cancel isn't finished yet. Its size is the
// fault_quarantine_nodes_pending_cancellation gauge.
type pendingCancellations struct {
	mu    sync.Mutex
	nodes map[string]pendingSessionEnd
	// adds counts the calls of add. Each add gives the new count to the entry of its node.
	adds uint64
	// released holds, by node name, the object and the Latest of the view of the last release of a session of the
	// node in Kubernetes mode. A release raises no report-again request, so seenOnNode compares with this Latest. The
	// Node informer drops the value of a deleted Node.
	released map[string]releasedAt
}

// releasedAt is the object ID and the Latest of the view of a release.
type releasedAt struct {
	id     string
	latest datastore.OrderKey
}

// recordRelease keeps the object and the Latest of v as the last release of the node.
func (p *pendingCancellations) recordRelease(nodeName string, v *datastore.NodeView) {
	if v == nil {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.released == nil {
		p.released = map[string]releasedAt{}
	}

	p.released[nodeName] = releasedAt{id: v.ID, latest: v.Latest}
}

// releasedUpTo returns the Latest of the last release of the node on the object of v, or 0.
func (p *pendingCancellations) releasedUpTo(nodeName string, v *datastore.NodeView) datastore.OrderKey {
	if v == nil {
		return 0
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if released, ok := p.released[nodeName]; ok && released.id == v.ID {
		return released.latest
	}

	return 0
}

// forgetRelease drops the last release of a Node that someone deleted.
func (p *pendingCancellations) forgetRelease(nodeName string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	delete(p.released, nodeName)
}

func (p *pendingCancellations) add(nodeName string, seen informer.ManualChange) {
	p.addSeenOn(nodeName, seen, nil)
}

// addSeenOn adds seen as add does, with seenOn, the quarantine annotation of the Node on which the informer saw it.
// What the entry saw on the annotation of another session is of that session, so the entry then keeps only seen.
//
// Known limit: addSeenOn compares the two annotations by event ID only. After a join that replaces every entry, a
// second add keeps only its own flag. The session still ends, but only the cleanup of that flag runs.
func (p *pendingCancellations) addSeenOn(nodeName string, seen informer.ManualChange, seenOn *string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.nodes == nil {
		p.nodes = map[string]pendingSessionEnd{}
	}

	pending := p.nodes[nodeName]
	if seenOn != nil && (pending.seenOn == nil || !sameSession(*pending.seenOn, *seenOn)) {
		pending.seen = informer.ManualChange{}
	}

	pending.seen.Uncordoned = pending.seen.Uncordoned || seen.Uncordoned
	pending.seen.Untainted = pending.seen.Untainted || seen.Untainted
	pending.seenOn = seenOn
	p.adds++
	pending.added = p.adds
	p.nodes[nodeName] = pending

	metrics.NodesPendingCancellation.Set(float64(len(p.nodes)))
}

func (p *pendingCancellations) get(nodeName string) (pendingSessionEnd, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	pending, ok := p.nodes[nodeName]

	return pending, ok
}

// update changes a node's entry if the node is still pending.
func (p *pendingCancellations) update(nodeName string, change func(pending *pendingSessionEnd)) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pending, ok := p.nodes[nodeName]; ok {
		change(&pending)
		p.nodes[nodeName] = pending
	}
}

func (p *pendingCancellations) remove(nodeName string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	delete(p.nodes, nodeName)
	metrics.NodesPendingCancellation.Set(float64(len(p.nodes)))
}

// removeIfUnchanged removes the entry of a node, but only when no add changed the entry after get returned read. So an
// informer callback after that get keeps its entry. A read with no entry removes nothing.
func (p *pendingCancellations) removeIfUnchanged(nodeName string, read pendingSessionEnd) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pending, ok := p.nodes[nodeName]; ok && pending.added == read.added {
		delete(p.nodes, nodeName)
		metrics.NodesPendingCancellation.Set(float64(len(p.nodes)))
	}
}

// queueManualUncordon is the informer callback for a manual uncordon, and for a stale cordon or
// dry-run record found at startup.
func (r *Reconciler) queueManualUncordon(node *corev1.Node) error {
	r.queueSessionEnd(node.Name, informer.ManualChange{Uncordoned: true})

	return nil
}

// queueManualUntaint is the informer callback for a manual untaint, and for stale taints found
// at startup.
func (r *Reconciler) queueManualUntaint(node *corev1.Node) error {
	r.queueSessionEnd(node.Name, informer.ManualChange{Untainted: true})

	return nil
}

// queueSessionEnd queues the node for the worker, which cancels its events in the datastore and
// then cleans the node.
func (r *Reconciler) queueSessionEnd(nodeName string, seen informer.ManualChange) {
	slog.Info("Queued the node for quarantine cancellation", "node", nodeName)

	r.pendingCancels.add(nodeName, seen)
	r.cancelQueue.Add(nodeName)
}

// runCancelQueue runs the queue worker until ctx is done.
func (r *Reconciler) runCancelQueue(ctx context.Context) {
	go func() {
		<-ctx.Done()
		r.cancelQueue.ShutDown()
	}()

	for r.processNextSessionEnd(ctx) {
	}
}

func (r *Reconciler) processNextSessionEnd(ctx context.Context) bool {
	nodeName, shutdown := r.cancelQueue.Get()
	if shutdown {
		return false
	}

	defer r.cancelQueue.Done(nodeName)

	attemptCtx, cancel := context.WithTimeout(ctx, cancelAttemptTimeout)
	defer cancel()

	if _, err := r.endSession(attemptCtx, nodeName, sessionEndOptions{
		lockTimeout:   cancelAttemptTimeout,
		cancelTimeout: cancelAttemptTimeout,
	}); err != nil {
		slog.ErrorContext(ctx, "Failed to cancel the node's quarantine, will retry", "node", nodeName,
			"attempt", r.cancelQueue.NumRequeues(nodeName)+1, "error", err)
		r.cancelQueue.AddRateLimited(nodeName)

		return true
	}

	r.cancelQueue.Forget(nodeName)

	return true
}

type sessionEndOptions struct {
	// lockTimeout is how long to wait when the same node is already being handled.
	lockTimeout time.Duration
	// cancelTimeout is the budget for the datastore write.
	cancelTimeout time.Duration
	// cleanAnyway cleans the node even when the write fails. The events then keep their status.
	cleanAnyway bool
}

// lockSessionEnd lets only one caller handle a node at a time. The worker and the event path can
// both get to the same node, and the second one has to see what the first one did.
func (r *Reconciler) lockSessionEnd(ctx context.Context, nodeName string, timeout time.Duration) (func(), error) {
	lockValue, _ := r.sessionEndLocks.LoadOrStore(nodeName, make(chan struct{}, 1))
	lock, _ := lockValue.(chan struct{})

	lockCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	case <-lockCtx.Done():
		return nil, fmt.Errorf("waiting for another cancellation of node %s: %w", nodeName, lockCtx.Err())
	}
}

// sessionEndResult is what endSession found and did.
type sessionEndResult struct {
	// found is false when the node is gone.
	found bool
	// annotations are the node's quarantine annotations as endSession read them.
	annotations map[string]string
	// removed are the annotation keys endSession removed, nil when it had nothing to do.
	removed []string
}

// endSession cancels the node's quarantining events in the datastore and then cleans the node.
// It reads the node from the API server, so a node that was already cleaned is left alone. If
// the write fails the node keeps its annotations and the next call tries again.
func (r *Reconciler) endSession(
	ctx context.Context,
	nodeName string,
	opts sessionEndOptions,
) (sessionEndResult, error) {
	unlock, err := r.lockSessionEnd(ctx, nodeName, opts.lockTimeout)
	if err != nil {
		return sessionEndResult{}, err
	}
	defer unlock()

	node, err := r.k8sClient.NodeInformer.GetNodeDirect(ctx, nodeName)
	if apierrors.IsNotFound(err) {
		r.pendingCancels.remove(nodeName)
		return sessionEndResult{}, nil
	}

	if err != nil {
		return sessionEndResult{}, fmt.Errorf("failed to read node %s: %w", nodeName, err)
	}

	result := sessionEndResult{found: true, annotations: quarantineAnnotationsOf(node)}

	change := r.endedSession(node, nil)
	if change == (informer.ManualChange{}) {
		r.pendingCancels.remove(nodeName)
		return result, nil
	}

	if err := r.cancelEndedSession(ctx, nodeName, result.annotations, change, opts.cancelTimeout); err != nil {
		if !opts.cleanAnyway {
			return result, err
		}

		slog.WarnContext(ctx, "Cancellation is still failing, cleaning the node anyway; "+
			"its earlier health events stay active", "node", nodeName, "error", err)
	}

	result.removed, err = r.cleanEndedSession(ctx, nodeName, result.annotations, change)
	if err != nil {
		return result, err
	}

	r.pendingCancels.remove(nodeName)

	return result, nil
}

// endedSession returns what ended the node's quarantine, or the zero value if nothing did. It
// also counts what the informer saw earlier, so a node that the operator cordoned or tainted
// again is still handled. Kubernetes mode counts that only on the session that the informer
// saw it on, with v, the view of the pass. Database mode passes no v.
func (r *Reconciler) endedSession(node *corev1.Node, v *datastore.NodeView) informer.ManualChange {
	change := r.k8sClient.NodeInformer.DetectManualChange(node)

	if change.DryRun {
		// In dry-run mode the record stays. Otherwise dry run was switched off and the record
		// goes, whatever the node's cordon and taints look like.
		if r.config.DryRun {
			return informer.ManualChange{}
		}

		return informer.ManualChange{DryRun: true}
	}

	if pending, ok := r.pendingCancels.get(node.Name); ok {
		seen := pending.seenOnNode(node, v, r.pendingCancels.releasedUpTo(node.Name, v))
		_, cordonRecorded := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]
		_, taintsRecorded := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]

		change.Uncordoned = change.Uncordoned || (seen.Uncordoned && cordonRecorded)
		change.Untainted = change.Untainted || (seen.Untainted && taintsRecorded)
	}

	return change
}

// cancelEndedSession writes Cancelled for the node's quarantining events, including the ones
// named in its quarantine annotation.
func (r *Reconciler) cancelEndedSession(
	ctx context.Context,
	nodeName string,
	annotations map[string]string,
	change informer.ManualChange,
	timeout time.Duration,
) error {
	if r.eventWatcher == nil {
		slog.WarnContext(ctx, "eventWatcher is NIL - cannot cancel quarantining events in database", "node", nodeName)
		return nil
	}

	quarantineAnnotation := annotations[common.QuarantineHealthEventAnnotationKey]

	// Already cancelled on an earlier attempt where only the node cleanup failed.
	if pending, ok := r.pendingCancels.get(nodeName); ok && quarantineAnnotation != "" &&
		pending.cancelled == quarantineAnnotation {
		return nil
	}

	reason := "Manual untainting detected"

	switch {
	case change.DryRun:
		reason = "Dry-run quarantine discarded"
	case change.Uncordoned:
		reason = "Manual uncordoning detected"
	}

	cancelCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err := r.eventWatcher.CancelLatestQuarantiningEvents(
		cancelCtx, nodeName, quarantineEventIDs(quarantineAnnotation), reason)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to cancel latest quarantining events",
			"node", nodeName, "reason", reason, "error", err)
		metrics.ProcessingErrors.WithLabelValues("mongodb_cancel_quarantine_error").Inc()

		span := tracing.SpanFromContext(ctx)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "mongodb_cancel_quarantine_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return fmt.Errorf("failed to cancel the quarantining events of node %s: %w", nodeName, err)
	}

	slog.DebugContext(ctx, "Successfully cancelled latest quarantining events", "node", nodeName)

	r.pendingCancels.update(nodeName, func(pending *pendingSessionEnd) { pending.cancelled = quarantineAnnotation })

	return nil
}

// cleanEndedSession cleans the node and returns the annotation keys it removed. A node that was
// both uncordoned and untainted gets both cleanups.
func (r *Reconciler) cleanEndedSession(
	ctx context.Context,
	nodeName string,
	annotations map[string]string,
	change informer.ManualChange,
) ([]string, error) {
	if change.DryRun {
		return r.handleDryRunQuarantineOnNodeChange(ctx, nodeName, annotations)
	}

	removed := []string{}

	if change.Uncordoned {
		uncordonRemoved, err := r.handleManualUncordon(ctx, nodeName, annotations)
		if err != nil {
			return nil, err
		}

		removed = uncordonRemoved
	}

	if change.Untainted {
		untaintRemoved, err := r.handleManualUntaint(ctx, nodeName, annotations)
		if err != nil {
			return nil, err
		}

		removed = untaintRemoved
	}

	return removed, nil
}

// quarantineEventIDs returns the event IDs of a quarantine annotation.
func quarantineEventIDs(value string) []string {
	if isEmptyHealthEventAnnotation(value) {
		return nil
	}

	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap

	if err := json.Unmarshal([]byte(value), &healthEventsMap); err != nil {
		var event protos.HealthEvent
		if json.Unmarshal([]byte(value), &event) != nil {
			return nil
		}

		healthEventsMap = *healthEventsAnnotation.NewHealthEventsAnnotationMap()
		healthEventsMap.AddOrUpdateEvent(&event)
	}

	ids := make([]string, 0, len(healthEventsMap.Events))

	for _, event := range healthEventsMap.Events {
		if event.GetId() != "" {
			ids = append(ids, event.GetId())
		}
	}

	return ids
}

// sessionEnded reports whether the node lost the cordon or a taint that its annotations record.
// A dry-run record never counts in dry-run mode. Outside it, a record whose cordon and taints
// are on the node is a real quarantine with a leftover marker, and that one isn't ended.
func (r *Reconciler) sessionEnded(node *corev1.Node) bool {
	change := r.k8sClient.NodeInformer.DetectManualChange(node)
	if change.DryRun && r.config.DryRun {
		return false
	}

	return change.Uncordoned || change.Untainted
}

// endSessionBeforeEvent finishes a cancel that's still owed on the event's node before the event
// is handled. Otherwise a new fault would join the old quarantine and be cancelled with it.
//
// The cancel only gets eventCancelTimeout here. If it still fails, an event that quarantines the
// node cleans it anyway and starts its own quarantine. Any other event is handled against the
// quarantine as it is, and the node stays queued for the worker.
func (r *Reconciler) endSessionBeforeEvent(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
) error {
	nodeName := event.GetNodeName()

	node, err := r.getNode(ctx, nodeName)
	if err != nil {
		return fmt.Errorf("failed to get node %s: %w", nodeName, err)
	}

	if _, pending := r.pendingCancels.get(nodeName); !pending && !r.sessionEnded(node) {
		return nil
	}

	quarantines, err := r.eventQuarantinesNode(ctx, event, ruleSetEvals)
	if err != nil {
		return err
	}

	slog.InfoContext(ctx, "Finishing the pending cancellation before handling the new event", "node", nodeName)

	result, err := r.endSession(ctx, nodeName, sessionEndOptions{
		lockTimeout:   cancelAttemptTimeout + eventCancelTimeout,
		cancelTimeout: eventCancelTimeout,
		cleanAnyway:   quarantines,
	})
	if err != nil {
		if quarantines {
			return err
		}

		// The node stays queued with what the informer saw. If the event doesn't end the
		// quarantine, the worker still has to cancel it.
		slog.WarnContext(ctx, "Pending cancellation is still failing; "+
			"handling the event against the quarantine as it is", "node", nodeName, "error", err)

		return nil
	}

	// The event reads the node again after this, and it has to see the cleaned one.
	if coldstart.IsRecoveryContext(ctx) {
		coldstart.ForgetRecoveryNode(ctx, nodeName)
		return nil
	}

	if !result.found {
		return nil
	}

	return r.waitForNodeInCache(ctx, nodeName, result)
}

// eventQuarantinesNode reports whether the event would quarantine a clean node. That's a fault
// with the force override or one that matches a rule. Only such an event may clean a node whose
// cancel is still failing. Any other event would drop the cancel and quarantine nothing.
func (r *Reconciler) eventQuarantinesNode(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
) (bool, error) {
	if event.GetIsHealthy() {
		return false, nil
	}

	if r.isForceQuarantine(event) {
		return true, nil
	}

	matched, err := r.eventMatchesAnyRule(ctx, event, ruleSetEvals)
	if err != nil && !matched {
		return false, fmt.Errorf("failed to evaluate the rules for the event on node %s: %w", event.GetNodeName(), err)
	}

	return matched, nil
}

// waitForNodeInCache waits for the informer cache to catch up with endSession. After a cleanup
// that means the removed annotations are gone. If endSession had nothing to do, for example
// because the worker got there first, it means the cache shows the annotations endSession read.
func (r *Reconciler) waitForNodeInCache(ctx context.Context, nodeName string, result sessionEndResult) error {
	waitCtx, cancel := context.WithTimeout(ctx, cancelAttemptTimeout)
	defer cancel()

	err := wait.PollUntilContextCancel(waitCtx, cleanedNodePollInterval, true, func(context.Context) (bool, error) {
		node, err := r.k8sClient.NodeInformer.GetNode(nodeName)
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		if err != nil {
			return false, err
		}

		if result.removed == nil {
			return maps.Equal(quarantineAnnotationsOf(node), result.annotations), nil
		}

		for _, key := range result.removed {
			if _, present := node.Annotations[key]; present {
				return false, nil
			}
		}

		return true, nil
	})
	if err != nil {
		return fmt.Errorf("node %s is not up to date in the informer cache: %w", nodeName, err)
	}

	return nil
}
