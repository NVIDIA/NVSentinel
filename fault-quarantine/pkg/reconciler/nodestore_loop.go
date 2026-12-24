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

// This file is the reconcile loop of fault-quarantine in Kubernetes mode (ADR-067). Start runs it only for the
// kubernetes datastore provider, so a database install never reaches it. Each pass reads the Node and the view of the
// NodeHealth object of one node. It runs the three steps of ADR-067 "The passes". The decision code and the Node
// updates are those of database mode.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/nvidia/nvsentinel/commons/pkg/nodeloop"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	// viewChangedRequeue is the delay before the next pass of a node whose NodeHealth object changed during a pass, or
	// whose Node someone created again.
	viewChangedRequeue = time.Second

	// reportAgainPollInterval is how often the CREATE reset reads the view again after a conflict.
	reportAgainPollInterval = 100 * time.Millisecond
)

// runNodeStoreLoop runs fault-quarantine in Kubernetes mode (ADR-067, "How the consumers reconcile a node"). It sets
// the triggers, waits for the Node cache and the NodeHealth cache and consumes a CREATE cursor. Then it runs one pass
// for each queued node until ctx ends.
func (r *Reconciler) runNodeStoreLoop(ctx context.Context, ds datastore.DataStore) error {
	// Kubernetes mode does not use the cancel queue of database mode. ShutDown stops the goroutine of the queue.
	r.cancelQueue.ShutDown()

	// A Node update then never lands on a Node that changed after the copy that its mutator saw. The mutator runs
	// again on the Node from the API server, and a pass changes only the Node of its plan (WithNodeUID).
	r.k8sClient.VersionEachPatch()

	r.nodeStore = ds.NodeStore(datastore.ConsumerFaultQuarantine)
	r.loop = nodeloop.New("fault-quarantine", r.config.DataStoreConfig.MetricsRegisterer, r.reconcileNode)

	if err := r.setupNodeTriggers(); err != nil {
		return err
	}

	ni := r.k8sClient.NodeInformer

	go func() {
		if err := ni.Run(ctx.Done()); err != nil {
			slog.ErrorContext(ctx, "Node informer failed", "error", err)
		}
	}()

	if !ni.WaitForSync(ctx) {
		return errors.New("failed to sync NodeInformer cache")
	}

	ruleSetEvals, rulesets, err := r.prepareEventProcessing(ctx, ds)
	if err != nil {
		return err
	}

	r.ruleSetEvals, r.rulesets = ruleSetEvals, rulesets

	nodes, err := r.nodeStore.Watch(ctx) // checks the CRD and returns after the first list
	if err != nil {
		return fmt.Errorf("failed to watch the NodeHealth objects: %w", err)
	}

	if err := r.resetForCreate(ctx); err != nil {
		return err
	}

	if r.readinessChecker != nil {
		r.readinessChecker.SetLagProvider(nodeStoreReady{})
	}

	slog.InfoContext(ctx, "Reconciling the nodes from their NodeHealth objects")

	return r.loop.Run(ctx, nodes)
}

// setupNodeTriggers sets the Node triggers of a pass (ADR-067: the cordon, the taints or the annotations of
// fault-quarantine change). It keeps the metric and breaker callbacks of database mode. Call it before the Node
// informer runs, so that no callback is nil.
func (r *Reconciler) setupNodeTriggers() error {
	r.SetupNodeInformerCallbacks()

	ni := r.k8sClient.NodeInformer
	ni.SetOnManualUncordonCallback(r.queueEndedSession(informer.ManualChange{Uncordoned: true}))
	ni.SetOnManualUntaintCallback(r.queueEndedSession(informer.ManualChange{Untainted: true}))

	_, err := ni.GetInformer().AddEventHandler(toolscache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj any, isInInitialList bool) {
			if n, ok := obj.(*corev1.Node); ok && !isInInitialList {
				r.loop.Add(n.Name)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			oldNode, okOld := oldObj.(*corev1.Node)
			newNode, okNew := newObj.(*corev1.Node)

			if okOld && okNew && nodeChangeQueuesPass(oldNode, newNode) {
				r.loop.Add(newNode.Name)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("failed to watch the quarantine annotations of nodes: %w", err)
	}

	return nil
}

// nodeChangeQueuesPass reports whether a change of a cached Node queues a pass: the annotations of fault-quarantine
// change, or the cache gets a Node that someone created again with the same name. A relist delivers such a Node as an
// update, and the watch as an add after the start. A pass that ran while the cache held the earlier Node did not see
// the view of the new Node, so it found no work.
func nodeChangeQueuesPass(oldNode, newNode *corev1.Node) bool {
	return oldNode.UID != newNode.UID || !maps.Equal(quarantineAnnotationsOf(oldNode), quarantineAnnotationsOf(newNode))
}

// queueEndedSession returns the informer callback of a manual uncordon or untaint. It queues the node and keeps what
// the informer saw, with the quarantine annotation of the Node of the informer event. So a node that the operator
// cordons again before the pass still ends its session, also after a join. A callback can come after a pass already
// ended that session from a live read of the Node, and after a later session started. It does not end the later
// session, because the record of the cancel or the release raised endedUpTo over each entry that the callback saw.
// seenOnNode gives the exceptions.
func (r *Reconciler) queueEndedSession(seen informer.ManualChange) func(*corev1.Node) error {
	return func(node *corev1.Node) error {
		slog.Info("Queued the node for quarantine cancellation", "node", node.Name)

		seenOn := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		r.pendingCancels.addSeenOn(node.Name, seen, &seenOn)
		r.loop.Add(node.Name)

		return nil
	}
}

// nodeStoreReady is the readiness of Kubernetes mode. runNodeStoreLoop sets it after the NodeHealth cache syncs and the
// CREATE reset ends.
type nodeStoreReady struct{}

// LagState returns zero times, because a watch of NodeHealth objects has no lag to report.
func (nodeStoreReady) LagState() (lastEmptyBatch, lastEventRead time.Time) {
	return time.Time{}, time.Time{}
}

// reconcileNode runs one pass for a node (ADR-067, "The passes"). The pass starts its own trace, because a view has no
// trace ID. A pass that finds the NodeHealth object changed runs again after viewChangedRequeue, with no backoff and no
// error count.
func (r *Reconciler) reconcileNode(ctx context.Context, name string) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, cancelAttemptTimeout)
	defer cancel()

	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.reconcile_node")
	defer span.End()

	span.SetAttributes(attribute.String("fault_quarantine.node_name", name))

	err := r.reconcile(ctx, name)
	if errors.Is(err, datastore.ErrViewChanged) || errors.Is(err, informer.ErrNodeReplaced) {
		slog.DebugContext(ctx, "The NodeHealth object or the Node changed during the pass", "node", name, "error", err)

		return viewChangedRequeue, nil
	}

	if err != nil {
		tracing.RecordError(span, err)
	}

	return 0, err
}

// reconcile runs the three steps of a pass (ADR-067, "The passes"). Step 1 compares the Node with the records. Step 2
// quarantines the open faults that a rule matches. Step 3 releases the faults that cleared.
func (r *Reconciler) reconcile(ctx context.Context, name string) error {
	p, err := r.planPass(ctx, name)
	if p == nil {
		return err
	}

	// Each Node update of the pass changes only the Node of the plan, also on a retry after a conflict.
	ctx = informer.WithNodeUID(ctx, p.uid)

	if done, err := r.runStep1(ctx, name, p); done || err != nil {
		return err
	}

	r.pendingCancels.removeIfUnchanged(name, p.pending) // no cancel is owed

	return r.runSteps2And3(ctx, name, p)
}

// runSteps2And3 runs step 2 and then step 3 of a pass (ADR-067, "The passes"). Both wait while the circuit breaker is
// tripped, and after a rule error that a retry can fix.
func (r *Reconciler) runSteps2And3(ctx context.Context, name string, p *plan) error {
	if p.ruleErr != nil {
		return p.ruleErr // a later pass applies every action of the fault together
	}

	if len(p.matches) == 0 && !p.release {
		return nil
	}

	if stop, err := r.breakerStops(ctx); stop {
		return err
	}

	if len(p.matches) > 0 {
		if err := r.quarantineFaults(ctx, name, p); err != nil {
			return err
		}
	}

	if !p.release {
		return nil
	}

	return r.releaseClearedFaults(ctx, p.v, name)
}

// plan is what one pass decides from one Node and one view (ADR-067, "The passes").
type plan struct {
	// uid is the UID of the Node of the plan.
	uid types.UID
	// v is the view of the NodeHealth object of this Node. It is nil when the node has no such object.
	v *datastore.NodeView
	// annotations are the quarantine annotations of the Node.
	annotations map[string]string
	// held is the parsed quarantine annotation. It is nil when the annotation is empty or cannot be parsed.
	held  *healthEventsAnnotation.HealthEventsAnnotationMap
	step1 step1Decision
	// candidates are the open faults that step 2 evaluates, in the order of the object.
	candidates []*protos.HealthEvent
	// release is true when a key of held has evidence that its fault cleared.
	release bool
	// matches are the candidates that a rule matches. ruleErr is a rule error that a retry can fix.
	matches []*protos.HealthEvent
	ruleErr error
	// pending is the entry of pendingCancels that the plan read. The pass removes the entry only while no informer
	// callback changed it after this read. So an uncordon or an untaint during the pass stays for the next pass. This
	// includes a callback during the record of a release, because another fault-quarantine pod can start a session in
	// that time. A late callback can report a change that a pass already handled, and its entry stays too. The entry
	// counts only on the session that the informer saw the change on (seenOnNode), so a late callback of a session that
	// ended does not end a later session.
	pending pendingSessionEnd
}

// idle reports whether the plan has no work: no rule of step 1, no match, no rule error and no key with evidence.
// Such a pass writes nothing (ADR-067: "A pass that finds no work to do writes nothing").
func (p *plan) idle() bool {
	return p.step1.rule == ruleNone && len(p.matches) == 0 && p.ruleErr == nil && !p.release
}

// planPass reads the Node and the view, and plans the pass. It returns nil when the pass has no work and read no entry
// of pendingCancels, so a pass for an open fault that no rule matches reads only caches. Any other pass plans again on
// the Node from the API server, as ADR-067 step 1 asks. So every decision outside a Node update uses one snapshot of
// the Node. The cached Node can be older than the Node on which the informer saw an uncordon or an untaint, so a plan
// on the cached Node never drops an entry.
func (r *Reconciler) planPass(ctx context.Context, name string) (*plan, error) {
	node, live, err := r.nodeForPass(ctx, name)
	if node == nil {
		return nil, err
	}

	v, err := r.nodeStore.View(ctx, name)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("unmarshal_error").Inc()

		return nil, fmt.Errorf("failed to read the NodeHealth object of node %s: %w", name, err)
	}

	p, err := r.newPlan(node, v)
	if err != nil { // a pass counts a parse error once, on its first plan
		slog.Error("Failed to parse the quarantine annotation", "node", name, "error", err)
		metrics.ProcessingErrors.WithLabelValues("get_node_annotations_error").Inc()
	}

	p.matches, p.ruleErr = r.matchingFaults(ctx, p.candidates)

	if p.idle() && p.pending == (pendingSessionEnd{}) {
		return nil, nil
	}

	if live {
		return &p, nil
	}

	return r.replanOnLiveNode(ctx, name, v, p)
}

// nodeForPass returns the Node from the cache. It reads a Node that the cache does not have yet, such as a new Node,
// from the API server (ADR-067 step 1). live reports that read. It returns nil and no error for a Node that is gone.
func (r *Reconciler) nodeForPass(ctx context.Context, name string) (node *corev1.Node, live bool, err error) {
	node, err = r.k8sClient.NodeInformer.GetNode(name)
	if err == nil {
		return node, false, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	read, _ := r.pendingCancels.get(name) // no plan read the entry yet
	node, err = r.liveNode(ctx, name, read)

	return node, true, err
}

// liveNode reads the Node from the API server. It returns nil and no error for a Node that is gone. Then it removes
// read from pendingCancels, unless an add changed the entry after the read. The garbage collector deletes the
// NodeHealth object with the Node.
func (r *Reconciler) liveNode(ctx context.Context, name string, read pendingSessionEnd) (*corev1.Node, error) {
	node, err := r.k8sClient.NodeInformer.GetNodeDirect(ctx, name)
	if apierrors.IsNotFound(err) {
		r.pendingCancels.removeIfUnchanged(name, read)

		return nil, nil
	}

	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("get_node_error").Inc()

		return nil, fmt.Errorf("failed to read node %s: %w", name, err)
	}

	return node, nil
}

// replanOnLiveNode plans the pass again on the Node from the API server. Both plans use one view, so they share the
// events of the faults. The rules run again only when the live annotation changes the candidates. The rules read Node
// labels from the cache in any case, so the same candidates give the same matches.
func (r *Reconciler) replanOnLiveNode(
	ctx context.Context, name string, v *datastore.NodeView, cached plan,
) (*plan, error) {
	node, err := r.liveNode(ctx, name, cached.pending)
	if node == nil {
		return nil, err
	}

	p, _ := r.newPlan(node, v) // planPass counts a parse error once, on the first plan of the pass
	p.matches, p.ruleErr = cached.matches, cached.ruleErr

	if cached.ruleErr == nil && !slices.Equal(p.candidates, cached.candidates) {
		p.matches, p.ruleErr = r.matchingFaults(ctx, p.candidates)
	}

	return &p, nil
}

// newPlan decides the pass from the Node and the view, with no API call. It treats the view of an earlier Node with the
// same name as no view (ADR-067, "The NodeHealth object"). It returns an error when it cannot parse the quarantine
// annotation, and then the plan holds no key. Step 1 can still cancel. A Node update of step 2 fails on the same
// annotation, so the node stays quarantined.
func (r *Reconciler) newPlan(node *corev1.Node, view *datastore.NodeView) (plan, error) {
	p := plan{uid: node.UID, v: ownView(view, node), annotations: quarantineAnnotationsOf(node)}
	p.pending, _ = r.pendingCancels.get(node.Name) // before endedSession reads the entry

	value := p.annotations[common.QuarantineHealthEventAnnotationKey]
	annotated := !isEmptyHealthEventAnnotation(value)

	var err error
	if annotated {
		p.held, err = informer.ParseHealthEventsAnnotation(value)
	}

	p.step1 = decideStep1(node, p.v, p.held, annotated, r.endedSession(node, p.v))
	p.candidates = candidatesOf(p.v, p.held, r.forceAddsCordon(node))
	p.release = releasable(p.v, p.held)

	return p, err
}

// ownView returns v when it is the view of the NodeHealth object of node. It returns nil for the view of an earlier
// Node with the same name, or of an object with no owner (ADR-067, "The NodeHealth object").
func ownView(v *datastore.NodeView, node *corev1.Node) *datastore.NodeView {
	if v == nil || v.NodeUID == "" || v.NodeUID != string(node.UID) {
		return nil
	}

	return v
}

// step1Rule is a rule of step 1 of a pass (ADR-067 step 1).
type step1Rule int

const (
	// ruleNone means that the Node and the records agree.
	ruleNone step1Rule = iota
	// ruleCancel means that the quarantine ended: record Cancelled unless it is recorded, then remove the annotations.
	ruleCancel
	// ruleRecordStart means that the annotation is on the Node, but no session holds the node.
	ruleRecordStart
	// ruleRecordRelease means that a session holds the node, but the annotation is gone.
	ruleRecordRelease
)

// step1Decision is the rule of step 1 that a pass applies.
type step1Decision struct {
	rule step1Rule
	// record is true when a cancel is not recorded for this annotation yet (ruleCancel).
	record bool
	// change is what ended the quarantine, which selects the cleanup (ruleCancel).
	change informer.ManualChange
	// dryRun is true when the annotation is from dry run (ruleRecordStart).
	dryRun bool
}

// decideStep1 returns the first rule of step 1 that applies (ADR-067 step 1). ended is what ended the quarantine: the
// dry-run marker, the cordon and the taints of the annotations, and what the informer saw. With no object of this
// Node, a cancel only cleans. It also only cleans when the object has no session, the annotation has no entry of the
// object and holds no open fault of it. The other rules then do nothing.
func decideStep1(
	n *corev1.Node, v *datastore.NodeView, held *healthEventsAnnotation.HealthEventsAnnotationMap,
	annotated bool, ended informer.ManualChange,
) step1Decision {
	var s *datastore.QuarantineStatus
	if v != nil {
		s = v.Quarantine
	}

	if !annotated {
		if s.Holds() {
			return step1Decision{rule: ruleRecordRelease}
		}

		return step1Decision{}
	}

	newest := newestOwnSeq(held, v)
	covered := coveredSeq(newest, held, v)
	cancelled := cancelRecorded(s, covered)
	_, marker := n.Annotations[common.QuarantineHealthEventDryRunAnnotationKey]

	switch {
	case ended != (informer.ManualChange{}):
		return step1Decision{rule: ruleCancel, record: (covered > 0 || s.Holds()) && !cancelled, change: ended}
	case cancelled:
		// The cancel is recorded, but a crash stopped its cleanup. The operator can have cordoned the node again.
		return step1Decision{rule: ruleCancel, change: informer.ManualChange{DryRun: marker, Uncordoned: !marker}}
	case newest > 0 && !s.Holds():
		return step1Decision{rule: ruleRecordStart, dryRun: marker}
	}

	return step1Decision{}
}

// coveredSeq returns the seq that a cancel of the annotation covers: newest, the largest seq of the entries of this
// object, when there is one. An annotation with no entry of this object, as after a switch from database mode, can
// still hold open faults of the object. Then it is the largest seq of these faults, so that a cancel records Cancelled
// and the faults count only from their next report (ADR-067 safety rule "Uncordons and untaints by someone else").
// Without the record, the next pass quarantines the node again.
func coveredSeq(
	newest datastore.OrderKey, held *healthEventsAnnotation.HealthEventsAnnotationMap, v *datastore.NodeView,
) datastore.OrderKey {
	if newest > 0 || held == nil || v == nil {
		return newest
	}

	var covered datastore.OrderKey

	for _, fault := range v.Faults {
		if held.HoldsOpenFault(v.ID, int64(fault.Order), fault.Event) {
			covered = max(covered, fault.Order)
		}
	}

	return covered
}

// cancelRecorded reports whether the section records a cancel of the annotation (ADR-067 step 1). newest is the
// largest seq of the entries of this object in the annotation. With no such entry, it is the largest seq of the open
// faults that the annotation holds. The cancel set reportAgainUpTo to the Latest of its view, and a later session
// starts only from faults above it.
func cancelRecorded(s *datastore.QuarantineStatus, newest datastore.OrderKey) bool {
	return newest > 0 && s != nil && s.State == datastore.QuarantineStateCancelled && s.ReportAgainUpTo >= newest
}

// runStep1 applies the rule of step 1 (ADR-067 step 1). A cancel ends the pass. A record of a start or a release
// updates p.v, so the pass continues with steps 2 and 3.
func (r *Reconciler) runStep1(ctx context.Context, name string, p *plan) (done bool, err error) {
	switch p.step1.rule {
	case ruleCancel:
		return true, r.cancelSession(ctx, name, p)
	case ruleRecordStart:
		slog.InfoContext(ctx, "The quarantine annotation has no session, recording its start", "node", name)

		q := datastore.Quarantine{DryRun: p.step1.dryRun}
		if err := recorded(r.nodeStore.RecordQuarantine(ctx, p.v, q), name, "the quarantine"); err != nil {
			return false, err
		}

		// A start whose Node update lost its reply counted no metric, because the retry of the update found the
		// annotation. A crash gets the gauge from the start of fault-quarantine, so the second Set changes nothing.
		if !q.DryRun {
			metrics.CurrentQuarantinedNodes.WithLabelValues(name).Set(1)
		}

		return false, nil
	case ruleRecordRelease:
		slog.InfoContext(ctx, "The quarantine annotation is gone, recording the release", "node", name)

		return false, recorded(r.nodeStore.RecordRelease(ctx, p.v, datastore.Release{}), name, "the release")
	case ruleNone:
	}

	return false, nil
}

// cancelSession ends a quarantine that someone else ended (ADR-067 step 1 and safety rule "Uncordons and untaints by
// someone else"). It records Cancelled with a report-again request first, unless the cancel is recorded. Then it
// removes the annotations of fault-quarantine as database mode does, so the taints and the rule labels stay.
func (r *Reconciler) cancelSession(ctx context.Context, name string, p *plan) error {
	if p.step1.record {
		release := datastore.Release{Cancelled: true}

		if err := recorded(r.nodeStore.RecordRelease(ctx, p.v, release), name, "the cancel"); err != nil {
			return err
		}
	}

	if _, err := r.cleanEndedSession(ctx, name, p.annotations, p.step1.change); err != nil {
		return err
	}

	r.pendingCancels.removeIfUnchanged(name, p.pending)

	return nil
}

// matchingFaults returns the candidates that a rule set matches or that set quarantineOverrides.force, in the order of
// the object (ADR-067 step 2). It writes no Info log and counts no evaluation, because each pass evaluates an
// unmatched fault again. It returns an error that a retry can fix. The pass then applies nothing in steps 2 and 3, so
// a later pass applies every action of the fault together.
func (r *Reconciler) matchingFaults(
	ctx context.Context, candidates []*protos.HealthEvent,
) ([]*protos.HealthEvent, error) {
	var matches []*protos.HealthEvent

	for _, event := range candidates {
		if r.isForceQuarantine(event) {
			matches = append(matches, event)

			continue
		}

		matched, err := r.eventMatchesAnyRule(ctx, event, r.ruleSetEvals)
		if err != nil {
			slog.ErrorContext(ctx, "Rule evaluation failed", "node", event.GetNodeName(), "check", event.GetCheckName(),
				"error", err)
			metrics.ProcessingErrors.WithLabelValues("ruleset_evaluation_error").Inc()

			if !coldstart.IsPermanentError(err) {
				return nil, fmt.Errorf("failed to evaluate the rule sets for node %s: %w", event.GetNodeName(), err)
			}
		}

		if matched {
			matches = append(matches, event)
		}
	}

	return matches, nil
}

// match is a fault that step 2 applies, with the actions of the rule sets that match it.
type match struct {
	event   *protos.HealthEvent
	actions sessionActionUpdate
	// newer reports whether an entry of the annotation is an entry of the object that is at least as new as the fault.
	// The join keeps the key of such an entry, as candidatesOf does. It is nil when the event ID is not of the object.
	newer func(entry *protos.HealthEvent) bool
}

// stepTwo is what the Node updates of step 2 applied: the fault that started a session, if any, and each join.
type stepTwo struct {
	started *protos.HealthEvent
	start   sessionActionUpdate
	joins   []sessionActionUpdate
}

// quarantineFaults runs step 2 for the faults that a rule matches (ADR-067 step 2). It applies them to the Node in one
// update. Then it records the start of a session when the update started one, as ADR-067 orders: Node first, record
// second. A failed update ends the pass, so this pass releases nothing (ADR-067 safety rules).
//
// Before the update, it reads the object again, as step 3 does before a release. Thus a view whose faults cleared
// quarantines nothing. The TTL controller deletes an object only after it stays unchanged for the idle time, at least
// one minute, and the pass ends within cancelAttemptTimeout. So the delete cannot come between the update and the
// record.
func (r *Reconciler) quarantineFaults(ctx context.Context, name string, p *plan) error {
	matches, err := r.matchActions(ctx, p.v, p.matches)
	if err != nil {
		return err
	}

	if err := r.nodeStore.Recheck(ctx, p.v); err != nil {
		if !errors.Is(err, datastore.ErrViewChanged) {
			metrics.ProcessingErrors.WithLabelValues("unmarshal_error").Inc() // as a failed View
		}

		return fmt.Errorf("failed to read the NodeHealth object of node %s before the quarantine: %w", name, err)
	}

	res, err := r.applyMatches(ctx, name, matches, p)
	if isRefusedContent(err) && len(matches) > 1 {
		res, err = r.applyEachMatch(ctx, name, matches)
	}

	r.countStepTwo(name, res)

	if err != nil {
		countProcessingError(err, "taint_and_cordon_error") // not for a new Node with the same name

		return fmt.Errorf("failed to quarantine the open faults of node %s: %w", name, err)
	}

	if res.started == nil {
		return nil
	}

	return recorded(r.nodeStore.RecordQuarantine(ctx, p.v, datastore.Quarantine{DryRun: r.config.DryRun}),
		name, "the quarantine")
}

// matchActions evaluates the rule sets for each matching fault of v and returns the actions of each. It returns an
// error that a retry can fix before any Node update, so a later pass applies every action of the fault together.
func (r *Reconciler) matchActions(
	ctx context.Context, v *datastore.NodeView, faults []*protos.HealthEvent,
) ([]match, error) {
	matches := make([]match, 0, len(faults))

	for _, event := range faults {
		actions, err := r.evaluateSessionActions(ctx, event, r.ruleSetEvals, r.rulesets)
		if err != nil && !coldstart.IsPermanentError(err) {
			return nil, fmt.Errorf("failed to evaluate the rule sets for node %s: %w", event.GetNodeName(), err)
		}

		m := match{event: event, actions: actions}
		if seq, ok := ownSeq(event.GetId(), v.ID); ok {
			m.newer = healthEventsAnnotation.AtLeastAsNew(v.ID, int64(seq))
		}

		matches = append(matches, m)
	}

	return matches, nil
}

// applyMatches applies the matching faults to the Node in one update, in the order of the object (ADR-067 step 2). On
// the Node that the patcher holds, the first fault starts a session when the Node has no quarantine, and each other
// fault joins it. One update holds every change, so a crash cannot leave a fault in the annotation without its
// actions. It returns what it applied, and nothing when the update failed. The patch carries the resourceVersion of
// the Node that the mutator saw (VersionEachPatch), so the mutator decides each start and join again on a Node that
// changed after that copy. The faults are of the Node of the plan (ADR-067, "The NodeHealth object"), so the update
// stops with ErrNodeReplaced on a Node that someone created again with the same name (WithNodeUID).
//
// Known limit: each join parses and writes the whole annotation. So a pass with n matching faults does JSON work in the
// order of n squared. A conflict runs the mutator again. A full failure of an HGX node is 235 faults and a 121 KB
// annotation. If this shows in CPU profiles, parse the annotation once for each run of the mutator.
func (r *Reconciler) applyMatches(
	ctx context.Context, name string, matches []match, p *plan,
) (stepTwo, error) {
	var res stepTwo

	err := r.k8sClient.UpdateNode(ctx, name, func(n *corev1.Node) error {
		res = stepTwo{} // the patcher runs the mutator again after a conflict

		for _, m := range matches {
			if isEmptyHealthEventAnnotation(n.Annotations[common.QuarantineHealthEventAnnotationKey]) {
				start, ok, err := r.startOnNode(ctx, n, m)
				if err != nil {
					return err
				}

				if ok {
					res.started, res.start = m.event, start
				}

				continue
			}

			join, err := r.joinOnNode(ctx, n, m)
			if err != nil {
				return err
			}

			res.joins = append(res.joins, join)
		}

		// Old and new keys together can exceed the Node annotation limit, and the cache omits
		// unrelated annotations. Reclaim proven clears in the same patch as the complete batch.
		// A failed patch or a per-fault retry clears nothing. Step 3 still owns the last key.
		if p != nil && p.release {
			_, err := removeClearedKeys(n, removable(p.v))

			return err
		}

		return nil
	})
	if err != nil {
		return stepTwo{}, err
	}

	return res, nil
}

// applyEachMatch applies each match in its own Node update. quarantineFaults calls it after the API server or an
// admission webhook refused the content of the update with all matches. So a fault whose labels the API server refuses
// does not hold back the other faults of the node. It returns what the updates that succeeded applied.
func (r *Reconciler) applyEachMatch(ctx context.Context, name string, matches []match) (stepTwo, error) {
	var (
		res  stepTwo
		errs []error
	)

	for _, m := range matches {
		one, err := r.applyMatches(ctx, name, []match{m}, nil)
		if err != nil {
			errs = append(errs, err)

			continue
		}

		if one.started != nil {
			res.started, res.start = one.started, one.start
		}

		res.joins = append(res.joins, one.joins...)
	}

	return res, errors.Join(errs...)
}

// isRefusedContent reports whether the API server or an admission webhook refused the content of a Node update: 422,
// 400 or 403. Such a refusal can be for one fault only. Other errors are the same for every fault, so they get no
// update for each fault.
func isRefusedContent(err error) bool {
	return apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) || apierrors.IsForbidden(err)
}

// startOnNode applies the start of a quarantine to n with the builders of the fresh path of database mode (ADR-067
// step 2). It also removes the markers of an earlier manual uncordon or untaint. Database mode removes them in other
// patches.
func (r *Reconciler) startOnNode(ctx context.Context, n *corev1.Node, m match) (sessionActionUpdate, bool, error) {
	start, ok := r.buildQuarantineStart(ctx, n, m.actions)
	if !ok {
		return start, false, nil
	}

	// As in database mode, the breaker counts before the update. The window counts each node once, so a second run
	// of the mutator adds nothing.
	r.recordCordonEventInCircuitBreaker(&model.HealthEventWithStatus{HealthEvent: m.event})

	added, err := r.addQuarantineAnnotations(ctx, start.annotations, m.event)
	if err != nil || !added {
		return start, false, err
	}

	delete(n.Annotations, common.QuarantinedNodeUncordonedManuallyAnnotationKey)
	delete(n.Annotations, common.QuarantinedNodeIsUntaintedManuallyAnnotationKey)

	_, err = r.k8sClient.QuarantineNode(ctx, n, start.taints, start.cordon, start.annotations, start.labels)

	return start, err == nil, err
}

// joinOnNode adds the fault to the quarantine on n and applies the actions that its rules add (ADR-067 step 2).
// Database mode does the same in two patches, with handleUnhealthyEventOnQuarantinedNode.
func (r *Reconciler) joinOnNode(ctx context.Context, n *corev1.Node, m match) (sessionActionUpdate, error) {
	if err := r.addEventToNodeAnnotation(ctx, n, m.event, m.newer); err != nil {
		return sessionActionUpdate{}, err
	}

	update, err := r.buildSessionActionUpdate(ctx, n, m.actions)
	if err != nil || update.isEmpty() {
		return update, err
	}

	if update.cordon {
		r.recordCordonEventInCircuitBreaker(&model.HealthEventWithStatus{HealthEvent: m.event})
	}

	_, err = r.k8sClient.QuarantineNode(ctx, n, update.taints, update.cordon, update.annotations, update.labels)

	return update, err
}

// countStepTwo counts what step 2 applied, with the metrics of database mode (ADR-067 keeps the metrics of the
// Node updates). The quarantine duration of a start counts from the generatedTimestamp of its fault.
func (r *Reconciler) countStepTwo(name string, res stepTwo) {
	if res.started != nil {
		r.updateQuarantineMetrics(name, res.start.taints, res.start.appliedLabels, res.start.cordon)

		quarantined := model.Quarantined
		eventwatcher.EmitNodeQuarantineDuration(&quarantined, &model.HealthEventWithStatus{HealthEvent: res.started})
	}

	for _, join := range res.joins {
		r.updateSessionActionMetrics(join)
	}
}

// releaseClearedFaults runs step 3 (ADR-067 step 3 and "How faults clear"). It removes each key that removable accepts.
// When no key is left, it releases the node as database mode does. The last key stays until the release succeeds, as
// removeEventFromAnnotation does. Before the release, it reads the NodeHealth object from the API server, because the
// cache can lag a write of the platform connector that opened a fault again. Such a write keeps the node cordoned, and
// the next pass decides again. After the release, it records Released, which raises endedUpTo to the Latest of v. A
// late uncordon of the session then finds each entry of the session at or below endedUpTo, also in another
// fault-quarantine pod (seenOnNode). The record keeps reportAgainUpTo, so each later pass evaluates the open faults
// that no rule matches again. When the record fails, for example on a conflict with a write of node-drainer, step 1 of
// the next pass records Released, which raises endedUpTo too.
//
// Known limit: a fault that opens again after that read and before the uncordon still gets the uncordon. The next pass
// cordons the node again, and the drain of the new session evicts what landed on the node. The release update also
// removes the annotation by its key, and does not compare the value with the annotation on which the removal found no
// key left. During a rollout, it can then remove a key that a second fault-quarantine pod joined after that read, and
// the next pass quarantines the node again. Database mode has both races. The upgrade is a check of the annotation
// value in the release update.
func (r *Reconciler) releaseClearedFaults(ctx context.Context, v *datastore.NodeView, name string) error {
	remove := removable(v)

	var (
		empty       bool
		annotations map[string]string
	)

	err := r.k8sClient.UpdateNode(ctx, name, func(n *corev1.Node) error {
		annotations = quarantineAnnotationsOf(n)

		var err error

		empty, err = removeClearedKeys(n, remove)

		return err
	})
	if err != nil {
		// As in database mode, a failed removal of some keys counts no error type.
		return fmt.Errorf("failed to remove the cleared faults of node %s: %w", name, err)
	}

	if !empty {
		return nil
	}

	if err := r.nodeStore.Recheck(ctx, v); err != nil {
		if !errors.Is(err, datastore.ErrViewChanged) {
			metrics.ProcessingErrors.WithLabelValues("unmarshal_error").Inc() // as a failed View
		}

		return fmt.Errorf("failed to read the NodeHealth object of node %s before the release: %w", name, err)
	}

	if _, err := r.performUncordon(ctx, &protos.HealthEvent{NodeName: name}, annotations); err != nil {
		countProcessingError(err, "uncordon_error")

		return fmt.Errorf("failed to release node %s: %w", name, err)
	}

	emitRemediationDurations(name, annotations, v)

	return recorded(r.nodeStore.RecordRelease(ctx, v, datastore.Release{}), name, "the release")
}

// countProcessingError counts errType for err, but not for a Node that someone created again with the same name. A pass
// of Kubernetes mode then only stops and runs again (informer.ErrNodeReplaced). Database mode never gets that error.
func countProcessingError(err error, errType string) {
	if !errors.Is(err, informer.ErrNodeReplaced) {
		metrics.ProcessingErrors.WithLabelValues(errType).Inc()
	}
}

// removeClearedKeys removes from the quarantine annotation of n each key that remove accepts (ADR-067 step 3). It
// reports whether no key is left. Then n keeps the last key, because the release removes it in the same Node update as
// the cordon.
func removeClearedKeys(
	n *corev1.Node, remove func(healthEventsAnnotation.HealthEventKey, *protos.HealthEvent) bool,
) (bool, error) {
	value := n.Annotations[common.QuarantineHealthEventAnnotationKey]
	if isEmptyHealthEventAnnotation(value) {
		return false, nil // another update released the node, and step 1 of the next pass records it
	}

	held, err := informer.ParseHealthEventsAnnotation(value)
	if err != nil {
		return false, fmt.Errorf("failed to parse the quarantine annotation of node %s: %w", n.Name, err)
	}

	if held.RemoveIf(remove) == 0 {
		return false, nil
	}

	if held.IsEmpty() {
		return true, nil
	}

	data, err := json.Marshal(held)
	if err != nil {
		return false, fmt.Errorf("failed to marshal health events after removal: %w", err)
	}

	n.Annotations[common.QuarantineHealthEventAnnotationKey] = string(data)

	return false, nil
}

// emitRemediationDurations observes the remediation duration of each fault of a released annotation, as database mode
// does at a release. The drain times come from the first Succeeded drain record of the session (ADR-067, "Times").
func emitRemediationDurations(name string, annotations map[string]string, v *datastore.NodeView) {
	held, err := informer.ParseHealthEventsAnnotation(annotations[common.QuarantineHealthEventAnnotationKey])
	if err != nil {
		slog.Warn("Failed to parse the released quarantine annotation", "node", name, "error", err)

		return
	}

	started, finished := drainTimes(v)
	seen := make(map[string]bool, len(held.Events))

	for _, event := range held.Events {
		if seen[event.GetId()] || event.GetGeneratedTimestamp() == nil {
			continue
		}

		seen[event.GetId()] = true

		eventwatcher.EmitRemediationDuration(name, event.GetRecommendedAction().String(),
			event.GetGeneratedTimestamp().AsTime(), started, finished)
	}
}

// drainTimes returns the start and the end of the first Succeeded drain record of the session that holds the node, or
// nil. They take the place of the quarantine and drain finish times of database mode (ADR-067, "Times").
func drainTimes(v *datastore.NodeView) (started, finished *time.Time) {
	if v.Drain == nil || v.Quarantine == nil || v.Drain.Session != v.Quarantine.Session {
		return nil, nil
	}

	for _, d := range v.Drain.Drains {
		if d.State == datastore.RecordStateSucceeded {
			return &d.StartedAt, &d.FinishedAt
		}
	}

	return nil, nil
}

// breakerStops reports whether steps 2 and 3 wait (ADR-067 safety rule "Circuit breaker"). They wait when the breaker
// is tripped, or when its state cannot be read, which fails closed. It is false in dry run and with the breaker off.
// A tripped breaker gets no requeue, because a reset restarts the module, and the first list of Watch then queues
// every node.
func (r *Reconciler) breakerStops(ctx context.Context) (bool, error) {
	if !r.breakerActive() {
		return false, nil
	}

	tripped, err := r.cb.IsTripped(ctx)
	if err != nil {
		return true, fmt.Errorf("check circuit breaker state: %w", err)
	}

	if tripped {
		slog.ErrorContext(ctx, "Circuit breaker TRIPPED. Steps 2 and 3 of each pass wait until the breaker is reset - "+
			"reset procedure: docs/runbooks/circuit-breaker.md.")
	}

	return tripped, nil
}

// resetForCreate consumes a CREATE cursor of the circuit breaker (ADR-067 safety rule "Circuit breaker", ADR-022). Each
// node that fault-quarantine does not quarantine then counts its open faults only from their next report. It runs
// after both caches sync and before the first pass. Dry run and a disabled breaker never consume the cursor, as today.
//
// Known limit: a crash during the sweep leaves the cursor at CREATE. The next start sweeps again with newer write
// numbers, so a fault that opened between the two starts counts only from its next report. Store the cut of each node
// in the breaker ConfigMap if this matters.
func (r *Reconciler) resetForCreate(ctx context.Context) error {
	if !r.breakerActive() {
		return nil
	}

	mode, err := r.cb.GetCursorMode(ctx)
	if err != nil {
		return fmt.Errorf("failed to read cursor mode: %w", err)
	}

	if mode != breaker.CursorModeCreate {
		return nil
	}

	nodes, err := r.k8sClient.NodeInformer.ListNodes()
	if err != nil {
		return fmt.Errorf("failed to list the nodes for the CREATE reset: %w", err)
	}

	slog.InfoContext(ctx, "Circuit breaker cursor is CREATE, asking for a new report of the open faults")

	for _, node := range nodes {
		if !isEmptyHealthEventAnnotation(node.Annotations[common.QuarantineHealthEventAnnotationKey]) {
			continue // fault-quarantine quarantines the node, so its session stays
		}

		if err := r.requestReportAgain(ctx, node); err != nil {
			return err
		}
	}

	return r.cb.SetCursorMode(ctx, breaker.CursorModeResume)
}

// requestReportAgain sets the report-again request of the node to the Latest of its first view. After ErrViewChanged,
// it waits until the cache shows a newer version of the same object, and writes the same value on it. So a fault that
// opened after the reset still counts. A write on the version that got the conflict gets it again, so the poll writes
// only on a new version.
func (r *Reconciler) requestReportAgain(ctx context.Context, node *corev1.Node) error {
	ctx, cancel := context.WithTimeout(ctx, cancelAttemptTimeout)
	defer cancel()

	first, err := r.nodeStore.View(ctx, node.Name)
	if err != nil {
		return fmt.Errorf("failed to read the NodeHealth object of node %s: %w", node.Name, err)
	}

	if first = ownView(first, node); first == nil || len(first.Faults) == 0 {
		return nil
	}

	stale := "" // the version of the last view that got ErrViewChanged

	err = wait.PollUntilContextCancel(ctx, reportAgainPollInterval, true, func(ctx context.Context) (bool, error) {
		v, err := r.nodeStore.View(ctx, node.Name)
		if err != nil {
			return false, err
		}

		if v = ownView(v, node); v == nil || v.ID != first.ID {
			return true, nil // a new object holds no fault of the reset
		}

		if v.Version == stale {
			return false, nil // the cache does not show the change yet
		}

		err = r.nodeStore.RequestReportAgain(ctx, v, first.Latest)
		if errors.Is(err, datastore.ErrViewChanged) {
			stale = v.Version

			return false, nil
		}

		return err == nil, err
	})
	if err != nil {
		return fmt.Errorf("failed to request a report again for node %s: %w", node.Name, err)
	}

	return nil
}

// ownSeq returns the seq of an event ID of the object id (ADR-067, "The input of the decision code"). Such an ID is the
// UID of the object, a dash and the seq. An ID of another object, of a database, or with no number after the dash has
// none.
func ownSeq(eventID, id string) (datastore.OrderKey, bool) {
	rest, ok := strings.CutPrefix(eventID, id+"-")
	if id == "" || !ok {
		return 0, false
	}

	seq, err := strconv.ParseInt(rest, 10, 64)

	return datastore.OrderKey(seq), err == nil && seq > 0
}

// newestOwnSeq returns the largest seq of the entries of held that are of the object of v, or 0 when there is none.
// Step 1 compares it with the records, and records nothing for an annotation with no entry of this object (ADR-067
// step 1).
func newestOwnSeq(held *healthEventsAnnotation.HealthEventsAnnotationMap, v *datastore.NodeView) datastore.OrderKey {
	if held == nil || v == nil {
		return 0
	}

	var newest datastore.OrderKey

	for _, entry := range held.Events {
		if seq, ok := ownSeq(entry.GetId(), v.ID); ok {
			newest = max(newest, seq)
		}
	}

	return newest
}

// candidatesOf returns the open faults that step 2 evaluates, in the order of the object (ADR-067 step 2). These are
// the faults above reportAgainUpTo that held does not hold. An entry of this object that is at least as new as the
// fault holds its key, also with another action. So two open faults that share a key never take the entry from each
// other in each pass. An older entry with another action does not hold the key, so a changed action replaces the
// entry. When forceCordons is true, a fault that sets quarantineOverrides.force is a candidate also when held holds
// it (see forceAddsCordon).
func candidatesOf(
	v *datastore.NodeView, held *healthEventsAnnotation.HealthEventsAnnotationMap, forceCordons bool,
) []*protos.HealthEvent {
	if v == nil {
		return nil
	}

	var upTo datastore.OrderKey
	if v.Quarantine != nil {
		upTo = v.Quarantine.ReportAgainUpTo
	}

	var found []*protos.HealthEvent

	for _, fault := range v.Faults {
		if fault.Order <= upTo {
			continue
		}

		forced := forceCordons && fault.Event.GetQuarantineOverrides().GetForce()
		if forced || !held.HoldsOpenFault(v.ID, int64(fault.Order), fault.Event) {
			found = append(found, fault.Event)
		}
	}

	return found
}

// forceAddsCordon reports whether a forced fault that the quarantine annotation of node holds still has work. The
// connector writes a fault again when only its force flag changes. In database mode, the health event of such a fault
// adds the cordon to a quarantine that has none, and so does a join here. The fault has work while the quarantine has
// no cordon and a join can record one. In dry run, a join records actions only on a quarantine from dry run, as in
// buildSessionActionUpdate. So the fault stops being a candidate when a join records the cordon.
func (r *Reconciler) forceAddsCordon(node *corev1.Node) bool {
	_, dryRunSession := node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey]
	cordoned := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] ==
		common.QuarantineHealthEventIsCordonedAnnotationValueTrue

	return !cordoned && (!r.config.DryRun || dryRunSession)
}

// releasable reports whether a key of held has evidence that its fault cleared (ADR-067 step 3).
func releasable(v *datastore.NodeView, held *healthEventsAnnotation.HealthEventsAnnotationMap) bool {
	if v == nil || held == nil {
		return false
	}

	remove := removable(v)

	for key, entry := range held.Events {
		if remove(key, entry) {
			return true
		}
	}

	return false
}

// removable returns the test for a key that step 3 removes (ADR-067 safety rule "Release only on evidence"). No open
// fault of the view has the key, and the view proves that the fault of its entry cleared. Every open fault counts,
// also a fault at or below reportAgainUpTo.
func removable(v *datastore.NodeView) func(healthEventsAnnotation.HealthEventKey, *protos.HealthEvent) bool {
	open := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	for _, fault := range v.Faults {
		open.AddOrUpdateEvent(fault.Event)
	}

	return func(key healthEventsAnnotation.HealthEventKey, entry *protos.HealthEvent) bool {
		_, held := open.Events[key]

		return !held && cleared(v, entry)
	}
}

// cleared reports whether the view is a newer version of the object of an annotation entry (ADR-067, "Release by the
// keys of the Node annotation"). The entry ID starts with the UID of the object. spec.seq only goes up, and the write
// that gave the fault its seq set spec.seq to that seq or above. So a view whose Latest is below the seq is older.
func cleared(v *datastore.NodeView, entry *protos.HealthEvent) bool {
	seq, ok := ownSeq(entry.GetId(), v.ID)

	return ok && seq <= v.Latest
}

// fullyDrainedInSession reports whether node-drainer recorded a drain of the whole node that succeeded in the session
// that holds the node. ADR-067 asks for a Succeeded drain record of the session with no scope. Records of another
// session and skipped faults do not count. A record in dry run counts only when fault-quarantine also runs in dry run
// (ADR-067 safety rule "Dry run"). An error keeps the node quarantined. It reads the view again, because the records
// of a session only grow until this pass ends the session.
func (r *Reconciler) fullyDrainedInSession(
	ctx context.Context, nodeName string, _ []*protos.HealthEvent,
) (bool, error) {
	v, err := r.nodeStore.View(ctx, nodeName)
	if err != nil {
		return false, fmt.Errorf("failed to read the drain records of node %s: %w", nodeName, err)
	}

	if v == nil || !v.Quarantine.Holds() {
		return false, fmt.Errorf("node %s has no quarantine session", nodeName)
	}

	return v.Drain != nil && v.Drain.Session == v.Quarantine.Session &&
		slices.ContainsFunc(v.Drain.Drains, func(d datastore.DrainRecord) bool {
			return d.State == datastore.RecordStateSucceeded && d.Scope == nil && (!d.DryRun || r.config.DryRun)
		}), nil
}

// recorded counts a failed write of the section of fault-quarantine as database mode counts a failed status write, and
// adds the context of the write. ErrViewChanged counts nothing, because the next pass reads a new view and decides
// again.
func recorded(err error, node, what string) error {
	if err == nil {
		return nil
	}

	if !errors.Is(err, datastore.ErrViewChanged) {
		metrics.ProcessingErrors.WithLabelValues("update_quarantine_status_error").Inc()
	}

	return fmt.Errorf("failed to record %s of node %s: %w", what, node, err)
}
