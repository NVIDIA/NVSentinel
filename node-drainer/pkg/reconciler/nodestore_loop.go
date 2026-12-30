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

// This file is the reconcile loop of node-drainer in Kubernetes mode (ADR-067). main.go runs it only for the
// kubernetes datastore provider, so a database install never reaches it. Each pass reads the view of the NodeHealth
// object of one node and the cached Node. It runs the three node-drainer steps of ADR-067 "The node-drainer and
// fault-remediation pass": the session check, the drain decisions and the drain results. The decision code, the
// evictions and the custom drains are those of database mode.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/nodeloop"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/evaluator"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// viewChangedRequeue is the delay before the next pass of a node whose NodeHealth object changed during a pass.
const viewChangedRequeue = time.Second

// errStoppedAtCancelCheck is the wait of a timeout eviction that stopped at its cancel check. The next pass runs the
// session check, or reads the view again after a failed read.
var errStoppedAtCancelCheck = fmt.Errorf(
	"%w: waiting for the session check: the timeout eviction stopped at its cancel check", queue.ErrDrainInProgress)

// nodeStoreReady is the readiness of Kubernetes mode. RunNodeStore sets it after the informers and the NodeHealth cache
// sync.
type nodeStoreReady struct{}

// LagState returns zero times, because a watch of NodeHealth objects has no lag to report.
func (nodeStoreReady) LagState() (lastEmptyBatch, lastEventRead time.Time) {
	return time.Time{}, time.Time{}
}

// RunNodeStore runs node-drainer in Kubernetes mode (ADR-067) until ctx ends. It adds the Node trigger, starts the
// informers, watches the NodeHealth objects, marks the module ready and runs one pass for each queued node. It returns
// an error when the watch stops while ctx is live, so the process exits. reg holds the queue gauges; nil is the
// default registry.
func (r *Reconciler) RunNodeStore(ctx context.Context, store datastore.NodeStore,
	ready *server.DatastoreReadinessChecker, reg prometheus.Registerer) error {
	base := r.Config.RequeueBackoffBase
	if base <= 0 {
		base = queue.DefaultRequeueBackoffBase
	}

	r.nodeStore = store
	r.loop = nodeloop.NewPriority("node-drainer", reg, r.reconcileNode, r.notDraining, base, queue.MaxRequeueBackoff)

	if err := r.informers.AddNodeEventHandler(r.nodeTriggers()); err != nil {
		return fmt.Errorf("failed to add the Node trigger: %w", err)
	}

	if err := r.informers.Run(ctx); err != nil {
		return fmt.Errorf("failed to start informers: %w", err)
	}

	nodes, err := store.Watch(ctx) // checks status.nodeDrainer of the CRD and returns after the first list
	if err != nil {
		return fmt.Errorf("failed to watch the NodeHealth objects: %w", err)
	}

	ready.SetLagProvider(nodeStoreReady{})
	slog.InfoContext(ctx, "Kubernetes mode reads no resume-control decision")
	slog.InfoContext(ctx, "Draining the nodes from their NodeHealth objects")

	return r.loop.Run(ctx, nodes)
}

// nodeTriggers is the Node trigger of ADR-067 ("How the consumers reconcile a node"). It queues a node when the
// quarantine annotation of fault-quarantine gets a new list of faults, because the annotation lists the faults to
// drain. It also queues a node when the cache gets a Node of this name after the first list or with a new UID. A join
// of fault-quarantine writes only the Node, so without this handler node-drainer waits for a resync. A heartbeat
// changes neither the annotation nor the UID, so it queues nothing. ADR-067 also lists the pods and the custom drains
// of the node as inputs. node-drainer polls a running drain with the backoff instead, as database mode does.
func (r *Reconciler) nodeTriggers() toolscache.ResourceEventHandlerDetailedFuncs {
	return toolscache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj any, isInInitialList bool) {
			if node, ok := obj.(*corev1.Node); ok && !isInInitialList {
				r.loop.Add(node.Name)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			oldNode, okOld := oldObj.(*corev1.Node)
			newNode, okNew := newObj.(*corev1.Node)

			if okOld && okNew && nodeChangeQueuesPass(oldNode, newNode) {
				r.loop.Add(newNode.Name)
			}
		},
	}
}

// nodeChangeQueuesPass reports whether a change of a cached Node queues a pass. That is when the quarantine annotation
// gets a new list of faults, or when someone creates the Node again with the same name. A removal of the annotation
// queues nothing. fault-quarantine removes it in the Node update of a release, before it records Released. A pass at
// that time still sees the session, so it can drain the released node. The record of Released or Cancelled queues the
// pass that ends the session.
func nodeChangeQueuesPass(oldNode, newNode *corev1.Node) bool {
	key := common.QuarantineHealthEventAnnotationKey
	value := newNode.Annotations[key]

	return oldNode.UID != newNode.UID || (oldNode.Annotations[key] != value && !annotation.IsEmptyValue(value))
}

// notDraining is the lane rule of the loop (ADR-067, "The queue"). A node whose last pass left a Running drain record
// waits behind the other nodes. A draining node does the same in the queue of database mode.
func (r *Reconciler) notDraining(node string) bool {
	_, draining := r.draining.Load(node)

	return !draining
}

// reconcileNode runs one pass for a node. The pass starts its own trace, because a view has no trace ID. A pass that
// finds the NodeHealth object changed runs again after viewChangedRequeue, with no backoff and no error count. A
// running drain returns a wait error, so the node polls with the backoff of --requeue-backoff-base, as in database
// mode. A wait is no failure of the span.
func (r *Reconciler) reconcileNode(ctx context.Context, name string) (time.Duration, error) {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.reconcile_node")
	defer span.End()

	span.SetAttributes(attribute.String("node_drainer.node_name", name))

	err := r.drainNode(ctx, name)
	if errors.Is(err, datastore.ErrViewChanged) {
		slog.DebugContext(ctx, "The NodeHealth object changed during the pass", "node", name, "error", err)

		return viewChangedRequeue, nil
	}

	if err != nil && !onlyWaits(err) {
		tracing.RecordError(span, err)
	}

	return 0, err
}

// onlyWaits reports whether each error that err joins is a wait of a running drain.
func onlyWaits(err error) bool {
	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		return errors.Is(err, queue.ErrDrainInProgress)
	}

	for _, e := range joined.Unwrap() {
		if !onlyWaits(e) {
			return false
		}
	}

	return true
}

// pass is the state of one pass for a node.
type pass struct {
	v     *datastore.NodeView                               // the view; each write of the pass updates it
	node  *corev1.Node                                      // the cached Node, or the Node that step 2 read live
	label string                                            // the state label of the Node as the pass knows it
	held  *healthEventsAnnotation.HealthEventsAnnotationMap // the faults that fault-quarantine holds
	errs  []error                                           // the errors that the pass keeps and returns

	heldUnknown  bool                  // held is unknown: the annotation did not parse, or the live Node read failed
	customDrains map[string]customRead // the custom drain of each own-mode Running record, by its name
	customBusy   bool                  // no record creates a custom drain in the rest of the pass
}

// customRead is the read of a custom drain by its name.
type customRead struct {
	found, complete bool
	err             error
}

// drainNode runs the steps of one pass for a node (ADR-067, "The node-drainer and fault-remediation pass"). Step 3 runs
// also after a failed step 2, because a refused decision must not stop the drains that run. Only a changed view or
// Node ends the pass after step 2. The pass returns the errors of both steps, so the node backs off.
func (r *Reconciler) drainNode(ctx context.Context, name string) error {
	p, err := r.startPass(ctx, name)
	if p == nil {
		// With no NodeHealth object or no Node of its UID, node-drainer drains nothing on the node. So the pass removes
		// the lane mark and the queue mark with the awaiting-completion gauge, as database mode does for a deleted
		// node. A failed read keeps both marks, as a lost race does.
		if err == nil {
			r.draining.Delete(name)
			r.queueManager.ClearNodeDraining(name)
		}

		return err
	}

	if err := r.endOldSession(ctx, p.v); err != nil {
		return err
	}

	if !p.v.Quarantine.ActiveFor(r.DryRun) {
		r.draining.Delete(name)

		return nil
	}

	if done, err := r.decideFaults(ctx, p); done {
		if err == nil { // the Node is gone; a lost race keeps the mark, as in steps 1 and 3
			r.draining.Delete(name)
		}

		return err
	}

	err = r.runDrains(ctx, p)
	if errors.Is(err, datastore.ErrViewChanged) {
		return err
	}

	r.updateLane(p)

	return errors.Join(append(p.errs, err)...)
}

// startPass reads the view of the node and its cached Node. It returns a nil pass when the node has no NodeHealth
// object or no Node in the cache. It also returns a nil pass for the object of an earlier Node with the same name. A
// consumer treats such an object as not there (ADR-067, "The NodeHealth object"). The add handler queues a Node that
// the cache gets later.
//
// Known limit: step 3 trusts the UID of the cached Node. While the Node watch lags, someone can create the Node again
// with the same name. That Node then gets the evictions, the draining label and the custom drain of the records of the
// earlier Node. Database mode drains such a Node by name in any case.
func (r *Reconciler) startPass(ctx context.Context, name string) (*pass, error) {
	v, err := r.nodeStore.View(ctx, name)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("unmarshal_error", name).Inc()

		return nil, fmt.Errorf("failed to read the NodeHealth object of node %s: %w", name, err)
	}

	if v == nil {
		return nil, nil
	}

	node, err := r.informers.GetNode(name)
	if err != nil || v.NodeUID == "" || v.NodeUID != string(node.UID) {
		slog.DebugContext(ctx, "The NodeHealth object has no Node of its UID in the cache", "node", name, "error", err)

		return nil, nil
	}

	return &pass{v: v, node: node, label: node.Labels[statemanager.NVSentinelStateLabelKey]}, nil
}

// endOldSession is step 1, the session check (ADR-067, "Session check"). It runs when the section of node-drainer has
// decisions and one of two conditions is true. The section names another session than fault-quarantine, or the
// session of fault-quarantine is not active for node-drainer.
//
// It deletes the custom drain of each record by the name in the record. It removes the values of node-drainer from the
// state label. Then one write sets the current session with no decisions and keeps the report-again request.
// node-drainer writes nothing for a new session before this write, so a crash only repeats the steps. A failed delete
// or a failed label removal ends the pass before the write, so the decisions stay and a later pass tries again.
func (r *Reconciler) endOldSession(ctx context.Context, v *datastore.NodeView) error {
	d, fq := v.Drain, v.Quarantine
	if d == nil || !hasDecisions(d) || (fq.ActiveFor(r.DryRun) && d.Session == fq.Session) {
		return nil
	}

	if err := r.deleteCustomDrains(ctx, v.Node, d.Drains); err != nil {
		return err
	}

	if err := r.removeDrainLabel(ctx, v.Node); err != nil {
		return err
	}

	r.queueManager.ClearNodeDraining(v.Node)

	reset := datastore.DrainStatus{Session: sessionOf(fq), ReportAgainUpTo: d.ReportAgainUpTo}
	if err := r.recordDrain(ctx, v, reset); err != nil {
		return err
	}

	// The count comes after the write, so a failed write counts nothing. d still holds the records that the write
	// removed.
	for _, rec := range d.Drains {
		if r.ownRunning(rec) {
			metrics.EventsProcessed.WithLabelValues(metrics.DrainStatusCancelled, v.Node, scopeLabel(rec)).Inc()
		}
	}

	slog.InfoContext(ctx, "Ended the drain decisions of a quarantine session that ended or changed",
		"node", v.Node, "session", d.Session, "currentSession", reset.Session)

	return nil
}

// hasDecisions reports whether the section holds a decision: a record, a skip, a stop, the method or the rule set.
func hasDecisions(d *datastore.DrainStatus) bool {
	return len(d.Drains) > 0 || len(d.Skipped) > 0 || len(d.Stopped) > 0 || d.Method != "" || d.RuleSet != ""
}

// sessionOf returns the session of the section of fault-quarantine, or 0 when there is no section.
func sessionOf(fq *datastore.QuarantineStatus) int64 {
	if fq == nil {
		return 0
	}

	return fq.Session
}

// deleteCustomDrains deletes the custom drain of each record by the name in the record (ADR-067, "Session check"). The
// records hold the only names of the custom drains. A custom drain that is already gone is no error. It tries each
// delete and returns all failures, so a delete that keeps failing does not stop the delete of another custom drain.
//
// Known limit: with custom drain off, node-drainer has no client to delete a custom drain that an earlier
// configuration created, as with a database. In dry run, the delete is a dry run too. In both cases, the custom drain
// stays until its Node goes, because the Node owns it.
func (r *Reconciler) deleteCustomDrains(ctx context.Context, node string, drains []datastore.DrainRecord) error {
	var errs []error

	for _, rec := range drains {
		if rec.Request == "" {
			continue
		}

		if r.customDrainClient == nil {
			slog.WarnContext(ctx, "Custom drain is off, so the custom drain of an earlier session stays",
				"node", node, "crName", rec.Request)

			continue
		}

		if err := r.customDrainClient.DeleteDrainCR(ctx, rec.Request); err != nil {
			errs = append(errs, fmt.Errorf("failed to delete custom drain %s of node %s: %w", rec.Request, node, err))
		}
	}

	return errors.Join(errs...)
}

// removeDrainLabel removes the state label when it holds a value of node-drainer, so the label of fault-quarantine for
// a next session stays (ADR-067, "Session check"). It reads the Node from the API server, because the cache can lag a
// late draining write of node-drainer. A failure is counted and returned, because the reset write removes the
// decisions that make a later pass try the removal again.
func (r *Reconciler) removeDrainLabel(ctx context.Context, node string) error {
	_, err := r.Config.StateManager.RemoveNVSentinelStateNodeLabelIfMatch(ctx, node, statemanager.DrainingLabelValue,
		statemanager.DrainSucceededLabelValue, statemanager.DrainFailedLabelValue, statemanager.DrainStoppedLabelValue)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to remove the node-drainer value of the state label", "node", node, "error", err)
		metrics.ProcessingErrors.WithLabelValues("label_update_error", node).Inc()

		return fmt.Errorf("failed to remove the node-drainer value of the state label of node %s: %w", node, err)
	}

	return nil
}

// decisions are the decisions of step 2 in one pass, for the label moves and the metrics of its write.
type decisions struct {
	changed  bool                                     // the section has a new decision to write
	skipFrom []statemanager.NVSentinelStateLabelValue // the label values that a skip moves to drain-succeeded
	skipped  []string                                 // the drain_scope label of each skip
	stopped  []string                                 // the drain_scope label of each stop
}

// decideFaults is step 2, the drain decisions (ADR-067, "Drain decision"). It decides each open fault that
// fault-quarantine holds and that node-drainer has not decided in the session. One write records all decisions of the
// pass. It returns done when the pass ends now: the write lost a race (ErrViewChanged), or the Node is gone or has a
// new UID. It keeps any other error in p.errs, because a failed decision write changes no Running record.
func (r *Reconciler) decideFaults(ctx context.Context, p *pass) (done bool, err error) {
	next := nextSection(p.v)

	faults, gone := r.heldFaultsToDecide(ctx, p, next)
	if gone {
		return true, nil
	}

	var made decisions

	now := time.Now()

	for _, f := range faults {
		r.decideFault(ctx, p, &next, f, now, &made)
	}

	if made.changed {
		err := r.recordDecisions(ctx, p, next, made)
		if errors.Is(err, datastore.ErrViewChanged) {
			return true, err
		}

		if err != nil {
			p.errs = append(p.errs, err)
		}
	}

	r.convergeStopLabel(ctx, p)

	return false, nil
}

// nextSection returns the section that step 2 writes. That is a copy of the stored section when it names the session
// of fault-quarantine. Otherwise it is a new section of that session with the kept report-again request.
func nextSection(v *datastore.NodeView) datastore.DrainStatus {
	if v.Drain != nil && v.Drain.Session == v.Quarantine.Session {
		return cloneSection(v.Drain)
	}

	next := datastore.DrainStatus{Session: v.Quarantine.Session}
	if v.Drain != nil {
		next.ReportAgainUpTo = v.Drain.ReportAgainUpTo
	}

	return next
}

// cloneSection returns a copy of d that shares no slice with d, so a change of the copy never changes the view.
func cloneSection(d *datastore.DrainStatus) datastore.DrainStatus {
	next := *d
	next.Skipped, next.Stopped = slices.Clone(d.Skipped), slices.Clone(d.Stopped)
	next.Drains = slices.Clone(d.Drains)

	for i := range next.Drains {
		next.Drains[i].Faults = slices.Clone(d.Drains[i].Faults)
	}

	return next
}

// heldFaultsToDecide returns the open faults that fault-quarantine holds and that node-drainer has not decided in the
// session. When the cached quarantine annotation holds such a fault, it reads the Node from the API server and uses
// that annotation (ADR-067 step 2). The Node watch can lag the NodeHealth watch. fault-quarantine updates the Node
// before it records a new session, so the cache can still show the annotation of an earlier session. gone is true
// when the Node is gone or has a new UID; the add handler then queues the new Node.
func (r *Reconciler) heldFaultsToDecide(ctx context.Context, p *pass, next datastore.DrainStatus) (
	faults []datastore.NodeFault, gone bool) {
	p.held = parseHeld(p, p.node)
	if len(undecidedHeld(p, next, r.DryRun)) == 0 {
		return nil, false
	}

	live, err := r.kubernetesClient.CoreV1().Nodes().Get(ctx, p.v.Node, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || (err == nil && live.UID != p.node.UID) {
		return nil, true
	}

	if err != nil {
		p.held, p.heldUnknown = nil, true // step 3 creates no custom drain from an annotation that the read did not prove
		p.errs = append(p.errs, fmt.Errorf("failed to read node %s: %w", p.v.Node, err))

		return nil, false
	}

	p.node, p.label = live, live.Labels[statemanager.NVSentinelStateLabelKey]
	p.held = parseHeld(p, live)

	return undecidedHeld(p, next, r.DryRun), false
}

// parseHeld parses the quarantine annotation of node. A value that does not parse holds nothing; its error is counted
// and kept, so the pass backs off.
func parseHeld(p *pass, node *corev1.Node) *healthEventsAnnotation.HealthEventsAnnotationMap {
	held, err := healthEventsAnnotation.ParseHeldFaults(node.Annotations[common.QuarantineHealthEventAnnotationKey])
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("unmarshal_error", node.Name).Inc()
		p.errs = append(p.errs, fmt.Errorf("failed to read the quarantine annotation of node %s: %w", node.Name, err))
		p.heldUnknown = true
	}

	return held
}

// undecidedHeld returns the open faults, in the order of the object, that fault-quarantine holds and that the section
// has not decided.
func undecidedHeld(p *pass, next datastore.DrainStatus, dryRun bool) []datastore.NodeFault {
	var faults []datastore.NodeFault

	for _, f := range p.v.Faults {
		if !decided(next, f.Order, dryRun) && p.held.HoldsOpenFault(p.v.ID, int64(f.Order), f.Event) {
			faults = append(faults, f)
		}
	}

	return faults
}

// decided reports whether the section decided the fault (ADR-067, "Decisions for each fault"). A skip, a stop or a
// drain record that counts for the mode of node-drainer decides it.
func decided(d datastore.DrainStatus, order datastore.OrderKey, dryRun bool) bool {
	if slices.Contains(d.Skipped, order) || slices.Contains(d.Stopped, order) {
		return true
	}

	for _, rec := range d.Drains {
		if counts(rec.DryRun, dryRun) && slices.Contains(rec.Faults, order) {
			return true
		}
	}

	return false
}

// counts reports whether a record counts for a module in its mode (ADR-067, "Dry run"). A live record counts in both
// modes. A dry-run record counts only for a module in dry run.
func counts(recDryRun, dryRun bool) bool {
	return !recDryRun || dryRun
}

// decideFault decides one fault with the decision code of database mode (ADR-067, "Drain decision"). The decision is a
// skip, a stop, a join of a drain record or a new drain record. A fault that cannot be decided now keeps its error and
// holds back no other fault. The stop rule sets and the choice of the drain method read the live Node of the pass.
func (r *Reconciler) decideFault(ctx context.Context, p *pass, next *datastore.DrainStatus, f datastore.NodeFault,
	now time.Time, made *decisions) {
	decision, early, err := r.evaluator.EvaluateFault(ctx, f.Event, p.node, next.Method, next.RuleSet,
		func(scope *protos.Entity) bool {
			return joinTarget(next, f, storeEntity(scope), r.DryRun) >= 0
		})
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("evaluate_event_error", p.v.Node).Inc()
		p.errs = append(p.errs, fmt.Errorf("failed to decide fault %d of node %s: %w", f.Order, p.v.Node, err))

		return
	}

	if early == nil {
		joinOrStart(next, p.v, f, decision, now, r.DryRun)

		made.changed = true

		return
	}

	scope, _ := evaluator.ScopeForEvent(early.DrainDecision, f.Event, r.Config.TomlConfig.PartialDrainEnabled,
		r.Config.TomlConfig.PartialRemediationEntityTypes)

	switch early.Action {
	case evaluator.ActionMarkAlreadyDrained:
		next.Skipped = append(next.Skipped, f.Order)
		made.skipped = append(made.skipped, string(scope))
		made.skipFrom, made.changed = early.DrainSucceededFrom, true
	case evaluator.ActionStop:
		next.Stopped = append(next.Stopped, f.Order)
		made.stopped = append(made.stopped, string(scope))
		made.changed = true
	case evaluator.ActionWait, evaluator.ActionSkip, evaluator.ActionCreateCR, evaluator.ActionEvictImmediate,
		evaluator.ActionEvictWithTimeout, evaluator.ActionCheckCompletion, evaluator.ActionUpdateStatus,
		evaluator.ActionCancel:
		p.errs = append(p.errs, fmt.Errorf("%w: waiting for retry delay: %v", queue.ErrDrainInProgress,
			early.WaitDelay))
	}
}

// joinOrStart adds an undecided fault to the drain records of next (ADR-067, "Drain decision"). The fault joins the
// record of joinTarget. Otherwise it starts a Running record on the clock of node-drainer, because the drain timeout
// counts from the start of the record. A record of a Custom session names its custom drain. The first record of a
// session also records the method and the rule set of the session. A fault that forces its scope (forcesItsScope)
// forces its record, and the record keeps the force after that fault clears, as database mode keeps the event of a
// drain.
//
// Known limit: a Succeeded record takes a join also after its own faults cleared, while database mode drains again.
// Only a session that taints and does not cordon lets new pods start on the node in between.
func joinOrStart(next *datastore.DrainStatus, v *datastore.NodeView, f datastore.NodeFault,
	decision *protos.DrainDecision, now time.Time, dryRun bool) {
	scope := storeEntity(decision.GetScope())

	if i := joinTarget(next, f, scope, dryRun); i >= 0 {
		next.Drains[i].Faults = append(next.Drains[i].Faults, f.Order)
		next.Drains[i].Force = next.Drains[i].Force || forcesItsScope(next, f)

		return
	}

	if next.Method == "" {
		next.Method, next.RuleSet = decision.GetMethod(), decision.GetRuleSet()
	}

	rec := datastore.DrainRecord{
		Scope: scope, State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{f.Order},
		StartedAt: now, Force: forcesItsScope(next, f), DryRun: dryRun,
	}
	if next.Method == model.DrainMethodCustom {
		rec.Request = customdrain.GenerateCRName(v.Node, f.Event.GetId())
	}

	next.Drains = append(next.Drains, rec)
}

// joinTarget returns the record of d that the fault f with scope joins (ADR-067, "Drain decision"). That is the first
// Running or Succeeded record of the mode of node-drainer with the scope. Otherwise it is the first such record with no
// scope, or -1 when there is none. A fault with no scope joins only a record with no scope. A Failed record takes no
// join. A fault that forces its scope (forcesItsScope) joins a Running record with no scope only when it has no scope
// either. The force of a fault applies to the whole scope of its record, and database mode forces only the pods of the
// scope of the event.
func joinTarget(d *datastore.DrainStatus, f datastore.NodeFault, scope *datastore.Entity, dryRun bool) int {
	forced := forcesItsScope(d, f)
	wholeNode := -1

	for i, rec := range d.Drains {
		if rec.DryRun != dryRun ||
			(rec.State != datastore.RecordStateRunning && rec.State != datastore.RecordStateSucceeded) {
			continue
		}

		if ptr.Equal(rec.Scope, scope) {
			return i
		}

		if rec.Scope == nil && wholeNode < 0 && (!forced || rec.State == datastore.RecordStateSucceeded) {
			wholeNode = i
		}
	}

	return wholeNode
}

// forcesItsScope reports whether the fault f forces the pods of the scope of its record: it sets drainOverrides.force
// in a session of d that does not use the custom drain, which reads no force.
func forcesItsScope(d *datastore.DrainStatus, f datastore.NodeFault) bool {
	return d.Method != model.DrainMethodCustom && f.Event.GetDrainOverrides().GetForce()
}

// recordDecisions records the decisions of step 2 in one write (ADR-067, "Records and actions in today's order"). A
// skip moves the state label before the write, as in database mode, so a failed write repeats the move.
//
// Known limit: a skip whose label move keeps failing holds back the other decisions of the pass. Database mode handles
// each event alone.
func (r *Reconciler) recordDecisions(ctx context.Context, p *pass, next datastore.DrainStatus, made decisions) error {
	if len(made.skipFrom) > 0 {
		if err := r.markDrainSucceeded(ctx, p.v.Node, made.skipFrom); err != nil {
			return err
		}
	}

	if err := r.recordDrain(ctx, p.v, next); err != nil {
		return err
	}

	for _, scope := range made.skipped {
		metrics.EventsProcessed.WithLabelValues(metrics.DrainStatusSkipped, p.v.Node, scope).Inc()
	}

	for _, scope := range made.stopped {
		metrics.EventsProcessed.WithLabelValues(metrics.DrainStatusStopped, p.v.Node, scope).Inc()
	}

	slog.InfoContext(ctx, "Recorded the drain decisions", "node", p.v.Node, "session", next.Session,
		"method", next.Method, "records", len(next.Drains), "skipped", len(made.skipped), "stopped", len(made.stopped))

	return nil
}

// convergeStopLabel moves the state label to drain-stopped when the section of the session records a stop and the
// label still reads quarantined (ADR-067 step 2). A stop is recorded before its label, as in database mode, because a
// stop rule can read the label. So a crash or a failed label write after the stopped write converges here. The check
// reads the label that the pass knows, so the steady state costs no Node read.
func (r *Reconciler) convergeStopLabel(ctx context.Context, p *pass) {
	d := p.v.Drain
	if d == nil || d.Session != p.v.Quarantine.Session || len(d.Stopped) == 0 ||
		p.label != string(statemanager.QuarantinedLabelValue) {
		return
	}

	if err := r.markDrainStopped(ctx, p.v.Node); err != nil {
		p.errs = append(p.errs, err)
	}
}

// runDrains is step 3, the drain results (ADR-067, "Drain result"). It runs each Running record of the session that
// node-drainer wrote in its mode, and records the records that ended in one write. A drain that runs keeps a wait
// error, so the node polls with the backoff. A built-in drain goes on after its faults cleared, until it ends or the
// session ends, as in database mode.
//
// Known limit: fault-quarantine removes its annotation and uncordons the node in one Node update before it records
// Released. A pass before the cache of node-drainer has Released, such as a poll, can still evict or force-delete a pod
// for a Running record, and it writes the draining label again. The cancel check of a timeout eviction reads the same
// cache. The session check of the next pass removes that label. Database mode has the same window, from the uncordon
// until its change stream delivers the UnQuarantined status. The removal of the annotation queues no pass, so a release
// does not start a pass in the window.
func (r *Reconciler) runDrains(ctx context.Context, p *pass) error {
	d := p.v.Drain
	if d == nil || d.Session != p.v.Quarantine.Session {
		return nil
	}

	r.readCustomDrains(ctx, p, d.Drains)

	ended := map[int]datastore.RecordState{}

	for i, rec := range d.Drains {
		if !r.ownRunning(rec) {
			continue
		}

		state, err := r.runDrain(ctx, p, d.Method, d.RuleSet, rec)
		if err != nil {
			p.errs = append(p.errs, err)
		}

		if state != "" {
			ended[i] = state
		}
	}

	if len(ended) == 0 {
		return nil
	}

	return r.finishDrains(ctx, p, ended)
}

// ownRunning reports whether node-drainer acts on the record: a Running record that it wrote in its mode (ADR-067,
// "Dry run").
func (r *Reconciler) ownRunning(rec datastore.DrainRecord) bool {
	return rec.State == datastore.RecordStateRunning && rec.DryRun == r.DryRun
}

// runDrain runs the next step of one Running drain record. It returns Succeeded or Failed when the record ended, and ""
// while the drain runs.
func (r *Reconciler) runDrain(ctx context.Context, p *pass, method, ruleSet string, rec datastore.DrainRecord) (
	datastore.RecordState, error) {
	action, err := r.evaluator.EvaluateRecordedDrain(ctx, recordEvent(p.v, rec),
		&protos.DrainDecision{Method: method, RuleSet: ruleSet, Scope: protoEntity(rec.Scope)})
	if err != nil {
		return "", fmt.Errorf("failed to evaluate the drain of node %s: %w", p.v.Node, err)
	}

	switch action.Action {
	case evaluator.ActionUpdateStatus:
		return datastore.RecordStateSucceeded, nil
	case evaluator.ActionCreateCR:
		return r.runCustomDrain(ctx, p, rec, action)
	case evaluator.ActionEvictImmediate:
		r.markDraining(ctx, p)

		return "", r.executeImmediateEviction(ctx, action, p.v.Node, action.PartialDrainEntity)
	case evaluator.ActionEvictWithTimeout:
		r.markDraining(ctx, p)

		// The timeout counts from the start of the record (ADR-067, "The drain timeout").
		if err := r.executeTimeoutEviction(ctx, action, p.v.Node, rec.StartedAt, r.sessionEnded(ctx, p.v),
			action.PartialDrainEntity); err != nil {
			return "", err
		}

		return "", errStoppedAtCancelCheck
	case evaluator.ActionCheckCompletion:
		r.markDraining(ctx, p)

		return "", r.executeCheckCompletion(ctx, action, p.v.Node, rec.StartedAt, action.PartialDrainEntity)
	case evaluator.ActionWait, evaluator.ActionSkip, evaluator.ActionMarkAlreadyDrained, evaluator.ActionCancel,
		evaluator.ActionStop:
	}

	return "", fmt.Errorf("%w: waiting for retry delay: %v", queue.ErrDrainInProgress, action.WaitDelay)
}

// recordEvent returns the event that the next step of a record evaluates: the node, and drainOverrides.force when the
// record is forced (joinOrStart). A forced fault joins no Running record of a wider scope (joinTarget).
func recordEvent(v *datastore.NodeView, rec datastore.DrainRecord) *protos.HealthEvent {
	event := &protos.HealthEvent{NodeName: v.Node}
	if rec.Force {
		event.DrainOverrides = &protos.BehaviourOverrides{Force: true}
	}

	return event
}

// markDraining sets the state label to draining before an eviction step or the create of a custom drain, as database
// mode does. It writes only when the label that the pass knows is not draining, so a poll costs no Node read. The pass
// knows the label only after a write that landed, so a later record of the pass tries a failed write again.
func (r *Reconciler) markDraining(ctx context.Context, p *pass) {
	if p.label == string(statemanager.DrainingLabelValue) {
		return
	}

	if r.setNodeDraining(ctx, p.v.Node) {
		p.label = string(statemanager.DrainingLabelValue)
	}
}

// sessionEnded returns the cancel check of a timeout eviction. It reads the view again. It is true when the session of
// the pass is no longer active for node-drainer, or when the view cannot be read. So a failed read never force-deletes
// a pod.
func (r *Reconciler) sessionEnded(ctx context.Context, v *datastore.NodeView) func() bool {
	return func() bool {
		cur, err := r.nodeStore.View(ctx, v.Node)

		return err != nil || cur == nil || cur.ID != v.ID || !cur.Quarantine.ActiveFor(r.DryRun) ||
			cur.Quarantine.Session != v.Quarantine.Session
	}
}

// readCustomDrains reads the custom drain of each own-mode Running record by the name in the record, before any record
// creates one. The node is busy when a custom drain exists and is not complete, or when a read fails. Database mode
// also waits when its list of the custom drains of the node fails.
func (r *Reconciler) readCustomDrains(ctx context.Context, p *pass, drains []datastore.DrainRecord) {
	if r.customDrainClient == nil {
		return
	}

	p.customDrains = map[string]customRead{}

	for _, rec := range drains {
		if rec.Request == "" || !r.ownRunning(rec) {
			continue
		}

		found, complete, err := r.customDrainClient.GetCRStatus(ctx, rec.Request)
		p.customDrains[rec.Request] = customRead{found: found, complete: complete, err: err}
		p.customBusy = p.customBusy || err != nil || (found && !complete)
	}
}

// runCustomDrain runs the custom drain of a Running record from its read. node-drainer checks, creates, waits for and
// deletes a custom drain only by the name in its record (ADR-067, "Drain result"). One custom drain runs at a time on
// a node, as in database mode. So only the first record that needs a custom drain creates it, and only when the node
// is not busy. An idle record creates nothing and waits for a fault of its scope (ADR-067, "How faults clear").
//
// Known limit: a create that fails each time keeps the turn, so the later records of the node wait. Database mode lets
// them create.
//
// Known limit: a custom drain of an earlier session with the same name that still terminates reads as found, and as
// complete when it completed. A name repeats only when one fault starts a custom record in two sessions with one seq,
// for example after someone removes the quarantine annotation while the fault stays open. The node stays cordoned in
// between, so the earlier drain still holds. Database mode also marks a new event AlreadyDrained from any complete
// custom drain of the node, also one of an earlier session.
func (r *Reconciler) runCustomDrain(ctx context.Context, p *pass, rec datastore.DrainRecord,
	action *evaluator.DrainActionResult) (datastore.RecordState, error) {
	read := p.customDrains[rec.Request]

	switch {
	case read.err != nil:
		return "", fmt.Errorf("waiting for the custom drain %s: %w", rec.Request, read.err)
	case read.complete:
		return datastore.RecordStateSucceeded, nil
	case read.found:
		return "", waitForCustomDrain(rec.Request)
	}

	event := heldFaultOf(p, rec)

	switch {
	case event == nil:
		return "", nil
	case p.customBusy:
		return "", waitForCustomDrain(rec.Request)
	}

	// A create takes the turn whatever its result, because a lost reply can have created the custom drain. A dry-run
	// custom drain never exists, so it takes no turn, and the next poll creates it again.
	p.customBusy = !r.DryRun

	return r.createCustomDrain(ctx, p, rec, action, event)
}

// createCustomDrain creates the custom drain of a record for event, the first open fault of the record that
// fault-quarantine holds. The name comes from the record, so it never changes when the fault is written again.
// AlreadyExists counts as created. A custom drain kind that the API server does not serve fails the record, as in
// database mode.
//
// The Node owns the custom drain, so the custom drain goes with the Node. No code finds the custom drain after the
// Node goes, because the records that name it go with the NodeHealth object of the Node.
//
// Known limit: during a rollout, two pods of node-drainer run, and the view of one pod can lag the writes of the other.
// So a pod can create the custom drain of a record that the other pod ended. After a session end, that custom drain
// stays until its Node goes. After a Succeeded record, the session check deletes it at the session end. The shipped
// slinky-drainer keeps a deleted custom drain while the Node has the state label, which prevents the second case.
// Database mode has the same race.
//
// Known limit: Recheck sees only a gone or new object, or a change of spec. So a release by fault-quarantine after the
// view, or a change of spec after the Recheck, still creates the custom drain. After a release, the session check of a
// later pass deletes it. Database mode has the same windows.
func (r *Reconciler) createCustomDrain(ctx context.Context, p *pass, rec datastore.DrainRecord,
	action *evaluator.DrainActionResult, event *protos.HealthEvent) (datastore.RecordState, error) {
	eventID, ok := customdrain.EventIDOf(p.v.Node, rec.Request)
	if !ok {
		return "", fmt.Errorf("custom drain %s of a drain record is not a name of node %s", rec.Request, p.v.Node)
	}

	event = proto.Clone(event).(*protos.HealthEvent)
	event.Id = eventID // the template data of a custom drain has the event ID as HealthEvent.Id

	// The view comes from a cache, so the pass reads the object again before the create. fault-quarantine does the same
	// before it uncordons a node. A change of spec, such as a fault that cleared, gives ErrViewChanged, and the next
	// pass decides again.
	if err := r.nodeStore.Recheck(ctx, p.v); err != nil {
		if !errors.Is(err, datastore.ErrViewChanged) {
			metrics.ProcessingErrors.WithLabelValues("unmarshal_error", p.v.Node).Inc() // as a failed View
		}

		return "", fmt.Errorf("failed to read the NodeHealth object of node %s again: %w", p.v.Node, err)
	}

	// The namespaces come from the pod cache only before a create, as in database mode. So a poll of a custom drain that
	// runs or waits for its turn lists no pod.
	namespaces, err := r.informers.GetNamespacesMatchingPattern(ctx, "*", r.Config.TomlConfig.SystemNamespaces,
		p.v.Node)
	if err != nil {
		return "", fmt.Errorf("failed to get user namespaces: %w", err)
	}

	r.markDraining(ctx, p)

	pods, err := r.podsToDrain(ctx, namespaces, p.v.Node, action.PartialDrainEntity)
	if err != nil {
		return "", err
	}

	_, err = r.customDrainClient.CreateDrainCR(ctx,
		customdrain.TemplateData{HealthEvent: event, EventID: eventID, PodsToDrain: pods},
		metav1.OwnerReference{APIVersion: "v1", Kind: "Node", Name: p.node.Name, UID: p.node.UID})
	if _, missing := errors.AsType[*meta.NoKindMatchError](err); missing {
		slog.ErrorContext(ctx, "Custom drain CRD not found - marking drain as failed", "node", p.v.Node,
			"crName", rec.Request, "error", err)
		metrics.CustomDrainCRDNotFound.WithLabelValues(p.v.Node).Inc()

		return datastore.RecordStateFailed, nil
	}

	if err != nil && !apierrors.IsAlreadyExists(err) {
		return "", fmt.Errorf("failed to create custom drain %s of node %s: %w", rec.Request, p.v.Node, err)
	}

	slog.InfoContext(ctx, "Created custom drain CR", "node", p.v.Node, "crName", rec.Request, "dryRun", r.DryRun)

	return "", waitForCustomDrain(rec.Request)
}

// heldFaultOf returns the first open fault of the record, in the order of the object, that fault-quarantine holds, or
// nil when there is none.
func heldFaultOf(p *pass, rec datastore.DrainRecord) *protos.HealthEvent {
	for _, f := range p.v.Faults {
		if slices.Contains(rec.Faults, f.Order) && p.held.HoldsOpenFault(p.v.ID, int64(f.Order), f.Event) {
			return f.Event
		}
	}

	return nil
}

// waitForCustomDrain returns the wait of a record whose custom drain runs, with the text of database mode.
func waitForCustomDrain(name string) error {
	return fmt.Errorf("%w: waiting for custom drain CR to complete: %s", queue.ErrDrainInProgress, name)
}

// finishDrains records the records that ended (ADR-067, "Drain result"). The state label moves before the write, as in
// database mode, so a failed write repeats the move. A Failed record raises the report-again request, so node-drainer
// decides again at the next report of its faults. After the write, it deletes the custom drain of each Succeeded
// record, as database mode does after a drain, and counts each Succeeded record.
func (r *Reconciler) finishDrains(ctx context.Context, p *pass, ended map[int]datastore.RecordState) error {
	if err := r.labelEndedDrains(ctx, p, ended); err != nil {
		return err
	}

	next := cloneSection(p.v.Drain)
	endRecords(&next, ended, time.Now(), p.v.Latest)

	if err := r.recordDrain(ctx, p.v, next); err != nil {
		return err
	}

	for i := range ended {
		r.afterDrainEnded(ctx, p.v.Node, next.Drains[i])
	}

	return nil
}

// labelEndedDrains moves the state label for the records that ended. It writes drain-failed when one failed. Else it
// writes drain-succeeded when no other drain of node-drainer runs (drainRuns). It returns an error only when the label
// was not written.
func (r *Reconciler) labelEndedDrains(ctx context.Context, p *pass, ended map[int]datastore.RecordState) error {
	if slices.Contains(slices.Collect(maps.Values(ended)), datastore.RecordStateFailed) {
		modified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx, p.v.Node,
			statemanager.DrainFailedLabelValue, false)
		if err != nil {
			if reportErr := reportLabelUpdateError(ctx, p.v.Node, statemanager.DrainFailedLabelValue, modified,
				err); reportErr != nil {
				return reportErr
			}
		}

		r.queueManager.ClearNodeDraining(p.v.Node)

		return nil
	}

	for i, rec := range p.v.Drain.Drains {
		if _, done := ended[i]; !done && r.drainRuns(p, rec) {
			// That drain keeps the draining label. The ended record can hold the earliest start of the wait gauge, so
			// the gauge goes, as when an event ends in database mode. The next poll of a drain that still waits for
			// its pods sets the gauge again from its own start.
			metrics.NodeDrainAwaitingCompletionEventTimestamp.DeleteLabelValues(p.v.Node)

			return nil
		}
	}

	return r.markDrainSucceeded(ctx, p.v.Node, builtInDrainCoveredFrom)
}

// endRecords sets the state and the end time of each ended record of next. A Failed record raises the report-again
// request to latest, the Latest of the view (ADR-067, "Drain result").
func endRecords(next *datastore.DrainStatus, ended map[int]datastore.RecordState, now time.Time,
	latest datastore.OrderKey) {
	for i, state := range ended {
		next.Drains[i].State = state
		next.Drains[i].FinishedAt = now

		if state == datastore.RecordStateFailed {
			next.ReportAgainUpTo = max(next.ReportAgainUpTo, latest)
		}
	}
}

// afterDrainEnded deletes the custom drain of a Succeeded record and counts the record, after its write.
func (r *Reconciler) afterDrainEnded(ctx context.Context, node string, rec datastore.DrainRecord) {
	if rec.State != datastore.RecordStateSucceeded {
		return
	}

	if rec.Request != "" {
		if err := r.customDrainClient.DeleteDrainCR(ctx, rec.Request); err != nil {
			slog.WarnContext(ctx, "Failed to delete custom drain CR", "node", node, "crName", rec.Request, "error", err)
		}
	} else if took := rec.FinishedAt.Sub(rec.StartedAt); took > 0 {
		metrics.PodEvictionDuration.Observe(took.Seconds())
	}

	if rec.Scope != nil {
		metrics.RecordPartialDrain(node, rec.Scope.EntityType, rec.Scope.EntityValue)
	}

	metrics.EventsProcessed.WithLabelValues(metrics.DrainStatusDrained, node, scopeLabel(rec)).Inc()
}

// scopeLabel returns the drain_scope metric label of a record: partial when it has a scope.
func scopeLabel(rec datastore.DrainRecord) string {
	if rec.Scope != nil {
		return string(evaluator.DrainScopePartial)
	}

	return string(evaluator.DrainScopeFull)
}

// updateLane puts a node with a drain of node-drainer that runs (drainRuns) in the second lane (ADR-067, "The queue").
// So its polls wait behind the other nodes.
func (r *Reconciler) updateLane(p *pass) {
	if d := p.v.Drain; d != nil && d.Session == p.v.Quarantine.Session &&
		slices.ContainsFunc(d.Drains, func(rec datastore.DrainRecord) bool { return r.drainRuns(p, rec) }) {
		r.draining.Store(p.v.Node, struct{}{})

		return
	}

	r.draining.Delete(p.v.Node)
}

// drainRuns reports whether a record is a drain of node-drainer that runs: an own-mode Running record that is not idle.
func (r *Reconciler) drainRuns(p *pass, rec datastore.DrainRecord) bool {
	return r.ownRunning(rec) && !p.idle(rec)
}

// idle reports whether a Running custom record creates nothing in the pass (ADR-067, "How faults clear"). Its custom
// drain does not exist, and fault-quarantine holds no open fault of the record. A record whose held faults the pass
// cannot read is not idle. When a fault of its scope joins it later, the record creates its custom drain and writes
// draining again.
//
// Known limit: when a record becomes idle in a pass in which no record ends, the label stays draining. The next record
// that ends moves the label, and the session check removes it.
func (p *pass) idle(rec datastore.DrainRecord) bool {
	read, ok := p.customDrains[rec.Request]

	return ok && read.err == nil && !read.found && !p.heldUnknown && heldFaultOf(p, rec) == nil
}

// recordDrain writes the section of node-drainer. A lost race (ErrViewChanged) counts no error, because the pass reads
// a new view after a short delay.
func (r *Reconciler) recordDrain(ctx context.Context, v *datastore.NodeView, d datastore.DrainStatus) error {
	err := r.nodeStore.RecordDrain(ctx, v, d)
	if err == nil || errors.Is(err, datastore.ErrViewChanged) {
		return err
	}

	metrics.ProcessingErrors.WithLabelValues("update_status_error", v.Node).Inc()

	return fmt.Errorf("failed to record the drain section of node %s: %w", v.Node, err)
}

// storeEntity returns the stored form of a scope, or nil for the whole node.
func storeEntity(e *protos.Entity) *datastore.Entity {
	if e == nil {
		return nil
	}

	return &datastore.Entity{EntityType: e.GetEntityType(), EntityValue: e.GetEntityValue()}
}

// protoEntity returns the event form of a stored scope, or nil for the whole node.
func protoEntity(e *datastore.Entity) *protos.Entity {
	if e == nil {
		return nil
	}

	return &protos.Entity{EntityType: e.EntityType, EntityValue: e.EntityValue}
}
