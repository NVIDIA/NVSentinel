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

// This file is the reconcile loop of fault-remediation in Kubernetes mode (ADR-067). main.go runs it only for the
// kubernetes datastore provider, so a database install never reaches it. Each pass reads the view of the NodeHealth
// object of one node, and the Node only when the pass has work. It runs steps 1, 4 and 5 of ADR-067 "The node-drainer
// and fault-remediation pass". The decision code, the maintenance CRs and the Node updates are those of database mode.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/nodeloop"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	fqannotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	// viewChangedRequeue is the delay before the next pass of a node whose NodeHealth object changed during a pass.
	viewChangedRequeue = time.Second

	// pendingRequeue is the delay before the pass that moves a new Pending record on. That pass reads the object again,
	// so the record covers a fault that the connector writes in between (ADR-067, "Which faults a record covers").
	pendingRequeue = time.Second
)

// WatchNodeStore starts the NodeHealth watch of Kubernetes mode (ADR-067) and returns the loop that reads it. Call it
// on every replica, so that readiness follows the watch. Run the returned function only on the leader. The function
// returns an error when the watch closes while ctx is live.
func (r *FaultRemediationReconciler) WatchNodeStore(ctx context.Context, store datastore.NodeStore,
	reg prometheus.Registerer) (run func(context.Context) error, err error) {
	r.nodeStore = store
	r.counted = map[string]map[string]bool{}

	nodes, err := store.Watch(ctx) // checks status.faultRemediation in the CRD, then waits for the first list
	if err != nil {
		return nil, fmt.Errorf("failed to watch the NodeHealth objects: %w", err)
	}

	loop := nodeloop.New("fault-remediation", reg, r.reconcileNode)

	// On a replica that does not lead, the store keeps each queued node name until the replica leads. The manager
	// gives the loop a context that can end after ctx when the process stops. A watch that closes after ctx ends is
	// then a stop, not a failure.
	return func(runCtx context.Context) error {
		if err := loop.Run(runCtx, nodes); err != nil && ctx.Err() == nil {
			return err
		}

		return nil
	}, nil
}

// reconcileNode runs one pass for a node (ADR-067, "How the consumers reconcile a node"). The pass starts its own
// trace, because a view has no trace ID. A pass that finds the NodeHealth object changed runs again after
// viewChangedRequeue, with no backoff and no error count. Errors queue the node again with a backoff.
//
// Known limit: a panic in a pass stops the process, as in fault-quarantine and node-drainer. In database mode,
// controller-runtime recovers a panic in a pass.
func (r *FaultRemediationReconciler) reconcileNode(ctx context.Context, name string) (time.Duration, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.reconcile_node")
	defer span.End()

	span.SetAttributes(attribute.String("fault_remediation.node", name))

	requeue, err := r.remediateNode(ctx, name)
	if errors.Is(err, datastore.ErrViewChanged) {
		slog.DebugContext(ctx, "The NodeHealth object changed during the pass", "node", name, "error", err)

		return viewChangedRequeue, nil
	}

	if err != nil {
		tracing.RecordError(span, err)
	}

	return requeue, err
}

// remediateNode runs steps 1, 4 and 5 of a pass (ADR-067, "The node-drainer and fault-remediation pass"), and then
// sets the state label. An error of one record or fault does not stop the others. The pass returns all errors and the
// smallest requeue of its records. A failed section write ends the pass.
func (r *FaultRemediationReconciler) remediateNode(ctx context.Context, name string) (time.Duration, error) {
	p, err := r.startPass(ctx, name)
	if p == nil || err != nil {
		return 0, err
	}

	if done, err := r.checkSession(ctx, p); done || err != nil {
		return 0, err
	}

	if err := r.advanceRecords(ctx, p); err != nil {
		return 0, errors.Join(append(p.errs, err)...)
	}

	label, from, err := r.decideCandidates(ctx, p)
	if err != nil {
		return 0, errors.Join(append(p.errs, err)...)
	}

	if err := r.setLabel(ctx, p, label, from); err != nil {
		p.errs = append(p.errs, err)
	}

	return p.requeue, errors.Join(p.errs...)
}

// nodePass is what one pass reads, and what its steps collect.
type nodePass struct {
	name  string
	v     *datastore.NodeView                     // each section write of the pass updates it
	node  *corev1.Node                            // the Node from the API server
	held  *fqannotation.HealthEventsAnnotationMap // the faults that fault-quarantine holds, from the annotation
	state *annotation.RemediationStateAnnotation  // the attempt counts of the Node annotation of fault-remediation

	prepared     bool          // state has the attempt counts that post-remediation validation kept
	labelWritten bool          // a step of the pass wrote the state label or tried to, so the label of node can be old
	requeue      time.Duration // the smallest positive delay that a record asks for
	errs         []error       // the errors of single records and faults
}

// requeueAfter keeps the smallest positive delay of the pass.
func (p *nodePass) requeueAfter(d time.Duration) {
	if d > 0 && (p.requeue == 0 || d < p.requeue) {
		p.requeue = d
	}
}

// startPass reads the view, and the Node for a pass that has work (ADR-067, "How the consumers reconcile a node").
// fault-remediation keeps no Node cache, so a pass with no work costs no API call. It returns nil when the pass ends
// here: no work, no object, no session or no Node. The object of an earlier Node with the same name counts as no
// object (ADR-067, "The NodeHealth object").
func (r *FaultRemediationReconciler) startPass(ctx context.Context, name string) (*nodePass, error) {
	v, err := r.nodeStore.View(ctx, name)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("fetch_error", name).Inc()

		return nil, fmt.Errorf("failed to read the NodeHealth object of node %s: %w", name, err)
	}

	if v == nil || v.Quarantine == nil || !r.hasWork(v) {
		delete(r.counted, name)

		return nil, nil
	}

	state, node, err := r.annotationManager.GetRemediationState(ctx, name)
	if apierrors.IsNotFound(err) {
		delete(r.counted, name) // the garbage collector deletes the object with the Node

		return nil, nil
	}

	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("quarantine_state_check_error", name).Inc()

		return nil, fmt.Errorf("failed to read node %s: %w", name, err)
	}

	if v.NodeUID == "" || v.NodeUID != string(node.UID) {
		delete(r.counted, name)

		return nil, nil
	}

	return &nodePass{name: name, v: v, node: node, state: state}, nil
}

// hasWork reports whether a pass needs the Node. It does when the session of the records ended or changed. In an
// active session, it does when the section has a counting record. It also does when node-drainer drained or skipped an
// open fault whose action is not NONE. With no record of the session, no record covers such a fault. A stopped fault
// needs the Node too, because each pass computes the state label again.
func (r *FaultRemediationReconciler) hasWork(v *datastore.NodeView) bool {
	if sessionEnded(v, r.dryRun) {
		return true
	}

	cur := v.Remediation
	if !v.Quarantine.ActiveFor(r.dryRun) || (cur != nil && cur.Session != v.Quarantine.Session) {
		return false
	}

	if cur != nil && slices.ContainsFunc(cur.Remediations, func(rec datastore.RemediationRecord) bool {
		return counts(rec.DryRun, r.dryRun)
	}) {
		return true
	}

	return slices.ContainsFunc(v.Faults, func(f datastore.NodeFault) bool {
		_, drained := drainOf(v, f.Order, r.dryRun)

		return drained && model.GetEffectiveAction(f.Event) != protos.RecommendedAction_NONE
	})
}

// sessionEnded reports whether the section of fault-remediation names a session that ended or changed (ADR-067 step
// 1). Such a session is earlier than the session of fault-quarantine, or not active for the mode of fault-remediation.
func sessionEnded(v *datastore.NodeView, dryRun bool) bool {
	fr := v.Remediation

	return fr != nil && (fr.Session < v.Quarantine.Session || !v.Quarantine.ActiveFor(dryRun))
}

// checkSession runs step 1 of a pass (ADR-067 step 1, "Session check"), and reads the faults that fault-quarantine
// holds. It returns done when the pass ends here, because the session is not active for the mode of fault-remediation.
// Before the first Node action of a session, it records the session in an empty section. So a later session end finds
// the Node state of fault-remediation, also for a fault that gets no record.
func (r *FaultRemediationReconciler) checkSession(ctx context.Context, p *nodePass) (bool, error) {
	fq := p.v.Quarantine

	if sessionEnded(p.v, r.dryRun) {
		if err := r.endSession(ctx, p); err != nil {
			return true, err
		}
	}

	if !fq.ActiveFor(r.dryRun) {
		delete(r.counted, p.name)

		return true, nil
	}

	held, err := fqannotation.ParseHeldFaults(p.node.Annotations[fqcommon.QuarantineHealthEventAnnotationKey])
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("quarantine_state_check_error", p.name).Inc()

		return true, fmt.Errorf("failed to read the quarantine annotation of node %s: %w", p.name, err)
	}

	p.held = held

	if p.v.Remediation != nil {
		return false, nil
	}

	return false, r.recordRemediation(ctx, p, datastore.RemediationStatus{Session: fq.Session})
}

// endSession stops the work of an ended session (ADR-067 step 1, "Session check"). When the Node still has state of
// fault-remediation, it ends that state as database mode does at a release or a cancel. It updates the Node annotation
// and removes the state label values of fault-remediation. Then one write removes the records and sets the session of
// fault-quarantine, and keeps reportAgainUpTo. A next session that still holds the node counts as a release, because
// the state of the earlier session is gone (ADR-067, "Quarantine sessions"). When the next session also ended, its own
// end decides, so a cancel of that session clears the attempt counts, as in database mode.
func (r *FaultRemediationReconciler) endSession(ctx context.Context, p *nodePass) error {
	fq, fr := p.v.Quarantine, p.v.Remediation

	if hasRemediationState(p.node) {
		released := fq.State == datastore.QuarantineStateReleased || (fr.Session < fq.Session && fq.Holds())
		if err := r.endRemediationSession(ctx, p.name, released); err != nil {
			return err
		}

		p.labelWritten = true
	}

	if len(fr.Remediations) == 0 && len(fr.Stopped) == 0 && fr.Session == fq.Session {
		return nil
	}

	slog.InfoContext(ctx, "Removing the remediation records of an ended quarantine session",
		"node", p.name, "session", fr.Session, "quarantineSession", fq.Session, "quarantineState", fq.State)

	return r.recordRemediation(ctx, p,
		datastore.RemediationStatus{Session: fq.Session, ReportAgainUpTo: fr.ReportAgainUpTo})
}

// hasRemediationState reports whether the Node has state of fault-remediation: its annotation, or a state label value
// of fault-remediation. After a release, the annotation keeps the attempt counts for post-remediation validation while
// a ValidationRequest holds the node. Each later pass of the ended session then repeats the cleanup. The cleanup writes
// nothing while the ValidationRequest holds the node, and it removes the annotation after that.
func hasRemediationState(node *corev1.Node) bool {
	_, annotated := node.Annotations[annotation.AnnotationKey]
	label := currentNodeStateLabel(node)

	return annotated || label == string(statemanager.RemediatingLabelValue) || isRemediationOutcomeLabel(label)
}

// advanceRecords runs step 4 of a pass (ADR-067 step 4, "Remediation records"). It reads the maintenance CR of each
// Running record, and then moves each Pending record on, so a record that ended blocks nothing. It acts only on the
// records of its own mode. One write records the changes. A write that ends a Running record also raises
// reportAgainUpTo, so each covered fault gets a new decision at its next report.
func (r *FaultRemediationReconciler) advanceRecords(ctx context.Context, p *nodePass) error {
	next := copySection(p.v.Remediation)
	changed, ended := false, false

	for i := range next.Remediations {
		if rec := &next.Remediations[i]; r.ownRecord(*rec, datastore.RecordStateRunning) && r.advanceRunning(ctx, p, rec) {
			changed, ended = true, true
		}
	}

	for i := range next.Remediations {
		if rec := &next.Remediations[i]; r.ownRecord(*rec, datastore.RecordStatePending) &&
			r.advancePending(ctx, p, next, rec) {
			changed = true
		}
	}

	if ended {
		next.ReportAgainUpTo = max(next.ReportAgainUpTo, p.v.Latest)
	}

	if !changed {
		return nil
	}

	return r.recordRemediation(ctx, p, *next)
}

// ownRecord reports whether a record has the state and the mode of fault-remediation. A module acts only on the
// records of its own mode (ADR-067 safety rule "Dry run").
func (r *FaultRemediationReconciler) ownRecord(rec datastore.RemediationRecord, state datastore.RecordState) bool {
	return rec.DryRun == r.dryRun && rec.State == state
}

// advanceRunning reads the maintenance CR of a Running record (ADR-067 step 4). A maintenance CR in progress queues the
// node again after the poll delay. A maintenance CR that succeeded gives Succeeded. A maintenance CR that failed or is
// gone gives Failed, for example when an operator deletes it. No timer ends a record. It returns true when the record
// ended.
func (r *FaultRemediationReconciler) advanceRunning(ctx context.Context, p *nodePass,
	rec *datastore.RemediationRecord) bool {
	state, ok := r.requestState(ctx, p, *rec)
	if !ok {
		return false
	}

	switch state {
	case crstatus.CRStateInProgress:
		p.requeueAfter(r.inProgressRequeueDelay())

		return false
	case crstatus.CRStateSucceeded:
		endRecord(p, rec, datastore.RecordStateSucceeded)
	case crstatus.CRStateFailed, crstatus.CRStateNotFound:
		endRecord(p, rec, datastore.RecordStateFailed)
	}

	slog.InfoContext(ctx, "The maintenance CR of a remediation record ended",
		"node", p.name, "request", rec.Request, "crState", state, "record", rec.State)

	return true
}

// requestState reads the state of the maintenance CR of a record. A read error counts cr_status_check_error, and ok is
// false. For a Pending record, a kind that the API server does not serve gives CRStateNotFound, so the pass tries the
// create as database mode does.
func (r *FaultRemediationReconciler) requestState(ctx context.Context, p *nodePass,
	rec datastore.RemediationRecord) (crstatus.CRState, bool) {
	state, err := r.Config.RemediationClient.GetStatusChecker().GetCRState(ctx, rec.Action, rec.Request,
		recordGroup(r.actions(), rec))
	if rec.State == datastore.RecordStatePending && meta.IsNoMatchError(err) {
		return crstatus.CRStateNotFound, true
	}

	if err != nil {
		p.errs = append(p.errs, recordCRStatusCheckError(ctx, tracing.SpanFromContext(ctx), p.name, err))

		return "", false
	}

	return state, true
}

// advancePending moves a Pending record on (ADR-067 step 4). A maintenance CR that exists, from before a crash or from
// another pod, gives Running with no attempt count and no create. Else the record waits while another record blocks its
// group, and while node-drainer has not decided a fault that can take its place. A fault that a stop rule set matches
// cannot take its place (see qualifyingFault). With no such fault, the record gives Failed with no maintenance CR. Else
// it creates the maintenance CR. A kind that the API server does not serve counts as no maintenance CR. So the pass
// counts the attempt and tries the create, which fails with cr_creation_failed and remediation-failed, as in database
// mode. It returns true when the record changed.
//
// Known limit: another read error of the maintenance CR, such as Forbidden, keeps the record Pending, and the record
// blocks its group. Each pass then counts cr_status_check_error, and the state label stays. For the first remediation
// of a group, database mode reads no maintenance CR and tries the create.
func (r *FaultRemediationReconciler) advancePending(ctx context.Context, p *nodePass,
	next *datastore.RemediationStatus, rec *datastore.RemediationRecord) bool {
	if !r.dryRun { // in dry run, no maintenance CR exists
		state, ok := r.requestState(ctx, p, *rec)
		if !ok {
			return false
		}

		// Known limit: a maintenance CR of an earlier session with the same name counts as the maintenance CR of this
		// record. The shipped templates name each maintenance CR from the event ID. With such a template, a name repeats
		// only when one fault, with one seq, gets a record in two sessions. node-drainer has a shorter form of this limit,
		// because it deletes its custom drains at the end of a session.
		//
		// Known limit: after a crash or a lost Running write, a later pass finds the maintenance CR. The record then
		// covers the faults up to the Latest of that pass. After a conflict at the Running write, that pass runs about
		// one second later, before a reboot or a GPU reset can end. Database mode also moves its cut when a crash or a
		// failed annotation write comes between its create and its annotation write. Its retry gets AlreadyExists and
		// writes the time of the retry to the annotation.
		if state != crstatus.CRStateNotFound {
			rec.State, rec.Started = datastore.RecordStateRunning, p.v.Latest
			p.requeueAfter(r.inProgressRequeueDelay())

			return true
		}
	}

	if gc := recordConfig(r.actions(), *rec); gc != nil && r.blockedBy(next, rec, gc) {
		return false // the requeue of the blocking record brings the node back
	}

	q, gc, wait := r.qualifyingFault(p, rec, next)
	if wait {
		return false // a write of node-drainer, or the backoff after an error of step 5, brings the node back
	}

	if gc == nil {
		slog.InfoContext(ctx, "No open fault can take the place of a Pending remediation record; "+
			"it fails with no maintenance CR", "node", p.name, "request", rec.Request)

		endRecord(p, rec, datastore.RecordStateFailed)
		rec.RequestNotCreated = true

		return true
	}

	return r.createRequest(ctx, p, next, rec, q, gc)
}

// qualifyingFault returns the open fault for which a Pending record creates its maintenance CR, with its group config
// (ADR-067, "Which faults a record covers"). Such a fault can take the place of the record (see substituteConfig), and
// node-drainer drained or skipped it with a drain that allows the action. The own fault of the record comes first, and
// then the fault of the ladder of an escalated record, which the connector wrote again. Else the first such fault in
// object order qualifies, for example the own fault that the connector wrote again.
//
// The fault of the ladder keeps the exemption of the record from the attempt cap (see exemptFromCap), and another
// fault does not. So while the fault of the ladder can qualify later, wait is true and no other fault qualifies.
// Else another fault at the cap would end the ladder (see endCappedTier).
//
// With no qualifying fault, gc is nil. Then wait is true while node-drainer has not decided a fault that can take the
// place of the record. A remediation needs that drain anyway.
//
// Another fault qualifies only when no stop rule set matches it (see stopMatches). Step 5 decides the stops after step
// 4, so such a fault has no stop decision yet. A fault that a rule set stops does not qualify, and step 5 then records
// its stop. An evaluation error also keeps the fault out, and wait is true while no other fault qualifies. Step 5
// reports the error, so the node backs off. The own fault keeps the decision of the pass that added the record, as in
// database mode.
func (r *FaultRemediationReconciler) qualifyingFault(p *nodePass, rec *datastore.RemediationRecord,
	next *datastore.RemediationStatus) (q datastore.NodeFault, gc *common.EquivalenceGroupConfig, wait bool) {
	for _, f := range p.v.Faults {
		fgc, later := r.qualifies(p, rec, next, f)
		owner := r.ownsTier(next, rec, f)

		switch {
		case fgc != nil && owner:
			return f, fgc, false
		case owner && later:
			return datastore.NodeFault{}, nil, true // the fault of the ladder can qualify later, so no other fault takes it
		case fgc == nil:
			wait = wait || later
		case gc == nil:
			q, gc = f, fgc
		}
	}

	return q, gc, wait && gc == nil
}

// ownsTier reports whether the open fault f is the own fault of the Pending record rec, or the fault of the ladder
// whose escalated tier rec is.
func (r *FaultRemediationReconciler) ownsTier(next *datastore.RemediationStatus, rec *datastore.RemediationRecord,
	f datastore.NodeFault) bool {
	return f.Order == rec.Fault || r.exemptFromCap(next, rec, f)
}

// qualifies returns the group config of the open fault f when f qualifies for the Pending record rec, or nil. later is
// true when f can qualify later: node-drainer has not decided it, or the evaluation of the stop rule sets failed for
// it. It is also true for the fault of the ladder of an escalated record that fault-quarantine does not hold yet, for
// example a fault that cleared and opened again before the annotation caught up. If the record ended then, the ladder
// would wait for a write after its end, and a monitor that repeats the same event gives none.
func (r *FaultRemediationReconciler) qualifies(p *nodePass, rec *datastore.RemediationRecord,
	next *datastore.RemediationStatus, f datastore.NodeFault) (fgc *common.EquivalenceGroupConfig, later bool) {
	fgc = r.substituteConfig(p.v, p.held, rec, next, f)
	if fgc == nil {
		return nil, r.ownsTier(next, rec, f) && !p.held.HoldsOpenFault(p.v.ID, int64(f.Order), f.Event)
	}

	drain, drained := drainOf(p.v, f.Order, r.dryRun)
	if !drained || !drainCoversAction(drainDecision(drain), fgc) {
		return nil, drainPending(p.v, f.Order, r.dryRun)
	}

	if f.Order == rec.Fault {
		return fgc, false // the own fault keeps the stop decision of the pass that added the record
	}

	if stop, failed := r.stopMatches(p.node, f); stop || failed {
		return nil, failed
	}

	return fgc, false
}

// stopMatches reports whether a stop rule set of ADR-064 stops the fault f on node, and whether the evaluation failed.
// It evaluates the rule sets as stopCandidate does, but it records, counts and logs nothing. Step 5 does that for the
// fault.
func (r *FaultRemediationReconciler) stopMatches(node *corev1.Node, f datastore.NodeFault) (stop, failed bool) {
	if r.Config.RuleSets == nil {
		return false, false
	}

	winner, matched, err := r.Config.RuleSets.Evaluate(ruleset.Input{Event: f.Event, Node: node})
	if err != nil {
		return false, true
	}

	outcome, ok := winner.Outcome()

	return matched && ok && outcome.Stopped(), false
}

// substituteConfig returns the group config of an open fault that can take the place of a Pending record, or nil
// (ADR-067 step 4). fault-quarantine must hold the fault. The action of the fault (see faultAction) must be the action
// of the record, because the create renders the template of the action of the record. Its group must be the group of
// the record, which for a scoped action names the target. fault-remediation must not have stopped it, and no other
// counting record can cover it. So a reboot that covers the fault of a Pending reset ends the reset with no
// maintenance CR.
func (r *FaultRemediationReconciler) substituteConfig(v *datastore.NodeView,
	held *fqannotation.HealthEventsAnnotationMap, rec *datastore.RemediationRecord, next *datastore.RemediationStatus,
	f datastore.NodeFault) *common.EquivalenceGroupConfig {
	actions := r.actions()

	group := recordGroup(actions, *rec)
	if group == "" || r.faultAction(next, f) != rec.Action || stopped(next, f.Order) ||
		!held.HoldsOpenFault(v.ID, int64(f.Order), f.Event) {
		return nil
	}

	gc, err := common.GetGroupConfigForAction(actions, rec.Action, f.Event)
	if err != nil || gc == nil || gc.EffectiveEquivalenceGroup != group || len(r.covering(next, rec, f, gc)) > 0 {
		return nil
	}

	return gc
}

// createRequest runs the log collector, counts the attempt and creates the maintenance CR of a Pending record for the
// fault q (ADR-067 step 4). While the log-collector Job runs, the node queues again after its poll delay. Before the
// count, recheckBeforeCreate reads the object and the Node again. The Job takes the event ID of the fault of the
// record, and the maintenance CR takes the name of the record. So a rewrite of the fault that takes its place keeps
// them, and a later pass finds the maintenance CR also after a lost Running write. It returns true when the record
// changed.
//
// Known limit: Recheck sees no write of fault-quarantine to its section, so the pass also reads the Node and the view
// again (see recheckBeforeCreate). It stops at an uncordon or an untaint while the annotations of fault-quarantine are
// on the Node, and when the cache shows that the session ended or the faults changed. An uncordon or an untaint after
// the Node read can still give a maintenance CR. So can a change of the faults, a cancel or a release that the cache
// gets after the view read. This includes a cancel after an uncordon or an untaint that someone undid before the Node
// read. janitor accepts such a maintenance CR while the node is cordoned, in both modes. Database mode reads the event
// status and the live quarantine before its log collector, and not again before writeRemediatingLabel.
//
// Known limit: a new Node with the same name can replace the Node after the Node read and before the attempt count.
// Then the new Node gets an attempt count and the remediating label. writeRemediatingLabel refuses the create, because
// the new Node has no quarantine annotation. Nothing removes the label until a new quarantine of the new Node. Database
// mode does not check the Node UID, so it can do this at each replacement.
//
// Known limit: a new Node can also replace the Node after the remediating label write and before the Node read of the
// create. Then the maintenance CR has the new Node as its owner, and the new Node gets the annotation of
// fault-remediation and the remediation-succeeded label. With the default requireNodeOutOfService, janitor refuses that
// maintenance CR while the new Node is neither cordoned nor quarantined. Database mode has the same window, because it
// shares this create path.
//
// Known limit: an old leader can still run after a new leader starts, for example after a long pause of its process.
// Then two pods can run a pass of the node, as in database mode. They can start two log-collector Jobs for one record.
// Each later pass then fails at the log collector while both Jobs exist, and the record waits and blocks its group.
// The shipped Job manifest sets ttlSecondsAfterFinished to one hour. So the wait ends about one hour after the first of
// the two Jobs finishes. If neither Job finishes, the record waits until no fault qualifies for it or the session ends.
// The pods can also count the attempt twice. At the cap, one pod can then record Failed while the other creates the
// maintenance CR.
func (r *FaultRemediationReconciler) createRequest(ctx context.Context, p *nodePass, next *datastore.RemediationStatus,
	rec *datastore.RemediationRecord, q datastore.NodeFault, gc *common.EquivalenceGroupConfig) bool {
	eventID := recordEventID(p.v, *rec)

	result, err := r.runLogCollector(ctx, q.Event, eventID)
	if err != nil {
		p.errs = append(p.errs, err)

		return false
	}

	if result.RequeueAfter > 0 {
		p.requeueAfter(result.RequeueAfter)

		return false
	}

	if !r.recheckBeforeCreate(ctx, p) {
		return false
	}

	if !r.exemptFromCap(next, rec, q) {
		capped, ok := r.countAttempt(ctx, p, gc)
		if !ok {
			return false
		}

		if capped {
			endRecord(p, rec, datastore.RecordStateFailed)
			rec.RequestNotCreated = true
			endCappedTier(next, rec)

			return true
		}
	}

	drain, _ := drainOf(p.v, q.Order, r.dryRun)
	doc := faultDoc(eventID, q, drain)
	doc.HealthEvent = r.tierEvent(q, rec.Action)
	doc.RequestName = rec.Request
	doc.Action = rec.Action

	_, err = r.performRemediation(ctx, doc, gc)
	p.labelWritten = true

	if err != nil {
		p.errs = append(p.errs, err) // the record stays Pending, and the next try counts another attempt

		return false
	}

	r.recordCreated(p, rec)

	return true
}

// recheckBeforeCreate reads the NodeHealth object and the Node again before the attempt count and the create of a
// maintenance CR (ADR-067 step 4). It returns false when the pass must not go on to them. The view comes from a cache,
// so a change of spec after the view, such as a fault that cleared, gives ErrViewChanged. The next pass then decides
// again.
//
// The Node read applies the rule with which fault-quarantine cancels a session at an uncordon or an untaint (see
// quarantineLost). So the record waits as Pending, with no attempt count and no remediating label, and the node queues
// again after viewChangedRequeue. In both modes,
// writeRemediatingLabel refuses the create when the cleanup of fault-quarantine removed the state label before the
// label write. But in Kubernetes mode, fault-quarantine versions each Node patch. So its cleanup can lose a conflict to
// a Node write of the pass and come after the create.
//
// A Node with the same name and another UID can replace the Node after the view. When the Node read finds the new Node,
// the object is of an earlier Node, which counts as no object (see startPass). The record then stays Pending, so the
// new Node gets no attempt count, no remediating label and no maintenance CR.
//
// Last, the pass reads the view again from the cache (see viewChangedSince). Recheck does not compare the section of
// fault-quarantine, and fault-quarantine can record a cancel after the view, also after someone cordons the node again.
// The connector can also change the faults after Recheck. So a session end or a change of the faults that the cache has
// stops the create. The next pass then decides again.
func (r *FaultRemediationReconciler) recheckBeforeCreate(ctx context.Context, p *nodePass) bool {
	if err := r.nodeStore.Recheck(ctx, p.v); err != nil {
		if !errors.Is(err, datastore.ErrViewChanged) {
			metrics.ProcessingErrors.WithLabelValues("status_recheck_error", p.name).Inc()
		}

		p.errs = append(p.errs, fmt.Errorf("failed to read the NodeHealth object of node %s again: %w", p.name, err))

		return false
	}

	return r.nodeAllowsCreate(ctx, p) && r.viewAllowsCreate(ctx, p)
}

// nodeAllowsCreate reads the Node again for recheckBeforeCreate. It returns false when the Node is gone, has another
// UID than the view, or lost the cordon or a taint of its quarantine (see quarantineLost), and when the read fails.
func (r *FaultRemediationReconciler) nodeAllowsCreate(ctx context.Context, p *nodePass) bool {
	node, err := r.readLiveNode(ctx, p.name)
	if apierrors.IsNotFound(err) {
		return false // the garbage collector deletes the object with the Node
	}

	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("quarantine_state_check_error", p.name).Inc()
		p.errs = append(p.errs, fmt.Errorf("failed to check the cordon of node %s before the create: %w", p.name, err))

		return false
	}

	if string(node.UID) != p.v.NodeUID {
		slog.InfoContext(ctx, "Another Node with the same name replaced the node during the pass; "+
			"the remediation record of the earlier Node gets no maintenance CR", "node", p.name,
			"nodeUID", node.UID, "ownerUID", p.v.NodeUID)

		return false // the garbage collector deletes the object of the earlier Node
	}

	if lost := quarantineLost(node); lost != "" {
		slog.InfoContext(ctx, "The node lost the "+lost+" of its quarantine during the pass; "+
			"the remediation record waits with no maintenance CR", "node", p.name)
		p.requeueAfter(viewChangedRequeue)

		return false
	}

	return true
}

// quarantineLost applies the rule with which fault-quarantine cancels a session at an uncordon or an untaint by someone
// else (DetectManualChange of fault-quarantine). With no dry-run marker, it returns "cordon" when the Node has the
// cordon annotation of fault-quarantine and is not cordoned. It returns "taint" when the annotation of the applied
// taints lists a taint with a key and an effect that the Node does not have. Else it returns "". An annotation that
// does not parse gives "", because fault-quarantine then cancels nothing.
func quarantineLost(node *corev1.Node) string {
	if _, dryRun := node.Annotations[fqcommon.QuarantineHealthEventDryRunAnnotationKey]; dryRun {
		return ""
	}

	if _, cordoned := node.Annotations[fqcommon.QuarantineHealthEventIsCordonedAnnotationKey]; cordoned &&
		!node.Spec.Unschedulable {
		return "cordon"
	}

	var applied []struct {
		Key    string `json:"key"`
		Effect string `json:"effect"`
	}

	value := node.Annotations[fqcommon.QuarantineHealthEventAppliedTaintsAnnotationKey]
	if value == "" || json.Unmarshal([]byte(value), &applied) != nil {
		return ""
	}

	for _, want := range applied {
		if !slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool {
			return t.Key == want.Key && string(t.Effect) == want.Effect
		}) {
			return "taint"
		}
	}

	return ""
}

// viewAllowsCreate reads the view again for recheckBeforeCreate (see viewChangedSince). It returns false when the
// quarantine session or the faults changed after the view of the pass, and when the read fails.
func (r *FaultRemediationReconciler) viewAllowsCreate(ctx context.Context, p *nodePass) bool {
	changed, err := r.viewChangedSince(ctx, p)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("fetch_error", p.name).Inc()
		p.errs = append(p.errs, fmt.Errorf("failed to read the NodeHealth object of node %s again: %w", p.name, err))

		return false
	}

	if changed {
		slog.InfoContext(ctx, "The quarantine session or the faults of the node changed during the pass; "+
			"the remediation record waits with no maintenance CR", "node", p.name)
		p.requeueAfter(viewChangedRequeue)

		return false
	}

	return true
}

// viewChangedSince reports whether the view changed after the view of the pass. It reads the view again from the cache,
// so it makes no API call. It reports a change when the quarantine session ended or has another number. It also reports
// a change when the object has another UID or another generation, as Recheck does. The watch brings each write to the
// cache. So the read sees a change that the cache got after Recheck, for example a fault that cleared during the Node
// read.
func (r *FaultRemediationReconciler) viewChangedSince(ctx context.Context, p *nodePass) (bool, error) {
	v, err := r.nodeStore.View(ctx, p.name)
	if err != nil {
		return false, fmt.Errorf("failed to read the NodeHealth object of node %s: %w", p.name, err)
	}

	return v == nil || !v.Quarantine.ActiveFor(r.dryRun) || v.Quarantine.Session != p.v.Quarantine.Session ||
		v.ID != p.v.ID || v.Generation != p.v.Generation, nil
}

// recordCreated records the maintenance CR that the create of a Pending record made under the name of the record
// (ADR-067 step 4). The view of the pass is the second read of the object, so the record raises Started to its Latest.
// So the record covers a fault that the connector wrote before the maintenance CR existed. In dry run, no maintenance
// CR exists, so the record gives Succeeded.
func (r *FaultRemediationReconciler) recordCreated(p *nodePass, rec *datastore.RemediationRecord) {
	rec.Started, rec.State = p.v.Latest, datastore.RecordStateRunning

	if r.dryRun {
		endRecord(p, rec, datastore.RecordStateSucceeded)
	} else {
		p.requeueAfter(r.inProgressRequeueDelay())
	}

	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusCreated, p.name).Inc()

	if rec.Escalated {
		metrics.EscalationTiersStarted.WithLabelValues(rec.Action).Inc()
	}
}

// endRecord ends a record with the state Succeeded or Failed. It keeps the Latest of the view as the end of the
// record, so a later write of a fault shows that the fault is still there after the record ended (ADR-083).
func endRecord(p *nodePass, rec *datastore.RemediationRecord, state datastore.RecordState) {
	rec.State, rec.Finished = state, p.v.Latest
}

// countAttempt counts one remediation attempt of the group before the create, as database mode does (ADR-067 step 4).
// capped is true when the count passed maxRemediationAttempts: the record then gives Failed with no maintenance CR. ok
// is false when the count failed.
//
// Known limit: a crash between the count and the create counts the attempt twice, as in database mode. In dry run, no
// maintenance CR shows that the create ran. So after a crash, or after a record write that fails, the next pass repeats
// the attempt count. It also counts cr_status created again. A record write fails, for example, when another writer
// changed the object after the view of the pass. If the first count reached maxRemediationAttempts, the repeat passes
// the cap, and the record ends Failed. In database mode, a write of another module does not make the status write fail.
func (r *FaultRemediationReconciler) countAttempt(ctx context.Context, p *nodePass,
	gc *common.EquivalenceGroupConfig) (capped, ok bool) {
	maxAttempts := r.Config.RemediationClient.GetConfig().MaxRemediationAttempts
	if maxAttempts <= 0 {
		return false, true
	}

	count, err := r.annotationManager.RecordRemediationAttempt(ctx, p.name, gc.EffectiveEquivalenceGroup)
	if err != nil {
		if !apierrors.IsNotFound(err) { // the garbage collector deletes the object with the Node
			p.errs = append(p.errs, fmt.Errorf("failed to record remediation attempt: %w", err))
		}

		return false, false
	}

	group := p.state.EquivalenceGroups[gc.EffectiveEquivalenceGroup]
	group.AttemptCount = count
	p.state.EquivalenceGroups[gc.EffectiveEquivalenceGroup] = group // the label of the pass reads the new count

	if count <= maxAttempts {
		return false, true
	}

	r.countSpentAttempts(ctx, p.name, gc, count)

	return true, true
}

// faultDoc returns a fault with its drain as the health event that the code of database mode reads, with the ID id. The
// drain decision has the scope of the drain, and the drain finish time feeds the CR generation duration metric.
func faultDoc(id string, f datastore.NodeFault, drain *datastore.DrainRecord) *events.HealthEventDoc {
	status := &protos.HealthEventStatus{DrainDecision: drainDecision(drain)}

	if drain != nil && !drain.FinishedAt.IsZero() {
		status.DrainFinishTimestamp = timestamppb.New(drain.FinishedAt)
	}

	return &events.HealthEventDoc{
		ID:                    id,
		HealthEventWithStatus: model.HealthEventWithStatus{HealthEvent: f.Event, HealthEventStatus: status},
	}
}

// candidateOutcome is the outcome of one candidate for the state label (ADR-067, "Changes in each component").
type candidateOutcome int

const (
	outcomeNone      candidateOutcome = iota // no label: a Pending or a new record, a wait or a refusal
	outcomeSucceeded                         // a record covers the candidate
	outcomeFailed                            // an unsupported action, no attempts left, a full list or a template error
	outcomeStopped                           // a stop rule set stopped the fault
	outcomeWaiting                           // a scoped fault without its entity: no label, and no remediation-stopped
)

// decisions is the state of step 5 of a pass.
type decisions struct {
	next                       *datastore.RemediationStatus
	failed, succeeded, stopped bool            // the outcomes of the candidates and of the stopped faults
	waiting                    bool            // a fault waits for its entity, so not every active fault is stopped
	ended                      bool            // the pass set the end of a record that had none (see keepEnd)
	seen, counted              map[string]bool // the faults that earlier passes counted, and the faults of this pass
}

// add keeps the outcome of a candidate.
func (d *decisions) add(outcome candidateOutcome) {
	d.failed = d.failed || outcome == outcomeFailed
	d.succeeded = d.succeeded || outcome == outcomeSucceeded
	d.stopped = d.stopped || outcome == outcomeStopped
	d.waiting = d.waiting || outcome == outcomeWaiting
}

// once runs count only for a fault that the loop has not counted yet. So an unsupported fault, or a fault of a group
// with no attempts left, counts once. Database mode also counts once for each event.
//
// Known limit: the loop keeps the counted faults in memory, so a restart counts each such open fault again, as a
// counter reset does.
func (d *decisions) once(f datastore.NodeFault, count func()) {
	id := f.Event.GetId()
	if !d.seen[id] {
		count()
	}

	d.counted[id] = true
}

// decideCandidates runs step 5 of a pass (ADR-067 step 5, "Remediation candidates"). One write adds a Pending record
// for each candidate that needs a remediation, and the faults that a stop rule set stopped. It returns the state label
// that the outcomes of the candidates and the stopped faults give, and the values that it moves from.
func (r *FaultRemediationReconciler) decideCandidates(ctx context.Context, p *nodePass) (
	statemanager.NVSentinelStateLabelValue, []statemanager.NVSentinelStateLabelValue, error) {
	d := &decisions{next: copySection(p.v.Remediation), seen: r.counted[p.name], counted: map[string]bool{}}

	for _, f := range p.v.Faults {
		if drain, ok := r.candidate(p, f); ok {
			d.add(r.decideCandidate(ctx, p, d, f, drain))
		} else if stopped(p.v.Remediation, f.Order) {
			d.add(outcomeStopped) // a stop of an earlier pass keeps its outcome, so a failed label write converges
		}
	}

	r.counted[p.name] = d.counted // only the faults of this pass stay, so a fault that clears leaves the memory
	r.clearLadders(p.v, d.next)

	if err := r.recordDecisions(ctx, p, d); err != nil {
		return "", nil, err
	}

	// As in database mode, remediation-stopped needs every active fault stopped, so a waiting fault blocks it.
	label, from := remediationLabel(d.failed, d.succeeded, d.stopped && !d.waiting)

	return label, from, nil
}

// recordDecisions writes the section of step 5 when the pass added records or stops, changed the escalations, or set
// the end of a record.
func (r *FaultRemediationReconciler) recordDecisions(ctx context.Context, p *nodePass, d *decisions) error {
	next := d.next
	added := len(next.Remediations) - len(p.v.Remediation.Remediations)
	stops := len(next.Stopped) - len(p.v.Remediation.Stopped)
	ladders := !sameLadders(next.Escalations, p.v.Remediation.Escalations) || d.ended

	if added == 0 && stops == 0 && !ladders {
		return nil
	}

	slog.InfoContext(ctx, "Recording remediation records, stops and escalations", "node", p.name,
		"records", added, "stopped", stops, "escalationsChanged", ladders)

	if err := r.recordRemediation(ctx, p, *next); err != nil {
		return err
	}

	for range stops {
		metrics.EventsProcessed.WithLabelValues(metrics.CRStatusStopped, p.name).Inc()
	}

	if added > 0 {
		p.requeueAfter(pendingRequeue)
	}

	return nil
}

// candidate reports whether an open fault is a remediation candidate (ADR-067 step 5). fault-quarantine holds a
// candidate, and node-drainer drained or skipped it in the session. fault-remediation did not stop it, and its action
// is not NONE. It also returns the drain record of the fault, nil for a fault that node-drainer skipped.
func (r *FaultRemediationReconciler) candidate(p *nodePass, f datastore.NodeFault) (*datastore.DrainRecord, bool) {
	if model.GetEffectiveAction(f.Event) == protos.RecommendedAction_NONE || stopped(p.v.Remediation, f.Order) ||
		!p.held.HoldsOpenFault(p.v.ID, int64(f.Order), f.Event) {
		return nil, false
	}

	return drainOf(p.v, f.Order, r.dryRun)
}

// decideCandidate decides one candidate (ADR-067 step 5) and returns its outcome for the state label. The stop rule
// sets decide first. An action with no remediation configuration is unsupported, as in database mode. A scoped action
// without its entity waits, as in database mode: it gets no record and no label, and it counts
// impacted_entity_selection_error in each pass. It adds no pass error, because the stored fault keeps its entities and
// the configuration does not change, so a retry with backoff cannot succeed. A candidate that a record covers gets no
// new record.
func (r *FaultRemediationReconciler) decideCandidate(ctx context.Context, p *nodePass, d *decisions,
	f datastore.NodeFault, drain *datastore.DrainRecord) candidateOutcome {
	if outcome, decided := r.stopCandidate(ctx, p, d, f); decided {
		return outcome
	}

	if outcome, decided := r.decideLadder(ctx, p, d, f, drain); decided {
		return outcome
	}

	actions := r.actions()
	action := r.faultAction(d.next, f)

	if _, ok := actions[action]; !ok {
		d.once(f, func() { r.countUnsupported(ctx, p.name, action, nil) })

		return outcomeFailed
	}

	gc, err := common.GetGroupConfigForAction(actions, action, f.Event)
	if outcome, covered := r.coveredOutcome(p, d.next, f, gc); covered {
		return outcome
	}

	if errors.Is(err, eventutil.ErrNoImpactedEntity) {
		recordNoImpactedEntity(ctx, p.name, f, err)

		return outcomeWaiting
	}

	if gc == nil {
		d.once(f, func() { r.countUnsupported(ctx, p.name, action, err) })

		return outcomeFailed
	}

	added := len(d.next.Remediations)
	outcome := r.newRecord(ctx, p, d, f, drain, gc, action, false)

	if len(d.next.Remediations) > added {
		r.recordLadder(ctx, p, d.next, f, d.next.Remediations[added])
	}

	return outcome
}

// faultAction returns the remediation action of the open fault f. The action of its own counting record always wins, so
// a decided fault keeps its action, as in database mode. With no such record, a fault on an escalation ladder takes the
// action of its tier (see ladderAction). Else it is the action of the event.
func (r *FaultRemediationReconciler) faultAction(s *datastore.RemediationStatus, f datastore.NodeFault) string {
	var recorded string

	if i := slices.IndexFunc(s.Remediations, func(rec datastore.RemediationRecord) bool {
		return rec.Fault == f.Order && counts(rec.DryRun, r.dryRun)
	}); i >= 0 {
		recorded = s.Remediations[i].Action
	} else {
		recorded = r.ladderAction(s, f)
	}

	return events.SelectedAction(f.Event, recorded)
}

// stopCandidate runs the stop rule sets for a candidate that has no own record (ADR-067 step 5). The rule sets read
// the event of the fault and the Node of the pass. As in database mode, they run before the pass reads the action, so
// a stop also applies to an action that has no remediation configuration. A match adds the fault to stopped in the
// write of the pass. An evaluation error keeps the error and decides nothing for the fault, so the node backs off.
// decided is false when the action of the fault decides.
//
// Known limit: a fault that the record of another fault covers or blocks has no own record. So each pass evaluates
// the rule sets for it again. The same applies to a fault with an unsupported action and to a fault of a group with no
// attempts left. A rule set that matches later stops the fault and starts its log collector. Database mode keeps the
// decision of the first pass of such an event.
func (r *FaultRemediationReconciler) stopCandidate(ctx context.Context, p *nodePass, d *decisions,
	f datastore.NodeFault) (outcome candidateOutcome, decided bool) {
	if r.Config.RuleSets == nil || slices.ContainsFunc(d.next.Remediations, func(rec datastore.RemediationRecord) bool {
		return rec.Fault == f.Order && counts(rec.DryRun, r.dryRun) // an own record keeps its decision, as in database mode
	}) {
		return outcomeNone, false
	}

	winner, matched, err := r.Config.RuleSets.Evaluate(ruleset.Input{Event: f.Event, Node: p.node})
	if err != nil {
		ruleset.Observe(metrics.RuleSets, winner, matched, err)
		metrics.ProcessingErrors.WithLabelValues("rule_set_evaluation_error", p.name).Inc()
		p.errs = append(p.errs, fmt.Errorf("failed to evaluate the rule sets for fault %s: %w", f.Event.GetId(), err))

		return outcomeNone, true
	}

	if stop, ok := winner.Outcome(); !matched || !ok || !stop.Stopped() {
		return outcomeNone, false
	}

	if r.collectBeforeStop(ctx, p, f) {
		return outcomeNone, true
	}

	// The match counts in the pass that records the stop, so a pass that waits for the log collector does not count it.
	ruleset.Observe(metrics.RuleSets, winner, matched, nil)
	slog.InfoContext(ctx, "Stop rule set matched, remediation will not run", "node", p.name,
		"fault", f.Event.GetId(), "ruleSet", winner.Common().Name)

	d.next.Stopped = append(d.next.Stopped, f.Order)

	return outcomeStopped, true
}

// collectBeforeStop runs the log collector of a stop before the pass records the stop, as database mode does. A node
// that already reads remediation-stopped gets no Job, because nothing remediates it and a later stop only adds a Job.
// It returns true while the Job runs or when the Job does not start. The stop then waits.
//
// Known limit: each pass evaluates the rule sets again while the Job runs. A rule set that no longer matches then
// lets the remediation go on. Database mode records the stop before it starts the Job.
func (r *FaultRemediationReconciler) collectBeforeStop(ctx context.Context, p *nodePass, f datastore.NodeFault) bool {
	if currentNodeStateLabel(p.node) == string(statemanager.RemediationStoppedLabelValue) {
		return false
	}

	result, err := r.runLogCollector(ctx, f.Event, f.Event.GetId())
	if err != nil {
		p.errs = append(p.errs, err)

		return true
	}

	p.requeueAfter(result.RequeueAfter)

	return result.RequeueAfter > 0
}

// coveredOutcome returns the label outcome of a candidate that a counting record covers (ADR-067, "Which faults a
// record covers"). It returns false when no record covers it. A Running or Succeeded record gives succeeded, and a
// Pending record gives no label. The own Failed record gives failed only when the group used up its attempts. Database
// mode also keeps remediation-succeeded after a maintenance CR fails.
func (r *FaultRemediationReconciler) coveredOutcome(p *nodePass, next *datastore.RemediationStatus,
	f datastore.NodeFault, gc *common.EquivalenceGroupConfig) (candidateOutcome, bool) {
	states := map[datastore.RecordState]bool{}
	for _, rec := range r.covering(next, nil, f, gc) {
		states[rec.State] = true
	}

	switch {
	case states[datastore.RecordStateRunning] || states[datastore.RecordStateSucceeded]:
		return outcomeSucceeded, true
	case states[datastore.RecordStatePending]:
		return outcomeNone, true
	case states[datastore.RecordStateFailed] && r.capped(p, gc):
		return outcomeFailed, true
	case states[datastore.RecordStateFailed]:
		return outcomeSucceeded, true
	default:
		return outcomeNone, false
	}
}

// newRecord adds a Pending record for a candidate that no record covers (ADR-067 step 5 and safety rule "Remediation
// only after a drain"). The drain of the candidate must allow the action, no Pending or Running record can block its
// group, and its group must have attempts left. The record keeps the name of its maintenance CR, and each create uses
// that name. So a pass after a crash or a lost Running write finds the maintenance CR. It returns failed for a group
// with no attempts left or for a full record list. It also returns failed for a maintenance template that fails to
// render, renders no metadata.name, or renders the name from the trace ID or the span ID, as a failed create does in
// database mode. Else it returns no label. action is the action of the candidate, and gc its group config. An escalated
// record starts a tier after the first tier of a ladder, so the attempt cap does not count it.
func (r *FaultRemediationReconciler) newRecord(ctx context.Context, p *nodePass, d *decisions, f datastore.NodeFault,
	drain *datastore.DrainRecord, gc *common.EquivalenceGroupConfig, action string, escalated bool) candidateOutcome {
	if !drainCoversAction(drainDecision(drain), gc) {
		doc := faultDoc(f.Event.GetId(), f, drain)
		doc.Action = action
		p.errs = append(p.errs, recordDrainScopeMismatch(ctx, tracing.SpanFromContext(ctx), doc, gc))

		return outcomeNone // the other candidates go on
	}

	if r.blockedBy(d.next, nil, gc) {
		return outcomeNone // the requeue of the blocking record brings the node back
	}

	if !escalated && r.attemptsSpent(ctx, p, gc) {
		count := p.state.EquivalenceGroups[gc.EffectiveEquivalenceGroup].AttemptCount

		d.once(f, func() { r.countSpentAttempts(ctx, p.name, gc, count) })

		return outcomeFailed
	}

	// Known limit: the NodeHealth CRD owns this bound. The CRD keeps at most v1alpha1.MaxFaults records. A record
	// stays until its session ends. A full list counts as a group with no attempts left. So the pass still records its
	// stops and sets the state label.
	if len(d.next.Remediations) >= v1alpha1.MaxFaults {
		d.once(f, func() {
			slog.WarnContext(ctx, "The remediation records of the session are full, giving up", "node", p.name,
				"group", gc.EffectiveEquivalenceGroup, "records", len(d.next.Remediations))
			metrics.EventsProcessed.WithLabelValues(metrics.CRStatusSkipped, p.name).Inc()
		})

		return outcomeFailed
	}

	request, err := r.Config.RemediationClient.RequestName(ctx, action, r.tierEvent(f, action), f.Event.GetId(), gc)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("cr_creation_failed", p.name).Inc()
		p.errs = append(p.errs, fmt.Errorf("failed to name the maintenance CR of fault %s: %w", f.Event.GetId(), err))

		return outcomeFailed // as a failed create in database mode
	}

	d.next.Remediations = append(d.next.Remediations, datastore.RemediationRecord{
		Target: targetOf(gc), Action: action, Fault: f.Order, Started: p.v.Latest,
		State: datastore.RecordStatePending, Request: request, DryRun: r.dryRun, Escalated: escalated,
	})

	return outcomeNone
}

// attemptsSpent reports whether the group of a new record used up maxRemediationAttempts (ADR-067 step 5). Once in a
// pass, it resolves the attempt counts that post-remediation validation kept, as database mode does before its log
// collector. A failed resolve falls through, because the count before the create still enforces the cap.
func (r *FaultRemediationReconciler) attemptsSpent(ctx context.Context, p *nodePass,
	gc *common.EquivalenceGroupConfig) bool {
	if r.Config.RemediationClient.GetConfig().MaxRemediationAttempts <= 0 {
		return false
	}

	if !p.prepared {
		p.prepared = true

		state, err := r.annotationManager.PrepareRemediationAttempt(ctx, p.name, time.Time{})
		if err != nil {
			slog.WarnContext(ctx, "Failed to read remediation state before log collection; "+
				"the attempt cap is still enforced after collection",
				"node", p.name, "group", gc.EffectiveEquivalenceGroup, "error", err)
		} else {
			p.state = state
		}
	}

	return r.capped(p, gc)
}

// capped reports whether the group of gc used up maxRemediationAttempts, from the attempt counts that the pass read.
func (r *FaultRemediationReconciler) capped(p *nodePass, gc *common.EquivalenceGroupConfig) bool {
	maxAttempts := r.Config.RemediationClient.GetConfig().MaxRemediationAttempts
	if maxAttempts <= 0 || gc == nil {
		return false
	}

	return p.state.EquivalenceGroups[gc.EffectiveEquivalenceGroup].AttemptCount >= maxAttempts
}

// countUnsupported logs and counts a candidate whose action has no remediation configuration, as database mode does.
func (r *FaultRemediationReconciler) countUnsupported(ctx context.Context, node, action string, err error) {
	slog.InfoContext(ctx, "Unsupported recommended action for node", "action", action, "node", node, "error", err)
	metrics.TotalUnsupportedRemediationActions.WithLabelValues(action, node).Inc()
}

// recordNoImpactedEntity logs and counts a candidate without an entity of its scoped type, as database mode does.
func recordNoImpactedEntity(ctx context.Context, node string, f datastore.NodeFault, err error) {
	metrics.ProcessingErrors.WithLabelValues("impacted_entity_selection_error", node).Inc()
	slog.ErrorContext(ctx, "Error selecting impacted entity for remediation, fault waits",
		"error", err, "event", f.Event.GetId(), "node", node)
	tracing.RecordError(tracing.SpanFromContext(ctx), err)
}

// countSpentAttempts logs and counts a remediation that the attempt cap stops, as database mode does.
func (r *FaultRemediationReconciler) countSpentAttempts(ctx context.Context, node string,
	gc *common.EquivalenceGroupConfig, count int) {
	slog.WarnContext(ctx, "Maximum remediation attempts reached for equivalence group, giving up",
		"node", node, "group", gc.EffectiveEquivalenceGroup, "attemptCount", count,
		"maxAttempts", r.Config.RemediationClient.GetConfig().MaxRemediationAttempts)
	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusSkipped, node).Inc()
}

// remediationLabel returns the state label that the outcomes of a pass give, and the label values that it moves from
// (ADR-067, "Changes in each component"). Any failed outcome gives remediation-failed, which also moves from
// drain-succeeded. Else a succeeded outcome gives remediation-succeeded, which moves only from remediating or an
// outcome label of fault-remediation. drain-succeeded to remediation-succeeded is not a valid transition.
//
// Else a stop gives remediation-stopped, which moves from drain-succeeded and from the outcome labels. As in database
// mode, it never moves remediating, so the label of a remediation that runs stays. Else there is no label. A label of
// another module never moves.
func remediationLabel(failed, succeeded, stopped bool) (statemanager.NVSentinelStateLabelValue,
	[]statemanager.NVSentinelStateLabelValue) {
	own := []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediatingLabelValue, statemanager.RemediationSucceededLabelValue,
		statemanager.RemediationFailedLabelValue, statemanager.RemediationStoppedLabelValue,
	}

	switch {
	case failed:
		return statemanager.RemediationFailedLabelValue, append(own, statemanager.DrainSucceededLabelValue)
	case succeeded:
		return statemanager.RemediationSucceededLabelValue, own
	case stopped:
		return statemanager.RemediationStoppedLabelValue, []statemanager.NVSentinelStateLabelValue{
			statemanager.DrainSucceededLabelValue, statemanager.RemediationSucceededLabelValue,
			statemanager.RemediationFailedLabelValue, statemanager.RemediationStoppedLabelValue,
		}
	default:
		return "", nil
	}
}

// setLabel moves the state label of the node to label when its value is one of from. fault-remediation computes its
// label again in each pass (ADR-067, "Changes in each component"). When no step of the pass wrote the label, the label
// that the pass read decides. So a label that is already correct costs no Node read. An unexpected transition still
// writes the label. A failed write counts label_update_error and returns an error, so the node backs off.
func (r *FaultRemediationReconciler) setLabel(ctx context.Context, p *nodePass,
	label statemanager.NVSentinelStateLabelValue, from []statemanager.NVSentinelStateLabelValue) error {
	if label == "" {
		return nil
	}

	if read := statemanager.NVSentinelStateLabelValue(currentNodeStateLabel(p.node)); !p.labelWritten &&
		(read == label || !slices.Contains(from, read)) {
		return nil
	}

	modified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabelIfMatch(ctx, p.name, label, from...)
	if err == nil {
		return nil
	}

	slog.ErrorContext(ctx, "Error updating node label", "node", p.name, "label", label, "nodeModified", modified,
		"error", err)
	metrics.ProcessingErrors.WithLabelValues("label_update_error", p.name).Inc()

	if modified {
		return nil
	}

	return fmt.Errorf("failed to set the state label of node %s to %s: %w", p.name, label, err)
}

// recordRemediation writes the section of fault-remediation (ADR-067, "Rules for every write"). A failed write counts
// update_status_error, except a lost race, after which the pass reads a new view at once.
func (r *FaultRemediationReconciler) recordRemediation(ctx context.Context, p *nodePass,
	s datastore.RemediationStatus) error {
	if err := r.nodeStore.RecordRemediation(ctx, p.v, s); err != nil {
		if !errors.Is(err, datastore.ErrViewChanged) {
			metrics.ProcessingErrors.WithLabelValues("update_status_error", p.name).Inc()
		}

		return fmt.Errorf("failed to record the remediation section of node %s: %w", p.name, err)
	}

	return nil
}

// actions returns the maintenance.actions of the configuration.
func (r *FaultRemediationReconciler) actions() map[string]config.MaintenanceResource {
	return r.Config.RemediationClient.GetConfig().RemediationActions
}

// counts reports whether a record of node-drainer or fault-remediation counts for a module (ADR-067 safety rule "Dry
// run"). A dry-run record counts only for a module in dry run.
func counts(recordDryRun, dryRun bool) bool {
	return !recordDryRun || dryRun
}

// drainOf returns the drain of an open fault: the counting Succeeded record of node-drainer that lists the fault, or
// nil for a fault in skipped. ok is false when node-drainer did not drain or skip the fault in the session of
// fault-quarantine (ADR-067 safety rule "Remediation only after a drain"). A Running or Failed record and stopped do
// not count.
func drainOf(v *datastore.NodeView, order datastore.OrderKey, dryRun bool) (*datastore.DrainRecord, bool) {
	d := v.Drain
	if d == nil || d.Session != v.Quarantine.Session {
		return nil, false
	}

	for i := range d.Drains {
		rec := &d.Drains[i]
		if rec.State == datastore.RecordStateSucceeded && counts(rec.DryRun, dryRun) && slices.Contains(rec.Faults, order) {
			return rec, true
		}
	}

	return nil, slices.Contains(d.Skipped, order)
}

// drainPending reports whether node-drainer has not decided an open fault in the session yet (ADR-067 steps 2 and 3).
// Then no counting record, skipped or stopped lists the fault, or only a Running record lists it. The next write of
// node-drainer queues the node.
func drainPending(v *datastore.NodeView, order datastore.OrderKey, dryRun bool) bool {
	d := v.Drain
	if d == nil || d.Session != v.Quarantine.Session {
		return true
	}

	if slices.Contains(d.Skipped, order) || slices.Contains(d.Stopped, order) {
		return false
	}

	return !slices.ContainsFunc(d.Drains, func(rec datastore.DrainRecord) bool {
		return rec.State != datastore.RecordStateRunning && counts(rec.DryRun, dryRun) && slices.Contains(rec.Faults, order)
	})
}

// drainDecision returns a drain as the drain decision that drainCoversAction reads. It is nil for a skipped fault, and
// it has no scope for a drain of the whole node.
func drainDecision(drain *datastore.DrainRecord) *protos.DrainDecision {
	if drain == nil || drain.Scope == nil {
		return nil
	}

	return &protos.DrainDecision{
		Scope: &protos.Entity{EntityType: drain.Scope.EntityType, EntityValue: drain.Scope.EntityValue},
	}
}

// covering returns the counting records of the section, other than skip, that cover the open fault f. gc is the group
// config of f (ADR-067, "Which faults a record covers").
func (r *FaultRemediationReconciler) covering(s *datastore.RemediationStatus, skip *datastore.RemediationRecord,
	f datastore.NodeFault, gc *common.EquivalenceGroupConfig) []*datastore.RemediationRecord {
	actions := r.actions()

	var recs []*datastore.RemediationRecord

	for i := range s.Remediations {
		if rec := &s.Remediations[i]; rec != skip && counts(rec.DryRun, r.dryRun) &&
			covers(*rec, recordGroup(actions, *rec), f, gc) {
			recs = append(recs, rec)
		}
	}

	return recs
}

// blockedBy reports whether a counting record of the section, other than skip, blocks a new remediation of the group
// of gc. It applies the ADR-067 safety rule "Remediation only after a drain".
//
// Known limit: newRecord adds no record while another record blocks its group. So two Pending records share a group
// only after a change of maintenance.actions at a restart merges their groups. Then each record waits for the other,
// and neither creates a maintenance CR until the session ends. Nothing logs or counts that wait.
func (r *FaultRemediationReconciler) blockedBy(s *datastore.RemediationStatus, skip *datastore.RemediationRecord,
	gc *common.EquivalenceGroupConfig) bool {
	actions := r.actions()

	for i := range s.Remediations {
		if rec := &s.Remediations[i]; rec != skip && counts(rec.DryRun, r.dryRun) &&
			blocks(*rec, recordGroup(actions, *rec), gc) {
			return true
		}
	}

	return false
}

// covers reports whether rec covers the open fault f, whose group config is gc (ADR-067, "Which faults a record
// covers"). A record covers its own fault in any state. A record that is not Failed also covers another fault when
// three conditions are true. The fault is on the target of the record, or the record has no target. The group of the
// fault is the group of the record, or lists that group as superseding. The seq of the fault is at or below the Started
// of the record.
func covers(rec datastore.RemediationRecord, recGroup string, f datastore.NodeFault,
	gc *common.EquivalenceGroupConfig) bool {
	if rec.Fault == f.Order {
		return true
	}

	if rec.State == datastore.RecordStateFailed || f.Order > rec.Started || gc == nil || recGroup == "" ||
		(gc.EffectiveEquivalenceGroup != recGroup && !slices.Contains(gc.SupersedingEquivalenceGroups, recGroup)) {
		return false
	}

	return rec.Target == nil || slices.ContainsFunc(f.Event.GetEntitiesImpacted(), func(e *protos.Entity) bool {
		return e.GetEntityType() == rec.Target.EntityType && e.GetEntityValue() == rec.Target.EntityValue
	})
}

// blocks reports whether rec stops a new remediation of the group of gc (ADR-067 safety rule "Remediation only after a
// drain"). rec must be Pending or Running, and its group must be the group of gc or a group that supersedes it.
func blocks(rec datastore.RemediationRecord, recGroup string, gc *common.EquivalenceGroupConfig) bool {
	return (rec.State == datastore.RecordStatePending || rec.State == datastore.RecordStateRunning) && recGroup != "" &&
		(recGroup == gc.EffectiveEquivalenceGroup || slices.Contains(gc.SupersedingEquivalenceGroups, recGroup))
}

// recordGroup returns the equivalence group of a record, named as GetGroupConfigForAction names it, or "" for an action
// that has no remediation configuration. Such a record covers only its own fault and blocks nothing.
func recordGroup(actions map[string]config.MaintenanceResource, rec datastore.RemediationRecord) string {
	action, ok := actions[rec.Action]
	if !ok {
		return ""
	}

	if action.ImpactedEntityScope != "" && rec.Target != nil {
		return action.EquivalenceGroup + "-" + rec.Target.EntityValue
	}

	return action.EquivalenceGroup
}

// recordConfig returns the group config of a record for blocks: its group and the groups that supersede it. It
// returns nil for an action that has no remediation configuration.
func recordConfig(actions map[string]config.MaintenanceResource,
	rec datastore.RemediationRecord) *common.EquivalenceGroupConfig {
	group := recordGroup(actions, rec)
	if group == "" {
		return nil
	}

	return &common.EquivalenceGroupConfig{
		EffectiveEquivalenceGroup:    group,
		SupersedingEquivalenceGroups: actions[rec.Action].SupersedingEquivalenceGroups,
	}
}

// targetOf returns the target of a new record: the entity of a scoped action, or nil for the whole node.
func targetOf(gc *common.EquivalenceGroupConfig) *datastore.Entity {
	if gc.ImpactedEntityScope == "" {
		return nil
	}

	return &datastore.Entity{EntityType: gc.ImpactedEntityScope, EntityValue: gc.ImpactedEntityScopeValue}
}

// stopped reports whether the section of fault-remediation lists the fault in stopped.
func stopped(s *datastore.RemediationStatus, order datastore.OrderKey) bool {
	return s != nil && slices.Contains(s.Stopped, order)
}

// recordEventID returns the event ID of the fault of a record: the UID of the object, a dash and the seq. ADR-067, "The
// input of the decision code", defines it.
func recordEventID(v *datastore.NodeView, rec datastore.RemediationRecord) string {
	return v.ID + "-" + strconv.FormatInt(int64(rec.Fault), 10)
}

// copySection returns a copy of a section whose records and lists a pass can change.
func copySection(s *datastore.RemediationStatus) *datastore.RemediationStatus {
	next := *s
	next.Remediations = slices.Clone(s.Remediations)
	next.Stopped = slices.Clone(s.Stopped)
	next.Escalations = slices.Clone(s.Escalations)

	return &next
}
