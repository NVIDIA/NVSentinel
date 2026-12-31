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

// This file moves the faults of Kubernetes mode along their escalation ladders (ADR-083). The section of
// fault-remediation keeps the ladder of each fault next to its records, so one write records a tier and the record of
// its maintenance CR. A tier did not fix its fault when its record failed, or when the connector wrote the fault again
// after the record ended. When a record ends, fault-remediation asks for a report again, so the next repeat of the
// fault is written. Kubernetes mode compares seq numbers, not times.

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/escalation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// escalating reports whether fault-remediation moves faults along their escalation ladders.
func (r *FaultRemediationReconciler) escalating() bool {
	return r.Config.RemediationClient.GetConfig().Escalation.Enabled
}

// ladderOf returns the escalation of the fault with the key in the section, or nil.
func ladderOf(s *datastore.RemediationStatus, key string) *datastore.Escalation {
	if i := slices.IndexFunc(s.Escalations, func(e datastore.Escalation) bool { return e.FaultKey == key }); i >= 0 {
		return &s.Escalations[i]
	}

	return nil
}

// ladderAction returns the action of the current tier of the open fault f when escalation is on: the tier of its
// escalation, or the first tier that fault-remediation can run for a fault that has a ladder and no escalation yet. It
// returns "" when the latest event of f has no ladder, for example a report with the action NONE, and for a ladder from
// which every tier was dropped. Such a fault takes the action of its event.
func (r *FaultRemediationReconciler) ladderAction(s *datastore.RemediationStatus, f datastore.NodeFault) string {
	if !r.escalating() || escalation.Ladder(f.Event) == nil {
		return ""
	}

	if e := ladderOf(s, escalation.Key(f.Event)); e != nil && counts(e.DryRun, r.dryRun) {
		return e.Ladder[e.Tier-1]
	}

	if tiers, _ := escalation.Filter(f.Event, escalation.Ladder(f.Event), r.actions()); len(tiers) > 0 {
		return tiers[0]
	}

	return ""
}

// tierEvent returns the event of the open fault f that the maintenance template of action renders: for a fault on a
// ladder, the event with the action of its tier in place of the ladder, as in database mode.
func (r *FaultRemediationReconciler) tierEvent(f datastore.NodeFault, action string) *protos.HealthEvent {
	if !r.escalating() || escalation.Ladder(f.Event) == nil {
		return f.Event
	}

	return escalation.TierEvent(f.Event, action)
}

// recordLadder records the escalation of an open fault that got the record of its first tier in this pass. rec is that
// record. A fault without a ladder, or one that already has its escalation, records nothing.
func (r *FaultRemediationReconciler) recordLadder(ctx context.Context, p *nodePass, next *datastore.RemediationStatus,
	f datastore.NodeFault, rec datastore.RemediationRecord) {
	key := escalation.Key(f.Event)
	if !r.escalating() || escalation.Ladder(f.Event) == nil || ladderOf(next, key) != nil {
		return
	}

	tiers := r.ladderTiers(ctx, f.Event, key)
	if len(tiers) == 0 {
		return
	}

	slog.InfoContext(ctx, "Starting the escalation ladder of the fault", "node", p.name, "fault", key,
		"ladder", tiers, "request", rec.Request)

	next.Escalations = append(next.Escalations, datastore.Escalation{FaultKey: key, Ladder: tiers, Tier: 1,
		Request: rec.Request, DryRun: r.dryRun})
}

// decideLadder decides an open fault that has an escalation (ADR-083). It returns false when the fault has none, and
// the pass decides it as any other fault. The record of the current tier decides: a Pending or Running record covers
// the fault. An ended record covers each write of the fault up to the end of the record. A later write shows that the
// tier did not fix the fault, and the fault takes the next step of its ladder (see escalation.NextStep).
func (r *FaultRemediationReconciler) decideLadder(ctx context.Context, p *nodePass, d *decisions,
	f datastore.NodeFault, drain *datastore.DrainRecord) (candidateOutcome, bool) {
	if !r.escalating() {
		return outcomeNone, false
	}

	e := ladderOf(d.next, escalation.Key(f.Event))
	if e == nil {
		return outcomeNone, false
	}

	// A ladder of dry run does not count in live mode, also when it ended, as for records.
	if !counts(e.DryRun, r.dryRun) {
		r.dropLadder(ctx, p, d, e)

		return outcomeNone, false
	}

	// A tier with no maintenance CR ended the ladder with the operator: CONTACT_SUPPORT, or a tier that the attempt
	// cap stopped.
	if e.Request == "" {
		return outcomeFailed, true
	}

	rec := r.tierRecord(d.next, e)
	if rec == nil {
		r.dropLadder(ctx, p, d, e)

		return outcomeNone, false
	}

	r.keepEnd(ctx, p, d, e, rec)

	switch {
	case rec.State == datastore.RecordStatePending:
		return outcomeNone, true
	case rec.State == datastore.RecordStateRunning:
		return outcomeSucceeded, true
	case f.Order <= rec.Finished:
		return r.endedTierOutcome(ctx, p, e, rec), true
	}

	return r.climbLadder(ctx, p, d, f, drain, e, rec)
}

// dropLadder removes the escalation e, which does not count in this mode or whose tier has no counting record, so the
// pass decides its fault as a new one and starts the ladder again at its first tier. A ladder of dry run does not
// count after dry run is turned off, in the same quarantine session. The same write records a tier and its record, and
// a record stays until its session ends, so a counting ladder loses its record only through an earlier release.
func (r *FaultRemediationReconciler) dropLadder(ctx context.Context, p *nodePass, d *decisions,
	e *datastore.Escalation) {
	slog.InfoContext(ctx, "The escalation of the fault has no record of its tier, starting the ladder again",
		"node", p.name, "fault", e.FaultKey, "tier", e.Tier, "request", e.Request)

	key := e.FaultKey
	d.next.Escalations = slices.DeleteFunc(d.next.Escalations,
		func(x datastore.Escalation) bool { return x.FaultKey == key })
}

// tierRecord returns the counting record of the maintenance CR of the current tier of e, or nil.
func (r *FaultRemediationReconciler) tierRecord(s *datastore.RemediationStatus,
	e *datastore.Escalation) *datastore.RemediationRecord {
	for i := range s.Remediations {
		if rec := &s.Remediations[i]; rec.Request == e.Request && counts(rec.DryRun, r.dryRun) {
			return rec
		}
	}

	return nil
}

// keepEnd sets the end of the ended record rec of the current tier of e when the record has none. An older
// fault-remediation ends a record with no end, because it does not know the field. Its write also replaces the list of
// records. With no end, each write of the fault looks like a write after the end, and the fault would take the next
// step with no new report. So the pass sets the end to the Latest of the pass, and the next write of the fault decides.
// The connector can have written the repeat that the older release asked for before this end, so the pass also asks
// for a report again up to its Latest.
func (r *FaultRemediationReconciler) keepEnd(ctx context.Context, p *nodePass, d *decisions,
	e *datastore.Escalation, rec *datastore.RemediationRecord) {
	if rec.Finished != 0 || (rec.State != datastore.RecordStateSucceeded && rec.State != datastore.RecordStateFailed) {
		return
	}

	slog.InfoContext(ctx, "The record of the tier of the fault has no end, setting it to now", "node", p.name,
		"fault", e.FaultKey, "tier", e.Tier, "request", rec.Request, "end", p.v.Latest)

	rec.Finished, d.ended = p.v.Latest, true
	d.next.ReportAgainUpTo = max(d.next.ReportAgainUpTo, p.v.Latest)
}

// endedTierOutcome returns the label outcome of a fault whose tier ended in the record rec and that the connector has
// not written again since. An ended ladder gives remediation-failed (ADR-083). A failed maintenance CR that leaves no
// later maintenance tier also gives remediation-failed: the last tier, or a tier before CONTACT_SUPPORT. A Failed
// ExternalRemediationRequest record can also be a deleted request, which gives the node back, so the pass reads the
// request. While a later maintenance tier can still run, or the tier runs again because it had no maintenance CR, the
// node does not look like it needs an operator.
func (r *FaultRemediationReconciler) endedTierOutcome(ctx context.Context, p *nodePass, e *datastore.Escalation,
	rec *datastore.RemediationRecord) candidateOutcome {
	if e.Ended {
		return outcomeFailed
	}

	if rec.State != datastore.RecordStateFailed || rec.RequestNotCreated || !lastMaintenanceTier(e) {
		return outcomeSucceeded
	}

	state, ok := r.tierState(ctx, p, rec)

	switch {
	case !ok:
		return outcomeNone // the pass reports the read error, so the node backs off
	case state == crstatus.CRStateFailed:
		return outcomeFailed
	default:
		return outcomeSucceeded
	}
}

// lastMaintenanceTier reports whether no maintenance CR can follow the current tier of e: it is the last tier, or the
// next tier is CONTACT_SUPPORT.
func lastMaintenanceTier(e *datastore.Escalation) bool {
	switch escalation.NextStep(e.Ladder, e.Tier, false, func(string) bool { return true }) {
	case escalation.StepEnd, escalation.StepHandoff:
		return true
	case escalation.StepNext, escalation.StepReturned, escalation.StepNarrowDrain:
	}

	return false
}

// exemptFromCap reports whether the attempt cap skips the record rec when its maintenance CR is created for the fault
// q. Only a tier after the first tier of a ladder skips it, only for the fault of that ladder, and only while
// escalation is on. Another fault that takes the place of the record did not climb a ladder, so the cap counts it.
// With escalation off, a later tier that an earlier pass decided counts as any other remediation.
func (r *FaultRemediationReconciler) exemptFromCap(next *datastore.RemediationStatus, rec *datastore.RemediationRecord,
	q datastore.NodeFault) bool {
	if !rec.Escalated || !r.escalating() {
		return false
	}

	e := ladderOf(next, escalation.Key(q.Event))

	return e != nil && e.Request == rec.Request
}

// climbLadder takes the next step of a fault that the connector wrote again after the record of its tier ended
// (ADR-083). An ended ladder stays with the operator, except after an ExternalRemediationRequest that someone deleted
// or that succeeded: the external system gave the node back, so the tier runs again.
func (r *FaultRemediationReconciler) climbLadder(ctx context.Context, p *nodePass, d *decisions,
	f datastore.NodeFault, drain *datastore.DrainRecord, e *datastore.Escalation,
	rec *datastore.RemediationRecord) (candidateOutcome, bool) {
	state, ok := r.tierState(ctx, p, rec)
	if !ok {
		return outcomeNone, true // the pass reports the read error, so the node backs off
	}

	returned := r.returnedByExternalSystem(rec.Action, state)

	if e.Ended && !returned {
		return outcomeFailed, true
	}

	if rec.RequestNotCreated {
		logNoTierResult(ctx, p.name, e)

		return r.startTier(ctx, p, d, f, drain, e, e.Tier, e.Tier > 1), true
	}

	step := escalation.NextStep(e.Ladder, e.Tier, returned, r.drainCovers(f, drain))

	switch step {
	case escalation.StepReturned:
		logReturnedTier(ctx, p.name, e.FaultKey, e.Tier, e.Ladder[e.Tier-1], state)

		return r.startTier(ctx, p, d, f, drain, e, e.Tier, false), true
	case escalation.StepNarrowDrain:
		holdNarrowDrain(ctx, p.name, e.FaultKey, e.Tier, e.Ladder[e.Tier-1], e.Ladder[e.Tier])

		return r.startTier(ctx, p, d, f, drain, e, e.Tier, false), true
	case escalation.StepEnd:
		return r.endNodeLadder(ctx, p.name, e, metrics.EscalationHeldLastTier), true
	case escalation.StepHandoff:
		e.Tier, e.Request = e.Tier+1, ""

		metrics.EscalationTiersStarted.WithLabelValues(protos.RecommendedAction_CONTACT_SUPPORT.String()).Inc()

		return r.endNodeLadder(ctx, p.name, e, metrics.EscalationHeldHandoff), true
	case escalation.StepNext:
	}

	logNextTier(ctx, p.name, e.FaultKey, e.Tier+1, e.Ladder[e.Tier], rec.Action)

	return r.startTier(ctx, p, d, f, drain, e, e.Tier+1, true), true
}

// drainCovers returns whether the drain of the open fault f covers an action. An action that fault-remediation cannot
// resolve for f counts as covered, so startTier reports it.
func (r *FaultRemediationReconciler) drainCovers(f datastore.NodeFault,
	drain *datastore.DrainRecord) func(action string) bool {
	return func(action string) bool {
		gc, err := common.GetGroupConfigForAction(r.actions(), action, f.Event)

		return err != nil || gc == nil || drainCoversAction(drainDecision(drain), gc)
	}
}

// tierState returns the state of the maintenance CR of an ended tier. A Succeeded record gives CRStateSucceeded. A
// Failed record gives CRStateFailed, also when its maintenance CR was deleted later, except for an
// ExternalRemediationRequest, whose maintenance CR the pass reads: a deleted request gives the node back, and a failed
// one does not. ok is false when the read failed.
func (r *FaultRemediationReconciler) tierState(ctx context.Context, p *nodePass,
	rec *datastore.RemediationRecord) (crstatus.CRState, bool) {
	if rec.State == datastore.RecordStateSucceeded {
		return crstatus.CRStateSucceeded, true
	}

	if !escalation.IsHandoff(rec.Action, r.actions()) {
		return crstatus.CRStateFailed, true
	}

	return r.requestState(ctx, p, *rec)
}

// logNoTierResult logs a tier that runs again because its record ended before its maintenance CR existed. A tier with
// no result of a maintenance CR does not escalate (ADR-083).
func logNoTierResult(ctx context.Context, node string, e *datastore.Escalation) {
	slog.InfoContext(ctx, "The tier of the fault ended with no maintenance CR, repeating its tier",
		"node", node, "fault", e.FaultKey, "tier", e.Tier, "action", e.Ladder[e.Tier-1])
}

// endNodeLadder ends the ladder of e and returns remediation-failed: the node stays with the operator. fault-quarantine
// holds the fault, because only such a fault is a candidate.
func (r *FaultRemediationReconciler) endNodeLadder(ctx context.Context, node string, e *datastore.Escalation,
	reason string) candidateOutcome {
	e.Ended = true

	countLadderEnd(ctx, node, e.FaultKey, reason)

	return outcomeFailed
}

// startTier adds the record of a tier of e for the open fault f: the current tier again, or the next tier. The
// escalation moves to the tier only when the pass adds the record. Else the fault waits, for example while another
// record blocks the group of the tier, and a later pass decides it again. An escalated record is not counted by the
// attempt cap: the next tier, or a later tier that runs again because it had no maintenance CR. A new record reopens
// an ended ladder: an external system that gave the node back gets its tier again, and the result of that tier decides
// the label.
func (r *FaultRemediationReconciler) startTier(ctx context.Context, p *nodePass, d *decisions,
	f datastore.NodeFault, drain *datastore.DrainRecord, e *datastore.Escalation, tier int,
	escalated bool) candidateOutcome {
	action := e.Ladder[tier-1]

	gc, err := common.GetGroupConfigForAction(r.actions(), action, f.Event)
	if errors.Is(err, eventutil.ErrNoImpactedEntity) {
		recordNoImpactedEntity(ctx, p.name, f, err)

		return outcomeWaiting
	}

	if gc == nil {
		d.once(f, func() { r.countUnsupported(ctx, p.name, action, err) })

		return outcomeFailed
	}

	if outcome, covered := r.coveredOutcome(p, d.next, f, gc); covered {
		return outcome // a record of another fault covers this write of the fault
	}

	added := len(d.next.Remediations)
	outcome := r.newRecord(ctx, p, d, f, drain, gc, action, escalated)

	if len(d.next.Remediations) > added {
		e.Tier, e.Request, e.Ended = tier, d.next.Remediations[added].Request, false
	}

	return outcome
}

// clearLadders removes from the section the escalation of each fault that is no longer open, once the record of its
// tier is neither Pending nor Running (ADR-083, "Clearing"). A healthy event removes a fault from the object, and a
// partial one removes only the faults of the codes that it lists. In Kubernetes mode, each fault has one error code.
func (r *FaultRemediationReconciler) clearLadders(v *datastore.NodeView, next *datastore.RemediationStatus) {
	if len(next.Escalations) == 0 {
		return
	}

	open := make(map[string]bool, len(v.Faults))
	for _, f := range v.Faults {
		open[escalation.Key(f.Event)] = true
	}

	next.Escalations = slices.DeleteFunc(next.Escalations, func(e datastore.Escalation) bool {
		if open[e.FaultKey] {
			return false
		}

		rec := r.tierRecord(next, &e)

		return rec == nil ||
			(rec.State != datastore.RecordStatePending && rec.State != datastore.RecordStateRunning)
	})
}

// endCappedTier ends the ladder whose current tier is the record rec, after the attempt cap stopped rec before its
// maintenance CR. A tier with no result of a maintenance CR does not escalate (ADR-083), so the fault does not climb
// past a group that has no attempts left. The tier keeps no maintenance CR, so the ladder stays ended until the fault
// clears or the session ends.
func endCappedTier(next *datastore.RemediationStatus, rec *datastore.RemediationRecord) {
	for i := range next.Escalations {
		if e := &next.Escalations[i]; e.Request == rec.Request {
			e.Request, e.Ended = "", true
		}
	}
}

// sameLadders reports whether two lists of escalations are equal.
func sameLadders(a, b []datastore.Escalation) bool {
	return slices.EqualFunc(a, b, func(x, y datastore.Escalation) bool {
		return x.FaultKey == y.FaultKey && slices.Equal(x.Ladder, y.Ladder) && x.Tier == y.Tier && x.Request == y.Request &&
			x.Ended == y.Ended && x.DryRun == y.DryRun
	})
}
