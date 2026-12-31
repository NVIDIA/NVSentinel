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
	"cmp"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// A stop rule set of ADR-064 stops a fault in Kubernetes mode (ADR-067 step 5, "Remediation candidates"). The stopped
// fault gets no record and no maintenance CR, and the stop counts once. As in database mode, a stop first runs its log
// collector, unless the node already reads remediation-stopped. The stop moves the state label from drain-succeeded,
// but not from remediating. The first Node update of fault-remediation fails, so a later pass writes again. An
// evaluation error decides nothing for the fault.
func TestNodeStoreRemediation_StopRuleSets_StopOnlyTheMatchedFault(t *testing.T) {
	// stopXID79 stops a fault with the error code 79 on a Node with the label of the scenario nodes. So it reads the
	// event of the fault and the Node of the pass.
	stopXID79 := config.RemediationRuleSet{
		RuleSet: ruleset.RuleSet{Name: "stop-xid-79", Match: ruleset.Match{All: []ruleset.Rule{
			{Kind: ruleset.KindHealthEvent, Expression: `"79" in event.errorCode`},
			{Kind: ruleset.KindNode, Expression: `node.metadata.labels["kubernetes.io/os"] == "linux"`},
		}}},
		Remediation: &config.RemediationOutcome{Stop: ruleset.Stop{Stop: true}},
	}
	// The rule reads a label that the scenario nodes do not have, so its evaluation fails.
	broken := stopRuleSet("stop-on-missing-label", ruleset.KindNode,
		`node.metadata.labels["example.com/missing"] == "off"`)
	reboot := protos.RecommendedAction_RESTART_BM

	tests := []struct {
		name    string
		ruleSet config.RemediationRuleSet
		action  protos.RecommendedAction
		code    string                                 // the error code of the fault
		label   statemanager.NVSentinelStateLabelValue // the state label before the drain, when set
		jobs    int                                    // the log-collector Jobs before the decision
		stopped bool                                   // the rule set stops the fault
		broken  bool                                   // the evaluation of the rule set fails
		want    statemanager.NVSentinelStateLabelValue // the state label after the decision
	}{
		{name: "the rule set matches the fault", ruleSet: stopXID79, action: reboot, code: "79", jobs: 1,
			stopped: true, want: statemanager.RemediationStoppedLabelValue},
		{name: "the rule set does not match the fault", ruleSet: stopXID79, action: reboot, code: "95", jobs: 1,
			want: statemanager.RemediationSucceededLabelValue},
		{name: "a remediation of another fault runs", ruleSet: stopXID79, action: reboot, code: "79",
			label: statemanager.RemediatingLabelValue, jobs: 1, stopped: true, want: statemanager.RemediatingLabelValue},
		{name: "an unsupported action on a node that reads remediation-stopped", ruleSet: stopXID79,
			action: protos.RecommendedAction_CONTACT_SUPPORT, code: "79", label: statemanager.RemediationStoppedLabelValue,
			stopped: true, want: statemanager.RemediationStoppedLabelValue},
		{name: "the rule set cannot be evaluated", ruleSet: broken, action: reboot, code: "79", broken: true,
			want: statemanager.DrainSucceededLabelValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator, err := ruleset.Compile([]config.RemediationRuleSet{tt.ruleSet})
			require.NoError(t, err)

			matches := stopRuleSetCount("nvsentinel_rule_set_matches_total", tt.ruleSet.Name)
			errs := stopRuleSetCount("nvsentinel_rule_set_errors_total", tt.ruleSet.Name)

			node := scenarioNode(t, "fr-stop")
			writes := &testutils.Faults{Method: http.MethodPut, Path: "/api/v1/nodes/" + node} // also counts the reads
			writes.Fail.Store(1)

			s := startRemediation(t, remediationOptions{LogCollector: true, Faults: []*testutils.Faults{writes},
				RuleSets: evaluator})

			fault := scenarioFault(node, tt.action, scenarioCode(tt.code))
			s.apply(t, fault)
			seq := scenarioSeqOf(t, s, node, fault)
			s.quarantine(t, node)

			if tt.label != "" {
				require.NoError(t, scenarioPatchNode(t.Context(), node, map[string]any{"metadata": map[string]any{
					"labels": map[string]any{statemanager.NVSentinelStateLabelKey: string(tt.label)},
				}}))
			}

			s.drained(t, node, nil, seq)

			// A NONE fault that fault-quarantine does not hold changes the object, so it queues a pass.
			poke := func(gpu int) {
				s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(gpu))))
			}

			if tt.jobs > 0 {
				job := scenarioWaitJobs(t, node, tt.jobs)[0]
				assert.Equal(t, scenarioEventID(t, s, node, seq), job.Labels[scenarioJobEventLabel],
					"the log-collector Job has the event ID of the fault")

				section := s.section(node)
				require.NotNil(t, section)
				assert.NotContains(t, section.Stopped, int64(seq), "a stop waits for its log collector")

				scenarioCompleteJobs(t, node)
				poke(9)
			}

			switch {
			case tt.stopped:
				require.Eventually(t, func() bool {
					section := s.section(node)

					return section != nil && slices.Contains(section.Stopped, int64(seq))
				}, scenarioTimeout, scenarioTick, "fault-remediation must list the fault in stopped")
			case tt.broken:
				require.Eventually(t, func() bool {
					return testutil.ToFloat64(metrics.ProcessingErrors.WithLabelValues("rule_set_evaluation_error",
						node)) > 0 && stopRuleSetCount("nvsentinel_rule_set_errors_total", tt.ruleSet.Name) > errs
				}, scenarioTimeout, scenarioTick, "fault-remediation must count the evaluation error")
			default:
				scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning,
					"a fault that the rule set does not match gets its maintenance CR")
			}

			require.Eventually(t, func() bool { return scenarioLabel(node) == string(tt.want) }, scenarioTimeout,
				scenarioTick, "the state label of node %s must be %s", node, tt.want)

			// Only a row that moves the state label sends a Node update, and the first Node update fails.
			moves := cmp.Or(tt.label, statemanager.DrainSucceededLabelValue) != tt.want
			require.Equal(t, moves, writes.Fail.Load() == 0, "only a row that moves the state label uses the injected failure")

			if !tt.stopped && !tt.broken {
				return
			}

			stops := 0.0
			if tt.stopped {
				stops = 1
			}

			passes := writes.Count(http.MethodGet)
			poke(10)
			scenarioNever(t, func() string {
				requests, err := scenarioRequests(rebootNodeGVR)
				if err != nil {
					return err.Error()
				}

				jobs, err := scenarioJobs()
				if err != nil {
					return err.Error()
				}

				section, label := s.section(node), scenarioLabel(node)
				counted := testutil.ToFloat64(metrics.EventsProcessed.WithLabelValues(metrics.CRStatusStopped, node))
				won := stopRuleSetCount("nvsentinel_rule_set_matches_total", tt.ruleSet.Name) - matches

				if len(requests[node]) > 0 || len(jobs[node]) != tt.jobs || section == nil ||
					len(section.Remediations) > 0 || label != string(tt.want) || counted != stops || won != stops {
					return fmt.Sprintf("node %s has the maintenance CRs %v, %d log-collector Jobs, the section %+v, "+
						"the state label %q, %v counted stops and %v rule set wins", node, requests[node],
						len(jobs[node]), section, label, counted, won)
				}

				return ""
			})
			require.Greater(t, writes.Count(http.MethodGet), passes, "passes of node %s run in the window", node)
		})
	}
}

// A stop rule set of ADR-064 also decides a fault that takes the place of a Pending record (ADR-067 step 4). Step 5
// decides the stops after step 4, so such a fault has no stop decision yet when step 4 reads it. The own fault of a
// Pending record clears while the log collector of the record runs. A drained fault of the same group can take its
// place, but a stop rule set matches that fault. So no maintenance CR and no attempt count must follow. The record
// fails, and the fault gets its stop, after its own log collector, and the label remediation-stopped.
func TestNodeStoreRemediation_StopRuleSets_StopAFaultThatTakesThePlaceOfARecord(t *testing.T) {
	evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
		stopRuleSet("stop-xid-95", ruleset.KindHealthEvent, `"95" in event.errorCode`),
	})
	require.NoError(t, err)

	node := scenarioNode(t, "fr-stand-in")
	s := startRemediation(t, remediationOptions{MaxAttempts: 3, LogCollector: true, RuleSets: evaluator})

	own := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, own)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStatePending, "the drained fault gets a Pending record")
	scenarioWaitJobs(t, node, 1)

	standIn := scenarioFault(node, protos.RecommendedAction_RESTART_BM, scenarioOnGPU(scenarioGPU(2)),
		scenarioCode("95"))
	s.apply(t, standIn)
	standInSeq := scenarioSeqOf(t, s, node, standIn)
	s.quarantine(t, node) // fault-quarantine holds both faults
	s.apply(t, scenarioHealthy(own))
	s.drained(t, node, nil, standInSeq)

	// The log collector of the record ends, so the next pass decides the record. A NONE fault that fault-quarantine
	// does not hold queues that pass. The stop then runs its own log collector first, as in database mode.
	scenarioCompleteJobs(t, node)
	s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(9))))
	scenarioWaitJobs(t, node, 2)
	scenarioCompleteJobs(t, node)
	s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(10))))

	require.Eventually(t, func() bool {
		section := s.section(node)
		rec := scenarioRecordIn(section, seq)

		return rec != nil && rec.State == v1alpha1.RecordStateFailed &&
			slices.Contains(section.Stopped, int64(standInSeq)) &&
			scenarioLabel(node) == string(statemanager.RemediationStoppedLabelValue)
	}, scenarioTimeout, scenarioTick, "the record fails, and the fault gets its stop and remediation-stopped")

	scenarioNever(t, func() string {
		n := scenarioLiveNode(node)
		if n == nil {
			return fmt.Sprintf("node %s cannot be read", node)
		}

		if attempts := scenarioAttemptCount(n, scenarioRestartGroup); attempts > 0 {
			return fmt.Sprintf("node %s has %d attempts for a stopped fault", node, attempts)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR)
	})
}

// A rule set with an action does not give a repair to a fault with the action NONE (ADR-067 step 4). The own fault of a
// Pending record clears while the log collector of the record runs. A drained NONE fault that fault-quarantine holds
// matches a rule set that selects the action of the record. No maintenance CR must follow, and the record fails.
func TestNodeStoreRemediation_ActionRuleSets_NoneFaultNeverTakesThePlaceOfARecord(t *testing.T) {
	evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
		actionRuleSet("reboot-xid-95", ruleset.KindHealthEvent, `"95" in event.errorCode`, "RESTART_BM"),
	})
	require.NoError(t, err)

	node := scenarioNode(t, "fr-none-stand-in")
	s := startRemediation(t, remediationOptions{LogCollector: true, RuleSets: evaluator})

	own := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, own)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStatePending, "the drained fault gets a Pending record")
	scenarioWaitJobs(t, node, 1)

	none := scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(2)), scenarioCode("95"))
	s.apply(t, none)
	noneSeq := scenarioSeqOf(t, s, node, none)
	s.quarantine(t, node) // fault-quarantine holds both faults
	s.apply(t, scenarioHealthy(own))
	s.drained(t, node, nil, noneSeq)

	// The log collector of the record ends. A NONE fault that fault-quarantine does not hold queues the next pass.
	scenarioCompleteJobs(t, node)
	s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(9))))

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed, "the record of the cleared fault must fail")
	scenarioNever(t, func() string { return scenarioRequestsDiff(node, rebootNodeGVR) })
}

// A fault with its own record keeps the decision of the record, as an event with a recorded decision does in database
// mode. So only a candidate with no own record of the mode of fault-remediation runs the stop rule sets.
func TestStopCandidate_Records_KeepTheirDecision(t *testing.T) {
	reset := unitReset(10, "48", unitGPU1)
	own := datastore.RemediationRecord{
		Action: "COMPONENT_RESET", Target: unitGPUTarget(unitGPU1), Fault: reset.Order, Started: reset.Order,
		State: datastore.RecordStateSucceeded,
	}

	ownDryRun, other := own, own
	ownDryRun.DryRun = true
	other.Fault = 20

	evaluator, err := ruleset.Compile([]config.RemediationRuleSet{
		stopRuleSet("stop-all", ruleset.KindHealthEvent, "true"),
	})
	require.NoError(t, err)

	tests := []struct {
		name    string
		records []datastore.RemediationRecord
		want    bool // the rule sets stop the fault
	}{
		{name: "no record", want: true},
		{name: "own record", records: []datastore.RemediationRecord{own}},
		{name: "own dry-run record and a live module", records: []datastore.RemediationRecord{ownDryRun}, want: true},
		{name: "record of another fault", records: []datastore.RemediationRecord{other}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := unitReconciler(restartAndResetRemediationActions, 0, &MockNodeAnnotationManager{})
			r.Config.RuleSets = evaluator

			v := unitView([]datastore.NodeFault{reset}, unitDrained(nil, reset), tt.records...)
			p := &nodePass{name: "unit-stop", v: v, node: &corev1.Node{}, held: unitHeld(reset)}
			d := &decisions{next: copySection(v.Remediation)}

			outcome, decided, _ := r.ruleSetCandidate(t.Context(), p, d, reset)
			assert.Equal(t, tt.want, decided && outcome == outcomeStopped)
			assert.Equal(t, tt.want, slices.Contains(d.next.Stopped, reset.Order), "a stop lists the fault in stopped")
		})
	}
}

// stopRuleSetCount returns the count of the rule set counter metric for the rule set name, or 0 when the metric has no
// such series. It uses no testing.T, so a condition function can call it.
func stopRuleSetCount(metric, name string) float64 {
	families, err := crmetrics.Registry.Gather()
	if err != nil {
		return -1
	}

	for _, family := range families {
		for _, m := range family.GetMetric() {
			if family.GetName() == metric && slices.ContainsFunc(m.GetLabel(), func(l *dto.LabelPair) bool {
				return l.GetName() == "rule_set" && l.GetValue() == name
			}) {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}
