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
	"fmt"
	"maps"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// This file holds the require.Never scenarios of fault-remediation in Kubernetes mode (ADR-067, "Safety rules"). Each
// scenario first writes its input. A scenario with no act to wait for then proves that the passes of its input ran. It
// waits for a pass that reads the input, or it counts the API calls of fault-remediation.

// TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest proves the inputs of a remediation (ADR-067,
// "Remediation only after a drain"). A fault gets a remediation only when the active session of its Node holds it and
// node-drainer drained it in that session. A fault with the action NONE gets no remediation. Then a fault-remediation
// with an attempt cap and a stop rule set runs a pass of each input again. It must not count an attempt or stop a
// fault. Neither fault-remediation updates the Node of an input.
//
// TestDrainOf_Views_NeedASucceededRecordOfTheSession covers each drain state: Running, Failed, stopped, an earlier
// session and dry run. So this table runs only one drain that is not done through the loop.
func TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest(t *testing.T) {
	var s *remediationScenario

	// held writes a fault that fault-remediation can remediate, quarantines the node and returns the seq of the fault.
	held := func(t *testing.T, node string) datastore.OrderKey {
		t.Helper()

		s.apply(t, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
		s.quarantine(t, node)

		return scenarioSeqs(t, s, node)[0]
	}

	tests := []struct {
		name string
		// label is the state label that the input leaves. fault-remediation must not change it.
		label statemanager.NVSentinelStateLabelValue
		// section is true when the view alone shows work, so fault-remediation reads the Node and writes its section.
		// With no such work, a pass writes nothing (ADR-067, "How the consumers reconcile a node").
		section bool
		input   func(t *testing.T, node string)
		after   func(t *testing.T, node string)
	}{
		{
			name:    "a drained fault that fault-quarantine does not hold",
			label:   statemanager.DrainSucceededLabelValue,
			section: true,
			input: func(t *testing.T, node string) {
				held(t, node)

				// The second fault opens after the quarantine, so the annotation of fault-quarantine does not hold it.
				s.apply(t, scenarioFault(node, protos.RecommendedAction_RESTART_BM, scenarioCode("31")))

				seqs := scenarioSeqs(t, s, node)
				require.Len(t, seqs, 2)
				s.drained(t, node, nil, seqs[1])
			},
		},
		{
			name:  "a drain that runs",
			label: statemanager.QuarantinedLabelValue,
			input: func(t *testing.T, node string) {
				seq := held(t, node)
				s.seedDrain(t, node, scenarioDrainSection(scenarioSession(t, s, node), datastore.RecordStateRunning, false, seq))
			},
		},
		{
			name: "a quarantine in dry run and fault-remediation out of dry run",
			input: func(t *testing.T, node string) {
				s.apply(t, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
				scenarioQuarantine(t, s, node, true)
				s.drained(t, node, nil, scenarioSeqs(t, s, node)...)

				require.Equal(t, v1alpha1.QuarantineStateWouldQuarantine,
					scenarioObject(t, s, node).Status.FaultQuarantine.State)
			},
		},
		{
			name:  "a released quarantine",
			label: statemanager.DrainSucceededLabelValue,
			input: func(t *testing.T, node string) {
				seq := held(t, node)
				s.release(t, node, false)
				s.drained(t, node, nil, seq)
			},
		},
		{
			name:  "the object of an earlier Node",
			label: statemanager.DrainSucceededLabelValue,
			input: func(t *testing.T, node string) {
				s.apply(t, scenarioFault(node, protos.RecommendedAction_RESTART_BM))

				// The new Node gets the quarantine and the drain, so only the UID shows that the object is of the
				// earlier Node.
				scenarioRecreateNode(t, node)
				s.quarantine(t, node)
				s.drained(t, node, nil, scenarioSeqs(t, s, node)...)

				n, err := testClient.CoreV1().Nodes().Get(t.Context(), node, metav1.GetOptions{})
				require.NoError(t, err)

				owners := scenarioObject(t, s, node).OwnerReferences
				require.Len(t, owners, 1)
				require.NotEqual(t, n.UID, owners[0].UID, "the NodeHealth object must belong to the earlier Node")
			},
		},
		{
			name:  "a drained fault whose recommended action is NONE",
			label: statemanager.DrainSucceededLabelValue,
			input: func(t *testing.T, node string) {
				scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_NONE))
			},
			after: func(t *testing.T, node string) {
				// NONE asks for no remediation, so fault-remediation counts no unsupported action for it.
				assert.Zero(t, getCounterVecValue(t, metrics.TotalUnsupportedRemediationActions,
					protos.RecommendedAction_NONE.String(), node))
			},
		},
	}

	// updates counts the Node updates of fault-remediation for each node, so a label or annotation write that a later
	// pass removes also fails the test. The nodes come before fault-remediation starts, because each counter needs the
	// name of its node.
	nodes := make([]string, len(tests))
	updates := make([]*testutils.Faults, len(tests))

	for i := range tests {
		nodes[i] = scenarioNode(t, "fr-never")
		updates[i] = &testutils.Faults{Method: http.MethodPut, Path: "/api/v1/nodes/" + nodes[i]}
	}

	// With the log collector, a record that fault-remediation writes by mistake also gets a log-collector Job.
	s = startRemediation(t, remediationOptions{LogCollector: true, Faults: updates})

	for i, tt := range tests {
		require.True(t, t.Run(tt.name, func(t *testing.T) {
			t.Logf("The input is on node %s", nodes[i])
			tt.input(t, nodes[i])
			require.Equal(t, string(tt.label), scenarioNodeLabel(t, nodes[i]))
		}), "the input of %q must be in place", tt.name)
	}

	// acted also reads the remediation annotation of each node, which an attempt count writes.
	acted := func() string {
		for i, node := range nodes {
			if count := updates[i].Count(http.MethodPut); count > 0 {
				return fmt.Sprintf("fault-remediation updated node %s %d times", node, count)
			}

			n := scenarioLiveNode(node)
			if n == nil {
				return fmt.Sprintf("node %s cannot be read", node)
			}

			if state, ok := n.Annotations[annotation.AnnotationKey]; ok {
				return fmt.Sprintf("node %s has the remediation annotation %s", node, state)
			}
		}

		return scenarioActed(s, nodes...)
	}

	scenarioWaitPass(t, s, nodes...)
	scenarioNever(t, acted)

	// A start lists each object, so each input gets a pass again. With the cap, an attempt count writes the remediation
	// annotation. The rule set matches each fault of the inputs, so a stop starts a log-collector Job or lists the fault
	// in stopped.
	stopAll, err := ruleset.Compile([]config.RemediationRuleSet{
		stopRuleSet("stop-all", ruleset.KindHealthEvent, "true"),
	})
	require.NoError(t, err)

	s.restart(t, remediationOptions{LogCollector: true, MaxAttempts: 2, RuleSets: stopAll, Faults: updates})
	scenarioWaitPass(t, s, nodes...)
	scenarioNever(t, acted)

	for i, tt := range tests {
		assert.Equal(t, string(tt.label), scenarioNodeLabel(t, nodes[i]),
			"%s: fault-remediation must not change the state label", tt.name)

		object, err := scenarioGetObject(s, nodes[i])
		require.NoError(t, err)
		assert.Equal(t, tt.section, object != nil && object.Status.FaultRemediation != nil,
			"%s: fault-remediation writes its section only when the view shows work", tt.name)

		if tt.after != nil {
			tt.after(t, nodes[i])
		}
	}
}

// TestNodeStoreRemediation_PartialDrainOtherAction_NeverReboots proves that a partial drain allows only a remediation
// of its scope (ADR-067, "Remediation only after a drain"; ADR-071). A fault that the drain does not allow does not
// hold back the other faults.
func TestNodeStoreRemediation_PartialDrainOtherAction_NeverReboots(t *testing.T) {
	s := startRemediation(t, remediationOptions{})
	node := scenarioNode(t, "fr-partial")

	s.apply(t, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
	s.apply(t, scenarioFault(node, protos.RecommendedAction_COMPONENT_RESET))

	// The reboot fault comes first in the order of the object, so each pass decides it before the reset fault.
	faults := scenarioObject(t, s, node).Spec.Checks[0].Devices[0].Faults
	require.Len(t, faults, 2)
	require.Equal(t, protos.RecommendedAction_RESTART_BM.String(), faults[0].RecommendedAction)
	require.Equal(t, protos.RecommendedAction_COMPONENT_RESET.String(), faults[1].RecommendedAction)

	reboot, reset := datastore.OrderKey(faults[0].Seq), datastore.OrderKey(faults[1].Seq)

	s.quarantine(t, node)
	s.drained(t, node, scenarioScope(scenarioGPUUUID), reboot, reset)

	resetName := scenarioRequestName(t, s, node, reset)

	require.Eventually(t, func() bool {
		return scenarioRequestsDiff(node, scenarioGPUResets, resetName) == ""
	}, scenarioTimeout, scenarioTick, "the GPUReset of the drained GPU must not wait behind the reboot fault")

	require.Eventually(t, func() bool {
		return getCounterVecValue(t, metrics.ProcessingErrors, drainScopeMismatchError, node) > 0
	}, scenarioTimeout, scenarioTick, "fault-remediation must count the reboot fault as a drain scope mismatch")

	scenarioNever(t, func() string {
		if diff := scenarioRequestsDiff(node, rebootNodeGVR); diff != "" {
			return diff
		}

		section := s.section(node)
		if section == nil {
			return fmt.Sprintf("the section of fault-remediation of node %s cannot be read", node)
		}

		if rec := scenarioRecordIn(section, reboot); rec != nil {
			return fmt.Sprintf("the reboot fault of node %s has the record %+v", node, *rec)
		}

		return ""
	})
}

// TestNodeStoreRemediation_FaultClearsDuringPending_NeverCreatesTheRequest proves that a Pending record creates no
// maintenance CR after its fault clears (ADR-067, "How the consumers reconcile a node", step 4). Here the fault clears
// while the log collector runs.
func TestNodeStoreRemediation_FaultClearsDuringPending_NeverCreatesTheRequest(t *testing.T) {
	s := startRemediation(t, remediationOptions{LogCollector: true})
	node := scenarioNode(t, "fr-clears")

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, fault)

	// A record never turns Pending again, so a Pending record after the create of the Job waits for the Job.
	scenarioWaitJobs(t, node, 1)
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStatePending, "the record must wait as Pending for its Job")

	s.apply(t, scenarioHealthy(fault))
	require.Empty(t, scenarioSeqs(t, s, node), "the healthy event must clear the fault")

	// With the Job complete, only the cleared fault stops the create.
	scenarioCompleteJobs(t, node)

	failed := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed, "the record of the cleared fault must fail")
	assert.True(t, failed.RequestNotCreated, "the record ended before its maintenance CR existed")
	scenarioNever(t, func() string {
		return scenarioRequestsDiff(node, rebootNodeGVR) + scenarioRequestsDiff(node, scenarioGPUResets)
	})

	section := s.section(node)
	require.NotNil(t, section)
	assert.Zero(t, section.ReportAgainUpTo, "a Pending record that fails makes no report-again request")
}

// TestNodeStoreRemediation_DryRun_RecordsSucceededWithoutARequest proves that fault-remediation in dry run records
// Succeeded in place of Running (ADR-067, "How the consumers reconcile a node", step 4). It creates no maintenance CR
// and no log-collector Job. As in database mode, it also sets no state label in dry run.
func TestNodeStoreRemediation_DryRun_RecordsSucceededWithoutARequest(t *testing.T) {
	s := startRemediation(t, remediationOptions{DryRun: true, LogCollector: true})
	node := scenarioNode(t, "fr-dry-run")

	s.apply(t, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
	seq := scenarioSeqs(t, s, node)[0]

	// fault-quarantine and node-drainer also run in dry run, as in an install in dry run. fault-quarantine in dry run
	// records its cordon in the annotation and does not cordon the node. That is not an uncordon, so the record goes on.
	scenarioQuarantine(t, s, node, true)
	scenarioRecordCordon(t, node)
	s.seedDrain(t, node, scenarioDrainSection(scenarioSession(t, s, node), datastore.RecordStateSucceeded, true, seq))

	label := scenarioNodeLabel(t, node)

	rec := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateSucceeded,
		"fault-remediation in dry run must record Succeeded")
	assert.True(t, rec.DryRun, "a record of fault-remediation in dry run must be a dry-run record")
	assert.Equal(t, scenarioRequestName(t, s, node, seq), rec.Request)
	section := s.section(node)
	require.NotNil(t, section)
	assert.Zero(t, section.ReportAgainUpTo, "a dry-run record makes no report-again request")

	scenarioNever(t, func() string {
		requests, err := scenarioRequests()
		if err != nil {
			return err.Error()
		}

		jobs, err := scenarioJobs()
		if err != nil {
			return err.Error()
		}

		if len(requests[node]) > 0 || len(jobs[node]) > 0 {
			return fmt.Sprintf("node %s has the maintenance CRs %v and %d log-collector Jobs in dry run", node,
				requests[node], len(jobs[node]))
		}

		if got := scenarioLabel(node); got != label {
			return fmt.Sprintf("node %s has the state label %q in dry run, want %q", node, got, label)
		}

		return ""
	})
}

// TestNodeStoreRemediation_Capped_NoRecordAndFailedLabel proves that a capped fault gets no record, no log collector
// and the label remediation-failed (ADR-067, "How the consumers reconcile a node", step 5). A fault is capped when its
// group is at maxRemediationAttempts. fault-remediation counts such a fault once, not once for each pass. A later pass
// reads the Node and decides the fault again, but it changes nothing, so it writes nothing.
func TestNodeStoreRemediation_Capped_NoRecordAndFailedLabel(t *testing.T) {
	const maxAttempts = 2

	node := scenarioNode(t, "fr-capped")
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	s := startRemediation(t, remediationOptions{MaxAttempts: maxAttempts, LogCollector: true,
		Faults: []*testutils.Faults{writes}})
	scenarioRecordAttempts(t, node, scenarioRestartGroup, maxAttempts)

	// Three repeats give the fault a seq above the three report-again requests below, so they do not cover it.
	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	s.apply(t, fault)

	for range 3 {
		s.apply(t, scenarioRepeat(fault))
	}

	seqs := scenarioSeqs(t, s, node)
	require.Equal(t, []datastore.OrderKey{4}, seqs)

	s.quarantine(t, node)
	s.drained(t, node, nil, seqs...)

	skipped := func() float64 {
		return getCounterVecValue(t, metrics.EventsProcessed, metrics.CRStatusSkipped, node)
	}

	require.Eventually(t, func() bool {
		return scenarioLabel(node) == string(statemanager.RemediationFailedLabelValue) && skipped() == 1
	}, scenarioTimeout, scenarioTick, "a capped fault must get remediation-failed and one skipped count")

	// Each write of fault-quarantine queues one pass of the node, and the test waits for that pass.
	written := writes.Count(http.MethodPatch)

	for upTo := range datastore.OrderKey(3) {
		scenarioReportAgain(t, s, node, upTo+1)
		scenarioWaitPass(t, s, node)
	}

	scenarioNever(t, func() string {
		if n := skipped(); n > 1 {
			return fmt.Sprintf("node %s has %v skipped counts for one capped fault", node, n)
		}

		if n := writes.Count(http.MethodPatch) - written; n > 0 {
			return fmt.Sprintf("fault-remediation wrote its section of node %s %d times in passes that change nothing",
				node, n)
		}

		return scenarioActed(s, node)
	})

	assert.Equal(t, string(statemanager.RemediationFailedLabelValue), scenarioLabel(node))

	state, _, err := scenarioAnnotations(t).GetRemediationState(t.Context(), node)
	require.NoError(t, err)
	assert.Equal(t, maxAttempts, state.EquivalenceGroups[scenarioRestartGroup].AttemptCount,
		"a capped group must count no more attempts")
}

// TestNodeStoreRemediation_FullRecordList_LoopFaultLabelsFailed proves the record bound of a session (ADR-067, "The
// NodeHealth object"). The CRD keeps at most v1alpha1.MaxFaults remediation records. A record stays until its session
// ends. With no attempt cap, a fault that comes back after each remediation adds a record each time. One record below
// the bound, the fault still gets the last record and its maintenance CR. At the bound, such a fault counts as a group
// with no attempts left. It gives remediation-failed and one skipped count. It gets no record or maintenance CR. No
// section write fails, also in a later pass.
func TestNodeStoreRemediation_FullRecordList_LoopFaultLabelsFailed(t *testing.T) {
	node := scenarioNode(t, "fr-full-records")
	s := startRemediation(t, remediationOptions{})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, fault)
	request := scenarioRequestName(t, s, node, seq)
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the drained fault gets its maintenance CR")

	s.stop()
	scenarioFillRecords(t, s, node, v1alpha1.MaxFaults-1)
	updateRebootNodeStatus(t.Context(), t, request, "Succeeded")
	s.restart(t, remediationOptions{})
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateSucceeded, "a long record list still takes a state change")

	statusErrors := func() float64 {
		return getCounterVecValue(t, metrics.ProcessingErrors, "update_status_error", node)
	}
	skipped := func() float64 {
		return getCounterVecValue(t, metrics.EventsProcessed, metrics.CRStatusSkipped, node)
	}
	before := statusErrors()

	// comeBack reports the fault again after a reboot that did not fix it, drains the repeat and returns its seq. The
	// end of the record of the earlier seq made a report-again request, so the connector writes the repeat.
	comeBack := func(earlier datastore.OrderKey) datastore.OrderKey {
		s.apply(t, fault)

		repeat := scenarioSeqOf(t, s, node, fault)
		require.Greater(t, repeat, earlier, "the report-again request makes the connector write the repeat")

		s.drained(t, node, nil, repeat)

		return repeat
	}

	last := comeBack(seq)
	lastRequest := scenarioRequestName(t, s, node, last)
	scenarioWaitState(t, s, node, last, v1alpha1.RecordStateRunning,
		"one record below the bound, the fault gets the last record")
	require.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, request, lastRequest),
		"the last record gets its maintenance CR")
	require.Zero(t, skipped(), "below the bound, the fault gets no skipped count")

	updateRebootNodeStatus(t.Context(), t, lastRequest, "Succeeded")
	scenarioWaitState(t, s, node, last, v1alpha1.RecordStateSucceeded, "the last record ends Succeeded")

	// The section now holds v1alpha1.MaxFaults records.
	comeBack(last)

	// An assert, so that the check below also reports a section write that fails.
	assert.Eventually(t, func() bool {
		return scenarioLabel(node) == string(statemanager.RemediationFailedLabelValue) && skipped() == 1
	}, scenarioTimeout, scenarioTick, "a full record list must give remediation-failed and one skipped count")

	// A write of fault-quarantine queues one more pass of the node, and the test waits for that pass.
	scenarioReportAgain(t, s, node, 1)
	scenarioWaitPass(t, s, node)

	scenarioNever(t, func() string {
		if n := statusErrors() - before; n > 0 {
			return fmt.Sprintf("%v writes of the section of fault-remediation of node %s failed", n, node)
		}

		if n := skipped(); n > 1 {
			return fmt.Sprintf("node %s has %v skipped counts for one fault", node, n)
		}

		section := s.section(node)
		if section == nil {
			return fmt.Sprintf("the section of fault-remediation of node %s cannot be read", node)
		}

		if len(section.Remediations) != v1alpha1.MaxFaults {
			return fmt.Sprintf("node %s has %d remediation records", node, len(section.Remediations))
		}

		return scenarioRequestsDiff(node, rebootNodeGVR, request, lastRequest)
	})

	assert.Equal(t, string(statemanager.RemediationFailedLabelValue), scenarioLabel(node),
		"a later pass at the bound keeps remediation-failed")
}

// scenarioFillRecords adds ended remediation records to the section of fault-remediation of node, until the section
// holds n records, as a long remediation loop leaves it. The records are for faults that are not open. The helper
// writes as fault-remediation does, so stop fault-remediation before the call.
func scenarioFillRecords(t *testing.T, s *remediationScenario, node string, n int) {
	t.Helper()

	ds, err := k8sstore.NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{
		Provider: datastore.ProviderKubernetes, RESTConfig: testRestConfig,
	})
	require.NoError(t, err)

	store := ds.NodeStore(datastore.ConsumerFaultRemediation)
	nodes, err := store.Watch(t.Context())
	require.NoError(t, err)

	// The helper reads no node name from the store. The watch closes the channel when the test ends.
	go func() {
		for range nodes {
		}
	}()

	scenarioWrite(t, s, store, node, func(ctx context.Context, v *datastore.NodeView) error {
		next := copySection(v.Remediation)

		for i := range n - len(next.Remediations) {
			next.Remediations = append(next.Remediations, datastore.RemediationRecord{
				Action: "RESTART_BM", Fault: datastore.OrderKey(900000 + i), Started: 1,
				State: datastore.RecordStateFailed, Request: fmt.Sprintf("%s-earlier-%d", node, i),
			})
		}

		return store.RecordRemediation(ctx, v, *next)
	})

	section := s.section(node)
	require.NotNil(t, section, "node %s must have a section of fault-remediation", node)
	require.Len(t, section.Remediations, n, "the section must hold %d records", n)
}

// TestNodeStoreRemediation_CappedAtTheCreate_NeverCreatesARequest proves the attempt cap at the create (ADR-067, "How
// the consumers reconcile a node", step 4). fault-remediation counts an attempt before each create. The create at the
// cap fails, so the record stays Pending. Its next try counts one attempt more than maxRemediationAttempts, so the
// record fails with no maintenance CR.
func TestNodeStoreRemediation_CappedAtTheCreate_NeverCreatesARequest(t *testing.T) {
	node := scenarioNode(t, "fr-capped-create")
	creates := &testutils.Faults{Method: http.MethodPost, Path: scenarioRebootNodesPath()}
	creates.Fail.Store(1)

	s := startRemediation(t, remediationOptions{MaxAttempts: 1, Faults: []*testutils.Faults{creates}})
	seq := scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))

	capped := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed,
		"the count before the second create passes the cap")
	assert.True(t, capped.RequestNotCreated, "the record ended before its maintenance CR existed")
	require.Zero(t, creates.Fail.Load(), "the create at the cap fails")

	// The pass that writes Failed creates no maintenance CR before the write.
	assert.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR), "the record fails with no maintenance CR")
}

// TestNodeStoreRemediation_KindNotServed_FailsTheCreateAsInDatabaseMode proves that a Pending record tries the create
// when the API server does not serve the kind of its maintenance CR. ADR-067 gives the create in step 4 of "How the
// consumers reconcile a node". As in database mode, the pass counts the attempt and tries the create, which fails with
// cr_creation_failed and remediation-failed. The read of the maintenance CR counts no cr_status_check_error. The next
// try counts a second attempt, which passes the cap of 1, so the record fails.
func TestNodeStoreRemediation_KindNotServed_FailsTheCreateAsInDatabaseMode(t *testing.T) {
	actions := maps.Clone(restartAndResetRemediationActions)
	reboot := actions[protos.RecommendedAction_RESTART_BM.String()]
	// The janitor group has no kind MissingReboot. The custom template renders the kind of the action, so the create
	// uses that kind too.
	reboot.Kind, reboot.TemplateFileName = "MissingReboot", "custom-action-template.yaml"
	actions[protos.RecommendedAction_RESTART_BM.String()] = reboot

	node := scenarioNode(t, "fr-not-served")
	s := startRemediation(t, remediationOptions{MaxAttempts: 1, Actions: actions})
	seq := scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed, "the count before the second create passes the cap")
	assert.Equal(t, string(statemanager.RemediationFailedLabelValue), scenarioLabel(node))
	assert.Positive(t, getCounterVecValue(t, metrics.ProcessingErrors, "cr_creation_failed", node))
	assert.Zero(t, getCounterVecValue(t, metrics.ProcessingErrors, "cr_status_check_error", node),
		"a kind that the API server does not serve is no read error")

	state, _, err := scenarioAnnotations(t).GetRemediationState(t.Context(), node)
	require.NoError(t, err)
	assert.Equal(t, 2, state.EquivalenceGroups[scenarioRestartGroup].AttemptCount, "each try counts an attempt")
}

// TestNodeStoreRemediation_RequestReadsFail_NeverEndsTheRecord proves that a Running record stays Running while each
// read of its maintenance CR fails (ADR-067 safety rule "Remediation only after a drain"). A failed read does not show
// that the maintenance CR is gone. So the record keeps its group blocked, and a drained rewrite of its fault gets no
// second maintenance CR. When the reads work again, the record follows its maintenance CR.
func TestNodeStoreRemediation_RequestReadsFail_NeverEndsTheRecord(t *testing.T) {
	node := scenarioNode(t, "fr-reads-fail")
	reads := &testutils.Faults{Method: http.MethodGet, Path: scenarioRebootNodesPath() + "/"}
	s := startRemediation(t, remediationOptions{Faults: []*testutils.Faults{reads}})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, fault)
	request := scenarioRequestName(t, s, node, seq)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the drained fault gets its maintenance CR")

	// Only the Running record keeps the drained rewrite from a maintenance CR of its own.
	s.apply(t, scenarioRepeat(fault))
	s.drained(t, node, nil, scenarioSeqOf(t, s, node, fault))

	reads.Fail.Store(math.MaxInt32)
	polls := reads.Count(http.MethodGet)

	stays := func() string {
		if rec := scenarioRecord(s, node, seq); rec == nil || rec.State != v1alpha1.RecordStateRunning {
			return fmt.Sprintf("node %s has the record %+v while the reads of its maintenance CR fail", node, rec)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR, request)
	}

	scenarioNever(t, stays)

	// After a failed read, the loop retries after 1 s and then after 2 s. So the second read can come after the window.
	// The test waits for it with the failures still on, and then checks the record again.
	require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > polls+1 }, scenarioTimeout, scenarioTick,
		"fault-remediation reads the maintenance CR again while the reads fail")
	require.Empty(t, stays(), "the record must stay Running after the failed reads")

	reads.Fail.Store(0)
	updateRebootNodeStatus(t.Context(), t, request, "Succeeded")
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateSucceeded, "the record follows its maintenance CR again")
}

// TestNodeStoreRemediation_LiveRecordInDryRun_NeverEndsTheRecord proves that fault-remediation acts only on the
// records of its own mode (ADR-067 safety rule "Dry run"). In dry run, fault-remediation reads each maintenance CR as
// gone. So it must not end a live Running record, which then stays Running and keeps its group blocked.
func TestNodeStoreRemediation_LiveRecordInDryRun_NeverEndsTheRecord(t *testing.T) {
	node := scenarioNode(t, "fr-modes")
	s := startRemediation(t, remediationOptions{})

	seq := scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
	request := scenarioRequestName(t, s, node, seq)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the live record runs")

	reads := scenarioNodeReads(node)
	s.restart(t, remediationOptions{DryRun: true, Faults: []*testutils.Faults{reads}})

	require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > 0 }, scenarioTimeout, scenarioTick,
		"fault-remediation in dry run runs a pass for the node")

	// A new fault queues a pass. The live record gives the pass work, so the pass reads the Node.
	s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(9))))

	running := func() string {
		if rec := scenarioRecord(s, node, seq); rec == nil || rec.State != v1alpha1.RecordStateRunning {
			return fmt.Sprintf("node %s has the record %+v after a pass in dry run", node, rec)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR, request)
	}

	scenarioNever(t, running)

	// A read of the pass can start at the end of the window. So the test waits until the pass that reads the new fault
	// ends, and then checks again.
	scenarioWaitPass(t, s, node)
	require.Empty(t, running(), "the pass in dry run leaves the live record Running")
}

// scenarioDrainSection returns a section of node-drainer for session with one drain record of the fault seq.
func scenarioDrainSection(session int64, state datastore.RecordState, dryRun bool,
	seq datastore.OrderKey) datastore.DrainStatus {
	record := datastore.DrainRecord{
		State: state, Faults: []datastore.OrderKey{seq}, StartedAt: time.Now(), DryRun: dryRun,
	}
	if state != datastore.RecordStateRunning {
		record.FinishedAt = record.StartedAt
	}

	return datastore.DrainStatus{Session: session, Drains: []datastore.DrainRecord{record}}
}

// TestNodeStoreRemediation_TemplateWithNoName_FailsWithNoRequest proves that a template that renders no metadata.name
// gives remediation-failed and no maintenance CR, as a failed create does in database mode. Kubernetes mode finds each
// maintenance CR by its name, so such a template cannot start a remediation.
func TestNodeStoreRemediation_TemplateWithNoName_FailsWithNoRequest(t *testing.T) {
	node := scenarioNode(t, "fr-noname")
	s := startRemediation(t, remediationOptions{Actions: map[string]config.MaintenanceResource{
		"RESTART_BM": {
			ApiGroup: "janitor.dgxc.nvidia.com", Version: "v1alpha1", Kind: "RebootNode",
			TemplateFileName: "noname-template.yaml", CompleteConditionType: "NodeReady", EquivalenceGroup: "restart",
		},
	}})

	scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))

	require.Eventually(t, func() bool {
		return scenarioLabel(node) == string(statemanager.RemediationFailedLabelValue)
	}, scenarioTimeout, scenarioTick, "a template with no name gives remediation-failed")

	assert.Positive(t, getCounterVecValue(t, metrics.ProcessingErrors, "cr_creation_failed", node))

	section := s.section(node)
	require.NotNil(t, section)
	assert.Empty(t, section.Remediations, "no record")

	requests, err := scenarioRequests()
	require.NoError(t, err)
	assert.Empty(t, requests[node], "no maintenance CR")
}
