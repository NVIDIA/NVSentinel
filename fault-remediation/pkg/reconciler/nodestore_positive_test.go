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
	"fmt"
	"math"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// The positive scenarios of fault-remediation in Kubernetes mode (ADR-067). Each scenario seeds the faults, the
// session of fault-quarantine and the drains of node-drainer with the harness of nodestore_scenario_test.go. Then it
// checks what fault-remediation does: its records, the maintenance CRs, the log-collector Jobs and the Node.

// A fault that node-drainer drained gets one record, from Pending to Running to Succeeded (ADR-067, "How the
// consumers reconcile a node", step 4). The Pending record has the name of its maintenance CR, and the log-collector
// Job has the event ID of the record. The Running write raises startedSeq to the Latest of the pass that creates the
// maintenance CR. The Succeeded write makes a report-again request up to spec.seq. The state label moves as in database
// mode.
func TestNodeStoreRemediation_DrainedFault_RunsPendingRunningSucceeded(t *testing.T) {
	node := scenarioNode(t, "fr-lifecycle")

	var atCreate atomic.Value // the state label when fault-remediation sends the create of the maintenance CR

	creates := &testutils.Faults{Method: http.MethodPost, Path: scenarioRebootNodesPath(),
		Before: func() { atCreate.Store(scenarioLabel(node)) }}
	s := startRemediation(t, remediationOptions{LogCollector: true, Faults: []*testutils.Faults{creates}})

	seq := scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
	eventID := scenarioEventID(t, s, node, seq)
	request := scenarioRequestName(t, s, node, seq)

	pending := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStatePending, "the drained fault gets a Pending record")
	assert.Equal(t, v1alpha1.RemediationRecord{
		Action: "RESTART_BM", Fault: int64(seq), StartedSeq: int64(seq), State: v1alpha1.RecordStatePending,
		Request: request,
	}, pending, "the Pending record has the Latest of the decision and the name of its maintenance CR")

	job := scenarioWaitJobs(t, node, 1)[0]
	assert.Equal(t, eventID, job.Labels[scenarioJobEventLabel], "the log-collector Job has the event ID of the record")

	// A fault that fault-quarantine does not hold raises the Latest while the record is Pending.
	s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(9))))

	latest := scenarioLatest(t, s, node)
	require.Greater(t, latest, int64(seq))

	scenarioCompleteJobs(t, node)

	running := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning,
		"the record turns Running after its log collector and its maintenance CR")
	assert.Equal(t, latest, running.StartedSeq, "the Running write raises startedSeq to the Latest of its pass")
	assert.Equal(t, request, running.Request)
	assert.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, request), "one maintenance CR, with the record name")

	updateRebootNodeStatus(t.Context(), t, request, "Succeeded")
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateSucceeded, "the record follows its maintenance CR")

	section := s.section(node)
	require.NotNil(t, section)
	assert.Equal(t, latest, section.ReportAgainUpTo, "the end of a Running record makes a report-again request")
	assert.Len(t, section.Remediations, 1)

	scenarioWaitJobs(t, node, 1) // the record runs one log collector

	// The pass that wrote Running ended before the pass that wrote Succeeded started, so its count is in.
	assert.InDelta(t, 1, getCounterVecValue(t, metrics.EventsProcessed, metrics.CRStatusCreated, node), 0,
		"the maintenance CR counts once as created")

	assert.Equal(t, string(statemanager.RemediatingLabelValue), atCreate.Load(), "the label is remediating at the create")
	require.Eventually(t, func() bool {
		return scenarioLabel(node) == string(statemanager.RemediationSucceededLabelValue)
	}, scenarioTimeout, scenarioTick, "the label then moves to remediation-succeeded, as in database mode")
}

// The connector writes the fault of a Pending record again while its log-collector Job runs, before node-drainer
// decides the new seq. The record waits and does not fail, also after the Job is done. After node-drainer drains the
// new seq, the record creates its maintenance CR under its own name. The Running write raises startedSeq to the new
// seq, so the record covers the rewrite. ADR-067 says in "Which faults a record covers": "the third condition also
// holds for a fault that the connector writes before the request exists".
func TestNodeStoreRemediation_FaultWrittenDuringPending_IsCoveredAfterRunning(t *testing.T) {
	node := scenarioNode(t, "fr-rewrite")
	reads := scenarioNodeReads(node)
	s := startRemediation(t, remediationOptions{LogCollector: true, Faults: []*testutils.Faults{reads}})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, fault)
	eventID := scenarioEventID(t, s, node, seq)
	request := scenarioRequestName(t, s, node, seq)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStatePending, "the drained fault gets a Pending record")
	scenarioWaitJobs(t, node, 1)

	passes := reads.Count(http.MethodGet)

	s.apply(t, scenarioRepeat(fault))

	rewrite := scenarioSeqOf(t, s, node, fault)
	require.Greater(t, rewrite, seq, "forcePublish gives the fault a new seq")

	require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > passes }, scenarioTimeout, scenarioTick,
		"the rewrite queues a pass that reads the Node")

	// After the log collector is done, the record waits only for the drain of the rewrite. A NONE fault that
	// fault-quarantine does not hold changes the object, so it queues a pass.
	scenarioCompleteJobs(t, node)

	passes = reads.Count(http.MethodGet)

	s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(9))))
	require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > passes }, scenarioTimeout, scenarioTick,
		"the NONE fault queues a pass that reads the Node")
	scenarioNever(t, func() string {
		section := s.section(node)
		if section == nil || len(section.Remediations) != 1 ||
			section.Remediations[0].State != v1alpha1.RecordStatePending || section.Remediations[0].Request != request {
			return fmt.Sprintf("node %s has the section %+v while node-drainer has not decided the rewrite", node, section)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR)
	})

	s.drained(t, node, nil, rewrite)

	running := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning,
		"the drained rewrite takes the place of the fault of the record")
	assert.Equal(t, request, running.Request, "the record keeps its name")
	assert.GreaterOrEqual(t, running.StartedSeq, int64(rewrite), "the Running write raises startedSeq to the rewrite")
	assert.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, request), "one maintenance CR, with the record name")

	updateRebootNodeStatus(t.Context(), t, request, "Succeeded")
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateSucceeded, "the record follows its maintenance CR")

	scenarioNever(t, func() string {
		if diff := scenarioRequestsDiff(node, rebootNodeGVR, request); diff != "" {
			return diff
		}

		jobs, err := scenarioJobs()
		if err != nil {
			return err.Error()
		}

		if section := s.section(node); section == nil || len(section.Remediations) != 1 || len(jobs[node]) != 1 {
			return fmt.Sprintf("node %s has the section %+v and %d log-collector Jobs; the record must cover the "+
				"rewrite", node, section, len(jobs[node]))
		}

		return ""
	})

	assert.Equal(t, eventID, scenarioWaitJobs(t, node, 1)[0].Labels[scenarioJobEventLabel],
		"the Job keeps the event ID of the record")
}

// An operator deletes the maintenance CR of a Running record. The record turns Failed and makes a report-again request
// up to spec.seq (ADR-067, "How the consumers reconcile a node", step 4). No new maintenance CR comes until the
// connector writes the fault again (ADR-067, "Which faults a record covers"). Then the new seq gets one record and one
// maintenance CR. When that maintenance CR reaches its failed condition, its record turns Failed. The record then
// raises the report-again request to the new seq.
func TestNodeStoreRemediation_RequestDeleted_FailsAndWaitsForARewrite(t *testing.T) {
	node := scenarioNode(t, "fr-deleted")
	s := startRemediation(t, remediationOptions{})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	seq := scenarioDrain(t, s, node, nil, fault)
	request := scenarioRequestName(t, s, node, seq)

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the drained fault gets its maintenance CR")
	require.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, request))

	require.NoError(t, testDynamic.Resource(rebootNodeGVR).Delete(t.Context(), request, metav1.DeleteOptions{}))

	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed, "a Running record whose maintenance CR is gone fails")

	section := s.section(node)
	require.NotNil(t, section)
	assert.Equal(t, scenarioLatest(t, s, node), section.ReportAgainUpTo,
		"the end of a Running record makes a report-again request")

	scenarioNever(t, func() string {
		if diff := scenarioRequestsDiff(node, rebootNodeGVR); diff != "" {
			return diff
		}

		if section := s.section(node); section == nil || len(section.Remediations) != 1 {
			return fmt.Sprintf("node %s has the section %+v before the connector writes the fault again", node, section)
		}

		return ""
	})

	// A repeat with no forcePublish: only the report-again request makes the connector write it.
	s.apply(t, fault)

	rewrite := scenarioSeqOf(t, s, node, fault)
	require.Greater(t, rewrite, seq, "the report-again request makes the connector write the repeat")

	s.drained(t, node, nil, rewrite)

	retried := scenarioRequestName(t, s, node, rewrite)

	scenarioWaitState(t, s, node, rewrite, v1alpha1.RecordStateRunning,
		"the rewrite gets a new record and a new maintenance CR")
	scenarioNever(t, func() string { return scenarioRequestsDiff(node, rebootNodeGVR, retried) })

	updateRebootNodeStatus(t.Context(), t, retried, "Failed")
	scenarioWaitState(t, s, node, rewrite, v1alpha1.RecordStateFailed,
		"a Running record whose maintenance CR failed turns Failed")

	section = s.section(node)
	require.NotNil(t, section)
	require.Len(t, section.Remediations, 2)
	assert.Equal(t, v1alpha1.RecordStateFailed, section.Remediations[0].State,
		"the failed record stays until the session ends")
	assert.Equal(t, int64(rewrite), section.ReportAgainUpTo,
		"the end of the second record raises the report-again request to the new seq")
}

// A Pending or Running reboot record blocks each reset of its node, because the restart group supersedes the reset
// group (ADR-067, "Safety rules": "a remediation never starts while a remediation record of its equivalence group, or
// of a group that supersedes it, is Pending or Running"). The reboot record also covers each reset fault whose seq is
// at or below its startedSeq ("Which faults a record covers").
func TestNodeStoreRemediation_RunningReboot_BlocksAndCoversTheReset(t *testing.T) {
	tests := []struct {
		name         string
		logCollector bool
		run          func(t *testing.T, s *remediationScenario, node string, reads *testutils.Faults)
	}{
		{name: "reset faults before and after the RebootNode", run: scenarioResetsAroundTheReboot},
		{name: "reboot fault while a reset record waits for its Job", logCollector: true, run: scenarioRebootPassesReset},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "fr-reboot")
			reads := scenarioNodeReads(node)
			s := startRemediation(t, remediationOptions{LogCollector: tt.logCollector, Faults: []*testutils.Faults{reads}})

			tt.run(t, s, node, reads)
		})
	}
}

// scenarioResetsAroundTheReboot opens a reboot fault and a reset fault in one batch, and node-drainer drains both. The
// reboot fault comes first in the object, so its record covers the reset fault. A second reset fault opens while the
// RebootNode runs, above the startedSeq of the reboot record, and the Running reboot record blocks it. After the reboot
// succeeds, the first reset fault stays covered, and only the second one gets a GPUReset.
func scenarioResetsAroundTheReboot(t *testing.T, s *remediationScenario, node string, reads *testutils.Faults) {
	t.Helper()

	reboot := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	covered := scenarioFault(node, protos.RecommendedAction_COMPONENT_RESET, scenarioOnGPU(scenarioGPU(2)))
	s.apply(t, reboot, covered)

	rebootSeq, coveredSeq := scenarioSeqOf(t, s, node, reboot), scenarioSeqOf(t, s, node, covered)
	require.Less(t, rebootSeq, coveredSeq, "the reboot fault comes first in the object")

	s.quarantine(t, node)
	s.drained(t, node, nil, rebootSeq, coveredSeq)

	rebootRequest := scenarioRequestName(t, s, node, rebootSeq)

	running := scenarioWaitState(t, s, node, rebootSeq, v1alpha1.RecordStateRunning,
		"the reboot fault gets a RebootNode")
	require.GreaterOrEqual(t, running.StartedSeq, int64(coveredSeq))
	require.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, rebootRequest))

	late := scenarioFault(node, protos.RecommendedAction_COMPONENT_RESET, scenarioOnGPU(scenarioGPU(3)))
	lateSeq := scenarioDrain(t, s, node, scenarioScope(scenarioGPU(3)), late)
	require.Greater(t, int64(lateSeq), running.StartedSeq)

	passes := reads.Count(http.MethodGet)

	scenarioNever(t, func() string {
		if diff := scenarioRequestsDiff(node, scenarioGPUResets); diff != "" {
			return diff
		}

		if section := s.section(node); section == nil || len(section.Remediations) != 1 {
			return fmt.Sprintf("node %s has the section %+v while the reboot runs", node, section)
		}

		return ""
	})
	require.Greater(t, reads.Count(http.MethodGet), passes+1, "fault-remediation polls the RebootNode in the window")

	updateRebootNodeStatus(t.Context(), t, rebootRequest, "Succeeded")

	lateRequest := scenarioRequestName(t, s, node, lateSeq)

	scenarioWaitState(t, s, node, lateSeq, v1alpha1.RecordStateRunning,
		"the reset fault above startedSeq gets its GPUReset after the reboot")

	// The reset fault at or below startedSeq stays covered, so only the late reset fault has a GPUReset.
	scenarioNever(t, func() string { return scenarioRequestsDiff(node, scenarioGPUResets, lateRequest) })

	section := s.section(node)
	require.NotNil(t, section, "the section of fault-remediation of node %s must be readable", node)
	assert.Nil(t, scenarioRecordIn(section, coveredSeq), "the covered reset fault gets no record")
}

// scenarioRebootPassesReset opens a reset fault, whose record waits as Pending for its log-collector Job. Then a reboot
// fault arrives. The reboot record does not wait for the reset record, because the reset group does not supersede the
// restart group. The reset record waits behind the reboot record, so the RebootNode comes first. After the reboot
// succeeds, the reboot record covers the reset fault, so the reset record turns Failed with no maintenance CR.
func scenarioRebootPassesReset(t *testing.T, s *remediationScenario, node string, reads *testutils.Faults) {
	t.Helper()

	gpu := scenarioGPU(2)
	resetSeq := scenarioDrain(t, s, node, scenarioScope(gpu),
		scenarioFault(node, protos.RecommendedAction_COMPONENT_RESET, scenarioOnGPU(gpu)))
	scenarioWaitState(t, s, node, resetSeq, v1alpha1.RecordStatePending, "the reset fault gets a Pending record")
	scenarioWaitJobs(t, node, 1)

	rebootSeq := scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
	scenarioWaitState(t, s, node, rebootSeq, v1alpha1.RecordStatePending,
		"the Pending reset record does not block the reboot")

	// Each record has its own Job. When both Jobs are done, only the reboot record keeps the reset record waiting.
	scenarioWaitJobs(t, node, 2)
	scenarioCompleteJobs(t, node)

	rebootRequest := scenarioRequestName(t, s, node, rebootSeq)

	scenarioWaitState(t, s, node, rebootSeq, v1alpha1.RecordStateRunning, "the RebootNode comes first")
	require.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, rebootRequest))

	passes := reads.Count(http.MethodGet)

	scenarioNever(t, func() string {
		if diff := scenarioRequestsDiff(node, scenarioGPUResets); diff != "" {
			return diff
		}

		if rec := scenarioRecord(s, node, resetSeq); rec == nil || rec.State != v1alpha1.RecordStatePending {
			return fmt.Sprintf("node %s has the reset record %+v while the reboot runs", node, rec)
		}

		return ""
	})
	require.Greater(t, reads.Count(http.MethodGet), passes+1, "fault-remediation polls the RebootNode in the window")

	updateRebootNodeStatus(t.Context(), t, rebootRequest, "Succeeded")

	scenarioWaitState(t, s, node, resetSeq, v1alpha1.RecordStateFailed,
		"the reboot covers the reset fault, so the reset record fails with no maintenance CR")
	scenarioNever(t, func() string { return scenarioRequestsDiff(node, scenarioGPUResets) })

	rec := scenarioRecord(s, node, rebootSeq)
	require.NotNil(t, rec)
	assert.Equal(t, v1alpha1.RecordStateSucceeded, rec.State)
}

// The end of a session updates the remediation annotation as in database mode (ADR-067, "Quarantine sessions" and step
// 1 of the pass). In each row, a ValidationRequest holds the node, so a release and a cancel give different results. A
// release keeps the attempt counts, and a cancel clears them, also when a capped fault left counts and no record. When
// the next session already started, fault-remediation acts as after a release, because it cannot see how the earlier
// session ended. When the next session also ended, its own end decides, so a cancel of that session clears the attempt
// counts, as in database mode.
//
// After the Node update, fault-remediation resets its section to the session of fault-quarantine. While the Node update
// fails, the section keeps its records. When the update that clears the attempts gets no reply, the pass stops before
// the label removal and the reset.
func TestNodeStoreRemediation_SessionEnds_KeepsOrClearsAttempts(t *testing.T) {
	tests := []struct {
		name string
		// capped seeds an attempt count at the cap before the fault, so the fault gets no record.
		capped bool
		// With session 1, cancelled ends the session with a cancel, else with a release. With session 2,
		// scenarioNextSession always cancels session 1, and cancelled also cancels session 2.
		cancelled bool
		// failUpdates fails the Node updates of fault-remediation after the end until the test checks the section.
		// Then the next Node update loses its reply.
		failUpdates bool
		// session is the session of fault-quarantine after the end. Session 2 starts with scenarioNextSession.
		session int64
		// kept is true when the attempt counts stay for post-remediation validation.
		kept bool
	}{
		{name: "release", session: 1, kept: true},
		{name: "cancel after a capped fault with no record", capped: true, cancelled: true, session: 1},
		{name: "cancel while the Node updates fail", cancelled: true, failUpdates: true, session: 1},
		{name: "next session already started", session: 2, kept: true},
		{name: "next session already cancelled", cancelled: true, session: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "fr-session-end")
			reads := scenarioNodeReads(node)
			updates := &testutils.Faults{Method: http.MethodPut, Path: "/api/v1/nodes/" + node}
			writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
			maxAttempts := 2

			if tt.capped {
				maxAttempts = 1

				scenarioRecordAttempts(t, node, scenarioRestartGroup, 1)
			}

			s := startRemediation(t, remediationOptions{MaxAttempts: maxAttempts,
				Faults: []*testutils.Faults{reads, updates, writes}})
			setValidationState(t.Context(), t, node, "validating")

			fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
			seq := scenarioDrain(t, s, node, nil, fault)

			if tt.capped {
				scenarioWaitCapped(t, s, node)
			} else {
				scenarioWaitRemediated(t, s, node, seq)
			}

			section := s.section(node)
			require.NotNil(t, section)

			reportAgain, tries := section.ReportAgainUpTo, updates.Count(http.MethodPut)

			if tt.failUpdates {
				updates.Fail.Store(math.MaxInt32)
			}

			if tt.session == 2 {
				scenarioNextSession(t, s, node, reads, tt.cancelled)
			} else {
				s.release(t, node, tt.cancelled)
			}

			if tt.failUpdates {
				require.Eventually(t, func() bool { return updates.Count(http.MethodPut) > tries+1 }, scenarioTimeout,
					scenarioTick, "fault-remediation tries the Node update of the session end again")
				scenarioNever(t, func() string {
					if section := s.section(node); section == nil || len(section.Remediations) != 1 {
						return fmt.Sprintf("node %s has the section %+v while its Node update fails", node, section)
					}

					return ""
				})
				require.Greater(t, updates.Count(http.MethodPut), tries+2, "fault-remediation tries again in the window")

				// Then the API server applies the next Node update, but fault-remediation gets no reply. That update
				// must clear the attempts. The pass then stops at the error, so the label and the records stay until
				// the next pass.
				updates.Drop.Store(1)
				updates.Fail.Store(0)

				require.Eventually(t, func() bool { return updates.Drop.Load() == 0 }, scenarioTimeout, scenarioTick,
					"the next Node update of the session end loses its reply")
				scenarioNever(t, func() string {
					n, section := scenarioLiveNode(node), s.section(node)
					if n == nil || section == nil {
						return fmt.Sprintf("node %s or its section cannot be read", node)
					}

					_, annotated := n.Annotations[annotation.AnnotationKey]
					if label := n.Labels[statemanager.NVSentinelStateLabelKey]; annotated || len(section.Remediations) != 1 ||
						label != string(statemanager.RemediationSucceededLabelValue) {
						return fmt.Sprintf("node %s has the label %q, the annotation %t and the section %+v after the "+
							"lost reply", node, label, annotated, section)
					}

					return ""
				})
			}

			require.Eventually(t, func() bool { return scenarioSessionCleaned(node, tt.kept) }, scenarioTimeout,
				scenarioTick, "the end of the session keeps or clears the attempts, and removes the label")
			require.Eventually(t, func() bool { return scenarioSectionReset(s, node, tt.session, reportAgain) },
				scenarioTimeout, scenarioTick, "the section of fault-remediation names the session and keeps reportAgainUpTo")

			// After a release or a cancel, each pass of the node reads the Node. In the next session, node-drainer has
			// drained no fault yet, so no pass reads the Node, and no pass can write it.
			if tt.session == 1 {
				scenarioQuietPasses(t, s, node, fault, reads, updates, writes)
			}
		})
	}
}

// scenarioNextSession cancels the session and starts the next one while each Node read of fault-remediation fails. So
// the first pass that reads the Node sees the next session, as after a restart of fault-remediation. When cancelled is
// true, it also cancels the next session.
//
// A pass that read its view before the last write can still read the Node after the reads work again. So the helper
// waits until the view of fault-remediation has the last write, and then for two more failed Node reads. The pass of
// the second one read the view with the last write. Each new fault queues a pass, so the backoff does not slow the
// test.
func scenarioNextSession(t *testing.T, s *remediationScenario, node string, reads *testutils.Faults, cancelled bool) {
	t.Helper()

	reads.Fail.Store(math.MaxInt32)
	s.release(t, node, true)
	s.quarantine(t, node)

	if cancelled {
		s.release(t, node, true)
	}

	require.Eventually(t, func() bool {
		v, err := scenarioView(t.Context(), s, s.r.nodeStore, node)

		return err == nil && v != nil
	}, scenarioTimeout, scenarioTick, "the view of fault-remediation must have the last write")

	for gpu := range 2 {
		tries := reads.Count(http.MethodGet)
		s.apply(t, scenarioFault(node, protos.RecommendedAction_NONE, scenarioOnGPU(scenarioGPU(20+gpu))))
		require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > tries }, scenarioTimeout,
			scenarioTick, "a pass reads the Node of the next session and fails")
	}

	reads.Fail.Store(0)
}

// scenarioWaitRemediated waits until the record of the fault seq gets its maintenance CR and succeeds. Then it waits
// for one attempt in the remediation annotation and the remediation-succeeded label.
func scenarioWaitRemediated(t *testing.T, s *remediationScenario, node string, seq datastore.OrderKey) {
	t.Helper()

	running := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the drained fault gets its maintenance CR")
	updateRebootNodeStatus(t.Context(), t, running.Request, "Succeeded")
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateSucceeded, "the record follows its maintenance CR")

	require.Eventually(t, func() bool {
		n := scenarioLiveNode(node)

		return n != nil && scenarioAttemptCount(n, scenarioRestartGroup) == 1 &&
			n.Labels[statemanager.NVSentinelStateLabelKey] == string(statemanager.RemediationSucceededLabelValue)
	}, scenarioTimeout, scenarioTick, "the remediation counts one attempt and labels the node")
}

// scenarioWaitCapped waits until fault-remediation decides a capped fault: no record and the remediation-failed label.
// It also waits for the section of fault-remediation for the session, which fault-remediation writes before its first
// Node action.
func scenarioWaitCapped(t *testing.T, s *remediationScenario, node string) {
	t.Helper()

	require.Eventually(t, func() bool {
		section := s.section(node)

		return section != nil && section.Session == 1 && len(section.Remediations) == 0 &&
			scenarioLabel(node) == string(statemanager.RemediationFailedLabelValue)
	}, scenarioTimeout, scenarioTick, "the capped fault gets the remediation-failed label and no record")
	require.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR))
}

// scenarioSessionCleaned reports whether fault-remediation ended the session on the Node: the Node has no state label
// of fault-remediation. When kept is true, the annotation keeps the attempt for validation. Else it is gone.
func scenarioSessionCleaned(node string, kept bool) bool {
	n := scenarioLiveNode(node)
	if n == nil || scenarioRemediationLabel(n.Labels[statemanager.NVSentinelStateLabelKey]) {
		return false
	}

	if kept {
		return scenarioAttemptsKept(n, scenarioRestartGroup, 1)
	}

	_, present := n.Annotations[annotation.AnnotationKey]

	return !present
}

// scenarioSectionReset reports whether the section of fault-remediation of node names session, keeps reportAgainUpTo,
// and has no records and no stopped faults.
func scenarioSectionReset(s *remediationScenario, node string, session, reportAgainUpTo int64) bool {
	section := s.section(node)

	return section != nil && section.Session == session && section.ReportAgainUpTo == reportAgainUpTo &&
		len(section.Remediations) == 0 && len(section.Stopped) == 0
}

// scenarioQuietPasses queues two passes for node after the end of its session. Then it checks that the passes send no
// update of the Node and no write of the section. After a release, the kept attempt counts stay on the Node, so each
// pass repeats the cleanup. While the ValidationRequest holds the node, the repeat changes nothing. Each pass of an
// ended session reads the Node, which proves the passes. A write that changes nothing keeps the resourceVersion, so
// the injectors count the API calls.
func scenarioQuietPasses(t *testing.T, s *remediationScenario, node string, fault *protos.HealthEvent,
	reads, updates, writes *testutils.Faults) {
	t.Helper()

	before := scenarioLiveNode(node)
	require.NotNil(t, before)

	sent := updates.Count(http.MethodPut) + writes.Count(http.MethodPatch)

	for range 2 {
		passes := reads.Count(http.MethodGet)

		s.apply(t, scenarioRepeat(fault))
		require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > passes }, scenarioTimeout,
			scenarioTick, "a write of the fault queues a pass that reads the Node")
	}

	scenarioNever(t, func() string {
		n := scenarioLiveNode(node)
		if n == nil {
			return fmt.Sprintf("node %s cannot be read", node)
		}

		if count := updates.Count(http.MethodPut) + writes.Count(http.MethodPatch) - sent; count > 0 {
			return fmt.Sprintf("the passes after the end of the session sent %d writes for node %s", count, node)
		}

		if n.ResourceVersion != before.ResourceVersion {
			return fmt.Sprintf("the passes after the end of the session changed node %s", node)
		}

		return ""
	})
}

// scenarioRemediationLabel reports whether label is a value of the state label that fault-remediation writes.
func scenarioRemediationLabel(label string) bool {
	return slices.Contains([]statemanager.NVSentinelStateLabelValue{
		statemanager.RemediatingLabelValue, statemanager.RemediationSucceededLabelValue,
		statemanager.RemediationFailedLabelValue, statemanager.RemediationStoppedLabelValue,
	}, statemanager.NVSentinelStateLabelValue(label))
}

// scenarioAttemptsKept reports whether the remediation annotation of n keeps count attempts of group for
// post-remediation validation and has no equivalence group, as KeepAttemptsForValidation leaves it.
func scenarioAttemptsKept(n *corev1.Node, group string, count int) bool {
	state, ok := scenarioRemediationState(n)

	return ok && len(state.EquivalenceGroups) == 0 && state.ValidationAttempts[group] == count
}
