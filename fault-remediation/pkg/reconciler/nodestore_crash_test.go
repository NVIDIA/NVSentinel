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
	"maps"
	"math"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// fault-remediation stops at a crash point around the create of a maintenance CR, and a restart finishes the record
// (ADR-067, "Safety rules": "Safe restarts"). A refused API call stands for the crash: fault-remediation repeats the
// call and fails until the test restarts fault-remediation. The restart finds the Pending record. When the maintenance
// CR exists, the restart finds it by the name in the record. So the record gets one maintenance CR with the name of the
// record. It also gets one log-collector Job, and with a cap, one counted attempt.
func TestNodeStoreRemediation_CrashAroundTheCreate_CreatesOneRequest(t *testing.T) {
	tests := []struct {
		name string
		opts remediationOptions
		// crash returns the injectors of the first start, and a condition that is true at the crash point.
		crash func(node string) ([]*testutils.Faults, func() bool)
		// jobs is the number of log-collector Jobs at the end.
		jobs int
		// attempts is the attempt count of the restart group at the end. With no cap, fault-remediation counts none.
		attempts int
		// creates is the number of creates of the maintenance CR that the restart sends. When the create landed before
		// the crash, the restart must find the maintenance CR with a read and must not send the create again.
		creates int
	}{
		{
			name: "after the Pending write, before the log-collector Job",
			opts: remediationOptions{LogCollector: true},
			crash: func(node string) ([]*testutils.Faults, func() bool) {
				jobs := &testutils.Faults{Method: http.MethodPost, Path: "/apis/batch/v1/namespaces/"}
				jobs.Fail.Store(math.MaxInt32)

				return []*testutils.Faults{jobs}, func() bool {
					all, err := scenarioJobs()

					return jobs.Count(http.MethodPost) > 0 && err == nil && len(all[node]) == 0
				}
			},
			jobs:    1,
			creates: 1,
		},
		{
			name: "before the create of the maintenance CR reaches the API server",
			crash: func(node string) ([]*testutils.Faults, func() bool) {
				requests := &testutils.Faults{Method: http.MethodPost, Path: scenarioRebootNodesPath()}
				requests.Fail.Store(math.MaxInt32)

				return []*testutils.Faults{requests}, func() bool {
					all, err := scenarioRequests(rebootNodeGVR)

					return requests.Count(http.MethodPost) > 0 && err == nil && len(all[node]) == 0
				}
			},
			creates: 1,
		},
		{
			name: "after the create of the maintenance CR, before the Running write",
			// The attempt of the create is at the cap. So the row also proves that an attempt at the cap creates the
			// maintenance CR.
			opts: remediationOptions{MaxAttempts: 1},
			crash: func(node string) ([]*testutils.Faults, func() bool) {
				writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}

				// The status writes fail from the create of the maintenance CR on. So the record stays Pending while
				// its maintenance CR exists.
				var armed atomic.Int64

				requests := &testutils.Faults{Method: http.MethodPost, Path: scenarioRebootNodesPath(), Before: func() {
					armed.Store(int64(writes.Count(http.MethodPatch)))
					writes.Fail.Store(math.MaxInt32)
				}}

				return []*testutils.Faults{writes, requests}, func() bool {
					all, err := scenarioRequests(rebootNodeGVR)

					return requests.Count(http.MethodPost) > 0 && err == nil && len(all[node]) == 1 &&
						int64(writes.Count(http.MethodPatch)) > armed.Load()
				}
			},
			attempts: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "fr-crash")
			injectors, crashed := tt.crash(node)

			first := tt.opts
			first.Faults = injectors
			s := startRemediation(t, first)

			seq := scenarioDrain(t, s, node, nil, scenarioFault(node, protos.RecommendedAction_RESTART_BM))
			eventID := scenarioEventID(t, s, node, seq)
			request := scenarioRequestName(t, s, node, seq)

			require.Eventually(t, func() bool {
				rec := scenarioRecord(s, node, seq)

				return rec != nil && rec.State == v1alpha1.RecordStatePending && rec.Request == request && crashed()
			}, scenarioTimeout, scenarioTick, "fault-remediation reaches the crash point with a Pending record")

			// polls counts the reads and the creates of the maintenance CR that the restart sends.
			polls := &testutils.Faults{Path: scenarioRebootNodesPath()}
			restarted := tt.opts
			restarted.Faults = []*testutils.Faults{polls}
			s.restart(t, restarted)

			if tt.opts.LogCollector {
				job := scenarioWaitJobs(t, node, 1)[0]
				assert.Equal(t, eventID, job.Labels[scenarioJobEventLabel], "the Job has the event ID of the record")
				scenarioCompleteJobs(t, node)
			}

			running := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning, "the restart finishes the record")
			assert.Equal(t, request, running.Request)
			assert.Positive(t, polls.Count(http.MethodGet), "the restart reads the maintenance CR of the record")
			assert.Equal(t, tt.creates, polls.Count(http.MethodPost),
				"the restart creates the maintenance CR only when the create did not land")

			section := s.section(node)
			require.NotNil(t, section)
			assert.Len(t, section.Remediations, 1, "the restart writes no second record")

			requests, err := scenarioRequests(rebootNodeGVR)
			require.NoError(t, err)
			assert.Equal(t, []string{request}, requests[node], "one maintenance CR")

			jobs, err := scenarioJobs()
			require.NoError(t, err)
			assert.Len(t, jobs[node], tt.jobs, "at most one log-collector Job")

			n := scenarioLiveNode(node)
			require.NotNil(t, n)
			assert.Equal(t, tt.attempts, scenarioAttemptCount(n, scenarioRestartGroup),
				"the restart finds the maintenance CR by its name and counts no second attempt")
		})
	}
}

// The create of a maintenance CR takes the name of its record, so a lost Running write cannot hide the maintenance CR
// from the next pass (ADR-067, "How the consumers reconcile a node", step 4). The template of the test names the
// maintenance CR from the ID of the health event of the create. The connector writes the fault of a Pending record
// again, so the rewrite takes the place of the fault of the record and has another ID. Then the Running write of the
// record fails. In the first row, the status write fails, and the cap of one must not end the record Failed while its
// maintenance CR runs. In the second row, the connector writes the fault again during the create. The write of the
// connector makes the Running write lose its race, and fault-remediation must not create a second maintenance CR.
func TestNodeStoreRemediation_LostRunningWrite_FindsTheRequestByTheRecordName(t *testing.T) {
	tests := []struct {
		name     string
		opts     remediationOptions
		rewrite  bool // the connector writes the fault again during the create; else the Running write fails with 500
		attempts int  // the attempt count of the restart group at the end
	}{
		{name: "a failed Running write at the cap of one", opts: remediationOptions{MaxAttempts: 1}, attempts: 1},
		{name: "a rewrite of the fault during the create", rewrite: true},
	}

	actions := maps.Clone(restartAndResetRemediationActions)
	reboot := actions["RESTART_BM"]
	reboot.TemplateFileName = "fault-id-rebootnode-template.yaml"
	actions["RESTART_BM"] = reboot

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "fr-name")
			fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)

			nh, err := k8sstore.NewClient(testRestConfig)
			require.NoError(t, err)

			var hooked atomic.Bool

			writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
			// The hook runs in an API call of fault-remediation, so it reports an error with t.Errorf.
			creates := &testutils.Faults{Method: http.MethodPost, Path: scenarioRebootNodesPath(), Before: func() {
				defer hooked.Store(true)

				if !tt.rewrite {
					writes.Fail.Store(1)

					return
				}

				_, err := k8sstore.NewWriter(nh, 0).ApplyHealthEvents(testContext, 1,
					[]*protos.HealthEvent{scenarioRepeat(fault)})
				if err != nil {
					t.Errorf("write the fault of node %s again: %v", node, err)
				}
			}}

			opts := tt.opts
			opts.LogCollector, opts.Actions, opts.Faults = true, actions, []*testutils.Faults{writes, creates}
			s := startRemediation(t, opts)

			seq := scenarioDrain(t, s, node, nil, fault)
			request := remediation.RequestCRName("maintenance-"+scenarioEventID(t, s, node, seq),
				scenarioTarget(t, s, node, seq))

			pending := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStatePending, "the fault gets a record")
			require.Equal(t, request, pending.Request, "the record takes the name that the template renders")
			scenarioWaitJobs(t, node, 1)

			s.apply(t, scenarioRepeat(fault))
			rewrite := scenarioSeqOf(t, s, node, fault)
			require.Greater(t, rewrite, seq, "forcePublish gives the fault a new seq")

			scenarioCompleteJobs(t, node)
			s.drained(t, node, nil, rewrite)

			require.Eventually(t, hooked.Load, scenarioTimeout, scenarioTick, "the rewrite gets a create")

			var hookSeq int64 // the seq of the rewrite of the hook

			if tt.rewrite {
				hookSeq = int64(scenarioSeqOf(t, s, node, fault))
				s.drained(t, node, nil, datastore.OrderKey(hookSeq))
			}

			require.Eventually(t, func() bool {
				rec := scenarioRecord(s, node, seq)

				return rec != nil && rec.State != v1alpha1.RecordStatePending
			}, scenarioTimeout, scenarioTick, "the record leaves Pending")

			assert.Zero(t, writes.Fail.Load(), "the Running write after the create fails")

			scenarioNever(t, func() string {
				if diff := scenarioRequestsDiff(node, rebootNodeGVR, request); diff != "" {
					return diff
				}

				rec := scenarioRecord(s, node, seq)
				if rec == nil || rec.State != v1alpha1.RecordStateRunning || rec.Request != request {
					return fmt.Sprintf("node %s has the record %+v, want Running with the maintenance CR %s", node,
						rec, request)
				}

				return ""
			})

			// A Running write that lands keeps the Latest of the create pass. A pass that finds the maintenance CR after a
			// lost write takes its own Latest, which has the rewrite of the hook.
			rec := scenarioRecord(s, node, seq)
			require.NotNil(t, rec)
			assert.GreaterOrEqual(t, rec.StartedSeq, hookSeq, "a later pass finds the maintenance CR after the lost write")

			n := scenarioLiveNode(node)
			require.NotNil(t, n)
			assert.Equal(t, tt.attempts, scenarioAttemptCount(n, scenarioRestartGroup),
				"the next pass finds the maintenance CR and counts no second attempt")
		})
	}
}

// Before the attempt count and the create of a maintenance CR, fault-remediation reads the NodeHealth object again from
// the API server. The view of a pass comes from a cache (ADR-067, "How the consumers reconcile a node"). So a change of
// spec after the view, or a read that fails, stops the create, and fault-remediation counts no attempt. A failed read
// of the maintenance CR also stops the create. Only NotFound, or a kind that the API server does not serve, counts as
// no maintenance CR. In the first row, the connector clears the fault while the pass reads the maintenance CR of the
// Pending record.
func TestNodeStoreRemediation_StaleViewOrFailedReadAtTheCreate_NeverCreatesTheRequest(t *testing.T) {
	tests := []struct {
		name      string
		clear     bool                 // the connector clears the fault when the pass reads the maintenance CR
		failReads bool                 // each read of the object from the API server fails
		failCRs   bool                 // each read of the maintenance CR fails with 500, which is not NoMatch
		state     v1alpha1.RecordState // the state of the record after the window
	}{
		{name: "the connector clears the fault during the pass", clear: true, state: v1alpha1.RecordStateFailed},
		{name: "the read of the object fails", failReads: true, state: v1alpha1.RecordStatePending},
		{name: "the read of the maintenance CR fails", failCRs: true, state: v1alpha1.RecordStatePending},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "fr-recheck")
			fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)

			// Each pass of the Pending record reads its maintenance CR before it reads the object again.
			crReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioRebootNodesPath() + "/maintenance-" + node}
			objectReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioObjectPath(node)}

			if tt.clear {
				nh, err := k8sstore.NewClient(testRestConfig)
				require.NoError(t, err)

				// The hook runs in an API call of fault-remediation, so it reports an error with t.Errorf.
				crReads.Before = func() {
					_, err := k8sstore.NewWriter(nh, 0).ApplyHealthEvents(testContext, 1,
						[]*protos.HealthEvent{scenarioHealthy(fault)})
					if err != nil {
						t.Errorf("clear the fault of node %s: %v", node, err)
					}
				}
			}

			if tt.failReads {
				objectReads.Fail.Store(math.MaxInt32)
			}

			if tt.failCRs {
				crReads.Fail.Store(math.MaxInt32)
			}

			s := startRemediation(t, remediationOptions{MaxAttempts: 1,
				Faults: []*testutils.Faults{crReads, objectReads}})
			seq := scenarioDrain(t, s, node, nil, fault)

			require.Eventually(t, func() bool { return crReads.Count(http.MethodGet) > 0 }, scenarioTimeout,
				scenarioTick, "the Pending record gets a pass that can create its maintenance CR")

			noCreate := func() string {
				requests, err := scenarioRequests(rebootNodeGVR)
				if err != nil {
					return err.Error()
				}

				n := scenarioLiveNode(node)
				if n == nil {
					return fmt.Sprintf("node %s cannot be read", node)
				}

				if len(requests[node]) > 0 || scenarioAttemptCount(n, scenarioRestartGroup) > 0 {
					return fmt.Sprintf("node %s has the maintenance CRs %v and %d attempts", node, requests[node],
						scenarioAttemptCount(n, scenarioRestartGroup))
				}

				return ""
			}

			scenarioNever(t, noCreate)

			// The count of the wait above grows when a read starts, before the read and its hook end. So the read of the
			// next pass can come after the window. The test waits for it and for the end of its pass, and then checks again.
			require.Eventually(t, func() bool { return crReads.Count(http.MethodGet) > 1 }, scenarioTimeout,
				scenarioTick, "a later pass of the record reads its maintenance CR")
			scenarioWaitPass(t, s, node)
			require.Empty(t, noCreate(), "the later pass creates no maintenance CR and counts no attempt")

			scenarioWaitState(t, s, node, seq, tt.state, "the next pass decides on the object as it is")
			assert.Equal(t, tt.failReads, getCounterVecValue(t, metrics.ProcessingErrors, "status_recheck_error", node) > 0,
				"only a read that fails counts status_recheck_error")
		})
	}
}

// Before the attempt count, fault-remediation reads the Node again and stops at an uncordon or an untaint (ADR-067
// safety rule "Uncordons and untaints by someone else"). An operator uncordons or untaints the node while a pass of the
// Pending record reads its maintenance CR, after the view of the pass. fault-quarantine cancels the session at such a
// change, but it does not run in the scenarios. So the record must wait as Pending, with no attempt count, no
// remediating label and no maintenance CR. When the node gets its cordon or its taint again, the record creates its
// maintenance CR. In the second row, the node stays cordoned and loses only the taint of its quarantine.
func TestNodeStoreRemediation_UncordonOrUntaintDuringThePass_CreatesTheRequestOnlyWhenHeld(t *testing.T) {
	taint := map[string]any{"key": "nvsentinel.dgxc.nvidia.com/quarantine", "value": "true", "effect": "NoSchedule"}
	cordon := map[string]any{"spec": map[string]any{"unschedulable": true}}
	uncordon := map[string]any{"spec": map[string]any{"unschedulable": false}}
	tainted := map[string]any{"spec": map[string]any{"taints": []any{taint}}}
	untainted := map[string]any{"spec": map[string]any{"taints": nil}}

	tests := []struct {
		name    string
		prepare func(t *testing.T, node string) // records the quarantine of fault-quarantine on the Node
		lose    map[string]any                  // the Node patch of the operator during the pass
		restore map[string]any                  // the Node patch that gives the quarantine back
	}{
		{
			name:    "an uncordon",
			prepare: scenarioRecordCordon,
			lose:    uncordon,
			restore: cordon,
		},
		{
			name: "an untaint of a cordoned node",
			prepare: func(t *testing.T, node string) {
				scenarioRecordCordon(t, node)
				scenarioRecordTaint(t, node, taint)
			},
			lose:    untainted,
			restore: tainted,
		},
		{
			name: "an untaint of a node that the quarantine only taints",
			prepare: func(t *testing.T, node string) {
				require.NoError(t, scenarioPatchNode(t.Context(), node, uncordon))
				scenarioRecordTaint(t, node, taint)
			},
			lose:    untainted,
			restore: tainted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "fr-held")
			fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)

			var armed atomic.Bool

			// The hook runs in an API call of fault-remediation, so it reports an error with t.Errorf.
			crReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioRebootNodesPath() + "/maintenance-" + node,
				Before: func() {
					if !armed.CompareAndSwap(true, false) {
						return
					}

					if err := scenarioPatchNode(testContext, node, tt.lose); err != nil {
						t.Errorf("change node %s: %v", node, err)
					}
				}}
			// Only the pass that goes on to the attempt count reads the object again.
			objectReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioObjectPath(node)}

			s := startRemediation(t, remediationOptions{MaxAttempts: 3,
				Faults: []*testutils.Faults{crReads, objectReads}})

			s.apply(t, fault)
			seq := scenarioSeqOf(t, s, node, fault)
			s.quarantine(t, node)
			tt.prepare(t, node)

			request := scenarioRequestName(t, s, node, seq)

			armed.Store(true)
			s.drained(t, node, nil, seq)

			require.Eventually(t, func() bool { return !armed.Load() && objectReads.Count(http.MethodGet) > 0 },
				scenarioTimeout, scenarioTick, "a pass of the Pending record reads the object again after the change")

			rechecks := objectReads.Count(http.MethodGet)

			waits := func() string {
				n := scenarioLiveNode(node)
				if n == nil {
					return fmt.Sprintf("node %s cannot be read", node)
				}

				if rec := scenarioRecord(s, node, seq); rec == nil || rec.State != v1alpha1.RecordStatePending {
					return fmt.Sprintf("node %s has the record %+v after %s", node, rec, tt.name)
				}

				if label, attempts := n.Labels[statemanager.NVSentinelStateLabelKey],
					scenarioAttemptCount(n, scenarioRestartGroup); attempts > 0 ||
					label != string(statemanager.DrainSucceededLabelValue) {
					return fmt.Sprintf("node %s has the label %q and %d attempts after %s", node, label, attempts,
						tt.name)
				}

				return scenarioRequestsDiff(node, rebootNodeGVR)
			}

			scenarioNever(t, waits)

			// The count grows when a read starts, before the read ends. So the test waits for a later read and for the
			// end of its pass, and then checks again before it gives the quarantine back.
			require.Eventually(t, func() bool { return objectReads.Count(http.MethodGet) > rechecks }, scenarioTimeout,
				scenarioTick, "a later pass reads the object again")
			scenarioWaitPass(t, s, node)
			require.Empty(t, waits(), "the later pass leaves the record Pending with no attempt count and no maintenance CR")

			// The healthy case: the quarantine holds the node again, so the next pass goes on to the attempt count and the
			// create.
			require.NoError(t, scenarioPatchNode(t.Context(), node, tt.restore))

			running := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning,
				"the record creates its maintenance CR when the quarantine holds the node again")
			assert.Equal(t, request, running.Request)
			assert.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, request), "one maintenance CR")

			n := scenarioLiveNode(node)
			require.NotNil(t, n)
			assert.Equal(t, 1, scenarioAttemptCount(n, scenarioRestartGroup), "only the create counts an attempt")
		})
	}
}

// Before the attempt count, fault-remediation reads the Node again and stops when the Node has another UID than the
// view (ADR-067, "The NodeHealth object"). A Node with the same name replaces the Node while a pass of the Pending
// record reads its maintenance CR, after the view of the pass. envtest runs no garbage collector, so the NodeHealth
// object of the earlier Node stays, as it does in a cluster until the collector runs. The new Node has no state of
// NVSentinel. So it must get no attempt count, no state label and no maintenance CR, and the record stays Pending.
func TestNodeStoreRemediation_NodeReplacedDuringThePass_NeverActsOnTheNewNode(t *testing.T) {
	node := scenarioNode(t, "fr-replaced")
	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)

	var armed atomic.Bool

	// The hook runs in an API call of fault-remediation, so it reports an error with t.Errorf.
	crReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioRebootNodesPath() + "/maintenance-" + node,
		Before: func() {
			if !armed.CompareAndSwap(true, false) {
				return
			}

			if err := scenarioReplaceNode(testContext, node); err != nil {
				t.Errorf("replace node %s: %v", node, err)
			}
		}}
	// Only a pass that reaches recheckBeforeCreate reads the object again.
	objectReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioObjectPath(node)}

	s := startRemediation(t, remediationOptions{MaxAttempts: 3, Faults: []*testutils.Faults{crReads, objectReads}})

	s.apply(t, fault)
	seq := scenarioSeqOf(t, s, node, fault)
	s.quarantine(t, node)
	scenarioRecordCordon(t, node)

	earlier := scenarioLiveNode(node)
	require.NotNil(t, earlier)

	armed.Store(true)
	s.drained(t, node, nil, seq)

	require.Eventually(t, func() bool { return !armed.Load() && objectReads.Count(http.MethodGet) > 0 },
		scenarioTimeout, scenarioTick, "a pass of the Pending record reads the object again after the replacement")

	n := scenarioLiveNode(node)
	require.NotNil(t, n)
	require.NotEqual(t, earlier.UID, n.UID, "a new Node must replace the Node")

	owners := scenarioObject(t, s, node).OwnerReferences
	require.Len(t, owners, 1)
	require.Equal(t, earlier.UID, owners[0].UID, "the NodeHealth object must belong to the earlier Node")

	untouched := func() string {
		n := scenarioLiveNode(node)
		if n == nil {
			return fmt.Sprintf("node %s cannot be read", node)
		}

		if state, ok := n.Annotations[annotation.AnnotationKey]; ok {
			return fmt.Sprintf("the new node %s has the remediation annotation %s", node, state)
		}

		if label, ok := n.Labels[statemanager.NVSentinelStateLabelKey]; ok {
			return fmt.Sprintf("the new node %s has the state label %q", node, label)
		}

		if rec := scenarioRecord(s, node, seq); rec == nil || rec.State != v1alpha1.RecordStatePending {
			return fmt.Sprintf("node %s has the record %+v after the replacement", node, rec)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR)
	}

	scenarioNever(t, untouched)

	// The wait above sees the read of the object when it starts. So the test also waits for the end of that pass, and
	// then checks the new Node, the record and the maintenance CRs again.
	scenarioWaitPass(t, s, node)
	require.Empty(t, untouched(), "the pass that found the new Node leaves it untouched")
}

// Before the attempt count, fault-remediation reads the view again and stops when the quarantine session ended (see
// recheckBeforeCreate). fault-quarantine records a cancel while a pass of the Pending record reads its maintenance CR,
// after the view of the pass. The node stays cordoned and keeps the cordon annotation of fault-quarantine, as after an
// uncordon that someone undid before fault-quarantine recorded the cancel. So the record must get no attempt count, no
// remediating label and no maintenance CR, and the next pass ends the session and removes the record.
func TestNodeStoreRemediation_CancelDuringThePass_CreatesNoRequest(t *testing.T) {
	node := scenarioNode(t, "fr-cancel")
	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)

	var (
		armed atomic.Bool
		s     *remediationScenario
	)

	// The hook runs in an API call of fault-remediation, so it reports an error with t.Errorf. It reads s, which the
	// test sets before it arms the hook.
	crReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioRebootNodesPath() + "/maintenance-" + node,
		Before: func() {
			if !armed.CompareAndSwap(true, false) {
				return
			}

			if err := scenarioCancelIn(testContext, s, node); err != nil {
				t.Errorf("cancel the session of node %s: %v", node, err)
			}
		}}
	// Only a pass that reaches recheckBeforeCreate reads the object again.
	objectReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioObjectPath(node)}
	// fault-remediation has no state on the Node in this test, so the end of the session writes no Node either. Each
	// Node update of fault-remediation is then an act that a later cleanup can hide from the checks below.
	nodeWrites := &testutils.Faults{Method: http.MethodPut, Path: "/api/v1/nodes/" + node}

	s = startRemediation(t, remediationOptions{MaxAttempts: 3,
		Faults: []*testutils.Faults{crReads, objectReads, nodeWrites}})

	s.apply(t, fault)
	seq := scenarioSeqOf(t, s, node, fault)
	s.quarantine(t, node)
	scenarioRecordCordon(t, node)

	armed.Store(true)
	s.drained(t, node, nil, seq)

	require.Eventually(t, func() bool { return !armed.Load() && objectReads.Count(http.MethodGet) > 0 },
		scenarioTimeout, scenarioTick, "a pass of the Pending record reads the object again after the cancel")

	scenarioNever(t, func() string {
		n := scenarioLiveNode(node)
		if n == nil {
			return fmt.Sprintf("node %s cannot be read", node)
		}

		if label, attempts := n.Labels[statemanager.NVSentinelStateLabelKey],
			scenarioAttemptCount(n, scenarioRestartGroup); attempts > 0 ||
			label == string(statemanager.RemediatingLabelValue) {
			return fmt.Sprintf("node %s has the label %q and %d attempts after the cancel", node, label, attempts)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR)
	})

	// A failed read also gives no record, so only a read of the section that succeeds shows the removal.
	require.Eventually(t, func() bool {
		object, err := scenarioGetObject(s, node)

		return err == nil && object != nil && object.Status.FaultRemediation != nil &&
			scenarioRecordIn(object.Status.FaultRemediation, seq) == nil
	}, scenarioTimeout, scenarioTick, "the next pass ends the session and removes the record")

	scenarioWaitPass(t, s, node)
	assert.Zero(t, nodeWrites.Count(http.MethodPut), "fault-remediation must not update the Node of a cancelled session")
}

// Before the attempt count, fault-remediation reads the view again from the cache and stops when the faults changed
// (see recheckBeforeCreate). The connector clears the fault after the Recheck of a pass of the Pending record, while
// the pass reads the Node. The cache has the clear before the view read, so the record must get no attempt count, no
// remediating label and no maintenance CR. No other fault can take the place of the record, so the next pass fails it.
func TestNodeStoreRemediation_FaultClearedDuringTheNodeRead_CreatesNoRequest(t *testing.T) {
	node := scenarioNode(t, "fr-cleared")
	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)

	var (
		recheck, nodeRead, cleared atomic.Bool
		s                          *remediationScenario
	)

	objectPath, nodePath := scenarioObjectPath(node), "/api/v1/nodes/"+node

	// The wrapper runs in API calls of fault-remediation, so it reports an error with t.Errorf. It reads s, which the
	// test sets before it arms the wrapper. Only Recheck reads the object, so the end of that read arms the Node read
	// that comes next in the same pass.
	wrap := func(next http.RoundTripper) http.RoundTripper {
		return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet && req.URL.Path == nodePath && nodeRead.CompareAndSwap(true, false) {
				if err := scenarioClearIn(testContext, s, fault); err != nil {
					t.Errorf("clear the fault of node %s: %v", node, err)
				}

				cleared.Store(true)
			}

			resp, err := next.RoundTrip(req)
			if req.Method == http.MethodGet && req.URL.Path == objectPath && recheck.CompareAndSwap(true, false) {
				nodeRead.Store(true)
			}

			return resp, err
		})
	}

	s = startRemediation(t, remediationOptions{MaxAttempts: 3, Wrap: wrap})

	s.apply(t, fault)
	seq := scenarioSeqOf(t, s, node, fault)
	s.quarantine(t, node)

	recheck.Store(true)
	s.drained(t, node, nil, seq)

	require.Eventually(t, cleared.Load, scenarioTimeout, scenarioTick,
		"the connector clears the fault during the Node read of the pass")

	noCreate := func() string {
		n := scenarioLiveNode(node)
		if n == nil {
			return fmt.Sprintf("node %s cannot be read", node)
		}

		if label, attempts := n.Labels[statemanager.NVSentinelStateLabelKey],
			scenarioAttemptCount(n, scenarioRestartGroup); attempts > 0 ||
			label == string(statemanager.RemediatingLabelValue) {
			return fmt.Sprintf("node %s has the label %q and %d attempts after the clear", node, label, attempts)
		}

		return scenarioRequestsDiff(node, rebootNodeGVR)
	}

	scenarioNever(t, noCreate)
	scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateFailed,
		"no open fault can take the place of the record, so the record fails")
	require.Empty(t, noCreate(), "the record fails with no maintenance CR")
}

// The stop before the attempt count needs the cordon annotation of fault-quarantine (see the uncordon test above). A
// rule set can taint a node and not cordon it, and fault-quarantine writes its cordon annotation only when it cordons
// the node. So a node with such a quarantine is not cordoned and has no cordon annotation, and it must still get its
// maintenance CR.
func TestNodeStoreRemediation_TaintOnlyQuarantine_CreatesTheRequest(t *testing.T) {
	node := scenarioNode(t, "fr-taint-only")
	s := startRemediation(t, remediationOptions{MaxAttempts: 3})

	fault := scenarioFault(node, protos.RecommendedAction_RESTART_BM)
	s.apply(t, fault)
	seq := scenarioSeqOf(t, s, node, fault)
	s.quarantine(t, node)

	// scenarioHold cordons the node, and a taint-only rule set does not.
	uncordon := map[string]any{"spec": map[string]any{"unschedulable": false}}
	require.NoError(t, scenarioPatchNode(t.Context(), node, uncordon))

	request := scenarioRequestName(t, s, node, seq)
	s.drained(t, node, nil, seq)

	running := scenarioWaitState(t, s, node, seq, v1alpha1.RecordStateRunning,
		"a node with a taint-only quarantine gets its maintenance CR")
	assert.Equal(t, request, running.Request)
	assert.Empty(t, scenarioRequestsDiff(node, rebootNodeGVR, request), "one maintenance CR")

	n := scenarioLiveNode(node)
	require.NotNil(t, n)
	assert.Equal(t, 1, scenarioAttemptCount(n, scenarioRestartGroup), "the create counts one attempt")
}

// scenarioRebootNodesPath returns the path of the RebootNode collection, to which fault-remediation sends the create of
// the maintenance CR of a RESTART_BM fault.
func scenarioRebootNodesPath() string {
	return "/apis/" + rebootNodeGVR.Group + "/" + rebootNodeGVR.Version + "/" + rebootNodeGVR.Resource
}

// scenarioObjectPath returns the path of the NodeHealth object of node, which fault-remediation reads again before the
// create of a maintenance CR.
func scenarioObjectPath(node string) string {
	return "/apis/" + scenarioNodeHealths.Group + "/" + scenarioNodeHealths.Version + "/" +
		scenarioNodeHealths.Resource + "/" + node
}

// scenarioStatusPath returns the path of the status of the NodeHealth object of node, to which fault-remediation
// writes its records.
func scenarioStatusPath(node string) string {
	return scenarioObjectPath(node) + "/status"
}
