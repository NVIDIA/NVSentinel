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
	"math"
	"net/http"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// The require.Never scenarios of fault-quarantine in Kubernetes mode (ADR-067). Each scenario first proves that its
// input reached the cluster. Then it proves that the passes for the input ran, with scenarioControl or with a step
// that only the loop takes. Then it proves that fault-quarantine never takes a wrong or destructive step.

// A pass that finds no work writes nothing (ADR-067, "How the consumers reconcile a node"), and it reads the Node only
// from the cache. Each start of fault-quarantine lists every NodeHealth object, so a restart passes the node again
// with the same inputs, as a resync does. The first row is an open fault that no rule matches.
func TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode(t *testing.T) {
	tests := []struct {
		name string
		// setup brings node into its state, with fault-quarantine running unless stopped is true.
		setup   func(t *testing.T, s *nodeStoreScenario, node string)
		stopped bool
	}{
		{
			name: "open fault that no rule matches",
			setup: func(t *testing.T, s *nodeStoreScenario, node string) {
				s.apply(t, scenarioUnhealthy(node, scenarioCheck("ScenarioUnmatched")))
				require.Equal(t, 1, scenarioOpenFaults(t, s, node), "the fault must reach the NodeHealth object")
			},
		},
		{
			name: "quarantined node",
			setup: func(t *testing.T, s *nodeStoreScenario, node string) {
				s.apply(t, scenarioUnhealthy(node))
				scenarioWaitQuarantined(t, s, node)
			},
		},
		{
			name: "released node",
			setup: func(t *testing.T, s *nodeStoreScenario, node string) {
				s.apply(t, scenarioUnhealthy(node))
				scenarioWaitQuarantined(t, s, node)
				s.apply(t, scenarioHealthy(node))
				scenarioWaitReleased(t, s, node)
			},
		},
		{
			// The fault opens and clears while fault-quarantine is stopped, so the object has no open fault and the
			// node gets no section (ADR-067, "Clears while a consumer is stopped").
			name:    "no open fault",
			stopped: true,
			setup: func(t *testing.T, s *nodeStoreScenario, node string) {
				s.stop()
				s.apply(t, scenarioUnhealthy(node))
				s.apply(t, scenarioHealthy(node))
				require.Zero(t, scenarioOpenFaults(t, s, node), "the faults must clear in the NodeHealth object")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "no-work")
			reads := &testutils.Faults{Method: http.MethodGet, Path: scenarioNodePath(node)}
			opts := nodeStoreOptions{TomlConfig: scenarioRules(), Faults: []*testutils.Faults{reads}}
			s := startNodeStore(t, opts)

			tt.setup(t, s, node)

			if tt.stopped {
				s.restart(t, opts)
			}

			scenarioControl(t, s)

			if tt.stopped {
				require.Nil(t, s.section(node), "a node with no open fault must get no section")
				require.False(t, scenarioIsAnnotated(scenarioLiveNode(node)), "a node with no open fault must get no annotation")
			}

			before, gets := scenarioFootprints(t, s, node), reads.Count(http.MethodGet)

			for range 2 {
				s.restart(t, opts)
				scenarioControl(t, s)
			}

			scenarioNeverWrites(t, s, before)
			require.Equal(t, gets, reads.Count(http.MethodGet), "a pass with no work must not read the Node live")
		})
	}
}

// A fault at or below the report-again request of fault-quarantine is not a candidate (ADR-067 step 2). A cancel of an
// earlier session leaves such a request. Here the request is equal to the seq of the open fault, so a check with >=
// in place of > quarantines the node. A repeat of the fault gets a higher seq and starts the next session.
func TestNodeStoreLoop_FaultAtOrBelowReportAgainUpTo_NeverQuarantinesUntilARepeat(t *testing.T) {
	opts := nodeStoreOptions{TomlConfig: scenarioRules()}
	node := scenarioNode(t, "report-again")
	s := startNodeStore(t, opts)
	s.stop()

	fault := scenarioUnhealthy(node)
	s.apply(t, fault)

	seq := scenarioSeq(t, s, node)
	scenarioSeedStatus(t, s, node, v1alpha1.NodeHealthStatus{FaultQuarantine: &v1alpha1.FaultQuarantineStatus{
		Session: 1, State: v1alpha1.QuarantineStateCancelled, ReportAgainUpTo: seq,
	}})

	before := scenarioFootprints(t, s, node)

	s.restart(t, opts)
	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)

	// The repeat goes on a new connection, so the writer reads the request and writes the fault again.
	s.apply(t, fault)
	require.Greater(t, scenarioSeq(t, s, node), seq, "the writer must write the repeat with a higher seq")

	scenarioWaitQuarantined(t, s, node)
	require.EqualValues(t, 2, s.section(node).Session, "the repeat must start the next session")
}

// While its fault is open, fault-quarantine does not release a quarantined node (ADR-067 step 3). A forced repeat
// writes the fault again, so its seq goes up. The event ID in the annotation stays the first one (ADR-067, "The input
// of the decision code"). Only the key of the fault, not its ID, shows that the fault is still open.
func TestNodeStoreLoop_MatchingFaultOpen_NeverReleases(t *testing.T) {
	node := scenarioNode(t, "fault-open")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules()})

	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	seq := scenarioSeq(t, s, node)
	before := scenarioFootprints(t, s, node)

	s.apply(t, scenarioUnhealthy(node, scenarioMetadata(model.MetadataForcePublish, "true")))
	require.Greater(t, scenarioSeq(t, s, node), seq, "the writer must write the forced repeat")

	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)
}

// Database mode quarantined a node, so the IDs of its annotation are MongoDB ObjectIDs. Its new NodeHealth object has an
// open fault with the key and the action of the entry, so the fault is no candidate. An operator uncordons the node.
// fault-quarantine records Cancelled, so the open fault counts only from its next report, and no later pass cordons
// the node again (ADR-067 safety rule "Uncordons and untaints by someone else").
func TestNodeStoreLoop_UncordonOfDatabaseEraQuarantine_NeverCordonsAgain(t *testing.T) {
	node := scenarioNode(t, "database-era")
	gpu0 := []scenarioEventOpt{scenarioCheck("GpuXidError"), scenarioGPU("0")}

	entry := scenarioUnhealthy(node, gpu0...)
	entry.Id = unitDatabaseID
	annotation, err := json.Marshal(unitHeld(entry))
	require.NoError(t, err)

	updateTestNode(t.Context(), t, node, func(n *corev1.Node) {
		n.Annotations = map[string]string{
			common.QuarantineHealthEventAnnotationKey:           string(annotation),
			common.QuarantineHealthEventIsCordonedAnnotationKey: common.QuarantineHealthEventIsCordonedAnnotationValueTrue,
		}
		n.Spec.Unschedulable = true
	})

	s := startNodeStore(t, nodeStoreOptions{TomlConfig: sessionEndRules()})
	s.apply(t, scenarioUnhealthy(node, gpu0...))
	scenarioControl(t, s)

	require.Equal(t, []string{unitDatabaseID}, scenarioEntryIDs(node), "the entry of database mode holds the fault")
	require.Nil(t, s.section(node), "no session holds the node")

	updateTestNode(t.Context(), t, node, uncordonTestNode)

	require.Eventually(t, scenarioSectionIs(s, node, scenarioCancelled(1, scenarioSeq(t, s, node))),
		eventuallyTimeout, eventuallyPollInterval, "the uncordon records Cancelled")
	require.Eventually(t, scenarioNodeIs(node, func(n *corev1.Node) bool { return !scenarioIsAnnotated(n) }),
		eventuallyTimeout, eventuallyPollInterval, "the uncordon removes the annotations")

	scenarioControl(t, s)
	scenarioNever(t, func() bool {
		n := scenarioLiveNode(node)

		return n != nil && (n.Spec.Unschedulable || scenarioIsAnnotated(n))
	}, "the open fault counts only from its next report")
}

// A failed Node update of step 2 ends the pass before step 3 (ADR-067 safety rules). One batch opens a second fault
// and clears the held one, and the Node update of the join fails once. A pass that goes on to step 3 removes the last
// key and releases the node while the second fault is open.
func TestNodeStoreLoop_FailedJoin_NeverReleasesWhileTheFaultIsOpen(t *testing.T) {
	node := scenarioNode(t, "failed-join")
	patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Faults: []*testutils.Faults{patches}})

	held := scenarioUnhealthy(node)
	s.apply(t, held)
	scenarioWaitQuarantined(t, s, node)

	second := scenarioUnhealthy(node, scenarioEntities(scenarioEntity("GPU", "4"), scenarioEntity("PCI", "0002:00:04")))

	patches.Fail.Store(1)
	s.apply(t, second, scenarioHealthy(node))
	require.Equal(t, 1, scenarioOpenFaults(t, s, node), "the batch must open the second fault and clear the first")
	require.Eventually(t, func() bool { return patches.Fail.Load() == 0 },
		statusCheckTimeout, statusCheckPollInterval, "the join must fail once")

	scenarioControl(t, s)
	scenarioNever(t, func() bool {
		n, section := scenarioLiveNode(node), s.section(node)
		released := section == nil || section.Session != 1 || section.State != v1alpha1.QuarantineStateQuarantined

		return n != nil && (!n.Spec.Unschedulable || released)
	}, "fault-quarantine must not release a node whose fault is open")

	// A later pass joins the second fault and removes only the key of the cleared one.
	require.Eventually(t, func() bool {
		n := scenarioLiveNode(node)

		return n != nil && n.Spec.Unschedulable && scenarioAnnotated(n, second) && !scenarioAnnotated(n, held)
	}, eventuallyTimeout, eventuallyPollInterval, "a later pass must join the second fault")
	require.Equal(t, &v1alpha1.FaultQuarantineStatus{Session: 1, State: v1alpha1.QuarantineStateQuarantined},
		s.section(node), "the session must go on")
}

// Each Node update fails, as when etcd is full (ADR-067 safety rule "A full etcd and rollouts"). While the updates
// fail, a matching fault gets no cordon, no annotation and no record. When the Node updates work again, a later pass
// quarantines the node.
func TestNodeStoreLoop_FailedStartNodeUpdate_NeverRecordsOrCordons(t *testing.T) {
	node := scenarioNode(t, "failed-start")
	patches := &testutils.Faults{Method: http.MethodPatch, Path: scenarioNodePath(node)}
	patches.Fail.Store(math.MaxInt32)

	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Faults: []*testutils.Faults{patches}})
	before := scenarioFootprints(t, s, node)

	s.apply(t, scenarioUnhealthy(node))
	require.Eventually(t, func() bool { return patches.Count(http.MethodPatch) > 0 },
		statusCheckTimeout, statusCheckPollInterval, "the start must try the Node update")

	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)

	patches.Fail.Store(0)
	scenarioWaitQuarantined(t, s, node)
	require.EqualValues(t, 1, s.section(node).Session)
}

// Someone deletes the Node and creates it again with the same name while a Node update of fault-quarantine is on its
// way. Each update carries the resourceVersion of the earlier Node, also an update that changes only the annotation,
// so it gets a conflict, and the retry reads the new Node. A pass changes only the Node of its plan, so the retry stops
// there. The view is of the earlier Node (ADR-067, "The NodeHealth object"). So the new Node never gets the faults of
// the earlier Node, it keeps its own cordon, and the section of the earlier object does not change.
func TestNodeStoreLoop_NodeCreatedAgainDuringAnUpdate_NeverChangesTheNewNode(t *testing.T) {
	tests := []struct {
		name     string
		session  bool                                  // the node is quarantined before the update
		update   func(node string) *protos.HealthEvent // the report whose pass sends the update
		cordoned bool                                  // the new Node has a cordon of its own
	}{
		{name: "the start", update: func(node string) *protos.HealthEvent { return scenarioUnhealthy(node) }},
		{
			name: "a join that changes only the annotation", session: true,
			update: func(node string) *protos.HealthEvent { return scenarioUnhealthy(node, scenarioGPU("5")) },
		},
		{
			name: "the release", session: true, cordoned: true,
			update: func(node string) *protos.HealthEvent { return scenarioHealthy(node) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(e2eTestContext, 2*time.Minute)
			defer cancel()

			node := scenarioNode(t, "created-again")
			earlier := getTestNode(ctx, t, node).UID

			var (
				armed, createdAgain atomic.Bool
				retries             atomic.Int32 // the Node updates after the one that the new Node gets
			)

			wrap := func(next http.RoundTripper) http.RoundTripper {
				return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
					if req.Method == http.MethodPatch && req.URL.Path == scenarioNodePath(node) {
						if armed.CompareAndSwap(true, false) {
							createdAgain.Store(scenarioCreateNodeAgain(t, node, tt.cordoned))
						} else if createdAgain.Load() {
							retries.Add(1)
						}
					}

					return next.RoundTrip(req)
				})
			}
			s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Wrap: wrap})

			if tt.session {
				s.apply(t, scenarioUnhealthy(node))
				scenarioWaitQuarantined(t, s, node)
			}

			section := func() string {
				value, err := json.Marshal(s.section(node))
				if err != nil {
					return err.Error()
				}

				return string(value)
			}
			before := section()

			errorTypes := []string{"taint_and_cordon_error", "uncordon_error", "untaint_and_uncordon_error"}
			errorCounts := func() []float64 {
				counts := make([]float64, 0, len(errorTypes))
				for _, errorType := range errorTypes {
					counts = append(counts, getCounterVecValue(t, metrics.ProcessingErrors, errorType))
				}

				return counts
			}
			errorsBefore := errorCounts()

			armed.Store(true)
			s.apply(t, tt.update(node))
			require.Eventually(t, createdAgain.Load, eventuallyTimeout, eventuallyPollInterval,
				"the Node is created again during the Node update")
			require.NotEqual(t, earlier, getTestNode(ctx, t, node).UID)

			scenarioControl(t, s)
			scenarioNever(t, func() bool {
				n := scenarioLiveNode(node)

				return (n != nil && (scenarioIsAnnotated(n) || n.Spec.Unschedulable != tt.cordoned)) ||
					section() != before
			}, "fault-quarantine must not change the new Node with the faults of the earlier Node")
			assert.Zero(t, retries.Load(), "the retry on the new Node sends no Node update")
			assert.Equal(t, errorsBefore, errorCounts(), "a new Node with the same name counts no processing error")
		})
	}
}

// scenarioCreateNodeAgain deletes the Node and creates a new Node with the same name, with a cordon of its own when
// cordoned is true. It runs in fault-quarantine, so it reports an error with t.Errorf, and returns whether it worked.
func scenarioCreateNodeAgain(t *testing.T, node string, cordoned bool) bool {
	nodes := e2eTestClient.CoreV1().Nodes()
	if err := nodes.Delete(e2eTestContext, node, metav1.DeleteOptions{}); err != nil {
		t.Errorf("delete node %s: %v", node, err)

		return false
	}

	again := &corev1.Node{Name: node, Labels: map[string]string{informer.GPUNodeLabel: "true"}}
	again.Spec.Unschedulable = cordoned

	if _, err := nodes.Create(e2eTestContext, again, metav1.CreateOptions{}); err != nil {
		t.Errorf("create node %s again: %v", node, err)

		return false
	}

	return true
}

// The cache of the NodeHealth objects lags. The fault of the node clears, and it opens again while the release pass
// reads the Node, before the cache shows it. The release reads the object from the API server first, so the node stays
// cordoned, and session 1 goes on when the cache shows the fault again.
func TestNodeStoreLoop_FaultOpensAgainWhileTheCacheLags_KeepsTheNodeCordoned(t *testing.T) {
	node := scenarioNode(t, "opens-again")
	fault := scenarioUnhealthy(node)
	gate := &scenarioWatchGate{path: scenarioObjectsPath()}

	var (
		s                  *nodeStoreScenario
		armed, openedAgain atomic.Bool
	)

	wrap := func(next http.RoundTripper) http.RoundTripper {
		gated := gate.wrap(next)

		return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet && req.URL.Path == scenarioNodePath(node) &&
				req.URL.Query().Get("watch") != "true" && armed.CompareAndSwap(true, false) {
				// The release pass reads the Node from the API server. This runs in fault-quarantine, so it reports an
				// error with t.Errorf. The new connection makes the writer write the fault again.
				gate.pause()

				_, err := s.writer.ApplyHealthEvents(e2eTestContext, s.conn.Add(1), []*protos.HealthEvent{fault})
				if err != nil {
					t.Errorf("open the fault of node %s again: %v", node, err)
				}

				openedAgain.Store(err == nil)
			}

			return gated.RoundTrip(req)
		})
	}
	s = startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Wrap: wrap})
	t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

	s.apply(t, fault)
	scenarioWaitQuarantined(t, s, node)

	armed.Store(true)
	s.apply(t, scenarioHealthy(node))
	require.Eventually(t, openedAgain.Load, eventuallyTimeout, eventuallyPollInterval,
		"the fault opens again when the release pass reads the Node")

	v, err := s.r.nodeStore.View(t.Context(), node)
	require.NoError(t, err)
	require.NotNil(t, v)
	require.Empty(t, v.Faults, "the cache still shows the fault as cleared")

	scenarioNever(t, func() bool { return !scenarioInSession(s, node, 1) },
		"the node must stay quarantined while the cache shows the fault as cleared")

	gate.resume()
	scenarioControl(t, s)
	require.True(t, scenarioInSession(s, node, 1), "session 1 must go on")
}

// The release reads the NodeHealth object from the API server first. While that read fails, the node stays cordoned,
// and each failure counts as a failed read of the object. The release goes on when the read works again.
func TestNodeStoreLoop_ReleaseReadFails_KeepsTheNodeCordoned(t *testing.T) {
	node := scenarioNode(t, "read-fails")

	var (
		failing atomic.Bool
		failed  atomic.Int32
	)

	wrap := func(next http.RoundTripper) http.RoundTripper {
		return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet && req.URL.Path == scenarioObjectPath(node) && failing.Load() {
				failed.Add(1)

				return scenarioErrorResponse(req, http.StatusInternalServerError)
			}

			return next.RoundTrip(req)
		})
	}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Wrap: wrap})

	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	before := getCounterVecValue(t, metrics.ProcessingErrors, "unmarshal_error")

	failing.Store(true)
	s.apply(t, scenarioHealthy(node))
	require.Eventually(t, func() bool { return failed.Load() > 0 }, eventuallyTimeout, eventuallyPollInterval,
		"the release reads the NodeHealth object")
	scenarioNever(t, func() bool { return !scenarioInSession(s, node, 1) },
		"the node must stay quarantined while the read fails")
	assert.Greater(t, getCounterVecValue(t, metrics.ProcessingErrors, "unmarshal_error"), before,
		"a failed read of the object counts")

	failing.Store(false)
	scenarioWaitReleased(t, s, node)
}

// Two open faults share the PCI key and ask for two actions. An XID 48 whose GPU_UUID lookup failed names only the PCI
// address and asks for RESTART_VM. The same XID with the lookup names both and asks for COMPONENT_RESET. An entry
// that is at least as new as a fault holds its key. So the passes after the quarantine find no work and never write
// the Node again.
func TestNodeStoreLoop_TwoFaultsShareAKeyWithTwoActions_NeverRewriteTheNode(t *testing.T) {
	node := scenarioNode(t, "shared-key")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules()})

	pci, uuid := scenarioEntity("PCI", "0002:00:03"), scenarioEntity("GPU_UUID", "GPU-3")
	s.apply(t,
		scenarioUnhealthy(node, scenarioEntities(pci), scenarioAction(protos.RecommendedAction_RESTART_VM)),
		scenarioUnhealthy(node, scenarioEntities(pci, uuid), scenarioAction(protos.RecommendedAction_COMPONENT_RESET)),
	)
	require.Equal(t, 2, scenarioOpenFaults(t, s, node), "the two faults must reach the NodeHealth object")

	scenarioWaitQuarantined(t, s, node)
	require.Eventually(t, func() bool {
		n := scenarioLiveNode(node)

		return n != nil && scenarioAnnotated(n, scenarioUnhealthy(node, scenarioEntities(uuid)))
	}, eventuallyTimeout, eventuallyPollInterval, "the annotation must hold the GPU_UUID key of the second fault")

	scenarioControl(t, s)
	scenarioNeverWrites(t, s, scenarioFootprints(t, s, node))
}

// fault-quarantine removes a key only when a newer version of the same object shows that the fault cleared (ADR-067
// safety rule "Release only on evidence"). With no such evidence, it never uncordons the node, removes a key or
// records a session. A node that database mode quarantined also stays quarantined (ADR-067, "Change an install to
// Kubernetes mode"). A NodeStore that is not synced cannot reach a pass after Start, so this scenario has no row for
// it.
func TestNodeStoreLoop_NoEvidence_NeverReleases(t *testing.T) {
	opts := nodeStoreOptions{TomlConfig: scenarioRules()}
	unmatched := scenarioCheck("ScenarioUnmatched")

	quarantined := func(t *testing.T, s *nodeStoreScenario) string {
		t.Helper()

		node := scenarioNode(t, "no-evidence")
		s.apply(t, scenarioUnhealthy(node))
		scenarioWaitQuarantined(t, s, node)

		return node
	}

	tests := []struct {
		name string
		// setup returns a node whose annotation holds faults.
		setup func(t *testing.T, s *nodeStoreScenario) string
		// input takes away the evidence of the faults, and returns with fault-quarantine running.
		input func(t *testing.T, s *nodeStoreScenario, node string)
		// section is the section of fault-quarantine in the object of the node after the input.
		section *v1alpha1.FaultQuarantineStatus
	}{
		{
			// The new object starts at seq 1 again. So only the UID in the event IDs of the annotation shows that
			// the object has no evidence for them.
			name:  "object deleted and a new object written",
			setup: quarantined,
			input: func(t *testing.T, s *nodeStoreScenario, node string) {
				old := scenarioObject(t, s, node)
				require.NotNil(t, old)
				require.NoError(t, s.nh.Delete(t.Context(), old))

				s.apply(t, scenarioUnhealthy(node, unmatched))

				object := scenarioObject(t, s, node)
				require.NotNil(t, object, "the writer must create a new object")
				require.NotEqual(t, old.UID, object.UID)
				require.GreaterOrEqual(t, object.Spec.Seq, old.Spec.Seq,
					"the new object must reach the seq of the annotation entry")
			},
		},
		{
			// envtest runs no garbage collector, so the object of the earlier Node stays, and the writer never
			// writes it again. A restart passes the node, as a resync does.
			name: "Node replaced with a new UID",
			setup: func(t *testing.T, s *nodeStoreScenario) string {
				t.Helper()

				node := quarantined(t, s)
				s.stop()

				require.NoError(t, e2eTestClient.CoreV1().Nodes().Delete(t.Context(), node, metav1.DeleteOptions{}))
				createE2ETestNode(t.Context(), t, node, nil, nil, nil, false)

				object := scenarioObject(t, s, node)
				require.NotNil(t, object)
				require.Len(t, object.OwnerReferences, 1)
				require.NotEqual(t, getTestNode(t.Context(), t, node).UID, object.OwnerReferences[0].UID,
					"the object must belong to the earlier Node")

				return node
			},
			input:   func(t *testing.T, s *nodeStoreScenario, _ string) { s.restart(t, opts) },
			section: &v1alpha1.FaultQuarantineStatus{Session: 1, State: v1alpha1.QuarantineStateQuarantined},
		},
		{
			// A database quarantined the node, so the event IDs of its annotation are MongoDB ObjectIDs. Then a new
			// fault creates the first object of the node.
			name: "annotation of database mode and a new object",
			setup: func(t *testing.T, _ *nodeStoreScenario) string {
				t.Helper()

				node := createQuarantinedTestNode(t.Context(), t, generateTestID(), false)
				scenarioDeleteAtEnd(t, node)

				return node
			},
			input: func(t *testing.T, s *nodeStoreScenario, node string) {
				s.apply(t, scenarioUnhealthy(node, unmatched))
				require.Equal(t, 1, scenarioOpenFaults(t, s, node), "the fault must reach the new object")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := startNodeStore(t, opts)
			node := tt.setup(t, s)
			version := getTestNode(t.Context(), t, node).ResourceVersion

			tt.input(t, s, node)

			scenarioControl(t, s)
			scenarioNever(t, func() bool {
				n := scenarioLiveNode(node)

				return n != nil && (n.ResourceVersion != version || !reflect.DeepEqual(s.section(node), tt.section))
			}, "fault-quarantine must not change the node or record without evidence")
		})
	}
}

// When the Node and the records do not agree, fault-quarantine reads the Node from the API server before it acts
// (ADR-067 step 1). Here the Node cache lags: it shows the Node before the quarantine, with no annotation. The section
// records the session that holds the node. A decision on the cached Node records Released.
func TestNodeStoreLoop_LaggingNodeCache_NeverRecordsRelease(t *testing.T) {
	node := scenarioNode(t, "lagging-cache")
	gate := &scenarioWatchGate{}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), NodeWatch: gate.wrap})
	t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

	gate.pause()
	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	before := scenarioFootprints(t, s, node)

	// A change of the object passes the node while the cache still lags.
	s.apply(t, scenarioUnhealthy(node, scenarioCheck("ScenarioUnmatched")))
	require.Equal(t, 2, scenarioOpenFaults(t, s, node), "the second fault must reach the NodeHealth object")

	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)
}

// When someone else uncordons or untaints a quarantined node, fault-quarantine records Cancelled with a report-again
// request at spec.seq. Then it removes its annotations and keeps its taints and rule labels (ADR-067 safety rule
// "Uncordons and untaints by someone else"). The open fault is at or below the request, so the node gets no
// quarantine until the next report of the fault. That repeat starts session 2.
func TestNodeStoreLoop_EndedBySomeoneElse_CancelsAndNeverQuarantinesUntilARepeat(t *testing.T) {
	tests := []struct {
		name string
		// end is the change of the operator to the Node.
		end func(*corev1.Node)
		// cordoned and tainted tell whether the Node keeps the cordon and the taint of the quarantine.
		cordoned, tainted bool
	}{
		{name: "uncordon", end: uncordonTestNode, tainted: true},
		{
			name: "untaint",
			end: func(n *corev1.Node) {
				n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(taint corev1.Taint) bool {
					return taint.Key == scenarioXidTaint.Key
				})
			},
			cordoned: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "ended")
			s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules()})

			fault := scenarioUnhealthy(node)
			s.apply(t, fault)
			scenarioWaitQuarantined(t, s, node)

			updateTestNode(t.Context(), t, node, tt.end)

			require.Eventually(t, func() bool {
				n, section := scenarioLiveNode(node), s.section(node)

				return n != nil && !scenarioIsAnnotated(n) &&
					section != nil && section.State == v1alpha1.QuarantineStateCancelled
			}, eventuallyTimeout, eventuallyPollInterval, "fault-quarantine must cancel the session")

			section := s.section(node)
			require.EqualValues(t, 1, section.Session, "the cancel must keep the number of the session")
			require.Equal(t, scenarioSeq(t, s, node), section.ReportAgainUpTo,
				"the cancel must ask for a report of each open fault")

			n := getTestNode(t.Context(), t, node)
			assert.Equal(t, tt.cordoned, n.Spec.Unschedulable, "the cordon after the cancel")
			assert.Equal(t, tt.tainted, nodeHasTaint(n, scenarioXidTaint.Key), "the taint after the cancel")
			assert.Equal(t, "true", n.Labels[scenarioXidLabel], "the cancel must keep the rule label")

			before := scenarioFootprints(t, s, node)
			scenarioControl(t, s)
			scenarioNeverWrites(t, s, before)

			// The repeat goes on a new connection, so the writer reads the request and writes the fault again.
			s.apply(t, fault)
			require.Eventually(t, func() bool {
				n, section := scenarioLiveNode(node), s.section(node)

				return n != nil && n.Spec.Unschedulable && nodeHasTaint(n, scenarioXidTaint.Key) &&
					scenarioAnnotated(n, fault) && section != nil && section.Session == 2 &&
					section.State == v1alpha1.QuarantineStateQuarantined
			}, eventuallyTimeout, eventuallyPollInterval, "the repeat must start session 2")
		})
	}
}

// The record of a cancel fails, and the operator cordons the node again before the record works. The Node then shows
// no end of the session: only the uncordon that the Node informer saw shows it. fault-quarantine still records
// Cancelled and removes its annotations, so the session does not stay active. The cordon of the operator stays.
func TestNodeStoreLoop_ReCordonBeforeTheRecord_StillCancels(t *testing.T) {
	node := scenarioNode(t, "re-cordon")
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Faults: []*testutils.Faults{writes}})

	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	writes.Fail.Store(math.MaxInt32)
	tries := writes.Count(http.MethodPatch)

	updateTestNode(t.Context(), t, node, uncordonTestNode)
	require.Eventually(t, func() bool { return writes.Count(http.MethodPatch) > tries },
		statusCheckTimeout, statusCheckPollInterval, "fault-quarantine must try to record the cancel")

	updateTestNode(t.Context(), t, node, func(n *corev1.Node) { n.Spec.Unschedulable = true })
	writes.Fail.Store(0)

	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(node), s.section(node)

		return n != nil && !scenarioIsAnnotated(n) &&
			section != nil && section.State == v1alpha1.QuarantineStateCancelled
	}, eventuallyTimeout, eventuallyPollInterval, "fault-quarantine must cancel the session")

	before := scenarioFootprints(t, s, node)
	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)
	require.True(t, getTestNode(t.Context(), t, node).Spec.Unschedulable, "the cordon of the operator must stay")
}

// The Node cache lags, so a pass reads the uncordon or the untaint of the operator from the API server. It cancels
// session 1, and a repeat of the fault starts session 2. Only then does the Node informer deliver the change, so its
// callback is late. The change was on session 1, so fault-quarantine never cancels session 2 for it. In the last two
// cases, the operator cordons the node again after the uncordon. So the live Node looks quarantined, and session 1
// ends by the release of its fault. The record of the release raises endedUpTo over the entry of session 1. In the
// last case, a write of node-drainer gives that record a conflict, and step 1 of the next pass records the release.
func TestNodeStoreLoop_LateCallbackOfAnEndedSession_NeverCancelsTheNextSession(t *testing.T) {
	tests := []struct {
		name     string
		end      func(*corev1.Node) // the change of the operator to the Node
		release  bool               // the operator cordons the node again, and the fault clears
		conflict bool               // the record of the release gets a conflict
	}{
		{name: "uncordon", end: uncordonTestNode},
		{
			name: "untaint",
			end: func(n *corev1.Node) {
				n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(taint corev1.Taint) bool {
					return taint.Key == scenarioXidTaint.Key
				})
			},
		},
		{name: "uncordon and cordon again, then a release", end: uncordonTestNode, release: true},
		{
			name: "uncordon and cordon again, then a release whose record conflicts",
			end:  uncordonTestNode, release: true, conflict: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "late-callback")
			gate := &scenarioWatchGate{}
			conflict := &scenarioConflictOnce{path: scenarioStatusPath(node), node: node}
			s := startNodeStore(t, nodeStoreOptions{
				TomlConfig: scenarioRules(), NodeWatch: gate.wrap, Wrap: conflict.wrap,
			})
			t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

			// cached reports whether the Node cache has the version of the Node that the API server has.
			cached := func() bool {
				n, err := s.r.k8sClient.NodeInformer.GetNode(node)
				live := scenarioLiveNode(node)

				return err == nil && live != nil && n.ResourceVersion == live.ResourceVersion
			}

			fault := scenarioUnhealthy(node)
			s.apply(t, fault)
			scenarioWaitQuarantined(t, s, node)
			require.Eventually(t, cached, eventuallyTimeout, eventuallyPollInterval, "the Node cache has session 1")

			gate.pause()
			updateTestNode(t.Context(), t, node, tt.end)

			// A fault on another GPU passes the node, or the fault clears. The pass reads the Node from the API server.
			ended := v1alpha1.QuarantineStateCancelled
			if tt.release {
				updateTestNode(t.Context(), t, node, func(n *corev1.Node) { n.Spec.Unschedulable = true })
				conflict.armed.Store(tt.conflict)
				s.apply(t, scenarioHealthy(node))

				ended = v1alpha1.QuarantineStateReleased
			} else {
				s.apply(t, scenarioUnhealthy(node, scenarioGPU("5")))
			}

			require.Eventually(t, func() bool {
				n, section := scenarioLiveNode(node), s.section(node)

				return n != nil && !scenarioIsAnnotated(n) &&
					section != nil && section.Session == 1 && section.State == ended
			}, eventuallyTimeout, eventuallyPollInterval, "session 1 must end")

			if tt.conflict {
				require.Nil(t, conflict.writeErr.Load(), "the write of node-drainer must succeed")
				require.Positive(t, conflict.conflicts.Load(), "the record of the release must get a conflict")
			}

			// The repeat goes on a new connection, so the writer writes the fault again above the report-again request.
			s.apply(t, fault)
			require.Eventually(t, func() bool {
				n, section := scenarioLiveNode(node), s.section(node)

				return n != nil && n.Spec.Unschedulable && scenarioAnnotated(n, fault) &&
					section != nil && section.Session == 2 && section.State == v1alpha1.QuarantineStateQuarantined
			}, eventuallyTimeout, eventuallyPollInterval, "the repeat must start session 2")

			before := scenarioFootprints(t, s, node)

			// The informer delivers the change of session 1 only now, and its callback queues the node.
			gate.resume()
			require.Eventually(t, cached, eventuallyTimeout, eventuallyPollInterval, "the Node cache has session 2")

			scenarioControl(t, s)
			scenarioNeverWrites(t, s, before)
		})
	}
}

// Two fault-quarantine pods run at once, as in a rollout. The operator takes session 1 over: an uncordon, then a cordon
// again. Both Node watches lag, so pod A releases session 1 when the fault clears, and a repeat starts session 2. The
// watch of the NodeHealth objects of pod B lags too. Pod B then gets the late uncordon of session 1 while its view
// still shows session 1, so its cancel write fails on the old version. When its view catches up, the record of the
// release has raised endedUpTo over session 1 in the object. So neither pod cancels session 2.
func TestNodeStoreLoop_LateCallbackInAnotherPod_NeverCancelsTheNextSession(t *testing.T) {
	node := scenarioNode(t, "two-pods")
	nodesA, nodesB := &scenarioWatchGate{}, &scenarioWatchGate{}
	objectsB := &scenarioWatchGate{path: scenarioObjectsPath()}
	// writesB counts the writes of pod B to the NodeHealth object.
	writesB := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}

	a := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), NodeWatch: nodesA.wrap})
	b := startNodeStore(t, nodeStoreOptions{
		TomlConfig: scenarioRules(), NodeWatch: nodesB.wrap, Faults: []*testutils.Faults{writesB}, Wrap: objectsB.wrap,
	})
	// The cleanups run in reverse order, so the gates open before the pods stop.
	t.Cleanup(nodesA.resume)
	t.Cleanup(nodesB.resume)
	t.Cleanup(objectsB.resume)

	// caught reports whether the Node cache and the view of s have the versions that the API server has.
	caught := func(s *nodeStoreScenario) bool {
		n, err := s.r.k8sClient.NodeInformer.GetNode(node)
		live := scenarioLiveNode(node)
		v, viewErr := s.r.nodeStore.View(e2eTestContext, node)
		object, objectErr := scenarioGetObject(s, node)

		return err == nil && live != nil && n.ResourceVersion == live.ResourceVersion &&
			viewErr == nil && v != nil && objectErr == nil && object != nil && v.Version == object.ResourceVersion
	}

	fault := scenarioUnhealthy(node)
	a.apply(t, fault)
	scenarioWaitQuarantined(t, a, node)
	require.Eventually(t, func() bool { return caught(a) && caught(b) }, eventuallyTimeout, eventuallyPollInterval,
		"both pods have session 1")

	nodesA.pause()
	nodesB.pause()
	objectsB.pause()
	updateTestNode(t.Context(), t, node, uncordonTestNode)
	updateTestNode(t.Context(), t, node, func(n *corev1.Node) { n.Spec.Unschedulable = true })

	a.apply(t, scenarioHealthy(node))
	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(node), a.section(node)

		return n != nil && !scenarioIsAnnotated(n) &&
			section != nil && section.Session == 1 && section.State == v1alpha1.QuarantineStateReleased
	}, eventuallyTimeout, eventuallyPollInterval, "pod A must release session 1")

	// The repeat goes on a new connection, so the writer writes the fault again above the report-again request.
	a.apply(t, fault)
	require.Eventually(t, func() bool { return scenarioInSession(a, node, 2) }, eventuallyTimeout,
		eventuallyPollInterval, "pod A must start session 2")

	before := scenarioFootprints(t, a, node)
	writes := writesB.Count(http.MethodPatch)

	// Pod B gets the uncordon of session 1 with a view of session 1. Its cancel write fails on the old version.
	nodesB.resume()
	require.Eventually(t, func() bool { return writesB.Count(http.MethodPatch) > writes }, eventuallyTimeout,
		eventuallyPollInterval, "pod B must try to cancel with its view of session 1")
	scenarioNeverWrites(t, a, before)

	// The view of pod B catches up, and pod A gets its own late callback.
	objectsB.resume()
	nodesA.resume()
	require.Eventually(t, func() bool { return caught(a) && caught(b) }, eventuallyTimeout, eventuallyPollInterval,
		"both pods have session 2")

	scenarioControl(t, a)
	scenarioNeverWrites(t, a, before)
}

// The Node cache lags. The operator uncordons the node and cordons it again, to take it over from fault-quarantine. A
// fault then joins session 1 from a live read, which changes the annotation. An escalated report of the only fault
// replaces every entry. Only then does the Node informer deliver the uncordon. It was on session 1, so fault-quarantine
// still cancels session 1 and keeps the cordon of the operator.
func TestNodeStoreLoop_LateCallbackAfterAJoin_StillCancelsTheSession(t *testing.T) {
	tests := []struct {
		name string
		join []scenarioEventOpt // the report that joins session 1 while the Node cache lags
		// replaces is true when the join replaces every entry, so the annotation shares no event ID with the one that
		// the informer saw the uncordon on.
		replaces bool
	}{
		{name: "a fault on another GPU", join: []scenarioEventOpt{scenarioGPU("5")}},
		{
			name:     "an escalated report of the same fault",
			join:     []scenarioEventOpt{scenarioAction(protos.RecommendedAction_RESTART_BM)},
			replaces: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "late-take-over")
			gate := &scenarioWatchGate{}
			s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), NodeWatch: gate.wrap})
			t.Cleanup(gate.resume) // the cleanups run in reverse order, so the gate opens before fault-quarantine stops

			// cached reports whether the Node cache has the version of the Node that the API server has.
			cached := func() bool {
				n, err := s.r.k8sClient.NodeInformer.GetNode(node)
				live := scenarioLiveNode(node)

				return err == nil && live != nil && n.ResourceVersion == live.ResourceVersion
			}

			s.apply(t, scenarioUnhealthy(node))
			scenarioWaitQuarantined(t, s, node)
			require.Eventually(t, cached, eventuallyTimeout, eventuallyPollInterval, "the Node cache has session 1")

			before := scenarioEntryIDs(node)

			gate.pause()
			updateTestNode(t.Context(), t, node, uncordonTestNode)
			updateTestNode(t.Context(), t, node, func(n *corev1.Node) { n.Spec.Unschedulable = true })

			s.apply(t, scenarioUnhealthy(node, tt.join...))
			require.Eventually(t, func() bool {
				section := s.section(node)

				return !slices.Equal(scenarioEntryIDs(node), before) &&
					section != nil && section.Session == 1 && section.State == v1alpha1.QuarantineStateQuarantined
			}, eventuallyTimeout, eventuallyPollInterval, "the report must join session 1")
			require.Equal(t, !tt.replaces, slices.ContainsFunc(scenarioEntryIDs(node), func(id string) bool {
				return slices.Contains(before, id)
			}), "the join keeps an event ID only when it adds a key")

			gate.resume() // the informer delivers the uncordon only now
			require.Eventually(t, func() bool {
				n, section := scenarioLiveNode(node), s.section(node)

				return n != nil && !scenarioIsAnnotated(n) &&
					section != nil && section.Session == 1 && section.State == v1alpha1.QuarantineStateCancelled
			}, eventuallyTimeout, eventuallyPollInterval, "fault-quarantine must cancel session 1")
			require.True(t, getTestNode(t.Context(), t, node).Spec.Unschedulable, "the cordon of the operator must stay")
		})
	}
}

// While the circuit breaker is tripped, fault-quarantine runs only step 1 (ADR-067 safety rule "Circuit breaker"). A
// new matching fault gets no cordon, and a cleared fault gets no release. An uncordon by the operator is recorded as
// Cancelled, which also proves that the passes run. After a reset to CLOSED with the cursor RESUME and a restart, the
// passes act on the faults that are open now.
func TestNodeStoreLoop_TrippedBreaker_RunsOnlyStep1UntilReset(t *testing.T) {
	// A standing bound of 100 nodes keeps the breaker closed until the test trips it. A bound on the window can trip
	// by itself, because the breaker lowers it to the number of GPU nodes.
	opts := nodeStoreOptions{
		TomlConfig: scenarioRules(),
		Breaker:    &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedNodes: 100},
	}
	clears, uncordoned, opens := scenarioNode(t, "tripped-clear"), scenarioNode(t, "tripped-uncordon"),
		scenarioNode(t, "tripped-open")
	s := startNodeStore(t, opts)

	s.apply(t, scenarioUnhealthy(clears), scenarioUnhealthy(uncordoned))
	scenarioWaitQuarantined(t, s, clears)
	scenarioWaitQuarantined(t, s, uncordoned)

	// The breaker keeps its state in its ConfigMap, so a trip outlives a restart.
	s.stop()
	scenarioSetBreaker(t, scenarioBreakerName(t), breaker.StateTripped, breaker.CursorModeResume)
	s.restart(t, opts)

	before := scenarioFootprints(t, s, clears, opens)

	s.apply(t, scenarioHealthy(clears), scenarioUnhealthy(opens))
	require.Zero(t, scenarioOpenFaults(t, s, clears), "the fault must clear")
	require.Equal(t, 1, scenarioOpenFaults(t, s, opens), "the new fault must reach the NodeHealth object")

	updateTestNode(t.Context(), t, uncordoned, uncordonTestNode)
	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(uncordoned), s.section(uncordoned)

		return n != nil && !scenarioIsAnnotated(n) &&
			section != nil && section.State == v1alpha1.QuarantineStateCancelled
	}, eventuallyTimeout, eventuallyPollInterval, "step 1 must record the cancel while the breaker is tripped")

	scenarioNeverWrites(t, s, before)
	require.Equal(t, string(breaker.StateTripped), scenarioBreakerData(scenarioBreakerName(t))["status"])

	// The reset procedure: set the ConfigMap to CLOSED with the cursor RESUME, then restart fault-quarantine.
	s.stop()
	scenarioSetBreaker(t, scenarioBreakerName(t), breaker.StateClosed, breaker.CursorModeResume)
	s.restart(t, opts)

	scenarioWaitQuarantined(t, s, opens)
	scenarioWaitReleased(t, s, clears)
}

// A restart with a new rule set applies it to the open faults of all nodes at once. ADR-067 explains this in "The
// difference that a consumer can see". The circuit breaker bounds the number of cordons: it trips at its threshold,
// and no node gets a cordon after that.
func TestNodeStoreLoop_NewRuleMatchesManyNodes_BreakerStopsAtTheThreshold(t *testing.T) {
	const threshold = 2

	newRule := scenarioCheck("ScenarioNewRule")
	nodes := []string{
		scenarioNode(t, "new-rule"), scenarioNode(t, "new-rule"), scenarioNode(t, "new-rule"),
		scenarioNode(t, "new-rule"),
	}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules()})

	for _, node := range nodes {
		s.apply(t, scenarioUnhealthy(node, newRule))
		require.Equal(t, 1, scenarioOpenFaults(t, s, node), "the fault must reach the object of %s", node)
	}

	scenarioControl(t, s)

	for _, node := range nodes {
		require.False(t, getTestNode(t.Context(), t, node).Spec.Unschedulable, "no rule matches the fault of %s yet", node)
	}

	rules := scenarioRules()
	rules.RuleSets = append(rules.RuleSets, config.QuarantineRuleSet{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "new-rule", Version: "1",
			Match: config.Match{Any: []config.Rule{{
				Kind: "HealthEvent", Expression: "event.checkName == 'ScenarioNewRule'",
			}}},
		},
		Cordon: config.Cordon{ShouldCordon: true},
	})
	s.restart(t, nodeStoreOptions{
		TomlConfig: rules,
		Breaker:    &breaker.Config{Window: 5 * time.Minute, TripMaxNodes: threshold},
	})

	cordoned := func() int {
		count := 0

		for _, node := range nodes {
			if n := scenarioLiveNode(node); n != nil && n.Spec.Unschedulable {
				count++
			}
		}

		return count
	}

	require.Eventually(t, func() bool {
		return scenarioBreakerData(scenarioBreakerName(t))["status"] == string(breaker.StateTripped) &&
			cordoned() == threshold
	}, eventuallyTimeout, eventuallyPollInterval, "the breaker must trip at its threshold")
	require.Never(t, func() bool { return cordoned() > threshold },
		neverTimeout, neverPollInterval, "no node must get a cordon after the breaker trips")
}

// A standing bound counts the nodes that fault-quarantine holds, so a quarantine reaches it at once. The breaker
// checks it only in a pass with work, so a pass of a resync never trips the breaker. A release pass has work, so it
// trips the breaker at the bound, and the node stays quarantined, as in database mode. Here maxCordonedPercentage is
// 10 with at most ten GPU nodes, so the bound is one node.
func TestNodeStoreLoop_StandingBoundReached_TripsOnlyOnAPassWithWork(t *testing.T) {
	opts := nodeStoreOptions{
		TomlConfig: scenarioRules(),
		Breaker:    &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedPercentage: 10},
	}
	node, probe := scenarioNode(t, "standing"), scenarioNode(t, "standing-probe")

	gpuNodes, err := e2eTestClient.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{
		LabelSelector: informer.GPUNodeLabel + "=" + informer.GPUNodeLabelValue,
	})
	require.NoError(t, err)
	require.LessOrEqual(t, len(gpuNodes.Items), 10, "with at most ten GPU nodes, the bound is one node")

	status := func() string { return scenarioBreakerData(scenarioBreakerName(t))["status"] }

	s := startNodeStore(t, opts)
	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)
	require.Equal(t, string(breaker.StateClosed), status())

	s.restart(t, opts)

	// The probe proves that the passes of the restart ran with no breaker check. Its section holds a session and its
	// Node has no annotation, so step 1 records Released. No rule matches its faults, so steps 2 and 3 find no work.
	unmatched := scenarioCheck("ScenarioUnmatched")
	s.apply(t, scenarioUnhealthy(probe, unmatched))
	scenarioSeedStatus(t, s, probe, v1alpha1.NodeHealthStatus{FaultQuarantine: &v1alpha1.FaultQuarantineStatus{
		Session: 1, State: v1alpha1.QuarantineStateQuarantined,
	}})
	s.apply(t, scenarioUnhealthy(probe, unmatched, scenarioCodes("79")))
	require.Eventually(t, func() bool {
		section := s.section(probe)

		return section != nil && section.State == v1alpha1.QuarantineStateReleased
	}, eventuallyTimeout, eventuallyPollInterval, "step 1 must record Released for the probe")

	require.Never(t, func() bool { return status() != string(breaker.StateClosed) },
		neverTimeout, neverPollInterval, "a pass with no work must not trip the breaker")

	before := scenarioFootprints(t, s, node)

	s.apply(t, scenarioHealthy(node))
	require.Zero(t, scenarioOpenFaults(t, s, node), "the fault must clear")
	require.Eventually(t, func() bool { return status() == string(breaker.StateTripped) },
		eventuallyTimeout, eventuallyPollInterval, "the release pass must trip the breaker at the bound")
	scenarioNeverWrites(t, s, before)
}

// Kubernetes mode puts a floor of two nodes on the bound that the percentage gives (ADR-067). The configuration of
// the test above then gives a bound of two nodes. The release pass counts one held node, so it does not trip the
// breaker, and it releases the node.
func TestNodeStoreLoop_StandingFloor_ReleaseDoesNotTrip(t *testing.T) {
	opts := nodeStoreOptions{
		TomlConfig: scenarioRules(),
		Breaker:    &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedPercentage: 10, StandingFloor: 2},
	}
	node := scenarioNode(t, "standing-floor")

	gpuNodes, err := e2eTestClient.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{
		LabelSelector: informer.GPUNodeLabel + "=" + informer.GPUNodeLabelValue,
	})
	require.NoError(t, err)
	require.LessOrEqual(t, len(gpuNodes.Items), 10, "with at most ten GPU nodes, the percentage gives one node")

	s := startNodeStore(t, opts)
	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	s.apply(t, scenarioHealthy(node))
	scenarioWaitReleased(t, s, node)
	require.Equal(t, string(breaker.StateClosed), scenarioBreakerData(scenarioBreakerName(t))["status"],
		"the release must not trip the breaker")
}

// In dry run, fault-quarantine records WouldQuarantine and writes its annotations and the dry-run marker (ADR-067
// safety rule "Dry run"). It writes no cordon, taint or rule label. The first record of the start fails, so step 1 of
// a later pass records the start from the annotation of dry run.
func TestNodeStoreLoop_DryRun_NeverCordonsTaintsOrLabels(t *testing.T) {
	node := scenarioNode(t, "dry-run")
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	writes.Fail.Store(1)

	s := startNodeStore(t, nodeStoreOptions{
		TomlConfig: scenarioRules(), DryRun: true, Faults: []*testutils.Faults{writes},
	})

	s.apply(t, scenarioUnhealthy(node))
	require.Eventually(t, func() bool { return writes.Fail.Load() == 0 },
		statusCheckTimeout, statusCheckPollInterval, "the first record of the start must fail")
	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(node), s.section(node)

		return n != nil && scenarioIsAnnotated(n) &&
			n.Annotations[common.QuarantineHealthEventDryRunAnnotationKey] ==
				common.QuarantineHealthEventDryRunAnnotationValue &&
			section != nil && section.State == v1alpha1.QuarantineStateWouldQuarantine
	}, eventuallyTimeout, eventuallyPollInterval, "step 1 must record the start of dry run as WouldQuarantine")

	before := scenarioFootprints(t, s, node)
	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)

	n := getTestNode(t.Context(), t, node)
	assert.False(t, n.Spec.Unschedulable, "dry run must not cordon")
	assert.False(t, nodeHasTaint(n, scenarioXidTaint.Key), "dry run must not taint")
	assert.NotContains(t, n.Labels, scenarioXidLabel, "dry run must not label")
}

// ADR-049 validation needs a full drain in the session that holds the node (ADR-067, "Changes in each component").
// With a drain of one GPU, the release creates no ValidationRequest and releases the node as usual. The other drain
// records that do not count are rows of TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain.
func TestNodeStoreLoop_PartialDrain_NeverCreatesValidationRequest(t *testing.T) {
	rules := scenarioRules()
	rules.Validation = validationConfig([]config.ValidationRuleSet{{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "xid-diag", Version: "1",
			Match: config.Match{Any: []config.Rule{{
				Kind: "HealthEvent", Expression: "event.checkName == 'SysLogsXIDError'",
			}}},
		},
		Tests: []string{"dcgm-diag"},
	}})
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules})
	node := scenarioNode(t, "drain")

	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	annotations := getTestNode(t.Context(), t, node).Annotations
	require.NotEmpty(t, annotations[common.QuarantineValidationHealthEventAnnotationKey],
		"the fault must ask for validation")

	started, finished := metav1.NewMicroTime(time.Now()), metav1.NewMicroTime(time.Now())
	s.seedDrain(t, node, v1alpha1.NodeDrainerStatus{Session: s.section(node).Session, Drains: []v1alpha1.DrainRecord{{
		State: v1alpha1.RecordStateSucceeded, StartedAt: started, FinishedAt: &finished,
		Scope: &v1alpha1.Entity{Type: "GPU", Value: "3"},
	}}})

	// A new API server answers the first list after about one second. This check sends that list, so each check of the
	// require.Never below ends in time.
	require.False(t, scenarioRequested(node), "no ValidationRequest must exist before the clear")

	s.apply(t, scenarioHealthy(node))
	scenarioWaitReleased(t, s, node)

	require.Never(t, func() bool { return scenarioRequested(node) },
		neverTimeout, neverPollInterval, "the release must not create a ValidationRequest")
	require.Empty(t, listValidationRequestTests(t.Context(), t, node))
}

// After a reset of the circuit breaker with the cursor CREATE, open faults count only from their next report (ADR-067
// safety rule "Circuit breaker", ADR-022). Before it is ready, fault-quarantine sets the report-again request of each
// node that it does not quarantine to spec.seq. A node that it quarantines keeps its section. Then it sets the cursor
// back to RESUME. A fault that opens after the reset, and a repeat of an old fault, quarantine their nodes.
func TestNodeStoreLoop_CreateCursor_NeverQuarantinesOldFaultsUntilTheirNextReport(t *testing.T) {
	opens, repeats := scenarioNode(t, "create-open"), scenarioNode(t, "create-repeat")
	held := scenarioNode(t, "create-held")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules()})

	s.apply(t, scenarioUnhealthy(held))
	scenarioWaitQuarantined(t, s, held)
	s.stop()

	// The faults open while the breaker is tripped. Then the operator resets the breaker with the cursor CREATE.
	old, repeated := scenarioUnhealthy(opens), scenarioUnhealthy(repeats)
	s.apply(t, old, repeated)
	scenarioSetBreaker(t, scenarioBreakerName(t), breaker.StateClosed, breaker.CursorModeCreate)
	s.restart(t, nodeStoreOptions{
		TomlConfig: scenarioRules(),
		Breaker:    &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedNodes: 100},
	})

	require.Equal(t, new(scenarioQuarantined(1, 0)), s.section(held), "the reset must keep the quarantined session")

	for _, node := range []string{opens, repeats} {
		section := s.section(node)
		require.NotNil(t, section, "the reset must write a report-again request for %s", node)
		require.Equal(t, scenarioSeq(t, s, node), section.ReportAgainUpTo, "the request of %s", node)
	}

	require.Equal(t, string(breaker.CursorModeResume), scenarioBreakerData(scenarioBreakerName(t))["cursor"])

	scenarioControl(t, s)
	require.Never(t, func() bool {
		for _, node := range []string{opens, repeats} {
			n := scenarioLiveNode(node)
			if n != nil && (n.Spec.Unschedulable || scenarioIsAnnotated(n)) {
				return true
			}
		}

		return false
	}, neverTimeout, neverPollInterval, "a fault that was open at the reset must wait for its next report")

	fresh := scenarioUnhealthy(opens, scenarioEntities(scenarioEntity("GPU", "4"), scenarioEntity("PCI", "0002:00:04")))
	s.apply(t, fresh)
	scenarioWaitQuarantined(t, s, opens)

	n := getTestNode(t.Context(), t, opens)
	require.True(t, scenarioAnnotated(n, fresh), "the fault that opened after the reset must quarantine the node")
	require.False(t, scenarioAnnotated(n, old), "the fault of the reset must wait for its next report")

	// The repeat goes on a new connection, so the writer reads the request and writes the fault again.
	s.apply(t, repeated)
	scenarioWaitQuarantined(t, s, repeats)
}

// A fault opens between the first view of the CREATE reset and its write, so the write gets a conflict. The reset then
// writes the Latest of the first view on the newer version of the object. So the fault that was open at the reset
// waits for its next report. The fault that opened after the reset quarantines the node.
func TestNodeStoreLoop_CreateCursor_ConflictDuringTheSweep_KeepsTheResetCut(t *testing.T) {
	node := scenarioNode(t, "create-conflict")
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules()})
	s.stop()

	old := scenarioUnhealthy(node)
	s.apply(t, old)

	cut := scenarioSeq(t, s, node)
	scenarioSetBreaker(t, scenarioBreakerName(t), breaker.StateClosed, breaker.CursorModeCreate)

	opened := scenarioUnhealthy(node, scenarioEntities(scenarioEntity("GPU", "4"), scenarioEntity("PCI", "0002:00:04")))
	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node), Before: func() {
		// This runs in fault-quarantine, so it reports an error with t.Errorf.
		if _, err := s.writer.ApplyHealthEvents(e2eTestContext, s.conn.Add(1), []*protos.HealthEvent{opened}); err != nil {
			t.Errorf("write the fault that opens during the reset: %v", err)
		}
	}}
	s.restart(t, nodeStoreOptions{
		TomlConfig: scenarioRules(),
		Breaker:    &breaker.Config{Window: 5 * time.Minute, TripMaxCordonedNodes: 100},
		Faults:     []*testutils.Faults{writes},
	})

	require.Greater(t, scenarioSeq(t, s, node), cut, "the fault must open during the reset")
	require.GreaterOrEqual(t, writes.Count(http.MethodPatch), 2, "the reset must write again after the conflict")

	section := s.section(node)
	require.NotNil(t, section, "the reset must write a report-again request")
	require.Equal(t, cut, section.ReportAgainUpTo, "the request must be the Latest of the first view of the reset")
	require.Equal(t, string(breaker.CursorModeResume), scenarioBreakerData(scenarioBreakerName(t))["cursor"])

	require.Eventually(t, func() bool {
		n := scenarioLiveNode(node)

		return n != nil && n.Spec.Unschedulable && scenarioAnnotated(n, opened)
	}, eventuallyTimeout, eventuallyPollInterval, "the fault that opened after the reset must quarantine the node")

	scenarioControl(t, s)
	require.Never(t, func() bool {
		n := scenarioLiveNode(node)

		return n != nil && scenarioAnnotated(n, old)
	}, neverTimeout, neverPollInterval, "the fault of the reset must wait for its next report")
}
