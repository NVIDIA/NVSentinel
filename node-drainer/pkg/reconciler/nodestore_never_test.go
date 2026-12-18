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

package reconciler_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// The require.Never scenarios of node-drainer in Kubernetes mode (ADR-067). Each scenario first proves that its input
// reached the API server. Then it proves that the passes for the input ran, with scenarioWaitPass, scenarioControl or
// the request counter of testutils.Faults. Then it proves that node-drainer never evicts a pod, creates a custom drain
// or records a drain that it must not.

// node-drainer acts only for a node that an active quarantine session holds for it. It acts only for an open fault that
// the quarantine annotation holds (AGENTS.md rule 8; ADR-067, "How the consumers reconcile a node" and "Safety rules").
// Each row runs on a node that gets the built-in drain, so a wrong decision evicts its pod. node-drainer checks the
// rows before it chooses the drain method. So only one row also runs on a node that the custom drain selects, where a
// wrong decision creates a custom drain. Each row writes the quarantine annotation last, so the Node trigger queues a
// pass that sees the whole input. The test waits until a pass of each node reads the whole input of the node.
func TestNodeStoreDrain_HealthyNodes_NeverEvictOrWrite(t *testing.T) {
	tests := []struct {
		name string
		// custom also runs the row on a node that the custom drain selects.
		custom bool
		// setup writes the input of the row for node, which has a pod in scenarioApps.
		setup func(t *testing.T, s *drainerScenario, node string)
	}{
		{
			name: "no NodeHealth object",
			setup: func(t *testing.T, s *drainerScenario, node string) {
				scenarioAnnotate(t, s, node, true, scenarioFault(node))

				object, err := scenarioGetObject(s, node)
				require.NoError(t, err)
				require.Nil(t, object, "node %s must have no NodeHealth object", node)
			},
		},
		{
			// The annotation holds one of the two keys of the open fault, so a check of any key finds it. This check comes
			// last before the drain method, so the row also runs with the custom drain.
			name:   "open fault that the annotation holds only in part",
			custom: true,
			setup: func(t *testing.T, s *drainerScenario, node string) {
				s.apply(t, scenarioFault(node, func(e *protos.HealthEvent) {
					e.EntitiesImpacted = append(e.EntitiesImpacted,
						&protos.Entity{EntityType: "PCI", EntityValue: "0000:0a:00.0"})
				}))
				scenarioRecordQuarantine(t, s, node, false)
				scenarioAnnotate(t, s, node, true, scenarioFault(node))
			},
		},
		{
			name: "WouldQuarantine and node-drainer not in dry run",
			setup: func(t *testing.T, s *drainerScenario, node string) {
				s.apply(t, scenarioFault(node))
				v := scenarioRecordQuarantine(t, s, node, true)
				scenarioAnnotate(t, s, node, false, scenarioEvents(v)...)
			},
		},
		{
			// fault-quarantine updates the Node of the next session before it records the session.
			name: "Released session",
			setup: func(t *testing.T, s *drainerScenario, node string) {
				s.apply(t, scenarioFault(node))
				scenarioRecordQuarantine(t, s, node, false)
				v := scenarioRecordRelease(t, s, node, false)
				scenarioAnnotate(t, s, node, true, scenarioEvents(v)...)
			},
		},
		{
			// fault-quarantine records Cancelled before it removes its annotation.
			name: "Cancelled session",
			setup: func(t *testing.T, s *drainerScenario, node string) {
				s.apply(t, scenarioFault(node))
				scenarioRecordQuarantine(t, s, node, false)
				v := scenarioRecordRelease(t, s, node, true)
				scenarioAnnotate(t, s, node, false, scenarioEvents(v)...)
			},
		},
		{
			name: "object of an earlier Node with the same name",
			setup: func(t *testing.T, s *drainerScenario, node string) {
				s.apply(t, scenarioFault(node))
				uid := scenarioReplaceNode(t, s, node)
				v := scenarioRecordQuarantine(t, s, node, false)
				require.NotEqual(t, uid, v.NodeUID, "the object of node %s must belong to the earlier Node", node)
				scenarioAnnotate(t, s, node, true, scenarioEvents(v)...)
			},
		},
	}

	// updates counts the Node updates of node-drainer for the node, so a label write that a later pass removes also
	// fails the row. The nodes come before node-drainer starts, because each counter needs the name of its node.
	type input struct {
		row, path, node string
		setup           func(t *testing.T, s *drainerScenario, node string)
		updates         *testutils.Faults
	}

	var (
		inputs []input
		faults []*testutils.Faults
	)

	for _, tt := range tests {
		paths := map[string]map[string]string{"built-in": nil}
		if tt.custom {
			paths["custom"] = scenarioCustomLabels()
		}

		for path, labels := range paths {
			node := scenarioNode(t, "healthy", labels)
			scenarioPodOn(t, node, scenarioApps, node+"-app", "")

			updates := &testutils.Faults{Method: http.MethodPut, Path: scenarioNodePath(node)}
			faults = append(faults, updates)
			inputs = append(inputs, input{row: tt.name, path: path, node: node, setup: tt.setup, updates: updates})
		}
	}

	s := startDrainer(t, drainerOptions{Toml: scenarioCustomToml(), Faults: faults})

	for _, in := range inputs {
		in.setup(t, s, in.node)
	}

	// acted returns what node-drainer did for the node of in, or "" when it did nothing.
	acted := func(in input) string {
		if footprint := scenarioFootprint(s, in.node, in.node+"-app"); footprint != "" {
			return footprint
		}

		if in.updates.Count(http.MethodPut) > 0 {
			return "node-drainer updated the Node"
		}

		return ""
	}

	for _, in := range inputs {
		scenarioWaitPass(t, s, in.node, func() bool { return acted(in) != "" })
	}

	scenarioNever(t, func() bool {
		for _, in := range inputs {
			if footprint := acted(in); footprint != "" {
				t.Logf("row %q, %s drain: %s", in.row, in.path, footprint)

				return true
			}
		}

		return false
	}, "node-drainer must not act for a node that no active session holds for it")
}

// A fault that drainOverrides.skip or a stop rule set takes out of the drain never evicts a pod in any pass (ADR-067
// step 2). node-drainer moves the label of a skip to drain-succeeded before it records the skip, as database mode
// does. So when the first label update fails, a later pass moves the label and records the skip.
//
// node-drainer records a stop before it moves the label to drain-stopped. So after a failed write of the decision, a
// stop rule that reads the state label matches again. The write fails three times, so the next evaluation reads a
// cache that shows a label that moved too early. When the label update after the write fails, a later pass moves the
// label.
func TestNodeStoreDrain_HeldFaultsThatMustNotDrain_NeverEvict(t *testing.T) {
	tests := []struct {
		name string
		// stop is the expression of a stop rule set of node-drainer, or "" for none.
		stop string
		skip bool
		// failures fails the first three writes of the section, and then the first update of the Node. Without it, the
		// first update of the Node fails.
		failures bool
		label    statemanager.NVSentinelStateLabelValue
	}{
		{
			name: "drainOverrides.skip, with a failed label update", skip: true,
			label: statemanager.DrainSucceededLabelValue,
		},
		{
			name: "stop rule set on the state label, with failed writes", stop: stopQuarantinedStateExpression,
			failures: true, label: statemanager.DrainStoppedLabelValue,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			toml := scenarioToml()
			if tt.stop != "" {
				toml.RuleSets = []config.DrainRuleSet{stopRuleSet("scenario-stop", tt.stop)}
			}

			node := scenarioNode(t, "must-not-drain", nil)
			pod := node + "-app"
			scenarioPodOn(t, node, scenarioApps, pod, "")

			writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
			labels := &testutils.Faults{Method: http.MethodPut, Path: scenarioNodePath(node)}

			if tt.failures {
				writes.Fail.Store(3)
				writes.Before = func() { labels.Fail.Store(1) }
			} else {
				labels.Fail.Store(1)
			}

			s := startDrainer(t, drainerOptions{Toml: toml, Faults: []*testutils.Faults{writes, labels}})

			fault := scenarioFault(node)
			if tt.skip {
				fault.DrainOverrides = &protos.BehaviourOverrides{Skip: true}
			}

			s.apply(t, fault)
			seq := scenarioSeqs(t, s, node)[0]
			s.quarantine(t, node)

			require.Eventually(t, func() bool {
				section := s.section(node)
				label, _, err := scenarioStateLabel(s, node)

				return section != nil && err == nil && label == string(tt.label) &&
					slices.Equal(section.Skipped, scenarioIf(tt.skip, seq)) &&
					slices.Equal(section.Stopped, scenarioIf(!tt.skip, seq))
			}, scenarioWait, scenarioPoll, "node-drainer must record the decision of node %s and move its label", node)
			require.Zero(t, writes.Fail.Load(), "each injected failure of the decision write must happen")
			require.Zero(t, labels.Fail.Load(), "the injected failure of the label update must happen")

			scenarioTrigger(t, s, node)
			scenarioControl(t, s)
			scenarioNever(t, func() bool {
				section := s.section(node)

				return scenarioPodFootprint(s, scenarioApps, pod) != "" || section == nil || len(section.Drains) > 0
			}, "node-drainer must not drain a fault that it skipped or stopped")
		})
	}
}

// node-drainer records a drain before it acts (ADR-067 safety rules "Safe restarts" and "A full etcd and rollouts").
// While each write of the decision fails, as when etcd is full, node-drainer evicts no pod. When the writes work
// again, node-drainer records the drain and then evicts the pod.
func TestNodeStoreDrain_RecordWriteFails_NeverEvicts(t *testing.T) {
	node := scenarioNode(t, "record-fails", nil)
	pod := node + "-app"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	writes.Fail.Store(math.MaxInt32)

	s := startDrainer(t, drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{writes}})
	s.apply(t, scenarioFault(node))
	seq := scenarioSeqs(t, s, node)[0]
	s.quarantine(t, node)

	require.Eventually(t, func() bool { return writes.Count(http.MethodPatch) > 0 }, scenarioWait, scenarioPoll,
		"node-drainer must try to record the drain of node %s", node)

	tries := writes.Count(http.MethodPatch)

	scenarioNever(t, func() bool { return scenarioPodFootprint(s, scenarioApps, pod) != "" },
		"node-drainer must not evict a pod while the record of the drain fails")
	require.Greater(t, writes.Count(http.MethodPatch), tries, "node-drainer must try again during the window")

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err, "a failed read proves nothing about the writes")
	require.NotNil(t, object)
	require.Nil(t, object.Status.NodeDrainer, "no write of the section must land while the writes fail")

	writes.Fail.Store(0)

	require.Eventually(t, func() bool {
		return scenarioRecordOf(s.section(node), seq) != nil && scenarioEvicted(s, scenarioApps, pod)
	}, scenarioWait, scenarioPoll, "node-drainer must record the drain and then evict the pod")
}

// Before node-drainer decides a held fault, it reads the Node from the API server (ADR-067 step 2). The cached
// annotation can belong to an earlier session. While that read fails, node-drainer decides nothing. Step 3 then also
// creates no custom drain, because no read proved the annotation. When the read works again, node-drainer decides and
// drains.
func TestNodeStoreDrain_LiveNodeReadFails_NeverDecides(t *testing.T) {
	tests := []struct {
		name string
		// custom seeds a Running custom drain record of the first fault, whose custom drain does not exist yet.
		custom bool
	}{
		{name: "held faults to decide"},
		{name: "a held fault to decide and a custom drain record with no custom drain", custom: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			toml, labels := scenarioToml(), map[string]string(nil)
			if tt.custom {
				toml, labels = scenarioCustomToml(), scenarioCustomLabels()
			}

			node := scenarioNode(t, "live-read", labels)
			pod := node + "-app"
			scenarioPodOn(t, node, scenarioApps, pod, "")

			reads := &testutils.Faults{Method: http.MethodGet, Path: scenarioNodePath(node)}
			reads.Fail.Store(math.MaxInt32)

			s := startDrainer(t, drainerOptions{Toml: toml, Faults: []*testutils.Faults{reads}})
			s.apply(t, scenarioFault(node), scenarioFault(node, scenarioCode("DCGM_FR_XID_ERROR")))
			v := scenarioRecordQuarantine(t, s, node, false)
			undecided := int64(v.Faults[1].Order)

			var seeded *v1alpha1.NodeDrainerStatus // the section before the window: none, or the seed

			if tt.custom {
				s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodCustom,
					Drains: []datastore.DrainRecord{{
						State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{v.Faults[0].Order},
						Request: customdrain.GenerateCRName(node, v.Faults[0].Event.GetId()), StartedAt: time.Now(),
					}}})
				seeded = scenarioSection(t, s, node)
			}

			scenarioAnnotate(t, s, node, true, scenarioEvents(v)...)

			require.Eventually(t, func() bool { return reads.Count(http.MethodGet) > 0 }, scenarioWait, scenarioPoll,
				"node-drainer must read the Node before it decides")

			tries := reads.Count(http.MethodGet)

			scenarioNever(t, func() bool {
				// A failed read of the object proves nothing about the section, so the check fails on it.
				object, err := scenarioGetObject(s, node)
				if err != nil || object == nil {
					return true
				}

				names := scenarioDrainRequestNames(node)

				return !reflect.DeepEqual(object.Status.NodeDrainer, seeded) || names == nil || len(names) > 0 ||
					scenarioPodFootprint(s, scenarioApps, pod) != ""
			}, "node-drainer must not write its section, create a custom drain or evict while the read of the Node fails")
			require.Greater(t, reads.Count(http.MethodGet), tries, "node-drainer must try the read again in the window")

			reads.Fail.Store(0)
			require.Eventually(t, func() bool {
				return scenarioRecordOf(s.section(node), undecided) != nil &&
					(len(scenarioDrainRequestNames(node)) > 0 || scenarioEvicted(s, scenarioApps, pod))
			}, scenarioWait, scenarioPoll, "node-drainer must decide and drain when the read works again")
		})
	}
}

// Before node-drainer marks the node draining and creates a custom drain, it reads the NodeHealth object again from
// the API server. The view of a pass comes from a cache (ADR-067, "How the consumers reconcile a node"). So a change
// of spec after the view, or a read that fails, stops the create. In the first row, the connector clears the fault
// while the pass reads the custom drain of the record. The next pass finds no open fault of the record, so the record
// stays Running and creates nothing (ADR-067, "How faults clear"). In the second row, each read fails, so the node
// backs off.
func TestNodeStoreDrain_StaleViewOrFailedReadAtTheCreate_NeverCreatesTheCustomDrain(t *testing.T) {
	tests := []struct {
		name      string
		clear     bool // the connector clears the fault when the pass reads the custom drain of the record
		failReads bool // each read of the object from the API server fails
	}{
		{name: "the connector clears the fault during the pass", clear: true},
		{name: "the read of the object fails", failReads: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "recheck", scenarioCustomLabels())

			// Each pass of the Running record reads its custom drain before it reads the object again.
			crReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioDrainRequestsPath}
			objectReads := &testutils.Faults{Method: http.MethodGet, Path: scenarioObjectPath(node)}

			if tt.clear {
				// The hook runs in a request of node-drainer, so it reports an error with t.Errorf.
				crReads.Before = func() {
					healthy := scenarioFault(node)
					healthy.IsHealthy, healthy.IsFatal = true, false

					_, err := k8sstore.NewWriter(scenarioNH, 0).ApplyHealthEvents(t.Context(), scenarioConn.Add(1),
						[]*protos.HealthEvent{healthy})
					if err != nil {
						t.Errorf("clear the fault of node %s: %v", node, err)
					}
				}
			}

			if tt.failReads {
				objectReads.Fail.Store(math.MaxInt32)
			}

			s := startDrainer(t, drainerOptions{Toml: scenarioCustomToml(),
				Faults: []*testutils.Faults{crReads, objectReads}})
			s.apply(t, scenarioFault(node))
			seq, request := scenarioSeqs(t, s, node)[0], scenarioRequestNames(t, s, node)[0]
			s.quarantine(t, node)

			require.Eventually(t, func() bool { return crReads.Count(http.MethodGet) > 0 }, scenarioWait, scenarioPoll,
				"the Running record gets a pass that can create its custom drain")

			// The window starts after the first read of the custom drain. So the requeue of a lost race, or the short
			// backoff of a failed read, runs a pass in it.
			reads := crReads.Count(http.MethodGet)

			scenarioNever(t, func() bool {
				label, _, err := scenarioStateLabel(s, node)

				return !scenarioRequestGone(request) || err != nil || label != string(statemanager.QuarantinedLabelValue)
			}, "node-drainer must not mark the node draining or create the custom drain")
			require.Greater(t, crReads.Count(http.MethodGet), reads, "a later pass of the record runs in the window")

			require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateRunning,
				Faults: []int64{seq}, Request: request}), scenarioWait, scenarioPoll,
				"the next pass leaves the record Running on the object as it is")
			require.Equal(t, tt.failReads,
				getCounterVecValue(t, metrics.ProcessingErrors, "unmarshal_error", node) > 0,
				"only a read that fails counts unmarshal_error")
		})
	}
}

// The API server refuses the decision of a new fault: the section holds as many drain records as the CRD allows. The
// refused write records nothing, so the fault drains nothing (ADR-067 safety rule "A full etcd and rollouts"). The
// running drain of another fault still ends. node-drainer is stopped while the test seeds the section, so its first
// pass sees the running drain and the refused decision together.
func TestNodeStoreDrain_DecisionWriteRefused_RunningDrainsStillEnd(t *testing.T) {
	node := scenarioNode(t, "drains-bound", nil)
	pod := node + "-gpu-2"
	scenarioPodOn(t, node, scenarioApps, pod, "GPU-2")

	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
	opts := drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{writes}}
	s := startDrainer(t, opts)
	s.stop()

	s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-1")), scenarioFault(node, scenarioOnGPU("GPU-2")))
	v := scenarioRecordQuarantine(t, s, node, false)
	running, refused := scenarioSeqOn(t, v, "GPU-1"), scenarioSeqOn(t, v, "GPU-2")

	started := time.Now().Add(-time.Hour)
	drains := make([]datastore.DrainRecord, 0, v1alpha1.MaxFaults)

	for range v1alpha1.MaxFaults - 1 {
		drains = append(drains, datastore.DrainRecord{
			State: datastore.RecordStateFailed, StartedAt: started, FinishedAt: started.Add(time.Minute),
		})
	}

	drains = append(drains, datastore.DrainRecord{
		Scope: &datastore.Entity{EntityType: model.GPUUUIDEntityType, EntityValue: "GPU-1"},
		State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{datastore.OrderKey(running)},
		StartedAt: time.Now(),
	})

	s.seedDrain(t, node, datastore.DrainStatus{
		Session: v.Quarantine.Session, Method: model.DrainMethodBuiltIn, Drains: drains,
	})
	scenarioAnnotate(t, s, node, true, scenarioEvents(v)...)

	seeded := s.section(node)
	require.NotNil(t, seeded, "node %s must have the seeded section", node)
	require.Len(t, seeded.Drains, v1alpha1.MaxFaults, "the section must be at the bound")

	s.restart(t, opts)

	require.Eventually(t, func() bool {
		record := scenarioRecordOf(s.section(node), running)

		return record != nil && record.State == v1alpha1.RecordStateSucceeded
	}, scenarioWait, scenarioPoll, "the drain of GPU-1 has no pod left, so it must end")

	tries := writes.Count(http.MethodPatch)

	scenarioTrigger(t, s, node)
	require.Eventually(t, func() bool { return writes.Count(http.MethodPatch) > tries }, scenarioWait, scenarioPoll,
		"a later pass must try to record the drain of GPU-2 again")
	scenarioNever(t, func() bool {
		section := s.section(node)

		return scenarioPodFootprint(s, scenarioApps, pod) != "" || section == nil ||
			len(section.Drains) != v1alpha1.MaxFaults || scenarioRecordOf(section, refused) != nil
	}, "node-drainer must not drain GPU-2 while the API server refuses the record of the drain")
}

// A quarantine annotation that does not parse holds no fault, so node-drainer decides nothing. Step 3 still runs the
// drain of the record, because a step-2 failure must not stop the drains that run (ADR-067 step 2). The test stops
// node-drainer while it writes the input. So the first pass sees the whole input, and its step 2 runs before the
// eviction.
func TestNodeStoreDrain_AnnotationDoesNotParse_DecidesNothingAndStillDrains(t *testing.T) {
	node := scenarioNode(t, "bad-annotation", nil)
	pod := node + "-app"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	opts := drainerOptions{Toml: scenarioToml()}
	s := startDrainer(t, opts)
	s.stop()

	s.apply(t, scenarioFault(node), scenarioFault(node, scenarioCode("DCGM_FR_XID_ERROR")))
	v := scenarioRecordQuarantine(t, s, node, false)
	scenarioPatchNode(t, s, node, map[string]any{"metadata": map[string]any{
		"annotations": map[string]any{common.QuarantineHealthEventAnnotationKey: "{"},
	}})
	s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodBuiltIn,
		Drains: []datastore.DrainRecord{{
			State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{v.Faults[0].Order}, StartedAt: time.Now(),
		}}})
	s.restart(t, opts)

	require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioApps, pod) }, scenarioWait, scenarioPoll,
		"step 3 must run the drain of the record")
	require.Nil(t, scenarioRecordOf(scenarioSection(t, s, node), int64(v.Faults[1].Order)),
		"node-drainer must not decide a fault while the annotation does not parse")
}

// At the end of a session, node-drainer first deletes the custom drains that its records name and removes its own
// values of the state label. Then one write removes its records and keeps its report-again request (ADR-067 step 1).
// A lost reply of that write followed by a restart leaves no custom drain behind, because the deletes come first. No
// later pass creates the custom drain again.
//
// A failed delete or a failed removal of the label ends the pass with no write, so a later pass deletes the custom
// drain by the name in its record and removes the label. A custom drain that is already gone is no error. With custom
// drain off, the session check still resets the section, and the custom drain stays.
func TestNodeStoreDrain_SessionEnds_DeletesCustomDrainsThenResets(t *testing.T) {
	tests := []struct {
		name      string
		cancelled bool
		// lost loses the reply of the reset write, which the API server applies, and then node-drainer restarts, as
		// after a crash right after the write.
		lost bool
		// deleteFails fails the first delete of the custom drain.
		deleteFails bool
		// labelFails fails the first removal of the state label at the session check.
		labelFails bool
		// succeeded completes the custom drain before the release, so node-drainer deletes it after the Succeeded
		// write.
		succeeded bool
		// customOff restarts node-drainer with custom drain off before the release.
		customOff bool
	}{
		{name: "Released"},
		{name: "Cancelled", cancelled: true},
		{name: "reset write with a lost reply, then a restart", lost: true},
		{name: "first delete of the custom drain fails", deleteFails: true},
		{name: "first removal of the state label fails", labelFails: true},
		{name: "custom drain succeeded before the release", succeeded: true},
		{name: "custom drain turned off before the release", customOff: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "session-end", scenarioCustomLabels())
			writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node)}
			deletes := &testutils.Faults{Method: http.MethodDelete, Path: scenarioDrainRequestsPath}
			labels := &testutils.Faults{Method: http.MethodPut, Path: scenarioNodePath(node)}
			opts := drainerOptions{Toml: scenarioCustomToml(), Faults: []*testutils.Faults{writes, deletes, labels}}
			s := startDrainer(t, opts)

			s.apply(t, scenarioFault(node))
			seq := scenarioSeqs(t, s, node)[0]
			s.seedDrain(t, node, scenarioReportAgain(seq))
			s.quarantine(t, node)
			request := scenarioWaitCustomDrain(t, s, node, seq)

			var kept []string // the custom drains that stay after the session check

			switch {
			case tt.lost:
				writes.Drop.Store(1)
			case tt.deleteFails:
				deletes.Fail.Store(1)
			case tt.labelFails:
				s.stop() // so the first label write after the release is the removal at the session check
			case tt.succeeded:
				scenarioCompleteDrainRequest(t, request)
				require.Eventually(t, func() bool {
					record := scenarioRecordOf(s.section(node), seq)
					exists, err := scenarioDrainRequestExists(request)

					return record != nil && record.State == v1alpha1.RecordStateSucceeded && err == nil && !exists
				}, scenarioWait, scenarioPoll, "node-drainer must record Succeeded and delete the custom drain")
			case tt.customOff:
				s.restart(t, drainerOptions{Toml: scenarioToml()})

				kept = []string{request}
			}

			s.release(t, node, tt.cancelled)

			if tt.labelFails {
				labels.Fail.Store(1)
				s.restart(t, opts)
			}

			if tt.lost {
				require.Eventually(t, func() bool {
					return writes.Drop.Load() == 0 && scenarioIsReset(s.section(node), 1, seq)
				}, scenarioWait, scenarioPoll, "the reset write of node %s must land with no reply", node)
				s.restart(t, opts)
			}

			require.Eventually(t, func() bool {
				names := scenarioDrainRequestNames(node)
				_, labelled, labelErr := scenarioStateLabel(s, node)

				return names != nil && slices.Equal(names, kept) && labelErr == nil && !labelled &&
					scenarioIsReset(s.section(node), 1, seq)
			}, scenarioWait, scenarioPoll, "node-drainer must delete the custom drain, remove its label and reset")
			require.Zero(t, deletes.Fail.Load(), "the injected failure of the delete must happen")
			require.Zero(t, labels.Fail.Load(), "the injected failure of the label removal must happen")

			scenarioTrigger(t, s, node)
			scenarioControl(t, s)
			scenarioNever(t, func() bool {
				names := scenarioDrainRequestNames(node)

				return names == nil || !slices.Equal(names, kept) || !scenarioIsReset(s.section(node), 1, seq)
			}, "node-drainer must not create the custom drain again after the session ended")
		})
	}

	// The delete of the first custom drain keeps failing, also after its drain succeeded, so it stays while the second
	// custom drain runs. At the session end, node-drainer still deletes the second custom drain. The section keeps its
	// records until each delete works, so a later pass tries the failed delete again.
	t.Run("a delete that keeps failing holds back no other delete", func(t *testing.T) {
		node := scenarioNode(t, "failing-delete", scenarioCustomLabels())
		opts := drainerOptions{Toml: scenarioCustomToml()}
		s := startDrainer(t, opts)

		s.apply(t, scenarioFault(node, scenarioOnGPU("GPU-0")), scenarioFault(node, scenarioOnGPU("GPU-1")))
		seqs, names := scenarioSeqs(t, s, node), scenarioRequestNames(t, s, node)
		require.Len(t, names, 2)

		deletes := &testutils.Faults{Method: http.MethodDelete, Path: scenarioDrainRequestsPath + "/" + names[0]}
		deletes.Fail.Store(math.MaxInt32)
		opts.Faults = []*testutils.Faults{deletes}
		s.restart(t, opts)
		s.quarantine(t, node)

		require.Eventually(t, func() bool { return scenarioRequestExists(names[0]) }, scenarioWait, scenarioPoll,
			"the first record creates its custom drain")
		scenarioCompleteDrainRequest(t, names[0])
		scenarioTriggerUntil(t, s, node, func(ctx context.Context) bool { // node-drainer does not watch the DrainRequests
			record := scenarioRecordOf(scenarioSectionOf(ctx, s.nh, node), seqs[0])
			request, err := scenarioDrainRequestIn(ctx, names[1])

			return record != nil && record.State == v1alpha1.RecordStateSucceeded && err == nil && request != nil
		}, "the first drain succeeds, and the second custom drain starts")
		require.True(t, scenarioRequestExists(names[0]), "the failed delete keeps the first custom drain")

		s.release(t, node, false)

		require.Eventually(t, func() bool { return scenarioRequestGone(names[1]) }, scenarioWait, scenarioPoll,
			"node-drainer must delete the second custom drain while the delete of the first one fails")
		require.True(t, scenarioRequestExists(names[0]), "the delete of the first custom drain fails")
		require.False(t, scenarioIsReset(s.section(node), 1, 0), "the section keeps its records while a delete fails")

		deletes.Fail.Store(0)
		require.Eventually(t, func() bool {
			return scenarioRequestGone(names[0]) && scenarioIsReset(s.section(node), 1, 0)
		}, scenarioWait, scenarioPoll, "a later pass deletes the first custom drain and resets the section")
	})

	// While node-drainer is down, the fault clears and fault-quarantine releases the node. Then the next session starts
	// for a new fault of the GPU. So the first pass of node-drainer sees the next session, and its session check
	// deletes the custom drain of the earlier session.
	t.Run("next session seen first", func(t *testing.T) {
		node := scenarioNode(t, "next-session", scenarioCustomLabels())
		opts := drainerOptions{Toml: scenarioCustomToml()}
		s := startDrainer(t, opts)

		s.apply(t, scenarioFault(node))
		s.quarantine(t, node)
		request := scenarioWaitCustomDrain(t, s, node, scenarioSeqs(t, s, node)[0])

		s.stop()

		healthy := scenarioFault(node)
		healthy.IsHealthy, healthy.IsFatal = true, false
		s.apply(t, healthy)
		s.release(t, node, false)
		s.apply(t, scenarioFault(node))
		s.quarantine(t, node)
		s.restart(t, opts)

		require.Eventually(t, func() bool {
			exists, err := scenarioDrainRequestExists(request)

			return err == nil && !exists
		}, scenarioWait, scenarioPoll, "node-drainer must delete the custom drain of the earlier session")
	})

	// A new session drains the node again, also the pod that started after the uncordon (ADR-067 safety rule "Records
	// from an earlier quarantine session"). fault-quarantine updates the Node before it records the new session, and
	// node-drainer is stopped meanwhile. So the session check sees the quarantined label of the new session, which is
	// not a value of node-drainer, and keeps it.
	t.Run("new session drains a pod that started after the uncordon", func(t *testing.T) {
		node := scenarioNode(t, "new-session", nil)
		opts := drainerOptions{Toml: scenarioCustomToml()}
		s := startDrainer(t, opts)
		earlier, later := node+"-earlier", node+"-later"
		scenarioPodOn(t, node, scenarioApps, earlier, "")

		s.apply(t, scenarioFault(node))
		seq := scenarioSeqs(t, s, node)[0]
		s.seedDrain(t, node, scenarioReportAgain(seq))
		s.quarantine(t, node)

		require.Eventually(t, func() bool { return scenarioEvicted(s, scenarioApps, earlier) },
			scenarioWait, scenarioPoll, "node-drainer must evict the pod of the first session")
		scenarioDeletePod(t.Context(), t, scenarioApps, earlier)
		require.Eventually(t, func() bool {
			record := scenarioRecordOf(s.section(node), seq)
			label, _, err := scenarioStateLabel(s, node)

			return record != nil && record.State == v1alpha1.RecordStateSucceeded && err == nil &&
				label == string(statemanager.DrainSucceededLabelValue)
		}, scenarioWait, scenarioPoll, "the drain of the first session must succeed")

		s.stop()
		s.release(t, node, false)
		scenarioPodOn(t, node, scenarioApps, later, "")
		scenarioAnnotate(t, s, node, true, scenarioEvents(scenarioView(t, s, node))...)
		s.restart(t, opts)

		require.Eventually(t, func() bool { return scenarioIsReset(s.section(node), 1, seq) },
			scenarioWait, scenarioPoll, "node-drainer must reset the section of the released session")

		label, _, err := scenarioStateLabel(s, node)
		require.NoError(t, err)
		require.Equal(t, string(statemanager.QuarantinedLabelValue), label,
			"the session check must keep the label of the new session")

		scenarioRecordQuarantine(t, s, node, false)
		require.Eventually(t, func() bool {
			section := s.section(node)

			return section != nil && section.Session == 2 && scenarioRecordOf(section, seq) != nil &&
				scenarioEvicted(s, scenarioApps, later)
		}, scenarioWait, scenarioPoll, "the new session must drain the node again")
	})
}

// The session ends after a pass reads its view and before the cancel check of a timeout eviction whose timeout is
// over. The cancel check reads the view again, so node-drainer never force-deletes the pod (AGENTS.md rule 8). The next
// pass runs the session check. A hook on the label update before the eviction step records Released. The hook then
// waits until the NodeStore of node-drainer shows the release.
func TestNodeStoreDrain_SessionEndsBeforeTheCancelCheck_NeverForceDeletes(t *testing.T) {
	node := scenarioNode(t, "cancel-check", nil)
	pod := node + "-batch"
	scenarioPodOn(t, node, scenarioTimeoutApps, pod, "")

	// The hook runs in a request of node-drainer, so it keeps its error for the test. It sets ended last, so the test
	// reads hookErr only after the hook stored it.
	var (
		current atomic.Pointer[drainerScenario]
		ended   atomic.Bool
		hookErr atomic.Pointer[error]
	)

	labels := &testutils.Faults{Method: http.MethodPut, Path: scenarioNodePath(node), Before: func() {
		if err := scenarioReleaseSeen(current.Load(), node); err != nil {
			hookErr.Store(&err)
		}

		ended.Store(true)
	}}
	s := startDrainer(t, drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{labels}})
	current.Store(s)

	s.apply(t, scenarioFault(node))
	seq := scenarioSeqs(t, s, node)[0]
	scenarioRecordQuarantine(t, s, node, false)
	s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodBuiltIn,
		Drains: []datastore.DrainRecord{{
			State: datastore.RecordStateRunning, Faults: []datastore.OrderKey{datastore.OrderKey(seq)},
			StartedAt: time.Now().Add(-(scenarioTimeoutMinutes + 1) * time.Minute),
		}}})
	scenarioAnnotate(t, s, node, true, scenarioEvents(scenarioView(t, s, node))...)

	require.Eventually(t, ended.Load, scenarioWait, scenarioPoll, "node-drainer must reach the eviction step")

	if err := hookErr.Load(); err != nil {
		require.NoError(t, *err, "end the session of node %s in the hook", node)
	}

	scenarioNever(t, func() bool { return scenarioPodFootprint(s, scenarioTimeoutApps, pod) != "" },
		"node-drainer must not force-delete a pod after the session ended")
	require.True(t, scenarioIsReset(s.section(node), 1, 0), "the next pass must run the session check in the window")
}

// fault-quarantine releases a node with one Node update, which removes the quarantine annotation, the cordon and the
// state label. It records Released only after the update. The drain of the node still runs, because its pod is not
// gone. The update must queue no pass. A pass before the cache has Released still sees the session, so it labels the
// released node draining again and evicts its pod. The test keeps the session active for a window after the update,
// so such a pass runs in the window. The backoff is 2 minutes, so no poll of the drain runs in the window.
//
// node-drainer is stopped while the test writes the whole input: the fault, the session, the annotation and a Running
// drain record. After the restart, the first list queues the node once, and no notification of the input comes. So
// the pass of that list is the only pass before the release update.
func TestNodeStoreDrain_ReleaseOfARunningDrain_NeverDrainsTheReleasedNode(t *testing.T) {
	node := scenarioNode(t, "release-window", nil)
	pod := node + "-app"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	labels := &testutils.Faults{Method: http.MethodPut, Path: scenarioNodePath(node)}
	evictions := &testutils.Faults{Method: http.MethodPost, Path: scenarioEvictionPath(scenarioApps, pod)}
	opts := drainerOptions{Toml: scenarioToml(), Faults: []*testutils.Faults{labels, evictions},
		RequeueBase: 2 * time.Minute}
	s := startDrainer(t, opts)

	s.stop()
	s.apply(t, scenarioFault(node))
	seq := scenarioSeqs(t, s, node)[0]
	s.quarantine(t, node)
	s.seedDrain(t, node, datastore.DrainStatus{Session: 1, Method: model.DrainMethodBuiltIn,
		Drains: []datastore.DrainRecord{{State: datastore.RecordStateRunning,
			Faults: []datastore.OrderKey{datastore.OrderKey(seq)}, StartedAt: time.Now()}}})
	s.restart(t, opts)

	// The pass labels the node draining before it evicts the pod, and it writes nothing after the eviction. So when the
	// eviction is counted, the counts are final until the release update.
	require.Eventually(t, func() bool {
		label, _, err := scenarioStateLabel(s, node)

		return evictions.Count(http.MethodPost) > 0 && err == nil && label == string(statemanager.DrainingLabelValue)
	}, scenarioWait, scenarioPoll, "the pass of the first list must label the node draining and evict the pod")

	writes, evicted := labels.Count(http.MethodPut), evictions.Count(http.MethodPost)

	scenarioPatchNode(t, s, node, map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]any{common.QuarantineHealthEventAnnotationKey: nil},
			"labels":      map[string]any{statemanager.NVSentinelStateLabelKey: nil},
		},
		"spec": map[string]any{"unschedulable": nil},
	})
	scenarioNever(t, func() bool {
		return labels.Count(http.MethodPut) != writes || evictions.Count(http.MethodPost) != evicted
	}, "the release update must queue no pass while the session is still active")
	scenarioRecordRelease(t, s, node, false)

	require.Eventually(t, func() bool { return scenarioIsReset(s.section(node), 1, 0) }, scenarioWait, scenarioPoll,
		"the record of Released must queue the pass that resets")
	require.Equal(t, writes, labels.Count(http.MethodPut), "node-drainer must not label the released node")
	require.Equal(t, evicted, evictions.Count(http.MethodPost), "node-drainer must not evict a pod of the released node")
}

// The default mode of the chart, AllowCompletion, waits until each pod completes. While the pod runs, the record stays
// Running and node-drainer evicts nothing. node_drainer_awaiting_completion_event_timestamp_seconds shows the start of
// the record, not the time of the report of the fault. When the pod is gone, the drain ends Succeeded.
func TestNodeStoreDrain_AllowCompletion_NeverEndsWhileThePodRuns(t *testing.T) {
	node := scenarioNode(t, "completion", nil)
	pod := node + "-job"
	scenarioPodOn(t, node, scenarioApps, pod, "")

	toml := scenarioToml()
	toml.UserNamespaces = []config.UserNamespace{{Name: "*", Mode: config.ModeAllowCompletion}}
	events := &testutils.Faults{Path: "/api/v1/namespaces/" + metav1.NamespaceDefault + "/events"}
	s := startDrainer(t, drainerOptions{Toml: toml, Faults: []*testutils.Faults{events}})

	fault := scenarioFault(node)
	fault.GeneratedTimestamp = timestamppb.New(time.Now().Add(-time.Hour))
	s.apply(t, fault)
	seq := scenarioSeqs(t, s, node)[0]
	s.quarantine(t, node)

	// Each poll reports the wait in a Kubernetes Event of the Node. The recorder creates the Event once and then
	// patches its count.
	polls := func() int { return events.Count(http.MethodPost) + events.Count(http.MethodPatch) }

	require.Eventually(t, func() bool { return polls() > 0 }, scenarioWait, scenarioPoll,
		"node-drainer must report that it waits for the pod")

	before := polls()

	scenarioNever(t, func() bool {
		record := scenarioRecordOf(s.section(node), seq)

		return record == nil || record.State != v1alpha1.RecordStateRunning ||
			scenarioPodFootprint(s, scenarioApps, pod) != ""
	}, "node-drainer must not end the drain or evict while the pod runs")
	require.Greater(t, polls(), before, "node-drainer must poll the drain in the window")

	started := scenarioRecordOf(scenarioSection(t, s, node), seq).StartedAt
	require.Equal(t, float64(started.Unix()),
		getGaugeVecValue(t, metrics.NodeDrainAwaitingCompletionEventTimestamp, node),
		"the wait counts from the start of the record")

	scenarioDeletePod(t.Context(), t, scenarioApps, pod)
	require.Eventually(t, scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateSucceeded,
		Faults: []int64{seq}}), scenarioWait, scenarioPoll, "the drain ends Succeeded when the pod is gone")
}

// scenarioReportAgain returns a section of node-drainer for session 1 with only the report-again request upTo, as a
// failed drain of an earlier session leaves it. Each reset of the section keeps the request.
func scenarioReportAgain(upTo int64) datastore.DrainStatus {
	return datastore.DrainStatus{Session: 1, ReportAgainUpTo: datastore.OrderKey(upTo)}
}

// scenarioIsReset reports whether section is the reset section of session: no records, no decisions and the
// report-again request upTo.
func scenarioIsReset(section *v1alpha1.NodeDrainerStatus, session, upTo int64) bool {
	return section != nil && section.Session == session && section.ReportAgainUpTo == upTo &&
		section.Method == "" && section.RuleSet == "" &&
		len(section.Drains) == 0 && len(section.Skipped) == 0 && len(section.Stopped) == 0
}

// scenarioWaitCustomDrain waits until node-drainer drains node with a custom drain for the fault seq. Then the drain
// record names the custom drain, the DrainRequest exists and the state label is draining. It returns the name.
func scenarioWaitCustomDrain(t *testing.T, s *drainerScenario, node string, seq int64) string {
	t.Helper()

	var request string

	require.Eventually(t, func() bool {
		record := scenarioRecordOf(s.section(node), seq)
		if record == nil || record.Request == "" {
			return false
		}

		exists, err := scenarioDrainRequestExists(record.Request)
		label, _, labelErr := scenarioStateLabel(s, node)
		request = record.Request

		return err == nil && exists && labelErr == nil && label == string(statemanager.DrainingLabelValue)
	}, scenarioWait, scenarioPoll, "node-drainer must create the custom drain of node %s", node)

	return request
}

// scenarioReplaceNode deletes the Node node and creates a new Node with the same name and labels, as when a machine
// joins the cluster again. The NodeHealth object of the earlier Node stays, because envtest runs no garbage
// collector. It returns the UID of the new Node.
func scenarioReplaceNode(t *testing.T, s *drainerScenario, node string) string {
	t.Helper()

	earlier, err := s.kube.CoreV1().Nodes().Get(t.Context(), node, metav1.GetOptions{})
	require.NoError(t, err)
	require.NoError(t, s.kube.CoreV1().Nodes().Delete(t.Context(), node, metav1.DeleteOptions{}))

	createNodeWithLabelsAndAnnotations(t.Context(), t, s.kube, node, earlier.Labels, nil)

	current, err := s.kube.CoreV1().Nodes().Get(t.Context(), node, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotEqual(t, earlier.UID, current.UID, "the new Node %s must have a new UID", node)

	return string(current.UID)
}

// scenarioIf returns the seq numbers as a list when cond is true, and nil when it is false.
func scenarioIf(cond bool, seqs ...int64) []int64 {
	if !cond {
		return nil
	}

	return seqs
}

// scenarioReleaseSeen records Released for node as fault-quarantine does. Then it waits until the NodeStore of the
// running node-drainer shows the release. It runs in a request of node-drainer, so it returns its error for the test.
func scenarioReleaseSeen(s *drainerScenario, node string) error {
	ctx, cancel := context.WithTimeout(context.Background(), scenarioWait)
	defer cancel()

	err := wait.PollUntilContextCancel(ctx, scenarioPoll, true, func(ctx context.Context) (bool, error) {
		v, err := s.fq.View(ctx, node)
		if err != nil || v == nil {
			return false, err
		}

		err = s.fq.RecordRelease(ctx, v, datastore.Release{})
		if errors.Is(err, datastore.ErrViewChanged) {
			return false, nil // the cache lags a write of another client, so read the view again
		}

		return err == nil, err
	})
	if err != nil {
		return fmt.Errorf("record Released for node %s: %w", node, err)
	}

	store := *s.store.Load()

	return wait.PollUntilContextCancel(ctx, scenarioPoll, true, func(ctx context.Context) (bool, error) {
		v, err := store.View(ctx, node)

		return v != nil && !v.Quarantine.ActiveFor(false), err
	})
}
